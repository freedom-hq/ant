//! Relay upload mode, the client side (issue #345).
//!
//! A batch can be bound to a relay: an operator-run node that speaks
//! `bee-chunk-stream-v1` on `/chunks/stream`, takes chunks this node stamped
//! itself, pushes them and pays the network (relay mode in `ant-gateway`,
//! #346). Uploads stamped with such a batch go to the relay instead of
//! pushsync, so this node needs no chequebook and no tokens.
//!
//! - One WebSocket per relay, opened on first use and re-opened after it
//!   drops; replies are matched to requests by chunk address.
//! - `BUSY`, other errors and connection failures are retried with backoff
//!   ([`RelayTiming`]); a refusal (`BAD_REQUEST`, `UNAVAILABLE`: unlisted
//!   batch, bad stamp, quota used up) is not.
//! - There is no fallback to a direct push: a node that relays usually
//!   can't pay for one. A relay that stays down fails the push as
//!   [`RelayError::Unreachable`], which upload jobs retry later.
//!
//! Which batch uses which relay is kept in `<postage dir>/relays.json`
//! ([`RelayRoutes`]), next to the batches' issuer files.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use prost::Message as _;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{header::SEC_WEBSOCKET_PROTOCOL, HeaderValue, Uri};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info};

use crate::chunk_stream_pb as pb;

/// The file, in the postage directory, that binds batches to relays.
pub const RELAYS_FILE: &str = "relays.json";

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RelayError {
    /// The relay won't take this chunk: its batch isn't listed there, the
    /// stamp doesn't validate, or the batch's quota is used up. Retrying
    /// won't help.
    #[error("relay refused the chunk: {0}")]
    Refused(String),
    /// No connection to the relay, or it dropped before answering.
    #[error("relay unreachable: {0}")]
    Unreachable(String),
    /// The relay answered `BUSY` or `ERROR` on every attempt.
    #[error("relay push failed: {0}")]
    Failed(String),
    #[error("invalid relay URL: {0}")]
    InvalidUrl(String),
}

/// Connection and retry bounds.
#[derive(Debug, Clone, Copy)]
pub struct RelayTiming {
    pub connect_timeout: Duration,
    /// How long one chunk may wait for its reply. The relay answers once
    /// its own push is done, so this is generous.
    pub reply_timeout: Duration,
    /// Attempts per chunk, the first included.
    pub attempts: u32,
    /// The wait before the second attempt; doubled after each.
    pub first_backoff: Duration,
}

impl Default for RelayTiming {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(15),
            reply_timeout: Duration::from_secs(300),
            attempts: 6,
            first_backoff: Duration::from_secs(1),
        }
    }
}

/// Accept `wss://host[:port]/…/chunks/stream`, and `ws://` only for a
/// loopback host (tests, a relay on the same machine).
pub fn validate_relay_url(url: &str) -> Result<(), RelayError> {
    let bad = |m: &str| Err(RelayError::InvalidUrl(format!("{url}: {m}")));
    let Ok(uri) = url.parse::<Uri>() else {
        return bad("not a URL");
    };
    let Some(host) = uri.host() else {
        return bad("no host");
    };
    match uri.scheme_str() {
        Some("wss") => {}
        Some("ws") if matches!(host, "localhost" | "127.0.0.1" | "[::1]" | "::1") => {}
        Some("ws") => return bad("plain ws:// is only allowed for a loopback relay; use wss://"),
        _ => return bad("the scheme must be wss://"),
    }
    if !uri.path().ends_with("/chunks/stream") {
        return bad("the path must end in /chunks/stream");
    }
    Ok(())
}

/// One relay endpoint. Cheap to share: every batch bound to the same URL
/// uses the same client and connection.
#[derive(Debug)]
pub struct RelayClient {
    url: String,
    timing: RelayTiming,
    tls: Option<Arc<rustls::ClientConfig>>,
    conn: tokio::sync::Mutex<Option<Arc<Conn>>>,
}

type Pending = Arc<Mutex<HashMap<[u8; 32], VecDeque<oneshot::Sender<pb::PutResponse>>>>>;

#[derive(Debug)]
struct Conn {
    outgoing: mpsc::Sender<Vec<u8>>,
    pending: Pending,
    alive: Arc<AtomicBool>,
}

impl RelayClient {
    pub fn new(url: &str, timing: RelayTiming) -> Result<Self, RelayError> {
        validate_relay_url(url)?;
        let tls = url.starts_with("wss://").then(tls_config);
        Ok(Self {
            url: url.to_string(),
            timing,
            tls,
            conn: tokio::sync::Mutex::new(None),
        })
    }

    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Push one stamped chunk (`data` is its wire: `span ‖ payload` for a
    /// CAC, `id ‖ sig ‖ span ‖ payload` for a SOC) and wait for the relay's
    /// `OK`, retrying what can be retried.
    pub async fn push(
        &self,
        address: [u8; 32],
        data: &[u8],
        stamp: &[u8],
    ) -> Result<(), RelayError> {
        let mut backoff = self.timing.first_backoff;
        let mut attempt = 1;
        loop {
            match self.push_once(address, data, stamp).await {
                Ok(()) => return Ok(()),
                Err(e @ (RelayError::Refused(_) | RelayError::InvalidUrl(_))) => return Err(e),
                Err(e) if attempt >= self.timing.attempts => return Err(e),
                Err(e) => {
                    debug!(target: "ant_retrieval::relay", relay = %self.url, chunk = %hex::encode(address), attempt, error = %e, "relay push failed; retrying");
                    tokio::time::sleep(backoff).await;
                    backoff = backoff.saturating_mul(2);
                    attempt += 1;
                }
            }
        }
    }

    async fn push_once(
        &self,
        address: [u8; 32],
        data: &[u8],
        stamp: &[u8],
    ) -> Result<(), RelayError> {
        let conn = self.connection().await?;
        let (tx, rx) = oneshot::channel();
        conn.pending
            .lock()
            .expect("relay pending lock")
            .entry(address)
            .or_default()
            .push_back(tx);
        let request = pb::Request {
            body: Some(pb::request::Body::Put(pb::PutRequest {
                address: address.to_vec(),
                data: data.to_vec(),
                stamp: stamp.to_vec(),
                batch_id: Vec::new(),
            })),
        };
        if conn.outgoing.send(request.encode_to_vec()).await.is_err() {
            conn.alive.store(false, Ordering::Relaxed);
            return Err(RelayError::Unreachable("the connection closed".into()));
        }
        let put = match tokio::time::timeout(self.timing.reply_timeout, rx).await {
            Err(_) => {
                return Err(RelayError::Unreachable(format!(
                    "no reply within {} s",
                    self.timing.reply_timeout.as_secs()
                )))
            }
            Ok(Err(_)) => return Err(RelayError::Unreachable("the connection dropped".into())),
            Ok(Ok(put)) => put,
        };
        match pb::Status::try_from(put.status) {
            Ok(pb::Status::Ok) => Ok(()),
            Ok(pb::Status::BadRequest | pb::Status::Unavailable) => {
                Err(RelayError::Refused(put.error))
            }
            Ok(pb::Status::Busy) => Err(RelayError::Failed(format!("busy: {}", put.error))),
            _ => Err(RelayError::Failed(put.error)),
        }
    }

    /// The open connection, or a new one.
    async fn connection(&self) -> Result<Arc<Conn>, RelayError> {
        let mut slot = self.conn.lock().await;
        if let Some(conn) = slot.as_ref().filter(|c| c.alive.load(Ordering::Relaxed)) {
            return Ok(Arc::clone(conn));
        }
        let conn = Arc::new(self.connect().await?);
        *slot = Some(Arc::clone(&conn));
        Ok(conn)
    }

    async fn connect(&self) -> Result<Conn, RelayError> {
        let mut request = self
            .url
            .as_str()
            .into_client_request()
            .map_err(|e| RelayError::InvalidUrl(e.to_string()))?;
        request.headers_mut().insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static(pb::SUBPROTOCOL),
        );
        let connector = self
            .tls
            .as_ref()
            .map(|c| tokio_tungstenite::Connector::Rustls(Arc::clone(c)));
        let handshake =
            tokio_tungstenite::connect_async_tls_with_config(request, None, false, connector);
        let (ws, response) = tokio::time::timeout(self.timing.connect_timeout, handshake)
            .await
            .map_err(|_| RelayError::Unreachable("connecting timed out".into()))?
            .map_err(|e| RelayError::Unreachable(e.to_string()))?;
        let selected = response
            .headers()
            .get(SEC_WEBSOCKET_PROTOCOL)
            .and_then(|v| v.to_str().ok());
        if selected != Some(pb::SUBPROTOCOL) {
            return Err(RelayError::Refused(format!(
                "{} does not speak {}",
                self.url,
                pb::SUBPROTOCOL
            )));
        }
        info!(target: "ant_retrieval::relay", relay = %self.url, "connected to relay");

        let (mut sink, mut stream) = ws.split();
        let (outgoing, mut queue) = mpsc::channel::<Vec<u8>>(256);
        let pending: Pending = Arc::default();
        let alive = Arc::new(AtomicBool::new(true));

        let writer_alive = Arc::clone(&alive);
        tokio::spawn(async move {
            while let Some(bytes) = queue.recv().await {
                if sink.send(Message::Binary(bytes.into())).await.is_err() {
                    break;
                }
            }
            writer_alive.store(false, Ordering::Relaxed);
            let _ = sink.close().await;
        });

        let (reader_pending, reader_alive) = (Arc::clone(&pending), Arc::clone(&alive));
        let url = self.url.clone();
        tokio::spawn(async move {
            while let Some(message) = stream.next().await {
                let bytes = match message {
                    Ok(Message::Binary(bytes)) => bytes,
                    Ok(Message::Close(_)) | Err(_) => break,
                    // Pings are answered by tungstenite itself.
                    Ok(_) => continue,
                };
                let Ok(pb::Response {
                    body: Some(pb::response::Body::Put(put)),
                }) = pb::Response::decode(&bytes[..])
                else {
                    continue;
                };
                let Ok(address) = <[u8; 32]>::try_from(&put.address[..]) else {
                    continue;
                };
                let waiter = {
                    let mut pending = reader_pending.lock().expect("relay pending lock");
                    let waiter = pending.get_mut(&address).and_then(VecDeque::pop_front);
                    if pending.get(&address).is_some_and(VecDeque::is_empty) {
                        pending.remove(&address);
                    }
                    waiter
                };
                if let Some(waiter) = waiter {
                    let _ = waiter.send(put);
                }
            }
            reader_alive.store(false, Ordering::Relaxed);
            // Dropping the waiters tells them the connection is gone.
            reader_pending.lock().expect("relay pending lock").clear();
            debug!(target: "ant_retrieval::relay", relay = %url, "relay connection closed");
        });

        Ok(Conn {
            outgoing,
            pending,
            alive,
        })
    }
}

/// TLS for `wss://` relays: rustls with the ring provider and Mozilla's
/// roots, built explicitly so no process-wide default provider is needed.
fn tls_config() -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .expect("ring supports the default TLS versions")
    .with_root_certificates(roots)
    .with_no_client_auth();
    Arc::new(config)
}

/// Which batch uploads through which relay, persisted in
/// `<postage dir>/relays.json`.
#[derive(Debug, Clone, Default)]
pub struct RelayRoutes {
    inner: Arc<RwLock<Routes>>,
    timing: RelayTiming,
}

#[derive(Debug, Default)]
struct Routes {
    by_batch: HashMap<[u8; 32], Arc<RelayClient>>,
    file: Option<PathBuf>,
}

#[derive(serde::Serialize, serde::Deserialize, Default)]
struct RoutesFile {
    relays: BTreeMap<String, String>,
}

impl RelayRoutes {
    #[must_use]
    pub fn with_timing(timing: RelayTiming) -> Self {
        Self {
            inner: Arc::default(),
            timing,
        }
    }

    /// The relay this batch uploads through, if any.
    #[must_use]
    pub fn client_for(&self, batch: &[u8; 32]) -> Option<Arc<RelayClient>> {
        self.inner
            .read()
            .expect("relay routes lock")
            .by_batch
            .get(batch)
            .cloned()
    }

    #[must_use]
    pub fn url_for(&self, batch: &[u8; 32]) -> Option<String> {
        self.client_for(batch).map(|c| c.url().to_string())
    }

    /// Read `<postage_dir>/relays.json` (a missing file binds nothing) and
    /// remember it as the file [`RelayRoutes::set`] writes. Returns how
    /// many batches are bound.
    pub fn load(&self, postage_dir: &Path) -> Result<usize, String> {
        let path = postage_dir.join(RELAYS_FILE);
        let file: RoutesFile = match std::fs::read_to_string(&path) {
            Ok(text) => {
                serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => RoutesFile::default(),
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        let mut by_batch = HashMap::new();
        let mut by_url: HashMap<String, Arc<RelayClient>> = HashMap::new();
        for (batch, url) in file.relays {
            let id: [u8; 32] = hex::decode(batch.trim_start_matches("0x"))
                .ok()
                .and_then(|b| b.try_into().ok())
                .ok_or_else(|| format!("{}: bad batch id {batch}", path.display()))?;
            let client = if let Some(c) = by_url.get(&url) {
                Arc::clone(c)
            } else {
                let c = Arc::new(RelayClient::new(&url, self.timing).map_err(|e| e.to_string())?);
                by_url.insert(url.clone(), Arc::clone(&c));
                c
            };
            by_batch.insert(id, client);
        }
        let n = by_batch.len();
        let mut routes = self.inner.write().expect("relay routes lock");
        routes.by_batch = by_batch;
        routes.file = Some(path);
        Ok(n)
    }

    /// Bind `batch` to `url`, or unbind it with `None`, and save.
    pub fn set(&self, batch: [u8; 32], url: Option<&str>) -> Result<(), String> {
        let mut routes = self.inner.write().expect("relay routes lock");
        let Some(path) = routes.file.clone() else {
            return Err("relay routes are not loaded (no postage directory yet)".into());
        };
        let previous = routes.by_batch.get(&batch).cloned();
        match url {
            Some(url) => {
                let shared = routes.by_batch.values().find(|c| c.url() == url).cloned();
                let client = match shared {
                    Some(c) => c,
                    None => {
                        Arc::new(RelayClient::new(url, self.timing).map_err(|e| e.to_string())?)
                    }
                };
                routes.by_batch.insert(batch, client);
            }
            None => {
                routes.by_batch.remove(&batch);
            }
        }
        let file = RoutesFile {
            relays: routes
                .by_batch
                .iter()
                .map(|(id, c)| (hex::encode(id), c.url().to_string()))
                .collect(),
        };
        let text = serde_json::to_string_pretty(&file).expect("serializable");
        let tmp = path.with_extension("json.tmp");
        let written = std::fs::write(&tmp, text).and_then(|()| std::fs::rename(&tmp, &path));
        if let Err(e) = written {
            // Keep memory and disk in step: undo the change.
            match previous {
                Some(c) => routes.by_batch.insert(batch, c),
                None => routes.by_batch.remove(&batch),
            };
            return Err(format!("{}: {e}", path.display()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;
    use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};

    const FAST: RelayTiming = RelayTiming {
        connect_timeout: Duration::from_secs(2),
        reply_timeout: Duration::from_secs(2),
        attempts: 4,
        first_backoff: Duration::from_millis(10),
    };

    /// What the fake relay does with a Put, by the chunk address's first
    /// byte. `0xd0` drops the connection without answering, once.
    fn answer(address: &[u8], busy_left: &AtomicU32) -> Option<(pb::Status, &'static str)> {
        match address[0] {
            0x02 => Some((pb::Status::BadRequest, "batch not accepted by this relay")),
            0x03 => Some((
                pb::Status::Unavailable,
                "relay quota for this batch is used up for today",
            )),
            0x04 if busy_left.fetch_sub(1, Ordering::Relaxed) > 0 => {
                Some((pb::Status::Busy, "busy"))
            }
            0x01 | 0x04 => Some((pb::Status::Ok, "")),
            _ => None,
        }
    }

    /// Select `bee-chunk-stream-v1` in the fake relay's handshake.
    #[allow(clippy::result_large_err, clippy::unnecessary_wraps)] // tungstenite's callback signature
    fn select_subprotocol(_: &Request, mut resp: Response) -> Result<Response, ErrorResponse> {
        resp.headers_mut().insert(
            SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static(pb::SUBPROTOCOL),
        );
        Ok(resp)
    }

    /// A relay on loopback; returns its URL and the number of connections it
    /// accepted.
    async fn fake_relay(busy: u32) -> (String, Arc<AtomicU32>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/chunks/stream", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicU32::new(0));
        let busy_left = Arc::new(AtomicU32::new(busy));
        let dropped_once = Arc::new(AtomicBool::new(false));
        let counter = Arc::clone(&connections);
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                counter.fetch_add(1, Ordering::Relaxed);
                let (busy_left, dropped_once) = (Arc::clone(&busy_left), Arc::clone(&dropped_once));
                tokio::spawn(async move {
                    let mut ws = tokio_tungstenite::accept_hdr_async(tcp, select_subprotocol)
                        .await
                        .unwrap();
                    while let Some(Ok(Message::Binary(bytes))) = ws.next().await {
                        let Some(pb::request::Body::Put(put)) =
                            pb::Request::decode(&bytes[..]).unwrap().body
                        else {
                            continue;
                        };
                        if put.address[0] == 0xd0 && !dropped_once.swap(true, Ordering::Relaxed) {
                            return; // drop the connection mid-request
                        }
                        let (status, error) =
                            answer(&put.address, &busy_left).unwrap_or((pb::Status::Ok, ""));
                        let reply = pb::Response {
                            body: Some(pb::response::Body::Put(pb::PutResponse {
                                address: put.address,
                                status: status as i32,
                                error: error.into(),
                            })),
                        };
                        ws.send(Message::Binary(reply.encode_to_vec().into()))
                            .await
                            .unwrap();
                    }
                });
            }
        });
        (url, connections)
    }

    fn addr(first: u8) -> [u8; 32] {
        let mut a = [7u8; 32];
        a[0] = first;
        a
    }

    #[tokio::test]
    async fn maps_the_relays_answers() {
        let (url, connections) = fake_relay(0).await;
        let client = RelayClient::new(&url, FAST).unwrap();
        assert_eq!(client.push(addr(0x01), b"data", b"stamp").await, Ok(()));
        assert_eq!(
            client.push(addr(0x02), b"data", b"stamp").await,
            Err(RelayError::Refused(
                "batch not accepted by this relay".into()
            ))
        );
        assert_eq!(
            client.push(addr(0x03), b"data", b"stamp").await,
            Err(RelayError::Refused(
                "relay quota for this batch is used up for today".into()
            ))
        );
        // One connection carried all of them, refusals included.
        assert_eq!(connections.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn busy_is_retried_and_concurrent_pushes_share_the_socket() {
        let (url, connections) = fake_relay(2).await;
        let client = Arc::new(RelayClient::new(&url, FAST).unwrap());
        assert_eq!(client.push(addr(0x04), b"d", b"s").await, Ok(()));
        let pushes = (0..16u8).map(|n| {
            let client = Arc::clone(&client);
            tokio::spawn(async move {
                let mut a = addr(0x01);
                a[1] = n;
                client.push(a, b"d", b"s").await
            })
        });
        for p in pushes {
            assert_eq!(p.await.unwrap(), Ok(()));
        }
        assert_eq!(connections.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_dropped_connection_is_dialled_again() {
        let (url, connections) = fake_relay(0).await;
        let client = RelayClient::new(&url, FAST).unwrap();
        assert_eq!(client.push(addr(0xd0), b"d", b"s").await, Ok(()));
        assert_eq!(connections.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn an_unreachable_relay_fails_without_falling_back() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/chunks/stream", listener.local_addr().unwrap());
        drop(listener);
        let client = RelayClient::new(&url, FAST).unwrap();
        assert!(matches!(
            client.push(addr(0x01), b"d", b"s").await,
            Err(RelayError::Unreachable(_))
        ));
    }

    #[test]
    fn relay_urls() {
        for ok in [
            "wss://relay.example/chunks/stream",
            "wss://relay.example:8443/v1/chunks/stream",
            "ws://127.0.0.1:1735/chunks/stream",
            "ws://localhost:1735/chunks/stream",
        ] {
            assert_eq!(validate_relay_url(ok), Ok(()), "{ok}");
        }
        for bad in [
            "ws://relay.example/chunks/stream",
            "https://relay.example/chunks/stream",
            "wss://relay.example/",
            "relay.example",
        ] {
            assert!(validate_relay_url(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn routes_survive_a_restart() {
        let dir = std::env::temp_dir().join(format!("ant-relay-routes-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let routes = RelayRoutes::default();
        assert!(
            routes
                .set([1; 32], Some("wss://a.example/chunks/stream"))
                .is_err(),
            "not loaded yet"
        );
        assert_eq!(routes.load(&dir), Ok(0));
        routes
            .set([1; 32], Some("wss://a.example/chunks/stream"))
            .unwrap();
        routes
            .set([2; 32], Some("wss://a.example/chunks/stream"))
            .unwrap();
        routes
            .set([3; 32], Some("wss://b.example/chunks/stream"))
            .unwrap();
        assert!(routes
            .set([4; 32], Some("ws://b.example/chunks/stream"))
            .is_err());
        routes.set([3; 32], None).unwrap();
        // Batches on one relay share its client.
        assert!(Arc::ptr_eq(
            &routes.client_for(&[1; 32]).unwrap(),
            &routes.client_for(&[2; 32]).unwrap()
        ));

        let reloaded = RelayRoutes::default();
        assert_eq!(reloaded.load(&dir), Ok(2));
        assert_eq!(
            reloaded.url_for(&[1; 32]).as_deref(),
            Some("wss://a.example/chunks/stream")
        );
        assert_eq!(reloaded.url_for(&[3; 32]), None);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
