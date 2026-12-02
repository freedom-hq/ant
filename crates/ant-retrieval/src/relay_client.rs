//! Relay upload mode, the client side (issue #345).
//!
//! A batch can be bound to a relay: an operator-run node that speaks
//! `bee-chunk-stream-v1` on `/chunks/stream`, takes chunks this node stamped
//! itself, pushes them and pays the network (relay mode in `ant-gateway`,
//! #346). Uploads stamped with such a batch go to the relay instead of
//! pushsync, so this node needs no chequebook and no tokens.
//!
//! - One WebSocket per relay, opened on first use and re-opened after it
//!   drops, goes silent ([`RelayTiming::idle_timeout`]) or leaves a chunk
//!   unanswered past [`RelayTiming::reply_timeout`]. Replies are matched to
//!   requests by chunk address, with one request per address in flight.
//!   One dial at a time: concurrent pushes wait for the dial in progress
//!   and share its outcome.
//! - `BUSY`, other errors and connection failures are retried with backoff
//!   within [`RelayTiming::retry_budget`]; a refusal (`BAD_REQUEST`, `UNAVAILABLE`: unlisted
//!   batch, bad stamp, quota used up) is not.
//! - There is no fallback to a direct push: a node that relays usually
//!   can't pay for one. A relay that stays down fails the push as
//!   [`RelayError::Unreachable`], which upload jobs retry later.
//!
//! Which batch uses which relay is kept in `<postage dir>/relays.json`
//! ([`RelayRoutes`]), next to the batches' issuer files.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{FutureExt, SinkExt, StreamExt};
use prost::Message as _;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::task::AbortHandle;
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
    /// its own push is done, so this is generous. A reply that doesn't
    /// come in time closes the connection: the relay may still answer
    /// later, and that late answer must not reach a newer request.
    pub reply_timeout: Duration,
    /// How often this client pings the relay.
    pub ping_period: Duration,
    /// No frame at all from the relay (replies, pings, pongs) for this
    /// long closes the connection, so a silent or half-open socket is
    /// re-dialled instead of reused. The relay pings every 60 s itself
    /// and answers this client's pings.
    pub idle_timeout: Duration,
    /// Attempts per chunk, the first included.
    pub attempts: u32,
    /// The wait before the second attempt; doubled after each.
    pub first_backoff: Duration,
    /// No new attempt starts once this long has passed since the push
    /// began (counting the backoff before it). This bounds when attempts
    /// start, not when the push ends: the last one can still take its own
    /// `connect_timeout` (or, if it got as far as sending, its
    /// `reply_timeout`). Against a relay that can't be reached, a push
    /// fails as [`RelayError::Unreachable`] within `retry_budget +
    /// connect_timeout`, about 90 s at the defaults (attempt 6 would start
    /// at about 106 s), inside the 2 min that the gateway and upload jobs
    /// give a push.
    pub retry_budget: Duration,
}

impl Default for RelayTiming {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(15),
            reply_timeout: Duration::from_secs(300),
            ping_period: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(120),
            attempts: 6,
            first_backoff: Duration::from_secs(1),
            retry_budget: Duration::from_secs(90),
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
    conn: Arc<Mutex<Slot>>,
}

/// One open connection: the queue its writer sends from, and what its
/// reader hands replies to.
#[derive(Debug)]
struct Conn {
    outgoing: mpsc::Sender<Vec<u8>>,
    shared: Arc<Shared>,
    tasks: [AbortHandle; 2],
}

#[derive(Debug)]
struct Shared {
    pending: Mutex<Pending>,
    /// Woken when an address's request is answered or dropped, and when
    /// the connection closes.
    freed: Notify,
}

/// The requests waiting for a reply, by chunk address. Replies carry no
/// request id and the relay answers out of order, so a connection has at
/// most one request per address in flight; another push of the same
/// address waits for that one to be answered.
///
/// A request whose caller went away after sending it stays here until its
/// reply comes (its receiver is gone, so the reply is dropped), so that
/// reply can't be taken for a newer request.
#[derive(Debug)]
struct Pending {
    /// `false` once the connection closed. Read and cleared under the same
    /// lock as `waiters`, so no request is added after the close dropped
    /// them all.
    open: bool,
    waiters: HashMap<[u8; 32], Waiter>,
    next_id: u64,
}

#[derive(Debug)]
struct Waiter {
    id: u64,
    reply: oneshot::Sender<pb::PutResponse>,
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Pending> {
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn is_open(&self) -> bool {
        self.lock().open
    }

    /// Mark the connection closed and drop every waiter, which tells them
    /// it is gone.
    fn close(&self) {
        {
            let mut pending = self.lock();
            pending.open = false;
            pending.waiters.clear();
        }
        self.freed.notify_waiters();
    }
}

impl Conn {
    /// Close the connection now: fail its waiters and stop both tasks,
    /// which drops the socket.
    fn close(&self) {
        self.shared.close();
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// An address's slot in [`Pending`], held by one push. Dropped before its
/// request was sent (the push failed or its caller went away), it frees
/// the slot; once sent, the reply or the connection's close frees it.
struct Claim<'a> {
    shared: &'a Shared,
    address: [u8; 32],
    id: u64,
    sent: bool,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        if self.sent {
            return;
        }
        {
            let mut pending = self.shared.lock();
            if pending
                .waiters
                .get(&self.address)
                .is_some_and(|w| w.id == self.id)
            {
                pending.waiters.remove(&self.address);
            }
        }
        self.shared.freed.notify_waiters();
    }
}

impl RelayClient {
    pub fn new(url: &str, timing: RelayTiming) -> Result<Self, RelayError> {
        validate_relay_url(url)?;
        let tls = url.starts_with("wss://").then(tls_config);
        Ok(Self {
            url: url.to_string(),
            timing,
            tls,
            conn: Arc::default(),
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
        let started = tokio::time::Instant::now();
        let mut backoff = self.timing.first_backoff;
        let mut attempt = 1;
        loop {
            match self.push_once(address, data, stamp).await {
                Ok(()) => return Ok(()),
                Err(e @ (RelayError::Refused(_) | RelayError::InvalidUrl(_))) => return Err(e),
                Err(e) if attempt >= self.timing.attempts => return Err(e),
                Err(e) if started.elapsed() + backoff > self.timing.retry_budget => return Err(e),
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
        let (mut claim, rx) = self.claim(&conn, address).await?;
        let request = pb::Request {
            body: Some(pb::request::Body::Put(pb::PutRequest {
                address: address.to_vec(),
                data: data.to_vec(),
                stamp: stamp.to_vec(),
                batch_id: Vec::new(),
            })),
        };
        if conn.outgoing.send(request.encode_to_vec()).await.is_err() {
            conn.close();
            return Err(RelayError::Unreachable("the connection closed".into()));
        }
        claim.sent = true;
        let put = match tokio::time::timeout(self.timing.reply_timeout, rx).await {
            Err(_) => {
                // The relay may still answer; on a new connection that late
                // reply can't be mistaken for a later request's. A silent
                // or half-open socket is re-dialled by the retry.
                conn.close();
                return Err(RelayError::Unreachable(format!(
                    "no reply within {:?}",
                    self.timing.reply_timeout
                )));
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

    /// Take `address`'s slot on `conn`, waiting while an earlier request
    /// for the same address is in flight there. Only a request that holds
    /// the slot for a whole `reply_timeout` (one its caller gave up on, so
    /// nothing else times it out) closes the connection; a queue of
    /// requests each answered in time doesn't.
    async fn claim<'a>(
        &self,
        conn: &'a Conn,
        address: [u8; 32],
    ) -> Result<(Claim<'a>, oneshot::Receiver<pb::PutResponse>), RelayError> {
        let mut occupant = None;
        let mut deadline = tokio::time::Instant::now();
        loop {
            let freed = conn.shared.freed.notified();
            tokio::pin!(freed);
            {
                let mut pending = conn.shared.lock();
                if !pending.open {
                    return Err(RelayError::Unreachable("the connection closed".into()));
                }
                let Some(holder) = pending.waiters.get(&address).map(|w| w.id) else {
                    pending.next_id += 1;
                    let id = pending.next_id;
                    let (reply, rx) = oneshot::channel();
                    pending.waiters.insert(address, Waiter { id, reply });
                    let claim = Claim {
                        shared: &conn.shared,
                        address,
                        id,
                        sent: false,
                    };
                    return Ok((claim, rx));
                };
                if occupant != Some(holder) {
                    occupant = Some(holder);
                    deadline = tokio::time::Instant::now() + self.timing.reply_timeout;
                }
                // Registered before the lock is released, so a wake-up
                // between here and the await isn't lost.
                freed.as_mut().enable();
            }
            if tokio::time::timeout_at(deadline, freed).await.is_err() {
                conn.close();
                return Err(RelayError::Unreachable(format!(
                    "an earlier request for this chunk got no reply within {:?}",
                    self.timing.reply_timeout
                )));
            }
        }
    }

    /// The open connection, or a new one. One dial at a time: a push
    /// that finds a dial in progress waits for it and shares its outcome,
    /// a failure included, so against a relay that never completes the
    /// handshake concurrent pushes don't each spend a `connect_timeout`
    /// one after another. The dial runs in its own task, so it finishes
    /// (and frees the slot) even if every push waiting on it gives up.
    async fn connection(&self) -> Result<Arc<Conn>, RelayError> {
        let dial = {
            let mut slot = lock_slot(&self.conn);
            match &slot.state {
                SlotState::Open(conn) if conn.shared.is_open() => return Ok(Arc::clone(conn)),
                SlotState::Dialing { dial, .. } => dial.clone(),
                SlotState::Idle | SlotState::Open(_) => {
                    slot.next_dial += 1;
                    let id = slot.next_dial;
                    let task = tokio::spawn(dial(
                        self.url.clone(),
                        self.timing,
                        self.tls.clone(),
                        Arc::clone(&self.conn),
                        id,
                    ));
                    let dial = async move {
                        task.await.unwrap_or_else(|e| {
                            Err(RelayError::Unreachable(format!("dialling failed: {e}")))
                        })
                    }
                    .boxed()
                    .shared();
                    slot.state = SlotState::Dialing {
                        id,
                        dial: dial.clone(),
                    };
                    dial
                }
            }
        };
        let conn = dial.await?;
        // A dial that finished a while ago may hand back a connection
        // that has closed since.
        if conn.shared.is_open() {
            Ok(conn)
        } else {
            Err(RelayError::Unreachable("the connection closed".into()))
        }
    }
}

type Dial = futures::future::Shared<BoxFuture<'static, Result<Arc<Conn>, RelayError>>>;

/// A [`RelayClient`]'s connection: none, open, or being dialled.
#[derive(Default)]
struct Slot {
    state: SlotState,
    next_dial: u64,
}

#[derive(Default)]
enum SlotState {
    #[default]
    Idle,
    Open(Arc<Conn>),
    Dialing {
        id: u64,
        dial: Dial,
    },
}

impl std::fmt::Debug for Slot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self.state {
            SlotState::Idle => "Idle",
            SlotState::Open(_) => "Open",
            SlotState::Dialing { .. } => "Dialing",
        })
    }
}

fn lock_slot(slot: &Mutex<Slot>) -> std::sync::MutexGuard<'_, Slot> {
    slot.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Dial `url` and put the outcome in `slot`, unless the slot has moved on
/// to another dial since dial `id` started.
async fn dial(
    url: String,
    timing: RelayTiming,
    tls: Option<Arc<rustls::ClientConfig>>,
    slot: Arc<Mutex<Slot>>,
    id: u64,
) -> Result<Arc<Conn>, RelayError> {
    let result = connect(&url, timing, tls.as_ref()).await.map(Arc::new);
    let mut slot = lock_slot(&slot);
    if matches!(slot.state, SlotState::Dialing { id: current, .. } if current == id) {
        slot.state = match &result {
            Ok(conn) => SlotState::Open(Arc::clone(conn)),
            Err(_) => SlotState::Idle,
        };
    }
    result
}

/// Open a connection to `url`: the WebSocket handshake, then the writer
/// (requests and pings) and reader (replies) tasks.
async fn connect(
    url: &str,
    timing: RelayTiming,
    tls: Option<&Arc<rustls::ClientConfig>>,
) -> Result<Conn, RelayError> {
    let mut request = url
        .into_client_request()
        .map_err(|e| RelayError::InvalidUrl(e.to_string()))?;
    request.headers_mut().insert(
        SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(pb::SUBPROTOCOL),
    );
    let connector = tls.map(|c| tokio_tungstenite::Connector::Rustls(Arc::clone(c)));
    let handshake =
        tokio_tungstenite::connect_async_tls_with_config(request, None, false, connector);
    let (ws, response) = tokio::time::timeout(timing.connect_timeout, handshake)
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
            url,
            pb::SUBPROTOCOL
        )));
    }
    info!(target: "ant_retrieval::relay", relay = %url, "connected to relay");

    let (mut sink, mut stream) = ws.split();
    let (outgoing, mut queue) = mpsc::channel::<Vec<u8>>(256);
    let shared = Arc::new(Shared {
        pending: Mutex::new(Pending {
            open: true,
            waiters: HashMap::new(),
            next_id: 0,
        }),
        freed: Notify::new(),
    });

    let writer_shared = Arc::clone(&shared);
    let ping_period = timing.ping_period;
    let writer = tokio::spawn(async move {
        let mut ping =
            tokio::time::interval_at(tokio::time::Instant::now() + ping_period, ping_period);
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let message = tokio::select! {
                biased;
                bytes = queue.recv() => match bytes {
                    Some(bytes) => Message::Binary(bytes.into()),
                    None => break,
                },
                _ = ping.tick() => Message::Ping(Vec::new().into()),
            };
            if sink.send(message).await.is_err() {
                break;
            }
        }
        writer_shared.close();
        let _ = sink.close().await;
    })
    .abort_handle();

    let reader_shared = Arc::clone(&shared);
    let reader_stops_writer = writer.clone();
    let (url, idle_timeout) = (url.to_string(), timing.idle_timeout);
    let reader = tokio::spawn(async move {
        loop {
            let bytes = match tokio::time::timeout(idle_timeout, stream.next()).await {
                Err(_) => {
                    debug!(target: "ant_retrieval::relay", relay = %url, "relay silent for {idle_timeout:?}; closing the connection");
                    break;
                }
                Ok(Some(Ok(Message::Binary(bytes)))) => bytes,
                Ok(None | Some(Ok(Message::Close(_)) | Err(_))) => break,
                // Pings are answered by tungstenite itself; any frame
                // shows the relay is there.
                Ok(Some(Ok(_))) => continue,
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
            let waiter = reader_shared.lock().waiters.remove(&address);
            if let Some(waiter) = waiter {
                let _ = waiter.reply.send(put);
                reader_shared.freed.notify_waiters();
            }
        }
        reader_shared.close();
        reader_stops_writer.abort();
        debug!(target: "ant_retrieval::relay", relay = %url, "relay connection closed");
    })
    .abort_handle();

    Ok(Conn {
        outgoing,
        shared,
        tasks: [writer, reader],
    })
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
    /// Held by [`RelayRoutes::load`] and [`RelayRoutes::set`] for a whole
    /// change, so they don't interleave; `inner` is only locked to read or
    /// swap the map, never across the file I/O, so pushes looking up
    /// their relay never wait on the disk.
    changing: Arc<Mutex<()>>,
    timing: RelayTiming,
}

#[derive(Debug, Default)]
struct Routes {
    by_batch: HashMap<[u8; 32], Arc<RelayClient>>,
    file: Option<PathBuf>,
    /// The postage directory whose `relays.json` failed to load, and why.
    /// [`RelayRoutes::set`] tries that file again rather than writing over
    /// it: the bindings it holds are unknown, not empty.
    failed: Option<(PathBuf, String)>,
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
            changing: Arc::default(),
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
        let _changing = self
            .changing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let loaded = self.read_file(postage_dir);
        let mut routes = self.inner.write().expect("relay routes lock");
        match loaded {
            Ok((path, by_batch)) => {
                let n = by_batch.len();
                routes.by_batch = by_batch;
                routes.file = Some(path);
                routes.failed = None;
                Ok(n)
            }
            Err(e) => {
                routes.failed = Some((postage_dir.to_path_buf(), e.clone()));
                Err(e)
            }
        }
    }

    /// Parse `<postage_dir>/relays.json` into its bindings.
    #[allow(clippy::type_complexity)]
    fn read_file(
        &self,
        postage_dir: &Path,
    ) -> Result<(PathBuf, HashMap<[u8; 32], Arc<RelayClient>>), String> {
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
                let c = Arc::new(
                    RelayClient::new(&url, self.timing)
                        .map_err(|e| format!("{}: {e}", path.display()))?,
                );
                by_url.insert(url.clone(), Arc::clone(&c));
                c
            };
            by_batch.insert(id, client);
        }
        Ok((path, by_batch))
    }

    /// Bind `batch` to `url`, or unbind it with `None`, and save. This
    /// writes the file, so call it off the async runtime's worker threads
    /// (`spawn_blocking`).
    pub fn set(&self, batch: [u8; 32], url: Option<&str>) -> Result<(), String> {
        let _changing = self
            .changing
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (path, mut by_batch) = {
            let mut routes = self.inner.write().expect("relay routes lock");
            if routes.file.is_none() {
                // A file that failed to load is read again, so fixing it
                // needs no restart; until it reads, it isn't overwritten.
                let Some((dir, _)) = routes.failed.clone() else {
                    return Err("relay routes are not loaded (no postage directory yet)".into());
                };
                drop(routes);
                let (path, by_batch) = self.read_file(&dir).map_err(|e| {
                    format!("relay routes failed to load, so none can be changed; fix or remove the file: {e}")
                })?;
                routes = self.inner.write().expect("relay routes lock");
                routes.by_batch = by_batch;
                routes.file = Some(path);
                routes.failed = None;
            }
            let path = routes.file.clone().expect("loaded above");
            (path, routes.by_batch.clone())
        };
        match url {
            Some(url) => {
                let shared = by_batch.values().find(|c| c.url() == url).cloned();
                let client = match shared {
                    Some(c) => c,
                    None => {
                        Arc::new(RelayClient::new(url, self.timing).map_err(|e| e.to_string())?)
                    }
                };
                by_batch.insert(batch, client);
            }
            None => {
                by_batch.remove(&batch);
            }
        }
        let file = RoutesFile {
            relays: by_batch
                .iter()
                .map(|(id, c)| (hex::encode(id), c.url().to_string()))
                .collect(),
        };
        let text = serde_json::to_string_pretty(&file).expect("serializable");
        let tmp = path.with_extension("json.tmp");
        // Memory only changes once the file did, so the two stay in step.
        std::fs::write(&tmp, text)
            .and_then(|()| std::fs::rename(&tmp, &path))
            .map_err(|e| format!("{}: {e}", path.display()))?;
        self.inner.write().expect("relay routes lock").by_batch = by_batch;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
    use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};

    const FAST: RelayTiming = RelayTiming {
        connect_timeout: Duration::from_secs(2),
        reply_timeout: Duration::from_secs(2),
        ping_period: Duration::from_secs(30),
        idle_timeout: Duration::from_secs(30),
        attempts: 4,
        first_backoff: Duration::from_millis(10),
        retry_budget: Duration::from_secs(60),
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

    /// A relay that accepts TCP and never completes the WebSocket
    /// handshake: concurrent pushes share one dial per attempt instead of
    /// queueing a full `connect_timeout` each behind one another.
    #[tokio::test]
    async fn pushes_share_a_dial_to_a_hung_relay() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/chunks/stream", listener.local_addr().unwrap());
        let accepted = Arc::new(AtomicU32::new(0));
        let counter = Arc::clone(&accepted);
        tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                counter.fetch_add(1, Ordering::Relaxed);
                held.push(tcp); // never answered, never closed
            }
        });
        let timing = RelayTiming {
            connect_timeout: Duration::from_millis(200),
            attempts: 3,
            ..FAST
        };
        let client = Arc::new(RelayClient::new(&url, timing).unwrap());
        let started = tokio::time::Instant::now();
        let pushes: Vec<_> = (0..16u8)
            .map(|i| {
                let client = Arc::clone(&client);
                tokio::spawn(async move {
                    let mut a = addr(0x01);
                    a[1] = i;
                    client.push(a, b"d", b"s").await
                })
            })
            .collect();
        for push in pushes {
            assert!(matches!(
                push.await.unwrap(),
                Err(RelayError::Unreachable(_))
            ));
        }
        // 3 attempts of 200 ms plus 10 + 20 ms of backoff each: about
        // 0.65 s. Serialized dials took 16 × 3 × 200 ms = 9.6 s.
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_secs(3), "took {elapsed:?}");
        let dials = accepted.load(Ordering::Relaxed);
        assert!(dials <= 6, "{dials} handshakes for 16 pushes × 3 attempts");
    }

    /// The retry budget stops new attempts: a push against a hung relay
    /// with many attempts left still gives up once the budget is spent.
    #[tokio::test]
    async fn the_retry_budget_bounds_a_push() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/chunks/stream", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                held.push(listener.accept().await.unwrap().0);
            }
        });
        let timing = RelayTiming {
            connect_timeout: Duration::from_millis(200),
            attempts: 100,
            first_backoff: Duration::from_millis(50),
            retry_budget: Duration::from_millis(500),
            ..FAST
        };
        let client = RelayClient::new(&url, timing).unwrap();
        let started = tokio::time::Instant::now();
        assert!(matches!(
            client.push(addr(0x01), b"d", b"s").await,
            Err(RelayError::Unreachable(_))
        ));
        let elapsed = started.elapsed();
        // At most budget + one connect_timeout.
        assert!(elapsed < Duration::from_millis(900), "took {elapsed:?}");
    }

    /// A relay that answers each Put on its own task, so out of order, by
    /// its stamp: `slow` is `OK` after 200 ms, `bad` is `BAD_REQUEST` at
    /// once and `slow-bad` after 400 ms, `never` is never answered, anything else is `OK`. With
    /// `silent`, it completes the handshake and then never reads or writes
    /// again, like a half-open connection. Returns its URL and the number
    /// of connections it accepted.
    async fn stamp_relay(silent: bool) -> (String, Arc<AtomicU32>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/chunks/stream", listener.local_addr().unwrap());
        let connections = Arc::new(AtomicU32::new(0));
        let counter = Arc::clone(&connections);
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                counter.fetch_add(1, Ordering::Relaxed);
                tokio::spawn(async move {
                    let ws = tokio_tungstenite::accept_hdr_async(tcp, select_subprotocol)
                        .await
                        .unwrap();
                    if silent {
                        let _held = ws;
                        return std::future::pending::<()>().await;
                    }
                    let (mut sink, mut stream) = ws.split();
                    let (tx, mut rx) = mpsc::unbounded_channel::<pb::PutResponse>();
                    tokio::spawn(async move {
                        while let Some(put) = rx.recv().await {
                            let reply = pb::Response {
                                body: Some(pb::response::Body::Put(put)),
                            };
                            if sink
                                .send(Message::Binary(reply.encode_to_vec().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    });
                    while let Some(Ok(message)) = stream.next().await {
                        let Message::Binary(bytes) = message else {
                            continue;
                        };
                        let Some(pb::request::Body::Put(put)) =
                            pb::Request::decode(&bytes[..]).unwrap().body
                        else {
                            continue;
                        };
                        let tx = tx.clone();
                        tokio::spawn(async move {
                            let (status, error) = match &put.stamp[..] {
                                b"slow" => {
                                    tokio::time::sleep(Duration::from_millis(200)).await;
                                    (pb::Status::Ok, "")
                                }
                                b"bad" => (pb::Status::BadRequest, "batch not accepted"),
                                b"slow-bad" => {
                                    tokio::time::sleep(Duration::from_millis(400)).await;
                                    (pb::Status::BadRequest, "batch not accepted")
                                }
                                b"never" => return,
                                _ => (pb::Status::Ok, ""),
                            };
                            let _ = tx.send(pb::PutResponse {
                                address: put.address,
                                status: status as i32,
                                error: error.into(),
                            });
                        });
                    }
                });
            }
        });
        (url, connections)
    }

    #[tokio::test]
    async fn a_silent_relay_is_dialled_again() {
        let (url, connections) = stamp_relay(true).await;
        let timing = RelayTiming {
            reply_timeout: Duration::from_secs(30),
            ping_period: Duration::from_millis(100),
            idle_timeout: Duration::from_millis(300),
            attempts: 2,
            ..FAST
        };
        let client = RelayClient::new(&url, timing).unwrap();
        let started = std::time::Instant::now();
        assert!(matches!(
            client.push(addr(0x01), b"d", b"s").await,
            Err(RelayError::Unreachable(_))
        ));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "waited {:?}, not the idle timeout",
            started.elapsed()
        );
        // Each attempt had its own connection, and so does the next push.
        assert_eq!(connections.load(Ordering::Relaxed), 2);
        let _ = client.push(addr(0x01), b"d", b"s").await;
        assert_eq!(connections.load(Ordering::Relaxed), 4);
    }

    #[tokio::test]
    async fn an_unanswered_chunk_closes_the_connection() {
        let (url, connections) = stamp_relay(false).await;
        let timing = RelayTiming {
            reply_timeout: Duration::from_millis(300),
            attempts: 1,
            ..FAST
        };
        let client = RelayClient::new(&url, timing).unwrap();
        assert_eq!(
            client.push(addr(0x01), b"d", b"never").await,
            Err(RelayError::Unreachable("no reply within 300ms".into()))
        );
        // The same chunk again gets its own reply, on a new connection, not
        // the stale request's waiter.
        assert_eq!(client.push(addr(0x01), b"d", b"ok").await, Ok(()));
        assert_eq!(connections.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn concurrent_pushes_of_one_address_keep_their_own_replies() {
        let (url, connections) = stamp_relay(false).await;
        let client = Arc::new(RelayClient::new(&url, FAST).unwrap());
        // Batch X's push is answered slowly with OK, batch Y's at once with
        // BAD_REQUEST; the relay's replies carry only the address.
        let x = {
            let client = Arc::clone(&client);
            tokio::spawn(async move { client.push(addr(0x01), b"d", b"slow").await })
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let y = client.push(addr(0x01), b"d", b"bad").await;
        assert_eq!(x.await.unwrap(), Ok(()));
        assert_eq!(y, Err(RelayError::Refused("batch not accepted".into())));
        assert_eq!(connections.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_push_given_up_after_sending_keeps_its_slot() {
        let (url, connections) = stamp_relay(false).await;
        let client = Arc::new(RelayClient::new(&url, FAST).unwrap());
        // Open the connection first, so the request below goes out at once.
        assert_eq!(client.push(addr(0x02), b"d", b"ok").await, Ok(()));
        // The caller goes away after the request went out; the relay
        // answers it `OK` 200 ms later.
        let gone = tokio::time::timeout(
            Duration::from_millis(50),
            client.push(addr(0x01), b"d", b"slow"),
        )
        .await;
        assert!(gone.is_err());
        // The next push of that address waits for that reply instead of
        // taking it as its own: its own answer is a refusal, 400 ms later.
        assert_eq!(
            client.push(addr(0x01), b"d", b"slow-bad").await,
            Err(RelayError::Refused("batch not accepted".into()))
        );
        assert_eq!(connections.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_queue_of_answered_pushes_keeps_the_connection() {
        let (url, connections) = stamp_relay(false).await;
        let timing = RelayTiming {
            reply_timeout: Duration::from_millis(500),
            attempts: 1,
            ..FAST
        };
        let client = Arc::new(RelayClient::new(&url, timing).unwrap());
        // Eight pushes of one chunk, each answered in 200 ms: together they
        // take longer than one reply timeout, but none of them is late.
        let pushes: Vec<_> = (0..8)
            .map(|_| {
                let client = Arc::clone(&client);
                tokio::spawn(async move { client.push(addr(0x01), b"d", b"slow").await })
            })
            .collect();
        for p in pushes {
            assert_eq!(p.await.unwrap(), Ok(()));
        }
        assert_eq!(connections.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_closed_connection_takes_no_new_requests() {
        let (url, _) = stamp_relay(false).await;
        let client = RelayClient::new(&url, FAST).unwrap();
        let conn = client.connection().await.unwrap();
        // The reader saw the close; the writer (and so `outgoing`) is
        // still up. A push holding this connection fails at once rather
        // than waiting out the reply timeout.
        conn.shared.close();
        let started = std::time::Instant::now();
        assert!(matches!(
            client.claim(&conn, addr(0x01)).await,
            Err(RelayError::Unreachable(_))
        ));
        assert!(started.elapsed() < Duration::from_millis(500));
        conn.close();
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

    /// A `relays.json` that doesn't load is not written over: binding
    /// says why it can't, and once the file is fixed binding reads it
    /// again, keeping the bindings it holds.
    #[test]
    fn a_broken_routes_file_is_reread_not_overwritten() {
        let dir =
            std::env::temp_dir().join(format!("ant-relay-routes-broken-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join(RELAYS_FILE);
        let broken = format!(
            r#"{{"relays": {{"{}": "http://a.example/chunks/stream"}}}}"#,
            hex::encode([1; 32])
        );
        std::fs::write(&file, &broken).unwrap();
        let routes = RelayRoutes::default();
        assert!(routes.load(&dir).is_err());

        let err = routes
            .set([2; 32], Some("wss://b.example/chunks/stream"))
            .unwrap_err();
        assert!(err.starts_with("relay routes failed to load"), "{err}");
        assert!(err.contains("relays.json"), "{err}");
        assert!(!err.contains("no postage directory"), "{err}");
        assert_eq!(std::fs::read_to_string(&file).unwrap(), broken);
        assert_eq!(routes.url_for(&[2; 32]), None);

        std::fs::write(&file, broken.replace("http://a.example", "wss://a.example")).unwrap();
        routes
            .set([2; 32], Some("wss://b.example/chunks/stream"))
            .unwrap();
        assert_eq!(
            routes.url_for(&[1; 32]).as_deref(),
            Some("wss://a.example/chunks/stream")
        );
        let reloaded = RelayRoutes::default();
        assert_eq!(reloaded.load(&dir), Ok(2));
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
