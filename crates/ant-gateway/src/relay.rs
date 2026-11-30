//! Relay mode (issue #346): what an operator-run relay accepts on its
//! public `/chunks/stream`.
//!
//! A relay takes chunks that other nodes stamped themselves and pushes
//! them, paying SWAP from its own chequebook, so the uploading node needs
//! no tokens (#345). Because the relay pays, it only takes chunks for
//! batches its operator funds. The operator lists them in an allowlist
//! file:
//!
//! ```json
//! { "batches": [ { "batchId": "0x…", "owner": "0x…", "depth": 22, "bucketDepth": 16,
//!                  "chunksPerSecond": 50, "maxChunksPerDay": 2000000 } ] }
//! ```
//!
//! `chunksPerSecond` and `maxChunksPerDay` are optional and override the
//! relay-wide defaults. The file is re-read when it changes, without a
//! restart; a file that doesn't parse leaves the previous list in force.
//!
//! Every pre-signed stamp is checked the way bee's `Stamp.Valid` checks
//! one, against the listed owner, depth and bucket depth: the signature
//! recovers to the owner, the stamp's bucket is the chunk's, and the index
//! fits the depth. Stamps on one connection may come from any listed
//! batch. Each batch has a token-bucket rate limit and a per-UTC-day chunk
//! quota, and its pushes are counted for the operator
//! (`GET /v0/relay` on the node's private API).
//!
//! With heal on ([`crate::relay_heal`], #347), every chunk the relay
//! pushed is read back from the network later and pushed again if it's
//! missing; `GET /v0/relay` then also counts each batch's read-backs and
//! re-pushes, which the relay pays for as well.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use ant_postage::{verify_stamp_owner, MAX_BUCKET_DEPTH, STAMP_SIZE};
use serde::{Deserialize, Serialize};

use crate::relay_heal::{HealStatus, HealUsage, RelayHeal};

/// A token bucket holds this many seconds' worth of chunks, so a batch
/// can burst briefly above its rate.
const BURST_SECS: f64 = 2.0;
/// The largest batch depth we accept in an allowlist. Batches are
/// created at 17 and above; anything past 40 is a typo.
const MAX_DEPTH: u8 = 40;

/// Relay-wide defaults for batches whose entry doesn't set its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelayLimits {
    pub chunks_per_second: u32,
    /// `None`: no daily quota.
    pub max_chunks_per_day: Option<u64>,
}

/// One listed batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayEntry {
    pub owner: [u8; 20],
    pub depth: u8,
    pub bucket_depth: u8,
    pub chunks_per_second: Option<u32>,
    pub max_chunks_per_day: Option<u64>,
}

#[derive(Debug, thiserror::Error)]
pub enum RelayError {
    #[error("relay allowlist {path}: {source}")]
    Read {
        path: String,
        source: std::io::Error,
    },
    #[error("relay allowlist {path}: {message}")]
    Invalid { path: String, message: String },
}

/// Why a chunk was refused. [`RelayReject::reply`] is what the client
/// sees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayReject {
    /// The stamp's batch isn't on the allowlist.
    NotListed,
    /// The stamp doesn't validate against the listed batch.
    BadStamp(&'static str),
    /// Over the batch's rate; retry shortly.
    RateLimited,
    /// The batch's chunks for today are used up.
    QuotaUsed,
}

impl RelayReject {
    #[must_use]
    pub fn reply(&self) -> &'static str {
        match self {
            Self::NotListed => "batch not accepted by this relay",
            Self::BadStamp(why) => why,
            Self::RateLimited => "relay rate limit for this batch, retry later",
            Self::QuotaUsed => "relay quota for this batch is used up for today",
        }
    }
}

#[derive(Debug, Default)]
struct Allowlist {
    entries: HashMap<[u8; 32], RelayEntry>,
    /// The file's modification time and length when it was read.
    stamp: Option<(SystemTime, u64)>,
    loaded_at: u64,
}

#[derive(Debug)]
struct BatchState {
    tokens: f64,
    refilled: Instant,
    day: u64,
    today: u64,
    usage: BatchUsage,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BatchUsage {
    /// Chunks the relay pushed.
    pub chunks_pushed: u64,
    /// Their payload bytes (span included).
    pub bytes_pushed: u64,
    /// Chunks the relay admitted whose push failed.
    pub chunks_failed: u64,
    /// Chunks refused for a bad stamp, the rate limit or the quota.
    pub chunks_refused: u64,
}

/// The relay's policy and counters, shared by every relay connection.
#[derive(Debug)]
pub struct RelayPolicy {
    path: PathBuf,
    limits: RelayLimits,
    allow: RwLock<Arc<Allowlist>>,
    state: Mutex<HashMap<[u8; 32], BatchState>>,
    refused_unlisted: AtomicU64,
    reload_error: Mutex<Option<String>>,
    /// Verify-and-heal of the relay's pushes (#347), when on.
    heal: OnceLock<Arc<RelayHeal>>,
    /// When the counters started (Unix seconds).
    started_at: u64,
}

impl RelayPolicy {
    /// Read the allowlist at `path`. A missing or invalid file is an
    /// error, so a misconfigured relay fails at start-up.
    pub fn load(path: impl Into<PathBuf>, limits: RelayLimits) -> Result<Self, RelayError> {
        let path = path.into();
        if limits.chunks_per_second == 0 {
            return Err(RelayError::Invalid {
                path: path.display().to_string(),
                message: "the default chunks per second must be at least 1".into(),
            });
        }
        let allow = read_allowlist(&path)?;
        Ok(Self {
            path,
            limits,
            allow: RwLock::new(Arc::new(allow)),
            state: Mutex::new(HashMap::new()),
            refused_unlisted: AtomicU64::new(0),
            reload_error: Mutex::new(None),
            heal: OnceLock::new(),
            started_at: unix_now(),
        })
    }

    /// Check every chunk this relay pushes with `heal` ([`crate::relay_heal`]).
    /// Set once; a second call is ignored.
    pub fn set_heal(&self, heal: Arc<RelayHeal>) {
        let _ = self.heal.set(heal);
    }

    #[must_use]
    pub fn heal(&self) -> Option<&Arc<RelayHeal>> {
        self.heal.get()
    }

    /// Re-read the allowlist if the file changed. On an error the
    /// previous list stays in force and the error is reported in
    /// [`RelayPolicy::status`].
    pub fn reload_if_changed(&self) -> Result<bool, RelayError> {
        let current = self.allow.read().expect("relay allowlist lock").stamp;
        if file_stamp(&self.path).ok() == current && current.is_some() {
            return Ok(false);
        }
        match read_allowlist(&self.path) {
            Ok(list) => {
                let n = list.entries.len();
                *self.allow.write().expect("relay allowlist lock") = Arc::new(list);
                *self.reload_error.lock().expect("relay lock") = None;
                tracing::info!(target: "ant_gateway", batches = n, "relay allowlist reloaded");
                Ok(true)
            }
            Err(e) => {
                *self.reload_error.lock().expect("relay lock") = Some(e.to_string());
                Err(e)
            }
        }
    }

    /// Re-read the allowlist every `every` until the process ends.
    pub async fn watch(self: Arc<Self>, every: Duration) {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if let Err(e) = self.reload_if_changed() {
                tracing::warn!(target: "ant_gateway", error = %e, "relay allowlist not reloaded; keeping the previous list");
            }
        }
    }

    /// Admit a pre-signed chunk, or say why not. Admitted chunks count
    /// towards the batch's rate and quota.
    pub fn admit(
        &self,
        address: &[u8; 32],
        stamp: &[u8; STAMP_SIZE],
    ) -> Result<[u8; 32], RelayReject> {
        self.admit_at(address, stamp, Instant::now(), unix_now())
    }

    fn admit_at(
        &self,
        address: &[u8; 32],
        stamp: &[u8; STAMP_SIZE],
        now: Instant,
        unix: u64,
    ) -> Result<[u8; 32], RelayReject> {
        let batch: [u8; 32] = stamp[..32].try_into().expect("stamp slice");
        let allow = Arc::clone(&self.allow.read().expect("relay allowlist lock"));
        let Some(entry) = allow.entries.get(&batch) else {
            // Not counted per batch: an unlisted ID would grow the table.
            self.refused_unlisted.fetch_add(1, Ordering::Relaxed);
            return Err(RelayReject::NotListed);
        };

        let mut states = self.state.lock().expect("relay lock");
        let rate = entry
            .chunks_per_second
            .unwrap_or(self.limits.chunks_per_second);
        let capacity = f64::from(rate) * BURST_SECS;
        let state = states.entry(batch).or_insert_with(|| BatchState {
            tokens: capacity,
            refilled: now,
            day: unix / 86_400,
            today: 0,
            usage: BatchUsage::default(),
        });

        if let Err(e) = verify_stamp_owner(
            address,
            stamp,
            &entry.owner,
            entry.depth,
            entry.bucket_depth,
        ) {
            state.usage.chunks_refused += 1;
            return Err(RelayReject::BadStamp(stamp_reply(&e.to_string())));
        }

        if state.day != unix / 86_400 {
            state.day = unix / 86_400;
            state.today = 0;
        }
        let quota = entry.max_chunks_per_day.or(self.limits.max_chunks_per_day);
        if quota.is_some_and(|q| state.today >= q) {
            state.usage.chunks_refused += 1;
            return Err(RelayReject::QuotaUsed);
        }

        let elapsed = now.saturating_duration_since(state.refilled).as_secs_f64();
        state.tokens = (state.tokens + elapsed * f64::from(rate)).min(capacity);
        state.refilled = now;
        if state.tokens < 1.0 {
            state.usage.chunks_refused += 1;
            return Err(RelayReject::RateLimited);
        }
        state.tokens -= 1.0;
        state.today += 1;
        Ok(batch)
    }

    /// Count an admitted chunk's push.
    pub fn record(&self, batch: &[u8; 32], bytes: usize, pushed: bool) {
        let mut states = self.state.lock().expect("relay lock");
        if let Some(state) = states.get_mut(batch) {
            if pushed {
                state.usage.chunks_pushed += 1;
                state.usage.bytes_pushed += bytes as u64;
            } else {
                state.usage.chunks_failed += 1;
            }
        }
    }

    /// The allowlist's state and every batch's counters, for the
    /// operator.
    #[must_use]
    pub fn status(&self) -> RelayStatus {
        let allow = Arc::clone(&self.allow.read().expect("relay allowlist lock"));
        let states = self.state.lock().expect("relay lock");
        let today = unix_now() / 86_400;
        let heal = self.heal.get();
        let mut batches: Vec<RelayBatchStatus> = states
            .iter()
            .map(|(id, s)| RelayBatchStatus {
                batch_id: hex::encode(id),
                listed: allow.entries.contains_key(id),
                chunks_today: if s.day == today { s.today } else { 0 },
                usage: s.usage,
                heal: heal.map_or_default(|h| h.usage(id)),
            })
            .collect();
        // Batches only the heal has touched since start-up: a queue left
        // from before a restart.
        for (id, h) in heal.map_or_default(|h| h.batches()) {
            if !states.contains_key(&id) {
                batches.push(RelayBatchStatus {
                    batch_id: hex::encode(id),
                    listed: allow.entries.contains_key(&id),
                    chunks_today: 0,
                    usage: BatchUsage::default(),
                    heal: h,
                });
            }
        }
        batches.sort_by(|a, b| a.batch_id.cmp(&b.batch_id));
        RelayStatus {
            started_at: self.started_at,
            allowlist: AllowlistStatus {
                path: self.path.display().to_string(),
                batches: allow.entries.len(),
                loaded_at: allow.loaded_at,
                reload_error: self.reload_error.lock().expect("relay lock").clone(),
            },
            limits: LimitsStatus {
                chunks_per_second: self.limits.chunks_per_second,
                max_chunks_per_day: self.limits.max_chunks_per_day,
            },
            refused_unlisted: self.refused_unlisted.load(Ordering::Relaxed),
            heal: heal.map(|h| h.status()),
            batches,
        }
    }
}

/// `GET /v0/relay` on the private API.
pub(crate) async fn status_route(
    axum::extract::State(handle): axum::extract::State<crate::handle::GatewayHandle>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    match &handle.relay {
        Some(policy) => axum::Json(policy.status()).into_response(),
        None => crate::error::json_error(axum::http::StatusCode::NOT_FOUND, "relay mode is off"),
    }
}

/// Anything but the relay's two routes.
pub(crate) async fn not_on_relay() -> axum::response::Response {
    crate::error::json_error(axum::http::StatusCode::NOT_FOUND, "not served on the relay")
}

/// `GET /v0/relay`.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayStatus {
    /// When the counters below started (Unix seconds): the relay's start.
    /// They live in memory, so a poller that sees this change knows they
    /// started again from zero.
    pub started_at: u64,
    pub allowlist: AllowlistStatus,
    pub limits: LimitsStatus,
    /// Chunks refused because their batch isn't listed.
    pub refused_unlisted: u64,
    /// The verify-and-heal queue; `null` when heal is off.
    pub heal: Option<HealStatus>,
    /// Every batch the relay has seen a chunk for since it started.
    pub batches: Vec<RelayBatchStatus>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AllowlistStatus {
    pub path: String,
    pub batches: usize,
    /// Unix seconds.
    pub loaded_at: u64,
    /// The last reload's error; the previous list is still in force.
    pub reload_error: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LimitsStatus {
    pub chunks_per_second: u32,
    pub max_chunks_per_day: Option<u64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RelayBatchStatus {
    pub batch_id: String,
    /// Still on the allowlist.
    pub listed: bool,
    /// Admitted today (UTC), the figure the daily quota applies to.
    pub chunks_today: u64,
    #[serde(flatten)]
    pub usage: BatchUsage,
    /// Read-backs and re-pushes, which the relay pays for too.
    #[serde(flatten)]
    pub heal: HealUsage,
}

/// The client-facing reason for a stamp `verify_stamp_owner` refused.
fn stamp_reply(error: &str) -> &'static str {
    if error.contains("owner mismatch") {
        "stamp is not signed by the batch owner"
    } else if error.contains("bucket mismatch") {
        "stamp bucket does not match the chunk address"
    } else if error.contains("invalid stamp index") {
        "stamp index is out of range for the batch depth"
    } else {
        "invalid postage stamp"
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AllowlistFile {
    batches: Vec<EntryFile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct EntryFile {
    batch_id: String,
    owner: String,
    depth: u8,
    bucket_depth: u8,
    chunks_per_second: Option<u32>,
    max_chunks_per_day: Option<u64>,
}

fn read_allowlist(path: &Path) -> Result<Allowlist, RelayError> {
    let shown = || path.display().to_string();
    let invalid = |message: String| RelayError::Invalid {
        path: shown(),
        message,
    };
    // The stamp is taken before reading, so a write racing the read
    // shows up as a change on the next check.
    let stamp = file_stamp(path).map_err(|source| RelayError::Read {
        path: shown(),
        source,
    })?;
    let text = std::fs::read_to_string(path).map_err(|source| RelayError::Read {
        path: shown(),
        source,
    })?;
    let file: AllowlistFile = serde_json::from_str(&text).map_err(|e| invalid(e.to_string()))?;
    let mut entries = HashMap::with_capacity(file.batches.len());
    for (i, e) in file.batches.into_iter().enumerate() {
        let at = |m: &str| invalid(format!("batches[{i}]: {m}"));
        let batch_id: [u8; 32] = parse_hex(&e.batch_id).ok_or_else(|| at("bad batchId"))?;
        let owner: [u8; 20] = parse_hex(&e.owner).ok_or_else(|| at("bad owner"))?;
        if e.depth > MAX_DEPTH
            || e.bucket_depth == 0
            || e.bucket_depth >= e.depth
            || e.bucket_depth > MAX_BUCKET_DEPTH
            || e.depth - e.bucket_depth > 31
        {
            return Err(at(&format!(
                "depth {} with bucketDepth {} is not a valid batch",
                e.depth, e.bucket_depth
            )));
        }
        if e.chunks_per_second == Some(0) {
            return Err(at("chunksPerSecond must be at least 1"));
        }
        let entry = RelayEntry {
            owner,
            depth: e.depth,
            bucket_depth: e.bucket_depth,
            chunks_per_second: e.chunks_per_second,
            max_chunks_per_day: e.max_chunks_per_day,
        };
        if entries.insert(batch_id, entry).is_some() {
            return Err(at("batchId is listed twice"));
        }
    }
    Ok(Allowlist {
        entries,
        stamp: Some(stamp),
        loaded_at: unix_now(),
    })
}

fn file_stamp(path: &Path) -> std::io::Result<(SystemTime, u64)> {
    let meta = std::fs::metadata(path)?;
    Ok((meta.modified()?, meta.len()))
}

fn parse_hex<const N: usize>(s: &str) -> Option<[u8; N]> {
    let s = s.strip_prefix("0x").unwrap_or(s);
    let bytes = hex::decode(s).ok()?;
    bytes.try_into().ok()
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ant_postage::{sign_stamp_bytes, StampIssuer};

    const DEPTH: u8 = 20;
    const BUCKET_DEPTH: u8 = 16;
    const DAY: u64 = 86_400;

    struct Batch {
        id: [u8; 32],
        secret: [u8; 32],
        owner: [u8; 20],
        issuer: StampIssuer,
    }

    impl Batch {
        fn new(id_byte: u8) -> Self {
            let secret = ant_crypto::random_secp256k1_secret();
            let sk = k256::ecdsa::SigningKey::from_slice(&secret).unwrap();
            let owner = ant_crypto::ethereum_address_from_public_key(sk.verifying_key());
            let id = [id_byte; 32];
            Self {
                id,
                secret,
                owner,
                issuer: StampIssuer::new(id, DEPTH, BUCKET_DEPTH, true).unwrap(),
            }
        }
        fn stamp(&mut self, address: &[u8; 32]) -> [u8; STAMP_SIZE] {
            sign_stamp_bytes(&self.secret, &mut self.issuer, address).unwrap()
        }
        fn entry(&self) -> String {
            format!(
                r#"{{ "batchId": "0x{}", "owner": "0x{}", "depth": {DEPTH}, "bucketDepth": {BUCKET_DEPTH} }}"#,
                hex::encode(self.id),
                hex::encode(self.owner)
            )
        }
    }

    fn address(n: u8) -> [u8; 32] {
        let mut a = [0u8; 32];
        a[0] = n;
        a[31] = n;
        a
    }

    fn write(dir: &Path, json: &str) -> PathBuf {
        let path = dir.join("allowlist.json");
        std::fs::write(&path, json).unwrap();
        path
    }

    fn tmpdir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ant-relay-{name}-{}-{}",
            std::process::id(),
            unix_now()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    const LIMITS: RelayLimits = RelayLimits {
        chunks_per_second: 1000,
        max_chunks_per_day: None,
    };

    #[test]
    fn admits_listed_owners_and_refuses_everything_else() {
        let dir = tmpdir("admit");
        let (mut a, mut b, mut unlisted) = (Batch::new(1), Batch::new(2), Batch::new(3));
        let path = write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, a.entry(), b.entry()),
        );
        let policy = RelayPolicy::load(&path, LIMITS).unwrap();

        // Both listed batches, on one connection, with their owners' stamps.
        assert_eq!(policy.admit(&address(1), &a.stamp(&address(1))), Ok(a.id));
        assert_eq!(policy.admit(&address(2), &b.stamp(&address(2))), Ok(b.id));

        // Another batch.
        assert_eq!(
            policy.admit(&address(3), &unlisted.stamp(&address(3))),
            Err(RelayReject::NotListed)
        );
        // A listed batch ID signed by someone else.
        let mut forger = Batch::new(1);
        assert_eq!(
            policy.admit(&address(4), &forger.stamp(&address(4))),
            Err(RelayReject::BadStamp(
                "stamp is not signed by the batch owner"
            ))
        );
        // A stamp for one chunk presented with another (different bucket).
        let mut other = address(9);
        other[0] = 0xf0;
        assert_eq!(
            policy.admit(&other, &a.stamp(&address(5))),
            Err(RelayReject::BadStamp(
                "stamp bucket does not match the chunk address"
            ))
        );
        // An index past the batch's depth: listed at a shallower depth
        // than the stamps were issued for.
        let shallow = write(
            &dir,
            &format!(
                r#"{{ "batches": [ {{ "batchId": "0x{}", "owner": "0x{}", "depth": 17, "bucketDepth": 16 }} ] }}"#,
                hex::encode(a.id),
                hex::encode(a.owner)
            ),
        );
        let narrow = RelayPolicy::load(&shallow, LIMITS).unwrap();
        let addr = address(6);
        let mut stamp = a.stamp(&addr);
        stamp[36..40].copy_from_slice(&5u32.to_be_bytes()); // index 5 ≥ 2^(17-16)
        assert_eq!(
            narrow.admit(&addr, &stamp),
            Err(RelayReject::BadStamp(
                "stamp index is out of range for the batch depth"
            ))
        );

        let status = policy.status();
        assert!(status.started_at > 0 && status.started_at <= unix_now());
        assert_eq!(status.allowlist.batches, 2);
        assert_eq!(status.refused_unlisted, 1);
        let a_status = status
            .batches
            .iter()
            .find(|s| s.batch_id == hex::encode(a.id))
            .unwrap();
        assert_eq!(a_status.usage.chunks_refused, 2);
        assert_eq!(a_status.chunks_today, 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rate_limit_and_daily_quota() {
        let dir = tmpdir("limits");
        let mut a = Batch::new(1);
        let entry = a
            .entry()
            .replace(" }", r#", "chunksPerSecond": 2, "maxChunksPerDay": 6 }"#);
        let path = write(&dir, &format!(r#"{{ "batches": [ {entry} ] }}"#));
        let policy = RelayPolicy::load(&path, LIMITS).unwrap();
        let t0 = Instant::now();
        let day0 = 100 * DAY;
        let mut admit = |n: u8, at: Duration, unix: u64| {
            let addr = address(n);
            policy.admit_at(&addr, &a.stamp(&addr), t0 + at, unix)
        };
        // A burst of 2 s × 2 chunks/s, then the limit.
        for n in 0..4 {
            assert!(admit(n, Duration::ZERO, day0).is_ok(), "chunk {n}");
        }
        assert_eq!(
            admit(4, Duration::ZERO, day0),
            Err(RelayReject::RateLimited)
        );
        // Half a second refills one token.
        assert!(admit(5, Duration::from_millis(500), day0).is_ok());
        // Six admitted today: the quota is used up, whatever the rate.
        assert!(admit(6, Duration::from_secs(10), day0).is_ok());
        assert_eq!(
            admit(7, Duration::from_secs(20), day0),
            Err(RelayReject::QuotaUsed)
        );
        // A new UTC day starts a new quota.
        assert!(admit(8, Duration::from_secs(30), day0 + DAY).is_ok());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn records_pushes_per_batch() {
        let dir = tmpdir("usage");
        let mut a = Batch::new(1);
        let path = write(&dir, &format!(r#"{{ "batches": [ {} ] }}"#, a.entry()));
        let policy = RelayPolicy::load(&path, LIMITS).unwrap();
        let batch = policy.admit(&address(1), &a.stamp(&address(1))).unwrap();
        policy.record(&batch, 4104, true);
        policy.record(&batch, 4104, false);
        let usage = policy.status().batches[0].usage;
        assert_eq!(
            usage,
            BatchUsage {
                chunks_pushed: 1,
                bytes_pushed: 4104,
                chunks_failed: 1,
                chunks_refused: 0,
            }
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn reloads_a_changed_file_and_keeps_the_old_list_on_errors() {
        let dir = tmpdir("reload");
        let (mut a, mut b, c) = (Batch::new(1), Batch::new(2), Batch::new(3));
        let path = write(&dir, &format!(r#"{{ "batches": [ {} ] }}"#, a.entry()));
        let policy = RelayPolicy::load(&path, LIMITS).unwrap();
        assert!(!policy.reload_if_changed().unwrap());

        // Swap a for b and c. The length changes, so the change is seen
        // even within the file system's timestamp resolution.
        write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, b.entry(), c.entry()),
        );
        assert!(policy.reload_if_changed().unwrap());
        assert_eq!(
            policy.admit(&address(1), &a.stamp(&address(1))),
            Err(RelayReject::NotListed)
        );
        assert!(policy.admit(&address(2), &b.stamp(&address(2))).is_ok());

        // A broken file keeps the list in force and is reported.
        write(&dir, "{ not json");
        assert!(policy.reload_if_changed().is_err());
        assert!(policy.admit(&address(3), &b.stamp(&address(3))).is_ok());
        assert!(policy.status().allowlist.reload_error.is_some());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn refuses_invalid_allowlists() {
        let dir = tmpdir("invalid");
        let a = Batch::new(1);
        for (json, why) in [
            (
                format!(r#"{{ "batches": [ {}, {} ] }}"#, a.entry(), a.entry()),
                "listed twice",
            ),
            (
                format!(
                    r#"{{ "batches": [ {} ] }}"#,
                    a.entry().replace("\"depth\": 20", "\"depth\": 16")
                ),
                "not a valid batch",
            ),
            (
                format!(
                    r#"{{ "batches": [ {} ] }}"#,
                    a.entry().replace("0x0101", "0x01")
                ),
                "bad batchId",
            ),
            (
                r#"{ "batches": [], "extra": 1 }"#.to_string(),
                "unknown field",
            ),
        ] {
            let path = write(&dir, &json);
            let err = RelayPolicy::load(&path, LIMITS).unwrap_err().to_string();
            assert!(err.contains(why), "{err}");
        }
        assert!(RelayPolicy::load(dir.join("missing.json"), LIMITS).is_err());
        std::fs::remove_dir_all(dir).unwrap();
    }
}
