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
//! A batch the file gains is usually one bought moments ago, which the
//! storers refuse as "not found on-chain" until they have synced its
//! creation block (bee's confirmation window, about 70 s, then 30 s of
//! grace). The relay's pushes for it wait that window out from just
//! after the reload, as a node's own pushes do after it buys a batch, instead of
//! failing (issue #359). They wait out any failure in it, not only a
//! stamp rejection: while some storers know the batch and others don't,
//! a walk can also end in exhausted peers or a shallow receipt. A batch
//! the chain shows was created (or last diluted) longer ago than that
//! window is already known to the storers and gets no hold
//! ([`listed_batch_age`]).
//!
//! The file is polled (`antd` every 10 s), so a batch listed just now
//! can reach the relay up to one poll late. A chunk on a batch that
//! isn't listed doesn't wait for the next poll: it re-reads the file
//! first, at most once per [`MISS_RELOAD_EVERY`] across the relay
//! ([`RelayPolicy::admit_reloading`], issue #366), so a client that
//! connects a batch and uploads at once isn't refused for good.
//!
//! Every pre-signed stamp is checked the way bee's `Stamp.Valid` checks
//! one, against the listed owner, depth and bucket depth: the signature
//! recovers to the owner, the stamp's bucket is the chunk's, and the index
//! fits the depth. Stamps on one connection may come from any listed
//! batch. Each batch has a token-bucket rate limit and a per-UTC-day chunk
//! quota, and its pushes are counted for the operator
//! (`GET /v0/relay` on the node's private API).
//!
//! A chunk and its stamp travel the network together, so anyone who saw
//! one (a neighbourhood storer, a plain `ws://` wire) could replay it to
//! the relay and have the relay push and pay for it again, and spend the
//! batch's rate and quota. The relay therefore remembers every chunk and
//! stamp it admits (keyed on the chunk address and the signed stamp
//! fields: batch, index and timestamp, which is all a stamp signs) and
//! answers a repeat without a push: `OK` once the first push is stored,
//! `BUSY` while it is still in flight. The memory also holds a hash of
//! the chunk's data: a single-owner chunk's address doesn't fix its
//! content, so a different body under an address and stamp already
//! admitted (an older or newer update of the same SOC) is refused
//! (`BAD_REQUEST`, re-sign it), neither pushed again nor answered `OK`
//! for content the relay never pushed: one stamp, one push. A push the
//! node has started is remembered whether or not the client stays to
//! see it end. A failed push is held for
//! [`FAILED_HOLD`] (repeats get `BUSY`), then forgotten so the owner can
//! retry it; so a chunk whose push keeps failing costs at most one
//! attempt per hold, not the batch's whole rate. To keep
//! that memory bounded, a stamp is only admitted while its timestamp is
//! within [`STAMP_MAX_AGE`] of the relay's clock (and at most
//! [`STAMP_MAX_AHEAD`] ahead of it); a client with an older stamp re-signs
//! it, which `sign_stamp_bytes` does for the same slot with a fresh
//! timestamp. The memory holds at most [`REPLAY_MEMO_MAX`] entries
//! (about 170 MB), shared by every batch: about 278 chunks/s sustained
//! across the relay (a little under three batches at the default 100/s). When it
//! is full, new chunks get `BUSY` until entries age out, rather than
//! evicting one and reopening its replay. It is in
//! memory only: after a restart, a stamp still inside the window can be
//! replayed once more.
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

use ant_control::{ControlAck, ControlCommand};
use ant_postage::{verify_stamp_owner, MAX_BUCKET_DEPTH, STAMP_SIZE};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use crate::relay_heal::{HealStatus, HealUsage, RelayHeal};

/// A token bucket holds this many seconds' worth of chunks, so a batch
/// can burst briefly above its rate.
const BURST_SECS: f64 = 2.0;
/// The largest batch depth we accept in an allowlist. Batches are
/// created at 17 and above; anything past 40 is a typo.
const MAX_DEPTH: u8 = 40;
/// How old a stamp's timestamp may be when the relay admits it. Also
/// how long the relay remembers an admitted chunk and stamp, so a
/// replay is either remembered or too old.
pub const STAMP_MAX_AGE: Duration = Duration::from_hours(1);
/// How far ahead of the relay's clock a stamp's timestamp may be (clock
/// skew).
pub const STAMP_MAX_AHEAD: Duration = Duration::from_mins(5);
/// Bound on the replay memory, shared by every batch: one entry per
/// chunk admitted within [`STAMP_MAX_AGE`], so it is full at about 278
/// chunks/s sustained across the relay. One batch at the default 100
/// chunks/s fills about a third of it.
pub const REPLAY_MEMO_MAX: usize = 1_000_000;
/// How long a chunk and stamp whose push failed is refused (`BUSY`)
/// before its owner can retry it.
pub const FAILED_HOLD: Duration = Duration::from_secs(10);
/// How often expired replay-memory entries are swept out.
const MEMO_SWEEP_EVERY: Duration = Duration::from_secs(10);
/// How often a chunk on a batch that isn't listed may re-read the
/// allowlist ([`RelayPolicy::admit_reloading`]), across the relay, so a
/// stream of unlisted chunks doesn't turn into a stream of file reads.
pub const MISS_RELOAD_EVERY: Duration = Duration::from_secs(1);
/// How long a chunk whose re-read listed its batch waits for the node to
/// be told the batch is fresh ([`RelayPolicy::admit_reloading`]): the
/// age read ([`LISTED_AGE_TIMEOUT`]) and the node's answer. Past it the
/// chunk is admitted anyway and the note goes on in the background.
pub const MISS_ANNOUNCE_TIMEOUT: Duration = Duration::from_secs(5);

/// Tells the node a batch the allowlist gained may be fresh: reads its
/// age, then sends [`ControlCommand::NoteFreshBatch`] unless the chain
/// shows it settled. Installed by [`RelayPolicy::watch`].
type Announce = Arc<
    dyn Fn([u8; 32]) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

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
    /// The stamp's batch isn't on the allowlist, re-read for it
    /// ([`RelayPolicy::admit_reloading`]).
    NotListed,
    /// The stamp doesn't validate against the listed batch.
    BadStamp(&'static str),
    /// The stamp's timestamp is older than [`STAMP_MAX_AGE`] or more than
    /// [`STAMP_MAX_AHEAD`] in the future; re-sign it.
    StaleStamp,
    /// The same chunk and stamp are being pushed already; retry shortly.
    InFlight,
    /// The same chunk and stamp's push failed within [`FAILED_HOLD`];
    /// retry shortly.
    RecentlyFailed,
    /// The address and stamp were already admitted with different
    /// chunk data (another body of a single-owner chunk); re-sign it.
    StampReused,
    /// The replay memory is full; retry shortly.
    Busy,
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
            Self::StaleStamp => "stamp timestamp is too old or in the future, re-sign the chunk",
            Self::InFlight => "this chunk and stamp are already being pushed, retry later",
            Self::RecentlyFailed => "this chunk and stamp just failed to push, retry later",
            Self::StampReused => {
                "this stamp was already used for other data at this address, re-sign the chunk"
            }
            Self::Busy => "relay is busy, retry later",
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
    /// Chunks refused for a bad or stale stamp, a stamp already used
    /// for other data at the address, the rate limit or the quota.
    pub chunks_refused: u64,
    /// Repeats of a chunk and stamp already pushed or in flight,
    /// answered without another push (a client retry, or a replay).
    pub chunks_repeated: u64,
}

/// A stamp [`RelayPolicy::check_stamp`] passed: its batch, the batch's
/// entry, and the unix nanosecond the stamp ages out at.
type CheckedStamp = ([u8; 32], RelayEntry, u64);

/// Whether a remembered chunk and stamp's push is done.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Memo {
    InFlight,
    Pushed,
    /// Failed; remembered until [`FAILED_HOLD`] after the failure.
    Failed,
}

#[derive(Debug, Default)]
struct RelayState {
    batches: HashMap<[u8; 32], BatchState>,
    /// Admitted chunks and stamps (see the module doc and [`memo_key`]),
    /// with the unix nanosecond they are forgotten at (when the stamp
    /// ages out, or a failed push's hold ends) and the keccak256 of the
    /// chunk data admitted under them.
    memo: HashMap<[u8; 32], (Memo, u64, [u8; 32])>,
    next_sweep_ns: u64,
}

/// What [`RelayPolicy::admit`] decided for a chunk it accepts.
#[derive(Debug)]
pub enum Admission {
    /// Push it, then [`RelayTicket::finish`] the ticket.
    Push(RelayTicket),
    /// The same chunk and stamp were pushed and stored a moment ago:
    /// answer `OK` without pushing again.
    AlreadyPushed,
}

/// An admitted chunk to push. Finish it with the push's outcome once the
/// push has been handed to the node, even if the client has gone by
/// then (the node pushes regardless). Dropping it unfinished forgets
/// the chunk, which is only right before the push was sent.
#[derive(Debug)]
pub struct RelayTicket {
    policy: Arc<RelayPolicy>,
    batch: [u8; 32],
    key: [u8; 32],
    finished: bool,
}

impl RelayTicket {
    #[must_use]
    pub fn batch(&self) -> [u8; 32] {
        self.batch
    }

    /// Count the push and remember the chunk as pushed, or as failed
    /// for [`FAILED_HOLD`].
    pub fn finish(self, bytes: usize, pushed: bool) {
        self.finish_at(bytes, pushed, unix_now_ns());
    }

    fn finish_at(mut self, bytes: usize, pushed: bool, unix_ns: u64) {
        self.finished = true;
        let mut state = self.policy.state.lock().expect("relay lock");
        if let Some(m) = state.memo.get_mut(&self.key) {
            if pushed {
                m.0 = Memo::Pushed;
            } else {
                m.0 = Memo::Failed;
                m.1 = m.1.min(unix_ns.saturating_add(nanos(FAILED_HOLD)));
            }
        }
        if let Some(b) = state.batches.get_mut(&self.batch) {
            if pushed {
                b.usage.chunks_pushed += 1;
                b.usage.bytes_pushed += bytes as u64;
            } else {
                b.usage.chunks_failed += 1;
            }
        }
    }
}

impl Drop for RelayTicket {
    fn drop(&mut self) {
        if !self.finished {
            if let Ok(mut state) = self.policy.state.lock() {
                state.memo.remove(&self.key);
            }
        }
    }
}

/// The relay's policy and counters, shared by every relay connection.
pub struct RelayPolicy {
    path: PathBuf,
    limits: RelayLimits,
    allow: RwLock<Arc<Allowlist>>,
    state: Mutex<RelayState>,
    refused_unlisted: AtomicU64,
    reload_error: Mutex<Option<String>>,
    /// Held across a whole [`RelayPolicy::reload_if_changed`] (stat,
    /// read, install), so the watch and a chunk's re-read can't run one
    /// concurrently: each read lands after the previous install, so an
    /// older read never replaces a newer list and a batch is only once
    /// "added".
    reload: Mutex<()>,
    /// Run once between a reload's read and its install, by a test that
    /// parks a reload there.
    #[cfg(test)]
    after_read: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Verify-and-heal of the relay's pushes (#347), when on.
    heal: OnceLock<Arc<RelayHeal>>,
    /// When the counters started (Unix seconds).
    started_at: u64,
    /// Set by [`RelayPolicy::watch`].
    announce: OnceLock<Announce>,
    /// When a chunk on an unlisted batch last re-read the allowlist
    /// ([`RelayPolicy::admit_reloading`]). Held across that reload, so
    /// unlisted chunks arriving meanwhile wait for it and see its list.
    miss_reload: tokio::sync::Mutex<Option<Instant>>,
    /// The batches a chunk's re-read is announcing: the chunk's own,
    /// set before the re-read, and every other batch it adds, set before
    /// the new list is installed. Cleared once the node was told of them
    /// all (or the re-read found nothing). A chunk on one of them that
    /// sees it listed meanwhile still waits on `miss_reload`, so it isn't
    /// pushed before the node holds the batch's pushes (#359).
    miss_pending: Mutex<Vec<[u8; 32]>>,
}

/// Clears [`RelayPolicy::miss_pending`] when a re-read ends, however it
/// ends (a dropped chunk included). Re-reads are serialized by
/// `miss_reload`, so the whole set is this one's.
struct MissPending<'a>(&'a Mutex<Vec<[u8; 32]>>);

impl Drop for MissPending<'_> {
    fn drop(&mut self) {
        self.0.lock().expect("relay lock").clear();
    }
}

impl std::fmt::Debug for RelayPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayPolicy")
            .field("path", &self.path)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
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
            state: Mutex::new(RelayState::default()),
            refused_unlisted: AtomicU64::new(0),
            reload_error: Mutex::new(None),
            reload: Mutex::new(()),
            #[cfg(test)]
            after_read: Mutex::new(None),
            heal: OnceLock::new(),
            started_at: unix_now(),
            announce: OnceLock::new(),
            miss_reload: tokio::sync::Mutex::new(None),
            miss_pending: Mutex::new(Vec::new()),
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

    /// Re-read the allowlist if the file changed: `None` if it didn't,
    /// otherwise the batches the new list has and the previous one
    /// didn't. On an error the previous list stays in force and the error
    /// is reported in [`RelayPolicy::status`].
    ///
    /// Calls are serialized (the watch's poll and a chunk's re-read on a
    /// miss can otherwise overlap): the file is read and installed under
    /// one lock, so the list in force is always from the latest read.
    pub fn reload_if_changed(&self) -> Result<Option<Vec<[u8; 32]>>, RelayError> {
        self.reload_marking(|_| {})
    }

    /// [`RelayPolicy::reload_if_changed`], calling `before_install` with
    /// the added batches after the read and before the new list is
    /// installed, so nothing can see one listed before it ran.
    fn reload_marking(
        &self,
        before_install: impl FnOnce(&[[u8; 32]]),
    ) -> Result<Option<Vec<[u8; 32]>>, RelayError> {
        let _reload = self.reload.lock().expect("relay reload lock");
        let current = self.allow.read().expect("relay allowlist lock").stamp;
        if file_stamp(&self.path).ok() == current && current.is_some() {
            return Ok(None);
        }
        match read_allowlist(&self.path) {
            Ok(list) => {
                #[cfg(test)]
                {
                    let hook = self.after_read.lock().expect("relay lock").take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
                let n = list.entries.len();
                let mut allow = self.allow.write().expect("relay allowlist lock");
                let mut added: Vec<[u8; 32]> = list
                    .entries
                    .keys()
                    .filter(|id| !allow.entries.contains_key(*id))
                    .copied()
                    .collect();
                added.sort_unstable();
                before_install(&added);
                *allow = Arc::new(list);
                drop(allow);
                *self.reload_error.lock().expect("relay lock") = None;
                tracing::info!(target: "ant_gateway", batches = n, added = added.len(), "relay allowlist reloaded");
                Ok(Some(added))
            }
            Err(e) => {
                *self.reload_error.lock().expect("relay lock") = Some(e.to_string());
                Err(e)
            }
        }
    }

    /// Re-read the allowlist every `every` until the process ends.
    ///
    /// A batch the list gains is usually one its operator bought moments
    /// ago, which the storers don't know yet: they refuse its stamps as
    /// "not found on-chain" for bee's confirmation window, about 70 s
    /// after its creation block (issue #359). Each one is sent to the
    /// node on `commands` as [`ControlCommand::NoteFreshBatch`], so the
    /// node's pushes wait that window out, as for a batch it bought
    /// itself, instead of failing. The window runs from the note, which
    /// follows the reload (by the age read below, at most
    /// [`LISTED_AGE_TIMEOUT`]) and so the buy: it never ends early. Batches listed
    /// when the relay starts aren't sent.
    ///
    /// Not every batch an operator adds was just bought. Each one's age
    /// is asked of `age` first ([`listed_batch_age`] against the node's
    /// chain RPC, bounded by [`LISTED_AGE_TIMEOUT`]); one the chain shows
    /// is older than the window isn't sent, so its failures (a genuine
    /// "not found on-chain" included) answer at once instead of after
    /// the ~100 s hold. Anything short of that answer (no RPC, a failed
    /// or stalled read, a batch the backend doesn't show yet) sends it,
    /// so a lagging RPC never strips the hold from a batch that needs
    /// it. Each added batch is checked and sent in a task of its own, so
    /// several added at once don't queue behind each other's reads.
    ///
    /// The same check-and-send runs for the batches that a chunk's own
    /// re-read finds ([`RelayPolicy::admit_reloading`]); that chunk, and
    /// any chunk on one of them meanwhile, waits for it, so its push is
    /// held.
    pub async fn watch<A, F>(
        self: Arc<Self>,
        every: Duration,
        commands: mpsc::Sender<ControlCommand>,
        age: A,
    ) where
        A: Fn([u8; 32]) -> F + Send + Sync + 'static,
        F: std::future::Future<Output = ListedBatchAge> + Send + 'static,
    {
        let age = Arc::new(age);
        let announce: Announce = Arc::new(move |batch_id| {
            let (age, commands) = (age.clone(), commands.clone());
            Box::pin(async move {
                match age(batch_id).await {
                    ListedBatchAge::Settled => {
                        tracing::info!(target: "ant_gateway", batch = %hex::encode(batch_id), "relay: new batch is settled on chain; its pushes aren't held");
                    }
                    ListedBatchAge::Fresh | ListedBatchAge::Unknown => {
                        note_fresh_batch(&commands, batch_id).await;
                    }
                }
            })
        });
        let _ = self.announce.set(announce);
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            match self.reload_if_changed() {
                Ok(added) => {
                    for batch_id in added.unwrap_or_default() {
                        self.announce_in_background(batch_id);
                    }
                }
                Err(e) => {
                    tracing::warn!(target: "ant_gateway", error = %e, "relay allowlist not reloaded; keeping the previous list");
                }
            }
        }
    }

    /// Check and send a batch the allowlist gained in a task of its own
    /// ([`RelayPolicy::watch`]); nothing without a watch.
    fn announce_in_background(&self, batch_id: [u8; 32]) {
        if let Some(announce) = self.announce.get() {
            tokio::spawn(announce(batch_id));
        }
    }

    fn is_listed(&self, batch: &[u8; 32]) -> bool {
        self.allow
            .read()
            .expect("relay allowlist lock")
            .entries
            .contains_key(batch)
    }

    /// [`RelayPolicy::admit`], but a chunk whose batch isn't listed
    /// re-reads the allowlist first, in case the batch was listed since
    /// the last poll (issue #366): without that, a client that connects a
    /// batch and uploads before the next poll gets its first chunks
    /// refused for good (`NotListed` is fatal to a client's upload).
    ///
    /// The re-read is [`RelayPolicy::reload_if_changed`] (a `stat` when
    /// the file is unchanged), at most once per [`MISS_RELOAD_EVERY`]
    /// across the relay; an unlisted chunk inside that is refused at
    /// once, as is one when the file doesn't parse (the previous list
    /// stays in force). Batches the re-read adds are told to the node as
    /// the watch's are, all of them before this chunk is admitted, so
    /// its push gets the fresh-batch hold (#359): a wait of at most
    /// [`MISS_ANNOUNCE_TIMEOUT`] (the notes run concurrently), once per
    /// re-read that adds batches. Unlisted chunks arriving during a
    /// re-read wait for it (so at most that long, too), and so do chunks
    /// on any batch the re-read adds even once it shows listed: the list
    /// is installed before the node is told, and a chunk admitted in
    /// between would be pushed unheld. (A batch the watch's own poll adds
    /// is told in the background, unwaited.)
    ///
    /// Only a chunk refused after all counts as `refusedUnlisted`.
    pub async fn admit_reloading(
        self: &Arc<Self>,
        address: &[u8; 32],
        stamp: &[u8; STAMP_SIZE],
        data: &[u8],
    ) -> Result<Admission, RelayReject> {
        let batch: [u8; 32] = stamp[..32].try_into().expect("stamp slice");
        if !self.is_listed(&batch) || self.miss_pending_for(&batch) {
            self.reload_on_miss(batch, Instant::now).await;
        }
        self.admit(address, stamp, data)
    }

    /// Whether a chunk's re-read is announcing `batch`: listed or not,
    /// its node may not hold the batch yet.
    fn miss_pending_for(&self, batch: &[u8; 32]) -> bool {
        self.miss_pending
            .lock()
            .expect("relay lock")
            .contains(batch)
    }

    /// The re-read of [`RelayPolicy::admit_reloading`], on the clock
    /// `now`, read once the lock is held: a chunk that waited behind
    /// another's re-read is judged by when it gets its turn.
    async fn reload_on_miss(&self, batch: [u8; 32], now: impl Fn() -> Instant) {
        let mut last = self.miss_reload.lock().await;
        let now = now();
        // Another chunk's re-read (or the watch) may have listed it
        // while this one waited.
        if self.is_listed(&batch)
            || last.is_some_and(|t| now.saturating_duration_since(t) < MISS_RELOAD_EVERY)
        {
            return;
        }
        *last = Some(now);
        // Set before the list is installed, so no chunk on `batch` (or,
        // from `before_install`, on any other batch this re-read adds)
        // sees it listed without also seeing this re-read under way.
        self.miss_pending.lock().expect("relay lock").push(batch);
        let _pending = MissPending(&self.miss_pending);
        let reloaded = self.reload_marking(|added| {
            self.miss_pending
                .lock()
                .expect("relay lock")
                .extend_from_slice(added);
        });
        match reloaded {
            Ok(Some(added)) if !added.is_empty() => {
                if added.contains(&batch) {
                    tracing::info!(target: "ant_gateway", batch = %hex::encode(batch), "relay: a chunk's batch was listed since the last reload; admitting it");
                }
                if let Some(announce) = self.announce.get() {
                    // Concurrently, under one bound; a note still out at
                    // the timeout carries on detached.
                    let told: Vec<_> = added.iter().map(|id| tokio::spawn(announce(*id))).collect();
                    let all = async {
                        for t in told {
                            let _ = t.await;
                        }
                    };
                    if tokio::time::timeout(MISS_ANNOUNCE_TIMEOUT, all)
                        .await
                        .is_err()
                    {
                        tracing::warn!(target: "ant_gateway", batch = %hex::encode(batch), "relay: the node wasn't told of the new batches in time; admitting their chunks unheld");
                    }
                }
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(target: "ant_gateway", error = %e, "relay allowlist not reloaded for an unlisted batch; keeping the previous list");
            }
        }
    }

    /// Admit a pre-signed chunk, or say why not. Admitted chunks count
    /// towards the batch's rate and quota; a repeat of one already
    /// admitted doesn't. Doesn't re-read the allowlist for an unlisted
    /// batch; [`RelayPolicy::admit_reloading`] does.
    pub fn admit(
        self: &Arc<Self>,
        address: &[u8; 32],
        stamp: &[u8; STAMP_SIZE],
        data: &[u8],
    ) -> Result<Admission, RelayReject> {
        self.admit_at(address, stamp, data, Instant::now(), unix_now_ns())
    }

    fn admit_at(
        self: &Arc<Self>,
        address: &[u8; 32],
        stamp: &[u8; STAMP_SIZE],
        data: &[u8],
        now: Instant,
        unix_ns: u64,
    ) -> Result<Admission, RelayReject> {
        // The stamp checks (a signature recovery each) run before the
        // state lock, which every relay connection shares.
        let (batch, entry, expires_ns) = match self.check_stamp(address, stamp, unix_ns) {
            Ok(checked) => checked,
            Err((reject, None)) => return Err(reject),
            Err((reject, Some(entry))) => {
                let batch = stamp[..32].try_into().expect("stamp slice");
                let mut state = self.state.lock().expect("relay lock");
                self.batch_state(&mut state, batch, &entry, now, unix_ns)
                    .usage
                    .chunks_refused += 1;
                return Err(reject);
            }
        };

        // Hashed before the shared lock too.
        let key = memo_key(address, stamp);
        let data_hash = ant_crypto::keccak256(data);
        let mut guard = self.state.lock().expect("relay lock");
        let state = &mut *guard;
        if unix_ns >= state.next_sweep_ns {
            state.memo.retain(|_, (_, expires, _)| *expires > unix_ns);
            state.next_sweep_ns = unix_ns.saturating_add(nanos(MEMO_SWEEP_EVERY));
        }
        let seen = state
            .memo
            .get(&key)
            .filter(|(_, expires, _)| *expires > unix_ns)
            .map(|(m, _, hash)| (*m, *hash == data_hash));
        let memo_full = state.memo.len() >= REPLAY_MEMO_MAX;
        let b = self.batch_state(state, batch, &entry, now, unix_ns);
        match seen {
            // The stamp signs only the address: another body under it
            // (an older or newer SOC update) is neither pushed again nor
            // answered `OK` for content that wasn't pushed.
            Some((_, false)) => {
                b.usage.chunks_refused += 1;
                return Err(RelayReject::StampReused);
            }
            Some((Memo::Pushed, true)) => {
                b.usage.chunks_repeated += 1;
                return Ok(Admission::AlreadyPushed);
            }
            Some((Memo::InFlight, true)) => {
                b.usage.chunks_repeated += 1;
                return Err(RelayReject::InFlight);
            }
            Some((Memo::Failed, true)) => {
                b.usage.chunks_repeated += 1;
                return Err(RelayReject::RecentlyFailed);
            }
            None => {}
        }
        if memo_full {
            b.usage.chunks_refused += 1;
            return Err(RelayReject::Busy);
        }

        let day = unix_ns / NANOS_PER_DAY;
        if b.day != day {
            b.day = day;
            b.today = 0;
        }
        let quota = entry.max_chunks_per_day.or(self.limits.max_chunks_per_day);
        if quota.is_some_and(|q| b.today >= q) {
            b.usage.chunks_refused += 1;
            return Err(RelayReject::QuotaUsed);
        }

        let rate = f64::from(self.rate(&entry));
        let elapsed = now.saturating_duration_since(b.refilled).as_secs_f64();
        b.tokens = (b.tokens + elapsed * rate).min(rate * BURST_SECS);
        b.refilled = now;
        if b.tokens < 1.0 {
            b.usage.chunks_refused += 1;
            return Err(RelayReject::RateLimited);
        }
        b.tokens -= 1.0;
        b.today += 1;
        state
            .memo
            .insert(key, (Memo::InFlight, expires_ns, data_hash));
        Ok(Admission::Push(RelayTicket {
            policy: Arc::clone(self),
            batch,
            key,
            finished: false,
        }))
    }

    /// The lock-free part of admission: the batch is listed, the stamp is
    /// fresh, and it passes bee's check against the listed batch. Gives
    /// the batch, its entry and when the stamp ages out (unix ns). A
    /// refusal carries the entry when the batch is listed, so the caller
    /// can count it against the batch.
    fn check_stamp(
        &self,
        address: &[u8; 32],
        stamp: &[u8; STAMP_SIZE],
        unix_ns: u64,
    ) -> Result<CheckedStamp, (RelayReject, Option<RelayEntry>)> {
        let batch: [u8; 32] = stamp[..32].try_into().expect("stamp slice");
        let allow = Arc::clone(&self.allow.read().expect("relay allowlist lock"));
        let Some(entry) = allow.entries.get(&batch).cloned() else {
            // Not counted per batch: an unlisted ID would grow the table.
            self.refused_unlisted.fetch_add(1, Ordering::Relaxed);
            return Err((RelayReject::NotListed, None));
        };
        let ts = u64::from_be_bytes(stamp[40..48].try_into().expect("stamp slice"));
        let expires_ns = ts.saturating_add(nanos(STAMP_MAX_AGE));
        if expires_ns <= unix_ns || ts > unix_ns.saturating_add(nanos(STAMP_MAX_AHEAD)) {
            return Err((RelayReject::StaleStamp, Some(entry)));
        }
        if let Err(e) = verify_stamp_owner(
            address,
            stamp,
            &entry.owner,
            entry.depth,
            entry.bucket_depth,
        ) {
            return Err((
                RelayReject::BadStamp(stamp_reply(&e.to_string())),
                Some(entry),
            ));
        }
        Ok((batch, entry, expires_ns))
    }

    fn rate(&self, entry: &RelayEntry) -> u32 {
        entry
            .chunks_per_second
            .unwrap_or(self.limits.chunks_per_second)
    }

    fn batch_state<'a>(
        &self,
        state: &'a mut RelayState,
        batch: [u8; 32],
        entry: &RelayEntry,
        now: Instant,
        unix_ns: u64,
    ) -> &'a mut BatchState {
        let capacity = f64::from(self.rate(entry)) * BURST_SECS;
        state.batches.entry(batch).or_insert_with(|| BatchState {
            tokens: capacity,
            refilled: now,
            day: unix_ns / NANOS_PER_DAY,
            today: 0,
            usage: BatchUsage::default(),
        })
    }

    /// The allowlist's state and every batch's counters, for the
    /// operator.
    #[must_use]
    pub fn status(&self) -> RelayStatus {
        let allow = Arc::clone(&self.allow.read().expect("relay allowlist lock"));
        let state = self.state.lock().expect("relay lock");
        let today = unix_now_ns() / NANOS_PER_DAY;
        let heal = self.heal.get();
        let mut batches: Vec<RelayBatchStatus> = state
            .batches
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
            if !state.batches.contains_key(&id) {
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
            remembered: state.memo.len(),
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
    /// Chunks refused because their batch isn't listed, even after the
    /// re-read a miss gets ([`RelayPolicy::admit_reloading`]).
    pub refused_unlisted: u64,
    /// The verify-and-heal queue; `null` when heal is off.
    pub heal: Option<HealStatus>,
    /// Chunks and stamps in the replay memory (at most
    /// [`REPLAY_MEMO_MAX`]).
    pub remembered: usize,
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

/// How old a batch the allowlist just gained reads on chain
/// ([`RelayPolicy::watch`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListedBatchAge {
    /// Created (or last diluted) within bee's confirmation window: the
    /// storers may not know it yet.
    Fresh,
    /// Created (or last diluted) longer ago than that window: the storers
    /// know it (or, for an expired batch, never will again), so holding
    /// its pushes only delays a real failure.
    Settled,
    /// No answer: no chain RPC, a failed or stalled read, or a batch the
    /// backend doesn't show yet. Taken as fresh.
    Unknown,
}

/// Bound on [`listed_batch_age`]'s reads. Short: until they answer, the
/// batch is listed but not yet held, so its pushes fail as they did
/// before issue #359.
pub const LISTED_AGE_TIMEOUT: Duration = Duration::from_secs(3);

/// Read a newly listed batch's age: its creation (or last dilute) block
/// against the head, the same comparison `POST /v0/storage/connect`
/// makes ([`crate::chain::CONNECT_FRESH_BLOCKS`]). Only a positive
/// answer is [`ListedBatchAge::Settled`]: a zero block (a backend that
/// hasn't caught up with a buy moments ago, or a batch already removed
/// from the contract), an error or a read past [`LISTED_AGE_TIMEOUT`] is
/// [`ListedBatchAge::Unknown`].
pub async fn listed_batch_age(
    reader: &dyn crate::chain::ChainReader,
    batch_id: [u8; 32],
) -> ListedBatchAge {
    let read = tokio::time::timeout(LISTED_AGE_TIMEOUT, async {
        tokio::join!(
            reader.batch_last_updated_block(batch_id),
            reader.block_number()
        )
    })
    .await;
    match read {
        Ok((Ok(updated), Ok(head))) if updated > 0 => {
            if head.saturating_sub(updated) < crate::chain::CONNECT_FRESH_BLOCKS {
                ListedBatchAge::Fresh
            } else {
                ListedBatchAge::Settled
            }
        }
        Ok((updated, head)) => {
            if let Err(e) = updated.as_ref().and(head.as_ref()) {
                tracing::warn!(target: "ant_gateway", batch = %hex::encode(batch_id), error = %e, "relay: new batch's age unread; holding its pushes as fresh");
            }
            ListedBatchAge::Unknown
        }
        Err(_) => {
            tracing::warn!(target: "ant_gateway", batch = %hex::encode(batch_id), "relay: new batch's age read timed out; holding its pushes as fresh");
            ListedBatchAge::Unknown
        }
    }
}

/// [`listed_batch_age`] against `handle`'s chain RPC, read live (the
/// chain context can arrive after the relay starts):
/// [`ListedBatchAge::Unknown`] without one.
pub async fn listed_batch_age_via(
    handle: &crate::GatewayHandle,
    batch_id: [u8; 32],
) -> ListedBatchAge {
    match handle.chain() {
        Some(chain) => listed_batch_age(chain.reader.as_ref(), batch_id).await,
        None => ListedBatchAge::Unknown,
    }
}

/// Tell the node a newly listed batch may not have reached the storers
/// yet ([`RelayPolicy::watch`]). Best-effort: without it, a push the
/// storers refuse fails and its client retries it.
async fn note_fresh_batch(commands: &mpsc::Sender<ControlCommand>, batch_id: [u8; 32]) {
    let (ack, answer) = oneshot::channel();
    let cmd = ControlCommand::NoteFreshBatch { batch_id, ack };
    let noted =
        commands.send(cmd).await.is_ok() && matches!(answer.await, Ok(ControlAck::Ok { .. }));
    if noted {
        tracing::info!(target: "ant_gateway", batch = %hex::encode(batch_id), "relay: new batch; pushes wait for the storers to learn it");
    } else {
        tracing::warn!(target: "ant_gateway", batch = %hex::encode(batch_id), "relay: the node didn't take the new batch; its first pushes may fail until the storers learn it");
    }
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

const NANOS_PER_DAY: u64 = 86_400 * 1_000_000_000;

fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// The replay memory's key: the chunk address and the signed stamp
/// fields (batch, index, timestamp), which is everything a stamp signs.
/// The data is not in the key: a single-owner chunk's address doesn't fix
/// its content, so keying on it would let every body ever written to an
/// address be pushed again under one stamp. The entry holds the data's
/// hash instead, and another body is refused. The signature is left out,
/// so a re-encoded signature over the same fields is the same entry.
fn memo_key(address: &[u8; 32], stamp: &[u8; STAMP_SIZE]) -> [u8; 32] {
    let mut input = [0u8; 32 + 48];
    input[..32].copy_from_slice(address);
    input[32..].copy_from_slice(&stamp[..48]);
    ant_crypto::keccak256(&input)
}

fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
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
    const DAY: u64 = NANOS_PER_DAY;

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
        /// A stamp for `address` re-signed with timestamp `ts` (unix ns).
        fn stamp_at(&mut self, address: &[u8; 32], ts: u64) -> [u8; STAMP_SIZE] {
            let mut stamp = self.stamp(address);
            stamp[40..48].copy_from_slice(&ts.to_be_bytes());
            let index: [u8; 8] = stamp[32..40].try_into().unwrap();
            let digest =
                ant_postage::postage_sign_digest(address, &self.id, &index, &ts.to_be_bytes());
            let sig = ant_crypto::sign_handshake_data(&self.secret, &digest).unwrap();
            stamp[48..].copy_from_slice(&sig);
            stamp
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

    /// Admit a chunk that must be pushed, and hand back its ticket.
    fn ticket(policy: &Arc<RelayPolicy>, addr: &[u8; 32], stamp: &[u8; STAMP_SIZE]) -> RelayTicket {
        match policy.admit(addr, stamp, &[]) {
            Ok(Admission::Push(t)) => t,
            other => panic!("not admitted for a push: {other:?}"),
        }
    }

    /// The batch an admitted chunk is pushed under, its push stored.
    fn pushes(policy: &Arc<RelayPolicy>, addr: &[u8; 32], stamp: &[u8; STAMP_SIZE]) -> [u8; 32] {
        let t = ticket(policy, addr, stamp);
        let batch = t.batch();
        t.finish(4104, true);
        batch
    }

    #[test]
    fn admits_listed_owners_and_refuses_everything_else() {
        let dir = tmpdir("admit");
        let (mut a, mut b, mut unlisted) = (Batch::new(1), Batch::new(2), Batch::new(3));
        let path = write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, a.entry(), b.entry()),
        );
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());

        // Both listed batches, on one connection, with their owners' stamps.
        assert_eq!(pushes(&policy, &address(1), &a.stamp(&address(1))), a.id);
        assert_eq!(pushes(&policy, &address(2), &b.stamp(&address(2))), b.id);

        // Another batch.
        assert_eq!(
            policy
                .admit(&address(3), &unlisted.stamp(&address(3)), &[])
                .err(),
            Some(RelayReject::NotListed)
        );
        // A listed batch ID signed by someone else.
        let mut forger = Batch::new(1);
        assert_eq!(
            policy
                .admit(&address(4), &forger.stamp(&address(4)), &[])
                .err(),
            Some(RelayReject::BadStamp(
                "stamp is not signed by the batch owner"
            ))
        );
        // A stamp for one chunk presented with another (different bucket).
        let mut other = address(9);
        other[0] = 0xf0;
        assert_eq!(
            policy.admit(&other, &a.stamp(&address(5)), &[]).err(),
            Some(RelayReject::BadStamp(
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
        let narrow = Arc::new(RelayPolicy::load(&shallow, LIMITS).unwrap());
        let addr = address(6);
        let mut stamp = a.stamp(&addr);
        stamp[36..40].copy_from_slice(&5u32.to_be_bytes()); // index 5 ≥ 2^(17-16)
        assert_eq!(
            narrow.admit(&addr, &stamp, &[]).err(),
            Some(RelayReject::BadStamp(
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
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());
        let t0 = Instant::now();
        let day0 = 100 * DAY;
        // Each stamp signed at the moment it is presented.
        let mut admit = |n: u8, at: Duration, unix: u64| {
            let addr = address(n);
            let unix = unix + nanos(at);
            policy
                .admit_at(&addr, &a.stamp_at(&addr, unix), &[], t0 + at, unix)
                .map(|admission| match admission {
                    Admission::Push(t) => t.finish(4104, true),
                    Admission::AlreadyPushed => panic!("chunk {n} is new"),
                })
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
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());
        ticket(&policy, &address(1), &a.stamp(&address(1))).finish(4104, true);
        ticket(&policy, &address(2), &a.stamp(&address(2))).finish(4104, false);
        let usage = policy.status().batches[0].usage;
        assert_eq!(
            usage,
            BatchUsage {
                chunks_pushed: 1,
                bytes_pushed: 4104,
                chunks_failed: 1,
                chunks_refused: 0,
                chunks_repeated: 0,
            }
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn reloads_a_changed_file_and_keeps_the_old_list_on_errors() {
        let dir = tmpdir("reload");
        let (mut a, mut b, c) = (Batch::new(1), Batch::new(2), Batch::new(3));
        let path = write(&dir, &format!(r#"{{ "batches": [ {} ] }}"#, a.entry()));
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());
        assert_eq!(policy.reload_if_changed().unwrap(), None);

        // Swap a for b and c. The length changes, so the change is seen
        // even within the file system's timestamp resolution.
        write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, b.entry(), c.entry()),
        );
        // The reload names the batches it added.
        let mut added = vec![b.id, c.id];
        added.sort_unstable();
        assert_eq!(policy.reload_if_changed().unwrap(), Some(added));
        assert_eq!(
            policy.admit(&address(1), &a.stamp(&address(1)), &[]).err(),
            Some(RelayReject::NotListed)
        );
        assert!(policy
            .admit(&address(2), &b.stamp(&address(2)), &[])
            .is_ok());

        // A broken file keeps the list in force and is reported.
        write(&dir, "{ not json");
        assert!(policy.reload_if_changed().is_err());
        assert!(policy
            .admit(&address(3), &b.stamp(&address(3)), &[])
            .is_ok());
        assert!(policy.status().allowlist.reload_error.is_some());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The watch's poll and a chunk's re-read on a miss can call
    /// `reload_if_changed` at once (R2-M1 of #371). Serialized, a reload
    /// that read an older file can't install it over a newer one read
    /// by a later reload, and the batch the newer one adds is reported
    /// (so announced to the node) once.
    #[test]
    fn a_slow_reload_never_installs_an_older_list_over_a_newer_one() {
        let dir = tmpdir("reload-race");
        let (a, b, c) = (Batch::new(1), Batch::new(2), Batch::new(3));
        let path = write(&dir, &format!(r#"{{ "batches": [ {} ] }}"#, a.entry()));
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());

        // v1 adds b; the first reload (the watch) reads it, then stalls.
        write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, a.entry(), b.entry()),
        );
        let (parked_tx, parked_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        *policy.after_read.lock().unwrap() = Some(Box::new(move || {
            parked_tx.send(()).unwrap();
            go_rx.recv().unwrap();
        }));
        let watch = {
            let policy = policy.clone();
            std::thread::spawn(move || policy.reload_if_changed().unwrap())
        };
        parked_rx.recv().unwrap();

        // v2 adds c; a chunk's re-read runs while the watch is stalled.
        write(
            &dir,
            &format!(
                r#"{{ "batches": [ {}, {}, {} ] }}"#,
                a.entry(),
                b.entry(),
                c.entry()
            ),
        );
        let miss = {
            let policy = policy.clone();
            std::thread::spawn(move || policy.reload_if_changed().unwrap())
        };
        // Long enough for an unserialized re-read to finish first.
        std::thread::sleep(Duration::from_millis(100));
        go_tx.send(()).unwrap();
        let (watch, miss) = (watch.join().unwrap(), miss.join().unwrap());

        assert!(policy.is_listed(&b.id));
        assert!(policy.is_listed(&c.id), "the newer list stays in force");
        let mut added: Vec<[u8; 32]> = watch.into_iter().chain(miss).flatten().collect();
        added.sort_unstable();
        assert_eq!(added, vec![b.id, c.id], "each batch added once");
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A batch the allowlist gains while the relay runs is sent to the
    /// node as fresh, so its pushes wait for the storers to learn it
    /// (#359); the batches listed at start, a broken file and a batch the
    /// chain shows is settled (R1-M3) aren't. One whose age can't be
    /// read is sent.
    #[tokio::test]
    async fn the_watch_tells_the_node_about_newly_listed_batches() {
        let dir = tmpdir("watch");
        let (a, b, old, unread) = (Batch::new(1), Batch::new(2), Batch::new(3), Batch::new(4));
        let path = write(&dir, &format!(r#"{{ "batches": [ {} ] }}"#, a.entry()));
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());
        let (tx, mut rx) = mpsc::channel(8);
        let (old_id, unread_id) = (old.id, unread.id);
        let age = move |id: [u8; 32]| async move {
            if id == old_id {
                ListedBatchAge::Settled
            } else if id == unread_id {
                ListedBatchAge::Unknown
            } else {
                ListedBatchAge::Fresh
            }
        };
        let watch = tokio::spawn(policy.clone().watch(Duration::from_millis(20), tx, age));
        async fn next(rx: &mut mpsc::Receiver<ControlCommand>) -> Option<[u8; 32]> {
            match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(ControlCommand::NoteFreshBatch { batch_id, ack })) => {
                    let _ = ack.send(ControlAck::Ok {
                        message: String::new(),
                    });
                    Some(batch_id)
                }
                Ok(Some(_)) => panic!("unexpected command"),
                Ok(None) | Err(_) => None,
            }
        }
        // Nothing for the list the relay started with.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(rx.try_recv().is_err());

        write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, a.entry(), b.entry()),
        );
        assert_eq!(next(&mut rx).await, Some(b.id));

        // A broken file, then the same list again: nothing new.
        write(&dir, "{ not json");
        tokio::time::sleep(Duration::from_millis(100)).await;
        write(
            &dir,
            &format!(r#"{{ "batches": [ {},  {} ] }}"#, b.entry(), a.entry()),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(rx.try_recv().is_err());
        assert!(policy.status().allowlist.reload_error.is_none());

        // An old batch added beside one whose age is unread: only the
        // unread one is held.
        write(
            &dir,
            &format!(
                r#"{{ "batches": [ {}, {}, {}, {} ] }}"#,
                a.entry(),
                b.entry(),
                old.entry(),
                unread.entry()
            ),
        );
        assert_eq!(next(&mut rx).await, Some(unread.id));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(rx.try_recv().is_err(), "the settled batch isn't held");
        watch.abort();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The node side of a watch: the next `NoteFreshBatch`, acked.
    async fn next_note(rx: &mut mpsc::Receiver<ControlCommand>) -> Option<[u8; 32]> {
        match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
            Ok(Some(ControlCommand::NoteFreshBatch { batch_id, ack })) => {
                let _ = ack.send(ControlAck::Ok {
                    message: String::new(),
                });
                Some(batch_id)
            }
            Ok(Some(_)) => panic!("unexpected command"),
            Ok(None) | Err(_) => None,
        }
    }

    /// A policy for `entries` with a watch that won't poll again during
    /// the test (issue #366: only a chunk's own miss re-reads the file),
    /// its announcer installed.
    async fn policy_without_polls(
        dir: &Path,
        entries: &str,
        age: impl Fn([u8; 32]) -> ListedBatchAge + Send + Sync + 'static,
    ) -> (
        Arc<RelayPolicy>,
        mpsc::Receiver<ControlCommand>,
        tokio::task::JoinHandle<()>,
    ) {
        let path = write(dir, &format!(r#"{{ "batches": [ {entries} ] }}"#));
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());
        let (tx, rx) = mpsc::channel(8);
        let age = Arc::new(age);
        let watch = tokio::spawn(
            policy
                .clone()
                .watch(Duration::from_secs(3600), tx, move |id| {
                    let age = age.clone();
                    async move { age(id) }
                }),
        );
        while policy.announce.get().is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        (policy, rx, watch)
    }

    /// Issue #366: a chunk on a batch listed since the last poll isn't
    /// refused. Its miss re-reads the file, the node is told the batch is
    /// fresh *before* the chunk is admitted (so the push is held, #359),
    /// and the refusal counter doesn't count it.
    #[tokio::test]
    async fn a_batch_listed_since_the_last_poll_is_admitted_after_a_reread() {
        let dir = tmpdir("miss-reload");
        let (a, mut b) = (Batch::new(1), Batch::new(2));
        let (policy, mut rx, watch) =
            policy_without_polls(&dir, &a.entry(), |_| ListedBatchAge::Fresh).await;
        write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, a.entry(), b.entry()),
        );
        // Without the re-read the chunk is refused.
        assert_eq!(
            policy.admit(&address(1), &b.stamp(&address(1)), &[]).err(),
            Some(RelayReject::NotListed)
        );
        assert_eq!(policy.status().refused_unlisted, 1);

        let stamp = b.stamp(&address(2));
        let admitting = {
            let policy = policy.clone();
            tokio::spawn(async move { policy.admit_reloading(&address(2), &stamp, &[]).await })
        };
        // The note comes first; the chunk waits for the node's answer.
        let (batch_id, ack) = match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
            Ok(Some(ControlCommand::NoteFreshBatch { batch_id, ack })) => (batch_id, ack),
            other => panic!("expected a NoteFreshBatch, got {other:?}"),
        };
        assert_eq!(batch_id, b.id);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !admitting.is_finished(),
            "admitted before the node was told"
        );
        let _ = ack.send(ControlAck::Ok {
            message: String::new(),
        });
        assert!(matches!(admitting.await.unwrap(), Ok(Admission::Push(_))));
        // Counted once, for the chunk refused before the re-read.
        assert_eq!(policy.status().refused_unlisted, 1);

        // The batch is told to the node once: the next chunk needs no
        // re-read and sends nothing.
        assert!(policy
            .admit_reloading(&address(3), &b.stamp(&address(3)), &[])
            .await
            .is_ok());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err());
        watch.abort();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A sibling chunk on the batch a re-read just listed waits for the
    /// node's answer too: the list is installed before the note, and a
    /// chunk admitted in between would be pushed unheld (another of the
    /// connection's Put workers, on the same new batch).
    #[tokio::test]
    async fn a_sibling_chunk_waits_for_the_note_of_a_batch_its_reread_listed() {
        let dir = tmpdir("miss-sibling");
        let (a, mut b) = (Batch::new(1), Batch::new(2));
        let (policy, mut rx, watch) =
            policy_without_polls(&dir, &a.entry(), |_| ListedBatchAge::Fresh).await;
        write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, a.entry(), b.entry()),
        );
        let first = {
            let (policy, stamp) = (policy.clone(), b.stamp(&address(1)));
            tokio::spawn(async move { policy.admit_reloading(&address(1), &stamp, &[]).await })
        };
        let (batch_id, ack) = match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
            Ok(Some(ControlCommand::NoteFreshBatch { batch_id, ack })) => (batch_id, ack),
            other => panic!("expected a NoteFreshBatch, got {other:?}"),
        };
        assert_eq!(batch_id, b.id);
        assert!(policy.is_listed(&b.id), "installed before the note");
        let sibling = {
            let (policy, stamp) = (policy.clone(), b.stamp(&address(2)));
            tokio::spawn(async move { policy.admit_reloading(&address(2), &stamp, &[]).await })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !sibling.is_finished(),
            "a sibling was admitted before the node was told"
        );
        let _ = ack.send(ControlAck::Ok {
            message: String::new(),
        });
        assert!(matches!(first.await.unwrap(), Ok(Admission::Push(_))));
        assert!(matches!(sibling.await.unwrap(), Ok(Admission::Push(_))));
        // Told once; the next chunk goes straight through.
        assert!(policy
            .admit_reloading(&address(3), &b.stamp(&address(3)), &[])
            .await
            .is_ok());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err());
        watch.abort();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A chunk on another batch that the same re-read lists waits for
    /// that batch's note too (R5-M1): it sees its batch listed, but the
    /// node hasn't been told yet, so admitting it would push it unheld.
    #[tokio::test]
    async fn a_chunk_on_another_batch_the_reread_listed_waits_for_its_note() {
        let dir = tmpdir("miss-other");
        let (a, mut b, mut c) = (Batch::new(1), Batch::new(2), Batch::new(3));
        let (policy, mut rx, watch) =
            policy_without_polls(&dir, &a.entry(), |_| ListedBatchAge::Fresh).await;
        write(
            &dir,
            &format!(
                r#"{{ "batches": [ {}, {}, {} ] }}"#,
                a.entry(),
                b.entry(),
                c.entry()
            ),
        );
        let first = {
            let (policy, stamp) = (policy.clone(), b.stamp(&address(1)));
            tokio::spawn(async move { policy.admit_reloading(&address(1), &stamp, &[]).await })
        };
        // Both notes go out, concurrently; hold both unacked.
        let mut acks = Vec::new();
        for _ in 0..2 {
            match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(ControlCommand::NoteFreshBatch { batch_id, ack })) => {
                    acks.push((batch_id, ack));
                }
                other => panic!("expected a NoteFreshBatch, got {other:?}"),
            }
        }
        let mut told: Vec<_> = acks.iter().map(|(id, _)| *id).collect();
        told.sort_unstable();
        let mut want = vec![b.id, c.id];
        want.sort_unstable();
        assert_eq!(told, want);
        assert!(policy.is_listed(&c.id), "installed before the notes");
        let other = {
            let (policy, stamp) = (policy.clone(), c.stamp(&address(2)));
            tokio::spawn(async move { policy.admit_reloading(&address(2), &stamp, &[]).await })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !other.is_finished(),
            "a chunk on the other new batch was admitted before the node was told"
        );
        assert!(!first.is_finished());
        for (_, ack) in acks {
            let _ = ack.send(ControlAck::Ok {
                message: String::new(),
            });
        }
        assert!(matches!(first.await.unwrap(), Ok(Admission::Push(_))));
        assert!(matches!(other.await.unwrap(), Ok(Admission::Push(_))));
        // Each told once; later chunks go straight through.
        assert!(policy
            .admit_reloading(&address(3), &c.stamp(&address(3)), &[])
            .await
            .is_ok());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err());
        watch.abort();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A node that doesn't answer the note doesn't hold the chunk (nor
    /// the relay's other unlisted chunks) past [`MISS_ANNOUNCE_TIMEOUT`].
    #[tokio::test(start_paused = true)]
    async fn a_silent_node_holds_a_reread_chunk_only_until_the_timeout() {
        let dir = tmpdir("miss-silent");
        let (a, mut b) = (Batch::new(1), Batch::new(2));
        let (policy, mut rx, watch) =
            policy_without_polls(&dir, &a.entry(), |_| ListedBatchAge::Fresh).await;
        write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, a.entry(), b.entry()),
        );
        let started = tokio::time::Instant::now();
        let stamp = b.stamp(&address(1));
        let admitting = {
            let policy = policy.clone();
            tokio::spawn(async move { policy.admit_reloading(&address(1), &stamp, &[]).await })
        };
        // Taken, never answered.
        let _unanswered = rx.recv().await;
        assert!(matches!(admitting.await.unwrap(), Ok(Admission::Push(_))));
        assert_eq!(started.elapsed(), MISS_ANNOUNCE_TIMEOUT);
        watch.abort();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A batch the chain shows settled is admitted on its re-read but
    /// not held; another batch the same re-read adds is told to the node
    /// before the chunk is admitted.
    #[tokio::test]
    async fn a_reread_settled_batch_is_admitted_unheld_and_other_added_batches_are_told() {
        let dir = tmpdir("miss-settled");
        let (a, mut old, fresh) = (Batch::new(1), Batch::new(2), Batch::new(3));
        let old_id = old.id;
        let (policy, mut rx, watch) = policy_without_polls(&dir, &a.entry(), move |id| {
            if id == old_id {
                ListedBatchAge::Settled
            } else {
                ListedBatchAge::Fresh
            }
        })
        .await;
        write(
            &dir,
            &format!(
                r#"{{ "batches": [ {}, {}, {} ] }}"#,
                a.entry(),
                old.entry(),
                fresh.entry()
            ),
        );
        let admitting = {
            let (policy, stamp) = (policy.clone(), old.stamp(&address(1)));
            tokio::spawn(async move { policy.admit_reloading(&address(1), &stamp, &[]).await })
        };
        assert_eq!(next_note(&mut rx).await, Some(fresh.id));
        assert!(admitting.await.unwrap().is_ok());
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(rx.try_recv().is_err(), "the settled batch isn't held");
        watch.abort();
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The re-read on a miss runs at most once per [`MISS_RELOAD_EVERY`]
    /// across the relay, so a stream of unlisted chunks doesn't turn
    /// into file reads; a broken file keeps the old list and the chunk is
    /// refused (and counted).
    #[tokio::test]
    async fn rereads_on_a_miss_are_rate_limited_and_keep_the_list_on_errors() {
        let dir = tmpdir("miss-limit");
        let (mut a, mut b, mut c, junk) =
            (Batch::new(1), Batch::new(2), Batch::new(3), Batch::new(9));
        let path = write(&dir, &format!(r#"{{ "batches": [ {} ] }}"#, a.entry()));
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());
        let t0 = Instant::now();

        // A miss on an ID nobody lists re-reads and lists b.
        write(
            &dir,
            &format!(r#"{{ "batches": [ {}, {} ] }}"#, a.entry(), b.entry()),
        );
        policy.reload_on_miss(junk.id, || t0).await;
        assert!(policy.is_listed(&b.id));

        // c, listed just after: a miss inside the limit doesn't re-read.
        write(
            &dir,
            &format!(
                r#"{{ "batches": [ {}, {}, {} ] }}"#,
                a.entry(),
                b.entry(),
                c.entry()
            ),
        );
        policy
            .reload_on_miss(c.id, || t0 + MISS_RELOAD_EVERY.mul_f64(0.999))
            .await;
        assert!(!policy.is_listed(&c.id));
        policy.reload_on_miss(c.id, || t0 + MISS_RELOAD_EVERY).await;
        assert!(policy.is_listed(&c.id));
        assert!(policy
            .admit_reloading(&address(1), &c.stamp(&address(1)), &[])
            .await
            .is_ok());

        // A broken file: the miss is refused, the old list stays.
        write(&dir, "{ not json");
        let mut d = Batch::new(4);
        policy
            .reload_on_miss(d.id, || t0 + 2 * MISS_RELOAD_EVERY)
            .await;
        assert_eq!(
            policy.admit(&address(2), &d.stamp(&address(2)), &[]).err(),
            Some(RelayReject::NotListed)
        );
        let status = policy.status();
        assert!(status.allowlist.reload_error.is_some());
        assert_eq!(status.refused_unlisted, 1);
        assert!(policy
            .admit_reloading(&address(3), &a.stamp(&address(3)), &[])
            .await
            .is_ok());
        assert!(policy
            .admit_reloading(&address(4), &b.stamp(&address(4)), &[])
            .await
            .is_ok());
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A chain whose batch reads are scripted per test.
    struct AgeChain {
        updated: Result<u64, String>,
        head: Result<u64, String>,
        stall: bool,
    }

    #[async_trait::async_trait]
    impl crate::chain::ChainReader for AgeChain {
        async fn block_number(&self) -> Result<u64, String> {
            if self.stall {
                std::future::pending::<()>().await;
            }
            self.head.clone()
        }
        async fn batch_last_updated_block(&self, _batch_id: [u8; 32]) -> Result<u64, String> {
            self.updated.clone()
        }
        async fn current_price(&self) -> Result<u128, String> {
            Err("unused".into())
        }
        async fn total_amount(&self) -> Result<u128, String> {
            Err("unused".into())
        }
        async fn bzz_balance(&self, _who: [u8; 20]) -> Result<u128, String> {
            Err("unused".into())
        }
        async fn native_balance(&self, _who: [u8; 20]) -> Result<u128, String> {
            Err("unused".into())
        }
        async fn chequebook_balance(&self, _chequebook: [u8; 20]) -> Result<u128, String> {
            Err("unused".into())
        }
        async fn chequebook_total_paid_out(&self, _chequebook: [u8; 20]) -> Result<u128, String> {
            Err("unused".into())
        }
    }

    /// R1-M3: only a batch the chain shows is older than bee's window is
    /// settled; anything the chain can't answer is held as fresh, and a
    /// stalled read gives up within its bound.
    #[tokio::test(start_paused = true)]
    async fn a_listed_batch_is_settled_only_on_the_chains_word() {
        let id = [9u8; 32];
        let fresh_blocks = crate::chain::CONNECT_FRESH_BLOCKS;
        let age = |updated, head| async move {
            let chain = AgeChain {
                updated,
                head,
                stall: false,
            };
            listed_batch_age(&chain, id).await
        };
        assert_eq!(age(Ok(1000), Ok(1003)).await, ListedBatchAge::Fresh);
        assert_eq!(
            age(Ok(1000), Ok(1000 + fresh_blocks - 1)).await,
            ListedBatchAge::Fresh
        );
        assert_eq!(
            age(Ok(1000), Ok(1000 + fresh_blocks)).await,
            ListedBatchAge::Settled
        );
        assert_eq!(age(Ok(1000), Ok(900_000)).await, ListedBatchAge::Settled);
        // A backend that hasn't caught up with the buy, or a batch gone
        // from the contract: no creation block to judge by.
        assert_eq!(age(Ok(0), Ok(900_000)).await, ListedBatchAge::Unknown);
        assert_eq!(
            age(Err("rpc down".into()), Ok(900_000)).await,
            ListedBatchAge::Unknown
        );
        assert_eq!(
            age(Ok(1000), Err("rpc down".into())).await,
            ListedBatchAge::Unknown
        );

        let stalled = AgeChain {
            updated: Ok(1000),
            head: Ok(900_000),
            stall: true,
        };
        let started = tokio::time::Instant::now();
        assert_eq!(
            listed_batch_age(&stalled, id).await,
            ListedBatchAge::Unknown
        );
        assert_eq!(started.elapsed(), LISTED_AGE_TIMEOUT);
    }

    /// R1-F1: a chunk and stamp seen on the network, replayed, is pushed
    /// once. Repeats cost no rate tokens and no quota, so they can't
    /// lock the owner out of their own batch.
    #[test]
    fn a_replayed_chunk_and_stamp_is_pushed_once() {
        let dir = tmpdir("replay");
        let mut a = Batch::new(1);
        // Room for 4 chunks today, and a burst of 2.
        let entry = a
            .entry()
            .replace(" }", r#", "chunksPerSecond": 1, "maxChunksPerDay": 4 }"#);
        let path = write(&dir, &format!(r#"{{ "batches": [ {entry} ] }}"#));
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());
        let (addr, stamp) = (address(1), a.stamp(&address(1)));

        // While the first push is in flight, a repeat is BUSY.
        let first = ticket(&policy, &addr, &stamp);
        for _ in 0..10 {
            assert_eq!(
                policy.admit(&addr, &stamp, &[]).err(),
                Some(RelayReject::InFlight)
            );
        }
        first.finish(4104, true);
        // Once stored, a repeat is answered without a push.
        for _ in 0..10 {
            assert!(matches!(
                policy.admit(&addr, &stamp, &[]),
                Ok(Admission::AlreadyPushed)
            ));
        }
        // The same signed fields under the other valid signature (s
        // negated, recovery id flipped) are never pushed again: the
        // memory is keyed on the signed fields, not the signature bytes.
        let mut malleated = stamp;
        let s_bytes: [u8; 32] = stamp[80..112].try_into().unwrap();
        let s = Option::<k256::Scalar>::from(
            <k256::Scalar as k256::elliptic_curve::PrimeField>::from_repr(s_bytes.into()),
        )
        .unwrap();
        malleated[80..112].copy_from_slice(&(-s).to_bytes());
        malleated[112] ^= 1;
        assert!(!matches!(
            policy.admit(&addr, &malleated, &[]),
            Ok(Admission::Push(_))
        ));
        // The owner's next fresh chunk still has the rate and quota.
        assert_eq!(pushes(&policy, &address(2), &a.stamp(&address(2))), a.id);
        let usage = policy.status().batches[0].usage;
        assert_eq!(usage.chunks_pushed, 2);
        // The malleated signature is either refused or a repeat.
        assert_eq!(usage.chunks_repeated + usage.chunks_refused, 21);
        assert_eq!(policy.status().batches[0].chunks_today, 2);

        // A failed push is held for FAILED_HOLD (repeats get BUSY and
        // cost nothing), then forgotten so the owner can retry it.
        let (addr3, stamp3) = (address(3), a.stamp(&address(3)));
        let t0 = Instant::now() + Duration::from_secs(2); // a token refilled
        let now = unix_now_ns();
        let admit3 =
            |after: Duration| policy.admit_at(&addr3, &stamp3, &[], t0 + after, now + nanos(after));
        let Ok(Admission::Push(t)) = admit3(Duration::ZERO) else {
            panic!("chunk 3 is new")
        };
        t.finish_at(4104, false, now);
        for _ in 0..10 {
            assert_eq!(
                admit3(FAILED_HOLD / 2).err(),
                Some(RelayReject::RecentlyFailed)
            );
        }
        assert_eq!(policy.status().batches[0].chunks_today, 3);
        let Ok(Admission::Push(retry)) = admit3(FAILED_HOLD + Duration::from_secs(2)) else {
            panic!("the owner's retry after the hold is pushed")
        };
        assert_eq!(policy.status().batches[0].chunks_today, 4);
        // A ticket dropped before its push was sent forgets the chunk.
        assert_eq!(policy.status().remembered, 3);
        drop(retry);
        assert_eq!(policy.status().remembered, 2);
        // A different payload under the same address and stamp (another
        // body of a single-owner chunk) is refused: no `OK` for content
        // the relay never pushed, and no second push under one stamp.
        let refused = policy.status().batches[0].usage.chunks_refused;
        for body in [&b"other content"[..], b"yet another body"] {
            assert_eq!(
                policy.admit(&addr, &stamp, body).err(),
                Some(RelayReject::StampReused)
            );
        }
        let usage = policy.status().batches[0].usage;
        assert_eq!(usage.chunks_refused, refused + 2);
        assert_eq!(usage.chunks_pushed, 2);
        assert_eq!(policy.status().batches[0].chunks_today, 4);
        // The pushed body itself is still a plain repeat.
        assert!(matches!(
            policy.admit(&addr, &stamp, &[]),
            Ok(Admission::AlreadyPushed)
        ));
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// The replay memory is bounded by refusing stamps older than
    /// `STAMP_MAX_AGE` (or too far ahead), and forgetting entries as
    /// their stamps age out.
    #[test]
    fn stale_stamps_are_refused_and_aged_out_entries_forgotten() {
        let dir = tmpdir("stale");
        let mut a = Batch::new(1);
        let path = write(&dir, &format!(r#"{{ "batches": [ {} ] }}"#, a.entry()));
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());
        let t0 = Instant::now();
        let now = 100 * DAY;
        let addr = address(1);
        let age = nanos(STAMP_MAX_AGE);
        let ahead = nanos(STAMP_MAX_AHEAD);
        for ts in [now - age, now + ahead + 1, 1] {
            assert_eq!(
                policy
                    .admit_at(&addr, &a.stamp_at(&addr, ts), &[], t0, now)
                    .err(),
                Some(RelayReject::StaleStamp),
                "ts {ts}"
            );
        }
        let stamp = a.stamp_at(&addr, now - age + 1);
        match policy.admit_at(&addr, &stamp, &[], t0, now) {
            Ok(Admission::Push(t)) => t.finish(4104, true),
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            policy.admit_at(&addr, &stamp, &[], t0, now),
            Ok(Admission::AlreadyPushed)
        ));
        assert_eq!(policy.status().remembered, 1);
        // Once the stamp ages out, it is refused, and its entry swept.
        let later = now + nanos(MEMO_SWEEP_EVERY);
        assert_eq!(
            policy.admit_at(&addr, &stamp, &[], t0, later).err(),
            Some(RelayReject::StaleStamp)
        );
        let fresh = a.stamp_at(&address(2), later);
        let held = policy
            .admit_at(&address(2), &fresh, &[], t0, later)
            .unwrap();
        // The new chunk only: the aged-out entry is gone.
        assert_eq!(policy.status().remembered, 1);
        drop(held);
        assert_eq!(policy.status().batches[0].usage.chunks_refused, 4);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// R1-M1: the stamp check (a signature recovery) runs without the
    /// state lock every relay connection shares.
    #[test]
    fn stamps_are_checked_without_the_state_lock() {
        let dir = tmpdir("lockfree");
        let mut a = Batch::new(1);
        let mut forger = Batch::new(1);
        let path = write(&dir, &format!(r#"{{ "batches": [ {} ] }}"#, a.entry()));
        let policy = Arc::new(RelayPolicy::load(&path, LIMITS).unwrap());
        let (good, forged) = (a.stamp(&address(1)), forger.stamp(&address(2)));
        let held = policy.state.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let p = Arc::clone(&policy);
        std::thread::spawn(move || {
            let now = unix_now_ns();
            let ok = p.check_stamp(&address(1), &good, now).is_ok();
            let refused = p.check_stamp(&address(2), &forged, now).err().map(|e| e.0);
            tx.send((ok, refused)).unwrap();
        });
        let (ok, refused) = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("the stamp check waited for the state lock");
        assert!(ok);
        assert_eq!(
            refused,
            Some(RelayReject::BadStamp(
                "stamp is not signed by the batch owner"
            ))
        );
        drop(held);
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
