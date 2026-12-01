//! Verify-and-heal for relayed chunks (issue #347).
//!
//! A relay answers `OK` once its push got a receipt from a storer in the
//! chunk's neighbourhood. That storer can still lose the chunk, and a
//! light node has no pull-sync to repair it, so the relay checks its own
//! work:
//!
//! 1. Every chunk it pushed goes into a queue on disk with its pre-signed
//!    stamp ([`RelayHeal::enqueue`]). Records are appended to an open
//!    segment, closed every [`HealTiming::window`] and due a
//!    [`HealTiming::settle`] later.
//! 2. A due segment's chunks are read back from the network with the
//!    upload jobs' deep presence check (`VerifyChunksPresent`, 4
//!    neighbourhood probes, a miss confirmed by the routed download).
//! 3. Chunks that came back are **durable**. Missing ones are pushed again
//!    with their original stamp, deep, and checked again after another
//!    settle, up to [`MAX_REPUSH_ROUNDS`] times; after that they are
//!    **missing**. A read-back that can't run (no peers, a timeout) uses
//!    up no round: the chunks it didn't reach are tried again later, and
//!    the ones it did reach are settled. A chunk nobody could be asked
//!    about is not settled either but tried again later, like one the
//!    read-back didn't reach: every one of its closest peers was skipped
//!    by the node's own accounting, or its probes missed and the routed
//!    confirmation skipped its peers the same way. It is not durable,
//!    nor missing, until a read-back reaches it. A chunk whose read-backs
//!    go on
//!    being inconclusive for [`HealTiming::max_wait`] after the first one
//!    is given up on (**unknown**, counted as expired); time it only
//!    waited, or the relay was down, doesn't count.
//! 4. The chunk then leaves the queue. Its verdict is kept for
//!    [`HealTiming::remember`], or until [`HealTiming::max_verdicts`]
//!    newer ones push it out, for clients that ask
//!    (`POST /v0/relay/durability` on the relay listener, see
//!    [`durability_route`]).
//!
//! Read-backs are paid like pushes, so heal roughly doubles a batch's
//! bandwidth; `GET /v0/relay` counts them per batch. The queue is bounded
//! by [`HealTiming::max_queue_bytes`] on disk and by
//! [`HealTiming::max_verdicts`] queued chunks in memory: past either,
//! chunks are pushed as before but not checked, and counted as skipped.
//! Verdicts live in memory, so a restarted relay answers `unknown` for
//! chunks it verified before; chunks still queued are picked up again from
//! disk.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ant_control::{ControlAck, ControlCommand};
use serde::Serialize;
use tokio::sync::{mpsc, oneshot};

/// Re-push rounds before a chunk is given up on, as the upload jobs'
/// `MAX_HEAL_ROUNDS`.
pub const MAX_REPUSH_ROUNDS: u8 = 3;
/// Neighbourhood probes per chunk on a read-back: the upload jobs'
/// `HEAL_PROBES`.
const HEAL_PROBES: usize = 4;
/// Addresses per `VerifyChunksPresent`, as the upload jobs'
/// `HEAL_VERIFY_BATCH`.
const VERIFY_BATCH: usize = 512;
/// One read-back batch's ceiling, as the upload jobs'.
const VERIFY_TIMEOUT: Duration = Duration::from_mins(10);
/// Re-pushes in flight at once.
const REPUSH_CONCURRENCY: usize = 16;
/// Chunks waiting for the writer. A full queue skips the chunk's heal
/// instead of holding up the push path.
const ENQUEUE_QUEUE: usize = 4096;
/// The most addresses one durability request may ask about.
pub const MAX_DURABILITY_QUERY: usize = 4096;

const SEGMENT_MAGIC: &[u8; 8] = b"antrh01\n";
/// `kind(1) ‖ address(32) ‖ stamp(113) ‖ len(2, LE)`, then `len` bytes.
const RECORD_HEADER: usize = 1 + 32 + 113 + 2;
const STAMP_SIZE: usize = 113;
/// A CAC's wire is at most `span(8) ‖ 4096`; a SOC's adds `id ‖ sig`.
const MAX_RECORD_DATA: usize = 32 + 65 + 8 + 4096;

/// The heal's clocks and bounds (shortened by tests).
#[derive(Debug, Clone, Copy)]
pub struct HealTiming {
    /// How long an open segment takes chunks before it is closed.
    pub window: Duration,
    /// How long a chunk settles before it is read back, and between
    /// re-push rounds.
    pub settle: Duration,
    /// How long after an inconclusive read-back it is tried again.
    pub retry: Duration,
    /// How often the healer looks for due segments.
    pub tick: Duration,
    /// How long verdicts are kept for durability queries.
    pub remember: Duration,
    /// How long a chunk may go on getting inconclusive read-backs before
    /// it is given up on, counted from its first inconclusive read-back
    /// since the relay started: a chunk only waiting its turn (a backlog,
    /// a relay down) is still read back, and a restart starts the clock
    /// again. Held under half of `remember`, and a chunk's `pending` mark
    /// is renewed when the clock starts, so a chunk the heal keeps failing
    /// to reach is given up on before its `pending` verdict is forgotten;
    /// a backlog longer than `remember` can still outlive it, and the
    /// chunk then answers `unknown` until it settles.
    pub max_wait: Duration,
    /// The queue's size on disk past which chunks are not checked.
    pub max_queue_bytes: u64,
    /// The most verdicts held in memory, counted separately for queued
    /// chunks (`pending`: past it, new chunks are skipped) and settled ones
    /// (`durable`/`missing`: past it, the oldest are forgotten early).
    /// Measured at the default 512Ki: both maps full, after 4M chunks went
    /// through, take about 180 MB, and stay under 200 MB whatever the
    /// relay's rate.
    pub max_verdicts: usize,
}

impl Default for HealTiming {
    fn default() -> Self {
        Self {
            window: Duration::from_secs(10),
            settle: Duration::from_secs(30),
            retry: Duration::from_mins(1),
            tick: Duration::from_secs(5),
            remember: Duration::from_hours(24),
            max_wait: Duration::from_hours(6),
            max_queue_bytes: 4 << 30,
            max_verdicts: 1 << 19,
        }
    }
}

/// A content-addressed chunk or a single-owner chunk; a SOC is re-pushed
/// by address, as `POST /soc` pushes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkKind {
    Cac,
    Soc,
}

/// One relayed chunk, as pushed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealRecord {
    pub kind: ChunkKind,
    pub address: [u8; 32],
    pub stamp: [u8; STAMP_SIZE],
    /// The chunk's wire: `span ‖ payload`, or a SOC's `id ‖ sig ‖ span ‖
    /// payload`.
    pub data: Vec<u8>,
}

impl HealRecord {
    fn batch(&self) -> [u8; 32] {
        self.stamp[..32].try_into().expect("stamp slice")
    }

    fn encoded_len(&self) -> u64 {
        (RECORD_HEADER + self.data.len()) as u64
    }

    fn encode(&self, out: &mut Vec<u8>) {
        out.push(match self.kind {
            ChunkKind::Cac => 0,
            ChunkKind::Soc => 1,
        });
        out.extend_from_slice(&self.address);
        out.extend_from_slice(&self.stamp);
        out.extend_from_slice(&(self.data.len() as u16).to_le_bytes());
        out.extend_from_slice(&self.data);
    }
}

/// Decode a segment's records. A torn last record (a crash mid-write) is
/// dropped; anything else malformed ends the segment there.
fn decode_segment(bytes: &[u8]) -> Vec<HealRecord> {
    let mut out = Vec::new();
    let Some(mut rest) = bytes.strip_prefix(SEGMENT_MAGIC.as_slice()) else {
        return out;
    };
    while rest.len() >= RECORD_HEADER {
        let kind = match rest[0] {
            0 => ChunkKind::Cac,
            1 => ChunkKind::Soc,
            _ => break,
        };
        let address: [u8; 32] = rest[1..33].try_into().expect("address slice");
        let stamp: [u8; STAMP_SIZE] = rest[33..33 + STAMP_SIZE].try_into().expect("stamp slice");
        let len = u16::from_le_bytes([rest[RECORD_HEADER - 2], rest[RECORD_HEADER - 1]]) as usize;
        if len > MAX_RECORD_DATA || rest.len() < RECORD_HEADER + len {
            break;
        }
        out.push(HealRecord {
            kind,
            address,
            stamp,
            data: rest[RECORD_HEADER..RECORD_HEADER + len].to_vec(),
        });
        rest = &rest[RECORD_HEADER + len..];
    }
    out
}

/// What the relay knows about a chunk it pushed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum Durability {
    /// Pushed; not read back yet, or being pushed again.
    Pending,
    /// Read back from the network after the push.
    Durable,
    /// Still missing after every re-push; send it again.
    Missing,
}

/// Per-batch heal counters, merged into `GET /v0/relay`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HealUsage {
    /// Chunks read back from the network, each read-back counted (a
    /// re-pushed chunk is read back again).
    pub chunks_read_back: u64,
    /// Chunks the read-back found: durable.
    pub chunks_verified: u64,
    /// Re-pushes of chunks the read-back missed.
    pub chunks_repushed: u64,
    /// Chunks still missing after every re-push.
    pub chunks_lost: u64,
}

/// The queue's state, for `GET /v0/relay`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HealStatus {
    /// Chunks waiting to be read back, or read back again.
    pub queued_chunks: u64,
    /// Their size on disk.
    pub queued_bytes: u64,
    /// Chunks pushed but not checked: the queue was full (on disk, in
    /// memory, or the writer's channel), or writing them to it failed.
    pub skipped: u64,
    /// Read-backs that couldn't run (no peers, a timeout), or that left
    /// chunks unchecked because the node's own accounting skipped every
    /// peer that could answer for them (a busy relay's overdraft
    /// saturation, not connectivity); those chunks were tried again later.
    pub inconclusive: u64,
    /// Chunks given up on after [`HealTiming::max_wait`] of inconclusive
    /// read-backs; they answer `unknown`.
    pub expired: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum HealError {
    #[error("relay heal queue {path}: {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
}

/// The verdicts, bounded by age and by count. Queued chunks (`pending`)
/// and settled ones (`durable`/`missing`) are kept apart: a queued chunk
/// leaves `pending` only when the heal is done with it, so it can't be
/// pushed out by newer chunks while it still sits on disk, and a full
/// `pending` turns new chunks away instead ([`RelayHeal::enqueue`]).
struct Verdicts {
    /// Queued chunks, with when they were (re)queued, or their `max_wait`
    /// clock started.
    pending: HashMap<[u8; 32], u64>,
    /// Settled chunks: `Durable` or `Missing`, with when.
    settled: HashMap<[u8; 32], (Durability, u64)>,
    /// `settled`'s insertion order, for forgetting the oldest. An entry
    /// whose time no longer matches the map's was updated or removed
    /// since and is skipped.
    order: VecDeque<([u8; 32], u64)>,
    /// The most entries in `pending`, and in `settled`.
    max: usize,
}

impl Verdicts {
    fn new(max: usize) -> Self {
        Self {
            pending: HashMap::new(),
            settled: HashMap::new(),
            order: VecDeque::new(),
            max: max.max(1),
        }
    }

    fn get(&self, address: &[u8; 32]) -> Option<Durability> {
        if self.pending.contains_key(address) {
            return Some(Durability::Pending);
        }
        self.settled.get(address).map(|&(s, _)| s)
    }

    /// Mark `address` queued, dropping any verdict it had from an earlier
    /// push: from now on only this check answers for it. `false` if
    /// `pending` is full and it wasn't there already.
    fn set_pending(&mut self, address: [u8; 32], now_ms: u64) -> bool {
        if self.pending.len() >= self.max && !self.pending.contains_key(&address) {
            return false;
        }
        self.pending.insert(address, now_ms);
        // Its `order` entry goes stale and is skipped.
        self.settled.remove(&address);
        true
    }

    /// `address` left the queue unchecked, or never got in: it answers
    /// `unknown`.
    fn clear_pending(&mut self, address: &[u8; 32]) {
        self.pending.remove(address);
        // Its `order` entry goes stale and is skipped.
        self.settled.remove(address);
    }

    /// `address` left the queue with a verdict.
    fn settle(&mut self, address: [u8; 32], state: Durability, now_ms: u64) {
        debug_assert_ne!(state, Durability::Pending);
        self.pending.remove(&address);
        self.settled.insert(address, (state, now_ms));
        self.order.push_back((address, now_ms));
        while self.settled.len() > self.max {
            let Some((a, at)) = self.order.pop_front() else {
                break;
            };
            if self.settled.get(&a).is_some_and(|&(_, t)| t == at) {
                self.settled.remove(&a);
            }
        }
        // Updated verdicts leave stale entries behind; drop them before
        // they outnumber the live ones.
        if self.order.len() > 2 * self.settled.len() + 1024 {
            let settled = &self.settled;
            self.order
                .retain(|(a, at)| settled.get(a).is_some_and(|&(_, t)| t == *at));
        }
    }

    fn forget_before(&mut self, cutoff_ms: u64) {
        while let Some(&(address, at)) = self.order.front() {
            if at >= cutoff_ms {
                break;
            }
            self.order.pop_front();
            if self.settled.get(&address).is_some_and(|&(_, t)| t == at) {
                self.settled.remove(&address);
            }
        }
        // A queued chunk leaves `pending` when the heal is done with it,
        // and its mark is renewed when its `max_wait` clock starts, so it
        // is given up on well inside `remember`; this only catches one a
        // failure left behind, or a backlog longer than `remember`.
        self.pending.retain(|_, at| *at >= cutoff_ms);
    }
}

/// The relay's heal queue and verdicts. Shared by the relay connections
/// (which enqueue), the writer and healer tasks ([`RelayHeal::run`]) and
/// the durability route.
pub struct RelayHeal {
    dir: PathBuf,
    timing: HealTiming,
    tx: mpsc::Sender<HealRecord>,
    rx: Mutex<Option<mpsc::Receiver<HealRecord>>>,
    verdicts: Mutex<Verdicts>,
    usage: Mutex<HashMap<[u8; 32], HealUsage>>,
    queued_chunks: AtomicU64,
    queued_bytes: AtomicU64,
    skipped: AtomicU64,
    inconclusive: AtomicU64,
    expired: AtomicU64,
    seq: AtomicU64,
    /// What each closed segment added to `queued_chunks`/`queued_bytes`,
    /// by its seq, so taking it out subtracts exactly that and names the
    /// chunks to let go of if it can no longer be read.
    segments: Mutex<HashMap<u64, Counted>>,
    /// Segments done with (healed, or given up on) whose file couldn't be
    /// removed: not healed again in this run.
    dropped: Mutex<HashSet<u64>>,
    /// When this run started: a segment's inconclusive read-backs from an
    /// earlier run don't count towards [`HealTiming::max_wait`].
    started_ms: u64,
}

/// What one segment on disk added to the queue counters.
struct Counted {
    bytes: u64,
    /// Its chunks; `None` for one that couldn't be read at start-up, whose
    /// size alone was counted.
    addresses: Option<Vec<[u8; 32]>>,
}

impl std::fmt::Debug for RelayHeal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayHeal")
            .field("dir", &self.dir)
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

impl RelayHeal {
    /// Open the queue in `dir`, creating it, and pick up what a previous
    /// run left there: open segments are closed, and every queued chunk
    /// is pending again (up to [`HealTiming::max_verdicts`]; past it a
    /// chunk is still healed but answers `unknown` until it settles). Only
    /// a directory that can't be created or listed is an error. Any file
    /// in it that can't be used is logged and skipped: a segment that
    /// can't be read is left for the healer, which tries it again when it
    /// is due and drops it if it stays unreadable; an open segment that
    /// can't be closed, or a half-written one that can't be removed, stays
    /// where it is until the next start, and is never healed.
    pub fn open(dir: impl Into<PathBuf>, mut timing: HealTiming) -> Result<Arc<Self>, HealError> {
        let dir = dir.into();
        // A chunk's `pending` mark is renewed when its `max_wait` clock
        // starts (its first inconclusive read-back); half of `remember`
        // leaves room for the retries around it, so a chunk still queued is
        // never forgotten as `pending`.
        timing.max_wait = timing.max_wait.min(timing.remember / 2);
        let io = |source| HealError::Io {
            path: dir.display().to_string(),
            source,
        };
        std::fs::create_dir_all(&dir).map_err(io)?;
        let (tx, rx) = mpsc::channel(ENQUEUE_QUEUE);
        let heal = Self {
            dir: dir.clone(),
            timing,
            tx,
            rx: Mutex::new(Some(rx)),
            verdicts: Mutex::new(Verdicts::new(timing.max_verdicts)),
            usage: Mutex::new(HashMap::new()),
            queued_chunks: AtomicU64::new(0),
            queued_bytes: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
            inconclusive: AtomicU64::new(0),
            expired: AtomicU64::new(0),
            seq: AtomicU64::new(0),
            segments: Mutex::new(HashMap::new()),
            dropped: Mutex::new(HashSet::new()),
            started_ms: unix_ms(),
        };

        let now = unix_ms();
        let mut max_seq = 0;
        for entry in std::fs::read_dir(&dir).map_err(io)? {
            let path = match entry {
                Ok(e) => e.path(),
                Err(e) => {
                    tracing::warn!(target: "ant_gateway", error = %e, dir = %dir.display(), "relay heal: cannot list a queue entry; skipping it");
                    continue;
                }
            };
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if path.extension().is_some_and(|e| e == "tmp") {
                // A follow-up segment a crash left half written; its
                // chunks are still in the segment it came from.
                if let Err(e) = std::fs::remove_file(&path) {
                    tracing::warn!(target: "ant_gateway", error = %e, path = %path.display(), "relay heal: cannot remove a half-written segment; leaving it");
                }
                continue;
            }
            let (segment, seq) = if let Some(seq) = name
                .strip_suffix(".open")
                .and_then(|s| s.strip_prefix('w'))
                .and_then(|s| s.parse::<u64>().ok())
            {
                // Counted even if it stays open, so a new segment never
                // takes (and truncates) its name.
                max_seq = max_seq.max(seq);
                let closed = dir.join(segment_name(now + ms(timing.settle), 0, seq, 0));
                if let Err(e) = std::fs::rename(&path, &closed) {
                    tracing::warn!(target: "ant_gateway", error = %e, path = %path.display(), "relay heal: cannot close a segment a previous run left open; its chunks are not checked");
                    continue;
                }
                (closed, seq)
            } else if let Some(seg) = SegmentName::parse(name) {
                max_seq = max_seq.max(seg.seq);
                (path, seg.seq)
            } else {
                continue;
            };
            let bytes = match std::fs::read(&segment) {
                Ok(b) => b,
                Err(e) => {
                    // The healer tries it when it is due, and drops it if
                    // it stays unreadable. Its size is counted in, as
                    // either takes it out; its chunks can't be named
                    // until it reads (then they are counted in too).
                    tracing::warn!(target: "ant_gateway", error = %e, path = %segment.display(), "relay heal: cannot read a queue segment; the healer will try it again");
                    let len = std::fs::metadata(&segment).map_or(0, |m| m.len());
                    heal.count_in(seq, len, None);
                    continue;
                }
            };
            let records = decode_segment(&bytes);
            heal.count_in(
                seq,
                bytes.len() as u64,
                Some(records.iter().map(|r| r.address).collect()),
            );
            let mut verdicts = heal.verdicts.lock().expect("heal lock");
            for r in &records {
                // Past `max_verdicts` a chunk is still healed, but answers
                // `unknown` until it settles.
                verdicts.set_pending(r.address, now);
            }
        }
        heal.seq.store(max_seq + 1, Ordering::Relaxed);
        Ok(Arc::new(heal))
    }

    /// Queue a chunk the relay just pushed. Never blocks: with the queue
    /// full, on disk or in memory, the chunk is skipped and counted, and
    /// any verdict from an earlier push of it is dropped: it answers
    /// `unknown`, as a chunk that wasn't checked. A chunk already waiting
    /// (a client's retry) isn't queued twice.
    pub fn enqueue(&self, record: HealRecord) {
        let address = record.address;
        // Marked pending before the writer can see it, under the lock, so
        // a writer failure that clears the mark can't run first and leave
        // it pending for good.
        let mut verdicts = self.verdicts.lock().expect("heal lock");
        if verdicts.pending.contains_key(&address) {
            return;
        }
        if self.queued_bytes.load(Ordering::Relaxed) + record.encoded_len()
            > self.timing.max_queue_bytes
            || !verdicts.set_pending(address, unix_ms())
        {
            verdicts.clear_pending(&address);
            self.skipped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if self.tx.try_send(record).is_err() {
            verdicts.clear_pending(&address);
            self.skipped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A queued chunk that won't be checked after all.
    fn unqueue(&self, addresses: impl IntoIterator<Item = [u8; 32]>) {
        let mut verdicts = self.verdicts.lock().expect("heal lock");
        let mut n = 0;
        for a in addresses {
            verdicts.clear_pending(&a);
            n += 1;
        }
        self.skipped.fetch_add(n, Ordering::Relaxed);
    }

    /// What the relay knows about `address`: `None` if it never pushed
    /// it, forgot it, or didn't queue it.
    #[must_use]
    pub fn durability(&self, address: &[u8; 32]) -> Option<Durability> {
        self.verdicts.lock().expect("heal lock").get(address)
    }

    #[must_use]
    pub fn status(&self) -> HealStatus {
        HealStatus {
            queued_chunks: self.queued_chunks.load(Ordering::Relaxed),
            queued_bytes: self.queued_bytes.load(Ordering::Relaxed),
            skipped: self.skipped.load(Ordering::Relaxed),
            inconclusive: self.inconclusive.load(Ordering::Relaxed),
            expired: self.expired.load(Ordering::Relaxed),
        }
    }

    /// A batch's heal counters.
    #[must_use]
    pub fn usage(&self, batch: &[u8; 32]) -> HealUsage {
        self.usage
            .lock()
            .expect("heal lock")
            .get(batch)
            .copied()
            .unwrap_or_default()
    }

    /// Run the writer and the healer until the process ends, reading
    /// back and re-pushing through the node's `commands`. Call once.
    pub async fn run(self: Arc<Self>, commands: mpsc::Sender<ControlCommand>) {
        let Some(rx) = self.rx.lock().expect("heal lock").take() else {
            tracing::warn!(target: "ant_gateway", "relay heal is already running");
            return;
        };
        let writer = tokio::spawn(self.clone().write_segments(rx));
        let healer = tokio::spawn(self.heal_due(commands));
        let _ = tokio::join!(writer, healer);
    }

    /// Append queued chunks to the open segment, closing it every window.
    async fn write_segments(self: Arc<Self>, mut rx: mpsc::Receiver<HealRecord>) {
        let mut open: Option<OpenSegment> = None;
        let mut tick = tokio::time::interval(self.timing.window.min(self.timing.tick));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                record = rx.recv() => {
                    let Some(record) = record else {
                        if let Some(seg) = open.take() {
                            self.close(seg);
                        }
                        return;
                    };
                    if open.is_none() {
                        open = self.start_segment();
                    }
                    let Some(seg) = open.as_mut() else {
                        self.unqueue([record.address]);
                        continue;
                    };
                    if let Err(e) = seg.append(&record) {
                        tracing::warn!(target: "ant_gateway", error = %e, "relay heal: queue write failed; chunk not checked");
                        self.unqueue([record.address]);
                        // The file may hold part of the record now: close
                        // it, keeping what reached it whole.
                        let seg = open.take().expect("open segment");
                        self.close(seg);
                    } else {
                        self.queued_chunks.fetch_add(1, Ordering::Relaxed);
                        self.queued_bytes.fetch_add(record.encoded_len(), Ordering::Relaxed);
                    }
                }
                _ = tick.tick() => {
                    if open.as_ref().is_some_and(|s| s.opened.elapsed() >= self.timing.window) {
                        let seg = open.take().expect("open segment");
                        self.close(seg);
                    }
                }
            }
        }
    }

    fn start_segment(&self) -> Option<OpenSegment> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let path = self.dir.join(format!("w{seq}.open"));
        match OpenSegment::create(&path, seq) {
            Ok(seg) => {
                self.queued_bytes
                    .fetch_add(SEGMENT_MAGIC.len() as u64, Ordering::Relaxed);
                Some(seg)
            }
            Err(e) => {
                tracing::warn!(target: "ant_gateway", error = %e, path = %path.display(), "relay heal: cannot open a queue segment; chunk not checked");
                // A partly created file: no chunks counted in it yet.
                let _ = std::fs::remove_file(&path);
                None
            }
        }
    }

    /// Flush and close `seg`, making it due a settle from now. The counters
    /// and verdicts are kept to what actually reached the file: a chunk
    /// that didn't is not checked, and counted as skipped.
    fn close(&self, seg: OpenSegment) {
        let OpenSegment {
            file,
            path,
            seq,
            addresses,
            bytes: counted,
            ..
        } = seg;
        // Take the writer apart now, so it doesn't retry the flush on drop
        // after the file was measured.
        let flushed = file
            .into_inner()
            .map(drop)
            .map_err(std::io::IntoInnerError::into_error);
        if let Err(e) = &flushed {
            tracing::warn!(target: "ant_gateway", error = %e, "relay heal: queue flush failed");
        }
        let on_disk = std::fs::metadata(&path).map(|m| m.len()).ok();
        let now = unix_ms();
        let closed = self
            .dir
            .join(segment_name(now + ms(self.timing.settle), 0, seq, 0));
        if flushed.is_ok() && on_disk == Some(counted) {
            if let Err(e) = std::fs::rename(&path, &closed) {
                tracing::warn!(target: "ant_gateway", error = %e, "relay heal: cannot close a queue segment; its chunks are not checked");
                self.drop_open(&path, &addresses, counted);
            } else {
                // Counted in as it was written.
                self.segments.lock().expect("heal lock").insert(
                    seq,
                    Counted {
                        bytes: counted,
                        addresses: Some(addresses),
                    },
                );
            }
            return;
        }
        // Short of what was counted: keep the whole records that made it.
        let kept = match read_file(&path) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(target: "ant_gateway", error = %e, "relay heal: cannot read back a queue segment; its chunks are not checked");
                self.drop_open(&path, &addresses, counted);
                return;
            }
        };
        let records = decode_segment(&kept);
        let present: std::collections::HashSet<[u8; 32]> =
            records.iter().map(|r| r.address).collect();
        let lost: Vec<[u8; 32]> = addresses
            .iter()
            .filter(|a| !present.contains(*a))
            .copied()
            .collect();
        sub(&self.queued_bytes, counted);
        sub(&self.queued_chunks, addresses.len() as u64);
        if !lost.is_empty() {
            tracing::warn!(target: "ant_gateway", lost = lost.len(), "relay heal: chunks missing from a queue segment; not checked");
            self.unqueue(lost);
        }
        if records.is_empty() {
            let _ = std::fs::remove_file(&path);
            return;
        }
        if let Err(e) = std::fs::rename(&path, &closed) {
            tracing::warn!(target: "ant_gateway", error = %e, "relay heal: cannot close a queue segment; its chunks are not checked");
            let _ = std::fs::remove_file(&path);
            self.unqueue(records.iter().map(|r| r.address));
            return;
        }
        self.count_in(
            seq,
            kept.len() as u64,
            Some(records.iter().map(|r| r.address).collect()),
        );
    }

    /// Count a closed segment's `bytes` and chunks into the queue.
    fn count_in(&self, seq: u64, bytes: u64, addresses: Option<Vec<[u8; 32]>>) {
        self.queued_bytes.fetch_add(bytes, Ordering::Relaxed);
        if let Some(a) = &addresses {
            self.queued_chunks
                .fetch_add(a.len() as u64, Ordering::Relaxed);
        }
        self.segments
            .lock()
            .expect("heal lock")
            .insert(seq, Counted { bytes, addresses });
    }

    /// Take segment `seq` out of the queue counters, exactly as it was
    /// counted in (nothing for one that never was: a file put in the
    /// directory after start-up). Its chunks, if they were known.
    fn count_out(&self, seq: u64) -> Option<Vec<[u8; 32]>> {
        let counted = self.segments.lock().expect("heal lock").remove(&seq)?;
        sub(&self.queued_bytes, counted.bytes);
        if let Some(a) = &counted.addresses {
            sub(&self.queued_chunks, a.len() as u64);
        }
        counted.addresses
    }

    /// Done with segment `seq` at `path`: out of the counters, and its
    /// file removed; one that can't be is left alone in this run.
    fn retire(&self, path: &Path, seq: u64, failure: &str) -> Option<Vec<[u8; 32]>> {
        let addresses = self.count_out(seq);
        if let Err(e) = std::fs::remove_file(path) {
            tracing::warn!(target: "ant_gateway", error = %e, path = %path.display(), "relay heal: {failure}; leaving it until the next start");
            self.dropped.lock().expect("heal lock").insert(seq);
        }
        addresses
    }

    /// Give up on an open segment that can't be closed: none of its
    /// chunks will be checked.
    fn drop_open(&self, path: &Path, addresses: &[[u8; 32]], counted: u64) {
        let _ = std::fs::remove_file(path);
        sub(&self.queued_bytes, counted);
        sub(&self.queued_chunks, addresses.len() as u64);
        self.unqueue(addresses.iter().copied());
    }

    /// Every tick, take the due segments in order and heal them.
    async fn heal_due(self: Arc<Self>, commands: mpsc::Sender<ControlCommand>) {
        let mut tick = tokio::time::interval(self.timing.tick);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let now = unix_ms();
            self.verdicts
                .lock()
                .expect("heal lock")
                .forget_before(now.saturating_sub(ms(self.timing.remember)));
            for (path, seg) in self.due_segments(now) {
                if !self.heal_segment(&commands, &path, seg).await {
                    // Inconclusive: leave the rest for the next tick.
                    break;
                }
            }
        }
    }

    fn due_segments(&self, now: u64) -> Vec<(PathBuf, SegmentName)> {
        let Ok(entries) = std::fs::read_dir(&self.dir) else {
            return Vec::new();
        };
        let mut due: Vec<(PathBuf, SegmentName)> = entries
            .filter_map(Result::ok)
            .filter_map(|e| {
                let name = e.file_name().into_string().ok()?;
                let seg = SegmentName::parse(&name)?;
                (seg.due_ms <= now).then(|| (e.path(), seg))
            })
            .collect();
        {
            let dropped = self.dropped.lock().expect("heal lock");
            due.retain(|(_, s)| !dropped.contains(&s.seq));
        }
        due.sort_by_key(|(_, s)| (s.due_ms, s.seq));
        due
    }

    /// Read back one segment's chunks and act on the result. `false`: the
    /// read-back was inconclusive, and the chunks it didn't reach were put
    /// back for later.
    async fn heal_segment(
        &self,
        commands: &mpsc::Sender<ControlCommand>,
        path: &Path,
        seg: SegmentName,
    ) -> bool {
        // When this segment's inconclusive read-backs started, in this run.
        let failing_since = self.failing_since(seg);
        let timed_out = |since: Option<u64>| {
            since.is_some_and(|s| unix_ms().saturating_sub(s) > ms(self.timing.max_wait))
        };
        let bytes = match read_file(path) {
            Ok(b) => b,
            Err(e) if !timed_out(failing_since) => {
                tracing::warn!(target: "ant_gateway", error = %e, path = %path.display(), "relay heal: cannot read a queue segment; trying again later");
                self.reschedule(path, seg, failing_since.unwrap_or_else(unix_ms));
                return true;
            }
            Err(e) => {
                tracing::warn!(target: "ant_gateway", error = %e, path = %path.display(), "relay heal: cannot read a queue segment; giving up on its chunks");
                // Its chunks, if it was read when it was counted in, are
                // let go of; one never read can't name them, and their
                // `pending` lapses after `remember`.
                let lost = self
                    .retire(path, seg.seq, "cannot remove an unreadable queue segment")
                    .unwrap_or_default();
                self.expired.fetch_add(lost.len() as u64, Ordering::Relaxed);
                let mut verdicts = self.verdicts.lock().expect("heal lock");
                for a in &lost {
                    verdicts.clear_pending(a);
                }
                return true;
            }
        };
        let records = decode_segment(&bytes);
        let addresses: Vec<[u8; 32]> = records.iter().map(|r| r.address).collect();
        self.count_chunks_in(seg.seq, &addresses);
        if records.is_empty() {
            // A segment a crash left before its first record.
            self.remove_segment(path, seg.seq);
            return true;
        }

        let ReadBack {
            missing,
            unchecked,
            checked,
        } = read_back(commands, &addresses).await;
        // Chunks a read-back didn't reach: past the batch it stopped at,
        // and any nobody could be asked about. Neither is settled.
        let reached = checked == records.len();
        let (done, rest): (Vec<HealRecord>, Vec<HealRecord>) = {
            let (asked, not_reached) = records.split_at(checked);
            let (done, mut rest): (Vec<_>, Vec<_>) = asked
                .iter()
                .cloned()
                .partition(|r| !unchecked.contains(&r.address));
            rest.extend_from_slice(not_reached);
            (done, rest)
        };
        // Only chunks that went on getting inconclusive read-backs for
        // `max_wait` expire: the clock starts at the first one, so a
        // segment that merely waited (a relay down, a backlog) is still
        // read back, and its first failure never expires it.
        let expire_rest = !rest.is_empty() && timed_out(failing_since);
        let rest_since = failing_since.unwrap_or_else(unix_ms);
        if !rest.is_empty() {
            self.inconclusive.fetch_add(1, Ordering::Relaxed);
            tracing::info!(target: "ant_gateway", chunks = records.len(), checked, unchecked = unchecked.len(), "relay heal: read-back inconclusive; trying the rest again later");
            if failing_since.is_none() {
                // The clock starts now: renew their `pending`, so it isn't
                // forgotten before they are given up on.
                let now = unix_ms();
                let mut verdicts = self.verdicts.lock().expect("heal lock");
                for r in &rest {
                    verdicts.set_pending(r.address, now);
                }
            }
        }
        if done.is_empty() && !expire_rest {
            self.reschedule(path, seg, rest_since);
            // Chunks only nobody could be asked about don't hold up the
            // next segment; a read-back that couldn't run does.
            return reached;
        }

        let now = unix_ms();
        let mut again = Vec::new();
        {
            let mut usage = self.usage.lock().expect("heal lock");
            let mut verdicts = self.verdicts.lock().expect("heal lock");
            for r in &done {
                let u = usage.entry(r.batch()).or_default();
                u.chunks_read_back += 1;
                if !missing.contains(&r.address) {
                    u.chunks_verified += 1;
                    verdicts.settle(r.address, Durability::Durable, now);
                } else if seg.round >= MAX_REPUSH_ROUNDS {
                    u.chunks_lost += 1;
                    verdicts.settle(r.address, Durability::Missing, now);
                } else {
                    u.chunks_repushed += 1;
                    verdicts.set_pending(r.address, now);
                    again.push(r.clone());
                }
            }
        }
        if !missing.is_empty() {
            tracing::info!(
                target: "ant_gateway",
                chunks = done.len(),
                missing = missing.len(),
                round = seg.round,
                "relay heal: chunks missing after the push",
            );
        }

        if expire_rest {
            tracing::warn!(target: "ant_gateway", chunks = rest.len(), "relay heal: no conclusive read-back in time; giving up on these chunks");
            self.expired.fetch_add(rest.len() as u64, Ordering::Relaxed);
            let mut verdicts = self.verdicts.lock().expect("heal lock");
            for r in &rest {
                verdicts.clear_pending(&r.address);
            }
        } else if !rest.is_empty() {
            // The rest keeps its round and its clock: it had no answer yet.
            let later = now + ms(self.timing.retry);
            self.requeue(
                later,
                seg.round,
                rest_since,
                &rest,
                "cannot put back unchecked chunks; not checking them",
            );
        }
        if !again.is_empty() {
            repush(commands, &again).await;
            let now = unix_ms();
            self.requeue(
                now + ms(self.timing.settle),
                seg.round + 1,
                0,
                &again,
                "cannot queue re-pushed chunks; not checking them again",
            );
        }
        self.remove_segment(path, seg.seq);
        reached
    }

    /// A segment counted in by size alone (unreadable at start-up) that
    /// reads now: count its chunks in too, and mark them queued, so taking
    /// it out balances.
    fn count_chunks_in(&self, seq: u64, addresses: &[[u8; 32]]) {
        {
            let mut segments = self.segments.lock().expect("heal lock");
            let Some(counted) = segments.get_mut(&seq) else {
                return;
            };
            if counted.addresses.is_some() {
                return;
            }
            counted.addresses = Some(addresses.to_vec());
        }
        self.queued_chunks
            .fetch_add(addresses.len() as u64, Ordering::Relaxed);
        let now = unix_ms();
        let mut verdicts = self.verdicts.lock().expect("heal lock");
        for a in addresses {
            verdicts.set_pending(*a, now);
        }
    }

    /// Queue `records` in a new segment. If that fails they are not
    /// checked.
    fn requeue(
        &self,
        due_ms: u64,
        round: u8,
        since_ms: u64,
        records: &[HealRecord],
        failure: &str,
    ) {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let name = segment_name(due_ms, round, seq, since_ms);
        let mut buf = SEGMENT_MAGIC.to_vec();
        for r in records {
            r.encode(&mut buf);
        }
        match write_file(&self.dir.join(name), &buf) {
            Ok(()) => self.count_in(
                seq,
                buf.len() as u64,
                Some(records.iter().map(|r| r.address).collect()),
            ),
            Err(e) => {
                tracing::warn!(target: "ant_gateway", error = %e, "relay heal: {failure}");
                self.unqueue(records.iter().map(|r| r.address));
            }
        }
    }

    /// When `seg`'s inconclusive read-backs started, if any did in this
    /// run: a restart starts the [`HealTiming::max_wait`] clock again, so
    /// time a relay was down never counts.
    fn failing_since(&self, seg: SegmentName) -> Option<u64> {
        (seg.since_ms != 0 && seg.since_ms >= self.started_ms).then_some(seg.since_ms)
    }

    /// Try a segment again after [`HealTiming::retry`], keeping its round,
    /// its read-backs failing since `since_ms`.
    fn reschedule(&self, path: &Path, seg: SegmentName, since_ms: u64) {
        let later = unix_ms() + ms(self.timing.retry);
        let moved = self
            .dir
            .join(segment_name(later, seg.round, seg.seq, since_ms));
        if let Err(e) = std::fs::rename(path, &moved) {
            tracing::warn!(target: "ant_gateway", error = %e, "relay heal: cannot reschedule a queue segment");
        }
    }

    fn remove_segment(&self, path: &Path, seq: u64) {
        self.retire(path, seq, "cannot remove a healed segment");
    }

    /// Every batch with heal counters.
    #[must_use]
    pub fn batches(&self) -> Vec<([u8; 32], HealUsage)> {
        self.usage
            .lock()
            .expect("heal lock")
            .iter()
            .map(|(b, u)| (*b, *u))
            .collect()
    }
}

fn sub(counter: &AtomicU64, n: u64) {
    let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
        Some(v.saturating_sub(n))
    });
}

/// The open segment new chunks go into.
struct OpenSegment {
    file: BufWriter<std::fs::File>,
    path: PathBuf,
    seq: u64,
    opened: std::time::Instant,
    /// The chunks appended, and the bytes counted for them (magic
    /// included), to check against the file on close.
    addresses: Vec<[u8; 32]>,
    bytes: u64,
}

impl OpenSegment {
    fn create(path: &Path, seq: u64) -> std::io::Result<Self> {
        let mut file = BufWriter::new(std::fs::File::create(path)?);
        file.write_all(SEGMENT_MAGIC)?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
            seq,
            opened: std::time::Instant::now(),
            addresses: Vec::new(),
            bytes: SEGMENT_MAGIC.len() as u64,
        })
    }

    fn append(&mut self, record: &HealRecord) -> std::io::Result<()> {
        let mut buf = Vec::with_capacity(record.encoded_len() as usize);
        record.encode(&mut buf);
        self.file.write_all(&buf)?;
        self.addresses.push(record.address);
        self.bytes += buf.len() as u64;
        Ok(())
    }
}

/// A closed segment's file name: `<due ms>-r<round>-<seq>-s<since
/// ms>.seg`, so names sort by due time. `since` is when its chunks' first
/// inconclusive read-back of this round was, for [`HealTiming::max_wait`];
/// `0` (or no `since`) if none was yet. Only one from this run counts
/// ([`RelayHeal::failing_since`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SegmentName {
    due_ms: u64,
    round: u8,
    seq: u64,
    since_ms: u64,
}

impl SegmentName {
    fn parse(name: &str) -> Option<Self> {
        let stem = name.strip_suffix(".seg")?;
        let mut parts = stem.split('-');
        let due_ms = parts.next()?.parse().ok()?;
        let round = parts.next()?.strip_prefix('r')?.parse().ok()?;
        let seq = parts.next()?.parse().ok()?;
        let since_ms = match parts.next() {
            None => 0,
            Some(s) => s.strip_prefix('s')?.parse().ok()?,
        };
        parts.next().is_none().then_some(Self {
            due_ms,
            round,
            seq,
            since_ms,
        })
    }
}

fn segment_name(due_ms: u64, round: u8, seq: u64, since_ms: u64) -> String {
    format!("{due_ms:014}-r{round}-{seq}-s{since_ms}.seg")
}

/// What a [`read_back`] learned.
struct ReadBack {
    /// Asked about and didn't come back.
    missing: HashSet<[u8; 32]>,
    /// Nobody could be asked about: every one of their closest peers was
    /// skipped by the node's own accounting, or the routed confirmation of
    /// their probe miss was. Neither present nor missing.
    unchecked: HashSet<[u8; 32]>,
    /// How many leading addresses the read-back got to: all of them
    /// unless one of its batches couldn't run.
    checked: usize,
}

/// Read `addresses` back from the network, [`VERIFY_BATCH`] at a time,
/// stopping at the first batch that can't run.
async fn read_back(commands: &mpsc::Sender<ControlCommand>, addresses: &[[u8; 32]]) -> ReadBack {
    let mut out = ReadBack {
        missing: HashSet::new(),
        unchecked: HashSet::new(),
        checked: 0,
    };
    for batch in addresses.chunks(VERIFY_BATCH) {
        let Some(answer) = verify(commands, batch).await else {
            break;
        };
        out.missing.extend(answer.missing);
        out.unchecked.extend(answer.unchecked);
        out.checked += batch.len();
    }
    out
}

/// One `VerifyChunksPresent`'s answer.
#[derive(Debug, PartialEq, Eq)]
struct Verified {
    missing: Vec<[u8; 32]>,
    unchecked: Vec<[u8; 32]>,
}

/// One `VerifyChunksPresent`, or `None` if it couldn't run.
async fn verify(commands: &mpsc::Sender<ControlCommand>, batch: &[[u8; 32]]) -> Option<Verified> {
    let (ack, rx) = oneshot::channel();
    commands
        .send(ControlCommand::VerifyChunksPresent {
            addresses: batch.to_vec(),
            probes: HEAL_PROBES,
            include_shallow: false,
            ack,
        })
        .await
        .ok()?;
    match tokio::time::timeout(VERIFY_TIMEOUT, rx).await {
        Ok(Ok(ControlAck::Ok { message })) => parse_missing(&message),
        Ok(Ok(ControlAck::NotReady { message })) => {
            tracing::debug!(target: "ant_gateway", %message, "relay heal: read-back not ready");
            None
        }
        other => {
            tracing::debug!(target: "ant_gateway", ?other, "relay heal: read-back failed");
            None
        }
    }
}

/// `VerifyChunksPresent`'s answer: `{"checked": n, "missing": ["0x…"],
/// "unchecked": ["0x…"], "unconfirmed": ["0x…"]}`. An `unconfirmed`
/// chunk (a probe miss whose routed confirmation our own accounting
/// starved) was asked by nobody on the route either, so it counts as
/// unchecked here. A node from before `unchecked`/`unconfirmed` leaves
/// them out (it then counted those chunks present or missing, as
/// nothing else can tell).
fn parse_missing(message: &str) -> Option<Verified> {
    #[derive(serde::Deserialize)]
    struct Body {
        missing: Vec<String>,
        #[serde(default)]
        unchecked: Vec<String>,
        #[serde(default)]
        unconfirmed: Vec<String>,
    }
    let body: Body = serde_json::from_str(message).ok()?;
    let parse = |list: &[String]| -> Option<Vec<[u8; 32]>> {
        list.iter()
            .map(|s| {
                let mut a = [0u8; 32];
                hex::decode_to_slice(s.strip_prefix("0x").unwrap_or(s), &mut a).ok()?;
                Some(a)
            })
            .collect()
    };
    Some(Verified {
        missing: parse(&body.missing)?,
        unchecked: parse(&body.unchecked)?
            .into_iter()
            .chain(parse(&body.unconfirmed)?)
            .collect(),
    })
}

/// Push `records` again with their own stamps, deep for CACs. A failed
/// push is only logged: the next read-back finds the chunk missing. The
/// pushes are `direct`, like the relay's first push of each chunk: a
/// relay never hands its own pushes to a relay, which for a batch bound to
/// this node's own relay would loop back into it.
async fn repush(commands: &mpsc::Sender<ControlCommand>, records: &[HealRecord]) {
    use futures::StreamExt;
    let pushes: Vec<_> = records
        .iter()
        .map(|r| {
            let (ack, rx) = oneshot::channel();
            let cmd = match r.kind {
                ChunkKind::Cac => ControlCommand::PushChunk {
                    wire: r.data.clone(),
                    batch_id: r.batch(),
                    stamp: Some(r.stamp.to_vec()),
                    require_deep: true,
                    ack_when_stored: false,
                    direct: true,
                    ack,
                },
                ChunkKind::Soc => ControlCommand::PushSoc {
                    address: r.address,
                    wire: r.data.clone(),
                    batch_id: r.batch(),
                    stamp: Some(r.stamp.to_vec()),
                    ack_when_stored: false,
                    direct: true,
                    ack,
                },
            };
            (r.address, cmd, rx)
        })
        .collect();
    futures::stream::iter(pushes)
        .map(|(address, cmd, rx)| {
            let commands = commands.clone();
            async move {
                if commands.send(cmd).await.is_err() {
                    return;
                }
                match rx.await {
                    Ok(ControlAck::ChunkUploaded { .. }) => {}
                    other => tracing::debug!(
                        target: "ant_gateway",
                        address = %hex::encode(address),
                        ?other,
                        "relay heal: re-push failed",
                    ),
                }
            }
        })
        .buffer_unordered(REPUSH_CONCURRENCY)
        .collect::<()>()
        .await;
}

fn read_file(path: &Path) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?.read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Write `bytes` to `path` through a temporary file, so a crash leaves
/// either the whole segment or none.
fn write_file(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)
}

fn ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, ms)
}

/// The answer to `POST /v0/relay/durability`.
#[derive(Debug, Default, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DurabilityReport {
    /// Addresses asked about.
    pub checked: usize,
    /// How many of them are durable.
    pub durable: usize,
    pub pending: Vec<String>,
    pub missing: Vec<String>,
    /// Never pushed here, forgotten, or not checked: the queue was full,
    /// the relay restarted since, or no read-back could run within
    /// `max_wait` (counted as expired in `GET /v0/relay`).
    pub unknown: Vec<String>,
}

impl RelayHeal {
    /// Sort `addresses` by what the relay knows about them.
    #[must_use]
    pub fn report(&self, addresses: &[[u8; 32]]) -> DurabilityReport {
        let verdicts = self.verdicts.lock().expect("heal lock");
        let mut report = DurabilityReport {
            checked: addresses.len(),
            ..Default::default()
        };
        for a in addresses {
            let hex = || format!("0x{}", hex::encode(a));
            match verdicts.get(a) {
                Some(Durability::Durable) => report.durable += 1,
                Some(Durability::Pending) => report.pending.push(hex()),
                Some(Durability::Missing) => report.missing.push(hex()),
                None => report.unknown.push(hex()),
            }
        }
        report
    }
}

/// `POST /v0/relay/durability` on the relay listener: the body is up to
/// [`MAX_DURABILITY_QUERY`] chunk addresses, 32 bytes each, back to back
/// (`application/octet-stream`). The answer sorts them into durable,
/// pending, missing and unknown. Answering reads only the relay's own
/// records, never the network.
pub(crate) async fn durability_route(
    axum::extract::State(handle): axum::extract::State<crate::handle::GatewayHandle>,
    body: axum::body::Bytes,
) -> axum::response::Response {
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    let Some(heal) = handle.relay.as_ref().and_then(|p| p.heal()) else {
        return crate::error::json_error(StatusCode::NOT_FOUND, "relay heal is off");
    };
    if body.is_empty() || !body.len().is_multiple_of(32) {
        return crate::error::json_error(
            StatusCode::BAD_REQUEST,
            "expected chunk addresses, 32 bytes each",
        );
    }
    if body.len() / 32 > MAX_DURABILITY_QUERY {
        return crate::error::json_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "at most 4096 addresses per request",
        );
    }
    let (addresses, _) = body.as_chunks::<32>();
    axum::Json(heal.report(addresses)).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(n: u8, kind: ChunkKind) -> HealRecord {
        let mut stamp = [0u8; STAMP_SIZE];
        stamp[..32].copy_from_slice(&[0xbb; 32]);
        stamp[40] = n;
        HealRecord {
            kind,
            address: [n; 32],
            stamp,
            data: vec![n; 8 + usize::from(n)],
        }
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ant-relay-heal-{tag}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn fast() -> HealTiming {
        HealTiming {
            window: Duration::from_millis(50),
            settle: Duration::from_millis(50),
            retry: Duration::from_millis(50),
            tick: Duration::from_millis(20),
            remember: Duration::from_hours(1),
            max_wait: Duration::from_mins(10),
            max_queue_bytes: 1 << 20,
            max_verdicts: 1 << 16,
        }
    }

    #[test]
    fn segments_round_trip_and_drop_a_torn_tail() {
        let records = vec![record(1, ChunkKind::Cac), record(2, ChunkKind::Soc)];
        let mut buf = SEGMENT_MAGIC.to_vec();
        for r in &records {
            r.encode(&mut buf);
        }
        assert_eq!(decode_segment(&buf), records);
        // A crash mid-record leaves a torn tail: the whole records survive.
        let mut torn = buf.clone();
        record(3, ChunkKind::Cac).encode(&mut torn);
        torn.truncate(torn.len() - 3);
        assert_eq!(decode_segment(&torn), records);
        // Not a segment.
        assert_eq!(decode_segment(b"something else"), Vec::new());
    }

    #[test]
    fn segment_names_sort_by_due_time() {
        let a = segment_name(999, 0, 7, 5);
        let b = segment_name(1000, 2, 1, 900);
        assert!(a < b);
        assert_eq!(
            SegmentName::parse(&b),
            Some(SegmentName {
                due_ms: 1000,
                round: 2,
                seq: 1,
                since_ms: 900,
            })
        );
        // Names without `since` have had no inconclusive read-back yet.
        assert_eq!(
            SegmentName::parse("00000000001000-r2-1.seg"),
            Some(SegmentName {
                due_ms: 1000,
                round: 2,
                seq: 1,
                since_ms: 0,
            })
        );
        assert_eq!(SegmentName::parse("w3.open"), None);
        assert_eq!(SegmentName::parse("1-r0-1-2.seg"), None);
    }

    #[test]
    fn old_verdicts_are_forgotten_but_updated_ones_kept() {
        let mut v = Verdicts::new(16);
        assert!(v.set_pending([1; 32], 10));
        assert!(v.set_pending([2; 32], 10));
        v.settle([1; 32], Durability::Durable, 50);
        v.forget_before(20);
        assert_eq!(v.get(&[1; 32]), Some(Durability::Durable));
        assert_eq!(v.get(&[2; 32]), None);
        v.forget_before(51);
        assert!(v.settled.is_empty() && v.pending.is_empty());
    }

    fn addr(i: u32) -> [u8; 32] {
        let mut a = [0u8; 32];
        a[..4].copy_from_slice(&i.to_le_bytes());
        a
    }

    #[test]
    fn verdicts_stay_within_their_count_whatever_the_rate() {
        let max = 1000;
        let mut v = Verdicts::new(max);
        // Far more chunks than the bound, each queued then settled, as a
        // saturated relay sees them inside one `remember`.
        for i in 0..20_000u32 {
            assert!(v.set_pending(addr(i), u64::from(i)));
            v.settle(addr(i), Durability::Durable, u64::from(i));
            assert!(v.settled.len() <= max);
            assert!(v.order.len() <= 2 * max + 1024, "{}", v.order.len());
        }
        // The newest are kept, the oldest forgotten early.
        assert_eq!(v.get(&addr(19_999)), Some(Durability::Durable));
        assert_eq!(v.get(&addr(0)), None);
        // Updating one verdict over and over doesn't grow the order either.
        for t in 0..20_000u64 {
            v.settle(addr(7), Durability::Missing, 100_000 + t);
        }
        assert!(v.order.len() <= 2 * max + 1024, "{}", v.order.len());

        // Queued chunks are never pushed out by settled ones; a full
        // `pending` turns new ones away instead.
        let mut v = Verdicts::new(4);
        for i in 0..4 {
            assert!(v.set_pending(addr(i), 0));
        }
        assert!(!v.set_pending(addr(9), 0));
        assert!(v.set_pending(addr(2), 5), "already queued: refreshed");
        for i in 100..200 {
            v.settle(addr(i), Durability::Durable, 1);
        }
        assert!((0..4).all(|i| v.get(&addr(i)) == Some(Durability::Pending)));
        assert_eq!(v.settled.len(), 4);
    }

    /// A node whose read-backs miss each address as many times as
    /// `misses` says, then find it; or answer `NotReady` while
    /// `not_ready` is set.
    struct FakeNode {
        misses: Mutex<HashMap<[u8; 32], u32>>,
        /// Read-backs that can't ask anyone about an address (every
        /// closest peer saturated): that many, then it is asked.
        unchecked: Mutex<HashMap<[u8; 32], u32>>,
        not_ready: std::sync::atomic::AtomicBool,
        /// Read-back calls (counted from 0) answered `NotReady`.
        fail_calls: Mutex<std::collections::HashSet<u64>>,
        pushes: Mutex<Vec<Push>>,
        verifies: AtomicU64,
    }

    /// A push the fake node saw: kind, address, wire, stamp, deep.
    type Push = (ChunkKind, [u8; 32], Vec<u8>, Vec<u8>, bool);

    fn fake_node(misses: &[([u8; 32], u32)]) -> (mpsc::Sender<ControlCommand>, Arc<FakeNode>) {
        let node = Arc::new(FakeNode {
            misses: Mutex::new(misses.iter().copied().collect()),
            unchecked: Mutex::new(HashMap::new()),
            not_ready: std::sync::atomic::AtomicBool::new(false),
            fail_calls: Mutex::new(std::collections::HashSet::new()),
            pushes: Mutex::new(Vec::new()),
            verifies: AtomicU64::new(0),
        });
        let (tx, mut rx) = mpsc::channel::<ControlCommand>(64);
        let n = node.clone();
        tokio::spawn(async move {
            while let Some(cmd) = rx.recv().await {
                match cmd {
                    ControlCommand::VerifyChunksPresent {
                        addresses,
                        probes,
                        include_shallow,
                        ack,
                    } => {
                        assert_eq!((probes, include_shallow), (HEAL_PROBES, false));
                        let call = n.verifies.fetch_add(1, Ordering::SeqCst);
                        if n.not_ready.load(Ordering::SeqCst)
                            || n.fail_calls.lock().unwrap().contains(&call)
                        {
                            let _ = ack.send(ControlAck::NotReady {
                                message: "no peers".into(),
                            });
                            continue;
                        }
                        let mut skips = n.unchecked.lock().unwrap();
                        let (unchecked, asked): (Vec<[u8; 32]>, Vec<[u8; 32]>) =
                            addresses.iter().partition(|a| match skips.get_mut(*a) {
                                Some(left) if *left > 0 => {
                                    *left -= 1;
                                    true
                                }
                                _ => false,
                            });
                        let unchecked: Vec<String> = unchecked
                            .iter()
                            .map(|a| format!("0x{}", hex::encode(a)))
                            .collect();
                        let mut misses = n.misses.lock().unwrap();
                        let missing: Vec<String> = asked
                            .iter()
                            .filter(|a| match misses.get_mut(*a) {
                                Some(left) if *left > 0 => {
                                    *left -= 1;
                                    true
                                }
                                _ => false,
                            })
                            .map(|a| format!("0x{}", hex::encode(a)))
                            .collect();
                        let _ = ack.send(ControlAck::Ok {
                            message: serde_json::json!({
                                "checked": addresses.len(),
                                "missing": missing,
                                "unchecked": unchecked,
                            })
                            .to_string(),
                        });
                    }
                    ControlCommand::PushChunk {
                        wire,
                        stamp,
                        require_deep,
                        direct,
                        ack,
                        ..
                    } => {
                        assert!(direct, "a heal push is never relayed");
                        // Test records' data is the address byte repeated.
                        let address = [wire[8]; 32];
                        n.pushes.lock().unwrap().push((
                            ChunkKind::Cac,
                            address,
                            wire,
                            stamp.unwrap(),
                            require_deep,
                        ));
                        let _ = ack.send(ControlAck::ChunkUploaded {
                            reference: String::new(),
                        });
                    }
                    ControlCommand::PushSoc {
                        address,
                        wire,
                        stamp,
                        direct,
                        ack,
                        ..
                    } => {
                        assert!(direct, "a heal push is never relayed");
                        n.pushes.lock().unwrap().push((
                            ChunkKind::Soc,
                            address,
                            wire,
                            stamp.unwrap(),
                            false,
                        ));
                        let _ = ack.send(ControlAck::ChunkUploaded {
                            reference: String::new(),
                        });
                    }
                    other => panic!("unexpected command {other:?}"),
                }
            }
        });
        (tx, node)
    }

    async fn wait_for(heal: &RelayHeal, addresses: &[[u8; 32]], state: Durability) {
        for _ in 0..200 {
            if addresses.iter().all(|a| heal.durability(a) == Some(state)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!(
            "never {state:?}: {:?}",
            addresses
                .iter()
                .map(|a| heal.durability(a))
                .collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn chunks_that_go_missing_are_pushed_again_before_they_are_durable() {
        let dir = temp_dir("repush");
        let heal = RelayHeal::open(&dir, fast()).unwrap();
        // Chunk 2 is missing on the first read-back; the SOC (3) twice.
        let (commands, node) = fake_node(&[([2; 32], 1), ([3; 32], 2)]);
        tokio::spawn(heal.clone().run(commands));
        let records = [
            record(1, ChunkKind::Cac),
            record(2, ChunkKind::Cac),
            record(3, ChunkKind::Soc),
        ];
        for r in &records {
            heal.enqueue(r.clone());
        }
        assert_eq!(heal.durability(&[1; 32]), Some(Durability::Pending));
        let all: Vec<[u8; 32]> = records.iter().map(|r| r.address).collect();
        wait_for(&heal, &all, Durability::Durable).await;

        // Re-pushed with the original stamp and data, deep for the CAC.
        let pushes = node.pushes.lock().unwrap().clone();
        let r2 = &records[1];
        let r3 = &records[2];
        assert_eq!(
            pushes.iter().filter(|p| p.1 == r2.address).count(),
            1,
            "{pushes:?}"
        );
        assert_eq!(pushes.iter().filter(|p| p.1 == r3.address).count(), 2);
        let p2 = pushes.iter().find(|p| p.1 == r2.address).unwrap();
        assert_eq!(
            (p2.0, &p2.2, &p2.3, p2.4),
            (ChunkKind::Cac, &r2.data, &r2.stamp.to_vec(), true)
        );
        let p3 = pushes.iter().find(|p| p.1 == r3.address).unwrap();
        assert_eq!((p3.0, &p3.2), (ChunkKind::Soc, &r3.data));
        assert!(pushes.iter().all(|p| p.1 != [1; 32]));

        let u = heal.usage(&[0xbb; 32]);
        assert_eq!(
            u,
            HealUsage {
                chunks_read_back: 6,
                chunks_verified: 3,
                chunks_repushed: 3,
                chunks_lost: 0,
            }
        );
        // The queue is empty once everything is durable.
        for _ in 0..100 {
            if heal.status().queued_chunks == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(heal.status().queued_chunks, 0);
        assert_eq!(heal.status().queued_bytes, 0);

        let report = heal.report(&[[1; 32], [2; 32], [9; 32]]);
        assert_eq!(
            report,
            DurabilityReport {
                checked: 3,
                durable: 2,
                unknown: vec![format!("0x{}", hex::encode([9u8; 32]))],
                ..Default::default()
            }
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_chunk_still_missing_after_every_round_is_missing() {
        let dir = temp_dir("lost");
        let heal = RelayHeal::open(&dir, fast()).unwrap();
        let (commands, node) = fake_node(&[([4; 32], u32::MAX)]);
        tokio::spawn(heal.clone().run(commands));
        heal.enqueue(record(4, ChunkKind::Cac));
        wait_for(&heal, &[[4; 32]], Durability::Missing).await;
        assert_eq!(
            node.pushes.lock().unwrap().len(),
            usize::from(MAX_REPUSH_ROUNDS)
        );
        let u = heal.usage(&[0xbb; 32]);
        assert_eq!(
            (u.chunks_read_back, u.chunks_repushed, u.chunks_lost),
            (
                u64::from(MAX_REPUSH_ROUNDS) + 1,
                u64::from(MAX_REPUSH_ROUNDS),
                1
            )
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn an_inconclusive_read_back_uses_up_no_round() {
        let dir = temp_dir("notready");
        let heal = RelayHeal::open(&dir, fast()).unwrap();
        let (commands, node) = fake_node(&[]);
        node.not_ready.store(true, Ordering::SeqCst);
        tokio::spawn(heal.clone().run(commands));
        heal.enqueue(record(5, ChunkKind::Cac));
        for _ in 0..200 {
            if node.verifies.load(Ordering::SeqCst) >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(heal.status().inconclusive >= 3);
        assert_eq!(heal.durability(&[5; 32]), Some(Durability::Pending));
        assert!(node.pushes.lock().unwrap().is_empty());
        node.not_ready.store(false, Ordering::SeqCst);
        wait_for(&heal, &[[5; 32]], Durability::Durable).await;
        assert_eq!(heal.usage(&[0xbb; 32]).chunks_repushed, 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_restarted_relay_picks_up_its_queue() {
        let dir = temp_dir("restart");
        // A segment left open by a crash, and one already closed.
        let mut open = SEGMENT_MAGIC.to_vec();
        record(6, ChunkKind::Cac).encode(&mut open);
        std::fs::write(dir.join("w4.open"), &open).unwrap();
        let mut closed = SEGMENT_MAGIC.to_vec();
        record(7, ChunkKind::Cac).encode(&mut closed);
        std::fs::write(dir.join(segment_name(1, 1, 2, unix_ms())), &closed).unwrap();

        let heal = RelayHeal::open(&dir, fast()).unwrap();
        assert_eq!(heal.durability(&[6; 32]), Some(Durability::Pending));
        assert_eq!(heal.durability(&[7; 32]), Some(Durability::Pending));
        assert_eq!(heal.status().queued_chunks, 2);
        // New segments don't reuse the old numbers.
        assert_eq!(heal.seq.load(Ordering::Relaxed), 5);

        let (commands, _node) = fake_node(&[]);
        tokio::spawn(heal.clone().run(commands));
        wait_for(&heal, &[[6; 32], [7; 32]], Durability::Durable).await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_segment_added_after_start_up_is_healed_and_reported() {
        let dir = temp_dir("late");
        let heal = RelayHeal::open(&dir, fast()).unwrap();
        let (commands, node) = fake_node(&[([9; 32], 1)]);
        tokio::spawn(heal.clone().run(commands));
        // Never counted in: removing it must not wrap the counters.
        let mut seg = SEGMENT_MAGIC.to_vec();
        record(9, ChunkKind::Cac).encode(&mut seg);
        std::fs::write(dir.join(segment_name(1, 0, 900_000, unix_ms())), &seg).unwrap();
        wait_for(&heal, &[[9; 32]], Durability::Durable).await;
        assert_eq!(node.pushes.lock().unwrap().len(), 1);
        for _ in 0..100 {
            if heal.status().queued_bytes == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            (heal.status().queued_chunks, heal.status().queued_bytes),
            (0, 0)
        );

        // The relay's status lists the batch though nothing was pushed for
        // it since start-up.
        let allowlist = dir.join("allowlist.json");
        std::fs::write(&allowlist, r#"{ "batches": [] }"#).unwrap();
        let policy = crate::relay::RelayPolicy::load(
            &allowlist,
            crate::relay::RelayLimits {
                chunks_per_second: 1,
                max_chunks_per_day: None,
            },
        )
        .unwrap();
        policy.set_heal(heal.clone());
        let status = serde_json::to_value(policy.status()).unwrap();
        assert_eq!(status["heal"]["queuedChunks"], 0);
        let batch = &status["batches"][0];
        assert_eq!(batch["batchId"], hex::encode([0xbb; 32]));
        assert_eq!(batch["listed"], false);
        assert_eq!(batch["chunksPushed"], 0);
        assert_eq!(
            (
                &batch["chunksReadBack"],
                &batch["chunksRepushed"],
                &batch["chunksVerified"]
            ),
            (
                &serde_json::json!(2),
                &serde_json::json!(1),
                &serde_json::json!(1)
            )
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_full_queue_skips_the_check_but_not_the_push() {
        let dir = temp_dir("full");
        let mut timing = fast();
        timing.max_queue_bytes = 0;
        let heal = RelayHeal::open(&dir, timing).unwrap();
        heal.enqueue(record(8, ChunkKind::Cac));
        assert_eq!(heal.durability(&[8; 32]), None);
        assert_eq!(heal.status().skipped, 1);
        // A re-sent chunk that can't be checked drops its earlier verdict.
        heal.verdicts
            .lock()
            .unwrap()
            .settle([8; 32], Durability::Durable, unix_ms());
        heal.enqueue(record(8, ChunkKind::Cac));
        assert_eq!(heal.durability(&[8; 32]), None);
        assert_eq!(heal.status().skipped, 2);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn wide_record(i: u32) -> HealRecord {
        let mut r = record(1, ChunkKind::Cac);
        r.address = addr(i);
        r
    }

    #[tokio::test]
    async fn a_partly_inconclusive_read_back_keeps_what_it_checked() {
        let dir = temp_dir("partial");
        // One segment of more than one read-back batch, the second of
        // which can't run the first time.
        let n = VERIFY_BATCH as u32 + 88;
        let mut seg = SEGMENT_MAGIC.to_vec();
        for i in 0..n {
            wide_record(i).encode(&mut seg);
        }
        std::fs::write(dir.join(segment_name(1, 0, 1, unix_ms())), &seg).unwrap();
        let heal = RelayHeal::open(&dir, fast()).unwrap();
        let (commands, node) = fake_node(&[]);
        node.fail_calls.lock().unwrap().insert(1);
        tokio::spawn(heal.clone().run(commands));
        let all: Vec<[u8; 32]> = (0..n).map(addr).collect();
        wait_for(&heal, &all, Durability::Durable).await;
        // The first batch was settled on the first pass and not read back
        // again; only the rest was retried.
        assert_eq!(node.verifies.load(Ordering::SeqCst), 3);
        assert_eq!(heal.usage(&[0xbb; 32]).chunks_read_back, u64::from(n));
        assert_eq!(heal.status().inconclusive, 1);
        for _ in 0..100 {
            if heal.status().queued_chunks == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            (heal.status().queued_chunks, heal.status().queued_bytes),
            (0, 0)
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_chunk_without_a_conclusive_read_back_is_given_up_on() {
        let dir = temp_dir("expire");
        let mut timing = fast();
        timing.max_wait = Duration::from_millis(200);
        let heal = RelayHeal::open(&dir, timing).unwrap();
        let (commands, node) = fake_node(&[]);
        node.not_ready.store(true, Ordering::SeqCst);
        tokio::spawn(heal.clone().run(commands));
        heal.enqueue(record(5, ChunkKind::Cac));
        for _ in 0..200 {
            if heal.durability(&[5; 32]).is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(heal.durability(&[5; 32]), None);
        let st = heal.status();
        assert_eq!((st.expired, st.queued_chunks, st.queued_bytes), (1, 0, 0));
        assert!(st.inconclusive >= 1);
        let left: Vec<_> = std::fs::read_dir(&dir).unwrap().collect();
        assert!(left.is_empty(), "{left:?}");
        // Read back no more once given up on.
        let verifies = node.verifies.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(node.verifies.load(Ordering::SeqCst), verifies);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_segment_that_only_waited_is_still_read_back() {
        let dir = temp_dir("waited");
        // Queued long ago, longer than `max_wait`, by a relay that was
        // down since; and an empty segment a crash left.
        let mut seg = SEGMENT_MAGIC.to_vec();
        record(6, ChunkKind::Cac).encode(&mut seg);
        std::fs::write(dir.join(segment_name(1, 0, 1, 1)), &seg).unwrap();
        std::fs::write(dir.join(segment_name(1, 0, 2, 1)), SEGMENT_MAGIC).unwrap();
        std::fs::write(dir.join("w3.open"), b"").unwrap();
        let mut timing = fast();
        timing.max_wait = Duration::from_millis(1);
        let heal = RelayHeal::open(&dir, timing).unwrap();
        let (commands, _node) = fake_node(&[]);
        tokio::spawn(heal.clone().run(commands));
        wait_for(&heal, &[[6; 32]], Durability::Durable).await;
        for _ in 0..100 {
            if std::fs::read_dir(&dir).unwrap().next().is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let left: Vec<_> = std::fs::read_dir(&dir).unwrap().collect();
        assert!(left.is_empty(), "{left:?}");
        let st = heal.status();
        assert_eq!(
            (
                st.expired,
                st.inconclusive,
                st.queued_chunks,
                st.queued_bytes
            ),
            (0, 0, 0, 0)
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_first_inconclusive_read_back_never_expires_a_segment_that_waited() {
        let dir = temp_dir("waited-notready");
        // Queued long before `max_wait`, by a relay that was down since:
        // one segment that never had a read-back, and one whose read-backs
        // were already failing in the earlier run.
        for (seq, n, since) in [(1, 6, 0), (2, 7, 1)] {
            let mut seg = SEGMENT_MAGIC.to_vec();
            record(n, ChunkKind::Cac).encode(&mut seg);
            std::fs::write(dir.join(segment_name(1, 0, seq, since)), &seg).unwrap();
        }
        let mut timing = fast();
        timing.max_wait = Duration::from_millis(1);
        let heal = RelayHeal::open(&dir, timing).unwrap();
        // The restarted relay has no peers for its first read-backs.
        let (commands, node) = fake_node(&[]);
        node.fail_calls.lock().unwrap().extend([0, 1]);
        tokio::spawn(heal.clone().run(commands));
        wait_for(&heal, &[[6; 32], [7; 32]], Durability::Durable).await;
        let st = heal.status();
        assert_eq!(st.expired, 0);
        assert!(st.inconclusive >= 1);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_resent_chunk_given_up_on_answers_unknown_not_its_old_verdict() {
        let dir = temp_dir("resent");
        let mut timing = fast();
        timing.max_wait = Duration::from_millis(200);
        let heal = RelayHeal::open(&dir, timing).unwrap();
        let (commands, node) = fake_node(&[]);
        tokio::spawn(heal.clone().run(commands));
        heal.enqueue(record(5, ChunkKind::Cac));
        wait_for(&heal, &[[5; 32]], Durability::Durable).await;
        // Sent again; no read-back reaches it this time.
        node.not_ready.store(true, Ordering::SeqCst);
        heal.enqueue(record(5, ChunkKind::Cac));
        assert_eq!(heal.durability(&[5; 32]), Some(Durability::Pending));
        for _ in 0..200 {
            if heal.status().expired == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(heal.status().expired, 1);
        assert_eq!(heal.durability(&[5; 32]), None);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_chunk_unqueued_unchecked_drops_its_old_verdict() {
        let mut v = Verdicts::new(8);
        v.settle([1; 32], Durability::Missing, 10);
        assert!(v.set_pending([1; 32], 20));
        v.clear_pending(&[1; 32]);
        assert_eq!(v.get(&[1; 32]), None);
        // A later settle of other chunks skips its stale order entry.
        for i in 2..20 {
            v.settle([i; 32], Durability::Durable, 30);
        }
        assert!(v.settled.len() <= 8);
    }

    #[tokio::test]
    async fn files_a_restarted_relay_cannot_use_do_not_stop_it() {
        let dir = temp_dir("badfiles");
        // A half-written follow-up that can't be removed, a segment that
        // can't be read, an open segment that can't be read once closed,
        // and a good segment.
        std::fs::create_dir_all(dir.join("x.tmp").join("in")).unwrap();
        std::fs::create_dir_all(dir.join(segment_name(1, 0, 3, 0)).join("in")).unwrap();
        std::fs::create_dir_all(dir.join("w9.open").join("in")).unwrap();
        let mut seg = SEGMENT_MAGIC.to_vec();
        record(6, ChunkKind::Cac).encode(&mut seg);
        std::fs::write(dir.join(segment_name(1, 0, 4, 0)), &seg).unwrap();

        let heal = RelayHeal::open(&dir, fast()).unwrap();
        assert_eq!(heal.status().queued_chunks, 1);
        // New segments don't take a name a file still holds.
        assert_eq!(heal.seq.load(Ordering::Relaxed), 10);
        let (commands, _node) = fake_node(&[]);
        tokio::spawn(heal.clone().run(commands));
        wait_for(&heal, &[[6; 32]], Durability::Durable).await;
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn max_wait_stays_well_inside_remember() {
        let dir = temp_dir("clamp");
        let mut timing = fast();
        timing.max_wait = Duration::from_hours(48);
        let heal = RelayHeal::open(&dir, timing).unwrap();
        assert_eq!(heal.timing.max_wait, Duration::from_mins(30));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn chunks_the_writer_cannot_queue_are_not_left_pending() {
        let dir = temp_dir("nowrite");
        let heal = RelayHeal::open(&dir, fast()).unwrap();
        // No directory to write segments into.
        std::fs::remove_dir_all(&dir).unwrap();
        let (commands, _node) = fake_node(&[]);
        tokio::spawn(heal.clone().run(commands));
        let n = 500u32;
        let enqueuers: Vec<_> = (0..4)
            .map(|k| {
                let heal = heal.clone();
                tokio::spawn(async move {
                    for i in (k..n).step_by(4) {
                        heal.enqueue(wide_record(i));
                    }
                })
            })
            .collect();
        for e in enqueuers {
            e.await.unwrap();
        }
        for _ in 0..200 {
            if heal.status().skipped == u64::from(n) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let st = heal.status();
        assert_eq!((st.skipped, st.queued_chunks), (u64::from(n), 0));
        assert!((0..n).all(|i| heal.durability(&addr(i)).is_none()));
    }

    #[tokio::test]
    async fn a_segment_short_of_what_was_counted_is_reconciled_on_close() {
        let dir = temp_dir("short");
        let heal = RelayHeal::open(&dir, fast()).unwrap();
        let mut seg = heal.start_segment().unwrap();
        for n in [1, 2] {
            let r = record(n, ChunkKind::Cac);
            assert!(heal
                .verdicts
                .lock()
                .unwrap()
                .set_pending(r.address, unix_ms()));
            seg.append(&r).unwrap();
            heal.queued_chunks.fetch_add(1, Ordering::Relaxed);
            heal.queued_bytes
                .fetch_add(r.encoded_len(), Ordering::Relaxed);
        }
        // The second record never fully reached the disk.
        seg.file.flush().unwrap();
        let len = std::fs::metadata(&seg.path).unwrap().len();
        seg.file.get_ref().set_len(len - 3).unwrap();
        seg.file.get_mut().sync_all().unwrap();
        heal.close(seg);

        assert_eq!(heal.durability(&[1; 32]), Some(Durability::Pending));
        assert_eq!(heal.durability(&[2; 32]), None);
        let closed: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        assert_eq!(closed.len(), 1);
        let on_disk = std::fs::metadata(&closed[0]).unwrap().len();
        let st = heal.status();
        assert_eq!(
            (st.queued_chunks, st.queued_bytes, st.skipped),
            (1, on_disk, 1)
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_chunk_nobody_could_be_asked_about_is_not_durable() {
        let dir = temp_dir("unchecked");
        let mut timing = fast();
        timing.max_wait = Duration::from_secs(60);
        let heal = RelayHeal::open(&dir, timing).unwrap();
        let (commands, node) = fake_node(&[]);
        // Chunk 5's closest peers are all saturated for two read-backs.
        node.unchecked.lock().unwrap().insert([5; 32], 2);
        tokio::spawn(heal.clone().run(commands));
        heal.enqueue(record(4, ChunkKind::Cac));
        heal.enqueue(record(5, ChunkKind::Cac));
        wait_for(&heal, &[[4; 32]], Durability::Durable).await;
        // Its neighbour in the segment is settled; it is not, nor counted.
        assert_eq!(heal.durability(&[5; 32]), Some(Durability::Pending));
        let u = heal.usage(&[0xbb; 32]);
        assert_eq!((u.chunks_read_back, u.chunks_verified), (1, 1));
        assert!(node.pushes.lock().unwrap().is_empty());
        // Asked about at last, it is.
        wait_for(&heal, &[[5; 32]], Durability::Durable).await;
        let u = heal.usage(&[0xbb; 32]);
        assert_eq!((u.chunks_read_back, u.chunks_verified), (2, 2));
        assert!(node.verifies.load(Ordering::SeqCst) >= 3);
        for _ in 0..100 {
            if heal.status().queued_bytes == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let st = heal.status();
        assert_eq!((st.queued_chunks, st.queued_bytes, st.expired), (0, 0, 0));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_chunk_nobody_is_ever_asked_about_expires_unknown() {
        let dir = temp_dir("unchecked-expire");
        let mut timing = fast();
        timing.max_wait = Duration::from_millis(200);
        let heal = RelayHeal::open(&dir, timing).unwrap();
        let (commands, node) = fake_node(&[]);
        node.unchecked.lock().unwrap().insert([5; 32], u32::MAX);
        tokio::spawn(heal.clone().run(commands));
        heal.enqueue(record(5, ChunkKind::Cac));
        for _ in 0..200 {
            if heal.status().expired == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let st = heal.status();
        assert_eq!((st.expired, st.queued_chunks, st.queued_bytes), (1, 0, 0));
        assert_eq!(heal.durability(&[5; 32]), None);
        assert_eq!(heal.usage(&[0xbb; 32]).chunks_verified, 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_read_back_answer_without_unchecked_still_parses() {
        let a = format!("0x{}", hex::encode([7u8; 32]));
        assert_eq!(
            parse_missing(&format!(r#"{{"checked":2,"missing":["{a}"]}}"#)),
            Some(Verified {
                missing: vec![[7; 32]],
                unchecked: vec![],
            })
        );
        assert_eq!(
            parse_missing(&format!(
                r#"{{"checked":2,"missing":[],"unchecked":["{a}"]}}"#
            )),
            Some(Verified {
                missing: vec![],
                unchecked: vec![[7; 32]],
            })
        );
        // A probe miss whose route our own accounting starved was asked
        // by nobody on the route: unchecked, not missing (R4-F1 on PR #355).
        let b = format!("0x{}", hex::encode([8u8; 32]));
        assert_eq!(
            parse_missing(&format!(
                r#"{{"checked":3,"missing":[],"unchecked":["{a}"],"unconfirmed":["{b}"]}}"#
            )),
            Some(Verified {
                missing: vec![],
                unchecked: vec![[7; 32], [8; 32]],
            })
        );
    }

    #[tokio::test]
    async fn a_counted_segment_that_turns_unreadable_is_let_go_of_whole() {
        let dir = temp_dir("unreadable-later");
        let mut seg = SEGMENT_MAGIC.to_vec();
        record(6, ChunkKind::Cac).encode(&mut seg);
        record(7, ChunkKind::Cac).encode(&mut seg);
        let name = segment_name(1, 0, 1, 0);
        std::fs::write(dir.join(&name), &seg).unwrap();
        let mut timing = fast();
        timing.max_wait = Duration::from_millis(200);
        let heal = RelayHeal::open(&dir, timing).unwrap();
        assert_eq!(heal.status().queued_chunks, 2);
        // Swapped for something that can't be read, or removed, before it
        // is due: a directory.
        std::fs::remove_file(dir.join(&name)).unwrap();
        std::fs::create_dir_all(dir.join(&name).join("in")).unwrap();
        let (commands, node) = fake_node(&[]);
        tokio::spawn(heal.clone().run(commands));
        for _ in 0..200 {
            if heal.status().expired == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let st = heal.status();
        assert_eq!((st.expired, st.queued_chunks, st.queued_bytes), (2, 0, 0));
        // Its chunks are no longer pending: a re-send is queued again.
        assert_eq!(heal.durability(&[6; 32]), None);
        heal.enqueue(record(6, ChunkKind::Cac));
        wait_for(&heal, &[[6; 32]], Durability::Durable).await;
        // The file that can't be removed is left alone, not retried.
        let verifies = node.verifies.load(Ordering::SeqCst);
        assert!(heal.dropped.lock().unwrap().contains(&1));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(heal.status().expired, 2);
        assert_eq!(node.verifies.load(Ordering::SeqCst), verifies);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_segment_unreadable_at_start_counts_its_chunks_once_it_reads() {
        let dir = temp_dir("readable-later");
        let mut seg = SEGMENT_MAGIC.to_vec();
        record(6, ChunkKind::Cac).encode(&mut seg);
        record(7, ChunkKind::Cac).encode(&mut seg);
        let name = segment_name(1, 0, 1, 0);
        // A directory at start-up: can't be read.
        std::fs::create_dir_all(dir.join(&name)).unwrap();
        // And a counted one beside it, healed after.
        let mut other = SEGMENT_MAGIC.to_vec();
        record(8, ChunkKind::Cac).encode(&mut other);
        std::fs::write(dir.join(segment_name(u64::MAX / 2, 0, 2, 0)), &other).unwrap();
        let heal = RelayHeal::open(&dir, fast()).unwrap();
        assert_eq!(heal.status().queued_chunks, 1);
        // Readable again before it is due.
        std::fs::remove_dir(dir.join(&name)).unwrap();
        std::fs::write(dir.join(&name), &seg).unwrap();
        let (commands, _node) = fake_node(&[]);
        let healer = tokio::spawn(heal.clone().run(commands));
        wait_for(&heal, &[[6; 32], [7; 32]], Durability::Durable).await;
        for _ in 0..100 {
            if heal.status().queued_bytes == other.len() as u64 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let st = heal.status();
        // Only the one not yet due is still counted.
        assert_eq!((st.queued_chunks, st.queued_bytes), (1, other.len() as u64));
        healer.abort();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
