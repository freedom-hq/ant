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
//!    up no round: the segment is tried again later.
//! 4. The chunk then leaves the queue. Its verdict is kept for
//!    [`HealTiming::remember`], for clients that ask
//!    (`POST /v0/relay/durability` on the relay listener, see
//!    [`durability_route`]).
//!
//! Read-backs are paid like pushes, so heal roughly doubles a batch's
//! bandwidth; `GET /v0/relay` counts them per batch. The queue is bounded
//! by [`HealTiming::max_queue_bytes`]: past it, chunks are pushed as
//! before but not checked, and counted as skipped. Verdicts live in
//! memory, so a restarted relay answers `unknown` for chunks it verified
//! before; chunks still queued are picked up again from disk.

use std::collections::{HashMap, VecDeque};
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
    /// The queue's size on disk past which chunks are not checked.
    pub max_queue_bytes: u64,
}

impl Default for HealTiming {
    fn default() -> Self {
        Self {
            window: Duration::from_secs(10),
            settle: Duration::from_secs(30),
            retry: Duration::from_mins(1),
            tick: Duration::from_secs(5),
            remember: Duration::from_hours(24),
            max_queue_bytes: 4 << 30,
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
    /// Chunks pushed but not checked: the queue was full.
    pub skipped: u64,
    /// Read-backs that couldn't run (no peers, a timeout); their chunks
    /// were tried again later.
    pub inconclusive: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum HealError {
    #[error("relay heal queue {path}: {source}")]
    Io {
        path: String,
        source: std::io::Error,
    },
}

struct Verdicts {
    states: HashMap<[u8; 32], (Durability, u64)>,
    /// Insertion order, for forgetting old verdicts. An entry whose time
    /// no longer matches the map's was updated since and is skipped.
    order: VecDeque<([u8; 32], u64)>,
}

impl Verdicts {
    fn set(&mut self, address: [u8; 32], state: Durability, now_ms: u64) {
        self.states.insert(address, (state, now_ms));
        self.order.push_back((address, now_ms));
    }

    fn forget_before(&mut self, cutoff_ms: u64) {
        while let Some(&(address, at)) = self.order.front() {
            if at >= cutoff_ms {
                break;
            }
            self.order.pop_front();
            if self.states.get(&address).is_some_and(|&(_, t)| t == at) {
                self.states.remove(&address);
            }
        }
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
    seq: AtomicU64,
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
    /// is pending again.
    pub fn open(dir: impl Into<PathBuf>, timing: HealTiming) -> Result<Arc<Self>, HealError> {
        let dir = dir.into();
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
            verdicts: Mutex::new(Verdicts {
                states: HashMap::new(),
                order: VecDeque::new(),
            }),
            usage: Mutex::new(HashMap::new()),
            queued_chunks: AtomicU64::new(0),
            queued_bytes: AtomicU64::new(0),
            skipped: AtomicU64::new(0),
            inconclusive: AtomicU64::new(0),
            seq: AtomicU64::new(0),
        };

        let now = unix_ms();
        let mut max_seq = 0;
        for entry in std::fs::read_dir(&dir).map_err(io)? {
            let path = entry.map_err(io)?.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if path.extension().is_some_and(|e| e == "tmp") {
                // A follow-up segment a crash left half written; its
                // chunks are still in the segment it came from.
                std::fs::remove_file(&path).map_err(io)?;
                continue;
            }
            let segment = if let Some(seq) = name
                .strip_suffix(".open")
                .and_then(|s| s.strip_prefix('w'))
                .and_then(|s| s.parse::<u64>().ok())
            {
                let closed = dir.join(segment_name(now + ms(timing.settle), 0, seq));
                std::fs::rename(&path, &closed).map_err(io)?;
                max_seq = max_seq.max(seq);
                closed
            } else if let Some(seg) = SegmentName::parse(name) {
                max_seq = max_seq.max(seg.seq);
                path
            } else {
                continue;
            };
            let bytes = std::fs::read(&segment).map_err(io)?;
            let records = decode_segment(&bytes);
            heal.queued_bytes
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            heal.queued_chunks
                .fetch_add(records.len() as u64, Ordering::Relaxed);
            let mut verdicts = heal.verdicts.lock().expect("heal lock");
            for r in &records {
                verdicts.set(r.address, Durability::Pending, now);
            }
        }
        heal.seq.store(max_seq + 1, Ordering::Relaxed);
        Ok(Arc::new(heal))
    }

    /// Queue a chunk the relay just pushed. Never blocks: with the queue
    /// full, on disk or in memory, the chunk is skipped and counted. A
    /// chunk already waiting (a client's retry) isn't queued twice.
    pub fn enqueue(&self, record: HealRecord) {
        if self.durability(&record.address) == Some(Durability::Pending) {
            return;
        }
        if self.queued_bytes.load(Ordering::Relaxed) + record.encoded_len()
            > self.timing.max_queue_bytes
        {
            self.skipped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let address = record.address;
        match self.tx.try_send(record) {
            Ok(()) => self.verdicts.lock().expect("heal lock").set(
                address,
                Durability::Pending,
                unix_ms(),
            ),
            Err(_) => {
                self.skipped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// What the relay knows about `address`: `None` if it never pushed
    /// it, forgot it, or didn't queue it.
    #[must_use]
    pub fn durability(&self, address: &[u8; 32]) -> Option<Durability> {
        self.verdicts
            .lock()
            .expect("heal lock")
            .states
            .get(address)
            .map(|&(s, _)| s)
    }

    #[must_use]
    pub fn status(&self) -> HealStatus {
        HealStatus {
            queued_chunks: self.queued_chunks.load(Ordering::Relaxed),
            queued_bytes: self.queued_bytes.load(Ordering::Relaxed),
            skipped: self.skipped.load(Ordering::Relaxed),
            inconclusive: self.inconclusive.load(Ordering::Relaxed),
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
                    if let Some(seg) = open.as_mut() {
                        if let Err(e) = seg.append(&record) {
                            tracing::warn!(target: "ant_gateway", error = %e, "relay heal: queue write failed; chunk not checked");
                            self.skipped.fetch_add(1, Ordering::Relaxed);
                            self.verdicts.lock().expect("heal lock").states.remove(&record.address);
                        } else {
                            self.queued_chunks.fetch_add(1, Ordering::Relaxed);
                            self.queued_bytes.fetch_add(record.encoded_len(), Ordering::Relaxed);
                        }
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
                tracing::warn!(target: "ant_gateway", error = %e, path = %path.display(), "relay heal: cannot open a queue segment");
                None
            }
        }
    }

    fn close(&self, seg: OpenSegment) {
        let OpenSegment {
            file, path, seq, ..
        } = seg;
        if let Err(e) = file.into_inner().map(drop) {
            tracing::warn!(target: "ant_gateway", error = %e, "relay heal: queue flush failed");
        }
        let due = unix_ms() + ms(self.timing.settle);
        let closed = self.dir.join(segment_name(due, 0, seq));
        if let Err(e) = std::fs::rename(&path, &closed) {
            tracing::warn!(target: "ant_gateway", error = %e, "relay heal: cannot close a queue segment");
        }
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
        due.sort_by_key(|(_, s)| (s.due_ms, s.seq));
        due
    }

    /// Read back one segment's chunks and act on the result. `false`: the
    /// read-back was inconclusive and the segment was put back.
    async fn heal_segment(
        &self,
        commands: &mpsc::Sender<ControlCommand>,
        path: &Path,
        seg: SegmentName,
    ) -> bool {
        let bytes = match read_file(path) {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(target: "ant_gateway", error = %e, path = %path.display(), "relay heal: cannot read a queue segment; dropping it");
                let _ = std::fs::remove_file(path);
                return true;
            }
        };
        let records = decode_segment(&bytes);
        let addresses: Vec<[u8; 32]> = records.iter().map(|r| r.address).collect();

        let Some(missing) = read_back(commands, &addresses).await else {
            self.inconclusive.fetch_add(1, Ordering::Relaxed);
            let later = unix_ms() + ms(self.timing.retry);
            let moved = self.dir.join(segment_name(later, seg.round, seg.seq));
            if let Err(e) = std::fs::rename(path, &moved) {
                tracing::warn!(target: "ant_gateway", error = %e, "relay heal: cannot reschedule a queue segment");
            }
            tracing::info!(target: "ant_gateway", chunks = records.len(), "relay heal: read-back inconclusive; trying again later");
            return false;
        };

        let now = unix_ms();
        let mut again = Vec::new();
        {
            let mut usage = self.usage.lock().expect("heal lock");
            let mut verdicts = self.verdicts.lock().expect("heal lock");
            for r in &records {
                let u = usage.entry(r.batch()).or_default();
                u.chunks_read_back += 1;
                if !missing.contains(&r.address) {
                    u.chunks_verified += 1;
                    verdicts.set(r.address, Durability::Durable, now);
                } else if seg.round >= MAX_REPUSH_ROUNDS {
                    u.chunks_lost += 1;
                    verdicts.set(r.address, Durability::Missing, now);
                } else {
                    u.chunks_repushed += 1;
                    verdicts.set(r.address, Durability::Pending, now);
                    again.push(r.clone());
                }
            }
        }
        if !missing.is_empty() {
            tracing::info!(
                target: "ant_gateway",
                chunks = records.len(),
                missing = missing.len(),
                round = seg.round,
                "relay heal: chunks missing after the push",
            );
        }

        if !again.is_empty() {
            repush(commands, &again).await;
            let next = segment_name(now + ms(self.timing.settle), seg.round + 1, seg.seq);
            let mut buf = SEGMENT_MAGIC.to_vec();
            for r in &again {
                r.encode(&mut buf);
            }
            match write_file(&self.dir.join(&next), &buf) {
                Ok(()) => {
                    self.queued_bytes
                        .fetch_add(buf.len() as u64, Ordering::Relaxed);
                    self.queued_chunks
                        .fetch_add(again.len() as u64, Ordering::Relaxed);
                }
                Err(e) => {
                    tracing::warn!(target: "ant_gateway", error = %e, "relay heal: cannot queue re-pushed chunks; not checking them again");
                    let mut verdicts = self.verdicts.lock().expect("heal lock");
                    for r in &again {
                        verdicts.states.remove(&r.address);
                    }
                }
            }
        }
        if let Err(e) = std::fs::remove_file(path) {
            tracing::warn!(target: "ant_gateway", error = %e, "relay heal: cannot remove a healed segment");
        } else {
            // Saturating: a segment someone put in the directory after
            // start-up was never counted in.
            sub(&self.queued_bytes, bytes.len() as u64);
            sub(&self.queued_chunks, records.len() as u64);
        }
        true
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
        })
    }

    fn append(&mut self, record: &HealRecord) -> std::io::Result<()> {
        let mut buf = Vec::with_capacity(record.encoded_len() as usize);
        record.encode(&mut buf);
        self.file.write_all(&buf)
    }
}

/// A closed segment's file name: `<due ms>-r<round>-<seq>.seg`, so names
/// sort by due time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SegmentName {
    due_ms: u64,
    round: u8,
    seq: u64,
}

impl SegmentName {
    fn parse(name: &str) -> Option<Self> {
        let stem = name.strip_suffix(".seg")?;
        let mut parts = stem.split('-');
        let due_ms = parts.next()?.parse().ok()?;
        let round = parts.next()?.strip_prefix('r')?.parse().ok()?;
        let seq = parts.next()?.parse().ok()?;
        parts
            .next()
            .is_none()
            .then_some(Self { due_ms, round, seq })
    }
}

fn segment_name(due_ms: u64, round: u8, seq: u64) -> String {
    format!("{due_ms:014}-r{round}-{seq}.seg")
}

/// Read `addresses` back from the network; the ones that didn't come
/// back, or `None` if the read-back couldn't run.
async fn read_back(
    commands: &mpsc::Sender<ControlCommand>,
    addresses: &[[u8; 32]],
) -> Option<std::collections::HashSet<[u8; 32]>> {
    let mut missing = std::collections::HashSet::new();
    for batch in addresses.chunks(VERIFY_BATCH) {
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
            Ok(Ok(ControlAck::Ok { message })) => missing.extend(parse_missing(&message)?),
            Ok(Ok(ControlAck::NotReady { message })) => {
                tracing::debug!(target: "ant_gateway", %message, "relay heal: read-back not ready");
                return None;
            }
            other => {
                tracing::debug!(target: "ant_gateway", ?other, "relay heal: read-back failed");
                return None;
            }
        }
    }
    Some(missing)
}

/// `VerifyChunksPresent`'s answer: `{"checked": n, "missing": ["0x…"]}`.
fn parse_missing(message: &str) -> Option<Vec<[u8; 32]>> {
    #[derive(serde::Deserialize)]
    struct Body {
        missing: Vec<String>,
    }
    let body: Body = serde_json::from_str(message).ok()?;
    body.missing
        .iter()
        .map(|s| {
            let mut a = [0u8; 32];
            hex::decode_to_slice(s.strip_prefix("0x").unwrap_or(s), &mut a).ok()?;
            Some(a)
        })
        .collect()
}

/// Push `records` again with their own stamps, deep for CACs. A failed
/// push is only logged: the next read-back finds the chunk missing.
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
                    ack,
                },
                ChunkKind::Soc => ControlCommand::PushSoc {
                    address: r.address,
                    wire: r.data.clone(),
                    batch_id: r.batch(),
                    stamp: Some(r.stamp.to_vec()),
                    ack_when_stored: false,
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
    /// Never pushed here, forgotten, or not checked (the queue was full,
    /// or the relay restarted since).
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
            match verdicts.states.get(a).map(|&(s, _)| s) {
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
            max_queue_bytes: 1 << 20,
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
        let a = segment_name(999, 0, 7);
        let b = segment_name(1000, 2, 1);
        assert!(a < b);
        assert_eq!(
            SegmentName::parse(&b),
            Some(SegmentName {
                due_ms: 1000,
                round: 2,
                seq: 1
            })
        );
        assert_eq!(SegmentName::parse("w3.open"), None);
        assert_eq!(SegmentName::parse("1-r0-1-2.seg"), None);
    }

    #[test]
    fn old_verdicts_are_forgotten_but_updated_ones_kept() {
        let mut v = Verdicts {
            states: HashMap::new(),
            order: VecDeque::new(),
        };
        v.set([1; 32], Durability::Pending, 10);
        v.set([2; 32], Durability::Pending, 10);
        v.set([1; 32], Durability::Durable, 50);
        v.forget_before(20);
        assert_eq!(v.states.get(&[1; 32]), Some(&(Durability::Durable, 50)));
        assert!(!v.states.contains_key(&[2; 32]));
        v.forget_before(51);
        assert!(v.states.is_empty());
    }

    /// A node whose read-backs miss each address as many times as
    /// `misses` says, then find it; or answer `NotReady` while
    /// `not_ready` is set.
    struct FakeNode {
        misses: Mutex<HashMap<[u8; 32], u32>>,
        not_ready: std::sync::atomic::AtomicBool,
        pushes: Mutex<Vec<Push>>,
        verifies: AtomicU64,
    }

    /// A push the fake node saw: kind, address, wire, stamp, deep.
    type Push = (ChunkKind, [u8; 32], Vec<u8>, Vec<u8>, bool);

    fn fake_node(misses: &[([u8; 32], u32)]) -> (mpsc::Sender<ControlCommand>, Arc<FakeNode>) {
        let node = Arc::new(FakeNode {
            misses: Mutex::new(misses.iter().copied().collect()),
            not_ready: std::sync::atomic::AtomicBool::new(false),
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
                        n.verifies.fetch_add(1, Ordering::SeqCst);
                        if n.not_ready.load(Ordering::SeqCst) {
                            let _ = ack.send(ControlAck::NotReady {
                                message: "no peers".into(),
                            });
                            continue;
                        }
                        let mut misses = n.misses.lock().unwrap();
                        let missing: Vec<String> = addresses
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
                            })
                            .to_string(),
                        });
                    }
                    ControlCommand::PushChunk {
                        wire,
                        stamp,
                        require_deep,
                        ack,
                        ..
                    } => {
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
                        ack,
                        ..
                    } => {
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
        std::fs::write(dir.join(segment_name(1, 1, 2)), &closed).unwrap();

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
        std::fs::write(dir.join(segment_name(1, 0, 900_000)), &seg).unwrap();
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
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
