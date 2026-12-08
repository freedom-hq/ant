//! Hand-written `extern "C"` FFI surface for the iOS download smoke test
//! (PLAN.md § 9, "iOS download smoke test (pre-FFI)").
//!
//! Four entry points — deliberately small, deliberately C-shaped, no
//! `UniFFI`, no `.udl`, no codegen. The full mobile artefact in Phase 4
//! replaces this with a UniFFI-generated `.xcframework`; this crate is
//! expected to be deleted (or promoted) when that lands.
//!
//! * [`ant_init`] spawns a Tokio runtime, drives the `ant-node` loop in
//!   the background, and returns an opaque handle.
//! * [`ant_download`] takes a reference string (`<64-hex>`,
//!   `bytes://<hex>`, or `bzz://<hex>[/path]`), drives the retrieval
//!   through the existing `ControlCommand` channel, and hands back an
//!   allocated byte buffer.
//! * [`ant_free_buffer`] / [`ant_free_string`] free buffers owned by
//!   this crate.
//! * [`ant_shutdown`] drops the handle and cleans up the runtime.
//!
//! **Thread-safety:** the handle itself is `Send + Sync`, so the host
//! app can call `ant_download` from any thread. Concurrent
//! `ant_download` calls are allowed and share the node's cache /
//! retrieval pipeline; the mpsc command channel serialises dispatch.

pub mod bench;

mod cache;
pub mod catalog;
mod chain_transport;
mod drive;
mod gateway;
#[cfg(feature = "jni")]
mod jni;
mod manifest;
#[cfg(test)]
mod parity_guard;
pub mod publisher;
mod stream;
#[cfg(feature = "jni")]
mod stream_jni;

// The gateway FFI lives in a private submodule; re-export its C-ABI
// entry points at the crate root so workspace Rust callers (and tests)
// can reference them by path, the same way `ant_init` is reachable.
// The `#[no_mangle]` symbols are unaffected — this only adds Rust paths.
pub use chain_transport::{
    ant_set_chain_transport, AntChainTransportFn, ANT_CHAIN_TRANSPORT_NULL_HANDLE,
    ANT_CHAIN_TRANSPORT_OK, ANT_CHAIN_TRANSPORT_UNSUPPORTED,
};
pub use gateway::{
    ant_chain_init, ant_set_gateway_allowed_hosts, ant_set_gateway_cors, ant_start_gateway,
    ant_stop_gateway,
};

use ant_control::{
    ControlAck, ControlCommand, GetProgress, IdentityInfo, PeerInfo, RetrievalInfo, StatusSnapshot,
};
use ant_crypto::{
    ethereum_address_from_public_key, keccak256, overlay_from_ethereum_address,
    random_overlay_nonce, random_secp256k1_secret, OVERLAY_NONCE_LEN, SECP256K1_SECRET_LEN,
};
use ant_node::{run_node, NodeConfig, UploadManager};
use ant_p2p::UploadRuntime;
use ant_retrieval::{DiskChunkCache, InMemoryChunkCache};
use k256::ecdsa::SigningKey;
use libp2p::identity::{self, Keypair};
use serde::{Deserialize, Serialize};
use std::ffi::{c_char, c_int, c_void, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use stream::AntStream;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, watch, Notify};

/// Overall deadline for a single `ant_download` call, covering both
/// cold-start peer warmup and the actual chunk retrieval. 10 minutes
/// is comfortably above mainnet-from-scratch observations (~5-20 s
/// warmup, then 50–200 KiB/s until the hot chunk set settles) and
/// lets the iOS smoke test pull sub-gigabyte bzz payloads end-to-end
/// without hand-tuning per file. Phase-4's `UniFFI` surface will expose
/// this so hosts can pick their own.
const DOWNLOAD_TIMEOUT: Duration = Duration::from_mins(10);

/// How often to retry a `GetBytes` / `GetBzz` that bounces off an
/// empty BZZ peer set. iOS cold starts frequently hit this: the node
/// loop is up, TCP+Noise have dialed dozens of peers, but no one has
/// finished the BZZ handshake yet. Letting the outer timeout cover
/// the whole warmup window is friendlier than forcing the Swift
/// side to poll.
const NO_PEERS_RETRY_INTERVAL: Duration = Duration::from_secs(2);

/// How long [`ant_shutdown`] waits for the runtime's tasks to stop
/// before giving up on them. Long enough for an in-flight checkpoint
/// write to finish (that is the point — see [`ant_shutdown`]), short
/// enough that a wedged dial can't hold an app teardown or a restore
/// hostage. Matches the node's own suspend checkpoint bound (~5 s).
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// On-disk `SQLite` chunk cache cap for the embedded node. The whole
/// point of running a Swarm node on-device is to amortise fetches
/// across app launches; without a persistent cache every cold start
/// re-walks the manifest tree from the network and re-pays the
/// per-chunk latency, which is what makes iOS feel "always slow" to
/// users who actually re-open the same content. 512 MiB is the size we
/// can comfortably commit to on a phone (sandboxed app caches survive
/// app restarts but get reaped by the OS under memory pressure;
/// half a gigabyte is well under that threshold on every device
/// shipped in the last five years), and covers thousands of small
/// media files or a couple of long-form videos. The default only: hosts
/// set their own with `ant_cache_set_capacity` / `ant_init_with_config`
/// (see [`cache`]).
const DISK_CACHE_MAX_BYTES: u64 = 512 * 1024 * 1024;

/// Gnosis chain id. Baked into the EIP-712 cheque domain separator for
/// both the inbound SWAP listener and outbound settlement; bee's
/// chequebook code is hard-coded to expect `chainId = 100` on mainnet.
const GNOSIS_CHAIN_ID: u64 = 100;

/// Per-request joiner size ceiling. `ant_retrieval::DEFAULT_MAX_FILE_BYTES`
/// is 32 MiB, which is the right cap for interactive `antctl get` but
/// trips on realistic bzz payloads (photos, short videos, archives).
/// Match `ant-gateway`'s 1 GiB ceiling here — it keeps the
/// "malformed span claims 10 TiB" safety net intact while letting
/// browser-shaped files through. The Phase-4 artefact will expose
/// this through the `UniFFI` surface so hosts can tune it per app.
const MAX_DOWNLOAD_BYTES: u64 = 1024 * 1024 * 1024;

/// Agent string this build advertises — through the node status channel
/// (`ant_agent_string`) and the in-process gateway's `/health.version`.
/// Shared by `init_inner` and [`gateway`] so the two can't drift.
const ANT_FFI_AGENT: &str = concat!("ant-ffi/", env!("CARGO_PKG_VERSION"));

/// Opaque handle returned to the Swift side. Lives for as long as the
/// embedded node loop is running.
pub struct AntHandle {
    /// Held to keep the runtime alive for the lifetime of the handle.
    /// Dropping the runtime aborts every spawned task, so `ant_shutdown`
    /// does all the cleanup we need.
    runtime: Runtime,
    cmd_tx: mpsc::Sender<ControlCommand>,
    /// Watch channel the node loop writes into on every status tick.
    /// The FFI reads `status.peers.connected` through `ant_peer_count`
    /// so the host app can render a live peer counter without polling
    /// `antctl`-style control commands.
    status_rx: watch::Receiver<StatusSnapshot>,
    /// Most recent `ControlAck::Progress` sample captured inside
    /// `attempt_download`. Swift polls this through
    /// `ant_download_progress` to render the progress bar + throughput
    /// without needing a callback bridge across the FFI boundary.
    progress: Mutex<DownloadProgressState>,
    /// Cooperative cancel flag for an in-flight `ant_download`. Flipped
    /// to `true` by `ant_cancel_download`; checked at every ack recv
    /// and the no-peers backoff in `download_inner`. Reset to `false`
    /// at the start of each new download so a cancel request can only
    /// ever affect the download it was aimed at.
    cancel_flag: AtomicBool,
    /// Notifier woken alongside `cancel_flag` so a download that's
    /// blocked inside `ack_rx.recv()` or the retry sleep unblocks
    /// immediately instead of waiting up to the next progress tick
    /// (~150 ms) / backoff interval (2 s).
    cancel_notify: Notify,
    /// Cooperative cancel flag for an in-flight propagation verification.
    /// `Arc` because it's shared into the node's verify task via the
    /// `VerifyPropagation` command; flipped to `true` by
    /// `ant_verify_cancel` and reset at the start of each new check so a
    /// cancel only ever aborts the check it was aimed at.
    verify_cancel: Arc<AtomicBool>,
    /// The node's secp256k1 signing secret. Stamps every postage batch
    /// the node owns (so `UploadRuntime::stamp_key` can sign) and backs
    /// `ant_account_export_key` for the `AntDrive` "back up your account"
    /// flow. Held here so the FFI doesn't re-read `identity.json`.
    signing_secret: [u8; SECP256K1_SECRET_LEN],
    /// The node's Ethereum address (derived from `signing_secret`). The
    /// postage batch owner and the "account address" `AntDrive` shows.
    eth: [u8; 20],
    /// The node's data directory (the path passed to `ant_init`). Held
    /// so the on-chain storage flow can persist the auto-deployed
    /// chequebook association (`chequebook.json`) and locate the
    /// outbound cheque ledger (`pushsync_outbound.json`) next to the
    /// rest of the node state. Only the on-chain storage flow reads it,
    /// so it's dead weight in the download-only (`chain`-off) slice.
    #[cfg_attr(not(feature = "chain"), allow(dead_code))]
    data_dir: PathBuf,
    /// The persistent chunk cache the node loop reads and writes
    /// (`None` if `chunks.sqlite` failed to open). Shared, not a copy:
    /// `ant_cache_*` act on the same cache retrievals use.
    disk_cache: Option<Arc<DiskChunkCache>>,
    /// The node loop's process-wide in-memory chunk cache, handed to it
    /// at init (`NodeConfig::with_memory_cache`) so `ant_cache_clear`
    /// can empty it.
    memory_cache: Arc<InMemoryChunkCache>,
    /// Background task running the in-process bee-shaped HTTP gateway
    /// (`ant-gateway`) when `ant_start_gateway` has been called. `None`
    /// until started; aborted + cleared by `ant_stop_gateway` (and
    /// implicitly by `ant_shutdown` when the runtime is dropped). Lets
    /// the iOS app serve `http://127.0.0.1:<port>` in-process instead of
    /// spawning the `antd` daemon. See [`gateway`].
    gateway_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// CORS allow-list the next [`ant_start_gateway`] hands its gateway,
    /// set by [`ant_set_gateway_cors`]. Empty by default: the gateway
    /// then sends no CORS headers at all, so no other-origin page can read its
    /// responses (issue #101). Only written while no gateway is running
    /// (the setter checks under the `gateway_task` lock), so a live
    /// gateway always serves exactly the list it started with.
    gateway_cors: Mutex<Vec<String>>,
    /// Extra `Host` names the next [`ant_start_gateway`] answers, set by
    /// [`ant_set_gateway_allowed_hosts`] (issue #312). Empty by default:
    /// only the loopback names. Written under the same rule as
    /// `gateway_cors`.
    gateway_allowed_hosts: Mutex<Vec<String>>,
    /// The `AntStream` publisher throughput benchmark currently running
    /// on this handle, if any (issue #67 stage 1). `None` until
    /// [`ant_bench_start`]; cleared by [`ant_bench_stop`]. Exactly one
    /// run at a time — two concurrent runs would each measure the
    /// other's upload contention rather than the network's.
    bench: Mutex<Option<Arc<bench::BenchRun>>>,
    /// The live broadcast currently publishing from this node, if any
    /// (issue #67 stage 2). `None` until [`ant_publisher_start`];
    /// cleared by [`ant_publisher_stop`]. Exactly one at a time — two
    /// broadcasts would compete for the same uplink and the same
    /// in-flight window, which is precisely what the stage-1 window
    /// measurements say not to do.
    publisher: Mutex<Option<Arc<publisher::LiveRun>>>,
    /// An [`ant_stream_catalog_publish`] is writing the account's catalog
    /// feed. Set and checked under the `publisher` lock, so neither a
    /// second announcement nor [`ant_publisher_start`] (whose run writes
    /// the same catalog feed) can read the same head and take the same
    /// index while it is out.
    announcing: AtomicBool,
    /// Host-provided JSON-RPC transport for chain reads/writes (issue
    /// #77), installed by [`ant_set_chain_transport`]. Empty by default,
    /// which means every chain request goes to the configured
    /// `gnosis_rpc` URL, exactly as before.
    ///
    /// The slot itself lives for the whole life of the handle and every
    /// chain client shares this one `Arc`, empty or not — an install,
    /// replace or clear therefore reaches clients built earlier (notably
    /// the gateway's, captured once at [`ant_start_gateway`]): a late
    /// install isn't missed, and a clear doesn't leave them calling a
    /// `host_ctx` the host has since freed.
    #[cfg(feature = "chain")]
    chain_transport: Arc<chain_transport::HostChainTransport>,
    /// The chain-derived startup work `ant_init` can't do without an
    /// RPC: confirm reloaded batches, rediscover owned ones, adopt the
    /// chequebook. [`ant_start_gateway`] runs it once it has an RPC.
    #[cfg(feature = "chain")]
    chain_init: Arc<drive::ChainInit>,
    /// The chequebook the in-process gateway reports (`/wallet`,
    /// `/chequebook/*`) and funds (`POST /chequebook/deposit`). One slot
    /// for the life of the handle, shared by every gateway start: each
    /// start resets it from the persisted record, the chain init and
    /// after-buy hook set it once settlement runs on a chequebook, and a
    /// disqualifying chain check clears it
    /// ([`drive::sync_gateway_chequebook`]) — including one landing
    /// after an idempotent `ant_start_gateway` retry.
    #[cfg(feature = "chain")]
    gateway_chequebook: ant_gateway::ChequebookSlot,
    /// [`ant_set_unverified_logs_rpc`]: the unverified source every chain
    /// client built after it hands the wallet's transfer scan.
    #[cfg(feature = "chain")]
    unverified_logs: std::sync::Mutex<Option<String>>,
}

/// Chain wiring shared by the storage / settlement calls and the
/// in-process gateway.
#[cfg(feature = "chain")]
impl AntHandle {
    /// The handle's transport slot, installed or not.
    ///
    /// What is handed out is the *slot*, not a snapshot of the callback:
    /// a later [`ant_set_chain_transport`] fills, retargets or empties it
    /// for every holder. A long-lived client (the gateway's, built once
    /// at [`ant_start_gateway`]) therefore reads through a transport
    /// installed after it was built (issue #303), and can never call a
    /// `host_ctx` the host was told it may free. It is handed out even
    /// while empty: an empty slot answers can't-serve, which falls back
    /// to the configured URL exactly as with no transport (one hop
    /// through the blocking pool per request).
    pub(crate) fn host_chain_transport(&self) -> ant_chain::SharedChainTransport {
        self.chain_transport.clone()
    }

    /// A [`ant_chain::ChainClient`] for `rpc`, routed through the host
    /// transport when one is installed. **Every** chain client this
    /// crate builds must come from here, so a host that plugs in a
    /// verified source is not bypassed by one forgotten call site.
    pub(crate) fn chain_client(&self, rpc: impl Into<String>) -> ant_chain::ChainClient {
        let unverified = self
            .unverified_logs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        ant_chain::ChainClient::new(rpc)
            .with_transport(Some(self.host_chain_transport()))
            .with_unverified_logs(unverified)
    }
}

/// Live snapshot of the in-flight download, maintained by the
/// `attempt_download` loop. Lives on the handle (not on a request
/// object) because the FFI intentionally keeps a single-command shape:
/// one `AntHandle`, one `ant_download` at a time is the common path
/// in the smoke test, and a shared progress slot is the minimum
/// plumbing that gives Swift a live view.
#[derive(Clone, Copy, Default)]
struct DownloadProgressState {
    in_progress: bool,
    bytes_done: u64,
    total_bytes: u64,
    chunks_done: u64,
    total_chunks: u64,
    elapsed_ms: u64,
    peers_used: u32,
    in_flight: u32,
    cache_hits: u64,
}

impl DownloadProgressState {
    fn start() -> Self {
        Self {
            in_progress: true,
            ..Default::default()
        }
    }

    const fn apply(&mut self, p: &GetProgress) {
        self.in_progress = true;
        self.bytes_done = p.bytes_done;
        self.total_bytes = p.total_bytes_estimate;
        self.chunks_done = p.chunks_done;
        self.total_chunks = p.total_chunks_estimate;
        self.elapsed_ms = p.elapsed_ms;
        self.peers_used = p.peers_used;
        self.in_flight = p.in_flight;
        self.cache_hits = p.cache_hits;
    }

    const fn finish(&mut self) {
        self.in_progress = false;
        self.in_flight = 0;
    }
}

// ---------------------------------------------------------------------------
// Identity file (a trimmed-down mirror of `antd::IdentityFile`; ant-ffi
// intentionally duplicates this rather than reaching into `antd`'s
// binary crate).
// ---------------------------------------------------------------------------

#[derive(Serialize, Deserialize)]
struct IdentityFile {
    signing_key: String,
    overlay_nonce: String,
    libp2p_keypair: Option<String>,
}

/// Domain separator for the overlay nonce we derive when an identity is
/// rebuilt from a bare account key ([`ant_identity_from_key`]). Deriving
/// it from the *public* Ethereum address (never the secret) keeps a
/// key-only restore reproducible — the same key always yields the same
/// overlay — without publishing any function of the private key.
const OVERLAY_NONCE_DOMAIN: &[u8] = b"ant-ffi/overlay-nonce/v1";

/// Where the node's identity (account key) comes from.
enum IdentitySource<'a> {
    /// Legacy/desktop behaviour: `identity.json` inside the data dir,
    /// created on first run. The library owns the key material on disk.
    DataDir,
    /// Host-provided identity JSON (same shape as `identity.json`). The
    /// library never reads or writes the key on disk — this is the
    /// `KeyProvider` backend PLAN.md § 5.10 plans for mobile, where the
    /// host keeps the key in the iOS Keychain / Android Keystore.
    Provided(&'a str),
}

#[derive(Debug, thiserror::Error)]
enum FfiError {
    #[error("null pointer")]
    NullPointer,
    #[error("invalid UTF-8 in argument")]
    InvalidUtf8,
    #[error("{0}")]
    Io(String),
    #[error("{0}")]
    Crypto(String),
    #[error("{0}")]
    Runtime(String),
    #[error("{0}")]
    Reference(String),
    #[error("{0}")]
    Download(String),
}

// ---------------------------------------------------------------------------
// ant_init
// ---------------------------------------------------------------------------

/// Spin up an embedded node. `data_dir` is a UTF-8 C string pointing at
/// a writable directory (typically the iOS `Application Support/`
/// sandbox). The directory is created if it doesn't exist.
///
/// Returns a non-null handle on success. On failure, returns null and
/// writes an allocated NUL-terminated error string into `*out_err`;
/// the caller owns that string and must free it with [`ant_free_string`].
///
/// # Safety
///
/// * `data_dir` must be a valid NUL-terminated UTF-8 string.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null
///   to opt out of error reporting.
#[no_mangle]
pub unsafe extern "C" fn ant_init(
    data_dir: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut AntHandle {
    unsafe { ant_init_with_options(data_dir, std::ptr::null(), out_err) }
}

/// Like [`ant_init`], with embedder options. `source_root` (nullable)
/// names the directory the host stages upload sources under (the iOS
/// app's `Application Support/antdrive/imports`); the upload manager
/// then records each job's source *relative* to it and re-anchors the
/// absolute path when the OS relocates the app container (iOS assigns a
/// new container UUID on updates/reinstalls), so persisted uploads keep
/// resuming and self-healing across the move. The root is applied
/// *before* the persisted jobs are rehydrated, which is why this is an
/// init option rather than a post-init call. Pass NULL to disable the
/// rebase (identical to `ant_init`).
///
/// # Safety
///
/// * `data_dir` must be a valid NUL-terminated UTF-8 string.
/// * `source_root` must be a valid NUL-terminated UTF-8 string, or null.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null
///   to opt out of error reporting.
#[no_mangle]
pub unsafe extern "C" fn ant_init_with_options(
    data_dir: *const c_char,
    source_root: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut AntHandle {
    unsafe {
        clear_out_err(out_err);
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<AntHandle, FfiError> {
            let path = cstr_to_path(data_dir)?;
            let source_root = if source_root.is_null() {
                None
            } else {
                Some(cstr_to_path(source_root)?)
            };
            init_inner(&path, source_root.as_deref(), IdentitySource::DataDir, None)
        }));
        match result {
            Ok(Ok(handle)) => Box::into_raw(Box::new(handle)),
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                std::ptr::null_mut()
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_init");
                std::ptr::null_mut()
            }
        }
    }
}

/// Like [`ant_init_with_options`], but the *host* owns the account key:
/// `identity_json` carries the identity document (the same shape
/// [`ant_identity_generate`] returns) and the library neither reads nor
/// writes `identity.json` in the data dir. This is the `KeyProvider`
/// backend PLAN.md § 5.10 plans for mobile — on iOS the document lives in
/// the Keychain (optionally Secure-Enclave-wrapped), so an attacker with
/// the app container never gets the key.
///
/// Everything else behaves exactly like [`ant_init_with_options`].
///
/// # Safety
///
/// * `data_dir` and `identity_json` must be valid NUL-terminated UTF-8
///   strings.
/// * `source_root` must be a valid NUL-terminated UTF-8 string, or null.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null
///   to opt out of error reporting.
#[no_mangle]
pub unsafe extern "C" fn ant_init_with_identity(
    data_dir: *const c_char,
    source_root: *const c_char,
    identity_json: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut AntHandle {
    unsafe {
        clear_out_err(out_err);
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<AntHandle, FfiError> {
            let path = cstr_to_path(data_dir)?;
            let source_root = if source_root.is_null() {
                None
            } else {
                Some(cstr_to_path(source_root)?)
            };
            let identity = cstr_to_str(identity_json)?;
            init_inner(
                &path,
                source_root.as_deref(),
                IdentitySource::Provided(identity),
                None,
            )
        }));
        match result {
            Ok(Ok(handle)) => Box::into_raw(Box::new(handle)),
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                std::ptr::null_mut()
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_init_with_identity");
                std::ptr::null_mut()
            }
        }
    }
}

/// The extensible init: every option of [`ant_init_with_options`] and
/// [`ant_init_with_identity`], plus the ones added since, in one JSON
/// document so later options don't need yet another entry point.
/// `config_json` (nullable; NULL or `""` = all defaults, i.e. exactly
/// [`ant_init`]):
///
/// ```json
/// {"source_root": "/…/imports" | null,
///  "identity_json": "{\"signing_key\":…}" | null,
///  "cache_capacity_bytes": 1073741824 | null}
/// ```
///
/// * `source_root`: as in [`ant_init_with_options`].
/// * `identity_json`: the identity document *as a string*, as
///   [`ant_init_with_identity`] takes it (host-owned key). Null: the
///   data dir's `identity.json`, created on first run.
/// * `cache_capacity_bytes`: the disk chunk cache cap, clamped like
///   [`cache::ant_cache_set_capacity`] (64 MiB ..= 16 GiB). Null: 512 MiB.
///   Pass the host's saved choice here so it applies from start-up.
///
/// Unknown keys are an error (a typo shouldn't silently fall back to a
/// default). Returns the handle, or null with `*out_err` set.
///
/// # Safety
///
/// * `data_dir` must be a valid NUL-terminated UTF-8 string.
/// * `config_json` must be a valid NUL-terminated UTF-8 string, or null.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_init_with_config(
    data_dir: *const c_char,
    config_json: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut AntHandle {
    unsafe {
        clear_out_err(out_err);
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<AntHandle, FfiError> {
            let path = cstr_to_path(data_dir)?;
            let raw = if config_json.is_null() {
                None
            } else {
                Some(cstr_to_str(config_json)?)
            };
            let cfg = cache::InitConfig::parse(raw).map_err(FfiError::Runtime)?;
            let source_root = cfg.source_root.as_deref().map(Path::new);
            let identity = match cfg.identity_json.as_deref() {
                Some(json) => IdentitySource::Provided(json),
                None => IdentitySource::DataDir,
            };
            init_inner(&path, source_root, identity, cfg.cache_capacity_bytes)
        }));
        match result {
            Ok(Ok(handle)) => Box::into_raw(Box::new(handle)),
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                std::ptr::null_mut()
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_init_with_config");
                std::ptr::null_mut()
            }
        }
    }
}

/// Mint a fresh node identity without starting a node, so a host that
/// keeps the key itself (iOS Keychain / Android Keystore) can create one
/// on first run and feed it back to [`ant_init_with_identity`].
///
/// Returns an allocated JSON document
/// `{"signing_key","overlay_nonce","libp2p_keypair"}` — all hex, and all
/// secret: `signing_key` *is* the account. Free with
/// [`ant_free_string`]. On failure returns null and writes an allocated
/// message into `*out_err`.
///
/// # Safety
///
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_identity_generate(out_err: *mut *mut c_char) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_identity_generate", || {
            let id = new_identity().map_err(|e| e.to_string())?;
            serde_json::to_string(&id).map_err(|e| format!("serialize identity: {e}"))
        })
    }
}

/// Rebuild a node identity from a backed-up account key (64 hex chars,
/// `0x` prefix tolerated) — the "restore my account" path when the
/// Keychain copy is gone but the user still has their key. Returns the
/// same JSON document as [`ant_identity_generate`], with the overlay
/// nonce derived from the account address so the restore is
/// reproducible. Rejects malformed or out-of-range keys.
///
/// # Safety
///
/// * `signing_key_hex` must be a valid NUL-terminated UTF-8 string.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_identity_from_key(
    signing_key_hex: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_identity_from_key", || {
            let hex_str = cstr_to_str(signing_key_hex).map_err(|e| e.to_string())?;
            let id = identity_from_signing_key(hex_str).map_err(|e| e.to_string())?;
            serde_json::to_string(&id).map_err(|e| format!("serialize identity: {e}"))
        })
    }
}

// ---------------------------------------------------------------------------
// Account-scoped on-disk state
// ---------------------------------------------------------------------------

/// Data-dir entries that belong to one specific *account* (the node EOA)
/// rather than to the device.
///
/// None of these transfer between accounts. A postage store issues
/// stamps over a batch whose owner is recorded on-chain; a chequebook is
/// bound on-chain to its issuer; both SWAP ledgers are denominated in
/// cheques signed by (or payable to) one account; an upload job stamps
/// against a specific batch. Signing any of them with a different key
/// produces state that looks healthy locally and is rejected by every
/// peer, so they travel with the account instead of staying put (see
/// [`bind_account_state`]).
///
/// Everything else in the data dir is account-independent and stays:
/// `peers.json` (a network peer list), `chunks.sqlite` (a content cache
/// keyed by chunk address), and `identity.json` — which *is* the
/// account, and only exists in [`IdentitySource::DataDir`] mode, where
/// the account can't change behind our back in the first place.
const ACCOUNT_SCOPED_ENTRIES: &[&str] = &[
    "postage",
    "uploads",
    "chequebook.json",
    "swap_credits.json",
    "pushsync_outbound.json",
    // The ledger's lost-figures marker (PR #126 R4-M1) travels with it,
    // and so does its cheque journal, live and mid-compaction (#140).
    "pushsync_outbound.json.lost",
    "pushsync_outbound.json.journal",
    "pushsync_outbound.json.journal.old",
    // The ledger's list of chequebooks deployed fresh next to it
    // (`swap::note_fresh_chequebook`): left behind, it would tell the
    // next account's ledger that one of the previous account's
    // chequebooks is fresh, or keep its own from being recorded.
    "pushsync_outbound.json.fresh",
];

/// Records which account the [`ACCOUNT_SCOPED_ENTRIES`] currently at
/// their canonical paths belong to. Holds the *public* Ethereum address
/// only — no function of the key — so the host-held-identity guarantee
/// ("the library never writes key material to disk") is unaffected.
const ACCOUNT_MARKER_FILE: &str = "account.json";

/// Parent of the per-account parking dirs: `<data_dir>/accounts/<0xeth>/`.
const ACCOUNT_PARK_DIR: &str = "accounts";

/// Parking name for state whose marker exists but is unreadable. We know
/// it isn't ours (a marker we wrote is well-formed), but not whose it is.
const UNKNOWN_ACCOUNT: &str = "unknown";

/// The `account.json` marker.
#[derive(Serialize, Deserialize)]
struct AccountMarker {
    /// `0x` + 40 hex: the node EOA that owns the account-scoped state.
    account: String,
}

/// Make the data dir's account-scoped state belong to `eth` before
/// anything reads it.
///
/// Without this, a key swap silently mixes two accounts: the postage
/// reload (`drive::reload_persisted_issuers`) and the chequebook
/// association are keyed by path, not by owner, so the new key would
/// sign stamps over the *old* account's batch and cheques against the
/// *old* account's chequebook. Nothing local notices — the plan reads as
/// active and settlement as ready — while every peer drops both, which
/// is precisely the failure mode that has to be caught before startup
/// rather than at first use.
///
/// The previous account's state is *parked* under
/// `<data_dir>/accounts/<its address>/` rather than deleted, and this
/// account's parked state (from an earlier switch) is swapped back in,
/// so switching keys back and forth loses nothing.
///
/// Ordering is crash-safe: parking runs before the marker is rewritten
/// (a crash in between just re-runs a now-empty park), and the adopt
/// step runs on every start (a crash mid-adopt is finished by the next
/// one).
fn bind_account_state(data_dir: &Path, eth: &[u8; 20]) -> Result<(), FfiError> {
    let current = format!("0x{}", hex::encode(eth));
    let marker = data_dir.join(ACCOUNT_MARKER_FILE);
    let previous = read_account_marker(&marker)?;
    let parked = account_park_dir(data_dir, &current);
    // Files are about to move: take the outbound cheque ledger's away
    // from any ledger still open on them in this process first. The
    // previous node's shutdown is bounded, so a cheque write, a
    // background compaction or a close-time fold of the previous
    // account's ledger can still be running, and each writes the
    // ledger's files by name — after the move, over this account's
    // (PR #141 R2-F1). Held until every move below is done.
    let switching = previous
        .as_deref()
        .is_some_and(|p| !p.eq_ignore_ascii_case(&current));
    let _ledger_files = (switching || parked.is_dir())
        .then(|| ant_p2p::swap::hold_ledger_files(&data_dir.join("pushsync_outbound.json")));
    match previous {
        // Same account as last launch: the canonical paths are its own.
        Some(previous) if previous.eq_ignore_ascii_case(&current) => {}
        // Someone else's (or unattributable) state sitting where this
        // account's belongs — park it before anything opens it.
        Some(previous) => {
            tracing::warn!(
                target: "ant-ffi",
                previous = %previous,
                current = %current,
                "data dir belongs to a different account; parking its postage / chequebook / settlement state",
            );
            move_account_entries(data_dir, &account_park_dir(data_dir, &previous))?;
            write_account_marker(&marker, &current)?;
        }
        // No marker: either a fresh data dir, or the first start under a
        // build that keeps one. Whatever is here was written by the
        // account starting now — before host-held identities the key
        // came from this very directory and could not change.
        None => write_account_marker(&marker, &current)?,
    }

    // Swap this account's own parked state (if any) back in. Runs on
    // every start so an interrupted adopt is completed on the next one.
    if parked.is_dir() {
        move_account_entries(&parked, data_dir)?;
        // Empty now; a leftover (something else was put in there) is
        // left alone rather than removed.
        let _ = std::fs::remove_dir(&parked);
    }
    Ok(())
}

/// `<data_dir>/accounts/<owner>` — `owner` is always either a validated
/// `0x` + 40-hex address or [`UNKNOWN_ACCOUNT`], so it can never escape
/// the data dir.
fn account_park_dir(data_dir: &Path, owner: &str) -> PathBuf {
    data_dir.join(ACCOUNT_PARK_DIR).join(owner)
}

/// Move every [`ACCOUNT_SCOPED_ENTRIES`] entry present in `from` into
/// `to`. Refuses (rather than clobbering) when the destination already
/// holds an entry of the same name: two accounts' copies of one name
/// means we can no longer tell which is whose, and guessing is how the
/// wrong batch gets stamped.
fn move_account_entries(from: &Path, to: &Path) -> Result<(), FfiError> {
    for name in ACCOUNT_SCOPED_ENTRIES {
        let src = from.join(name);
        if !src.exists() {
            continue;
        }
        std::fs::create_dir_all(to)
            .map_err(|e| FfiError::Io(format!("create {}: {e}", to.display())))?;
        let dst = to.join(name);
        if dst.exists() {
            return Err(FfiError::Io(format!(
                "refusing to start: {} and {} both exist; move one aside by hand",
                src.display(),
                dst.display(),
            )));
        }
        std::fs::rename(&src, &dst).map_err(|e| {
            FfiError::Io(format!("move {} to {}: {e}", src.display(), dst.display()))
        })?;
    }
    Ok(())
}

/// The account the data dir's state belongs to: `Ok(None)` when there is
/// no marker at all, `Ok(Some(`[`UNKNOWN_ACCOUNT`]`))` when one exists but
/// its *contents* aren't a valid marker (fail closed — state we can't
/// attribute is treated as another account's).
///
/// A marker we can't *read* (I/O error, not a missing file) is an error,
/// not an unknown account: reporting it as unattributable would park this
/// account's own postage / chequebook state under `accounts/unknown`,
/// where the adopt step — which only ever looks at
/// `accounts/<own address>` — never brings it back. A transient read
/// failure has to fail the start it happened on, so the next one (which
/// can read the marker) comes up with the account intact.
fn read_account_marker(path: &Path) -> Result<Option<String>, FfiError> {
    let raw = match std::fs::read(path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => {
            return Err(FfiError::Io(format!(
                "refusing to start: cannot read the account marker {}: {e}",
                path.display(),
            )))
        }
    };
    let account = serde_json::from_slice::<AccountMarker>(&raw)
        .ok()
        .map(|m| m.account)
        .filter(|a| is_eth_address(a));
    if account.is_none() {
        tracing::warn!(
            target: "ant-ffi",
            path = %path.display(),
            "corrupt account marker; treating the data dir's state as another account's",
        );
    }
    Ok(Some(account.unwrap_or_else(|| UNKNOWN_ACCOUNT.to_string())))
}

fn write_account_marker(path: &Path, account: &str) -> Result<(), FfiError> {
    let json = serde_json::to_string(&AccountMarker {
        account: account.to_string(),
    })
    .map_err(|e| FfiError::Io(format!("serialize account marker: {e}")))?;
    // Write-tmp + rename: a torn marker would make the next start park
    // this account's own state as a stranger's.
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, json)
        .map_err(|e| FfiError::Io(format!("write {}: {e}", tmp.display())))?;
    std::fs::rename(&tmp, path).map_err(|e| FfiError::Io(format!("write {}: {e}", path.display())))
}

fn is_eth_address(s: &str) -> bool {
    s.len() == 42 && s.starts_with("0x") && s[2..].bytes().all(|b| b.is_ascii_hexdigit())
}

fn init_inner(
    data_dir: &Path,
    source_root: Option<&Path>,
    identity: IdentitySource<'_>,
    cache_capacity: Option<u64>,
) -> Result<AntHandle, FfiError> {
    install_log_subscriber();

    std::fs::create_dir_all(data_dir)
        .map_err(|e| FfiError::Io(format!("create data dir {}: {e}", data_dir.display())))?;

    let (signing_secret, overlay_nonce, libp2p_keypair) = match identity {
        IdentitySource::DataDir => load_or_create_identity(&data_dir.join("identity.json"))?,
        IdentitySource::Provided(json) => decode_identity_json(json)?,
    };

    let vk = *SigningKey::from_bytes((&signing_secret).into())
        .map_err(|e| FfiError::Crypto(format!("invalid signing key: {e}")))?
        .verifying_key();
    let eth = ethereum_address_from_public_key(&vk);
    let overlay = overlay_from_ethereum_address(&eth, 1, &overlay_nonce);
    let peer_id = libp2p_keypair.public().to_peer_id();

    // The host can hand us a *different* account than it did last launch
    // (`ant_identity_from_key` + a Restore flow), so make the data dir's
    // account-scoped state belong to this account before anything below
    // opens it.
    bind_account_state(data_dir, &eth)?;

    let started_at_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let initial_snapshot = StatusSnapshot {
        agent: ANT_FFI_AGENT.to_string(),
        protocol_version: ant_control::PROTOCOL_VERSION,
        network_id: 1,
        pid: std::process::id(),
        started_at_unix,
        identity: IdentityInfo {
            eth_address: format!("0x{}", hex::encode(eth)),
            overlay: format!("0x{}", hex::encode(overlay)),
            peer_id: peer_id.to_string(),
        },
        peers: PeerInfo {
            node_limit: ant_p2p::DEFAULT_TARGET_PEERS as u32,
            ..PeerInfo::default()
        },
        listeners: Vec::new(),
        external_addresses: Vec::new(),
        control_socket: String::new(),
        retrieval: RetrievalInfo::default(),
        // The FFI path resolves chain state before starting the loop
        // (no late-chain channel), so it is ready by construction.
        chain_ready: true,
        settlement: ant_control::SettlementInfo::default(),
    };
    let (status_tx, status_rx) = watch::channel(initial_snapshot);

    let (cmd_tx, cmd_rx) = mpsc::channel::<ControlCommand>(32);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("ant-ffi")
        .build()
        .map_err(|e| FfiError::Runtime(format!("build tokio runtime: {e}")))?;

    let bootnodes = ant_p2p::default_mainnet_bootnodes();
    let peerstore_path = Some(data_dir.join("peers.json"));
    let process_start = Instant::now();

    // Persistent chunk cache. On-device retrieval is dominated by
    // per-chunk close-peer latency, so amortising fetches across app
    // launches is the single biggest win we can hand the host: a
    // re-opened photo album / video is served from local SQLite
    // instead of re-walking the manifest tree against a small (NAT'd,
    // ~100 peer) BZZ peer set. A failed open is non-fatal — the node
    // still serves uploads and live retrievals, it just doesn't
    // amortise them.
    let disk_cache = cache::open_disk_cache(data_dir, cache_capacity);
    let memory_cache = Arc::new(InMemoryChunkCache::with_default_capacity());

    // Upload + postage wiring (`AntDrive`). The node wallet owns every
    // batch it stamps with, so a single `stamp_key` (the node signing
    // secret) signs for all of them. We reload any batch persisted from
    // a previous run so the user's storage plan survives app restarts;
    // there is no RPC here to confirm them on-chain, so (with `chain`)
    // they are tracked as unverified until `ant_start_gateway` brings
    // one. New batches are registered at runtime by
    // `ant_storage_connect_batch` (RegisterBatch). The
    // `UploadManager` drives `antctl upload`-style jobs through the same
    // PushChunk → postage → pushsync pipeline `antd` uses.
    let postage_dir = data_dir.join("postage");
    let issuers = drive::reload_persisted_issuers(&postage_dir);
    let upload_runtime = Arc::new(UploadRuntime {
        issuers: Mutex::new(issuers),
        stamp_key: signing_secret,
        batch_owner: eth,
        postage_dir: postage_dir.clone(),
    });
    #[cfg(feature = "chain")]
    let chain_init = Arc::new(drive::ChainInit::new(Arc::clone(&upload_runtime)));
    let upload_manager = UploadManager::new(data_dir.join("uploads"), cmd_tx.clone(), None)
        .map_err(|e| FfiError::Io(format!("open upload state dir: {e}")))?
        // Read the live status watch so the automatic post-upload heal can
        // also promote shallow placements once the node is well-connected
        // enough for its closest-peer probe to be trustworthy (Sketch B).
        .with_status_watch(Some(status_rx.clone()))
        // Container-move rebase root (see `ant_init_with_options`). Set
        // before `rehydrate_from_disk` so stranded sources re-anchor as
        // the persisted jobs load.
        .with_source_root(source_root.map(Path::to_path_buf))
        // Attach the persistent chunk store so heal can re-push — and,
        // with the source file gone, enumerate a completed upload's
        // chunk set by store-only traversal from its reference.
        .with_disk_cache(disk_cache.clone());
    {
        // `rehydrate_from_disk` may `tokio::spawn` (auto-resuming an
        // interrupted upload, or kicking off a startup self-heal for a
        // completed-but-unverified job), so it must run inside the
        // runtime context — unlike `antd`'s async main, this FFI init
        // path isn't already on a runtime thread.
        let _enter = runtime.enter();
        if let Err(e) = upload_manager.rehydrate_from_disk(true) {
            tracing::warn!(target: "ant-ffi", "rehydrate upload jobs: {e}");
        }
    }

    // SWAP settlement (parity with `antd`'s startup wiring).
    //
    // Inbound listener: always on. Accepting cheques doesn't require us
    // to own a chequebook (we're the beneficiary, not the issuer), so
    // the node can be paid for serving content from the very first
    // launch. The credit ledger persists across restarts.
    let swap_cfg = ant_p2p::SwapConfig {
        our_beneficiary: eth,
        chain_id: GNOSIS_CHAIN_ID,
        ledger_path: data_dir.join("swap_credits.json"),
        events_tx: None,
    };
    // Outbound settlement: wire it now only if this device already
    // deployed a chequebook on an earlier run (persisted at
    // `<data_dir>/chequebook.json`, issuer = node EOA, so the node
    // signing key signs cheques). On a fresh install there's no
    // chequebook yet — the node wallet is unfunded until the user buys
    // storage — so it stays disabled here and gets installed at runtime
    // by the storage-buy flow once a chequebook exists (see
    // `drive::ensure_settlement`). Without an RPC at init we can't run
    // the factory-registration / `issuer()` checks, so it's enabled
    // unchecked here (antd's no-RPC manual path does the same). The
    // checks run once the host supplies an RPC: `ant_start_gateway`'s
    // chain init (and every buy / connect / deploy) goes through
    // `drive::setup_settlement`, which switches settlement back *off*
    // (`DisablePushsyncSwap`) if the chain disqualifies this chequebook.
    // Gated on `chain`: a download-only build never uploads, so it never
    // needs (or can deploy) a chequebook.
    #[cfg(feature = "chain")]
    let pushsync_cfg = match ant_chain::chequebook_store::load_persisted_chequebook_for(
        &data_dir.join("chequebook.json"),
        &eth,
    ) {
        Ok(Some(chequebook)) => {
            tracing::info!(
                target: "ant-ffi",
                chequebook = %format!("0x{}", hex::encode(chequebook)),
                "reusing persisted chequebook — outbound SWAP settlement enabled at startup",
            );
            Some(ant_p2p::PushsyncSwapConfig::new(
                chequebook,
                signing_secret,
                GNOSIS_CHAIN_ID,
                data_dir.join("pushsync_outbound.json"),
                ant_p2p::PeerEthMap::new(),
            ))
        }
        Ok(None) => None,
        Err(e) => {
            // Self-healing: a malformed association must not stop the
            // node coming up for reads; a fresh deploy on the next buy
            // overwrites it.
            tracing::warn!(target: "ant-ffi", "ignoring chequebook association: {e}");
            None
        }
    };
    #[cfg(not(feature = "chain"))]
    let pushsync_cfg: Option<ant_p2p::PushsyncSwapConfig> = None;

    let cfg = NodeConfig::mainnet_default(signing_secret, overlay_nonce, bootnodes, libp2p_keypair)
        .with_status(status_tx)
        .with_process_start(process_start)
        .with_peerstore_path(peerstore_path)
        .with_commands(cmd_rx)
        .with_disk_cache(disk_cache.clone())
        .with_memory_cache(Some(memory_cache.clone()))
        .with_upload(Some(upload_runtime))
        .with_swap(Some(swap_cfg))
        .with_pushsync_swap(pushsync_cfg)
        .with_upload_manager(Some(upload_manager));

    runtime.spawn(async move {
        if let Err(e) = run_node(cfg).await {
            tracing::error!(target: "ant-ffi", "node loop exited with error: {e}");
        } else {
            tracing::info!(target: "ant-ffi", "node loop exited cleanly");
        }
    });

    tracing::info!(
        target: "ant-ffi",
        eth = %format!("0x{}", hex::encode(eth)),
        overlay = %format!("0x{}", hex::encode(overlay)),
        "ant-ffi node started",
    );

    Ok(AntHandle {
        runtime,
        cmd_tx,
        status_rx,
        progress: Mutex::new(DownloadProgressState::default()),
        cancel_flag: AtomicBool::new(false),
        cancel_notify: Notify::new(),
        verify_cancel: Arc::new(AtomicBool::new(false)),
        signing_secret,
        eth,
        data_dir: data_dir.to_path_buf(),
        disk_cache,
        memory_cache,
        gateway_task: Mutex::new(None),
        gateway_cors: Mutex::new(Vec::new()),
        gateway_allowed_hosts: Mutex::new(Vec::new()),
        bench: Mutex::new(None),
        publisher: Mutex::new(None),
        announcing: AtomicBool::new(false),
        #[cfg(feature = "chain")]
        chain_transport: Arc::new(chain_transport::HostChainTransport::new()),
        #[cfg(feature = "chain")]
        unverified_logs: std::sync::Mutex::new(None),
        #[cfg(feature = "chain")]
        chain_init,
        #[cfg(feature = "chain")]
        gateway_chequebook: ant_gateway::ChequebookSlot::default(),
    })
}

// ---------------------------------------------------------------------------
// ant_download
// ---------------------------------------------------------------------------

/// Download a reference. `reference` may be:
///
/// * `<64-hex>` — treated as a `/bytes/<hex>` reference (single chunk
///   or multi-chunk byte tree).
/// * `bytes://<64-hex>` — same as bare hex, explicit form.
/// * `bzz://<64-hex>[/path]` — walk the mantaray manifest at `<hex>`,
///   resolve `/path` (or the manifest's `website-index-document`), and
///   join the resulting chunk tree.
///
/// On success, returns a heap-allocated buffer and writes its length
/// into `*out_len`. Free with [`ant_free_buffer`].
///
/// On failure, returns null and writes an allocated NUL-terminated
/// error string into `*out_err`. Free with [`ant_free_string`].
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been passed
///   to [`ant_shutdown`].
/// * `reference` must be a valid NUL-terminated UTF-8 string.
/// * `out_len` and `out_err` must point at writable slots (either may
///   be null to opt out).
#[no_mangle]
pub unsafe extern "C" fn ant_download(
    handle: *mut AntHandle,
    reference: *const c_char,
    out_len: *mut usize,
    out_err: *mut *mut c_char,
) -> *mut u8 {
    unsafe {
        clear_out_err(out_err);
        if !out_len.is_null() {
            *out_len = 0;
        }
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<Vec<u8>, FfiError> {
            let handle = handle.as_ref().ok_or(FfiError::NullPointer)?;
            let reference = cstr_to_str(reference)?;
            download_inner(handle, reference)
        }));
        match result {
            Ok(Ok(bytes)) => {
                let len = bytes.len();
                let mut boxed = bytes.into_boxed_slice();
                let ptr = boxed.as_mut_ptr();
                // Ownership crosses the FFI boundary; freed by `ant_free`.
                #[allow(clippy::mem_forget)]
                std::mem::forget(boxed);
                if !out_len.is_null() {
                    *out_len = len;
                }
                ptr
            }
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                std::ptr::null_mut()
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_download");
                std::ptr::null_mut()
            }
        }
    }
}

enum ParsedRef {
    Bytes([u8; 32]),
    Bzz { root: [u8; 32], path: String },
}

fn parse_reference(input: &str) -> Result<ParsedRef, FfiError> {
    let trimmed = input.trim();
    if let Some(rest) = trimmed.strip_prefix("bzz://") {
        let (hex_part, path_part) = match rest.find('/') {
            Some(i) => (&rest[..i], &rest[i + 1..]),
            None => (rest, ""),
        };
        Ok(ParsedRef::Bzz {
            root: parse_hex32(hex_part)?,
            path: decode_bzz_path(path_part)?,
        })
    } else if let Some(rest) = trimmed.strip_prefix("bytes://") {
        Ok(ParsedRef::Bytes(parse_hex32(rest)?))
    } else {
        Ok(ParsedRef::Bytes(parse_hex32(trimmed)?))
    }
}

/// Percent-decode a `bzz://` path component the same way `ant-gateway`'s
/// axum extractor does, so manifest entries containing literal spaces /
/// unicode survive a round trip through a URL the user pastes in. A
/// path like `tracks/02%20butterfly.wav` decodes to `tracks/02 butterfly.wav`,
/// which is what the mantaray manifest stores. Invalid UTF-8 in the
/// decoded bytes is rejected loudly rather than masked with the lossy
/// replacement character — a manifest path is an exact byte sequence.
fn decode_bzz_path(raw: &str) -> Result<String, FfiError> {
    percent_encoding::percent_decode_str(raw)
        .decode_utf8()
        .map(std::borrow::Cow::into_owned)
        .map_err(|e| FfiError::Reference(format!("invalid percent-encoding in bzz path: {e}")))
}

fn parse_hex32(s: &str) -> Result<[u8; 32], FfiError> {
    let s = s.strip_prefix("0x").unwrap_or(s);
    if s.len() != 64 {
        return Err(FfiError::Reference(format!(
            "reference must be 32 bytes (64 hex chars), got {} chars",
            s.len()
        )));
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(s, &mut out)
        .map_err(|e| FfiError::Reference(format!("invalid hex: {e}")))?;
    Ok(out)
}

fn download_inner(handle: &AntHandle, reference: &str) -> Result<Vec<u8>, FfiError> {
    let parsed = parse_reference(reference)?;
    let cmd_tx = handle.cmd_tx.clone();
    // Reset the progress slot AND the cancel flag at the start of
    // each download. A stale `true` here would otherwise instantly
    // abort the next download the moment it starts.
    if let Ok(mut slot) = handle.progress.lock() {
        *slot = DownloadProgressState::start();
    }
    handle.cancel_flag.store(false, Ordering::SeqCst);
    let progress = &handle.progress;
    let cancel_flag = &handle.cancel_flag;
    let cancel_notify = &handle.cancel_notify;
    let out = handle.runtime.block_on(async move {
        let deadline = tokio::time::Instant::now() + DOWNLOAD_TIMEOUT;
        loop {
            match attempt_download(
                &cmd_tx,
                &parsed,
                deadline,
                progress,
                cancel_flag,
                cancel_notify,
            )
            .await
            {
                Ok(bytes) => return Ok(bytes),
                Err(FfiError::Download(msg)) if is_no_peers_error(&msg) => {
                    // The node hasn't completed the BZZ handshake with
                    // any peer yet. Sleep briefly and retry until the
                    // outer deadline — turns the cold-start pain into a
                    // "first download takes a while" experience rather
                    // than a hard failure that forces the Swift side to
                    // poll.
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return Err(FfiError::Download(format!(
                            "no BZZ peers completed handshake within {} seconds",
                            DOWNLOAD_TIMEOUT.as_secs()
                        )));
                    }
                    let wait = NO_PEERS_RETRY_INTERVAL.min(deadline.saturating_duration_since(now));
                    // Wake up early on cancel so the user doesn't have
                    // to stare at a 2 s backoff after hitting Stop.
                    tokio::select! {
                        biased;
                        () = cancel_notify.notified() => {}
                        () = tokio::time::sleep(wait) => {}
                    }
                    if cancel_flag.load(Ordering::SeqCst) {
                        return Err(FfiError::Download("download canceled".to_string()));
                    }
                }
                Err(e) => return Err(e),
            }
        }
    });
    // Success or failure, clear the "in progress" flag so Swift can
    // hide the progress HUD on the next poll without racing on an
    // explicit stop signal.
    if let Ok(mut slot) = handle.progress.lock() {
        slot.finish();
    }
    out
}

fn is_no_peers_error(msg: &str) -> bool {
    msg.contains("no peers available")
}

async fn attempt_download(
    cmd_tx: &mpsc::Sender<ControlCommand>,
    parsed: &ParsedRef,
    deadline: tokio::time::Instant,
    progress_slot: &Mutex<DownloadProgressState>,
    cancel_flag: &AtomicBool,
    cancel_notify: &Notify,
) -> Result<Vec<u8>, FfiError> {
    let (ack_tx, mut ack_rx) = mpsc::channel::<ControlAck>(32);
    let cmd = match parsed {
        ParsedRef::Bytes(root) => ControlCommand::GetBytes {
            reference: *root,
            bypass_cache: false,
            progress: true,
            max_bytes: Some(MAX_DOWNLOAD_BYTES),
            ack: ack_tx,
        },
        ParsedRef::Bzz { root, path } => ControlCommand::GetBzz {
            reference: *root,
            path: path.clone(),
            // Smoke-test app cares about "bytes come back", not
            // "bytes come back Reed-Solomon verified". Masking the
            // redundancy level off the root span lets us read files
            // uploaded with bee's default redundancy without shipping
            // the RS recovery machinery yet (see PLAN.md §E.8).
            allow_degraded_redundancy: true,
            bypass_cache: false,
            progress: true,
            max_bytes: Some(MAX_DOWNLOAD_BYTES),
            ack: ack_tx,
        },
    };
    cmd_tx
        .send(cmd)
        .await
        .map_err(|_| FfiError::Download("node loop is not accepting commands".to_string()))?;

    loop {
        if cancel_flag.load(Ordering::SeqCst) {
            return Err(FfiError::Download("download canceled".to_string()));
        }
        // Race the ack recv against the cancel notifier so a Stop
        // press unblocks us immediately instead of waiting for the
        // next progress tick (~150 ms) or a long idle stretch. The
        // `biased` keyword picks the cancel branch first on every
        // wake so we never miss a signal that landed a microsecond
        // before an ack.
        let next = tokio::select! {
            biased;
            () = cancel_notify.notified() => {
                return Err(FfiError::Download("download canceled".to_string()));
            }
            r = tokio::time::timeout_at(deadline, ack_rx.recv()) => r,
        };
        match next {
            Ok(Some(ControlAck::Bytes { data } | ControlAck::BzzBytes { data, .. })) => {
                return Ok(data)
            }
            Ok(Some(ControlAck::Error { message } | ControlAck::NotFound { message })) => {
                return Err(FfiError::Download(message))
            }
            Ok(Some(ControlAck::Progress(p))) => {
                if let Ok(mut slot) = progress_slot.lock() {
                    slot.apply(&p);
                }
            }
            Ok(Some(
                ControlAck::Ok { .. }
                | ControlAck::Manifest { .. }
                | ControlAck::ManifestPage(_)
                | ControlAck::BytesStreamStart { .. }
                | ControlAck::BzzStreamStart { .. }
                | ControlAck::BytesChunk { .. }
                | ControlAck::StreamDone
                | ControlAck::ChunkUploaded { .. }
                | ControlAck::UploadStarted { .. }
                | ControlAck::UploadJob(_)
                | ControlAck::UploadList(_)
                | ControlAck::UploadProgress(_)
                | ControlAck::PostageStatus(_)
                | ControlAck::PostageList(_)
                | ControlAck::Accounting(_)
                | ControlAck::FeedResolved { .. }
                | ControlAck::FeedNotFound
                | ControlAck::Envelope { .. }
                | ControlAck::Retrievable { .. }
                | ControlAck::PinAdded { .. }
                | ControlAck::PinRemoved { .. }
                | ControlAck::PinPresent { .. }
                | ControlAck::PinList { .. }
                | ControlAck::PinCheck { .. }
                | ControlAck::PostageBuckets(_)
                | ControlAck::StampedChunk { .. }
                | ControlAck::StewardshipStamps(_)
                | ControlAck::PullsyncProbe(_)
                | ControlAck::LurkerMessage { .. }
                | ControlAck::NotReady { .. },
            )) => {}
            Ok(None) => {
                return Err(FfiError::Download(
                    "node dropped the ack channel without a terminal response".to_string(),
                ))
            }
            Err(_) => {
                return Err(FfiError::Download(format!(
                    "download did not complete within {} seconds",
                    DOWNLOAD_TIMEOUT.as_secs()
                )))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Live node status
// ---------------------------------------------------------------------------

/// Number of connected peers whose connection answers pings (libp2p
/// connections, including peers still in the BZZ handshake). A connection
/// that stops answering (a socket reaped during an OS suspension, an
/// expired NAT mapping) stops being counted within ~20 s of its last pong
/// and is closed ~10 s later; after the process was frozen, a connection
/// that doesn't answer within ~12 s of the node running again is
/// uncounted (issue #83). The node loop updates this on every status
/// tick; the FFI reads the latest snapshot from the shared watch channel
/// without blocking.
///
/// Returns `-1` on a null / poisoned handle (never happens in practice
/// unless the Swift side calls this after `ant_shutdown`).
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`].
#[no_mangle]
pub unsafe extern "C" fn ant_peer_count(handle: *const AntHandle) -> i32 {
    unsafe {
        let Some(handle) = handle.as_ref() else {
            return -1;
        };
        let connected = handle.status_rx.borrow().peers.connected;
        i32::try_from(connected).unwrap_or(i32::MAX)
    }
}

/// Prompt the running node to recover after an OS suspension (e.g. an iOS
/// background reap): re-warm the dial queue and re-dial bootstrap + known
/// peers, **without** a full [`ant_shutdown`] / [`ant_init`]. Cheap and
/// idempotent — safe to call on every foreground transition.
///
/// After a long suspension the in-process node's libp2p connections can be
/// half-open (the kernel sockets were reaped but no FIN arrived). The node
/// notices that on its own (issue #83): connections that stop answering
/// pings are closed ~20-30 s after it runs again, and a streak of
/// retrievals failing on the link makes it do what this call does (at
/// most once a minute). This call skips that wait: it re-opens live
/// sockets to the bootnodes in parallel at once, so retrieval has working
/// routes on foreground instead of after a failed retrieval. It does not
/// itself disconnect surviving peers — a healthy short-background resume
/// stays close to a no-op rather than paying a full re-handshake.
///
/// This recovers the *swarm* only. If the in-process gateway's localhost
/// listener was also torn down, rebind it separately with
/// [`ant_stop_gateway`] + [`ant_start_gateway`] (a plain re-call to
/// `ant_start_gateway` is a no-op while its serve task is still alive).
///
/// Returns `0` on success. Returns `-1` on a null handle and `-2` if the
/// node loop didn't ack (already shut down); in the `-2` case an allocated
/// error string is written into `*out_err` (free it with
/// [`ant_free_string`]).
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been passed to
///   [`ant_shutdown`].
/// * `out_err` must point at a writable `*mut c_char` slot, or be null to
///   opt out of error reporting.
#[no_mangle]
pub unsafe extern "C" fn ant_resume(handle: *const AntHandle, out_err: *mut *mut c_char) -> i32 {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, "ant_resume: null handle");
            return -1;
        };
        match catch_unwind(AssertUnwindSafe(|| drive::resume(handle))) {
            Ok(Ok(msg)) => {
                tracing::info!(target: "ant-ffi", "{msg}");
                0
            }
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                -2
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_resume");
                -2
            }
        }
    }
}

/// Bee's `swap-enable`: switch SWAP settlement on or off for the running
/// node, for downloads (issue #121) and uploads (issue #127) alike. On
/// (the default), the node pays peers with SWAP cheques from its
/// chequebook once the debt to a peer reaches half its payment threshold,
/// after the free pseudosettle refresh, as bee does: one balance per
/// peer, cheques worth `units × exchange + deduction` at bee's oracle
/// rate (up to ~0.75 xBZZ per GB), never more than the chequebook holds.
/// That lifts downloads past the free tier's ~5-6 Mbit/s. Off keeps
/// downloads and uploads on the free tier even with a funded chequebook.
///
/// Payments also need a chequebook with funds the node has read from the
/// chain: they start after the first settlement setup that has an RPC
/// (`ant_start_gateway`'s chain init, a storage call,
/// [`ant_deploy_chequebook`]), not at `ant_init`. The switch is not
/// persisted; set it after every `ant_init`.
///
/// Returns `0` on success, `-1` on a null handle, `-2` if the node loop
/// didn't ack (already shut down); in the `-2` case an allocated error
/// string is written into `*out_err` (free with [`ant_free_string`]).
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been passed
///   to [`ant_shutdown`].
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_set_swap_enabled(
    handle: *const AntHandle,
    enabled: bool,
    out_err: *mut *mut c_char,
) -> i32 {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, "ant_set_swap_enabled: null handle");
            return -1;
        };
        match catch_unwind(AssertUnwindSafe(|| {
            drive::set_swap_enabled(handle, enabled)
        })) {
            Ok(Ok(msg)) => {
                tracing::info!(target: "ant-ffi", "{msg}");
                0
            }
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                -2
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_set_swap_enabled");
                -2
            }
        }
    }
}

/// Give the wallet's transfer scan an explicitly unverified source: one
/// provider that serves the whole xBZZ history in a single `eth_getLogs`
/// (e.g. `https://rpc.gnosischain.com`), for a host whose transport
/// ([`ant_set_chain_transport`]) is a verified route that can only serve
/// a few thousand blocks at a time. A span the transport can't serve in a
/// few requests — a first scan, a long time offline — is read from it
/// once instead of window by window (about an hour of verified windows
/// for a wallet's whole history). What it finds is still checked through
/// the transport, batch by batch and chequebook by chequebook;
/// `/health.walletScan` reads `confirming`, and the gateway's chain init
/// confirms the span in the background through the transport: each try
/// reads at most 64 windows (one request once the transport serves the
/// whole span), retried after 1 minute, doubling, at most 30 minutes. A
/// "no chequebook" it backs never leads to a deploy until it's confirmed.
/// While the source fails (down, rate-limited), the scan reads on window
/// by window through the transport — the slow crawl it would otherwise
/// avoid, about an hour for a whole history — and tries the source again
/// every 64 windows, so a scan neither stalls nor fails while it's down.
/// `antd`'s `--gnosis-unverified-logs-rpc-url` is the same.
///
/// `url` NULL or empty clears it. Call it after [`ant_init`] and before
/// [`ant_start_gateway`]: it reaches the chain reads started after it. It
/// is not persisted; set it after every `ant_init`.
///
/// Returns `0` on success, `-1` on a null handle, `-2` if `url` isn't
/// valid UTF-8 (an allocated error string goes into `*out_err`; free it
/// with [`ant_free_string`]), and `-3` when built without the `chain`
/// feature.
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been passed
///   to [`ant_shutdown`].
/// * `url` must be null or a NUL-terminated string.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_set_unverified_logs_rpc(
    handle: *const AntHandle,
    url: *const c_char,
    out_err: *mut *mut c_char,
) -> i32 {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, "ant_set_unverified_logs_rpc: null handle");
            return -1;
        };
        #[cfg(not(feature = "chain"))]
        {
            let _ = (handle, url);
            write_out_err(
                out_err,
                "ant_set_unverified_logs_rpc: built without the `chain` feature",
            );
            -3
        }
        #[cfg(feature = "chain")]
        {
            let url = match cstr_to_opt_string(url) {
                Ok(url) => url.map(|u| u.trim().to_string()).filter(|u| !u.is_empty()),
                Err(e) => {
                    write_out_err(out_err, &format!("ant_set_unverified_logs_rpc: {e}"));
                    return -2;
                }
            };
            tracing::info!(
                target: "ant-ffi",
                set = url.is_some(),
                "unverified logs source for the wallet's transfer scan",
            );
            *handle
                .unverified_logs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = url;
            0
        }
    }
}

/// The node's SWAP settlement state as JSON — what the gateway's `GET
/// /v0/settlement/swap` and `GET /node`'s `settlement` report, for a host
/// that doesn't run the gateway:
///
/// `{"supported":bool,"swap_switch":true,"swap_enabled":bool,
///   "paying":bool,"chequebook":"0x…"|null,"persisted":false,
///   "deposited_plur":"…"|null,"issued_plur":"…"|null,
///   "available_plur":"…"|null}`
///
/// `supported`: this build pays peers with SWAP cheques once a funded
/// chequebook backs settlement (the `chain` feature). `swap_switch`: the
/// switch can be changed at runtime ([`ant_set_swap_enabled`]).
/// `swap_enabled`: bee's `swap-enable` as the node runs it now, for
/// downloads and uploads alike. `paying`: cheques are being paid right
/// now (switch on, chequebook funds read from the chain and not spent),
/// otherwise the free pseudosettle tier. `persisted`: always `false`, the
/// switch resets at `ant_init`. The `_plur` figures are decimal PLUR
/// strings: `deposited_plur` the chequebook's funds as last read from the
/// chain (every minute), `issued_plur` every cheque issued from it (current
/// with each cheque), `available_plur` what it can still pay out
/// (deposited less issued); `null` before funds are read or without a
/// chequebook. Never blocks on the network: poll it for a live view.
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been passed
///   to [`ant_shutdown`].
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_swap_status(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_swap_status", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let s = h.status_rx.borrow().settlement.clone();
            serde_json::to_string(&serde_json::json!({
                "supported": cfg!(feature = "chain"),
                "swap_switch": true,
                "swap_enabled": s.swap_enabled,
                "paying": s.paying,
                "chequebook": s.chequebook,
                "persisted": false,
                "deposited_plur": s.deposited_plur,
                "issued_plur": s.issued_plur,
                "available_plur": s.available_plur,
            }))
            .map_err(|e| format!("serialize swap status: {e}"))
        })
    }
}

/// Confirm the outstanding liability of `chequebook` (`0x…` hex, NUL
/// terminated) after its cheque figures were lost, and let the node pay
/// cheques from it again, for downloads and uploads alike. When the
/// node's outbound cheque ledger (`pushsync_outbound.json`) is found
/// unparseable it is moved aside and a `.lost` marker is left (as it is
/// when the ledger written before per-chequebook sections may belong to a
/// chequebook: its fresh-chequebook marker is unparsable, or a fresh
/// deploy couldn't be recorded as such — the latter is lifted again once
/// the record is written); while that
/// marker names a loss, the node pays no cheques (downloads or uploads;
/// both stay on the free pseudosettle tier) from any chequebook that
/// used the file (logged at warn,
/// and `/chequebook/balance` reports `chequeLedgerLost`). Only this call
/// (or `antd --confirm-cheque-liability`) clears it, never time or a
/// restart. Confirming accepts that peers paid before the loss hold
/// cheques the node can't see: they may refuse new cheques, and
/// disconnect the node, until its restarted cumulatives pass what they
/// hold. A running node picks it up at its next chequebook-funds read
/// (within a minute). A marker that can't be parsed is replaced by one
/// that confirms only this chequebook (every other one stays lost), so
/// it never has to be deleted by hand. A chequebook deployed after the
/// loss, and one whose ledger was open when the file was lost, aren't
/// affected and need no confirmation.
///
/// Returns `0` once confirmed, `1` when there was nothing to confirm (no
/// loss on record, or this chequebook already confirmed), `-1` on a null
/// handle or a malformed `chequebook`, `-2` if the marker can't be read
/// (an I/O error, not a parse error) or written; on `-1`/`-2` an allocated error string is written into
/// `*out_err` (free with [`ant_free_string`]).
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been passed
///   to [`ant_shutdown`].
/// * `chequebook` must be a valid NUL-terminated C string, or null.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_confirm_cheque_liability(
    handle: *const AntHandle,
    chequebook: *const c_char,
    out_err: *mut *mut c_char,
) -> i32 {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, "ant_confirm_cheque_liability: null handle");
            return -1;
        };
        let parsed = (!chequebook.is_null())
            .then(|| CStr::from_ptr(chequebook).to_str().ok())
            .flatten()
            .and_then(|s| {
                let mut cb = [0u8; 20];
                hex::decode_to_slice(s.trim().trim_start_matches("0x"), &mut cb)
                    .ok()
                    .map(|()| cb)
            });
        let Some(cb) = parsed else {
            write_out_err(
                out_err,
                "ant_confirm_cheque_liability: chequebook must be a 0x-prefixed 20-byte hex address",
            );
            return -1;
        };
        let ledger = handle.data_dir.join("pushsync_outbound.json");
        match catch_unwind(AssertUnwindSafe(|| {
            ant_p2p::swap::confirm_cheque_liability(&ledger, cb)
        })) {
            Ok(Ok(true)) => 0,
            Ok(Ok(false)) => 1,
            Ok(Err(e)) => {
                write_out_err(out_err, &format!("ant_confirm_cheque_liability: {e}"));
                -2
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_confirm_cheque_liability");
                -2
            }
        }
    }
}

/// System-suspend the upload subsystem — call when the app is moving to
/// the background or the device just went offline. Every in-flight
/// upload is paused with the "resumes automatically" marker (a job the
/// user paused is left alone) and running securing passes stop at their
/// next opportunity. **Blocks** until the paused upload drivers have
/// drained their in-flight pushes and written their resume checkpoint
/// (bounded node-side at ~5 s), so wrap the call in a
/// `beginBackgroundTask` and treat its return as "state is safely on
/// disk". Idempotent — safe to call repeatedly, in any order with
/// [`ant_wake`], and with nothing uploading.
///
/// Returns `0` on success, `-1` on a null handle, `-2` if the node loop
/// didn't ack (already shut down); in the `-2` case an allocated error
/// string is written into `*out_err` (free with [`ant_free_string`]).
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been passed
///   to [`ant_shutdown`].
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_suspend(handle: *const AntHandle, out_err: *mut *mut c_char) -> i32 {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, "ant_suspend: null handle");
            return -1;
        };
        match catch_unwind(AssertUnwindSafe(|| drive::suspend(handle))) {
            Ok(Ok(msg)) => {
                tracing::info!(target: "ant-ffi", "{msg}");
                0
            }
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                -2
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_suspend");
                -2
            }
        }
    }
}

/// Undo [`ant_suspend`] — call on foreground / network-restored
/// transitions. Restarts only the uploads the suspend paused (a user
/// pause stays paused) and re-queues the securing pass for any
/// completed-but-unverified upload, exactly like a fresh launch does.
/// Cheap and idempotent; safe without a prior suspend. Pair with
/// [`ant_resume`], which re-warms the *peer connections* after the same
/// suspension — the two recover different halves of the node.
///
/// Return values and safety: same contract as [`ant_suspend`].
///
/// # Safety
///
/// See [`ant_suspend`].
#[no_mangle]
pub unsafe extern "C" fn ant_wake(handle: *const AntHandle, out_err: *mut *mut c_char) -> i32 {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, "ant_wake: null handle");
            return -1;
        };
        match catch_unwind(AssertUnwindSafe(|| drive::wake(handle))) {
            Ok(Ok(msg)) => {
                tracing::info!(target: "ant-ffi", "{msg}");
                0
            }
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                -2
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_wake");
                -2
            }
        }
    }
}

/// Snapshot the running node's `agent` string from the live status
/// channel — currently `ant-ffi/<crate-version>` set at
/// [`ant_init`] time. Lets the host display the version that is
/// actually running, rather than e.g. `CFBundleShortVersionString`
/// from the iOS bundle which can drift from the embedded library.
///
/// Returns a freshly-allocated UTF-8 C string the caller must release
/// with [`ant_free_string`], or `NULL` if `handle` is null / the
/// agent string contains an interior NUL (cannot happen in practice
/// since we control the format).
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`].
#[no_mangle]
pub unsafe extern "C" fn ant_agent_string(handle: *const AntHandle) -> *mut c_char {
    unsafe {
        let Some(handle) = handle.as_ref() else {
            return std::ptr::null_mut();
        };
        let agent = handle.status_rx.borrow().agent.clone();
        match CString::new(agent) {
            Ok(cs) => cs.into_raw(),
            Err(_) => std::ptr::null_mut(),
        }
    }
}

/// C-ABI mirror of [`DownloadProgressState`]. Kept as `#[repr(C)]` so
/// the Swift side can treat it as a plain POD struct without a
/// bridging header beyond `ant.h`. Field order is locked to the header
/// declaration — do not reorder without regenerating the Swift view.
#[repr(C)]
#[derive(Clone, Copy, Default)]
pub struct AntProgress {
    /// `1` while a download is in-flight, `0` once it finished (or
    /// before the first call). Swift uses this to hide / show the
    /// progress HUD.
    pub in_progress: u8,
    /// Bytes of chunk wire data delivered to the joiner so far.
    pub bytes_done: u64,
    /// Expected file-body size derived from the data root's span.
    /// `0` until the root chunk has been fetched (and for single-chunk
    /// files, `1` chunk / root span bytes right away).
    pub total_bytes: u64,
    /// Number of chunks delivered to the joiner so far (cache hits +
    /// successful network fetches).
    pub chunks_done: u64,
    /// Estimated total chunks from the root span. `0` until known.
    pub total_chunks: u64,
    /// Wall-clock milliseconds since the node accepted the request.
    pub elapsed_ms: u64,
    /// Distinct peers we've fetched at least one chunk from. `0`
    /// means everything came from cache so far.
    pub peers_used: u32,
    /// Chunk fetches currently dispatched but not yet returned (a
    /// proxy for "how busy is the pipe right now").
    pub in_flight: u32,
    /// Cache hits served without going to the network.
    pub cache_hits: u64,
}

/// Request cancellation of any in-flight `ant_download` call on this
/// handle. The flag is checked cooperatively on the next ack loop
/// iteration (≤ one progress tick, i.e. ~150 ms under normal
/// retrieval) and wakes the ack recv / no-peers backoff immediately
/// via the handle's cancel notifier. The in-flight `ant_download`
/// returns with the error string `"download canceled"`.
///
/// Safe to call at any time, including when no download is running
/// (no-op) or from a different thread than the one blocked in
/// `ant_download`.
///
/// Returns `0` on success, `-1` if `handle` is null.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`].
#[no_mangle]
pub unsafe extern "C" fn ant_cancel_download(handle: *const AntHandle) -> i32 {
    unsafe {
        let Some(handle) = handle.as_ref() else {
            return -1;
        };
        handle.cancel_flag.store(true, Ordering::SeqCst);
        handle.cancel_notify.notify_waiters();
        0
    }
}

/// Sample the current download progress. Swift polls this every few
/// hundred milliseconds while a download is running to drive the
/// progress bar and throughput readout.
///
/// Returns `0` on success (and fills `*out`), `-1` on a null handle
/// or a null `out`. Never blocks beyond a short mutex acquisition;
/// the mutex is held only while `attempt_download` copies the latest
/// `ControlAck::Progress` sample in.
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been
///   passed to [`ant_shutdown`].
/// * `out` must point at a writable `AntProgress` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_download_progress(
    handle: *const AntHandle,
    out: *mut AntProgress,
) -> i32 {
    unsafe {
        let Some(handle) = handle.as_ref() else {
            return -1;
        };
        let Some(out) = out.as_mut() else {
            return -1;
        };
        let snapshot = match handle.progress.lock() {
            Ok(guard) => *guard,
            Err(poisoned) => *poisoned.into_inner(),
        };
        *out = AntProgress {
            in_progress: u8::from(snapshot.in_progress),
            bytes_done: snapshot.bytes_done,
            total_bytes: snapshot.total_bytes,
            chunks_done: snapshot.chunks_done,
            total_chunks: snapshot.total_chunks,
            elapsed_ms: snapshot.elapsed_ms,
            peers_used: snapshot.peers_used,
            in_flight: snapshot.in_flight,
            cache_hits: snapshot.cache_hits,
        };
        0
    }
}

// ---------------------------------------------------------------------------
// Manifest listing — feeds the iOS player's "Up next" queue.
// ---------------------------------------------------------------------------

/// List the entries of a mantaray manifest. `reference` is a
/// `bzz://<64-hex>` (or bare 64-hex) string. Returns a heap-allocated
/// NUL-terminated JSON document of the form
/// `{"entries":[{"path":"...","reference":"...","size":N,"content_type":"..."},...]}`,
/// or null + error string on failure.
///
/// Free the returned string with [`ant_free_string`].
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been
///   passed to [`ant_shutdown`].
/// * `reference` must be a valid NUL-terminated UTF-8 string.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null
///   to opt out of error reporting.
#[no_mangle]
pub unsafe extern "C" fn ant_list_bzz(
    handle: *mut AntHandle,
    reference: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        clear_out_err(out_err);
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<String, FfiError> {
            let handle = handle.as_ref().ok_or(FfiError::NullPointer)?;
            let reference = cstr_to_str(reference)?;
            let parsed = parse_reference(reference)?;
            // Manifest listing only makes sense for `bzz://` references.
            // Reject `bytes://` here so callers don't get the gateway's
            // generic "not a manifest" error halfway down the stack.
            let root = match parsed {
                ParsedRef::Bzz { root, .. } => root,
                ParsedRef::Bytes(_) => {
                    return Err(FfiError::Reference(
                        "ant_list_bzz requires a bzz:// reference".into(),
                    ))
                }
            };
            manifest::list_to_json(&handle.runtime.handle().clone(), &handle.cmd_tx, root)
                .map_err(|e| FfiError::Download(e.to_string()))
        }));
        match result {
            Ok(Ok(json)) => {
                let cstring = CString::new(json.replace('\0', "?"))
                    .unwrap_or_else(|_| CString::new("manifest contained NUL byte").unwrap());
                cstring.into_raw()
            }
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                std::ptr::null_mut()
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_list_bzz");
                std::ptr::null_mut()
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Streaming session — backs the AVAssetResourceLoaderDelegate path.
// ---------------------------------------------------------------------------

/// Open a streaming session for `reference` (a `bzz://<hex>/path`
/// string). Sends a `head_only` request to learn the file size and
/// content type, then returns an opaque `AntStream*` the caller passes
/// to [`ant_stream_read`] / [`ant_stream_progress`] / [`ant_stream_close`].
///
/// On success: writes the file size into `*out_total_bytes` (when
/// non-null) and the manifest's `Content-Type` into `*out_content_type`
/// (when non-null and the manifest carried one — caller frees the
/// string with [`ant_free_string`]).
///
/// On failure: returns null and writes an allocated error into
/// `*out_err`.
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must outlive the returned
///   stream (calling [`ant_shutdown`] before [`ant_stream_close`] is
///   undefined behaviour).
/// * `reference` must be a valid NUL-terminated UTF-8 string of the
///   form `bzz://<64-hex>[/path]`.
/// * `out_total_bytes`, `out_content_type`, `out_err` may each be null
///   or point at a writable slot.
#[no_mangle]
pub unsafe extern "C" fn ant_stream_open(
    handle: *mut AntHandle,
    reference: *const c_char,
    out_total_bytes: *mut u64,
    out_content_type: *mut *mut c_char,
    out_err: *mut *mut c_char,
) -> *mut AntStream {
    unsafe {
        clear_out_err(out_err);
        if !out_content_type.is_null() {
            *out_content_type = std::ptr::null_mut();
        }
        if !out_total_bytes.is_null() {
            *out_total_bytes = 0;
        }
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<AntStream, FfiError> {
            let handle = handle.as_ref().ok_or(FfiError::NullPointer)?;
            let reference = cstr_to_str(reference)?;
            let parsed = parse_reference(reference)?;
            let (root, path) = match parsed {
                ParsedRef::Bzz { root, path } => (root, path),
                ParsedRef::Bytes(_) => {
                    return Err(FfiError::Reference(
                        "ant_stream_open requires a bzz:// reference".into(),
                    ))
                }
            };
            AntStream::open(
                handle.runtime.handle().clone(),
                handle.cmd_tx.clone(),
                root,
                path,
            )
            .map_err(|e| FfiError::Download(e.to_string()))
        }));
        match result {
            Ok(Ok(stream)) => {
                if !out_total_bytes.is_null() {
                    *out_total_bytes = stream.total_bytes();
                }
                if !out_content_type.is_null() {
                    if let Some(ct) = stream.content_type() {
                        let cstring = CString::new(ct.replace('\0', "?")).unwrap_or_else(|_| {
                            CString::new("content_type contained NUL byte").unwrap()
                        });
                        *out_content_type = cstring.into_raw();
                    }
                }
                Box::into_raw(Box::new(stream))
            }
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                std::ptr::null_mut()
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_stream_open");
                std::ptr::null_mut()
            }
        }
    }
}

/// Pull `len` bytes starting at `offset` into `dst`. Blocks the calling
/// thread until the bytes are ready (or the per-read timeout fires).
/// Returns the number of bytes actually written into `dst` on success,
/// or `-1` on error (with an allocated error string in `*out_err`).
///
/// Reads past `total_bytes` are truncated to the available tail; the
/// return value reports the truncated length.
///
/// # Safety
///
/// * `stream` must come from [`ant_stream_open`] and must not have been
///   passed to [`ant_stream_close`].
/// * `dst` must point at a writable buffer of at least `len` bytes. It
///   may be null when `len` is 0 (the call then returns 0).
/// * `out_err` may be null to opt out of error reporting.
#[no_mangle]
pub unsafe extern "C" fn ant_stream_read(
    stream: *mut AntStream,
    offset: u64,
    len: usize,
    dst: *mut u8,
    out_err: *mut *mut c_char,
) -> isize {
    unsafe {
        clear_out_err(out_err);
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<usize, FfiError> {
            let stream = stream.as_ref().ok_or(FfiError::NullPointer)?;
            if len == 0 {
                // Nothing to read, and `dst` may be null:
                // `from_raw_parts_mut(NULL, 0)` is undefined behaviour.
                return Ok(0);
            }
            if dst.is_null() {
                return Err(FfiError::NullPointer);
            }
            let dst_slice = std::slice::from_raw_parts_mut(dst, len);
            stream
                .read(offset, len, dst_slice)
                .map_err(|e| FfiError::Download(e.to_string()))
        }));
        match result {
            Ok(Ok(n)) => isize::try_from(n).unwrap_or(isize::MAX),
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                -1
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_stream_read");
                -1
            }
        }
    }
}

/// Pull a contiguous byte range and deliver each joiner-produced
/// chunk to `on_chunk` as it arrives. Unlike [`ant_stream_read`] —
/// which holds the calling thread until the entire `len` bytes have
/// been buffered — this drives a single `StreamBzz` request,
/// invoking the callback for each `BytesChunk` ack as it lands, until
/// the terminal `StreamDone`, an error, or the callback asks to stop
/// (see below). That matches the
/// `AVAssetResourceLoaderDelegate` shape on the Swift side: a long-
/// lived `dataRequest` that wants `respond(with:)` called as soon as
/// each piece of body lands, not after the whole window has buffered.
///
/// `on_chunk(ctx, ptr, len) -> i32`: returning a non-zero value asks
/// the FFI to stop pulling early (e.g. `AVPlayer` canceled the
/// `dataRequest`). The call then returns the bytes delivered so far
/// at once, the callback is not invoked again, and the node stops
/// fetching the rest of the range.
/// The callback runs on a tokio runtime worker thread and must be
/// non-blocking and Send-safe.
///
/// Returns the total number of bytes delivered, or `-1` on error
/// (with `*out_err` set when the slot is non-null).
///
/// # Safety
///
/// * `stream` must come from [`ant_stream_open`] and must not have
///   been passed to [`ant_stream_close`].
/// * `on_chunk` must be a valid C ABI function pointer; `ctx` is
///   passed through opaquely and may be null.
/// * The callback receives a non-null `data` pointer and `len > 0`.
#[no_mangle]
pub unsafe extern "C" fn ant_stream_pull(
    stream: *mut AntStream,
    offset: u64,
    len: u64,
    on_chunk: Option<
        unsafe extern "C" fn(ctx: *mut std::ffi::c_void, data: *const u8, len: usize) -> i32,
    >,
    ctx: *mut std::ffi::c_void,
    out_err: *mut *mut c_char,
) -> i64 {
    unsafe {
        clear_out_err(out_err);
        // SAFETY: the FFI shape uses a raw `*mut c_void` ctx that
        // Swift will only pass back into us through `on_chunk`. Once we
        // wrap it in a `usize` it crosses the `catch_unwind` boundary
        // without UnwindSafe complaints, and we cast back inside the
        // callback closure.
        let ctx_addr = ctx as usize;
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<u64, FfiError> {
            let stream = stream.as_ref().ok_or(FfiError::NullPointer)?;
            let cb = on_chunk.ok_or_else(|| FfiError::Download("on_chunk is null".into()))?;
            let mut closure = |chunk: &[u8]| -> bool {
                if chunk.is_empty() {
                    return false;
                }
                let rc = cb(
                    ctx_addr as *mut std::ffi::c_void,
                    chunk.as_ptr(),
                    chunk.len(),
                );
                rc != 0
            };
            stream
                .pull(offset, len, &mut closure)
                .map_err(|e| FfiError::Download(e.to_string()))
        }));
        match result {
            Ok(Ok(n)) => i64::try_from(n).unwrap_or(i64::MAX),
            Ok(Err(e)) => {
                write_out_err(out_err, &e.to_string());
                -1
            }
            Err(_) => {
                write_out_err(out_err, "panic in ant_stream_pull");
                -1
            }
        }
    }
}

/// Sample the cumulative state of a stream (bytes downloaded so far,
/// total file size, last `Progress` chunk/peer counters). Fills `*out`
/// and returns 0 on success; returns `-1` if either pointer is null.
///
/// `bytes_done` is the running sum of bytes the stream has handed back
/// across all `ant_stream_read` calls — i.e. the number of bytes
/// `AVPlayer` has actually consumed for *this* file. The Network tab uses
/// this for the "2.4 MB / 117.5 MB" progress card. The chunk / peer /
/// in-flight numbers reflect the *most recent* range request the node
/// emitted a `Progress` ack for, which is the most useful proxy for
/// "what is the network doing right now" while a stream plays.
///
/// # Safety
///
/// * `stream` must come from [`ant_stream_open`] and must not have been
///   passed to [`ant_stream_close`].
/// * `out` must point at a writable [`AntProgress`] slot.
#[no_mangle]
pub unsafe extern "C" fn ant_stream_progress(
    stream: *const AntStream,
    out: *mut AntProgress,
) -> i32 {
    unsafe {
        let Some(stream) = stream.as_ref() else {
            return -1;
        };
        let Some(out) = out.as_mut() else {
            return -1;
        };
        let (
            bytes_done,
            total_bytes,
            chunks_done,
            total_chunks,
            elapsed_ms,
            peers,
            in_flight,
            cache,
        ) = stream::snapshot_progress(stream);
        *out = AntProgress {
            in_progress: 1,
            bytes_done,
            total_bytes,
            chunks_done,
            total_chunks,
            elapsed_ms,
            peers_used: peers,
            in_flight,
            cache_hits: cache,
        };
        0
    }
}

/// Close a stream and free its handle. After this returns, `stream`
/// must not be used again.
///
/// # Safety
///
/// `stream` must have come from [`ant_stream_open`]. Null is a no-op.
#[no_mangle]
pub unsafe extern "C" fn ant_stream_close(stream: *mut AntStream) {
    unsafe {
        if stream.is_null() {
            return;
        }
        drop(Box::from_raw(stream));
    }
}

// ---------------------------------------------------------------------------
// `AntDrive`: uploads, storage plan, account
//
// Each entry point returns a heap-allocated NUL-terminated string the
// caller frees with `ant_free_string` (JSON for the structured calls,
// a plain id / hex string for the rest). On failure it returns null and
// writes an allocated error string into `*out_err`. The heavy lifting
// lives in `drive.rs`; these wrappers only marshal C strings and trap
// panics so a Rust panic can never unwind across the FFI boundary.
// ---------------------------------------------------------------------------

/// Start an upload job for the file at `path`. `batch_id` selects the
/// storage plan to stamp against (pass null to use the node's default);
/// `name` / `content_type` are optional manifest metadata (pass null to
/// let the daemon infer them). Returns the new job id.
///
/// # Safety
///
/// * `handle` must come from [`ant_init`] and must not have been passed
///   to [`ant_shutdown`].
/// * `path` must be a valid NUL-terminated UTF-8 string; the optional
///   args may each be null or a valid NUL-terminated UTF-8 string.
/// * `out_err` must point at a writable slot or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_upload_start(
    handle: *const AntHandle,
    path: *const c_char,
    batch_id: *const c_char,
    name: *const c_char,
    content_type: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_upload_start", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let path = cstr_to_string(path)?;
            let batch_id = cstr_to_opt_string(batch_id)?;
            let name = cstr_to_opt_string(name)?;
            let content_type = cstr_to_opt_string(content_type)?;
            drive::upload_start(h, PathBuf::from(path), batch_id, name, content_type)
                .map_err(|e| e.to_string())
        })
    }
}

/// Snapshot every upload job as a JSON document `{"jobs":[...]}`.
///
/// # Safety
///
/// See [`ant_upload_start`].
#[no_mangle]
pub unsafe extern "C" fn ant_upload_list(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_upload_list", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            drive::upload_list(h).map_err(|e| e.to_string())
        })
    }
}

/// Snapshot one upload job by id (or unique 8-hex-char prefix) as a JSON
/// object. See [`ant_upload_start`] for safety requirements.
///
/// # Safety
///
/// See [`ant_upload_start`].
#[no_mangle]
pub unsafe extern "C" fn ant_upload_status(
    handle: *const AntHandle,
    job_id: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        upload_job_call(
            handle,
            job_id,
            out_err,
            drive::JobCommand::Status,
            "ant_upload_status",
        )
    }
}

/// Pause a running upload. Returns the updated job JSON.
///
/// # Safety
///
/// See [`ant_upload_start`].
#[no_mangle]
pub unsafe extern "C" fn ant_upload_pause(
    handle: *const AntHandle,
    job_id: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        upload_job_call(
            handle,
            job_id,
            out_err,
            drive::JobCommand::Pause,
            "ant_upload_pause",
        )
    }
}

/// Resume a paused (or failed) upload. Returns the updated job JSON. For a
/// *completed* job this instead triggers a background self-heal that
/// re-pushes only the job's missing chunks on the same job (the app's "push
/// again"), returning the current job JSON immediately.
///
/// # Safety
///
/// See [`ant_upload_start`].
#[no_mangle]
pub unsafe extern "C" fn ant_upload_resume(
    handle: *const AntHandle,
    job_id: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        upload_job_call(
            handle,
            job_id,
            out_err,
            drive::JobCommand::Resume,
            "ant_upload_resume",
        )
    }
}

/// "Push again" with streamed progress: re-push a completed job's missing
/// chunks on the same job (no new job), invoking `on_progress` (with `ctx`)
/// for each `{"phase":"checking"|"repushing","checked"?,"total"?}` update
/// as the heal runs, then returning the updated job JSON. The callback
/// fires on the calling thread inline with the (blocking) call, so keep it
/// cheap. A null `on_progress` runs the heal without progress.
///
/// # Safety
///
/// See [`ant_upload_start`]. `on_progress`, if non-null, must be a valid
/// function pointer that does not unwind across the FFI boundary; `ctx` is
/// passed through opaquely and may be null.
#[no_mangle]
pub unsafe extern "C" fn ant_upload_repush_progress(
    handle: *const AntHandle,
    job_id: *const c_char,
    on_progress: Option<AntVerifyProgressCb>,
    ctx: *mut c_void,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_upload_repush_progress", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let job_id = cstr_to_string(job_id)?;
            let ctx = ctx as usize;
            drive::upload_repush_progress(h, job_id, |line: &str| {
                if let (Some(cb), Ok(c)) = (on_progress, CString::new(line)) {
                    cb(c.as_ptr(), ctx as *mut c_void);
                }
            })
            .map_err(|e| e.to_string())
        })
    }
}

/// Cancel an upload. Returns the updated job JSON.
///
/// # Safety
///
/// See [`ant_upload_start`].
#[no_mangle]
pub unsafe extern "C" fn ant_upload_cancel(
    handle: *const AntHandle,
    job_id: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        upload_job_call(
            handle,
            job_id,
            out_err,
            drive::JobCommand::Cancel,
            "ant_upload_cancel",
        )
    }
}

/// Snapshot the local storage plan (postage issuer) as a JSON object.
/// `{"enabled":false,...}` when no plan is connected yet; otherwise
/// carries capacity / usage so the UI can render a "X GB of Y GB used"
/// meter.
///
/// # Safety
///
/// See [`ant_upload_start`].
#[no_mangle]
pub unsafe extern "C" fn ant_storage_status(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_status", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            drive::storage_status(h).map_err(|e| e.to_string())
        })
    }
}

/// Outbound-settlement status as JSON `{"enabled":bool,"chequebook":…}`.
/// `enabled` is `true` once a chequebook is deployed, which is what lets
/// uploads actually propagate (bee charges the uploader per pushed chunk
/// and freezes out a node that can't pay). A persisted chequebook a
/// chain check found unusable reports `false`: settlement is switched
/// off for it (see `drive::setup_settlement`). The Storage tab reads this to
/// warn when a connected plan still won't upload reliably. On a build
/// without `chain` support settlement is never available, so this
/// reports `{"enabled":false,"chequebook":null}`.
///
/// # Safety
///
/// See [`ant_upload_start`].
#[no_mangle]
pub unsafe extern "C" fn ant_storage_settlement_status(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_settlement_status", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            #[cfg(feature = "chain")]
            {
                drive::settlement_status(h).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = h;
                Ok(r#"{"enabled":false,"chequebook":null}"#.to_string())
            }
        })
    }
}

/// Settlement-deposit status as JSON `{"enabled","chequebook",
/// "deposit_plur","deposit_bzz","target_plur","target_bzz",
/// "shortfall_plur","shortfall_bzz","needs_top_up","swap_input","xdai_required",
/// "xdai_required_display","xdai_to_send","xdai_to_send_display",
/// "sufficient_funds"}`.
///
/// [`ant_storage_settlement_status`] answers "is a chequebook deployed?";
/// this answers "does it actually back the cheques it signs?". A
/// chequebook at deposit 0 — what every install before this deployed —
/// publishes fine until the peers' payment tolerance runs out, then
/// collapses into pushsync timeouts, so the Storage tab reads this to
/// detect that state and offer a top-up ([`ant_storage_settlement_topup`]).
/// `enabled=false` (zeroed, `needs_top_up=false`) when this account has
/// no chequebook yet (buying or connecting a plan deploys one, funded),
/// or when this process's chain check disqualified its chequebook
/// (settlement is off for it, as [`ant_storage_settlement_status`] says).
///
/// Reads chain (two or three light `eth_call`s), so call it on an
/// explicit refresh rather than every status poll. Requires the `chain`
/// build feature.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` must be a valid NUL-terminated
/// UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_settlement_deposit(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_settlement_deposit", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            #[cfg(feature = "chain")]
            {
                if rpc.trim().is_empty() {
                    return Err("ant_storage_settlement_deposit: gnosis_rpc required".to_string());
                }
                drive::settlement_deposit(h, rpc, None).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Like [`ant_storage_settlement_deposit`], but its top-up figures
/// (`swap_input`, `xdai_required`, `xdai_to_send`, `sufficient_funds`)
/// price depositing `amount_plur` more (a decimal PLUR string), as
/// [`ant_storage_settlement_topup_amount`] with the same amount would:
/// its `swap_input` is that call's `max_xdai_wei`. The other fields
/// still describe the deposit against its target. Mirrors the gateway's
/// `GET /v0/settlement/deposit?amount=`. No transaction is sent.
/// Requires the `chain` build feature.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` and `amount_plur` must be valid
/// NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_settlement_deposit_amount(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    amount_plur: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_settlement_deposit_amount", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            let amount = parse_deposit_amount(
                "ant_storage_settlement_deposit_amount",
                &cstr_to_string(amount_plur)?,
            )?;
            #[cfg(feature = "chain")]
            {
                if rpc.trim().is_empty() {
                    return Err(
                        "ant_storage_settlement_deposit_amount: gnosis_rpc required".to_string()
                    );
                }
                drive::settlement_deposit(h, rpc, Some(amount)).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, amount);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// A positive PLUR amount for the `*_amount` settlement calls.
fn parse_deposit_amount(call: &str, amount: &str) -> Result<u128, String> {
    match amount.trim().parse::<u128>() {
        Ok(a) if a > 0 => Ok(a),
        _ => Err(format!(
            "{call}: amount_plur must be a positive integer, got {amount:?}"
        )),
    }
}

/// Fund this account's chequebook up to the settlement deposit target
/// for its storage plan
/// (`ant_chain::chequebook_store::deposit_target_for_depth` of its
/// deepest usable batch: 0.1 xBZZ at depth 21, doubling per level;
/// 0.001 xBZZ with no plan), funding **only with xDAI**: the node swaps the xBZZ
/// shortfall on-chain if it doesn't already hold it, then transfers the
/// deposit to the chequebook. The explicit top-up path — a chequebook's
/// deposit is only read at deploy time, so an already-deployed one can be
/// funded no other way.
///
/// Idempotent: a chequebook already at the target is a no-op. Errors when
/// this account has no chequebook yet, or its chequebook fails the chain
/// checks (factory registration, `issuer()`) this call runs before
/// spending, and again right before the transfer — a deposit there would
/// back cheques peers drop — or those checks can't be read, or a
/// chequebook deployed moments ago isn't visible to the RPC yet (retry
/// later; nothing was spent). On success the node re-reads the
/// chequebook's funds over `gnosis_rpc` and pays cheques from them at
/// once ([`ant_swap_status`] `paying`, when the switch is on), and keeps
/// re-reading them every minute, even after an `ant_init` that reloaded
/// the chequebook without an RPC. Returns the refreshed
/// [`ant_storage_settlement_deposit`] JSON. **Submits real transactions
/// and spends real funds** and **blocks** until they confirm, so the app
/// gates it behind explicit confirmation. Requires the `chain` build
/// feature.
///
/// `max_xdai_wei` (a decimal wei string) is the most xDAI the swap may
/// send: the `swap_input` of the [`ant_storage_settlement_deposit`] the user approved. The swap
/// is re-priced from the pool when it runs and never sends more than the cap:
/// a small upward move the quote's swap buffer absorbs still goes
/// through, a larger one (or a forged pool read, or more xBZZ to buy)
/// is refused without swapping (#305; at most the one-time swap helper
/// setup has gone out, and the error says so); get a new quote and try again.
/// `"0"` forbids a swap: only xBZZ the wallet already holds is deposited.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` and `max_xdai_wei` must be
/// valid NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_settlement_topup(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    max_xdai_wei: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_settlement_topup", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            let max_xdai = cstr_to_string(max_xdai_wei)?;
            #[cfg(feature = "chain")]
            {
                if rpc.trim().is_empty() {
                    return Err("ant_storage_settlement_topup: gnosis_rpc required".to_string());
                }
                let max_xdai = drive::parse_max_xdai(&max_xdai).map_err(|e| e.to_string())?;
                drive::settlement_topup_xdai(h, rpc, None, max_xdai).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, max_xdai);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Like [`ant_storage_settlement_topup`], but deposits `amount_plur` more
/// (a decimal PLUR string, 1 xBZZ = 10^16 PLUR) whatever the deposit's
/// target: how a host tops up browsing credit beyond the node's default
/// deposit (Freedom's wallet UI). The same product flow and guards: the
/// chain checks run before anything is spent, and the node swaps xDAI
/// only for the xBZZ the wallet lacks. Errors on an amount that isn't a
/// positive integer. Mirrors the gateway's `POST
/// /v0/settlement/deposit?amount=`. Returns the refreshed
/// [`ant_storage_settlement_deposit`] JSON. **Submits real transactions
/// and spends real funds** and **blocks** until they confirm. Requires
/// the `chain` build feature.
///
/// `max_xdai_wei` (a decimal wei string) is the most xDAI the swap may
/// send: the `swap_input` of the [`ant_storage_settlement_deposit_amount`] (same amount) the user approved. The swap
/// is re-priced from the pool when it runs and never sends more than the cap:
/// a small upward move the quote's swap buffer absorbs still goes
/// through, a larger one (or a forged pool read, or more xBZZ to buy)
/// is refused without swapping (#305; at most the one-time swap helper
/// setup has gone out, and the error says so); get a new quote and try again.
/// `"0"` forbids a swap: the call then only deposits xBZZ the wallet
/// already holds (the apps' "add credit", which checked that first).
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc`, `amount_plur` and
/// `max_xdai_wei` must be valid NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_settlement_topup_amount(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    amount_plur: *const c_char,
    max_xdai_wei: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_settlement_topup_amount", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            let amount = parse_deposit_amount(
                "ant_storage_settlement_topup_amount",
                &cstr_to_string(amount_plur)?,
            )?;
            let max_xdai = cstr_to_string(max_xdai_wei)?;
            #[cfg(feature = "chain")]
            {
                if rpc.trim().is_empty() {
                    return Err(
                        "ant_storage_settlement_topup_amount: gnosis_rpc required".to_string()
                    );
                }
                let max_xdai = drive::parse_max_xdai(&max_xdai).map_err(|e| e.to_string())?;
                drive::settlement_topup_xdai(h, rpc, Some(amount), max_xdai)
                    .map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, amount, max_xdai);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Withdraw `amount_plur` (a decimal PLUR string, 1 xBZZ = 10^16 PLUR)
/// from this account's chequebook back to its wallet (the chequebook's
/// `withdraw(uint256)`, signed by the node key, its issuer). Never takes
/// xBZZ that backs a cheque already issued: an amount above the node's
/// available credit (`ant_swap_status`'s `available_plur`, deposited less
/// issued, bee's `availableBalance`) or above the chequebook's liquid
/// balance is refused with the most it can take now, and nothing is sent
/// while the node can't say what it has issued (its cheque ledger for
/// this chequebook isn't loaded, or lost its figures). The node stops
/// signing cheques against the amount before the transaction goes out,
/// and reads the chequebook's funds again once it confirms, so
/// `ant_swap_status`'s `available_plur` and `paying` follow at once.
/// Mirrors bee's (and the gateway's) `POST /chequebook/withdraw?amount=`.
/// Errors on an amount that isn't a positive integer. Returns the
/// refreshed [`ant_storage_settlement_deposit`] JSON, or the JSON literal
/// `null` when the withdrawal confirmed but re-reading the deposit
/// failed (not an error: the xBZZ has moved, so retrying would withdraw
/// again; re-read the deposit later). An error once the transaction may
/// have gone out (a receipt timeout, an RPC error after sending) does not
/// mean nothing moved: the transaction may still land, so the node keeps
/// the amount off `available_plur` (and `paying`) for up to 10 minutes
/// from the error (`ant_chain::chequebook_store`'s
/// `LANDED_WITHDRAWAL_TTL`), as it does on reads that don't show a
/// confirmed one yet. Re-read the deposit before retrying, or the retry
/// may withdraw twice. Only a refusal before sending, or a reverted
/// transaction, hands the amount back at once. **Submits a real
/// transaction** (it costs a little xDAI for gas) and **blocks** until it
/// confirms, so the app gates it behind explicit confirmation. Requires
/// the `chain` build feature.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` and `amount_plur` must be valid
/// NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_settlement_withdraw_amount(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    amount_plur: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_settlement_withdraw_amount", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            let amount = cstr_to_string(amount_plur)?;
            let amount = match amount.trim().parse::<u128>() {
                Ok(a) if a > 0 => a,
                _ => {
                    return Err(format!(
                        "ant_storage_settlement_withdraw_amount: amount_plur must be a positive \
                         integer, got {amount:?}"
                    ))
                }
            };
            #[cfg(feature = "chain")]
            {
                if rpc.trim().is_empty() {
                    return Err(
                        "ant_storage_settlement_withdraw_amount: gnosis_rpc required".to_string(),
                    );
                }
                drive::settlement_withdraw(h, rpc, amount).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, amount);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// This account's wallet balances as JSON `{"address","bzz_plur","bzz",
/// "xdai_wei","xdai"}` (PLUR / wei as decimal strings, `bzz`/`xdai`
/// short 4-decimal display strings): the xBZZ an
/// [`ant_storage_settlement_topup_amount`] draws on first and the xDAI
/// that pays for gas and swaps. Two light reads over `gnosis_rpc`, no
/// gateway needed; a read that fails is an error, never a zero. Requires
/// the `chain` build feature.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` must be a valid NUL-terminated
/// UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ant_wallet_balance(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_wallet_balance", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            #[cfg(feature = "chain")]
            {
                if rpc.trim().is_empty() {
                    return Err("ant_wallet_balance: gnosis_rpc required".to_string());
                }
                drive::wallet_balance(h, rpc).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Deep read-back propagation check for an uploaded `reference`.
///
/// Resolves the manifest at `reference` to its data root, enumerates the
/// file's chunk tree (fetching every interior node network-only, which
/// proves the skeleton is retrievable), then probes an evenly-spread
/// sample of up to `samples` real data **leaves** across up to `probes`
/// distinct closest BZZ peers each. All probes bypass the daemon's local
/// caches so our own store-then-push copy can't mask a failed push.
///
/// Returns JSON `{"reference","retrievable","total_chunks",
/// "leaf_chunks","intermediate_chunks","checked_chunks",
/// "retrievable_chunks","sampled_leaves","shallow_leaves",
/// "unconfirmed_leaves","unchecked_leaves","sources","error"?}`.
/// `retrievable` is true iff the data root and every interior node were
/// fetched and every sampled leaf came back from at least one peer; a
/// leaf whose read-back was starved by our own peer accounting
/// (`unconfirmed_leaves`) didn't come back, and one whose closest peers
/// were all skipped by that accounting (`unchecked_leaves`) was never
/// asked about, so either withholds `retrievable`;
/// `sources` is the minimum distinct-route count observed across sampled
/// leaves (a replication floor).
///
/// `reference` accepts a bare/`0x` 64-hex address, a `bytes://` ref, or
/// a `bzz://<ref>/<path>` URL (the root address is used; the path is
/// ignored — verification always resolves the manifest's default file).
/// `samples` is clamped to `1..=32` and `probes` to `1..=8` by the node
/// loop; pass `0` for either to use a sensible default.
///
/// # Safety
///
/// See [`ant_upload_start`]. `reference` must be a valid NUL-terminated
/// UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_verify_propagation(
    handle: *const AntHandle,
    reference: *const c_char,
    samples: u8,
    probes: u8,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_verify_propagation", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let reference = cstr_to_string(reference)?;
            let root = match parse_reference(&reference).map_err(|e| e.to_string())? {
                ParsedRef::Bytes(root) | ParsedRef::Bzz { root, .. } => root,
            };
            drive::verify_propagation(h, root, samples, probes).map_err(|e| e.to_string())
        })
    }
}

/// Callback invoked with each progress update during a streaming
/// verification (see [`ant_storage_verify_propagation_progress`]). The
/// `progress_json` pointer is a borrowed, NUL-terminated UTF-8 string of
/// the shape `{"phase":"resolving"|"enumerating"|"checking",
/// "checked"?:int,"total"?:int}` — valid only for the duration of the
/// call, so copy out anything you need to keep. `ctx` is the opaque
/// pointer passed through at call time.
pub type AntVerifyProgressCb = extern "C" fn(progress_json: *const c_char, ctx: *mut c_void);

/// Like [`ant_storage_verify_propagation`], but invokes `on_progress`
/// (with `ctx`) for each incremental progress update as the check runs,
/// then returns the same final verdict JSON. Progress is best-effort: a
/// null `on_progress` simply behaves like the non-streaming variant. The
/// callback fires on the calling thread, inline with the (blocking) call,
/// so keep it cheap.
///
/// # Safety
///
/// See [`ant_storage_verify_propagation`]. `on_progress`, if non-null,
/// must be a valid function pointer that does not unwind across the FFI
/// boundary; `ctx` is passed through opaquely and may be null.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_verify_propagation_progress(
    handle: *const AntHandle,
    reference: *const c_char,
    samples: u8,
    probes: u8,
    on_progress: Option<AntVerifyProgressCb>,
    ctx: *mut c_void,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_verify_propagation_progress", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let reference = cstr_to_string(reference)?;
            let root = match parse_reference(&reference).map_err(|e| e.to_string())? {
                ParsedRef::Bytes(root) | ParsedRef::Bzz { root, .. } => root,
            };
            // `ctx` is a bare pointer the host owns; the FFI just relays it.
            let ctx = ctx as usize;
            drive::verify_propagation_progress(h, root, samples, probes, |line: &str| {
                if let (Some(cb), Ok(c)) = (on_progress, CString::new(line)) {
                    cb(c.as_ptr(), ctx as *mut c_void);
                }
            })
            .map_err(|e| e.to_string())
        })
    }
}

/// Request cancellation of the in-flight propagation verification for this
/// handle (started by `ant_storage_verify_propagation_progress` or the
/// non-streaming variant). Cooperative: the node aborts at the next phase
/// or leaf boundary and the verify call returns a `{"cancelled":true,...}`
/// body. A no-op if nothing is being verified. Safe to call from any
/// thread while the verify call is blocked on another.
///
/// # Safety
///
/// `handle` must be a live handle from [`ant_init`] (or null, which is a
/// no-op).
#[no_mangle]
pub unsafe extern "C" fn ant_verify_cancel(handle: *const AntHandle) {
    unsafe {
        if let Some(h) = handle.as_ref() {
            h.verify_cancel.store(true, Ordering::Relaxed);
        }
    }
}

/// Account identity as a JSON object
/// `{"eth_address","overlay","peer_id","agent"}`.
///
/// # Safety
///
/// See [`ant_upload_start`].
#[no_mangle]
pub unsafe extern "C" fn ant_account_info(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_account_info", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            drive::account_info(h).map_err(|e| e.to_string())
        })
    }
}

/// Export the account's raw secp256k1 signing key as 64 hex chars, for a
/// "back up your account" flow. Treat as a secret.
///
/// # Safety
///
/// See [`ant_upload_start`].
#[no_mangle]
pub unsafe extern "C" fn ant_account_export_key(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_account_export_key", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            Ok(drive::account_export_key(h))
        })
    }
}

/// Connect a storage plan this account already owns on Gnosis by its id.
/// Reads the plan's parameters from `gnosis_rpc`, verifies the account
/// owns it, registers it for stamping, and returns the refreshed
/// [`ant_storage_status`] JSON. Requires the `chain` build feature.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` and `batch_id` must be valid
/// NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_connect_batch(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    batch_id: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_connect_batch", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            let batch = cstr_to_string(batch_id)?;
            #[cfg(feature = "chain")]
            {
                drive::storage_connect_batch(h, rpc, batch).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, batch);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Auto-discover and connect every funded storage plan this account owns
/// on Gnosis (an on-chain log scan, so it can take a while). Returns
/// `{"registered":[...ids],"status":<plan>}`. Requires the `chain`
/// build feature.
///
/// Continues the scan saved in the data dir, so after the first call
/// only the blocks since are read (#118). [`ant_storage_discover_full`]
/// reads the whole history again.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` must be a valid NUL-terminated
/// UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_discover(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_discover", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            #[cfg(feature = "chain")]
            {
                drive::storage_discover(h, rpc, false).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// [`ant_storage_discover`], but reading the account's whole xBZZ
/// transfer history again instead of continuing the saved scan, and
/// replacing it. For a user's explicit "search again" when a plan they
/// own is missing: an RPC that once answered part of the history
/// incompletely (a backend far behind the head) leaves a hole the saved
/// scan never revisits. As slow as the first scan behind a range-capped
/// RPC (minutes), so don't call it at every start. It reads through the
/// transport only, never from [`ant_set_unverified_logs_rpc`]'s
/// unverified source: the scan it replaces may be confirmed. It also reads
/// the batches another address created for this account again (#344;
/// `ant_start_gateway` finds them in the background otherwise), through
/// the transport only as well, so a batch an unverified source left out
/// is found; a background pass of that scan steps aside for it rather
/// than making this call wait. Same return value, plus
/// `"paid_scan_error":"..."` when only that second scan failed: the
/// wallet's own plans are registered and listed anyway, and the next
/// [`ant_start_gateway`] continues the scan where it stopped (even if the
/// gateway's own pass of it had completed), so a host need not retry this
/// call. Requires the `chain` build feature.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` must be a valid NUL-terminated
/// UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_discover_full(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_discover_full", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            #[cfg(feature = "chain")]
            {
                drive::storage_discover(h, rpc, true).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Deploy (or return the already-persisted) node-owned chequebook so the
/// iOS publish-setup checklist's "chequebook deployed" step can complete.
///
/// Idempotent: if this device already deployed a chequebook (persisted at
/// `<data_dir>/chequebook.json`) it's returned as-is, no redeploy —
/// though one still short of its settlement deposit is topped up from
/// spare xBZZ. Otherwise this signs an on-chain `factory.deploySimpleSwap`
/// (issuer = node EOA), checks the new chequebook on-chain
/// (factory-registered, `issuer()` is the node EOA; a check that says no
/// fails the call with nothing persisted or funded; one that still can't
/// be read after a few retries fails the call with the association
/// persisted but unfunded, so the next call re-checks that chequebook
/// instead of deploying another),
/// persists the association, funds it with the settlement deposit for the
/// account's storage plan so its cheques are actually backed, and
/// returns the new address. These are on-chain transactions: they spend
/// gas plus the deposit and **block** until confirmed. Light-mode
/// (`chain`-feature) builds only.
///
/// Returns a heap C string `{"chequebookAddress":"0x<40hex>"}` on success
/// (free with [`ant_free_string`]), or `NULL` with an error written to
/// `out_err`. A running in-process gateway picks the chequebook up at
/// once: `/chequebook/address` and `/wallet` report it with no gateway
/// restart. One the on-chain checks disqualify is cleared from them (and
/// the call returns `NULL` with the reason).
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` must be a valid NUL-terminated
/// UTF-8 string. `out_err`, if non-null, must point to a writable
/// `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_deploy_chequebook(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_deploy_chequebook", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            #[cfg(feature = "chain")]
            {
                if rpc.trim().is_empty() {
                    return Err("ant_deploy_chequebook: gnosis_rpc required".to_string());
                }
                drive::deploy_chequebook(h, rpc).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc);
                Err("ant_deploy_chequebook: built without the `chain` feature".to_string())
            }
        })
    }
}

/// Price a storage plan: returns a JSON object with the plan cost
/// (`total_cost_plur` / `total_cost_bzz`), the one-time settlement
/// deposit the account's chequebook still needs to reach the target for
/// a `depth` plan (`settlement_deposit_plur` / `settlement_deposit_bzz`,
/// zero once it is funded that far), the account's xBZZ / xDAI balances, and whether they cover
/// the lot — the "payment information" the Get Started flow shows before
/// activating. The all-in figures (`needed_bzz`, `xdai_required`,
/// `xdai_to_send`, `sufficient_funds`) include the deposit, because
/// activating a plan is also what deploys and funds the chequebook.
/// `swap_input` (wei) is what the xDAI->xBZZ swap sends at this price:
/// pass it back as [`ant_storage_buy_xdai`]'s `max_xdai_wei`. No
/// transaction is sent. Requires the `chain` build feature.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` must be a valid NUL-terminated
/// UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_quote(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    depth: u8,
    days: u64,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_quote", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            #[cfg(feature = "chain")]
            {
                drive::storage_quote(h, rpc, depth, days).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, depth, days);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Remaining lifetime of the connected storage plan as JSON
/// `{enabled,remaining_seconds,expires_unix}`: reads the batch's on-chain
/// remaining balance and the current postage price and converts to time.
/// `enabled=false` (with zeroed fields) when no plan is connected.
/// Requires the `chain` build feature. One light RPC round-trip — meant for
/// an explicit refresh, not every status poll.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` must be a valid NUL-terminated
/// UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_validity(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_validity", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            #[cfg(feature = "chain")]
            {
                drive::storage_validity(h, rpc).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Price a top-up (lifetime extension) of the *connected* storage plan:
/// what extending it by `days` costs at the current postage price, and
/// whether the account's funds cover it. Same JSON shape as
/// [`ant_storage_quote`] (`depth` is the connected plan's depth). Errors
/// when no plan is connected. No transaction is sent. Requires the
/// `chain` build feature.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` must be a valid NUL-terminated
/// UTF-8 string.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_topup_quote(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    days: u64,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_topup_quote", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            #[cfg(feature = "chain")]
            {
                drive::storage_topup_quote(h, rpc, days).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, days);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Top up (extend the lifetime of) the connected storage plan, funding
/// **only with xDAI**: the node swaps the xBZZ shortfall on-chain if
/// needed, then runs `approve` + `PostageStamp.topUp`. `amount_per_chunk`
/// is the value returned by [`ant_storage_topup_quote`] (so the charge
/// matches the quote the user approved). Returns the refreshed
/// [`ant_storage_validity`] JSON (the new expiry). Submits real
/// transactions and spends real funds. Requires the `chain` build
/// feature.
///
/// `max_xdai_wei` (a decimal wei string) is the most xDAI the swap may
/// send: the `swap_input` of the [`ant_storage_topup_quote`] the user approved. The swap
/// is re-priced from the pool when it runs and never sends more than the cap:
/// a small upward move the quote's swap buffer absorbs still goes
/// through, a larger one (or a forged pool read, or more xBZZ to buy)
/// is refused without swapping (#305; at most the one-time swap helper
/// setup has gone out, and the error says so); get a new quote and try again.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc`, `amount_per_chunk` and
/// `max_xdai_wei` must be valid NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_topup_xdai(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    amount_per_chunk: *const c_char,
    max_xdai_wei: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_topup_xdai", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            let amount = cstr_to_string(amount_per_chunk)?;
            let max_xdai = cstr_to_string(max_xdai_wei)?;
            #[cfg(feature = "chain")]
            {
                drive::storage_topup_xdai(h, rpc, amount, max_xdai).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, amount, max_xdai);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Buy and activate a storage plan on Gnosis (`approve` + `createBatch`,
/// then register it so uploads can stamp against it). `amount_per_chunk`
/// is the value returned by [`ant_storage_quote`] (so the charge matches
/// the quote the user approved); `immutable` is 0 or 1. Returns the
/// refreshed [`ant_storage_status`] JSON. Submits real transactions and
/// spends real funds. Requires the `chain` build feature.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc` and `amount_per_chunk` must be
/// valid NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_buy(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    depth: u8,
    amount_per_chunk: *const c_char,
    immutable: c_int,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_buy", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            let amount = cstr_to_string(amount_per_chunk)?;
            let imm = immutable != 0;
            #[cfg(feature = "chain")]
            {
                drive::storage_buy(h, rpc, depth, amount, imm).map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, depth, amount, imm);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Buy and activate a storage plan funding **only with xDAI**: the node
/// swaps the xBZZ shortfall on-chain (deploying a tiny stateless swap
/// helper the first time), then runs the same `approve` + `createBatch`
/// flow as [`ant_storage_buy`]. `amount_per_chunk` is the value returned
/// by [`ant_storage_quote`]; `immutable` is 0 or 1. Returns the refreshed
/// [`ant_storage_status`] JSON. Submits real transactions and spends real
/// funds. Requires the `chain` build feature.
///
/// `max_xdai_wei` (a decimal wei string) is the most xDAI the swap may
/// send: the `swap_input` of the [`ant_storage_quote`] the user approved. The swap
/// is re-priced from the pool when it runs and never sends more than the cap:
/// a small upward move the quote's swap buffer absorbs still goes
/// through, a larger one (or a forged pool read, or more xBZZ to buy)
/// is refused without swapping (#305; at most the one-time swap helper
/// setup has gone out, and the error says so); get a new quote and try again.
///
/// # Safety
///
/// See [`ant_upload_start`]. `gnosis_rpc`, `amount_per_chunk` and
/// `max_xdai_wei` must be valid NUL-terminated UTF-8 strings.
#[no_mangle]
pub unsafe extern "C" fn ant_storage_buy_xdai(
    handle: *const AntHandle,
    gnosis_rpc: *const c_char,
    depth: u8,
    amount_per_chunk: *const c_char,
    immutable: c_int,
    max_xdai_wei: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_storage_buy_xdai", || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let rpc = cstr_to_string(gnosis_rpc)?;
            let amount = cstr_to_string(amount_per_chunk)?;
            let imm = immutable != 0;
            let max_xdai = cstr_to_string(max_xdai_wei)?;
            #[cfg(feature = "chain")]
            {
                drive::storage_buy_xdai(h, rpc, depth, amount, imm, max_xdai)
                    .map_err(|e| e.to_string())
            }
            #[cfg(not(feature = "chain"))]
            {
                let _ = (h, rpc, depth, amount, imm, max_xdai);
                Err(
                    "this build has no chain support (rebuild ant-ffi with --features chain)"
                        .to_string(),
                )
            }
        })
    }
}

/// Shared body for the single-job upload commands (status / pause /
/// resume / cancel), which all take a job id and return job JSON.
unsafe fn upload_job_call(
    handle: *const AntHandle,
    job_id: *const c_char,
    out_err: *mut *mut c_char,
    kind: drive::JobCommand,
    name: &'static str,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, name, || {
            let h = handle.as_ref().ok_or_else(null_handle)?;
            let job_id = cstr_to_string(job_id)?;
            drive::upload_job_command(h, job_id, kind).map_err(|e| e.to_string())
        })
    }
}

/// Run `f`, trap panics, and marshal its `Result<String, String>` into
/// an owned C string / `out_err` pair the Swift side can consume.
unsafe fn run_string_call<F>(out_err: *mut *mut c_char, name: &str, f: F) -> *mut c_char
where
    F: FnOnce() -> Result<String, String>,
{
    unsafe {
        clear_out_err(out_err);
        match catch_unwind(AssertUnwindSafe(f)) {
            Ok(Ok(s)) => {
                if let Ok(cs) = CString::new(s.replace('\0', "?")) {
                    cs.into_raw()
                } else {
                    write_out_err(out_err, "response contained a NUL byte");
                    std::ptr::null_mut()
                }
            }
            Ok(Err(msg)) => {
                write_out_err(out_err, &msg);
                std::ptr::null_mut()
            }
            Err(_) => {
                write_out_err(out_err, &format!("panic in {name}"));
                std::ptr::null_mut()
            }
        }
    }
}

fn null_handle() -> String {
    "null handle".to_string()
}

unsafe fn cstr_to_string(ptr: *const c_char) -> Result<String, String> {
    unsafe {
        cstr_to_str(ptr)
            .map(str::to_string)
            .map_err(|e| e.to_string())
    }
}

/// Like [`cstr_to_string`] but a null pointer (or empty string) maps to
/// `None` rather than an error — used for the optional upload metadata
/// args the Swift side leaves unset.
unsafe fn cstr_to_opt_string(ptr: *const c_char) -> Result<Option<String>, String> {
    if ptr.is_null() {
        return Ok(None);
    }
    let s = unsafe { cstr_to_str(ptr).map_err(|e| e.to_string())? };
    Ok(if s.is_empty() {
        None
    } else {
        Some(s.to_string())
    })
}

// ---------------------------------------------------------------------------
// Memory management
// ---------------------------------------------------------------------------

/// Free a buffer returned by [`ant_download`]. `len` must be the value
/// the function wrote into `*out_len`; passing a different length is
/// undefined behaviour (we allocate with that exact length).
///
/// # Safety
///
/// See above. Calling with a null pointer is a no-op.
#[no_mangle]
pub unsafe extern "C" fn ant_free_buffer(ptr: *mut u8, len: usize) {
    unsafe {
        if ptr.is_null() || len == 0 {
            return;
        }
        let slice = std::slice::from_raw_parts_mut(ptr, len);
        drop(Box::from_raw(std::ptr::from_mut::<[u8]>(slice)));
    }
}

/// Free a NUL-terminated string written by the FFI into an `out_err`
/// out-parameter.
///
/// # Safety
///
/// `ptr` must have come from this crate. Null is a no-op.
#[no_mangle]
pub unsafe extern "C" fn ant_free_string(ptr: *mut c_char) {
    unsafe {
        if ptr.is_null() {
            return;
        }
        drop(CString::from_raw(ptr));
    }
}

/// Shut the embedded node down. Stops the Tokio runtime and frees the
/// handle. After this returns, `handle` must not be used again.
///
/// Blocks until the node's tasks have stopped (bounded by
/// [`SHUTDOWN_GRACE`]), so call it off the host's main thread. It has to
/// block: a restore does `ant_shutdown(A)` then `ant_init(B)` over the
/// same data dir, and a task of A's still running after this returns
/// (an upload checkpoint or postage persist is a `create_dir_all`, a
/// write and a rename) would recreate A's canonical files *after*
/// `ant_init(B)` parked them — attributing A's state to B, or leaving
/// both copies for the next switch to abort on in
/// `move_account_entries`.
///
/// A host chain transport ([`ant_set_chain_transport`]) is cleared and
/// drained first, so no callback is running — and none can start — once
/// this returns, and the host may free its `host_ctx`.
///
/// # Safety
///
/// `handle` must have come from [`ant_init`]. Null is a no-op.
#[no_mangle]
pub unsafe extern "C" fn ant_shutdown(handle: *mut AntHandle) {
    unsafe {
        if handle.is_null() {
            return;
        }
        shutdown_handle(Box::from_raw(handle));
    }
}

/// The one shutdown sequence behind [`ant_shutdown`] and the JNI
/// `nativeShutdown`. It joins the runtime (bounded by
/// [`SHUTDOWN_GRACE`]) rather than returning while tasks still run, so
/// everything dropped with the node loop — the peerstore's final flush
/// of `peers.json`, upload checkpoints — lands before a host can
/// re-init a node over the same data dir.
pub(crate) fn shutdown_handle(handle: Box<AntHandle>) {
    // Drain the host chain transport first: `ant.h` lets the host
    // free `host_ctx` once `ant_shutdown` returns, and
    // `shutdown_timeout` below leaks (rather than joins) a blocking
    // thread that outruns the grace — so clear the slot and wait for
    // any in-flight callback here, where the wait is unconditional.
    #[cfg(feature = "chain")]
    handle.chain_transport.set(None, std::ptr::null_mut());
    // Cancels every spawned task (including the node loop) at its
    // next await point and joins the worker / blocking threads. The
    // timeout keeps a task wedged in a syscall (a dial holding a
    // socket open) from hanging the host for good; it leaks the
    // thread rather than the wait.
    handle.runtime.shutdown_timeout(SHUTDOWN_GRACE);
    // The node's rediscovery status is process-wide: a later `ant_init`
    // for the same account without an RPC would otherwise serve this
    // node's `scanning`/`retrying` in `/health.walletScan` for good.
    // After the runtime stopped, so no task of this node updates it again.
    #[cfg(feature = "chain")]
    ant_chain::discover::wallet_scan_forget(&handle.eth);
}

// ---------------------------------------------------------------------------
// AntStream publisher throughput benchmark (issue #67 stage 1)
// ---------------------------------------------------------------------------

/// How long [`ant_bench_stop`] waits for a cancelled run to settle
/// before returning the report anyway. An in-flight `POST /bzz` is
/// bounded by the bench's own 60 s publish deadline, so a run that
/// hasn't finished by then is not going to.
const BENCH_STOP_GRACE: Duration = Duration::from_secs(65);

/// Poll interval while waiting for a cancelled run to settle.
const BENCH_STOP_POLL: Duration = Duration::from_millis(50);

/// Start an `AntStream` publisher throughput benchmark on this node.
///
/// `config_json` is a [`bench::BenchConfig`] document; only `label` is
/// required. With a `batch_id` the run publishes real segments through
/// `POST /bzz` on `gateway` (start it first with
/// [`ant_start_gateway`]); without one it measures the local
/// chunk + stamp pipeline only, which needs no network and no batch.
///
/// Returns immediately — the run drives itself on the node's runtime.
/// Poll it with [`ant_bench_progress`] and finish it with
/// [`ant_bench_stop`]. Only one run at a time per handle: a second
/// start while one is live fails rather than silently measuring two
/// publishers competing for the same uplink.
///
/// Returns `true` on success, `false` with an allocated message in
/// `out_err` (free with [`ant_free_string`]) otherwise.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `config_json` must be a NUL-terminated UTF-8
/// string. `out_err`, if non-null, must point at a writable
/// `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_bench_start(
    handle: *const AntHandle,
    config_json: *const c_char,
    out_err: *mut *mut c_char,
) -> bool {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, "ant_bench_start: null handle");
            return false;
        };
        let config = match cstr_to_str(config_json)
            .map_err(|e| e.to_string())
            .and_then(|raw| {
                serde_json::from_str::<bench::BenchConfig>(raw)
                    .map_err(|e| format!("ant_bench_start: invalid config: {e}"))
            }) {
            Ok(c) => c,
            Err(msg) => {
                write_out_err(out_err, &msg);
                return false;
            }
        };

        // Hold the slot across check → start → store, so two concurrent
        // starts can't both pass the "already running" check.
        let mut slot = handle
            .bench
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.as_ref().is_some_and(|run| !run.is_finished()) {
            write_out_err(
                out_err,
                "ant_bench_start: a benchmark is already running on this node",
            );
            return false;
        }
        match bench::start(
            handle.runtime.handle(),
            config,
            handle.signing_secret,
            Some(handle.status_rx.clone()),
        ) {
            Ok(run) => {
                *slot = Some(run);
                true
            }
            Err(e) => {
                write_out_err(out_err, &format!("ant_bench_start: {e}"));
                false
            }
        }
    }
}

/// Live progress of the run started by [`ant_bench_start`], as an
/// allocated [`bench::BenchSnapshot`] JSON string (free with
/// [`ant_free_string`]). Non-blocking. Returns null with an error when
/// no run has been started on this handle.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `out_err`, if non-null, must point at a
/// writable `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_bench_progress(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_bench_progress", || {
            let handle = handle.as_ref().ok_or_else(null_handle)?;
            let run = handle
                .bench
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .ok_or_else(|| "no benchmark has been started on this node".to_string())?;
            serde_json::to_string(&run.snapshot()).map_err(|e| format!("serialize snapshot: {e}"))
        })
    }
}

/// Stop the run and return its final [`bench::BenchReport`] as an
/// allocated JSON string (free with [`ant_free_string`]).
///
/// **Blocking**: the cancel is cooperative, so this waits (up to ~65 s,
/// the bench's own per-segment publish deadline) for the in-flight
/// segments to land — a truncated tail would understate the sustained
/// figure the report exists to state. Call it off the UI thread.
///
/// Safe to call on an already-finished run: it returns the same report.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `out_err`, if non-null, must point at a
/// writable `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_bench_stop(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_bench_stop", || {
            let handle = handle.as_ref().ok_or_else(null_handle)?;
            let run = handle
                .bench
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .ok_or_else(|| "no benchmark has been started on this node".to_string())?;
            run.cancel();
            let deadline = Instant::now() + BENCH_STOP_GRACE;
            while !run.is_finished() && Instant::now() < deadline {
                std::thread::sleep(BENCH_STOP_POLL);
            }
            let report = run.report();
            // Only release the slot once the loop is actually done —
            // otherwise the next `ant_bench_start` would run against a
            // node that is still uploading the previous run's tail. And
            // only if the slot still holds *this* run: while we waited,
            // the run could have settled and a concurrent
            // `ant_bench_start` legitimately installed a new one, which
            // clearing the slot would orphan (and let a third start run
            // two publishers on one uplink).
            if run.is_finished() {
                let mut slot = handle
                    .bench
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if slot.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, &run)) {
                    *slot = None;
                }
            }
            serde_json::to_string(&report).map_err(|e| format!("serialize report: {e}"))
        })
    }
}

// ---------------------------------------------------------------------------
// AntStream live publisher (issue #67 stage 2)
// ---------------------------------------------------------------------------

/// How long [`ant_publisher_stop`] waits for a cancelled broadcast to
/// settle before returning the report anyway.
///
/// Stopping publishes what is already captured, then the closing
/// window and the recording, each an upload plus a feed update. With
/// every upload timing out the segment drain alone is at worst *three*
/// rounds of the publisher's 60 s per-request deadline — the in-flight
/// window, a segment the pump had already popped behind it, then the
/// backlog (capped at `max_backlog`, so at most one further round) —
/// a feed-head read that had not answered yet (issue #173) can hold the
/// playlists behind it for one more (a stop gives up on the head after
/// that one read; a resumed run, finalizing, keeps retrying it for up to
/// a minute after the stop, a read in flight then included, so a cold
/// head doesn't leave the broadcast unrecorded and the closing window
/// and recording still get ~70 s of the grace), and the closing window
/// and recording add up to four
/// more (an upload and a feed update each), and the closing catalog entry
/// (with stream info, issue #220) one or two more after them, so a slow or
/// wedged uplink can outlive
/// this grace by minutes. That is deliberate: a drain that slow means
/// the tail is lost regardless, so the call returns at ~130 s with an
/// honest report and the loop finishes in the background and releases
/// its slot.
///
/// The report's `feed_index` is where the next broadcast on the channel
/// starts (it reads the feed head there, or a host passes it as
/// `start_index`; `null` if the run never read its head, see
/// [`publisher::PublisherReport::feed_index`]), so a closing window or recording landing in the
/// background must not take it: an early return seals the run's
/// feed ([`publisher::LiveRun::seal_feed`]) first, waits out an update
/// already on the wire ([`PUBLISHER_SEAL_GRACE`]), and only then reads
/// the report. Whatever the background loop still uploads after that
/// gets no feed update (the recording keeps its reference, but the
/// closing window or the live window before it stays the feed's head),
/// and no catalog update either: the next broadcast reads the catalog
/// feed's head and writes after it.
const PUBLISHER_STOP_GRACE: Duration = Duration::from_secs(130);

/// How long [`ant_publisher_stop`] waits, past [`PUBLISHER_STOP_GRACE`],
/// for a feed update that was already on the wire when it sealed the
/// feed: a little over the publisher's per-request deadline, which
/// bounds that update.
const PUBLISHER_SEAL_GRACE: Duration =
    Duration::from_secs(publisher::PUBLISH_TIMEOUT.as_secs() + 5);

/// Poll interval while waiting for a cancelled broadcast to settle.
const PUBLISHER_STOP_POLL: Duration = Duration::from_millis(50);

/// The 32-byte feed topic a text topic names, as 64 lowercase hex:
/// `keccak256(utf8(text))`, bee-js `Topic.fromString`, the way a Solar
/// Punk catalog entry's `topic` is read (see
/// [`publisher::topic_from_string`]). `text` is hashed exactly as given.
/// Lets a host that keeps a text topic create the channel's feed manifest
/// (`POST /feeds/{owner}/{topic}`) before going live. Needs no node.
///
/// Returns an allocated string (free with [`ant_free_string`]); null with
/// a message in `*out_err` when `text` is null or not UTF-8.
///
/// # Safety
///
/// * `text` must be a valid NUL-terminated string.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_topic_from_string(
    text: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_topic_from_string", || {
            let text = cstr_to_str(text).map_err(|e| e.to_string())?;
            Ok(hex::encode(publisher::topic_from_string(text)))
        })
    }
}

/// The single-owner-chunk identifier, 64 lowercase hex, of the ladder
/// time marker for the channel whose feed topic is `topic_hex` (64 hex,
/// `0x` optional) and the marker period `period`
/// (`unix_ms / 10 000`), as a broadcast started with `"ladder": true`
/// writes it (issue #174): `keccak256("ladder-marker" ‖ group topic ‖
/// period_be8)`, the group being [`publisher::ladder_group_text`] of the
/// topic. A viewer reads `GET /soc/{owner}/{it}`, a small JSON naming the
/// feed's newest index, and starts its feed read there
/// (`GET /feeds/{owner}/{topic}?after=<index>`). Needs no node.
///
/// Returns an allocated string (free with [`ant_free_string`]); null with
/// a message in `*out_err` when `topic_hex` is null or not 32 bytes of hex.
///
/// # Safety
///
/// * `topic_hex` must be a valid NUL-terminated string.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_ladder_marker_id(
    topic_hex: *const c_char,
    period: u64,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_ladder_marker_id", || {
            let text = cstr_to_str(topic_hex).map_err(|e| e.to_string())?;
            let raw = text.trim().trim_start_matches("0x");
            let topic = hex::decode(raw)
                .ok()
                .and_then(|b| <[u8; 32]>::try_from(b.as_slice()).ok())
                .ok_or_else(|| format!("topic must be 32 bytes of hex, got {raw:?}"))?;
            let group = publisher::topic_from_string(&publisher::ladder_group_text(&topic));
            Ok(hex::encode(publisher::ladder_marker_identifier(
                &group, period,
            )))
        })
    }
}

/// How long a broadcast fits on the storage plan, checked before going
/// live (issue #176). `config_json` is the [`publisher::PublisherConfig`]
/// the broadcast would start with (only its `batch_id`, `format`,
/// `bitrate_kbps`, `segment_ms` and `ladder` matter here; `bitrate_kbps`
/// counts everything a segment carries, so a host adds its audio rate; a
/// `segment_ms` or `bitrate_kbps` past what [`ant_publisher_start`]
/// accepts is estimated at that bound);
/// `plan_json` is the plan as [`ant_storage_status`] reports it (its
/// `enabled`, `batch_id`, `immutable`, `worst_case_remaining_chunks`,
/// `usable` and `propagating` are read; pass `usable` through, since a
/// missing one reads as `true` and the estimate's `usable` would then
/// always be `true`).
///
/// Returns a [`publisher::CapacityEstimate`] JSON object,
/// `{"batch_id","immutable","usable","chunks_per_minute","chunks_left",
/// "minutes_left","low"}`: the chunks a minute of the broadcast stamps
/// (segments, the playlist and feed update after each, ladder markers,
/// the recording's share), the room left counting the batch's **fullest
/// bucket**, the whole minutes that fit, and `low` under
/// [`publisher::LOW_CAPACITY_MINUTES`]. An immutable batch refuses the
/// broadcast's uploads once `minutes_left` runs out; a mutable one
/// (`immutable: false`) overwrites its oldest chunks instead, so a host
/// warns about it whatever its room. Needs no node.
///
/// Returns an allocated string (free with [`ant_free_string`]); null with
/// a message in `*out_err` when either document doesn't parse, the plan
/// is not connected, or the plan's batch is not the config's.
///
/// # Safety
///
/// * `config_json` and `plan_json` must be valid NUL-terminated strings.
/// * `out_err` must point at a writable `*mut c_char` slot, or be null.
#[no_mangle]
pub unsafe extern "C" fn ant_publisher_capacity(
    config_json: *const c_char,
    plan_json: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_publisher_capacity", || {
            let config = cstr_to_str(config_json).map_err(|e| e.to_string())?;
            let plan = cstr_to_str(plan_json).map_err(|e| e.to_string())?;
            let config: publisher::PublisherConfig =
                serde_json::from_str(config).map_err(|e| format!("config_json: {e}"))?;
            let plan: ant_control::PostageStatusView =
                serde_json::from_str(plan).map_err(|e| format!("plan_json: {e}"))?;
            let estimate =
                publisher::estimate_capacity(&config, &plan).map_err(|e| e.to_string())?;
            serde_json::to_string(&estimate).map_err(|e| e.to_string())
        })
    }
}

/// Start a live broadcast from this node.
///
/// `config_json` is a [`publisher::PublisherConfig`] document; `channel`
/// and `batch_id` are required (a broadcast needs a name and a storage
/// plan). Segments come from the host's capture pipeline through
/// [`ant_publisher_push_segment`]; per segment the publisher uploads the
/// segment, rebuilds the HLS playlist (each segment carrying its
/// `#EXT-X-PROGRAM-DATE-TIME`), uploads it, and publishes it as a
/// sequence-feed update with `POST /soc` — all against `gateway`, which
/// must already be listening (see [`ant_start_gateway`]). The `format`
/// field picks the shape ([`publisher::StreamFormat`]): `"bzz"`, the
/// default, uploads with `POST /bzz`, lists `/bzz/<ref>/<name>` paths and
/// writes v1 updates, so viewers play `/bzz/<channel>/stream.m3u8` (no
/// viewer in this repository reads it any more, #217); `"solar-punk"`
/// uploads with `POST /bytes`, lists bare references and writes v2
/// updates wrapping the playlist itself, so `GET /feeds/{owner}/{topic}`
/// returns the playlist (what Solar Punk's viewers, the web player and
/// both `AntStream` apps read, and what the apps publish). The topic is
/// text (`topic_text`, hashed like bee-js `Topic.fromString`) or raw hex
/// (`topic`), and with neither it is the channel's stable text topic
/// `antstream/<channel>`; see [`publisher::PublisherConfig`].
///
/// `ladder: true` also publishes the channel as a one-rung ladder (issue
/// #174): a ladder time marker every ten seconds (at
/// [`ant_ladder_marker_id`], naming the newest feed index) and, under
/// `"solar-punk"` with a topic text a URI can carry, a master playlist
/// with a measured `BANDWIDTH` on the group's feed, so a viewer joins in
/// two round trips; see [`publisher::PublisherConfig::ladder`].
///
/// A broadcast continues the feed its topic already holds (issue #173):
/// before its first update it reads the feed head once and writes after
/// it, numbers its media after the head playlist's (one
/// `#EXT-X-DISCONTINUITY` at the seam, so the media sequence only ever
/// increases) and opens its recording with the head playlist's entries.
/// Only a feed nothing was written to starts at index 0; a head read
/// that fails, or whose next slot isn't confirmed empty, holds every
/// playlist and feed update until a retry answers. Confirming a miss
/// takes more than two peers, so on a node with at most two (a brand-new
/// channel included) no playlist goes up until it has three or more.
/// `start_index` overrides all of that with an exact index; see
/// [`publisher::PublisherConfig::start_index`].
///
/// `recovery_path` keeps a recovery entry for the broadcast (issue #175),
/// written ahead of every feed update and removed once the recording is
/// the feed's head (and, with `info`, the closing `vod` catalog entry has
/// landed; kept for that entry alone, it is marked `"recorded": true`
/// as soon as the recording lands, and ending it writes that entry
/// unless an announcement or a later broadcast is the catalog's head by
/// then); after a kill or crash, starting with `resume: true`
/// and the same path carries the same broadcast on in the same feed (or,
/// stopped straight away, finalizes it into its recording). A resume is
/// refused at start for another account's, topic's or format's entry,
/// and ends by itself with nothing written when the feed's head shows the
/// channel moved on since. See [`publisher::PublisherConfig::recovery_path`]
/// and [`publisher::PublisherConfig::resume`].
///
/// An interruption pauses the broadcast rather than ending it (issue
/// #172; [`ant_publisher_pause`] / [`ant_publisher_resume`]). It ends on
/// [`ant_publisher_stop`] or, with `reap_ms` set, by itself once that
/// long passes with no media reaching the playlist; progress then
/// reports `reaped` and the host calls the stop for the report. Not
/// while paused: a window that runs out during an outage ends the
/// broadcast at [`ant_publisher_resume`] instead, so the closing
/// playlist and the recording go up over the returned connection.
///
/// Returns immediately — the loop drives itself on the node's runtime.
/// Poll it with [`ant_publisher_progress`] and finish it with
/// [`ant_publisher_stop`]. Only one broadcast at a time per handle, and
/// none while [`ant_stream_catalog_publish`] is writing.
///
/// Returns `true` on success, `false` with an allocated message in
/// `out_err` (free with [`ant_free_string`]) otherwise.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `config_json` must be a NUL-terminated UTF-8
/// string. `out_err`, if non-null, must point at a writable
/// `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_publisher_start(
    handle: *const AntHandle,
    config_json: *const c_char,
    out_err: *mut *mut c_char,
) -> bool {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, "ant_publisher_start: null handle");
            return false;
        };
        let config = match cstr_to_str(config_json)
            .map_err(|e| e.to_string())
            .and_then(|raw| {
                serde_json::from_str::<publisher::PublisherConfig>(raw)
                    .map_err(|e| format!("ant_publisher_start: invalid config: {e}"))
            }) {
            Ok(c) => c,
            Err(msg) => {
                write_out_err(out_err, &msg);
                return false;
            }
        };

        // Hold the slot across check → start → store, so two concurrent
        // starts can't both pass the "already broadcasting" check.
        let mut slot = handle
            .publisher
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.as_ref().is_some_and(|run| !run.is_finished()) {
            write_out_err(
                out_err,
                "ant_publisher_start: this node is already broadcasting",
            );
            return false;
        }
        // Its catalog writer would read the same catalog head as the
        // announcement still on the wire and take the same index.
        if handle.announcing.load(Ordering::SeqCst) {
            write_out_err(
                out_err,
                "ant_publisher_start: an announcement is still being written to the \
                 catalog; go live once it is done",
            );
            return false;
        }
        match publisher::start(
            handle.runtime.handle(),
            config,
            handle.signing_secret,
            handle.eth,
            Some(handle.status_rx.clone()),
        ) {
            Ok(run) => {
                *slot = Some(run);
                true
            }
            Err(e) => {
                write_out_err(out_err, &format!("ant_publisher_start: {e}"));
                false
            }
        }
    }
}

/// Hand one finished capture segment to the running broadcast.
///
/// `is_init` marks the fMP4 *initialization* segment (`ftyp` + `moov`),
/// which every following media segment needs to be playable; push a
/// fresh one whenever the writer restarts (camera flip, interruption
/// recovery, bitrate downshift) and set `discontinuity` on the first
/// media segment after it. `duration_ms` is the segment's real duration
/// (ignored for the initialization segment): it is the `#EXTINF`, and
/// the step from this segment's `#EXT-X-PROGRAM-DATE-TIME` to the next
/// one's. Every media segment is dated once, at this call, from one
/// anchor taken off the wall clock at the first media segment (less its
/// duration) and re-taken at each writer restart, never moving
/// backwards — so a host that rounds or nominalises `duration_ms`
/// drifts the broadcast's dates by that error every segment.
///
/// **Call order is the broadcast order.** Segments are numbered as these
/// calls arrive, and that number fixes both the playlist order and which
/// `#EXT-X-MAP` a media segment is listed under — so the caller must
/// push in capture order, from one thread or an ordered queue. Getting
/// it wrong around a writer restart lists the old writer's last segment
/// under the new writer's map, which no player can decode.
///
/// **Never blocks**: a capture pipeline stalled on the uplink drops
/// frames. When the publisher is already a window behind, the oldest
/// pending segment is dropped instead — the live-edge discipline the
/// return value reports.
///
/// Returns:
///
/// * `0` — queued.
/// * `1` — queued, and the oldest pending segment was dropped to stay at
///   the live edge (the playlist lists it as an `#EXT-X-GAP` entry).
/// * `2` — refused: the broadcast is stopping (by the host's
///   [`ant_publisher_stop`], or by itself once `reap_ms` passed with no
///   media).
/// * `3` — withheld, not uploaded: the broadcast is paused
///   ([`ant_publisher_pause`]). Media only; an initialization segment is
///   queued until [`ant_publisher_resume`].
/// * `-1` — error, with an allocated message in `out_err` (free with
///   [`ant_free_string`]).
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `data` must point at `len` readable bytes for
/// the duration of the call (the publisher copies them). `out_err`, if
/// non-null, must point at a writable `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_publisher_push_segment(
    handle: *const AntHandle,
    is_init: bool,
    data: *const u8,
    len: usize,
    duration_ms: u32,
    discontinuity: bool,
    out_err: *mut *mut c_char,
) -> i32 {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, "ant_publisher_push_segment: null handle");
            return -1;
        };
        if data.is_null() || len == 0 {
            write_out_err(out_err, "ant_publisher_push_segment: empty segment");
            return -1;
        }
        let run = handle
            .publisher
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let Some(run) = run else {
            write_out_err(
                out_err,
                "ant_publisher_push_segment: this node is not broadcasting",
            );
            return -1;
        };
        let payload = std::slice::from_raw_parts(data, len).to_vec();
        let kind = if is_init {
            publisher::SegmentKind::Init
        } else {
            publisher::SegmentKind::Media
        };
        match run.push(kind, payload, duration_ms, discontinuity) {
            publisher::PushOutcome::Queued => 0,
            publisher::PushOutcome::QueuedDroppingOldest => 1,
            publisher::PushOutcome::Closed => 2,
            publisher::PushOutcome::Withheld => 3,
        }
    }
}

/// The device lost its connection mid-broadcast (issue #172): pause the
/// running broadcast instead of letting it end or fill with failures.
/// Call it alongside [`ant_suspend`] when the network goes. The
/// broadcast goes silent: media segments pushed while paused are
/// withheld (`ant_publisher_push_segment` returns `3`), initialization
/// segments wait for [`ant_publisher_resume`], and the live playlist
/// simply stops advancing — nothing is closed and no `#EXT-X-ENDLIST`
/// is written. Non-blocking and idempotent.
///
/// Returns `0`, or `-1` with an allocated message in `out_err` (free
/// with [`ant_free_string`]) when no broadcast is running.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `out_err`, if non-null, must point at a
/// writable `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_publisher_pause(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> i32 {
    unsafe {
        publisher_call(
            handle,
            out_err,
            "ant_publisher_pause",
            publisher::LiveRun::pause,
        )
    }
}

/// The connection is back: the paused broadcast carries on in the same
/// feed and the same recording, its next media segment behind one
/// `#EXT-X-DISCONTINUITY` and dated from the wall clock again. The first
/// return after the last listed segment also restarts the reap window
/// (`reap_ms` in the start config), so a return late in an outage still
/// gets the whole window to deliver its first segment; a return after
/// the window already ran out during the outage ends the broadcast
/// instead (progress then reports `reaped`). Call it after
/// [`ant_resume`] / [`ant_wake`] when the network returns, and on a
/// return to the foreground; harmless without a prior pause.
/// Non-blocking and idempotent.
///
/// Return values and safety: as [`ant_publisher_pause`].
///
/// # Safety
///
/// See [`ant_publisher_pause`].
#[no_mangle]
pub unsafe extern "C" fn ant_publisher_resume(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> i32 {
    unsafe {
        publisher_call(
            handle,
            out_err,
            "ant_publisher_resume",
            publisher::LiveRun::resume,
        )
    }
}

/// Run `f` on the running broadcast: `0`, or `-1` with an error.
unsafe fn publisher_call(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
    name: &str,
    f: impl FnOnce(&publisher::LiveRun),
) -> i32 {
    unsafe {
        clear_out_err(out_err);
        let Some(handle) = handle.as_ref() else {
            write_out_err(out_err, &format!("{name}: null handle"));
            return -1;
        };
        let run = handle
            .publisher
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let Some(run) = run else {
            write_out_err(out_err, &format!("{name}: this node is not broadcasting"));
            return -1;
        };
        if catch_unwind(AssertUnwindSafe(|| f(&run))).is_ok() {
            0
        } else {
            write_out_err(out_err, &format!("panic in {name}"));
            -1
        }
    }
}

/// Replace the running broadcast's **stream info** (issue #220): title,
/// description, thumbnail reference and scheduled start, a
/// [`catalog::StreamInfo`] JSON object (`{"title": "...", "description":
/// "...", "thumbnail": "<64 hex>", "scheduled_start_ms": <unix ms>}`, every
/// field optional; an empty title is the channel's name). The account's
/// catalog feed gets the new entry at once once the broadcast is live
/// (before that, at its first feed update), and the closing entry at stop
/// carries it; see [`publisher::PublisherConfig::info`]. Non-blocking: the
/// write runs in the broadcast's background, its outcome in the progress
/// `catalog_*` fields. On a run that writes no catalog (a `"bzz"` channel,
/// a raw topic) nothing is written and `catalog_error` says why.
///
/// Returns `0`, or `-1` with an error (no broadcast, invalid JSON, a
/// thumbnail that is not a reference).
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `info_json` must be a NUL-terminated UTF-8
/// string. `out_err`, if non-null, must point at a writable `*mut c_char`
/// slot.
#[no_mangle]
pub unsafe extern "C" fn ant_publisher_set_info(
    handle: *const AntHandle,
    info_json: *const c_char,
    out_err: *mut *mut c_char,
) -> i32 {
    unsafe {
        let info = match cstr_to_str(info_json)
            .map_err(|e| e.to_string())
            .and_then(|raw| {
                serde_json::from_str::<catalog::StreamInfo>(raw)
                    .map_err(|e| format!("ant_publisher_set_info: invalid info: {e}"))
            }) {
            Ok(info) => info,
            Err(msg) => {
                clear_out_err(out_err);
                write_out_err(out_err, &msg);
                return -1;
            }
        };
        let mut refused = None;
        let code = publisher_call(handle, out_err, "ant_publisher_set_info", |run| {
            refused = run.set_info(info).err();
        });
        if let Some(message) = refused {
            write_out_err(out_err, &format!("ant_publisher_set_info: {message}"));
            return -1;
        }
        code
    }
}

/// The running broadcast's frame changed size (issue #228): the phone was
/// turned while live, and the host's capture restarted its writer at
/// `width` x `height` (a portrait 360x640 turned into a landscape
/// 640x360, say). Everything the broadcast writes from now on names the
/// new size: the catalog entry's rung (rewritten at once), the ladder's
/// master playlist `RESOLUTION` (rewritten at the next commit) and the
/// recovery entry, so a resume continues in it. Call it before pushing
/// the new writer's initialization segment: the segments themselves need
/// nothing from it, since that segment is its own `#EXT-X-MAP` behind an
/// `#EXT-X-DISCONTINUITY`, in push order like every segment. The size
/// the run started with is `width`/`height` in the start config. Only
/// the iOS app turns a live broadcast today; Android's binding doesn't
/// expose it. Non-blocking.
///
/// Returns `0`, or `-1` with an error (no broadcast, either side `0`).
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `out_err`, if non-null, must point at a
/// writable `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_publisher_set_rendition(
    handle: *const AntHandle,
    width: u32,
    height: u32,
    out_err: *mut *mut c_char,
) -> i32 {
    unsafe {
        let mut refused = None;
        let code = publisher_call(handle, out_err, "ant_publisher_set_rendition", |run| {
            refused = run.set_rendition(width, height).err();
        });
        if let Some(message) = refused {
            write_out_err(out_err, &format!("ant_publisher_set_rendition: {message}"));
            return -1;
        }
        code
    }
}

/// Announce an upcoming broadcast (issue #220): write the channel's
/// `scheduled` catalog entry, with its title, description, thumbnail and
/// `scheduledStartTime`, as the next update of the account's catalog feed
/// (topic text [`catalog::CATALOG_TOPIC_TEXT`], owner this node's
/// account), where Solar Punk's player and the `AntStream` player read
/// it. `config_json` is a [`catalog::CatalogPublishConfig`]: `gateway`,
/// `batch_id`, `channel`, `topic_text` (the apps' `antstream`), `info`
/// (with `scheduled_start_ms` required), and optionally `width`, `height`
/// and `bitrate_kbps` for the entry's rung. The next broadcast replaces the
/// entry with its `live` one.
///
/// Returns an allocated [`catalog::CatalogPublished`] JSON string
/// (`{"index": n, "entry": {...}}`, free with [`ant_free_string`]), or
/// null with an error. Refused while a broadcast is running on this
/// handle (it owns the catalog then; use [`ant_publisher_set_info`]) or
/// another announcement is out; while it is out, [`ant_publisher_start`]
/// is refused, so the two never write the same catalog index.
///
/// **Blocking**: a feed-head read, an upload and a feed update, each
/// bounded by the publisher's 60 s per-request deadline, so call it off
/// the UI thread. Costs a few chunks on the batch.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `config_json` must be a NUL-terminated UTF-8
/// string. `out_err`, if non-null, must point at a writable `*mut c_char`
/// slot.
#[no_mangle]
pub unsafe extern "C" fn ant_stream_catalog_publish(
    handle: *const AntHandle,
    config_json: *const c_char,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_stream_catalog_publish", || {
            let handle = handle.as_ref().ok_or_else(null_handle)?;
            let raw = cstr_to_str(config_json).map_err(|e| e.to_string())?;
            let config: catalog::CatalogPublishConfig =
                serde_json::from_str(raw).map_err(|e| format!("invalid config: {e}"))?;
            // Checked and claimed under the publisher lock, and held for
            // the whole write: a broadcast started meanwhile (or another
            // announcement) would read the same catalog head and write
            // the same index.
            let _announcing = {
                let slot = handle
                    .publisher
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if slot.as_ref().is_some_and(|run| !run.is_finished()) {
                    return Err(
                        "a broadcast is running: it writes the catalog (ant_publisher_set_info)"
                            .to_string(),
                    );
                }
                if handle.announcing.swap(true, Ordering::SeqCst) {
                    return Err("another announcement is being written".to_string());
                }
                AnnouncingGuard(&handle.announcing)
            };
            let now_ms = u64::try_from(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis(),
            )
            .unwrap_or(u64::MAX);
            let published = handle.runtime.block_on(catalog::publish_scheduled(
                &config,
                handle.signing_secret,
                handle.eth,
                now_ms,
            ))?;
            serde_json::to_string(&published).map_err(|e| format!("serialize: {e}"))
        })
    }
}

/// Clears [`AntHandle::announcing`] when an announcement returns, however
/// it returns.
struct AnnouncingGuard<'a>(&'a AtomicBool);

impl Drop for AnnouncingGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Upload a stream thumbnail (issue #220): a JPEG (or PNG) image, best a
/// downscaled one about 640 px on its long side, a few tens of KB. It goes
/// up as Solar Punk's admin uploads one (`POST /bzz` of the one file
/// `thumbnail.jpg`), so their player's `/bzz/<ref>/` and the `AntStream`
/// player both show it. `gateway` is the loopback gateway URL and
/// `batch_id` the postage batch, as in the publisher config. Returns the
/// reference (64 hex, an allocated string; free with [`ant_free_string`])
/// for [`catalog::StreamInfo::thumbnail`], or null with an error.
///
/// **Blocking**: one upload, bounded by the publisher's 60 s per-request
/// deadline; call it off the UI thread.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `gateway` and `batch_id` must be NUL-terminated
/// UTF-8 strings; `data` must point at `len` readable bytes for the
/// duration of the call. `out_err`, if non-null, must point at a writable
/// `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_stream_thumbnail_upload(
    handle: *const AntHandle,
    gateway: *const c_char,
    batch_id: *const c_char,
    data: *const u8,
    len: usize,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_stream_thumbnail_upload", || {
            let handle = handle.as_ref().ok_or_else(null_handle)?;
            let gateway = cstr_to_str(gateway).map_err(|e| e.to_string())?;
            let batch_id = cstr_to_str(batch_id).map_err(|e| e.to_string())?;
            if data.is_null() || len == 0 {
                return Err("empty image".to_string());
            }
            let image = std::slice::from_raw_parts(data, len).to_vec();
            let target = publisher::Target::parse(gateway)?;
            let batch = publisher::parse_hex32(batch_id).map_err(|e| format!("batch_id {e}"))?;
            handle
                .runtime
                .block_on(catalog::upload_thumbnail(&target, batch, &image))
                .map_err(|e| format!("upload thumbnail: {e}"))
        })
    }
}

/// Live progress of the broadcast started by [`ant_publisher_start`], as
/// an allocated [`publisher::PublisherSnapshot`] JSON string (free with
/// [`ant_free_string`]). Non-blocking — this is what drives the
/// on-screen publish-lag indicator, so it is polled once a second.
/// Returns null with an error when no broadcast has been started on this
/// handle.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `out_err`, if non-null, must point at a
/// writable `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_publisher_progress(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_publisher_progress", || {
            let handle = handle.as_ref().ok_or_else(null_handle)?;
            let run = handle
                .publisher
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .ok_or_else(|| "this node is not broadcasting".to_string())?;
            serde_json::to_string(&run.snapshot()).map_err(|e| format!("serialize snapshot: {e}"))
        })
    }
}

/// End the broadcast and return its final
/// [`publisher::PublisherReport`] as an allocated JSON string (free with
/// [`ant_free_string`]).
///
/// **Blocking**: stopping is cooperative. Segments already captured are
/// published (the last seconds of a broadcast are real content, not a
/// truncated measurement), the live playlist is closed with
/// `#EXT-X-ENDLIST` (a viewer following the live edge stops there), and
/// the whole broadcast is published as the recording, one
/// `#EXT-X-PLAYLIST-TYPE:VOD` playlist that is the feed's final update
/// (issue #168). The report's `recording_reference` names it; it is
/// empty if its upload failed or had not landed when the grace ran out.
/// Returns after
/// [`PUBLISHER_STOP_GRACE`] (~130 s), plus at most
/// [`PUBLISHER_SEAL_GRACE`] (~65 s) for a feed update already on the
/// wire then — a worst-case drain, closing window, recording and the
/// closing catalog entry (with stream info) can still be finishing in
/// the background past that (see the constant) —
/// so call it off the UI thread. The report's `feed_index` (`null` when
/// the run ended before its feed head ever answered: no position to hand
/// on) is final either way: a run that outlives the grace writes no further feed
/// update, so the next broadcast, which starts there (reading the feed
/// head, or given it as `start_index`), never collides with a late
/// closing window or recording.
///
/// Calling it on a broadcast that already finished on its own (reaped
/// after `reap_ms` with no media) returns that broadcast's report. Once a stop call has *returned* and
/// released the slot, a second call fails with "not broadcasting" —
/// keep the report from the first call rather than re-fetching it.
///
/// # Safety
///
/// `handle` must come from [`ant_init`] and must not have been passed
/// to [`ant_shutdown`]. `out_err`, if non-null, must point at a
/// writable `*mut c_char` slot.
#[no_mangle]
pub unsafe extern "C" fn ant_publisher_stop(
    handle: *const AntHandle,
    out_err: *mut *mut c_char,
) -> *mut c_char {
    unsafe {
        run_string_call(out_err, "ant_publisher_stop", || {
            let handle = handle.as_ref().ok_or_else(null_handle)?;
            let run = handle
                .publisher
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
                .ok_or_else(|| "this node is not broadcasting".to_string())?;
            run.cancel();
            let deadline = Instant::now() + PUBLISHER_STOP_GRACE;
            while !run.is_finished() && Instant::now() < deadline {
                std::thread::sleep(PUBLISHER_STOP_POLL);
            }
            // Out of grace with the loop still going: its `feed_index`
            // must be final before the report hands it out as where the
            // next broadcast starts (see `PUBLISHER_STOP_GRACE`).
            if !run.is_finished() && run.seal_feed() {
                let deadline = Instant::now() + PUBLISHER_SEAL_GRACE;
                while run.feed_update_in_flight() && Instant::now() < deadline {
                    std::thread::sleep(PUBLISHER_STOP_POLL);
                }
            }
            let report = run.report();
            // Only release the slot once the loop is actually done, and
            // only if it still holds *this* broadcast: while we waited,
            // a concurrent `ant_publisher_start` could legitimately have
            // installed a new one, which clearing would orphan (and let
            // a third start run two publishers on one uplink).
            if run.is_finished() {
                let mut slot = handle
                    .publisher
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if slot.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, &run)) {
                    *slot = None;
                }
            }
            serde_json::to_string(&report).map_err(|e| format!("serialize report: {e}"))
        })
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

unsafe fn cstr_to_str<'a>(ptr: *const c_char) -> Result<&'a str, FfiError> {
    unsafe {
        if ptr.is_null() {
            return Err(FfiError::NullPointer);
        }
        CStr::from_ptr(ptr)
            .to_str()
            .map_err(|_| FfiError::InvalidUtf8)
    }
}

unsafe fn cstr_to_path(ptr: *const c_char) -> Result<PathBuf, FfiError> {
    unsafe { Ok(PathBuf::from(cstr_to_str(ptr)?)) }
}

unsafe fn clear_out_err(out_err: *mut *mut c_char) {
    unsafe {
        if !out_err.is_null() {
            *out_err = std::ptr::null_mut();
        }
    }
}

unsafe fn write_out_err(out_err: *mut *mut c_char, msg: &str) {
    unsafe {
        if out_err.is_null() {
            return;
        }
        let cstring = CString::new(msg.replace('\0', "?"))
            .unwrap_or_else(|_| CString::new("error message contained a NUL byte").unwrap());
        *out_err = cstring.into_raw();
    }
}

/// identity.json holds the account key, but data dirs from before it was
/// written 0600 have it world-readable: clear the group/other bits on
/// load. Best effort; a failure is logged, not fatal.
fn restrict_identity_to_owner(id_path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let Ok(meta) = std::fs::metadata(id_path) else {
            return;
        };
        let mode = meta.permissions().mode() & 0o7777;
        let tight = mode & !0o077;
        if tight == mode {
            return;
        }
        if let Err(e) = std::fs::set_permissions(id_path, std::fs::Permissions::from_mode(tight)) {
            tracing::warn!(
                target: "ant-ffi",
                path = %id_path.display(),
                "identity.json is mode {mode:o}; could not restrict it to the owner: {e}",
            );
        }
    }
    #[cfg(not(unix))]
    let _ = id_path;
}

fn load_or_create_identity(
    id_path: &Path,
) -> Result<([u8; SECP256K1_SECRET_LEN], [u8; OVERLAY_NONCE_LEN], Keypair), FfiError> {
    if id_path.exists() {
        let raw = std::fs::read_to_string(id_path)
            .map_err(|e| FfiError::Io(format!("read {}: {e}", id_path.display())))?;
        let decoded = decode_identity_json(&raw)?;
        restrict_identity_to_owner(id_path);
        return Ok(decoded);
    }

    let id = new_identity()?;
    let decoded = decode_identity(&id)?;
    let pretty = serde_json::to_string_pretty(&id)
        .map_err(|e| FfiError::Io(format!("serialize identity: {e}")))?;
    // Owner-only (it holds the account key) and `create_new`, so an
    // identity.json that appeared since the check above is never replaced.
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    opts.open(id_path)
        .and_then(|mut f| {
            use std::io::Write;
            f.write_all(pretty.as_bytes())?;
            f.sync_all()
        })
        .map_err(|e| FfiError::Io(format!("write {}: {e}", id_path.display())))?;
    Ok(decoded)
}

/// Parse an identity JSON document (`identity.json`'s shape) into the
/// three pieces the node loop needs. Shared by the on-disk path and the
/// host-provided (`ant_init_with_identity`) path.
fn decode_identity_json(
    raw: &str,
) -> Result<([u8; SECP256K1_SECRET_LEN], [u8; OVERLAY_NONCE_LEN], Keypair), FfiError> {
    let id: IdentityFile =
        serde_json::from_str(raw).map_err(|e| FfiError::Io(format!("parse identity json: {e}")))?;
    decode_identity(&id)
}

fn decode_identity(
    id: &IdentityFile,
) -> Result<([u8; SECP256K1_SECRET_LEN], [u8; OVERLAY_NONCE_LEN], Keypair), FfiError> {
    let signing_secret = decode_signing_key(&id.signing_key)?;
    let mut overlay_nonce = [0u8; OVERLAY_NONCE_LEN];
    hex::decode_to_slice(&id.overlay_nonce, &mut overlay_nonce)
        .map_err(|e| FfiError::Io(format!("decode overlay_nonce: {e}")))?;
    let kp = if let Some(ref enc) = id.libp2p_keypair {
        let bytes =
            hex::decode(enc).map_err(|e| FfiError::Io(format!("decode libp2p_keypair: {e}")))?;
        Keypair::from_protobuf_encoding(&bytes)
            .map_err(|e| FfiError::Io(format!("libp2p keypair protobuf: {e}")))?
    } else {
        secp256k1_keypair_from_signing_secret(&signing_secret)?
    };
    Ok((signing_secret, overlay_nonce, kp))
}

/// Decode a 64-hex account key (an optional `0x` prefix is tolerated,
/// since that's how wallets hand keys to users) and reject anything the
/// secp256k1 group won't accept — zero, or ≥ the curve order. Doing this
/// here means a mistyped restore fails with a clear message instead of
/// surfacing as an opaque node-startup error.
fn decode_signing_key(hex_str: &str) -> Result<[u8; SECP256K1_SECRET_LEN], FfiError> {
    let trimmed = hex_str.trim();
    let body = trimmed.strip_prefix("0x").unwrap_or(trimmed);
    let mut secret = [0u8; SECP256K1_SECRET_LEN];
    hex::decode_to_slice(body, &mut secret)
        .map_err(|e| FfiError::Crypto(format!("decode signing_key: {e}")))?;
    SigningKey::from_bytes((&secret).into())
        .map_err(|e| FfiError::Crypto(format!("invalid signing key: {e}")))?;
    Ok(secret)
}

/// A brand-new identity: random account key, random overlay nonce, and
/// the libp2p keypair derived from the key.
fn new_identity() -> Result<IdentityFile, FfiError> {
    identity_file(random_secp256k1_secret(), random_overlay_nonce())
}

/// Rebuild an identity from a bare account key — the "I still have my
/// backed-up key" restore path. The overlay nonce is derived from the
/// account's Ethereum address so the same key always produces the same
/// overlay, making the restore reproducible across devices.
fn identity_from_signing_key(hex_str: &str) -> Result<IdentityFile, FfiError> {
    let secret = decode_signing_key(hex_str)?;
    let vk = *SigningKey::from_bytes((&secret).into())
        .map_err(|e| FfiError::Crypto(format!("invalid signing key: {e}")))?
        .verifying_key();
    let eth = ethereum_address_from_public_key(&vk);
    let mut preimage = Vec::with_capacity(OVERLAY_NONCE_DOMAIN.len() + eth.len());
    preimage.extend_from_slice(OVERLAY_NONCE_DOMAIN);
    preimage.extend_from_slice(&eth);
    identity_file(secret, keccak256(&preimage))
}

fn identity_file(
    signing_secret: [u8; SECP256K1_SECRET_LEN],
    overlay_nonce: [u8; OVERLAY_NONCE_LEN],
) -> Result<IdentityFile, FfiError> {
    let kp = secp256k1_keypair_from_signing_secret(&signing_secret)?;
    Ok(IdentityFile {
        signing_key: hex::encode(signing_secret),
        overlay_nonce: hex::encode(overlay_nonce),
        libp2p_keypair: Some(hex::encode(
            kp.to_protobuf_encoding()
                .map_err(|e| FfiError::Io(format!("encode libp2p keypair: {e}")))?,
        )),
    })
}

fn secp256k1_keypair_from_signing_secret(
    secret: &[u8; SECP256K1_SECRET_LEN],
) -> Result<Keypair, FfiError> {
    let mut sk_copy = *secret;
    let sk = identity::secp256k1::SecretKey::try_from_bytes(&mut sk_copy)
        .map_err(|e| FfiError::Crypto(format!("libp2p secp256k1 secret: {e}")))?;
    let kp = identity::secp256k1::Keypair::from(sk);
    Ok(Keypair::from(kp))
}

// ---------------------------------------------------------------------------
// Logging
//
// iOS surfaces process stderr through os_log, so a plain
// tracing_subscriber::fmt() pointed at stderr shows up in the Xcode
// console unmodified. Android does *not* — release-build stderr is
// silently discarded — so on `target_os = "android"` we pipe through
// __android_log_write instead, which routes to logcat under the tag
// "ant-ffi". Both branches stay behind a `Once` so a Kotlin /
// SwiftUI host that calls ant_init twice doesn't stack two
// subscribers.
//
// The proper mobile artefact (PLAN.md § 11) replaces both with a
// `set_log_sink` callback so the host owns sink lifecycle; the smoke
// tests don't need that yet.
//
// The subscriber is process-global and the first `try_init` wins, so a
// host that links ant-ffi together with another Rust library that also
// wants a `tracing` layer (freedom-mobile-ffi: ant + freedom-ipfs, whose
// retrieval-progress recorder is a layer) must install ONE subscriber
// carrying both before `ant_init` runs. [`log_layer`] is ant's half of
// that: the same filter + writer as below, as a composable layer with
// its filter scoped to itself, so it can't hide events from the other
// layers. `install_log_subscriber` then finds the slot taken and leaves
// it alone.
// ---------------------------------------------------------------------------

/// ant-ffi's log output as a `tracing` layer: `ANT_LOG` / `RUST_LOG`
/// (default `info`), formatted to logcat under the tag `ant-ffi` on
/// Android and to stderr elsewhere. The filter is per-layer, so events
/// it drops still reach any other layer on the same subscriber.
///
/// For hosts that own the global subscriber (see the note above);
/// `ant_init` installs this on its own when nothing else has.
#[must_use]
pub fn log_layer<S>() -> impl tracing_subscriber::Layer<S> + Send + Sync + 'static
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    use tracing_subscriber::Layer;
    let filter = std::env::var("ANT_LOG")
        .or_else(|_| std::env::var("RUST_LOG"))
        .unwrap_or_else(|_| "info,ant_p2p=info,ant_retrieval=info".to_string());
    tracing_subscriber::fmt::layer()
        .with_writer(default_log_writer())
        .with_filter(tracing_subscriber::EnvFilter::new(filter))
}

fn install_log_subscriber() {
    use std::sync::Once;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = tracing_subscriber::registry().with(log_layer()).try_init();
    });
}

#[cfg(not(target_os = "android"))]
fn default_log_writer() -> impl for<'a> tracing_subscriber::fmt::MakeWriter<'a> + 'static {
    std::io::stderr
}

/// Logcat-backed writer. `tracing_subscriber::fmt` calls
/// `make_writer()` once per event, then writes the formatted line in
/// a single `write` call followed by a `flush`. Each `write` is one
/// fully-formed line, so we hand it straight to `__android_log_write`
/// after stripping the trailing newline (logcat appends its own).
#[cfg(target_os = "android")]
fn default_log_writer() -> android_log::MakeWriter {
    android_log::MakeWriter
}

#[cfg(target_os = "android")]
mod android_log {
    use std::ffi::CString;
    use std::io::{self, Write};
    use std::os::raw::c_char;

    /// `android_LogPriority::ANDROID_LOG_INFO`. Hard-coded rather than
    /// pulled in via `android_log_sys` to keep the Android branch
    /// dependency-free.
    const ANDROID_LOG_INFO: i32 = 4;

    /// Tag passed to logcat; `adb logcat ant-ffi:V *:S` filters on
    /// just our output.
    const LOG_TAG: &str = "ant-ffi";

    // Linked from the NDK's `liblog.so`, which is part of the standard
    // Android system libraries — every NDK toolchain ships it and
    // every Android process can link against it without extra Gradle
    // wiring.
    #[link(name = "log")]
    extern "C" {
        fn __android_log_write(prio: i32, tag: *const c_char, text: *const c_char) -> i32;
    }

    pub struct LogcatWriter;

    impl Write for LogcatWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            // tracing_subscriber::fmt always writes valid UTF-8, but
            // be defensive against any future formatter that chunks
            // mid-codepoint.
            let s = std::str::from_utf8(buf).unwrap_or("(non-utf8 log line)");
            let trimmed = s.trim_end_matches(|c| c == '\r' || c == '\n');
            if !trimmed.is_empty() {
                if let (Ok(tag), Ok(msg)) = (CString::new(LOG_TAG), CString::new(trimmed)) {
                    unsafe { __android_log_write(ANDROID_LOG_INFO, tag.as_ptr(), msg.as_ptr()) };
                }
            }
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[derive(Clone, Copy)]
    pub struct MakeWriter;

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for MakeWriter {
        type Writer = LogcatWriter;
        fn make_writer(&'a self) -> Self::Writer {
            LogcatWriter
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The host-facing topic hash is the publisher's: bee-js
    /// `Topic.fromString`, checked against the vector Solar Punk's
    /// `ladderMarker.test.ts` freezes.
    #[test]
    fn topic_from_string_ffi_matches_bee_js() {
        let text = CString::new("ladder-marker-vector-group").unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        let raw = unsafe { ant_topic_from_string(text.as_ptr(), &raw mut err) };
        assert!(!raw.is_null() && err.is_null());
        let hex = unsafe { CStr::from_ptr(raw) }.to_str().unwrap().to_string();
        unsafe { ant_free_string(raw) };
        assert_eq!(
            hex,
            "0d5e5bb0926a65e53a03775874d917202164fd5d7c84dcdd118ab4294e172cc5"
        );
    }

    /// An announcement still on the wire holds the account's catalog
    /// feed: a broadcast started meanwhile would read the same catalog
    /// head and write the same index, so `ant_publisher_start` is refused
    /// until the announcement returns (and so is a second announcement).
    #[test]
    fn nothing_writes_the_catalog_beside_an_announcement_on_the_wire() {
        let (h, dir) = cache_test_handle("announce-busy", None);
        // A gateway that takes the announcement's head read and holds it.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let gateway = format!("http://{}", listener.local_addr().unwrap());
        let (accepted_tx, accepted_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let server = std::thread::spawn(move || {
            let (conn, _) = listener.accept().unwrap();
            accepted_tx.send(()).unwrap();
            let _ = release_rx.recv();
            drop(conn);
        });
        let announce = CString::new(
            serde_json::json!({
                "gateway": gateway,
                "batch_id": "ab".repeat(32),
                "channel": "Kitchen",
                "topic_text": "antstream",
                "info": {"title": "Soon", "scheduled_start_ms": 1_792_224_000_000_u64},
            })
            .to_string(),
        )
        .unwrap();
        let call = |config: &CString| -> Result<String, String> {
            let mut err: *mut c_char = std::ptr::null_mut();
            let out = unsafe { ant_stream_catalog_publish(h, config.as_ptr(), &raw mut err) };
            let take = |p: *mut c_char| {
                let text = unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned();
                unsafe { ant_free_string(p) };
                text
            };
            if out.is_null() {
                Err(take(err))
            } else {
                Ok(take(out))
            }
        };
        let handle_addr = h as usize;
        let announcer = {
            let announce = announce.clone();
            std::thread::spawn(move || {
                let h = handle_addr as *const AntHandle;
                let mut err: *mut c_char = std::ptr::null_mut();
                let out = unsafe { ant_stream_catalog_publish(h, announce.as_ptr(), &raw mut err) };
                for p in [out, err] {
                    if !p.is_null() {
                        unsafe { ant_free_string(p) };
                    }
                }
            })
        };
        accepted_rx
            .recv_timeout(Duration::from_secs(20))
            .expect("the announcement reads the catalog head");

        let mut config = serde_json::to_value(publisher::PublisherConfig {
            channel: "Kitchen".into(),
            topic: String::new(),
            topic_text: "antstream".into(),
            format: publisher::StreamFormat::SolarPunk,
            gateway: "http://127.0.0.1:9".into(),
            batch_id: "ab".repeat(32),
            segment_ms: 2000,
            bitrate_kbps: 900,
            max_in_flight: 4,
            max_backlog: 4,
            playlist_window: 3,
            notes: String::new(),
            start_index: Some(0),
            reap_ms: 0,
            ladder: false,
            width: 0,
            height: 0,
            recovery_path: String::new(),
            resume: false,
            info: None,
        })
        .unwrap();
        config["info"] = serde_json::json!({"title": "Now"});
        let config = CString::new(config.to_string()).unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        let started = unsafe { ant_publisher_start(h, config.as_ptr(), &raw mut err) };
        assert!(!started, "a broadcast started beside the announcement");
        let why = unsafe { CStr::from_ptr(err) }
            .to_string_lossy()
            .into_owned();
        unsafe { ant_free_string(err) };
        assert!(why.contains("announcement"), "{why}");
        assert!(unsafe { &*h }.publisher.lock().unwrap().is_none());
        let second = call(&announce).unwrap_err();
        assert!(second.contains("another announcement"), "{second}");

        release_tx.send(()).unwrap();
        announcer.join().unwrap();
        server.join().unwrap();
        assert!(
            !unsafe { &*h }.announcing.load(Ordering::SeqCst),
            "the claim goes with the announcement, failed or not"
        );
        unsafe { ant_shutdown(h) };
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The viewer's marker address is the publisher's: the vector
    /// computed with bee-js 13.1.0 and stream-event-client's
    /// `ladderMarkerIdentifier` on the derived group (see
    /// `publisher::tests::the_ladder_group_and_its_marker_addresses_match_solar_punk`).
    #[test]
    fn ladder_marker_id_ffi_matches_the_publisher() {
        let topic =
            CString::new("0xb0050c33bf70c99caa3fac075622bc8d699462306c1f3baff35dae253d650416")
                .unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        let raw = unsafe { ant_ladder_marker_id(topic.as_ptr(), 176_044_800, &raw mut err) };
        assert!(!raw.is_null() && err.is_null());
        let hex = unsafe { CStr::from_ptr(raw) }.to_str().unwrap().to_string();
        unsafe { ant_free_string(raw) };
        assert_eq!(
            hex,
            "bd5b1732eb10afec844d023e950a8979cd05c550146c103cc637622b2666b1c8"
        );
        let short = CString::new("abcd").unwrap();
        let raw = unsafe { ant_ladder_marker_id(short.as_ptr(), 1, &raw mut err) };
        assert!(raw.is_null() && !err.is_null());
        unsafe { ant_free_string(err) };
    }

    /// `log_layer`'s filter must stay scoped to itself: a host composing
    /// it with another layer (freedom-ipfs's progress recorder) needs
    /// that layer to see events ant's log level drops.
    #[test]
    fn log_layer_filter_does_not_hide_events_from_other_layers() {
        use std::sync::atomic::AtomicUsize;
        use tracing_subscriber::layer::{Context, SubscriberExt};

        struct Count(Arc<AtomicUsize>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Count {
            fn on_event(&self, _: &tracing::Event<'_>, _: Context<'_, S>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let seen = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry()
            .with(log_layer())
            .with(Count(seen.clone()));
        tracing::subscriber::with_default(subscriber, || {
            tracing::trace!(target: "log_layer_test", phase = "probe", "below ant's log level");
        });
        assert_eq!(seen.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn parse_reference_accepts_bare_hex() {
        let hex = "a".repeat(64);
        match parse_reference(&hex) {
            Ok(ParsedRef::Bytes(addr)) => assert_eq!(addr, [0xaa; 32]),
            other => panic!("expected ParsedRef::Bytes, got {other:?}"),
        }
    }

    #[test]
    fn parse_reference_accepts_0x_prefix() {
        let mut hex = "0x".to_string();
        hex.push_str(&"b".repeat(64));
        match parse_reference(&hex) {
            Ok(ParsedRef::Bytes(addr)) => assert_eq!(addr, [0xbb; 32]),
            other => panic!("expected ParsedRef::Bytes, got {other:?}"),
        }
    }

    #[test]
    fn parse_reference_accepts_bytes_scheme() {
        let hex = format!("bytes://{}", "c".repeat(64));
        match parse_reference(&hex) {
            Ok(ParsedRef::Bytes(addr)) => assert_eq!(addr, [0xcc; 32]),
            other => panic!("expected ParsedRef::Bytes, got {other:?}"),
        }
    }

    #[test]
    fn parse_reference_accepts_bzz_with_path() {
        let hex = format!("bzz://{}/index.html", "d".repeat(64));
        match parse_reference(&hex) {
            Ok(ParsedRef::Bzz { root, path }) => {
                assert_eq!(root, [0xdd; 32]);
                assert_eq!(path, "index.html");
            }
            other => panic!("expected ParsedRef::Bzz, got {other:?}"),
        }
    }

    #[test]
    fn parse_reference_percent_decodes_bzz_path() {
        let hex = format!("bzz://{}/tracks/02%20butterfly.wav", "e".repeat(64));
        match parse_reference(&hex) {
            Ok(ParsedRef::Bzz { root, path }) => {
                assert_eq!(root, [0xee; 32]);
                assert_eq!(path, "tracks/02 butterfly.wav");
            }
            other => panic!("expected ParsedRef::Bzz, got {other:?}"),
        }
    }

    #[test]
    fn parse_reference_decodes_unicode_bzz_path() {
        let hex = format!("bzz://{}/caf%C3%A9/men%C3%BC.txt", "f".repeat(64));
        match parse_reference(&hex) {
            Ok(ParsedRef::Bzz { path, .. }) => {
                assert_eq!(path, "café/menü.txt");
            }
            other => panic!("expected ParsedRef::Bzz, got {other:?}"),
        }
    }

    #[test]
    fn parse_reference_rejects_invalid_percent_utf8() {
        let hex = format!("bzz://{}/bad%FFpath", "1".repeat(64));
        match parse_reference(&hex) {
            Err(FfiError::Reference(msg)) => {
                assert!(msg.contains("percent-encoding"), "got {msg:?}");
            }
            other => panic!("expected FfiError::Reference, got {other:?}"),
        }
    }

    #[test]
    fn parse_reference_rejects_bad_length() {
        let err = parse_reference("abc").unwrap_err();
        assert!(matches!(err, FfiError::Reference(_)), "got {err:?}");
    }

    #[test]
    fn generated_identity_round_trips_through_json() {
        let id = new_identity().expect("generate identity");
        let json = serde_json::to_string(&id).expect("serialize");
        let (secret, nonce, kp) = decode_identity_json(&json).expect("decode");
        assert_eq!(hex::encode(secret), id.signing_key);
        assert_eq!(hex::encode(nonce), id.overlay_nonce);
        // The embedded libp2p keypair must be the one derived from the
        // account key, or the node would announce a peer id that doesn't
        // match the overlay it signs handshakes for.
        let derived = secp256k1_keypair_from_signing_secret(&secret).expect("derive keypair");
        assert_eq!(kp.public().to_peer_id(), derived.public().to_peer_id());
    }

    #[test]
    fn generated_identities_are_distinct() {
        let a = new_identity().expect("generate a");
        let b = new_identity().expect("generate b");
        assert_ne!(a.signing_key, b.signing_key);
        assert_ne!(a.overlay_nonce, b.overlay_nonce);
    }

    #[test]
    fn identity_from_key_is_reproducible() {
        let key = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let a = identity_from_signing_key(key).expect("from key");
        let b = identity_from_signing_key(key).expect("from key again");
        assert_eq!(a.signing_key, key);
        // Same key ⇒ same overlay nonce ⇒ same overlay, so restoring on a
        // second device lands the node in the same neighbourhood.
        assert_eq!(a.overlay_nonce, b.overlay_nonce);
        assert_eq!(a.libp2p_keypair, b.libp2p_keypair);
    }

    #[test]
    fn identity_from_key_accepts_0x_prefix_and_whitespace() {
        let key = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let bare = identity_from_signing_key(key).expect("bare");
        let prefixed = identity_from_signing_key(&format!("  0x{key}\n")).expect("prefixed");
        assert_eq!(bare.signing_key, prefixed.signing_key);
        assert_eq!(bare.overlay_nonce, prefixed.overlay_nonce);
    }

    #[test]
    fn identity_from_key_rejects_bad_keys() {
        // Too short, not hex, zero, and ≥ the secp256k1 group order.
        for bad in [
            "abcd",
            "zz0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318",
            &"0".repeat(64),
            "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141",
        ] {
            assert!(
                identity_from_signing_key(bad).is_err(),
                "expected {bad:?} to be rejected"
            );
        }
    }

    #[test]
    fn decode_identity_json_rejects_malformed_documents() {
        assert!(decode_identity_json("not json").is_err());
        // Valid JSON, but the nonce isn't 32 bytes of hex.
        let id = new_identity().expect("generate identity");
        let bad = format!(
            r#"{{"signing_key":"{}","overlay_nonce":"beef","libp2p_keypair":null}}"#,
            id.signing_key
        );
        assert!(decode_identity_json(&bad).is_err());
    }

    #[test]
    fn data_dir_identity_is_written_once_and_reused() {
        let dir = std::env::temp_dir().join(format!(
            "ant-ffi-identity-datadir-{}-{:p}",
            std::process::id(),
            &0u8
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let id_path = dir.join("identity.json");

        let (first, nonce, _) = load_or_create_identity(&id_path).expect("create");
        assert!(id_path.exists(), "first call must persist identity.json");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&id_path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "identity.json holds the account key");
        }
        #[cfg(unix)]
        {
            // A data dir from before the 0600 write: tightened on load.
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&id_path, std::fs::Permissions::from_mode(0o644)).unwrap();
        }
        let (second, nonce2, _) = load_or_create_identity(&id_path).expect("reload");
        assert_eq!(first, second, "reload must return the same account key");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&id_path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "a loose identity.json is tightened");
        }
        assert_eq!(nonce, nonce2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn provided_identity_leaves_no_key_on_disk() {
        // The whole point of the host-held path: nothing key-shaped may
        // land in the data dir when the embedder supplies the identity.
        let dir = std::env::temp_dir().join(format!(
            "ant-ffi-identity-provided-{}-{:p}",
            std::process::id(),
            &0u8
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");

        let id = new_identity().expect("generate identity");
        let json = serde_json::to_string(&id).expect("serialize");
        let (secret, ..) = decode_identity_json(&json).expect("decode provided identity");
        assert_eq!(hex::encode(secret), id.signing_key);

        let entries: Vec<_> = std::fs::read_dir(&dir)
            .expect("read dir")
            .filter_map(Result::ok)
            .map(|e| e.file_name())
            .collect();
        assert!(
            entries.is_empty(),
            "expected an empty data dir, got {entries:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A data dir seeded with one batch store, a chequebook association
    /// and both SWAP ledgers — the state a working account leaves behind.
    fn seed_account_state(dir: &Path) {
        std::fs::create_dir_all(dir.join("postage")).expect("create postage dir");
        std::fs::write(dir.join("postage").join("batch.bin"), b"batch").expect("write batch");
        std::fs::create_dir_all(dir.join("uploads")).expect("create uploads dir");
        std::fs::write(dir.join("chequebook.json"), b"{}").expect("write chequebook");
        std::fs::write(dir.join("swap_credits.json"), b"{}").expect("write credits");
        std::fs::write(dir.join("pushsync_outbound.json"), b"{}").expect("write outbound");
        std::fs::write(dir.join("pushsync_outbound.json.journal"), b"{}\n")
            .expect("write outbound journal");
    }

    fn scratch_dir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("ant-ffi-{tag}-{}-{:p}", std::process::id(), &0u8));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    /// A handle whose gateway can actually start: `test_handle` plus a
    /// valid signing secret (`/addresses` derives the public key).
    fn gateway_test_handle(tag: &str) -> AntHandle {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("build runtime");
        let mut h = test_handle(runtime, &scratch_dir(tag));
        h.signing_secret = [0x11u8; SECP256K1_SECRET_LEN];
        h
    }

    /// Start the handle's gateway on a free loopback port via the real
    /// FFI entry point and return that address.
    fn start_test_gateway(h: &AntHandle) -> std::net::SocketAddr {
        let addr = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .expect("pick a free port");
        if let Err(e) = start_gateway_on(h, addr) {
            panic!("ant_start_gateway failed: {e}");
        }
        addr
    }

    /// `ant_start_gateway` on `addr`; its error message on failure.
    fn start_gateway_on(h: &AntHandle, addr: std::net::SocketAddr) -> Result<(), String> {
        let c_addr = std::ffi::CString::new(addr.to_string()).unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        let ok = unsafe {
            ant_start_gateway(
                &raw const *h,
                c_addr.as_ptr(),
                false,
                std::ptr::null(),
                &raw mut err,
            )
        };
        let msg = unsafe { take_err(err) };
        if ok {
            Ok(())
        } else {
            Err(msg)
        }
    }

    unsafe fn take_err(err: *mut c_char) -> String {
        if err.is_null() {
            return String::new();
        }
        let s = unsafe { std::ffi::CStr::from_ptr(err) }
            .to_string_lossy()
            .into_owned();
        unsafe { ant_free_string(err) };
        s
    }

    /// Raw HTTP/1.1 request against the gateway; returns the status
    /// line + lowercased headers (the body isn't needed here). Retries
    /// a refused connect for a while.
    fn gateway_request(
        addr: std::net::SocketAddr,
        method: &str,
        path: &str,
        extra: &str,
    ) -> String {
        use std::io::{Read, Write};
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut stream = loop {
            match std::net::TcpStream::connect(addr) {
                Ok(s) => break s,
                Err(_) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(e) => panic!("connect {addr}: {e}"),
            }
        };
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{extra}Connection: close\r\n\r\n"
        )
        .unwrap();
        let mut resp = Vec::new();
        stream.read_to_end(&mut resp).expect("read response");
        let resp = String::from_utf8_lossy(&resp);
        resp.split("\r\n\r\n")
            .next()
            .unwrap_or_default()
            .to_ascii_lowercase()
    }

    fn set_cors(h: *const AntHandle, origins: &[&str]) -> Result<(), String> {
        let owned: Vec<std::ffi::CString> = origins
            .iter()
            .map(|o| std::ffi::CString::new(*o).unwrap())
            .collect();
        let ptrs: Vec<*const c_char> = owned.iter().map(|c| c.as_ptr()).collect();
        let mut err: *mut c_char = std::ptr::null_mut();
        let ok = unsafe { ant_set_gateway_cors(h, ptrs.as_ptr(), ptrs.len(), &raw mut err) };
        let msg = unsafe { take_err(err) };
        if ok {
            Ok(())
        } else {
            Err(msg)
        }
    }

    /// Issue #101: a page's fetch that is redirected across origins
    /// arrives with `Origin: null`. With no host configuration the
    /// gateway must not let that (or any) origin read `/wallet` and
    /// friends — it used to answer `Access-Control-Allow-Origin: null`.
    #[test]
    fn gateway_refuses_redirect_tainted_null_origin_by_default() {
        let h = gateway_test_handle("gw-cors-default");
        let addr = start_test_gateway(&h);

        for path in ["/wallet", "/addresses", "/stamps"] {
            let resp = gateway_request(addr, "GET", path, "Origin: null\r\n");
            assert!(
                !resp.contains("access-control-allow-origin"),
                "GET {path} with Origin: null must carry no CORS allow header:\n{resp}"
            );
        }
        let preflight = gateway_request(
            addr,
            "OPTIONS",
            "/wallet",
            "Origin: null\r\nAccess-Control-Request-Method: GET\r\n",
        );
        assert!(
            !preflight.contains("access-control-allow-origin"),
            "preflight from Origin: null must not be allowed:\n{preflight}"
        );
        // A real origin gets nothing either.
        let resp = gateway_request(
            addr,
            "GET",
            "/addresses",
            "Origin: https://evil.example\r\n",
        );
        assert!(!resp.contains("access-control-allow-origin"), "{resp}");
        // Non-browser clients (no Origin, e.g. the app's own URLSession)
        // are unaffected.
        let resp = gateway_request(addr, "GET", "/addresses", "");
        assert!(resp.starts_with("http/1.1 200"), "{resp}");

        unsafe { ant_stop_gateway(&raw const h) };
    }

    /// A host-configured origin is allowed; `null` stays refused unless
    /// the host lists it explicitly.
    #[test]
    fn gateway_allows_only_host_configured_origins() {
        let h = gateway_test_handle("gw-cors-configured");
        set_cors(&raw const h, &["https://App.Example", " "]).expect("set cors");
        let addr = start_test_gateway(&h);

        let resp = gateway_request(addr, "GET", "/addresses", "Origin: https://app.example\r\n");
        assert!(resp.starts_with("http/1.1 200"), "{resp}");
        assert!(
            resp.contains("access-control-allow-origin: https://app.example"),
            "configured origin must be echoed:\n{resp}"
        );
        let preflight = gateway_request(
            addr,
            "OPTIONS",
            "/bzz",
            "Origin: https://app.example\r\nAccess-Control-Request-Method: POST\r\n",
        );
        assert!(
            preflight.contains("access-control-allow-origin: https://app.example"),
            "{preflight}"
        );
        for origin in ["null", "https://evil.example"] {
            let resp = gateway_request(addr, "GET", "/wallet", &format!("Origin: {origin}\r\n"));
            assert!(
                !resp.contains("access-control-allow-origin"),
                "Origin: {origin} must not be allowed:\n{resp}"
            );
        }

        // The list can't change under a running gateway ...
        let err = set_cors(&raw const h, &["null"]).expect_err("set while running must fail");
        assert!(err.contains("gateway is running"), "{err}");
        let resp = gateway_request(addr, "GET", "/wallet", "Origin: null\r\n");
        assert!(!resp.contains("access-control-allow-origin"), "{resp}");

        // ... but applies at the next start; an explicit `null` opt-in
        // (iOS opaque-origin pages) works, and clearing turns CORS off.
        unsafe { ant_stop_gateway(&raw const h) };
        set_cors(&raw const h, &["null"]).expect("set after stop");
        let addr = start_test_gateway(&h);
        let resp = gateway_request(addr, "GET", "/wallet", "Origin: null\r\n");
        assert!(resp.contains("access-control-allow-origin: null"), "{resp}");
        unsafe { ant_stop_gateway(&raw const h) };

        let mut err: *mut c_char = std::ptr::null_mut();
        assert!(unsafe { ant_set_gateway_cors(&raw const h, std::ptr::null(), 0, &raw mut err) });
        let addr = start_test_gateway(&h);
        let resp = gateway_request(addr, "GET", "/wallet", "Origin: null\r\n");
        assert!(!resp.contains("access-control-allow-origin"), "{resp}");
        unsafe { ant_stop_gateway(&raw const h) };
    }

    /// Freedom Android serves each content root from its own virtual
    /// origin (`https://<label>.bzz.freedom.baby`); a host-set wildcard
    /// allows exactly those, not the apex, lookalikes, `null` or others.
    #[test]
    fn gateway_allows_host_configured_wildcard_subdomains() {
        let h = gateway_test_handle("gw-cors-wildcard");
        set_cors(&raw const h, &["https://*.bzz.freedom.baby"]).expect("set cors");
        let addr = start_test_gateway(&h);

        for origin in [
            "https://3kescpg.bzz.freedom.baby",
            "https://aa.bb.bzz.freedom.baby",
        ] {
            let resp = gateway_request(addr, "GET", "/addresses", &format!("Origin: {origin}\r\n"));
            assert!(resp.starts_with("http/1.1 200"), "{resp}");
            assert!(
                resp.contains(&format!("access-control-allow-origin: {origin}")),
                "subdomain origin must be echoed:\n{resp}"
            );
            let preflight = gateway_request(
                addr,
                "OPTIONS",
                "/bzz",
                &format!("Origin: {origin}\r\nAccess-Control-Request-Method: POST\r\n"),
            );
            assert!(
                preflight.contains(&format!("access-control-allow-origin: {origin}")),
                "{preflight}"
            );
        }
        for origin in [
            "https://bzz.freedom.baby",
            "https://x.bzz.freedom.baby.evil.example",
            "http://x.bzz.freedom.baby",
            "https://x.bzz.freedom.baby:8443",
            "null",
            "https://evil.example",
        ] {
            let resp = gateway_request(addr, "GET", "/wallet", &format!("Origin: {origin}\r\n"));
            assert!(
                !resp.contains("access-control-allow-origin"),
                "Origin: {origin} must not be allowed:\n{resp}"
            );
            let preflight = gateway_request(
                addr,
                "OPTIONS",
                "/wallet",
                &format!("Origin: {origin}\r\nAccess-Control-Request-Method: GET\r\n"),
            );
            assert!(
                !preflight.contains("access-control-allow-origin"),
                "preflight from {origin} must not be allowed:\n{preflight}"
            );
        }
        unsafe { ant_stop_gateway(&raw const h) };
    }

    #[test]
    fn set_gateway_cors_rejects_malformed_wildcards_without_changing_the_list() {
        let h = gateway_test_handle("gw-cors-bad-wildcard");
        set_cors(&raw const h, &["https://app.example"]).expect("set cors");
        for bad in [
            "https://*.",
            "*.bzz.freedom.baby",
            "https://a.*.freedom.baby",
            "https://*.bzz.freedom.baby:8443",
            "https://*.bzz.freedom.baby/path",
        ] {
            // All-or-nothing: a valid entry alongside doesn't get stored.
            let err = set_cors(&raw const h, &["https://*.ens.freedom.baby", bad]).expect_err(bad);
            assert!(
                err.contains("origin 1") && err.contains("wildcard"),
                "{bad}: {err}"
            );
            assert_eq!(
                *h.gateway_cors.lock().unwrap(),
                vec!["https://app.example".to_string()],
                "{bad}"
            );
        }
        set_cors(&raw const h, &["https://*.bzz.freedom.baby", "null"]).expect("valid wildcard");
        assert_eq!(
            *h.gateway_cors.lock().unwrap(),
            vec!["https://*.bzz.freedom.baby".to_string(), "null".to_string()]
        );
    }

    fn set_allowed_hosts(h: *const AntHandle, hosts: &[&str]) -> Result<(), String> {
        let owned: Vec<std::ffi::CString> = hosts
            .iter()
            .map(|o| std::ffi::CString::new(*o).unwrap())
            .collect();
        let ptrs: Vec<*const c_char> = owned.iter().map(|c| c.as_ptr()).collect();
        let mut err: *mut c_char = std::ptr::null_mut();
        let ok =
            unsafe { ant_set_gateway_allowed_hosts(h, ptrs.as_ptr(), ptrs.len(), &raw mut err) };
        let msg = unsafe { take_err(err) };
        if ok {
            Ok(())
        } else {
            Err(msg)
        }
    }

    /// `GET /health` with the given `Host` header; the status line.
    fn status_for_host(addr: std::net::SocketAddr, host: &str) -> String {
        use std::io::{Read, Write};
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let mut stream = loop {
            match std::net::TcpStream::connect(addr) {
                Ok(s) => break s,
                Err(_) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                Err(e) => panic!("connect {addr}: {e}"),
            }
        };
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
            .unwrap();
        write!(
            stream,
            "GET /health HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut resp = Vec::new();
        let _ = stream.read_to_end(&mut resp);
        let text = String::from_utf8_lossy(&resp).to_ascii_lowercase();
        text.lines().next().unwrap_or("").to_string()
    }

    /// Issue #312: the in-process gateway answers only loopback `Host`
    /// names on its own port (no DNS rebinding), plus what the host
    /// adds with `ant_set_gateway_allowed_hosts`, which follows the
    /// CORS setter's rules (validated, fixed while running).
    #[test]
    fn gateway_checks_the_host_header() {
        let h = gateway_test_handle("gw-allowed-hosts");
        let addr = start_test_gateway(&h);
        let port = addr.port();
        for ok in [
            format!("127.0.0.1:{port}"),
            format!("localhost:{port}"),
            format!("abc.bzz.localhost:{port}"),
            "localhost".to_string(),
        ] {
            let status = status_for_host(addr, &ok);
            assert!(status.starts_with("http/1.1 200"), "{ok}: {status}");
        }
        for bad in [
            format!("evil.example:{port}"),
            format!("localhost:{}", port.wrapping_add(1)),
            "vibing.at".to_string(),
        ] {
            let status = status_for_host(addr, &bad);
            assert!(status.starts_with("http/1.1 421"), "{bad}: {status}");
        }

        let err = set_allowed_hosts(&raw const h, &["vibing.at"]).expect_err("running");
        assert!(err.contains("gateway is running"), "{err}");
        unsafe { ant_stop_gateway(&raw const h) };

        for bad in ["https://vibing.at", "vibing.at/ant", "*.vibing.at"] {
            let err = set_allowed_hosts(&raw const h, &[bad]).expect_err(bad);
            assert!(err.contains("host 0"), "{bad}: {err}");
        }
        set_allowed_hosts(&raw const h, &["vibing.at", " "]).expect("set after stop");
        assert_eq!(
            *h.gateway_allowed_hosts.lock().unwrap(),
            vec!["vibing.at".to_string()]
        );
        let addr = start_test_gateway(&h);
        let status = status_for_host(addr, "vibing.at");
        assert!(status.starts_with("http/1.1 200"), "{status}");
        let status = status_for_host(addr, "evil.example");
        assert!(status.starts_with("http/1.1 421"), "{status}");
        unsafe { ant_stop_gateway(&raw const h) };

        set_allowed_hosts(&raw const h, &["*"]).expect("star");
        let addr = start_test_gateway(&h);
        let status = status_for_host(addr, "evil.example");
        assert!(status.starts_with("http/1.1 200"), "{status}");
        unsafe { ant_stop_gateway(&raw const h) };
    }

    /// The gateway binds its port once, inside `ant_start_gateway`, and
    /// keeps that socket: nothing else can take the port after start
    /// returns, a second start on it fails synchronously, and
    /// `ant_stop_gateway` frees it for an immediate restart (FFI-07,
    /// issue #304).
    #[test]
    fn gateway_holds_its_port_from_start_to_stop() {
        let first = gateway_test_handle("gw-bind-once-1");
        let second = gateway_test_handle("gw-bind-once-2");
        let addr = start_test_gateway(&first);

        // Held from the moment start returns: no probe-then-rebind
        // window in which another app could squat the port.
        assert!(
            std::net::TcpListener::bind(addr).is_err(),
            "the port must already be held when ant_start_gateway returns",
        );

        // A second gateway on the same port is refused at once, with
        // the bind error, and the first one keeps serving.
        let err = start_gateway_on(&second, addr).expect_err("port is taken");
        assert!(err.contains(&format!("bind {addr}")), "{err}");
        // The text `ant_stop_gateway`'s docs tell hosts to match on.
        #[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
        assert!(err.contains("already in use"), "{err}");
        assert!(second.gateway_task.lock().unwrap().is_none());
        let status = status_for_host(addr, "localhost");
        assert!(status.starts_with("http/1.1 200"), "{status}");

        // Stop frees the port before it returns: the next start binds
        // it straight away, with no retry.
        assert!(unsafe { ant_stop_gateway(&raw const first) });
        start_gateway_on(&second, addr).expect("port is free after stop");
        let status = status_for_host(addr, "localhost");
        assert!(status.starts_with("http/1.1 200"), "{status}");
        assert!(unsafe { ant_stop_gateway(&raw const second) });
        std::net::TcpListener::bind(addr).expect("port is free after the second stop");
    }

    /// `ant_stop_gateway` waits for the old socket to close while still
    /// holding the guard `ant_start_gateway` takes, so a start racing the
    /// stop on the same port waits it out instead of binding against the
    /// still-open socket. The runtime's only worker is kept busy so the
    /// aborted serve task can't be dropped at once, holding the stop in
    /// its wait while the racing start comes in.
    #[test]
    fn gateway_start_racing_a_stop_waits_for_the_old_socket() {
        let h = gateway_test_handle("gw-stop-start-race");
        let addr = start_test_gateway(&h);

        let (busy_tx, busy_rx) = std::sync::mpsc::channel();
        let blocker = h.runtime.spawn(async move {
            busy_tx.send(()).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(500));
        });
        busy_rx.recv().unwrap();

        let ptr = std::ptr::from_ref(&h) as usize;
        let stopper =
            std::thread::spawn(move || unsafe { ant_stop_gateway(ptr as *const AntHandle) });
        // Wait until the stop has taken the task: either it still holds
        // the guard (waiting), or it has already let go of it.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match h.gateway_task.try_lock() {
                Err(std::sync::TryLockError::WouldBlock) => break,
                Ok(slot) if slot.is_none() => break,
                Ok(_) => {}
                Err(std::sync::TryLockError::Poisoned(_)) => panic!("poisoned"),
            }
            assert!(std::time::Instant::now() < deadline, "stop never ran");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let started = start_gateway_on(&h, addr);
        assert!(stopper.join().unwrap(), "a running gateway was stopped");
        started.expect("a start racing the stop binds once the old socket is closed");
        let status = status_for_host(addr, "localhost");
        assert!(status.starts_with("http/1.1 200"), "{status}");
        assert!(unsafe { ant_stop_gateway(&raw const h) });
        h.runtime.block_on(blocker).unwrap();
    }

    /// A keep-alive connection opened before `ant_stop_gateway` must not
    /// outlive the stop: axum serves each connection on its own task, so
    /// it would otherwise keep answering through the old router (old
    /// CORS list, old allowed hosts) after a restart with new settings.
    #[test]
    fn gateway_stop_closes_open_keep_alive_connections() {
        use std::io::{Read, Write};
        let h = gateway_test_handle("gw-stop-keepalive");
        set_cors(&raw const h, &["https://app.example"]).expect("set cors");
        let addr = start_test_gateway(&h);

        let request = "GET /health HTTP/1.1\r\nHost: localhost\r\n\
                       Origin: https://app.example\r\n\r\n";
        let mut stream = std::net::TcpStream::connect(addr).expect("connect");
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut buf = [0u8; 8192];
        let n = stream.read(&mut buf).expect("first response");
        let first = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
        assert!(first.starts_with("http/1.1 200"), "{first}");
        assert!(
            first.contains("access-control-allow-origin: https://app.example"),
            "{first}"
        );

        // Stop closes the idle connection (dropping the serve future
        // starts hyper's graceful shutdown on every connection task, a
        // scheduler hop after stop returns): the old socket reads EOF.
        assert!(unsafe { ant_stop_gateway(&raw const h) });
        match stream.read(&mut buf) {
            Ok(0) => {}
            Ok(n) => panic!("unexpected bytes after stop: {:?}", &buf[..n]),
            Err(e) => assert!(
                e.kind() == std::io::ErrorKind::ConnectionReset,
                "old connection not closed after stop: {e}"
            ),
        }

        // Narrow the CORS list across a restart on the same port.
        set_cors(&raw const h, &[]).expect("clear cors");
        start_gateway_on(&h, addr).expect("restart on the same port");

        // The old connection is gone: a second request on it gets no
        // answer from the old router (EOF, or a reset/broken pipe).
        let _ = stream.write_all(request.as_bytes());
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
        let rest = String::from_utf8_lossy(&rest).to_ascii_lowercase();
        assert!(
            !rest.contains("http/1.1"),
            "a pre-stop keep-alive connection answered after the restart:\n{rest}"
        );
        assert!(unsafe { ant_stop_gateway(&raw const h) });
    }

    #[test]
    fn set_gateway_cors_rejects_bad_input_without_changing_the_list() {
        let h = gateway_test_handle("gw-cors-bad-input");
        set_cors(&raw const h, &["https://app.example"]).expect("set cors");

        let good = std::ffi::CString::new("null").unwrap();
        let ptrs = [good.as_ptr(), std::ptr::null()];
        let mut err: *mut c_char = std::ptr::null_mut();
        assert!(!unsafe { ant_set_gateway_cors(&raw const h, ptrs.as_ptr(), 2, &raw mut err) });
        assert!(unsafe { take_err(err) }.contains("origin 1 is null"));

        let bad = [0xffu8, 0];
        let ptrs = [bad.as_ptr().cast::<c_char>()];
        let mut err: *mut c_char = std::ptr::null_mut();
        assert!(!unsafe { ant_set_gateway_cors(&raw const h, ptrs.as_ptr(), 1, &raw mut err) });
        assert!(unsafe { take_err(err) }.contains("not valid UTF-8"));

        let mut err: *mut c_char = std::ptr::null_mut();
        assert!(!unsafe {
            ant_set_gateway_cors(std::ptr::null(), std::ptr::null(), 0, &raw mut err)
        });
        assert!(unsafe { take_err(err) }.contains("null handle"));

        assert_eq!(
            *h.gateway_cors.lock().unwrap(),
            vec!["https://app.example".to_string()]
        );
    }

    #[test]
    fn account_switch_parks_the_previous_accounts_state() {
        let dir = scratch_dir("account-switch");
        let a = [0xaau8; 20];
        let b = [0xbbu8; 20];

        // Account A runs once and leaves a plan + chequebook behind,
        // plus its ledger's fresh-chequebook list (FFI-06, issue #304).
        bind_account_state(&dir, &a).expect("bind A");
        seed_account_state(&dir);
        let fresh = "pushsync_outbound.json.fresh";
        std::fs::write(dir.join(fresh), b"A's fresh chequebook").expect("write fresh");

        // Account B is restored onto the same device. None of A's state
        // may still be at the canonical paths B's node reads.
        bind_account_state(&dir, &b).expect("bind B");
        for name in ACCOUNT_SCOPED_ENTRIES {
            assert!(
                !dir.join(name).exists(),
                "{name} must not be visible to the new account",
            );
        }
        // The outbound ledger's cheque journal goes with it (#140).
        assert!(!dir.join("pushsync_outbound.json.journal").exists());
        // Parked, not destroyed: A can still be restored.
        let parked = dir
            .join(ACCOUNT_PARK_DIR)
            .join(format!("0x{}", hex::encode(a)));
        assert!(parked.join("postage").join("batch.bin").exists());
        assert!(parked.join("chequebook.json").exists());
        assert_eq!(
            std::fs::read(parked.join(fresh)).expect("A's fresh list is parked"),
            b"A's fresh chequebook",
        );

        // Switching back hands A its own state again, and parks B's.
        // B never wrote a fresh list, so it has none to park.
        seed_account_state(&dir);
        bind_account_state(&dir, &a).expect("bind A again");
        assert!(dir.join("postage").join("batch.bin").exists());
        assert!(dir.join("chequebook.json").exists());
        assert_eq!(
            std::fs::read(dir.join(fresh)).expect("A's fresh list is restored"),
            b"A's fresh chequebook",
        );
        assert!(!parked.exists(), "A's park dir is emptied on adopt");
        let parked_b = dir
            .join(ACCOUNT_PARK_DIR)
            .join(format!("0x{}", hex::encode(b)));
        assert!(parked_b.join("chequebook.json").exists());
        assert!(!parked_b.join(fresh).exists(), "B had no fresh list");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An account switch takes the outbound cheque ledger's files away
    /// from a ledger of the previous account still open in this process
    /// (its node's shutdown is bounded): it writes nothing more, so
    /// neither it nor its background compaction or close-time fold can
    /// land on the next account's files at the same path (PR #141 R2-F1).
    #[test]
    fn an_account_switch_retires_the_previous_accounts_open_ledger() {
        use ant_p2p::swap::OutboundLedger;
        let dir = scratch_dir("account-switch-ledger");
        let (a, b) = ([0xa5u8; 20], [0xb5u8; 20]);
        let ledger = dir.join("pushsync_outbound.json");
        bind_account_state(&dir, &a).expect("bind A");
        let old = OutboundLedger::open(Some(ledger.clone()), [0xca; 20]);
        old.record_issued(&[0x11; 20], 5u64.into()).expect("A pays");

        bind_account_state(&dir, &b).expect("bind B");
        old.record_issued(&[0x11; 20], 6u64.into())
            .expect_err("the previous account's ledger is retired");
        drop(old);
        for name in ACCOUNT_SCOPED_ENTRIES {
            assert!(!dir.join(name).exists(), "{name} written after the switch");
        }
        // A's figures went with A, and come back with it.
        bind_account_state(&dir, &a).expect("bind A again");
        let back = OutboundLedger::open(Some(ledger), [0xca; 20]);
        assert_eq!(back.cumulative_for(&[0x11; 20]), 5u64.into());
        back.record_issued(&[0x11; 20], 7u64.into())
            .expect("A pays again");
        drop(back);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_restored_account_does_not_inherit_the_previous_plan() {
        // The path the node actually takes at startup, with a real
        // postage store: account A's batch must not be reloaded into
        // account B's issuer registry (B's key would sign stamps over a
        // batch A owns, and every peer would drop them), and must come
        // back intact when A is restored.
        let dir = scratch_dir("account-issuers");
        let (a, b) = ([0x44u8; 20], [0x55u8; 20]);
        let batch = [0x66u8; 32];

        bind_account_state(&dir, &a).expect("bind A");
        let postage = dir.join("postage");
        std::fs::create_dir_all(&postage).expect("create postage dir");
        drop(
            ant_postage::StampIssuer::open_or_new(
                postage.join(format!("{}.bin", hex::encode(batch))),
                batch,
                20,
                16,
                false,
            )
            .expect("create batch store"),
        );
        assert!(drive::reload_persisted_issuers(&postage).contains_key(&batch));

        bind_account_state(&dir, &b).expect("bind B");
        assert!(
            drive::reload_persisted_issuers(&postage).is_empty(),
            "the restored account must not stamp against the previous account's batch",
        );

        bind_account_state(&dir, &a).expect("bind A again");
        assert!(
            drive::reload_persisted_issuers(&postage).contains_key(&batch),
            "restoring the original account must return its plan",
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn same_account_restart_leaves_state_in_place() {
        let dir = scratch_dir("account-restart");
        let a = [0x11u8; 20];
        bind_account_state(&dir, &a).expect("first start");
        seed_account_state(&dir);
        bind_account_state(&dir, &a).expect("restart");
        assert!(dir.join("postage").join("batch.bin").exists());
        assert!(dir.join("chequebook.json").exists());
        assert!(
            !dir.join(ACCOUNT_PARK_DIR).exists(),
            "a plain restart must not move anything",
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_data_dir_without_a_marker_keeps_its_state() {
        // Upgrade path: state written before the marker existed belongs
        // to the account starting now (that build had no way to change
        // the key under a fixed data dir).
        let dir = scratch_dir("account-legacy");
        seed_account_state(&dir);
        bind_account_state(&dir, &[0x22u8; 20]).expect("adopt legacy state");
        assert!(dir.join("postage").join("batch.bin").exists());
        assert!(dir.join(ACCOUNT_MARKER_FILE).exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_marker_parks_state_as_unattributable() {
        let dir = scratch_dir("account-corrupt");
        seed_account_state(&dir);
        std::fs::write(dir.join(ACCOUNT_MARKER_FILE), b"{ truncated").expect("corrupt marker");
        bind_account_state(&dir, &[0x33u8; 20]).expect("bind over corrupt marker");
        assert!(
            !dir.join("chequebook.json").exists(),
            "state we can't attribute must not be adopted",
        );
        assert!(dir
            .join(ACCOUNT_PARK_DIR)
            .join(UNKNOWN_ACCOUNT)
            .join("chequebook.json")
            .exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_marker_that_cannot_be_read_fails_the_start_instead_of_parking() {
        // A read *failure* (as opposed to a marker whose contents are
        // corrupt) says nothing about who the state belongs to. Parking
        // it as unattributable would be one-way: adopt only ever looks
        // at `accounts/<own address>`, so the account's own plan and
        // chequebook would never come back, and the next buy would
        // deploy a second chequebook. Fail the start; the next one can
        // read the marker and comes up intact.
        let dir = scratch_dir("account-unreadable");
        seed_account_state(&dir);
        // A directory where the marker belongs: `read` fails with
        // EISDIR, not NotFound, on every platform we ship.
        std::fs::create_dir(dir.join(ACCOUNT_MARKER_FILE)).expect("marker as a dir");

        let err = bind_account_state(&dir, &[0x77u8; 20]).expect_err("must not succeed");
        assert!(
            err.to_string().contains("account marker"),
            "unhelpful error: {err}",
        );
        assert!(
            dir.join("chequebook.json").exists() && dir.join("postage").join("batch.bin").exists(),
            "the account's own state must stay where it is",
        );
        assert!(
            !dir.join(ACCOUNT_PARK_DIR).exists(),
            "nothing may be parked on an unreadable marker",
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A [`test_handle`] with a real disk cache (`cap` or the default)
    /// in a fresh scratch dir, boxed like `ant_init` returns it. Free
    /// with `ant_shutdown`; remove the returned dir after.
    pub(crate) fn cache_test_handle(tag: &str, cap: Option<u64>) -> (*mut AntHandle, PathBuf) {
        let dir = scratch_dir(tag);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build runtime");
        let mut h = test_handle(runtime, &dir);
        h.disk_cache = Some(cache::open_disk_cache(&dir, cap).expect("open disk cache"));
        h.memory_cache = Arc::new(InMemoryChunkCache::with_default_capacity());
        (Box::into_raw(Box::new(h)), dir)
    }

    /// `ant_stream_read` with `len == 0` returns 0 without building a
    /// slice over `dst`, so a null `dst` is fine (audit FFI-03, issue
    /// #289). Before the fix this reached `from_raw_parts_mut(NULL, 0)`.
    #[test]
    fn stream_read_of_zero_bytes_into_null_returns_zero() {
        let runtime = Runtime::new().expect("runtime");
        let (cmd_tx, _cmd_rx) = mpsc::channel(1);
        let stream = Box::into_raw(Box::new(AntStream::for_test(
            runtime.handle().clone(),
            cmd_tx,
            100,
        )));
        let mut err: *mut c_char = std::ptr::null_mut();
        let n = unsafe { ant_stream_read(stream, 0, 0, std::ptr::null_mut(), &raw mut err) };
        assert_eq!(n, 0);
        assert!(err.is_null());
        unsafe { ant_stream_close(stream) };
    }

    /// A handle over `runtime` with everything else inert — enough for
    /// the [`ant_shutdown`] contract, which only touches the runtime.
    fn test_handle(runtime: Runtime, data_dir: &Path) -> AntHandle {
        let (cmd_tx, _cmd_rx) = mpsc::channel(1);
        let (_status_tx, status_rx) = watch::channel(StatusSnapshot::default());
        AntHandle {
            runtime,
            cmd_tx,
            status_rx,
            progress: Mutex::new(DownloadProgressState::default()),
            cancel_flag: AtomicBool::new(false),
            cancel_notify: Notify::new(),
            verify_cancel: Arc::new(AtomicBool::new(false)),
            signing_secret: [0u8; SECP256K1_SECRET_LEN],
            eth: [0u8; 20],
            data_dir: data_dir.to_path_buf(),
            disk_cache: None,
            memory_cache: Arc::new(InMemoryChunkCache::new(8)),
            gateway_task: Mutex::new(None),
            gateway_cors: Mutex::new(Vec::new()),
            gateway_allowed_hosts: Mutex::new(Vec::new()),
            bench: Mutex::new(None),
            publisher: Mutex::new(None),
            announcing: AtomicBool::new(false),
            #[cfg(feature = "chain")]
            chain_transport: Arc::new(chain_transport::HostChainTransport::new()),
            #[cfg(feature = "chain")]
            unverified_logs: std::sync::Mutex::new(None),
            #[cfg(feature = "chain")]
            chain_init: Arc::new(drive::ChainInit::new(Arc::new(UploadRuntime {
                issuers: Mutex::new(std::collections::HashMap::new()),
                stamp_key: [0u8; SECP256K1_SECRET_LEN],
                batch_owner: [0u8; 20],
                postage_dir: data_dir.join("postage"),
            }))),
            #[cfg(feature = "chain")]
            gateway_chequebook: ant_gateway::ChequebookSlot::default(),
        }
    }

    /// A host without the gateway reads the node's settlement state —
    /// capability, the `swap-enable` switch, whether it pays — from
    /// `ant_swap_status` (Freedom's wallet UI), live from the status the
    /// node loop publishes; a deposit amount that isn't a positive integer
    /// is refused before anything touches the chain.
    #[test]
    fn swap_status_and_deposit_amount_for_hosts() {
        let dir = scratch_dir("swap-status");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("build runtime");
        let mut h = test_handle(runtime, &dir);
        let (status_tx, status_rx) = watch::channel(StatusSnapshot::default());
        h.status_rx = status_rx;
        let handle = Box::into_raw(Box::new(h));
        let read = || -> serde_json::Value {
            let mut err = std::ptr::null_mut();
            let raw = unsafe { ant_swap_status(handle, &raw mut err) };
            assert!(!raw.is_null());
            let json = unsafe { CStr::from_ptr(raw) }.to_str().unwrap().to_string();
            unsafe { ant_free_string(raw) };
            serde_json::from_str(&json).unwrap()
        };
        let v = read();
        assert_eq!(v["swap_switch"], true);
        assert_eq!(v["swap_enabled"], true, "bee's switch, on by default");
        assert_eq!(v["paying"], false);
        assert_eq!(v["persisted"], false);
        assert_eq!(v["supported"], cfg!(feature = "chain"));
        status_tx.send_modify(|s| {
            s.settlement = ant_control::SettlementInfo {
                swap_enabled: false,
                chequebook: Some("0xcb".into()),
                paying: false,
                ..Default::default()
            };
        });
        let v = read();
        assert_eq!(v["swap_enabled"], false);
        assert_eq!(v["chequebook"], "0xcb");

        let rpc = CString::new("http://127.0.0.1:1").unwrap();
        let take_err = |raw: *mut c_char, err: *mut c_char, what: &str| {
            assert!(raw.is_null(), "{what} accepted");
            let msg = unsafe { CStr::from_ptr(err) }.to_str().unwrap().to_string();
            unsafe { ant_free_string(err) };
            msg
        };
        let zero = CString::new("0").unwrap();
        for bad in ["0", "abc", "-5", ""] {
            let amount = CString::new(bad).unwrap();
            let mut err = std::ptr::null_mut();
            let raw = unsafe {
                ant_storage_settlement_topup_amount(
                    handle,
                    rpc.as_ptr(),
                    amount.as_ptr(),
                    zero.as_ptr(),
                    &raw mut err,
                )
            };
            let msg = take_err(raw, err, bad);
            assert!(msg.contains("positive integer"), "{bad:?}: {msg}");
            let mut err = std::ptr::null_mut();
            let raw = unsafe {
                ant_storage_settlement_deposit_amount(
                    handle,
                    rpc.as_ptr(),
                    amount.as_ptr(),
                    &raw mut err,
                )
            };
            let msg = take_err(raw, err, bad);
            assert!(msg.contains("positive integer"), "{bad:?}: {msg}");
        }
        // #305: the swap cap must be a wei amount, or nothing runs.
        #[cfg(feature = "chain")]
        for bad in ["lots", "-1", ""] {
            let (amount, max) = (CString::new("5").unwrap(), CString::new(bad).unwrap());
            let mut err = std::ptr::null_mut();
            let raw = unsafe {
                ant_storage_settlement_topup_amount(
                    handle,
                    rpc.as_ptr(),
                    amount.as_ptr(),
                    max.as_ptr(),
                    &raw mut err,
                )
            };
            let msg = take_err(raw, err, bad);
            assert!(msg.contains("invalid max_xdai_wei"), "{bad:?}: {msg}");
            let mut err = std::ptr::null_mut();
            let raw = unsafe {
                ant_storage_settlement_topup(handle, rpc.as_ptr(), max.as_ptr(), &raw mut err)
            };
            let msg = take_err(raw, err, bad);
            assert!(msg.contains("invalid max_xdai_wei"), "{bad:?}: {msg}");
        }
        unsafe { ant_shutdown(handle) };
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn shutdown_does_not_return_while_a_task_is_still_persisting() {
        // Restore is `ant_shutdown(A)` then `ant_init(B)` over one data
        // dir. If a task of A's is still inside its checkpoint persist
        // (`create_dir_all` + write + rename) when shutdown returns, it
        // recreates A's canonical files *after* B's `bind_account_state`
        // parked them: A's state is then attributed to B, and the next
        // switch back to A aborts in `move_account_entries`.
        let dir = scratch_dir("shutdown-drain");
        let checkpoint = dir.join("postage").join("late.bin");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("build runtime");
        let target = checkpoint.clone();
        runtime.spawn(async move {
            // Sync from here on, exactly like the real persist: nothing
            // for a cancel to land on until it has finished.
            std::thread::sleep(Duration::from_millis(300));
            std::fs::create_dir_all(target.parent().expect("parent")).expect("create dir");
            std::fs::write(&target, b"late").expect("write checkpoint");
        });
        // Let the task reach the worker before we tear the runtime down.
        std::thread::sleep(Duration::from_millis(100));

        let handle = Box::into_raw(Box::new(test_handle(runtime, &dir)));
        unsafe { ant_shutdown(handle) };

        assert!(
            checkpoint.exists(),
            "ant_shutdown returned while a task was still writing to the data dir",
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Local pipeline mode (no `batch_id`): no gateway, no batch, no
    /// network — the loop runs entirely on the runtime.
    fn bench_config(label: &str, duration_s: u64) -> CString {
        CString::new(format!(
            r#"{{"label":"{label}","duration_s":{duration_s},"warmup_s":0,"segment_ms":200,"bitrate_kbps":64,"max_in_flight":2}}"#
        ))
        .expect("config json")
    }

    fn bench_slot(handle: *const AntHandle) -> Option<Arc<bench::BenchRun>> {
        unsafe { &*handle }
            .bench
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    #[test]
    fn bench_stop_does_not_clear_a_run_it_did_not_stop() {
        // `ant_bench_stop` waits for the cancelled run to settle and then
        // frees the slot. If it frees whatever is *in* the slot rather
        // than the run it stopped, a start that legitimately lands inside
        // that wait (run 1 has settled, so the "already running" check
        // passes) is orphaned: run 2 keeps publishing for its whole
        // duration with nobody holding its handle, and the next start
        // sees an empty slot and adds a second publisher on one uplink.
        let dir = scratch_dir("bench-stop-race");
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("build runtime");
        let handle = Box::into_raw(Box::new(test_handle(runtime, &dir)));

        let first = bench_config("race-first", 30);
        assert!(
            unsafe { ant_bench_start(handle, first.as_ptr(), std::ptr::null_mut()) },
            "first start",
        );
        let run1 = bench_slot(handle).expect("run 1 in the slot");

        // The stopper cancels run 1 and then sits in its settle poll.
        let stopper = {
            let addr = handle as usize;
            std::thread::spawn(move || {
                let report =
                    unsafe { ant_bench_stop(addr as *const AntHandle, std::ptr::null_mut()) };
                assert!(!report.is_null(), "stop must return run 1's report");
                unsafe { ant_free_string(report) };
            })
        };
        // Give it time to take its clone of run 1 and cancel it. Run 1
        // only settles at its next 200 ms segment boundary, so we are
        // polling below well before it does.
        std::thread::sleep(Duration::from_millis(100));

        // The moment run 1 has settled, a second start is legitimate —
        // and it lands inside the stopper's poll window.
        while !run1.is_finished() {
            std::thread::sleep(Duration::from_millis(1));
        }
        let second = bench_config("race-second", 30);
        assert!(
            unsafe { ant_bench_start(handle, second.as_ptr(), std::ptr::null_mut()) },
            "second start once run 1 settled",
        );
        let run2 = bench_slot(handle).expect("run 2 in the slot");
        assert!(!Arc::ptr_eq(&run1, &run2), "run 2 must be a fresh run");

        stopper.join().expect("stopper thread");

        assert!(
            bench_slot(handle).is_some_and(|cur| Arc::ptr_eq(&cur, &run2)),
            "stop released the slot of a run it never stopped: run 2 is orphaned",
        );
        let third = bench_config("race-third", 30);
        let mut err: *mut c_char = std::ptr::null_mut();
        let admitted = unsafe { ant_bench_start(handle, third.as_ptr(), &raw mut err) };
        if !err.is_null() {
            unsafe { ant_free_string(err) };
        }
        assert!(
            !admitted,
            "a third start was admitted while run 2 is still publishing",
        );

        run2.cancel();
        while !run2.is_finished() {
            std::thread::sleep(Duration::from_millis(1));
        }
        unsafe { ant_shutdown(handle) };
        let _ = std::fs::remove_dir_all(&dir);
    }

    // ParsedRef doesn't derive Debug because [u8; 32] wouldn't print
    // usefully; provide it locally for the test diagnostics above.
    impl std::fmt::Debug for ParsedRef {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Bytes(root) => write!(f, "Bytes(0x{})", hex::encode(root)),
                Self::Bzz { root, path } => {
                    write!(f, "Bzz(0x{}, {path:?})", hex::encode(root))
                }
            }
        }
    }

    /// `include/ant.h` is hand-written C, and C block comments don't
    /// nest. A "/*" inside one (easy to type in an example such as a
    /// wildcard origin with its scheme) is a `-Wcomment` warning, which
    /// `FreedomMobile`'s `-Werror` module smoke turns into a failed iOS
    /// build; v0.5.50 shipped one. Checked here so the Rust gate catches
    /// it without a C toolchain.
    #[test]
    fn header_block_comments_contain_no_comment_opener() {
        assert_eq!(
            nested_comment_openers(include_str!("../include/ant.h")),
            Vec::<usize>::new(),
            "ant.h has '/*' inside a block comment on these lines (rephrase, e.g. keep the \
             scheme's \"//\" away from a \"*\")",
        );
        // The checker itself: finds the nesting, ignores line comments
        // and a comment's own closer.
        assert_eq!(
            nested_comment_openers("/* ok */\n/**\n * \"https://*.x\"\n */\n// a/*b\n"),
            vec![3]
        );
        assert_eq!(
            nested_comment_openers("/* a */ int x; /* b */\n/*/ c */\n"),
            [] as [usize; 0]
        );
    }

    /// 1-based line numbers where "/*" appears inside a block comment.
    fn nested_comment_openers(src: &str) -> Vec<usize> {
        let mut found = Vec::new();
        let mut in_block = false;
        for (n, line) in src.lines().enumerate() {
            let mut rest = line;
            loop {
                if in_block {
                    let close = rest.find("*/");
                    match rest.find("/*") {
                        Some(open) if close.is_none_or(|c| open < c) => {
                            found.push(n + 1);
                            rest = &rest[open + 2..];
                        }
                        _ => match close {
                            Some(c) => {
                                in_block = false;
                                rest = &rest[c + 2..];
                            }
                            None => break,
                        },
                    }
                } else {
                    let line_comment = rest.find("//");
                    match rest.find("/*") {
                        Some(open) if line_comment.is_none_or(|l| open < l) => {
                            in_block = true;
                            // "/*/" opens a comment: its "*" isn't a closer.
                            rest = &rest[open + 2..];
                        }
                        _ => break,
                    }
                }
            }
        }
        found.dedup();
        found
    }
}
