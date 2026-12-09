//! Host-provided chain transport for embedded hosts (issue #77).
//!
//! An iOS/Android host that already runs a *verified* chain source —
//! Freedom's embedded Myotis light client, a Colibri stateless verifier,
//! an RPC quorum — can serve ant's Gnosis JSON-RPC requests from it
//! instead of ant trusting one pinned URL. [`ant_set_chain_transport`]
//! installs a C callback; everything else about ant's chain behaviour is
//! unchanged, including the set of requests it issues.
//!
//! ## Why a blocking callback rather than an async correlation-id queue
//!
//! The issue allowed either. A blocking callback wins here because
//! `ChainClient`'s seam already runs the transport on the runtime's
//! blocking pool (`spawn_blocking`), so a host that blocks — a Merkle
//! proof verification, a lock, a nested runtime `block_on` — starves
//! nothing, and there is no correlation-id state to leak if the host
//! never answers. (A caller that gives up on a call, like the funds
//! refresh after its 60 s timeout, can't take the blocking thread back
//! until the host returns; that refresh starts no new read meanwhile, so
//! a hung host holds one thread per refresh, not one per attempt.) It
//! also keeps the C surface to two symbols and no ant-owned queue, which
//! is what the reporters sketched.

use crate::AntHandle;
use std::ffi::{c_char, c_int, c_void};
#[cfg(feature = "chain")]
use std::ffi::{CStr, CString};

#[cfg(feature = "chain")]
extern "C" {
    /// `free(3)`. The host's response body is `malloc`'d on its side and
    /// released here — see [`ant_set_chain_transport`].
    fn free(ptr: *mut c_void);
}

/// Host-provided JSON-RPC transport callback.
///
/// Receives a complete JSON-RPC request body and returns a `malloc`'d
/// JSON-RPC response body, or `NULL` for "can't serve".
pub type AntChainTransportFn =
    Option<unsafe extern "C" fn(request_json: *const c_char, host_ctx: *mut c_void) -> *mut c_char>;

/// The transport was installed (or cleared).
pub const ANT_CHAIN_TRANSPORT_OK: c_int = 0;
/// `handle` was `NULL`.
pub const ANT_CHAIN_TRANSPORT_NULL_HANDLE: c_int = -1;
/// This build has no chain support (`ant-ffi`'s `chain` feature is off),
/// so there are no chain requests to route. Nothing was installed.
pub const ANT_CHAIN_TRANSPORT_UNSUPPORTED: c_int = -2;

/// The host's opaque context pointer.
///
/// Opaque to ant: never dereferenced, only handed back to the callback.
/// The `Send`/`Sync` promise is the host's: `ant.h`'s threading section
/// requires `host_ctx` to be safe to use from any thread, because the
/// callback runs on ant's blocking pool and may be invoked concurrently
/// from several of those threads.
#[cfg(feature = "chain")]
struct HostCtx(*mut c_void);

#[cfg(feature = "chain")]
unsafe impl Send for HostCtx {}
#[cfg(feature = "chain")]
unsafe impl Sync for HostCtx {}

/// One installed `(callback, host_ctx)` pair.
#[cfg(feature = "chain")]
struct Installed {
    call: unsafe extern "C" fn(*const c_char, *mut c_void) -> *mut c_char,
    ctx: HostCtx,
}

/// The transport *slot*, adapted to [`ant_chain::ChainTransport`].
///
/// One slot lives on the handle for its whole life and every chain
/// client — including the one the in-process gateway captures once at
/// `ant_start_gateway` — shares that single `Arc`, whether or not a
/// callback is installed in it. The installed callback sits behind an
/// `RwLock` *inside* it, so [`ant_set_chain_transport`] is what makes a
/// captured client start or stop calling the host, not the client being
/// rebuilt. Two properties the C contract depends on follow from that:
///
/// * an install/replace/clear is effective **everywhere at once** — an
///   already-built client (gateway, in-flight `ant_storage_*`) sees the
///   new slot contents, so a transport installed after the gateway
///   started serves it too (issue #303), and an empty or cleared slot is
///   can't-serve, which falls back to the configured URL exactly as if
///   none were installed; and
/// * a clear/replace **drains** — [`Self::serve`] holds the read lock
///   across the host call, so the write lock waits for every in-flight
///   callback to return. Once `ant_set_chain_transport` returns, no
///   thread is inside the old callback and none can enter it again, so
///   the host may free `host_ctx`.
#[cfg(feature = "chain")]
pub(crate) struct HostChainTransport {
    installed: std::sync::RwLock<Option<Installed>>,
}

#[cfg(feature = "chain")]
impl HostChainTransport {
    /// An empty slot: every chain request goes to the configured URL.
    pub(crate) fn new() -> Self {
        Self {
            installed: std::sync::RwLock::new(None),
        }
    }

    /// Install, replace, or (with `transport == None`) clear the
    /// callback. Returns whether one is installed afterwards.
    ///
    /// Blocks until every in-flight callback has returned — that is the
    /// drain the `host_ctx` lifetime contract rests on.
    pub(crate) fn set(&self, transport: AntChainTransportFn, host_ctx: *mut c_void) -> bool {
        // Poison-tolerant so a panic elsewhere can't wedge chain reads
        // (or unwind out of the `extern "C"` caller and abort the host).
        let mut slot = self
            .installed
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = transport.map(|call| Installed {
            call,
            ctx: HostCtx(host_ctx),
        });
        slot.is_some()
    }
}

#[cfg(feature = "chain")]
impl ant_chain::ChainTransport for HostChainTransport {
    fn serve(&self, request_json: &str) -> Option<String> {
        // An interior NUL can't cross a C string boundary. Ant never
        // builds one (the request is `serde_json`'s own output), but
        // degrade to can't-serve rather than panicking in a callback.
        let request = CString::new(request_json).ok()?;
        // Held across the whole host call: `set` (install / replace /
        // clear) takes the write lock, so it cannot return while this
        // callback is running with the `host_ctx` the host is about to
        // free.
        let slot = self
            .installed
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Cleared (or never installed) -> can't serve, and ant falls
        // back to the configured URL.
        let installed = slot.as_ref()?;
        // SAFETY: `call` and `ctx` came from the host through
        // `ant_set_chain_transport`, which documents both as valid until
        // the transport is replaced/cleared — and a replace/clear blocks
        // on the write lock this read guard holds off. `request` is a
        // live NUL-terminated buffer for the duration of the call.
        let raw = unsafe { (installed.call)(request.as_ptr(), installed.ctx.0) };
        if raw.is_null() {
            return None; // can't serve -> ant falls back to the URL
        }
        // SAFETY: non-null return, documented as a NUL-terminated,
        // `malloc`'d buffer owned by ant from here on.
        let body = unsafe { CStr::from_ptr(raw) }
            .to_str()
            .ok()
            .map(ToString::to_string);
        // SAFETY: as above — released exactly once, before returning.
        unsafe { free(raw.cast::<c_void>()) };
        // Non-UTF-8 is not a JSON-RPC response; treat it as can't-serve
        // so a buggy host degrades to today's behaviour.
        body
    }
}

/// Install a host-provided JSON-RPC transport for every chain request
/// this handle makes — `eth_call`, `eth_getBalance`, `eth_getLogs`,
/// `eth_getTransactionReceipt`, `eth_sendRawTransaction`,
/// `eth_getTransactionCount`, `eth_blockNumber`, `eth_getCode`,
/// `eth_chainId`, and `eth_estimateGas`, which is sent before each
/// postage write (`createBatch`, `topUp`, `increaseDepth`; issue #350).
///
/// A host that doesn't serve `eth_estimateGas` answers it with an error,
/// as Freedom's bridge answers `-32601`: the estimate fails and the
/// postage write signs bee's 1,000,000 gas floor.
///
/// `transport` is called with a complete JSON-RPC request body and must
/// return either:
///
/// * a `malloc`'d, NUL-terminated JSON-RPC response body — ant takes
///   ownership and releases it with `free(3)`; or
/// * `NULL` to signal **can't serve**, in which case ant falls back to
///   the configured `gnosis_rpc` URL exactly as it would without a
///   transport installed.
///
/// A JSON-RPC `error` with code **-32000** (the retryable
/// "index doesn't cover this range yet" shape, carrying the backend's
/// covered window in `data`) also counts as can't-serve and falls back.
/// It is never surfaced to callers as an empty result — that would
/// silently truncate postage-batch discovery. Any other `error` is
/// treated as a genuine answer and returned to the caller. A -32000 on
/// `eth_sendRawTransaction` is the exception: it is returned to the
/// caller as is, never replayed against `gnosis_rpc`, so a signed
/// transaction never reaches a second endpoint that way.
///
/// **Emit -32000 only for a coverage gap.** geth and Nethermind also use
/// it as a catch-all for genuine failures (`nonce too low`, `already
/// known`, `insufficient funds …`, `replacement transaction
/// underpriced`, `execution reverted`), so a host forwarding backend
/// replies verbatim turns those into can't-serve and ant replays them
/// against `gnosis_rpc`, where the caller sees the fallback URL's answer
/// instead of the real one. Map any non-coverage failure to a different
/// code, or answer authoritatively.
///
/// **Transactions:** `eth_sendRawTransaction` must answer the hash of
/// the transaction it was given (keccak256 of the raw bytes), and an
/// `eth_getTransactionReceipt` result must carry that hash as
/// `transactionHash`. ant waits on the hash it computed itself (a
/// different `eth_sendRawTransaction` answer is logged and ignored) and
/// fails the write on a receipt naming another hash or none, so a relay
/// can't pass off another transaction's receipt (issue #284).
///
/// Pass `NULL` for `transport` to clear a previously-installed one.
/// `host_ctx` is opaque and simply handed back on every call.
///
/// Returns [`ANT_CHAIN_TRANSPORT_OK`] (0) on success,
/// [`ANT_CHAIN_TRANSPORT_NULL_HANDLE`] (-1) for a null handle, or
/// [`ANT_CHAIN_TRANSPORT_UNSUPPORTED`] (-2) when this build has no
/// chain support at all (the `chain` feature is off, so no chain
/// request exists to route).
///
/// **Threading:** the callback runs on ant's runtime blocking pool, so
/// blocking inside it is fine and expected. It may be invoked
/// concurrently from several such threads. Return within a minute: some
/// reads (the chequebook funds refresh) stop waiting after 60 s, but the
/// thread stays inside the callback until it returns, and that refresh
/// starts no new read until it does. A transaction's receipt wait takes
/// a slow answer whenever it comes before its deadline (60 s by
/// default) or up to 10 s past it, and asks no more while a call is
/// parked here.
///
/// **Ordering:** takes effect immediately, for the next chain request
/// of every caller: the storage / settlement calls (`ant_storage_*`,
/// including `ant_storage_settlement_*`, and `ant_deploy_chequebook`)
/// and the in-process gateway alike. The gateway (`ant_start_gateway`)
/// builds its chain wiring once at start, but every client in it reads
/// through the handle's one transport slot, so installing a transport
/// after the gateway started reaches its chain reader, after-buy and
/// chequebook-refused hooks and the chequebook funds watch without a
/// restart (issue #303). The background confirmation of a wallet scan
/// read from the unverified logs source, whose backoff reaches 30
/// minutes, is woken to try the new transport within a minute. Requests
/// that already went to the configured URL before the install are not
/// repeated through it; another background retry that already failed
/// tries again at its next backoff step. Replacing or
/// **clearing** a transport is effective everywhere at once in the same
/// way; see the lifetime rule below.
///
/// **Lifetime:** this call does not return until every in-flight
/// invocation of the *previous* callback has returned, and no new one
/// can start with the old `host_ctx` (a cleared slot falls back to the
/// configured `gnosis_rpc` URL). So the host may free `host_ctx` as
/// soon as this returns — including while a gateway is running. The
/// flip side: a callback that never returns wedges this call, and
/// calling `ant_set_chain_transport` *from inside* the callback
/// deadlocks. `ant_shutdown` performs the same drain before tearing the
/// runtime down.
///
/// # Safety
///
/// * `handle` must come from `ant_init` and must not have been passed
///   to `ant_shutdown`.
/// * `transport`, if non-null, must stay callable — and `host_ctx`
///   valid — until this function is called again to replace/clear it
///   (or `ant_shutdown` returns); both calls drain first, so no
///   callback is running once they return.
#[no_mangle]
pub unsafe extern "C" fn ant_set_chain_transport(
    handle: *mut AntHandle,
    transport: AntChainTransportFn,
    host_ctx: *mut c_void,
) -> c_int {
    // SAFETY: caller contract above.
    let Some(handle) = (unsafe { handle.as_ref() }) else {
        return ANT_CHAIN_TRANSPORT_NULL_HANDLE;
    };

    #[cfg(not(feature = "chain"))]
    {
        let _ = (handle, transport, host_ctx);
        ANT_CHAIN_TRANSPORT_UNSUPPORTED
    }

    #[cfg(feature = "chain")]
    {
        // Swaps the callback inside the handle's one shared slot, so
        // clients built earlier (the gateway's, an in-flight
        // `ant_storage_*`) see the change too — and blocks until any
        // in-flight callback has returned, which is what lets the host
        // free `host_ctx` once this returns.
        let installed = handle.chain_transport.set(transport, host_ctx);
        // The route every handle-built client reads through is the same
        // slot before and after, so nothing hands the unverified-history
        // confirmation a "new" client: wake it here, or one backed off to
        // its 30-minute cap would wait that out before trying the new
        // transport.
        handle.chain_init.transport_changed();
        tracing::info!(
            target: "ant-ffi",
            installed,
            "host chain transport updated",
        );
        ANT_CHAIN_TRANSPORT_OK
    }
}

#[cfg(all(test, feature = "chain"))]
mod tests {
    use super::*;
    use ant_chain::ChainTransport;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    // One counter per callback: the test binary runs tests in parallel,
    // so a shared counter would race between them.
    static ADAPTER_CALLS: AtomicUsize = AtomicUsize::new(0);
    static NULL_CALLS: AtomicUsize = AtomicUsize::new(0);
    static FFI_CALLS: AtomicUsize = AtomicUsize::new(0);
    static CAPTURED_CALLS: AtomicUsize = AtomicUsize::new(0);
    static SLOW_ENTERED: AtomicBool = AtomicBool::new(false);
    static SLOW_RETURNED: AtomicBool = AtomicBool::new(false);
    static SHUTDOWN_ENTERED: AtomicBool = AtomicBool::new(false);
    static SHUTDOWN_RETURNED: AtomicBool = AtomicBool::new(false);

    /// The host's side of one `eth_blockNumber`: checks the request and
    /// `malloc`s its reply, exactly as `ant.h` requires, so the `free(3)`
    /// on ant's side is the real contract. Counter-free so each callback
    /// below can keep its own count (tests run in parallel).
    unsafe fn block_number_reply(request: *const c_char, ctx: *mut c_void) -> *mut c_char {
        assert_eq!(ctx as usize, 0xBEEF);
        let req = unsafe { CStr::from_ptr(request) }.to_str().unwrap();
        assert!(req.contains("\"method\":\"eth_blockNumber\""), "{req}");
        malloc_cstr(r#"{"jsonrpc":"2.0","id":1,"result":"0x7b"}"#)
    }

    /// Stand-in for the host, on the adapter test's counter.
    unsafe extern "C" fn serving_host(request: *const c_char, ctx: *mut c_void) -> *mut c_char {
        ADAPTER_CALLS.fetch_add(1, Ordering::SeqCst);
        unsafe { block_number_reply(request, ctx) }
    }

    unsafe extern "C" fn cant_serve_host(
        _request: *const c_char,
        _ctx: *mut c_void,
    ) -> *mut c_char {
        NULL_CALLS.fetch_add(1, Ordering::SeqCst);
        std::ptr::null_mut()
    }

    /// Same contract as `serving_host`, on its own counter so the
    /// end-to-end test can assert exact call counts.
    unsafe extern "C" fn serving_host_ffi(request: *const c_char, ctx: *mut c_void) -> *mut c_char {
        FFI_CALLS.fetch_add(1, Ordering::SeqCst);
        unsafe { block_number_reply(request, ctx) }
    }

    /// Stands in for a gateway's captured client: same contract as
    /// `serving_host`, on its own counter.
    unsafe extern "C" fn serving_host_captured(
        request: *const c_char,
        ctx: *mut c_void,
    ) -> *mut c_char {
        CAPTURED_CALLS.fetch_add(1, Ordering::SeqCst);
        unsafe { block_number_reply(request, ctx) }
    }

    /// A host that is slow to answer — long enough for the test to call
    /// `ant_set_chain_transport(NULL)` while this call is in flight.
    unsafe extern "C" fn slow_host(request: *const c_char, ctx: *mut c_void) -> *mut c_char {
        SLOW_ENTERED.store(true, Ordering::SeqCst);
        std::thread::sleep(std::time::Duration::from_millis(300));
        let reply = unsafe { block_number_reply(request, ctx) };
        SLOW_RETURNED.store(true, Ordering::SeqCst);
        reply
    }

    /// `slow_host`'s twin, on its own flags, for the shutdown drain.
    unsafe extern "C" fn slow_host_shutdown(
        request: *const c_char,
        ctx: *mut c_void,
    ) -> *mut c_char {
        SHUTDOWN_ENTERED.store(true, Ordering::SeqCst);
        // Deliberately longer than `SHUTDOWN_GRACE`: past that the
        // runtime stops waiting and leaks the blocking thread, so only a
        // drain in `ant_shutdown` itself keeps the callback from
        // outliving the call.
        std::thread::sleep(crate::SHUTDOWN_GRACE + std::time::Duration::from_millis(1_500));
        let reply = unsafe { block_number_reply(request, ctx) };
        SHUTDOWN_RETURNED.store(true, Ordering::SeqCst);
        reply
    }

    extern "C" {
        fn malloc(size: usize) -> *mut c_void;
    }

    fn malloc_cstr(s: &str) -> *mut c_char {
        let bytes = s.as_bytes();
        // SAFETY: allocate len+1 and write the bytes plus the NUL.
        unsafe {
            let p = malloc(bytes.len() + 1).cast::<u8>();
            assert!(!p.is_null());
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), p, bytes.len());
            *p.add(bytes.len()) = 0;
            p.cast::<c_char>()
        }
    }

    /// The adapter hands the request over, takes ownership of the
    /// `malloc`'d reply (freeing it), and returns the body.
    #[test]
    fn adapter_round_trips_a_malloced_reply() {
        let t = HostChainTransport::new();
        t.set(Some(serving_host), 0xBEEF as *mut c_void);
        let out = t.serve(r#"{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}"#);
        assert_eq!(
            out.as_deref(),
            Some(r#"{"jsonrpc":"2.0","id":1,"result":"0x7b"}"#)
        );
        assert_eq!(ADAPTER_CALLS.load(Ordering::SeqCst), 1);
    }

    /// A `NULL` return is can't-serve, which `ant-chain` turns into a
    /// fall-through to the configured URL.
    #[test]
    fn null_reply_is_cant_serve() {
        let t = HostChainTransport::new();
        t.set(Some(cant_serve_host), std::ptr::null_mut());
        assert_eq!(t.serve(r#"{"method":"eth_blockNumber"}"#), None);
        assert_eq!(NULL_CALLS.load(Ordering::SeqCst), 1);
    }

    /// An empty slot is can't-serve too — that is what makes a cleared
    /// transport fall back to the configured URL for everyone holding
    /// the slot, rather than keep calling a freed `host_ctx`.
    #[test]
    fn empty_slot_is_cant_serve() {
        let t = HostChainTransport::new();
        assert_eq!(t.serve(r#"{"method":"eth_blockNumber"}"#), None);
    }

    /// The channel peers a test handle's node loop would own. Returned
    /// alongside the handle so the caller keeps them alive for the
    /// duration of the test.
    type NodePeers = (
        tokio::sync::mpsc::Receiver<ant_control::ControlCommand>,
        tokio::sync::watch::Sender<ant_control::StatusSnapshot>,
    );

    /// A handle with an inert node behind it — enough to exercise the
    /// chain wiring, which only touches the runtime and the transport
    /// slot.
    fn handle_for_test() -> (AntHandle, NodePeers) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let (cmd_tx, cmd_rx) = tokio::sync::mpsc::channel(1);
        let (status_tx, status_rx) =
            tokio::sync::watch::channel(ant_control::StatusSnapshot::default());
        let handle = AntHandle {
            runtime,
            cmd_tx,
            status_rx,
            progress: std::sync::Mutex::new(crate::DownloadProgressState::default()),
            cancel_flag: std::sync::atomic::AtomicBool::new(false),
            cancel_notify: tokio::sync::Notify::new(),
            verify_cancel: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            signing_secret: [0u8; 32],
            eth: [0u8; 20],
            data_dir: std::path::PathBuf::from("/nonexistent"),
            disk_cache: None,
            memory_cache: std::sync::Arc::new(ant_retrieval::InMemoryChunkCache::new(8)),
            gateway_task: std::sync::Mutex::new(None),
            gateway_cors: std::sync::Mutex::new(Vec::new()),
            gateway_allowed_hosts: std::sync::Mutex::new(Vec::new()),
            bench: std::sync::Mutex::new(None),
            publisher: std::sync::Mutex::new(None),
            announcing: std::sync::atomic::AtomicBool::new(false),
            chain_transport: std::sync::Arc::new(HostChainTransport::new()),
            unverified_logs: std::sync::Mutex::new(None),
            chain_init: std::sync::Arc::new(crate::drive::ChainInit::new(std::sync::Arc::new(
                ant_p2p::UploadRuntime {
                    issuers: std::sync::Mutex::new(std::collections::HashMap::new()),
                    stamp_key: [0u8; 32],
                    batch_owner: [0u8; 20],
                    postage_dir: std::path::PathBuf::from("/nonexistent/postage"),
                },
            ))),
            gateway_chequebook: ant_gateway::ChequebookSlot::default(),
        };
        (handle, (cmd_rx, status_tx))
    }

    /// `ant_set_chain_transport` wakes the handle's running
    /// unverified-history confirmation (install and clear alike), and
    /// leaves no wake behind when none runs (issue #303).
    #[test]
    fn ffi_set_wakes_a_running_confirmation() {
        let (mut handle, _peers) = handle_for_test();
        let woken = |handle: &AntHandle| {
            handle.runtime.block_on(async {
                tokio::time::timeout(
                    std::time::Duration::from_millis(50),
                    handle.chain_init.confirm_woken(),
                )
                .await
                .is_ok()
            })
        };
        let set = |handle: &mut AntHandle, transport: AntChainTransportFn| unsafe {
            ant_set_chain_transport(std::ptr::from_mut(handle), transport, 0xBEEF as *mut c_void)
        };

        assert_eq!(
            set(&mut handle, Some(serving_host_ffi)),
            ANT_CHAIN_TRANSPORT_OK
        );
        assert!(!woken(&handle), "no confirmation running: nothing to wake");

        handle.chain_init.set_confirm_running(true);
        assert_eq!(
            set(&mut handle, Some(serving_host_ffi)),
            ANT_CHAIN_TRANSPORT_OK
        );
        assert!(woken(&handle), "an install wakes the running confirmation");
        assert_eq!(set(&mut handle, None), ANT_CHAIN_TRANSPORT_OK);
        assert!(woken(&handle), "a clear wakes it too");
        handle.chain_init.set_confirm_running(false);
    }

    /// End-to-end through the real FFI entry point: once a host
    /// transport is installed, a `ChainClient` built the way every
    /// storage / settlement call builds one is answered by the host —
    /// with an unroutable URL underneath, so a fall-through would fail
    /// the call rather than quietly succeed.
    #[test]
    fn ffi_install_routes_a_real_chain_client() {
        let (mut handle, _peers) = handle_for_test();

        let rc = unsafe {
            ant_set_chain_transport(
                std::ptr::from_mut(&mut handle),
                Some(serving_host_ffi),
                0xBEEF as *mut c_void,
            )
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);

        let client = handle.chain_client("http://127.0.0.1:1");
        let block = handle
            .runtime
            .block_on(client.eth_block_number())
            .expect("the host serves this, so the dead URL is never used");
        assert_eq!(block, 0x7b);
        assert_eq!(FFI_CALLS.load(Ordering::SeqCst), 1);

        // Clearing puts the handle back on the URL path: the same call
        // now fails against the unroutable endpoint.
        let rc = unsafe {
            ant_set_chain_transport(std::ptr::from_mut(&mut handle), None, std::ptr::null_mut())
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);
        let client = handle.chain_client("http://127.0.0.1:1");
        assert!(handle.runtime.block_on(client.eth_block_number()).is_err());
        assert_eq!(
            FFI_CALLS.load(Ordering::SeqCst),
            1,
            "a cleared transport is not called again",
        );
    }

    /// The gateway captures its chain wiring once, at
    /// `ant_start_gateway`. Clearing the transport must stop *that*
    /// captured client from calling the host too — the host is allowed
    /// to free `host_ctx` as soon as the clear returns, so one more
    /// call through a stale capture is a use-after-free.
    #[test]
    fn clearing_stops_a_client_captured_before_the_clear() {
        let (mut handle, _peers) = handle_for_test();

        let rc = unsafe {
            ant_set_chain_transport(
                std::ptr::from_mut(&mut handle),
                Some(serving_host_captured),
                0xBEEF as *mut c_void,
            )
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);

        // What `ant_start_gateway` does: build the chain wiring once and
        // keep it for the life of the gateway.
        let captured = handle.chain_client("http://127.0.0.1:1");
        assert_eq!(
            handle.runtime.block_on(captured.eth_block_number()).ok(),
            Some(0x7b),
        );
        assert_eq!(CAPTURED_CALLS.load(Ordering::SeqCst), 1);

        // Host clears the transport and frees its `host_ctx`.
        let rc = unsafe {
            ant_set_chain_transport(std::ptr::from_mut(&mut handle), None, std::ptr::null_mut())
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);

        assert!(
            handle
                .runtime
                .block_on(captured.eth_block_number())
                .is_err(),
            "a cleared transport must fall back to the (dead) URL",
        );
        assert_eq!(
            CAPTURED_CALLS.load(Ordering::SeqCst),
            1,
            "a client captured before the clear must not call the freed host_ctx",
        );
    }

    /// Clearing must not return while a callback is still running with
    /// the old `host_ctx`: the host frees that pointer the moment
    /// `ant_set_chain_transport` returns.
    #[test]
    fn clearing_waits_for_an_in_flight_callback() {
        let (mut handle, _peers) = handle_for_test();

        let rc = unsafe {
            ant_set_chain_transport(
                std::ptr::from_mut(&mut handle),
                Some(slow_host),
                0xBEEF as *mut c_void,
            )
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);

        let client = handle.chain_client("http://127.0.0.1:1");
        let inflight = handle
            .runtime
            .spawn(async move { client.eth_block_number().await.is_ok() });

        // Wait until the host callback is actually inside its body.
        while !SLOW_ENTERED.load(Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }

        let rc = unsafe {
            ant_set_chain_transport(std::ptr::from_mut(&mut handle), None, std::ptr::null_mut())
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);
        assert!(
            SLOW_RETURNED.load(Ordering::SeqCst),
            "the clear returned while the host callback was still running with the old host_ctx",
        );

        assert!(handle.runtime.block_on(inflight).unwrap());
    }

    /// `ant_shutdown` is the other point where `ant.h` lets the host
    /// free `host_ctx`, and the runtime's shutdown grace *leaks* a
    /// blocking thread that outruns it — so the drain has to happen in
    /// `ant_shutdown` itself.
    #[test]
    fn shutdown_waits_for_an_in_flight_callback() {
        let (handle, _peers) = handle_for_test();
        let handle = Box::into_raw(Box::new(handle));

        let rc = unsafe {
            ant_set_chain_transport(handle, Some(slow_host_shutdown), 0xBEEF as *mut c_void)
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);

        // SAFETY: the handle is live until `ant_shutdown` below.
        let client = unsafe { (*handle).chain_client("http://127.0.0.1:1") };
        unsafe {
            (*handle)
                .runtime
                .spawn(async move { client.eth_block_number().await })
        };

        while !SHUTDOWN_ENTERED.load(Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }

        unsafe { crate::ant_shutdown(handle) };
        assert!(
            SHUTDOWN_RETURNED.load(Ordering::SeqCst),
            "ant_shutdown returned while the host callback was still running",
        );
    }

    static OWNER_CALLS: AtomicUsize = AtomicUsize::new(0);
    static CHAIN_INIT_OWNER_CALLS: AtomicUsize = AtomicUsize::new(0);

    /// A chain where every batch is gone: `batchOwner` reads the zero
    /// address. Anything else gets a JSON-RPC error.
    unsafe extern "C" fn every_batch_gone_host(
        request: *const c_char,
        _ctx: *mut c_void,
    ) -> *mut c_char {
        unsafe { batch_gone_reply(request, &OWNER_CALLS) }
    }

    /// [`every_batch_gone_host`] with its own call count, for a test
    /// that runs alongside the one counting [`OWNER_CALLS`].
    unsafe extern "C" fn every_batch_gone_host_for_chain_init(
        request: *const c_char,
        _ctx: *mut c_void,
    ) -> *mut c_char {
        unsafe { batch_gone_reply(request, &CHAIN_INIT_OWNER_CALLS) }
    }

    unsafe fn batch_gone_reply(request: *const c_char, owner_calls: &AtomicUsize) -> *mut c_char {
        let req: serde_json::Value =
            serde_json::from_str(unsafe { CStr::from_ptr(request) }.to_str().unwrap()).unwrap();
        let data = req["params"][0]["data"].as_str().unwrap_or_default();
        if !data.starts_with("0x2182ddb1") {
            // The chain init's other steps (rediscovery scan, chequebook
            // lookup): fail them, they aren't what this observes. No
            // panic here — it would unwind across `extern "C"`.
            return malloc_cstr(
                &serde_json::json!({"jsonrpc": "2.0", "id": req["id"],
                                    "error": {"code": -32601, "message": "unscripted"}})
                .to_string(),
            );
        }
        owner_calls.fetch_add(1, Ordering::SeqCst);
        malloc_cstr(
            &serde_json::json!({"jsonrpc": "2.0", "id": req["id"],
                                "result": format!("0x{}", "00".repeat(32))})
            .to_string(),
        )
    }

    /// Re-calling `ant_start_gateway` with an RPC while the gateway is
    /// already running still runs the chain init, and with it the
    /// pending persisted-batch check — that is how a host retries one
    /// whose first pass hit a dead RPC (e.g. on foreground), without an
    /// `ant_stop_gateway` first.
    #[test]
    fn idempotent_gateway_start_retries_the_persisted_batch_check() {
        let (mut handle, _peers) = handle_for_test();
        let batch = [0x77; 32];
        let dir = std::env::temp_dir().join(format!(
            "ant-idempotent-start-recheck-{}",
            std::process::id()
        ));
        let postage = dir.join("postage");
        std::fs::create_dir_all(&postage).unwrap();
        let issuer = ant_postage::StampIssuer::open_or_new(
            postage.join(format!("{}.bin", hex::encode(batch))),
            batch,
            20,
            16,
            false,
        )
        .unwrap();
        let upload = std::sync::Arc::new(ant_p2p::UploadRuntime {
            issuers: std::sync::Mutex::new(std::collections::HashMap::from([(batch, issuer)])),
            stamp_key: [0u8; 32],
            batch_owner: [0x0a; 20],
            postage_dir: postage,
        });
        // Grace 0: one "gone" read is believed, so the retry itself is
        // what this observes (the grace re-check has its own test).
        handle.chain_init = std::sync::Arc::new(crate::drive::ChainInit::with_not_found_grace(
            std::sync::Arc::clone(&upload),
            std::time::Duration::ZERO,
        ));
        // A gateway that is already up: the start takes its early return.
        *handle.gateway_task.lock().unwrap() =
            Some(handle.runtime.spawn(std::future::pending::<()>()));
        let rc = unsafe {
            ant_set_chain_transport(
                std::ptr::from_mut(&mut handle),
                Some(every_batch_gone_host),
                std::ptr::null_mut(),
            )
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);

        let rpc = CString::new("http://127.0.0.1:1").unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        let ok = unsafe {
            crate::ant_start_gateway(
                std::ptr::from_ref(&handle),
                std::ptr::null(),
                true,
                rpc.as_ptr(),
                &raw mut err,
            )
        };
        assert!(
            ok && err.is_null(),
            "an already-running gateway is a success"
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while upload.issuers.lock().unwrap().contains_key(&batch) {
            assert!(
                std::time::Instant::now() < deadline,
                "the idempotent start never re-checked the persisted batch",
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(OWNER_CALLS.load(Ordering::SeqCst), 1);

        std::fs::remove_dir_all(&dir).ok();
    }

    /// `ant_chain_init` runs the same chain startup work as a gateway
    /// start with an RPC, with no gateway at all: here, the persisted
    /// batch check a host without HTTP (Ant Drive) needs after `ant_init`.
    #[test]
    fn chain_init_without_a_gateway_runs_the_persisted_batch_check() {
        let (mut handle, _peers) = handle_for_test();
        let batch = [0x78; 32];
        let dir =
            std::env::temp_dir().join(format!("ant-chain-init-no-gateway-{}", std::process::id()));
        let postage = dir.join("postage");
        std::fs::create_dir_all(&postage).unwrap();
        let issuer = ant_postage::StampIssuer::open_or_new(
            postage.join(format!("{}.bin", hex::encode(batch))),
            batch,
            20,
            16,
            false,
        )
        .unwrap();
        let upload = std::sync::Arc::new(ant_p2p::UploadRuntime {
            issuers: std::sync::Mutex::new(std::collections::HashMap::from([(batch, issuer)])),
            stamp_key: [0u8; 32],
            batch_owner: [0x0a; 20],
            postage_dir: postage,
        });
        handle.chain_init = std::sync::Arc::new(crate::drive::ChainInit::with_not_found_grace(
            std::sync::Arc::clone(&upload),
            std::time::Duration::ZERO,
        ));
        let rc = unsafe {
            ant_set_chain_transport(
                std::ptr::from_mut(&mut handle),
                Some(every_batch_gone_host_for_chain_init),
                std::ptr::null_mut(),
            )
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);

        let rpc = CString::new("http://127.0.0.1:1").unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            crate::ant_chain_init(std::ptr::from_ref(&handle), rpc.as_ptr(), &raw mut err)
        };
        assert!(rc == 0 && err.is_null(), "ant_chain_init should start");
        assert!(
            handle.gateway_task.lock().unwrap().is_none(),
            "ant_chain_init must not start a gateway"
        );

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while upload.issuers.lock().unwrap().contains_key(&batch) {
            assert!(
                std::time::Instant::now() < deadline,
                "ant_chain_init never checked the persisted batch",
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(CHAIN_INIT_OWNER_CALLS.load(Ordering::SeqCst), 1);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn chain_init_rejects_a_missing_rpc() {
        let (handle, _peers) = handle_for_test();
        for rpc in [None, Some(CString::new("  ").unwrap())] {
            let mut err: *mut c_char = std::ptr::null_mut();
            let ptr = rpc.as_ref().map_or(std::ptr::null(), |r| r.as_ptr());
            let rc =
                unsafe { crate::ant_chain_init(std::ptr::from_ref(&handle), ptr, &raw mut err) };
            assert_eq!(rc, -1);
            assert!(!err.is_null(), "a rejected call explains why");
            unsafe { crate::ant_free_string(err) };
        }
        let mut err: *mut c_char = std::ptr::null_mut();
        let rpc = CString::new("http://127.0.0.1:1").unwrap();
        let rc = unsafe { crate::ant_chain_init(std::ptr::null(), rpc.as_ptr(), &raw mut err) };
        assert_eq!(rc, -1);
        unsafe { crate::ant_free_string(err) };
    }

    /// `ant_stop_gateway` must bump the rediscovery stop count while it
    /// still holds the `gateway_task` guard. `ant_start_gateway` reads
    /// that count under the same guard, so a start that slipped in
    /// between the stop's release and its bump would serve a gateway
    /// whose first rediscovery failure then starts no retry loop. The
    /// retry lock is held here so the stop parks inside
    /// `stop_retrying`; the guard must still be held at that point.
    #[cfg(feature = "chain")]
    #[test]
    fn gateway_stop_bumps_the_retry_epoch_under_the_gateway_guard() {
        let (handle, _peers) = handle_for_test();
        *handle.gateway_task.lock().unwrap() =
            Some(handle.runtime.spawn(std::future::pending::<()>()));
        let before = handle.chain_init.retry_epoch();

        let retry = handle.chain_init.hold_retry_lock();
        let addr = std::ptr::from_ref(&handle) as usize;
        let stopper = std::thread::spawn(move || unsafe {
            crate::ant_stop_gateway(addr as *const AntHandle)
        });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            match handle.gateway_task.try_lock() {
                Err(std::sync::TryLockError::WouldBlock) => break,
                Ok(slot) if slot.is_none() => panic!(
                    "ant_stop_gateway released the gateway guard before bumping the retry epoch"
                ),
                Ok(_) => {}
                Err(std::sync::TryLockError::Poisoned(_)) => panic!("poisoned"),
            }
            assert!(
                std::time::Instant::now() < deadline,
                "stop never took the guard"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        // Still parked in `stop_retrying` with the guard held.
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(matches!(
            handle.gateway_task.try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ));
        drop(retry);
        assert!(stopper.join().unwrap(), "a running gateway was stopped");
        assert_eq!(handle.chain_init.retry_epoch(), before + 1);
        assert!(handle.gateway_task.lock().unwrap().is_none());
    }

    /// R4-M1: a rediscovery left `retrying` when the gateway stops must
    /// not be served frozen by a later start without a `gnosis_rpc`
    /// (which runs no rediscovery and so never moves it on): `/health`
    /// then has no `walletScan` at all. Real FFI entry points and a real
    /// gateway, read over HTTP.
    #[cfg(feature = "chain")]
    #[test]
    fn stop_then_rpc_less_start_serves_no_stale_wallet_scan() {
        use ant_chain::discover::{
            wallet_scan_failed, wallet_scan_forget, wallet_scan_status, WalletScanState,
        };
        use std::io::{Read, Write};
        const EOA: [u8; 20] = [0x5c; 20];
        let (mut handle, peers) = handle_for_test();
        handle.eth = EOA;
        handle.signing_secret = [1u8; 32];
        // `/health` looks `walletScan` up by the identity's address.
        peers.1.send_modify(|snap| {
            snap.identity.eth_address = format!("0x{}", hex::encode(EOA));
        });
        handle.chain_init = std::sync::Arc::new(crate::drive::ChainInit::new(std::sync::Arc::new(
            ant_p2p::UploadRuntime {
                issuers: std::sync::Mutex::new(std::collections::HashMap::new()),
                stamp_key: [0u8; 32],
                batch_owner: EOA,
                postage_dir: std::path::PathBuf::from("/nonexistent/postage"),
            },
        )));

        // A start with an RPC whose first rediscovery failed.
        *handle.gateway_task.lock().unwrap() =
            Some(handle.runtime.spawn(std::future::pending::<()>()));
        handle.chain_init.note_pending();
        wallet_scan_failed(&EOA, "rpc down");
        assert_eq!(
            wallet_scan_status(&EOA).unwrap().state,
            WalletScanState::Retrying
        );

        assert!(unsafe { crate::ant_stop_gateway(std::ptr::from_ref(&handle)) });
        assert_eq!(
            wallet_scan_status(&EOA),
            None,
            "stop drops the stale status"
        );

        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr = CString::new(format!("127.0.0.1:{port}")).unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        let ok = unsafe {
            crate::ant_start_gateway(
                std::ptr::from_ref(&handle),
                addr.as_ptr(),
                true,
                std::ptr::null(),
                &raw mut err,
            )
        };
        assert!(ok && err.is_null(), "{:?}", unsafe {
            (!err.is_null()).then(|| std::ffi::CStr::from_ptr(err).to_string_lossy().into_owned())
        });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let body = loop {
            if let Ok(mut s) = std::net::TcpStream::connect(("127.0.0.1", port)) {
                write!(
                    s,
                    "GET /health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                let mut out = String::new();
                s.read_to_string(&mut out).unwrap();
                break out;
            }
            assert!(std::time::Instant::now() < deadline, "gateway never served");
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        assert!(body.starts_with("HTTP/1.1 200"), "{body}");
        assert!(!body.contains("walletScan"), "{body}");

        // A later start with an RPC announces the rediscovery again.
        handle.chain_init.note_pending();
        assert_eq!(
            wallet_scan_status(&EOA).unwrap().state,
            WalletScanState::Pending
        );
        unsafe { crate::ant_stop_gateway(std::ptr::from_ref(&handle)) };
        wallet_scan_forget(&EOA);
    }

    /// Every request [`late_host`] was asked, as raw JSON.
    static LATE_SEEN: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

    /// A host for the late-install test: a zero balance for every
    /// `eth_getBalance` / `eth_call`, no receipt, an error for anything
    /// else. Records each request.
    unsafe extern "C" fn late_host(request: *const c_char, _ctx: *mut c_void) -> *mut c_char {
        let raw = unsafe { CStr::from_ptr(request) }
            .to_str()
            .unwrap()
            .to_string();
        LATE_SEEN.lock().unwrap().push(raw.clone());
        let req: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let reply = match req["method"].as_str().unwrap_or_default() {
            "eth_getBalance" => {
                serde_json::json!({"jsonrpc": "2.0", "id": req["id"], "result": "0x0"})
            }
            "eth_call" => serde_json::json!({"jsonrpc": "2.0", "id": req["id"],
                                             "result": format!("0x{}", "00".repeat(32))}),
            "eth_getTransactionReceipt" => {
                serde_json::json!({"jsonrpc": "2.0", "id": req["id"], "result": null})
            }
            _ => serde_json::json!({"jsonrpc": "2.0", "id": req["id"],
                                    "error": {"code": -32601, "message": "unscripted"}}),
        };
        malloc_cstr(&reply.to_string())
    }

    /// Issue #303: a transport installed *after* `ant_start_gateway`
    /// reaches the running gateway's chain wiring — the chain reader
    /// (`GET /wallet`), the after-buy hook and the chequebook-refused
    /// hook — not just the per-call C API. The gateway's `gnosis_rpc` is
    /// unroutable, so any of them still on the URL fails instead of
    /// quietly succeeding.
    #[test]
    fn transport_installed_after_gateway_start_reaches_the_gateway() {
        use ant_chain::discover::{wallet_scan_forget, wallet_scan_status, WalletScanState};
        use std::io::{Read, Write};
        const SECRET: [u8; 32] = [0x33; 32];
        const CHEQUEBOOK: [u8; 20] = [0x3c; 20];
        const DEPLOY_TX: [u8; 32] = [0x3d; 32];
        let eth = *ant_chain::tx::Wallet::new(SECRET, crate::GNOSIS_CHAIN_ID)
            .unwrap()
            .address();
        let dir = std::env::temp_dir().join(format!("ant-late-transport-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("postage")).unwrap();
        // A just-deployed chequebook (recent file, deploy tx known): a
        // refusal of it reads the deploy receipt to rule out RPC lag.
        ant_chain::chequebook_store::persist_chequebook(
            &dir.join("chequebook.json"),
            &ant_chain::chequebook_store::ChequebookFile {
                chequebook: format!("0x{}", hex::encode(CHEQUEBOOK)),
                issuer: format!("0x{}", hex::encode(eth)),
                salt: String::new(),
                deploy_tx: format!("0x{}", hex::encode(DEPLOY_TX)),
            },
        )
        .unwrap();

        let (mut handle, (mut cmd_rx, status_tx)) = handle_for_test();
        handle.eth = eth;
        handle.signing_secret = SECRET;
        handle.data_dir.clone_from(&dir);
        handle.chain_init = std::sync::Arc::new(crate::drive::ChainInit::new(std::sync::Arc::new(
            ant_p2p::UploadRuntime {
                issuers: std::sync::Mutex::new(std::collections::HashMap::new()),
                stamp_key: [0u8; 32],
                batch_owner: eth,
                postage_dir: dir.join("postage"),
            },
        )));
        status_tx.send_modify(|snap| {
            snap.identity.eth_address = format!("0x{}", hex::encode(eth));
        });
        // An inert node that answers nothing (dropped acks fail fast).
        handle
            .runtime
            .spawn(async move { while cmd_rx.recv().await.is_some() {} });

        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let addr = CString::new(format!("127.0.0.1:{port}")).unwrap();
        let rpc = "http://127.0.0.1:1";
        let rpc_c = CString::new(rpc).unwrap();
        let mut err: *mut c_char = std::ptr::null_mut();
        // No transport installed yet.
        let ok = unsafe {
            crate::ant_start_gateway(
                std::ptr::from_ref(&handle),
                addr.as_ptr(),
                true,
                rpc_c.as_ptr(),
                &raw mut err,
            )
        };
        assert!(ok && err.is_null(), "{:?}", unsafe {
            (!err.is_null()).then(|| CStr::from_ptr(err).to_string_lossy().into_owned())
        });
        // The hooks exactly as that start built them (same helper).
        let hooks = crate::gateway::chain_hooks(&handle, Some(rpc.to_string()));

        // Let the start's own chain init fail its first pass against the
        // dead URL: its retry is 15 s away, so the host requests below
        // are the gateway's, not the init's.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while wallet_scan_status(&eth).map(|s| s.state) != Some(WalletScanState::Retrying) {
            assert!(std::time::Instant::now() < deadline, "chain init never ran");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        std::thread::sleep(std::time::Duration::from_millis(300));

        let rc = unsafe {
            ant_set_chain_transport(
                std::ptr::from_mut(&mut handle),
                Some(late_host),
                std::ptr::null_mut(),
            )
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_OK);
        let seen = |needle: &str| LATE_SEEN.lock().unwrap().iter().any(|r| r.contains(needle));

        // Chain reader: `/wallet` is answered from the host (the URL is
        // dead, so a 200 can only come from it).
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut s = loop {
            if let Ok(s) = std::net::TcpStream::connect(("127.0.0.1", port)) {
                break s;
            }
            assert!(std::time::Instant::now() < deadline, "gateway never served");
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        write!(
            s,
            "GET /wallet HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut body = String::new();
        s.read_to_string(&mut body).unwrap();
        assert!(body.starts_with("HTTP/1.1 200"), "{body}");
        assert!(
            seen("\"eth_getBalance\""),
            "the chain reader asked the host"
        );

        // Chequebook-refused hook: its lag check reads the deploy
        // receipt through the host.
        let refused = hooks.on_chequebook_refused.expect("built with an RPC");
        handle
            .runtime
            .block_on(async {
                tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    refused(CHEQUEBOOK, ant_gateway::ChequebookRefusal::NotRegistered),
                )
                .await
            })
            .expect("the refused hook finishes");
        assert!(
            seen(&hex::encode(DEPLOY_TX)),
            "the chequebook-refused hook asked the host"
        );

        // After-buy hook: settlement setup checks the persisted
        // chequebook with the factory (`deployedContracts(chequebook)`).
        let before = LATE_SEEN.lock().unwrap().len();
        let bought = hooks.on_batch_bought.expect("built with an RPC");
        bought([0x3e; 32]);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !LATE_SEEN.lock().unwrap()[before..]
            .iter()
            .any(|r| r.contains("eth_call") && r.contains(&hex::encode(CHEQUEBOOK)))
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the after-buy hook never reached the host transport"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }

        unsafe { crate::ant_stop_gateway(std::ptr::from_ref(&handle)) };
        wallet_scan_forget(&eth);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn null_handle_is_rejected() {
        let rc = unsafe {
            ant_set_chain_transport(
                std::ptr::null_mut(),
                Some(serving_host),
                std::ptr::null_mut(),
            )
        };
        assert_eq!(rc, ANT_CHAIN_TRANSPORT_NULL_HANDLE);
    }
}
