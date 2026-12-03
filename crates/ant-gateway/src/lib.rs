//! Bee-shaped HTTP gateway in front of `antd`.
//!
//! `ant-gateway` is a bee-compatible HTTP surface that lets unmodified
//! bee consumers (`bee-js`, `curl`, browser proxies) browse and upload
//! Swarm mainnet content against `antd`. It started as the Tier-A read
//! path of [`PLAN.md`] Appendix C (compatibility contract) and Appendix D
//! (Tier-A checklist); the crate README's "Bee-API drop-in status"
//! table gives the status of each endpoint added since.
//!
//! # Surface
//!
//! - Status: `/health`, `/readiness`, `/node`, `/addresses`, `/peers`,
//!   `/topology`.
//! - Retrieval: `/bytes/{addr}`, `/chunks/{addr}`, `/bzz/{addr}`,
//!   `/bzz/{addr}/{path}`, plus the read side of `/soc` and `/feeds`.
//! - Uploads: `POST /chunks`, `POST /bytes`, `POST /bzz`, `POST /soc`,
//!   `POST /feeds`, and `POST /envelope` (stamp issuance for a chunk
//!   uploaded elsewhere).
//! - Node-side bookkeeping, read and write: `/tags` (list / create /
//!   get / patch / delete), `/pins` (list / check / get / pin / unpin),
//!   `/stewardship` (retrievability check, re-upload, per-batch stamp
//!   coverage) and `/grantee` (create / get / patch).
//! - Chain: `/wallet` and `/chequebook/{address,balance}` serve real
//!   values read from Gnosis through antd's `--gnosis-rpc-url` when set,
//!   else through its read-only fallback (`--gnosis-logs-rpc-url`, the
//!   public Gnosis endpoint by default), so they work with no RPC
//!   configured. `/stamps` lists
//!   the batches this node has registered, with each batch's chain data
//!   (balance, TTL) added from the same reader. On-chain writes (stamp
//!   buy / top-up / dilute, chequebook deposit / withdraw) need an
//!   explicit RPC endpoint and a wallet key and answer `501` without
//!   them.
//! - Accounting: `/balances`, `/settlements`, `/consumed`.
//! - Messaging: `/pss/send`, `/pss/subscribe`, `/gsoc/subscribe`.
//! - Catch-all `501 {code:501, message:"not implemented in ant"}` for
//!   any path without a route.
//!
//! All response bodies follow bee's `jsonhttp` shape: success bodies
//! use the bee field names verbatim, errors are `{code, message}`. The
//! catch-all is implemented as an axum `fallback` so adding a new
//! handler later automatically removes it from the 501 surface.
//!
//! [`PLAN.md`]: ../../../PLAN.md

#![cfg_attr(not(feature = "http-api"), allow(dead_code))]
// Handler helpers early-return an already-built axum `Response` as the
// `Err` variant (`Result<T, Response>` + `?`) — axum's idiomatic "stop
// here and send this reply". `clippy::result_large_err` flags that
// ~128-byte `Response`; boxing it would cost a `*` unwrap at every `?`
// site for nothing on a path about to do network I/O. So each such
// helper carries a targeted `#[allow(clippy::result_large_err)]`
// rather than a crate-wide one, keeping the lint live for any other
// genuinely large error type added here.

#[cfg(feature = "http-api")]
mod act;
#[cfg(feature = "http-api")]
mod cache;
#[cfg(feature = "http-api")]
mod chain;
#[cfg(feature = "chain")]
pub mod chainreader;
#[cfg(feature = "http-api")]
mod chunk_stream;
#[cfg(feature = "http-api")]
mod cors;
#[cfg(feature = "http-api")]
mod error;
#[cfg(feature = "http-api")]
mod fallback;
#[cfg(feature = "http-api")]
mod handle;
#[cfg(feature = "http-api")]
mod hosts;
#[cfg(feature = "http-api")]
mod pins;
#[cfg(feature = "http-api")]
pub mod relay;
#[cfg(feature = "http-api")]
pub mod relay_heal;
#[cfg(feature = "http-api")]
mod retrieval;
#[cfg(feature = "http-api")]
mod router;
#[cfg(feature = "http-api")]
mod settlements;
#[cfg(feature = "http-api")]
mod stamps;
#[cfg(feature = "http-api")]
mod status;
#[cfg(feature = "http-api")]
mod stewardship;
#[cfg(feature = "http-api")]
mod subscribe;
#[cfg(feature = "http-api")]
mod tags;

#[cfg(feature = "http-api")]
pub use chain::{
    BatchMetaView, ChainContext, ChainReader, ChainWriter, ChequebookRefusal, ChequebookSlot,
    DepositView, FundingFailure, FundingView, NewBatch, StorageQuoteView, WalletTxLock, WriteGate,
};
#[cfg(feature = "http-api")]
pub use cors::CorsConfig;
#[cfg(feature = "http-api")]
pub use handle::{
    BatchBoughtHook, ChequebookRefusedHook, GatewayChainState, GatewayHandle, GatewayIdentity,
};
#[cfg(feature = "http-api")]
pub use hosts::HostPolicy;
#[cfg(feature = "http-api")]
pub use relay::{RelayLimits, RelayPolicy};
#[cfg(feature = "http-api")]
pub use relay_heal::{HealTiming, RelayHeal};
#[cfg(feature = "http-api")]
pub use tags::TagRegistry;

#[cfg(feature = "http-api")]
use std::net::SocketAddr;
#[cfg(feature = "http-api")]
use thiserror::Error;

/// Errors raised by [`Gateway::serve`] and [`Gateway::serve_listener`].
///
/// `Bind` (only from [`Gateway::serve`], which binds for the caller) is
/// kept distinct from `Serve` so a port already in use shows up
/// differently from a failure on a listener that did bind: reading its
/// local address at startup, or a hyper error after a long uptime. An
/// embedder that binds itself ([`Gateway::serve_listener`]) reports its
/// own bind error.
#[cfg(feature = "http-api")]
#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("bind {addr}: {source}")]
    Bind {
        addr: SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("serve: {0}")]
    Serve(#[source] std::io::Error),
}

/// HTTP gateway entry point. Holds no state of its own; everything is
/// driven by the [`GatewayHandle`] passed to [`Gateway::serve`] or
/// [`Gateway::serve_listener`], which owns the live status receiver and the command sender into the node
/// loop.
#[cfg(feature = "http-api")]
pub struct Gateway;

#[cfg(feature = "http-api")]
impl Gateway {
    /// Bind to `addr` and serve the bee-shaped HTTP API until the
    /// underlying listener errors.
    ///
    /// `handle` is the live view into the running node: status snapshot
    /// receiver, control-command sender, and the static identity bits
    /// (overlay / ethereum address / libp2p public key) that `antd`
    /// resolved at startup.
    ///
    /// Runs forever (`Ok(())` is unreachable on a healthy listener);
    /// the caller is expected to race this future against the node
    /// loop with `tokio::select!` so a node-side fatal still tears the
    /// process down.
    pub async fn serve(handle: GatewayHandle, addr: SocketAddr) -> Result<(), GatewayError> {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| GatewayError::Bind { addr, source: e })?;
        Self::serve_listener(handle, listener).await
    }

    /// Serve the bee-shaped HTTP API on a listener the caller already
    /// bound, until it errors. Same as [`Gateway::serve`] otherwise:
    /// this is where the `allowed-hosts` policy is resolved against the
    /// real bound address and the non-loopback / `null`-origin warnings
    /// are logged, for both entry points.
    ///
    /// For an embedder that must report a bind failure synchronously
    /// (ant-ffi's `ant_start_gateway`): it binds once, up front, and
    /// hands that socket over, so nothing rebinds the port later and
    /// another process can't take it in between.
    pub async fn serve_listener(
        mut handle: GatewayHandle,
        listener: tokio::net::TcpListener,
    ) -> Result<(), GatewayError> {
        let local = listener.local_addr().map_err(GatewayError::Serve)?;
        // The Host allowlist needs the real port (a `:0` bind picks one).
        handle.hosts = std::sync::Arc::new(handle.hosts.bound_to(local));
        if !handle.hosts.configured() && !local.ip().to_canonical().is_loopback() {
            tracing::warn!(
                target: "ant_gateway",
                "HTTP API bound to non-loopback {local} without allowed-hosts: the Host header is \
                 not checked, so a DNS-rebinding page can reach the API; set allowed-hosts to \
                 the names clients use"
            );
        }
        if handle.cors.allows_null() {
            tracing::warn!(
                target: "ant_gateway",
                "cors-allowed-origins contains `null`: every sandboxed iframe, `file://` page \
                 and cross-origin-redirected request on the web sends `Origin: null`, so any \
                 site can read the API and send it writes"
            );
        }
        let app = router::build(handle);
        tracing::info!(target: "ant_gateway", "HTTP API listening on {local}");
        // Connect info: the `/v0/cache` writes only answer loopback peers.
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .map_err(GatewayError::Serve)
    }
}

#[cfg(feature = "http-api")]
impl Gateway {
    /// Serve the relay listener (issue #346) on `addr`: only
    /// `/chunks/stream`, with every chunk admitted by `handle.relay`, and
    /// `/health`. Meant for a public address; the full API stays on its
    /// own, private listener.
    pub async fn serve_relay(handle: GatewayHandle, addr: SocketAddr) -> Result<(), GatewayError> {
        if handle.relay.is_none() {
            return Err(GatewayError::Serve(std::io::Error::other(
                "serve_relay needs a relay policy on the handle",
            )));
        }
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| GatewayError::Bind { addr, source: e })?;
        let local = listener.local_addr().map_err(GatewayError::Serve)?;
        tracing::info!(target: "ant_gateway", "relay listening on {local}");
        axum::serve(
            listener,
            router::build_relay(handle).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .map_err(GatewayError::Serve)
    }
}

#[cfg(feature = "http-api")]
#[doc(hidden)]
pub mod testkit {
    //! In-process helpers for crate-internal and integration tests.
    //!
    //! Exposed because the integration tests in `tests/` need to build
    //! the same router production uses without standing up a real
    //! node loop. Hidden from public docs because the API surface here
    //! is unstable by design.
    pub use crate::handle::GatewayHandle;
    pub use crate::router::build as build_router;
    pub use crate::router::build_relay as build_relay_router;
}
