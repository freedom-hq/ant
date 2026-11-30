//! Axum router assembly.
//!
//! The router is split out of `lib.rs` so the integration tests in
//! `tests/` can build the same `Router<()>` production uses and drive
//! it via `tower::ServiceExt::oneshot` — no socket, no port binding,
//! no flaky timing.

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Instant;

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{DefaultBodyLimit, Request};
use axum::http::{header, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::{get, on, patch, post, put, MethodFilter, MethodRouter};
use axum::Router;
use hyper::body::{Frame, SizeHint};

use tracing::{Instrument, Level, Span};

use crate::fallback::not_implemented;
use crate::handle::GatewayHandle;
use crate::retrieval::GATEWAY_MAX_UPLOAD_BYTES;
use crate::{
    act, cache, chain, chunk_stream, pins, relay, relay_heal, retrieval, settlements, stamps,
    status, stewardship, subscribe, tags,
};

const SERVER_HEADER: &str = concat!("ant-gateway/", env!("CARGO_PKG_VERSION"));

/// Build the production [`axum::Router`] from a [`GatewayHandle`].
///
/// Public so integration tests can mount it without standing up a
/// listener; [`crate::Gateway::serve_listener`] (behind
/// [`crate::Gateway::serve`] and ant-ffi's gateway) uses the same builder.
pub fn build(handle: GatewayHandle) -> Router {
    let spend_guard =
        middleware::from_fn_with_state(handle.clone(), crate::cors::wallet_spend_guard);
    let local_host = middleware::from_fn_with_state(handle.clone(), cache::local_host_guard);
    let ws_origin =
        middleware::from_fn_with_state(handle.clone(), crate::cors::websocket_origin_guard);
    Router::new()
        .route("/health", get(status::health))
        .route("/readiness", get(status::readiness))
        .route("/node", get(status::node))
        .route("/addresses", get(status::addresses))
        .route("/peers", get(status::peers))
        .route("/topology", get(status::topology))
        // Bee's local-store stats (`Cache`, `Pinning`, ...), chunk
        // counts.
        .route("/debugstore", get(status::debugstore))
        // Ant extension: see, clear and resize the chunk cache live
        // (ant-ffi's `ant_cache_*`; bee has no equivalent). The writes
        // only answer loopback, non-browser callers.
        .route("/v0/cache", get(cache::status))
        // Ant extension: relay mode's allowlist state and per-batch usage
        // (issue #346). On the private API only; `404` when relay mode is
        // off.
        .route("/v0/relay", get(relay::status_route))
        .route(
            "/v0/cache/clear",
            post(cache::clear).route_layer(local_host.clone()),
        )
        .route(
            "/v0/cache/capacity",
            put(cache::set_capacity).route_layer(local_host),
        )
        // Chain-backed wallet / chequebook / status / chainstate
        // (PLAN.md J.5 A2/A3/D1/D2). Real Gnosis balances + block /
        // postage price when an RPC endpoint is configured; bee's
        // zero-stub (wallet/chequebook) or 501 (status/chainstate)
        // otherwise.
        .route("/wallet", get(chain::wallet))
        .route("/status", get(chain::status))
        .route("/chainstate", get(chain::chainstate))
        // Real postage listing backed by the daemon's configured batch
        // (PLAN.md J.5.B); on-chain buy/topup/dilute remain on the 501
        // fallback pending live-mainnet validation.
        .route("/stamps", get(stamps::stamps))
        .route("/stamps/{id}", get(stamps::stamp))
        // Per-bucket collision counters of a registered batch (bee
        // `postageGetStampBucketsHandler`).
        .route("/stamps/{id}/buckets", get(stamps::stamp_buckets))
        // Whether this node stamped a chunk with one of its batches, from
        // the issuer's own records (proposed for bee, ethersphere/bee#5682).
        .route("/stamps/{id}/chunks/{address}", get(stamps::stamp_chunk))
        // Network batch listing / lookup (bee `postageGetAllBatchesHandler`
        // / `postageGetBatchHandler`). Ant has no postage event sync, so
        // the global list is honestly empty and the single-batch lookup
        // reads the PostageStamp contract views over the configured RPC.
        .route("/batches", get(stamps::batches))
        .route("/batches/{id}", get(stamps::batch))
        // Local pinning ("pin-light", bee `pkg/api/pin.go` shapes): pins
        // live in the persistent disk chunk cache and are exempt from
        // eviction, giving mobile an offline-first durable store.
        .route("/pins", get(pins::pin_list))
        .route("/pins/check", get(pins::pin_check))
        .route(
            "/pins/{reference}",
            get(pins::pin_get)
                .post(pins::pin_post)
                .delete(pins::pin_delete),
        )
        // WebSocket chunk stream (bee `chunk_stream.go`):
        // `bee-chunk-stream-v1` Get/Put when the client offers the
        // subprotocol, the legacy upload-only framing otherwise. Browser
        // sockets need an exactly listed `Origin` (issue #312).
        .route(
            "/chunks/stream",
            get(chunk_stream::chunk_stream).route_layer(ws_origin.clone()),
        )
        // On-chain postage mutation (PLAN.md J.5 B2/B3): buy / topup /
        // dilute. `501` when no funded wallet key is configured. They
        // spend the wallet's xBZZ and gas, so they refuse web pages
        // like the routes below (issue #312).
        .route(
            "/stamps/{amount}/{depth}",
            post(chain::buy_stamp).route_layer(spend_guard.clone()),
        )
        .route(
            "/stamps/topup/{id}/{amount}",
            patch(chain::topup_stamp).route_layer(spend_guard.clone()),
        )
        .route(
            "/stamps/dilute/{id}/{depth}",
            patch(chain::dilute_stamp).route_layer(spend_guard.clone()),
        )
        .route("/chequebook/address", get(chain::chequebook_address))
        .route("/chequebook/balance", get(chain::chequebook_balance))
        // Read-only settlement/balance mirror (bee `balances.go`,
        // `settlements.go`, `chequebook.go` last-cheque handlers). All
        // served from one node-side `AccountingSnapshot` command.
        .route("/balances", get(settlements::balances))
        .route("/balances/{peer}", get(settlements::peer_balance))
        .route("/consumed", get(settlements::consumed))
        .route("/consumed/{peer}", get(settlements::peer_consumed))
        .route("/settlements", get(settlements::settlements))
        .route("/settlements/{peer}", get(settlements::peer_settlements))
        .route("/timesettlements", get(settlements::timesettlements))
        .route("/chequebook/cheque", get(settlements::chequebook_cheque))
        .route(
            "/chequebook/cheque/{peer}",
            get(settlements::chequebook_cheque_peer),
        )
        // Chequebook funding (PLAN.md J.5 D3): transfer xBZZ into the
        // chequebook. `501` without a funded wallet key. Refuses web
        // pages like the spending routes below (issue #312).
        .route(
            "/chequebook/deposit",
            post(chain::chequebook_deposit).route_layer(spend_guard.clone()),
        )
        // Chequebook withdrawal (bee's `POST /chequebook/withdraw`):
        // xBZZ back to the node wallet, capped at what issued cheques
        // leave free. Refuses web pages like the spending routes below.
        .route(
            "/chequebook/withdraw",
            post(chain::chequebook_withdraw).route_layer(spend_guard.clone()),
        )
        // Ant-specific xDAI storage funding: price and pay for storage
        // from the node wallet's plain xDAI (the node swaps for xBZZ
        // itself). Namespaced under `/v0/` like `/v0/manifest`.
        // The writes swap the wallet's xDAI, so they refuse requests
        // from web pages (`cors::wallet_spend_guard`): being
        // query-only, they'd otherwise be CORS-simple and reachable
        // from any page without a preflight.
        .route("/v0/storage/quote", get(chain::storage_quote))
        // Ant extension: adopt a batch someone else paid for this node
        // (freedom-browser#1404), optionally bound to a relay (#345).
        .route(
            "/v0/storage/connect",
            post(chain::storage_connect).route_layer(spend_guard.clone()),
        )
        // Ant extension: upload a batch through a relay instead of pushing
        // (relay upload mode, issue #345). It redirects the node's uploads,
        // so like the spending routes it refuses web pages.
        .route(
            "/v0/storage/{batch}/relay",
            axum::routing::put(stamps::set_batch_relay)
                .delete(stamps::clear_batch_relay)
                .route_layer(spend_guard.clone()),
        )
        .route(
            "/v0/storage/buy",
            post(chain::storage_buy).route_layer(spend_guard.clone()),
        )
        .route(
            "/v0/storage/extend",
            post(chain::storage_extend).route_layer(spend_guard.clone()),
        )
        // Ant extension: the node's `swap-enable` switch, read and set
        // at runtime (Freedom runs `antd --no-control-socket`). The write
        // refuses web pages like the spending routes above.
        .route(
            "/v0/settlement/swap",
            get(status::swap_get).merge(put(status::swap_put).route_layer(
                middleware::from_fn_with_state(
                    handle.clone(),
                    crate::cors::settlement_switch_guard,
                ),
            )),
        )
        .route(
            "/v0/settlement/deposit",
            get(chain::settlement_deposit)
                .merge(post(chain::settlement_fund_deposit).route_layer(spend_guard.clone())),
        )
        // Upload-progress tags (PLAN.md J.2.4 / C3). `POST /tags`
        // creates a tag; `GET /tags` lists them; `GET /tags/{uid}`
        // polls one; `DELETE` drops it; `PATCH` marks the "done split"
        // (bee's `doneSplitHandler`). Uploads also auto-create a tag
        // and echo its uid in `Swarm-Tag` (+ legacy `Swarm-Tag-Uid`).
        .route("/tags", get(tags::list_tags).post(tags::create_tag))
        .route(
            "/tags/{uid}",
            get(tags::get_tag)
                .delete(tags::delete_tag)
                .patch(tags::patch_tag),
        )
        .route("/chunks", post(retrieval::upload_chunk))
        // Pre-signed postage stamp issuance (bee `envelope.go`) and
        // content stewardship (bee `stewardship.go` / `pkg/steward`):
        // retrievability check + re-upload of a whole content tree.
        .route("/envelope/{address}", post(stewardship::post_envelope))
        .route(
            "/stewardship/{address}",
            get(stewardship::stewardship_get).put(stewardship::stewardship_put),
        )
        // Per-batch stamp coverage of a tree, from this node's issuer
        // records (proposed for bee, ethersphere/bee#5682).
        .route(
            "/stewardship/{address}/stamps",
            get(stewardship::stewardship_stamps),
        )
        .route("/soc/{owner}/{id}", post(retrieval::upload_soc))
        // PSS: wrap+mine+stamp+push a trojan chunk to a target
        // neighborhood (bee `pss.go`). Light-node send.
        .route("/pss/send/{topic}/{targets}", post(retrieval::upload_pss))
        // GSOC/PSS receive: pull-based lurker subscriptions streamed over
        // WebSocket (bee `gsoc.go` / `pss.go` subscribe). Light-node
        // receive without a reserve.
        // Browser sockets need an exactly listed `Origin` (issue #312).
        .route(
            "/gsoc/subscribe/{address}",
            get(subscribe::gsoc_subscribe).route_layer(ws_origin.clone()),
        )
        .route(
            "/pss/subscribe/{topic}",
            get(subscribe::pss_subscribe).route_layer(ws_origin),
        )
        // Raw byte upload (PLAN.md J.2.5 / C1): bee-js feed payloads and
        // direct data uploads. Returns a `/bytes/<ref>` reference.
        .route("/bytes", post(retrieval::upload_bytes))
        .route("/chunks/{addr}", get_or_head(retrieval::chunk))
        // Single-owner-chunk read: the address is derived as
        // `keccak256(id || owner)`, so callers that already know the
        // `(owner, id)` pair can avoid computing it client-side.
        .route("/soc/{owner}/{id}", get_or_head(retrieval::download_soc))
        // Sequence-feed lookup (GET/HEAD) + feed-manifest creation
        // (POST, PLAN.md J.2.5 / C2) share the one path. GET resolves
        // the latest update and streams the content it points at,
        // byte-for-byte like bee (with `Swarm-Only-Root-Chunk`, Range,
        // and the `swarm-feed-index{,-next}` / `swarm-soc-signature`
        // headers); POST builds and pushes the feed manifest.
        .route(
            "/feeds/{owner}/{topic}",
            get_or_head(retrieval::download_feed).post(retrieval::create_feed),
        )
        .route("/bzz", post(retrieval::upload_bzz))
        // ACT (access control) grantee management, bee
        // `pkg/api/accesscontrol.go`: create / list / patch grantee
        // lists keyed by the publisher (this node's key).
        .route("/grantee", post(act::grantee_create))
        .route(
            "/grantee/{address}",
            get(act::grantee_get).patch(act::grantee_patch),
        )
        .route("/bytes/{addr}", get_or_head(retrieval::bytes))
        // Ant-specific extension (not part of bee Tier-A): list paths in
        // a mantaray manifest. Namespaced under `/v0/` so the bee compat
        // surface stays clean and the demo UI at `vibing.at/ant/` can
        // still introspect manifests.
        // Shaped like the pending bee listing API (bee#5535/#5537,
        // issue #61): `{prefix}` tail plus `delimiter`/`limit`/`after`/
        // `sizes`. Bee 308s the bare form to the trailing slash; ant
        // serves it directly so existing callers keep working. `{*prefix}`
        // needs at least one character, hence the explicit `/` route.
        .route("/v0/manifest/{addr}", get(retrieval::manifest))
        .route("/v0/manifest/{addr}/", get(retrieval::manifest))
        .route(
            "/v0/manifest/{addr}/{*prefix}",
            get(retrieval::manifest_prefix),
        )
        .route("/bzz/{addr}", get_or_head(retrieval::bzz_root))
        // Trailing-slash root: bee treats `/bzz/<addr>/` as equivalent to
        // `/bzz/<addr>` (both resolve to the manifest's
        // `website-index-document`). Axum's `{*path}` wildcard requires at
        // least one character, so without this explicit route the
        // trailing-slash form falls through to the 501 fallback —
        // breaking, for example, freedom-browser's `bzz://` protocol
        // handler which canonicalises every URL with `new URL(...)` and
        // therefore appends a `/` whenever the source URL had no path.
        .route("/bzz/{addr}/", get_or_head(retrieval::bzz_root))
        .route("/bzz/{addr}/{*path}", get_or_head(retrieval::bzz_with_path))
        .fallback(not_implemented)
        .layer(DefaultBodyLimit::max(GATEWAY_MAX_UPLOAD_BYTES as usize))
        // Writes from web pages outside the CORS list, and from pages
        // the API serves itself, are refused before any route runs
        // (issue #312). Inside the span so the refusal is logged with
        // its request id.
        .layer(middleware::from_fn_with_state(
            handle.clone(),
            crate::cors::cross_origin_write_guard,
        ))
        .layer(middleware::from_fn(request_span))
        // CORS is applied outside the routes so a preflight `OPTIONS` is
        // answered before the body-limit / span layers and never reaches
        // a route (PLAN.md J.4.8). `from_fn_with_state` hands it the
        // same handle the routes use, so the policy reads `handle.cors`.
        .layer(middleware::from_fn_with_state(
            handle.clone(),
            crate::cors::cors_middleware,
        ))
        // The `Host` allowlist is outermost: a DNS-rebinding page is
        // refused before anything else, preflights included (issue
        // #312).
        .layer(middleware::from_fn_with_state(
            handle.clone(),
            crate::hosts::host_guard,
        ))
        // Outermost so every answer carries it, the host/CORS refusals
        // included (issue #297).
        .layer(middleware::from_fn(nosniff))
        .with_state(handle)
}

/// The relay listener's router (issue #346): `/chunks/stream` for
/// relayed uploads, `POST /v0/relay/durability` for what became of them
/// (#347) and `/health`, nothing else. The node's wallet,
/// chequebook, stamp and pin routes stay on the private API and are never
/// reachable on the public relay address. There's no `Host` check: no
/// route here acts on ambient authority, every chunk carries its own
/// owner-signed stamp.
pub fn build_relay(handle: GatewayHandle) -> Router {
    let ws_origin =
        middleware::from_fn_with_state(handle.clone(), crate::cors::websocket_origin_guard);
    Router::new()
        .route("/health", get(status::health))
        .route(
            "/chunks/stream",
            get(chunk_stream::relay_chunk_stream).route_layer(ws_origin),
        )
        .route("/v0/relay/durability", post(relay_heal::durability_route))
        .fallback(relay::not_on_relay)
        .layer(middleware::from_fn(request_span))
        .layer(middleware::from_fn(nosniff))
        .with_state(handle)
}

/// `X-Content-Type-Options: nosniff` on every response (issue #297; bee
/// sets it globally since ethersphere/bee#5651), so a browser never
/// reinterprets uploaded bytes as a type the response didn't declare —
/// e.g. runs a `text/plain` or `application/octet-stream` body as HTML
/// on the API's origin. The one exception is a response marked
/// [`retrieval::AllowSniffing`]: a `/bzz` entry stored with an empty
/// content type, which bee also leaves for the browser to sniff.
async fn nosniff(req: Request, next: Next) -> Response {
    let mut resp = next.run(req).await;
    if resp
        .extensions()
        .get::<retrieval::AllowSniffing>()
        .is_none()
    {
        resp.headers_mut().insert(
            header::X_CONTENT_TYPE_OPTIONS,
            HeaderValue::from_static("nosniff"),
        );
    }
    resp
}

/// Source of the per-request id carried in the `http` span (`req=N`),
/// so every gateway log line for one request, including the line the
/// response body writes when it finishes, can be tied together. Process-
/// local and monotonic; one relaxed atomic add per request.
static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

/// Wrap every request in a tracing span carrying a request id, the
/// method and target path, and tag the response with the elapsed time
/// once the handler returns. The span keeps each request's logs from
/// interleaving across concurrent connections; the elapsed log gives ops
/// a one-line "did this work?" trace without enabling debug-level on the
/// joiner.
///
/// The request id is allocated at every level (one relaxed atomic add),
/// so `warn` lines inside the span carry `req=N` too. At `debug` the
/// request is also logged on arrival (with its `Range` header), and the
/// response body is wrapped in [`LoggedBody`], which logs once the body
/// is finished: bytes handed to hyper against the announced
/// `Content-Length`, duration from request start, and whether (and why)
/// the body ended early. Headers go out long before a streamed body is
/// done, so the handler-return line alone can't show a body that is cut
/// short (issue #82). Below `debug` the body isn't wrapped and neither
/// debug line is built.
async fn request_span(req: Request, next: Next) -> Response {
    let id = NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed);
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let span = tracing::info_span!(
        target: "ant_gateway",
        "http",
        req = id,
        %method,
        %path,
    );
    let debug = tracing::enabled!(target: "ant_gateway", Level::DEBUG);
    if debug {
        let range = req
            .headers()
            .get(header::RANGE)
            .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned());
        span.in_scope(|| {
            tracing::debug!(
                target: "ant_gateway",
                range = range.as_deref().unwrap_or("-"),
                "request received"
            );
        });
    }
    let started = Instant::now();
    let mut resp = next.run(req).instrument(span.clone()).await;
    let elapsed_ms = started.elapsed().as_millis() as u64;
    let status = resp.status().as_u16();
    let entered = span.enter();
    resp.headers_mut().insert(
        axum::http::header::SERVER,
        HeaderValue::from_static(SERVER_HEADER),
    );
    // Bee's `jsonhttp.Respond` stamps `application/json; charset=utf-8`
    // on every JSON body; axum's `Json` writes the bare media type.
    // Normalize here so every handler (and any future one) matches bee
    // without each call site needing to remember the charset. Skip
    // responses whose content type is served verbatim from manifest
    // metadata (`VerbatimContentType`): bee's `serveManifestEntry`
    // copies the stored value byte-for-byte, so a `.json` file's
    // `application/json` must NOT grow a charset suffix.
    if resp
        .extensions()
        .get::<crate::retrieval::VerbatimContentType>()
        .is_none()
        && resp
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .is_some_and(|ct| ct.as_bytes() == b"application/json")
    {
        resp.headers_mut().insert(
            axum::http::header::CONTENT_TYPE,
            crate::error::JSON_CONTENT_TYPE,
        );
    }
    if resp.status() == StatusCode::INTERNAL_SERVER_ERROR
        || resp.status() == StatusCode::SERVICE_UNAVAILABLE
        || resp.status() == StatusCode::GATEWAY_TIMEOUT
    {
        tracing::warn!(target: "ant_gateway", %status, %method, %path, elapsed_ms, "request");
    } else {
        tracing::debug!(target: "ant_gateway", %status, %method, %path, elapsed_ms, "request");
    }
    drop(entered);
    // `HEAD` answers carry the would-be `Content-Length` over an empty
    // body by design; comparing the two would flag every one as cut.
    if debug && method != Method::HEAD {
        // Handlers that set no header (every `Json` answer) still get a
        // `Content-Length` on the wire: hyper writes the body's exact
        // size hint.
        let content_length = resp
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .or_else(|| resp.body().size_hint().exact());
        resp = resp.map(|body| {
            Body::new(LoggedBody {
                inner: body,
                span,
                status,
                content_length,
                started,
                sent: 0,
                end: None,
            })
        });
    }
    resp
}

/// How a [`LoggedBody`] stopped producing frames.
#[derive(Debug)]
enum BodyEnd {
    /// The inner body reported its end of stream.
    Complete,
    /// The inner body yielded an error; hyper aborts the connection
    /// (that is how a streamed body that fails after the headers shows
    /// up to a client: a short read).
    Error(String),
}

/// Response body wrapper installed by [`request_span`] at `debug` level.
/// Counts the data bytes handed to hyper (not what the client
/// acknowledged) and, when dropped, logs one `response body finished`
/// line inside the request's span. `end` tells apart a node/stream error
/// (`error`, with its message), a body that ended cleanly (`complete`,
/// `ended_early` if short of `Content-Length`), and one dropped before
/// its end (`aborted`: the client went away or a write failed; hyper
/// drops the body the same way in both cases, so the body can't tell
/// them apart). Size hint and end-of-stream are forwarded unchanged, so
/// the response's framing (`Content-Length` vs chunked) is identical to
/// the unwrapped body.
struct LoggedBody {
    inner: Body,
    span: Span,
    status: u16,
    content_length: Option<u64>,
    started: Instant,
    sent: u64,
    end: Option<BodyEnd>,
}

impl HttpBody for LoggedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = &mut *self;
        // Enter the request span while the body is polled, so log lines
        // the streaming body emits (stall, unexpected ack) carry `req=N`.
        let _entered = this.span.enter();
        let polled = Pin::new(&mut this.inner).poll_frame(cx);
        match &polled {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    this.sent += data.len() as u64;
                }
            }
            Poll::Ready(Some(Err(e))) => {
                if this.end.is_none() {
                    this.end = Some(BodyEnd::Error(e.to_string()));
                }
            }
            Poll::Ready(None) => {
                if this.end.is_none() {
                    this.end = Some(BodyEnd::Complete);
                }
            }
            Poll::Pending => {}
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

impl LoggedBody {
    /// `(end, ended_early, error)` for the finish line.
    ///
    /// hyper stops polling a body as soon as it has written the
    /// announced `Content-Length` and drops it without ever seeing its
    /// end of stream, so a body dropped with every announced byte sent
    /// is complete. So is one hyper never had to poll because it was
    /// empty from the start (`204`, `304`, an empty JSON answer). Any
    /// other body dropped before its end is `aborted`: the client went
    /// away, a write failed, or the connection was torn down.
    fn outcome(&self) -> (&'static str, bool, Option<&str>) {
        let short = self.content_length.is_some_and(|n| self.sent < n);
        match &self.end {
            Some(BodyEnd::Error(e)) => ("error", true, Some(e.as_str())),
            Some(BodyEnd::Complete) => ("complete", short, None),
            None if self.inner.is_end_stream() => ("complete", short, None),
            None if self.content_length.is_some() && !short => ("complete", false, None),
            None => ("aborted", true, None),
        }
    }
}

impl Drop for LoggedBody {
    fn drop(&mut self) {
        let (end, ended_early, error) = self.outcome();
        let content_length = self
            .content_length
            .map_or_else(|| "-".to_string(), |n| n.to_string());
        let elapsed_ms = self.started.elapsed().as_millis() as u64;
        let _entered = self.span.enter();
        tracing::debug!(
            target: "ant_gateway",
            status = self.status,
            bytes_sent = self.sent,
            content_length = %content_length,
            elapsed_ms,
            end,
            ended_early,
            error = error.unwrap_or("-"),
            "response body finished"
        );
    }
}

/// Same handler for both `GET` and `HEAD`. Each retrieval handler
/// inspects the `Method` extractor itself and emits an empty body for
/// `HEAD` (axum doesn't strip it for us).
fn get_or_head<H, T, S>(handler: H) -> MethodRouter<S>
where
    H: axum::handler::Handler<T, S> + Clone,
    T: 'static,
    S: Clone + Send + Sync + 'static,
{
    on(MethodFilter::GET.or(MethodFilter::HEAD), handler)
}
