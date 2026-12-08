//! Bee-parity `POST /envelope/{address}` and `GET|PUT
//! /stewardship/{address}`.
//!
//! * `POST /envelope/{address}` (`bee/pkg/api/envelope.go`): issue a
//!   pre-signed postage stamp for a chunk address the caller will
//!   upload later — `stamper.Stamp(address, address)` against the
//!   registered issuer for the `swarm-postage-batch-id` header. `201`
//!   with `{"issuer","index","timestamp","signature"}`, issuer as an
//!   EIP-55 checksummed `0x` address (Go's `common.Address.Hex()`).
//! * `GET /stewardship/{address}` (`bee/pkg/api/stewardship.go`):
//!   traverse the content tree and report
//!   `{"isRetrievable": true|false}`.
//! * `GET /stewardship/{address}/stamps` (proposed for bee in
//!   ethersphere/bee#5682): walk the tree like the `GET` above and
//!   report, from this node's own stamp-issuer records, how many of its
//!   chunks each of the node's batches stamps and how many none does:
//!   `{"chunks","batches":[{"batchID","chunks"}],"unstamped"}`.
//! * `PUT /stewardship/{address}`: re-upload the tree — read every
//!   chunk (locally first), stamp it with the batch header's batch and
//!   push it like an upload. `200` with bee's `jsonhttp.OK(w, nil)` body:
//!   `{"code":200,"message":"OK"}`. This is how pinned content moves to
//!   a new batch (issue #348); see [`stewardship_put`].

use std::time::Duration;

use ant_control::{ActiveRequestGuard, ControlAck, ControlCommand, GatewayRequestKind};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use futures::StreamExt;
use tokio::sync::oneshot;
use tracing::warn;

use crate::act::CommandFetcher;
use crate::chunk_stream::tag_from_request;
use crate::error::json_error;
use crate::handle::GatewayHandle;
use crate::retrieval::{
    echo_tag_headers, json_response, node_unavailable, parse_postage_batch_header, parse_reference,
    request_timeout, upload_error_status, CHUNK_REQUEST_TIMEOUT, DEFAULT_REQUEST_TIMEOUT,
    MAX_REQUEST_TIMEOUT,
};
use crate::tags::TagClaimError;

/// EIP-55 checksummed rendering of a 20-byte Ethereum address — the
/// exact format Go's `common.Address.Hex()` produces for bee's
/// envelope `issuer` field: `0x` + 40 hex nibbles where each alphabetic
/// nibble is uppercased iff the corresponding nibble of
/// `keccak256(lowercase_hex_without_prefix)` is ≥ 8.
pub(crate) fn eip55_address(addr: &[u8; 20]) -> String {
    let lower = hex::encode(addr);
    let hash = ant_crypto::keccak256(lower.as_bytes());
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    for (i, c) in lower.chars().enumerate() {
        let nibble = (hash[i / 2] >> (if i % 2 == 0 { 4 } else { 0 })) & 0x0f;
        if c.is_ascii_alphabetic() && nibble >= 8 {
            out.push(c.to_ascii_uppercase());
        } else {
            out.push(c);
        }
    }
    out
}

/// `POST /envelope/{address}` — bee checks headers before the path
/// (`envelopePostHandler` maps the header struct first), so a request
/// missing the batch header on a bogus address still gets the header
/// error.
pub async fn post_envelope(
    State(handle): State<GatewayHandle>,
    Path(addr): Path<String>,
    headers: HeaderMap,
) -> Response {
    let batch_id = match parse_postage_batch_header(&headers) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let address = match parse_reference(&addr) {
        Ok(a) => a,
        Err(resp) => return resp,
    };

    let timeout = request_timeout(&headers, CHUNK_REQUEST_TIMEOUT);
    let guard = handle
        .activity
        .begin(GatewayRequestKind::Chunk, "envelope".to_string());

    let (ack_tx, ack_rx) = oneshot::channel::<ControlAck>();
    let cmd = ControlCommand::Envelope {
        address,
        batch_id,
        ack: ack_tx,
    };
    if handle.commands.send(cmd).await.is_err() {
        return node_unavailable();
    }
    guard.update(0, 1, 1, 0);

    let ack = match tokio::time::timeout(timeout, ack_rx).await {
        Ok(Ok(ack)) => ack,
        Ok(Err(_)) => return node_unavailable(),
        Err(_) => {
            return json_error(
                StatusCode::GATEWAY_TIMEOUT,
                format!("envelope timed out after {}s", timeout.as_secs()),
            );
        }
    };

    match ack {
        ControlAck::Envelope { issuer, stamp } => {
            guard.update(1, 1, 0, 0);
            json_response(
                StatusCode::CREATED,
                &serde_json::json!({
                    "issuer": eip55_address(&issuer),
                    "index": hex::encode(&stamp[32..40]),
                    "timestamp": hex::encode(&stamp[40..48]),
                    "signature": hex::encode(&stamp[48..113]),
                }),
            )
        }
        ControlAck::Error { message } => {
            // Bee's `envelopePostHandler` mappings: unusable / unknown
            // batch → 422; a full immutable bucket → 402; the rest of
            // the stamping path → 500.
            if message.contains("not usable") {
                json_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "batch not usable yet or does not exist",
                )
            } else if message.contains("overissued") {
                json_error(StatusCode::PAYMENT_REQUIRED, "batch is overissued")
            } else if message.starts_with("uploads not configured") {
                json_error(StatusCode::SERVICE_UNAVAILABLE, message)
            } else {
                json_error(StatusCode::INTERNAL_SERVER_ERROR, "stamping failed")
            }
        }
        other => {
            warn!(target: "ant_gateway", ?other, "unexpected ack from Envelope");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "unexpected node ack")
        }
    }
}

/// `GET /stewardship/{address}` — 200 `{"isRetrievable": bool}`.
pub async fn stewardship_get(
    State(handle): State<GatewayHandle>,
    Path(addr): Path<String>,
    headers: HeaderMap,
) -> Response {
    let reference = match parse_reference(&addr) {
        Ok(a) => a,
        Err(resp) => return resp,
    };

    let timeout = request_timeout(&headers, DEFAULT_REQUEST_TIMEOUT);
    let guard = handle
        .activity
        .begin(GatewayRequestKind::Chunk, "stewardship-check".to_string());

    let (ack_tx, ack_rx) = oneshot::channel::<ControlAck>();
    let cmd = ControlCommand::StewardshipGet {
        reference,
        ack: ack_tx,
    };
    if handle.commands.send(cmd).await.is_err() {
        return node_unavailable();
    }
    guard.update(0, 1, 1, 0);

    let ack = match tokio::time::timeout(timeout, ack_rx).await {
        Ok(Ok(ack)) => ack,
        Ok(Err(_)) => return node_unavailable(),
        Err(_) => {
            return json_error(
                StatusCode::GATEWAY_TIMEOUT,
                format!("stewardship check timed out after {}s", timeout.as_secs()),
            );
        }
    };

    match ack {
        ControlAck::Retrievable { retrievable } => {
            guard.update(1, 1, 0, 0);
            json_response(
                StatusCode::OK,
                &serde_json::json!({ "isRetrievable": retrievable }),
            )
        }
        ControlAck::Error { message } => {
            warn!(target: "ant_gateway", %message, "stewardship check failed");
            json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "is retrievable check failed",
            )
        }
        other => {
            warn!(target: "ant_gateway", ?other, "unexpected ack from StewardshipGet");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "unexpected node ack")
        }
    }
}

/// `GET /stewardship/{address}/stamps` — `200 {"chunks": N, "batches":
/// [{"batchID", "chunks"}], "unstamped": M}`. `batches` lists every batch
/// this node issues stamps from, sorted by id and including those that
/// stamp none of the tree; a chunk stamped by two of them counts in
/// both; `unstamped` counts the chunks none of them stamped. The walk
/// fetches only interior and manifest nodes (leaves are listed from
/// their parents), so the counts say nothing about whether the leaves
/// are retrievable — that is the plain `GET`'s question. A walk that
/// can't complete is an error, never partial counts; so is a batch whose
/// records are unavailable (`500`) or a node with no stamp issuers yet
/// (`503`). Read-only and open on the same terms as `/stamps`.
///
/// The counts are this data dir's records, with the limits
/// `stamps::stamp_chunk` lists: stamps issued by an older Ant,
/// by bee, or into a lost data dir count as unstamped; a counted chunk
/// was stamped, not necessarily delivered (a failed or partial
/// `PUT /stewardship` still leaves the chunks it stamped counted on the
/// new batch); and on a mutable batch whose bucket wrapped a counted
/// chunk may have lost its slot.
pub async fn stewardship_stamps(
    State(handle): State<GatewayHandle>,
    Path(addr): Path<String>,
    headers: HeaderMap,
) -> Response {
    let reference = match parse_reference(&addr) {
        Ok(a) => a,
        Err(resp) => return resp,
    };

    let timeout = request_timeout(&headers, DEFAULT_REQUEST_TIMEOUT);
    let guard = handle
        .activity
        .begin(GatewayRequestKind::Chunk, "stewardship-stamps".to_string());

    let (ack_tx, ack_rx) = oneshot::channel::<ControlAck>();
    let cmd = ControlCommand::StewardshipStamps {
        reference,
        ack: ack_tx,
    };
    if handle.commands.send(cmd).await.is_err() {
        return node_unavailable();
    }
    guard.update(0, 1, 1, 0);

    let ack = match tokio::time::timeout(timeout, ack_rx).await {
        Ok(Ok(ack)) => ack,
        Ok(Err(_)) => return node_unavailable(),
        Err(_) => {
            return json_error(
                StatusCode::GATEWAY_TIMEOUT,
                format!("stamps check timed out after {}s", timeout.as_secs()),
            );
        }
    };

    match ack {
        ControlAck::StewardshipStamps(view) => {
            guard.update(1, 1, 0, 0);
            json_response(StatusCode::OK, &stewardship_stamps_body(&view))
        }
        ControlAck::Error { message } => {
            warn!(target: "ant_gateway", %message, "stewardship stamps check failed");
            if message.starts_with("uploads not configured") {
                json_error(StatusCode::SERVICE_UNAVAILABLE, message)
            } else {
                json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("stamps check failed: {message}"),
                )
            }
        }
        other => {
            warn!(target: "ant_gateway", ?other, "unexpected ack from StewardshipStamps");
            json_error(StatusCode::INTERNAL_SERVER_ERROR, "unexpected node ack")
        }
    }
}

/// JSON body of `GET /stewardship/{address}/stamps`.
fn stewardship_stamps_body(view: &ant_control::StewardshipStampsView) -> serde_json::Value {
    serde_json::json!({
        "chunks": view.chunks,
        "batches": view
            .batches
            .iter()
            .map(|b| serde_json::json!({
                "batchID": hex::encode(b.batch_id),
                "chunks": b.chunks,
            }))
            .collect::<Vec<_>>(),
        "unstamped": view.unstamped,
    })
}

/// `PUT /stewardship/{address}` — re-upload the content tree rooted at
/// `address`, stamped with the `swarm-postage-batch-id` batch: bee's
/// `steward.Reupload`, and how pinned content moves onto a new batch
/// after its old one expired or ran out (issue #348). See
/// [`reupload`] for what it walks and pushes.
///
/// Bee parses the path first, then the (required) batch header. On top
/// of bee:
/// * `swarm-tag: <uid>` (a tag from `POST /tags`) reports progress while
///   it runs: `split` is the chunk count once the walk is done, `sent` /
///   `synced` count the chunks pushed. A uid that isn't a number is
///   `400`, an unknown one `404 "tag not found"`, and one another
///   re-upload or a `/chunks/stream` session is using `409 "tag in
///   use"`: the re-upload resets the tag's counters.
/// * `swarm-chunk-retrieval-timeout` bounds the whole re-upload; the
///   default is [`REUPLOAD_TIMEOUT`].
///
/// Answers: `200 {"code":200,"message":"OK"}` (bee's `jsonhttp.OK`) once
/// every chunk was pushed. A batch that can't take the stamps stops the
/// re-upload: `422` for one the node can't stamp with or the storers
/// reject as not on chain, `402` for a full one or a spent relay quota,
/// `400` for one its relay refuses otherwise, `503` with no stamp
/// issuers, `502` when the node's issuer fails ([`batch_error_status`]).
/// `500 "re-upload failed: …"` when the walk failed or some chunks
/// weren't pushed after their retries (how many, and the first error).
/// Running it again resumes: a chunk the batch already stamped keeps its
/// bucket slot, so a re-run costs no new slots. It does push every chunk
/// again (re-signed with a fresh timestamp, as bee's stamper does), so
/// through a relay a re-run counts against the batch's quota again.
pub async fn stewardship_put(
    State(handle): State<GatewayHandle>,
    Path(addr): Path<String>,
    headers: HeaderMap,
) -> Response {
    let reference = match parse_reference(&addr) {
        Ok(a) => a,
        Err(resp) => return resp,
    };
    let batch_id = match parse_postage_batch_header(&headers) {
        Ok(b) => b,
        Err(resp) => return resp,
    };
    let tag = match tag_from_request(&headers, None) {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    // Claimed before the walk, so two re-uploads can't both pass the
    // check; released when the claim drops, also on a timeout or a
    // client that goes away.
    let claim = match tag.map(|uid| handle.tags.claim_reupload(uid)).transpose() {
        Ok(c) => c,
        Err(TagClaimError::Unknown) => return json_error(StatusCode::NOT_FOUND, "tag not found"),
        Err(TagClaimError::InUse) => return json_error(StatusCode::CONFLICT, "tag in use"),
    };

    let timeout = request_timeout(&headers, REUPLOAD_TIMEOUT);
    let guard = handle.activity.begin(
        GatewayRequestKind::Chunk,
        "stewardship-reupload".to_string(),
    );
    let mut resp =
        match tokio::time::timeout(timeout, reupload(&handle, reference, batch_id, tag, &guard))
            .await
        {
            Ok(Ok(total)) => {
                tracing::info!(
                    target: "ant_gateway",
                    reference = %hex::encode(reference),
                    batch = %hex::encode(batch_id),
                    chunks = total,
                    "stewardship re-upload done",
                );
                // Bee's `jsonhttp.OK(w, nil)` renders Go's `http.StatusText(200)`.
                json_error(StatusCode::OK, "OK")
            }
            Ok(Err(e)) => {
                warn!(
                    target: "ant_gateway",
                    reference = %hex::encode(reference),
                    batch = %hex::encode(batch_id),
                    error = %e.message(),
                    "stewardship re-upload failed",
                );
                json_error(e.status(), e.message())
            }
            Err(_) => json_error(
                StatusCode::GATEWAY_TIMEOUT,
                format!("re-upload timed out after {}s", timeout.as_secs()),
            ),
        };
    if let Some(uid) = tag {
        echo_tag_headers(uid, &mut resp);
    }
    drop(claim);
    resp
}

/// Default bound on a whole `PUT /stewardship`: the most a client may
/// ask for. A site of a few thousand chunks takes minutes; a bigger one
/// that runs out of time is finished by sending the request again.
pub(crate) const REUPLOAD_TIMEOUT: Duration = MAX_REQUEST_TIMEOUT;

/// Chunks of one re-upload in flight at once: the gateway's upload width.
const REUPLOAD_CONCURRENCY: usize = 32;

/// Waits before a failed chunk's 2nd, 3rd and 4th push, and separately
/// before its 2nd, 3rd and 4th read: 100 s each, so one chunk takes at
/// most about 200 s of waits plus its tries. A batch this node bought is
/// held through the storers' propagation window by the node itself;
/// these waits add up to more than the minute or so storers take to
/// learn a batch bought moments ago elsewhere (#359), so that re-upload
/// gets through too before a "not found on-chain" counts as final.
const REUPLOAD_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(10),
    Duration::from_secs(30),
    Duration::from_secs(60),
];

/// Ceiling on one joined file span in the walk, as for `GET
/// /stewardship`: bee's traversal is uncapped.
const REUPLOAD_MAX_FILE_BYTES: usize = 16 * 1024 * 1024 * 1024;

/// Why a re-upload stopped or fell short.
#[derive(Debug)]
pub(crate) enum ReuploadError {
    /// The batch can't take these stamps: every chunk would fail the same
    /// way, so the re-upload stops at the first ([`is_batch_error`]).
    /// Carries the node's message.
    Batch(String),
    /// The tree couldn't be walked (a manifest or interior chunk is
    /// neither held locally nor retrievable).
    Walk(String),
    /// The walk finished, but `failed` of `total` chunks weren't pushed
    /// after their retries.
    Incomplete {
        failed: u64,
        total: u64,
        first: String,
    },
    /// The node loop went away.
    NodeGone,
}

impl ReuploadError {
    fn status(&self) -> StatusCode {
        match self {
            Self::Batch(m) => batch_error_status(m),
            Self::Walk(_) | Self::Incomplete { .. } => StatusCode::INTERNAL_SERVER_ERROR,
            Self::NodeGone => StatusCode::SERVICE_UNAVAILABLE,
        }
    }

    fn message(&self) -> String {
        match self {
            Self::Batch(m) => batch_error_message(m),
            Self::Walk(m) => format!("re-upload failed: {m}"),
            Self::Incomplete {
                failed,
                total,
                first,
            } => {
                format!("re-upload failed: {failed} of {total} chunks not pushed (first: {first})")
            }
            Self::NodeGone => "node loop unavailable".to_string(),
        }
    }
}

/// What a re-upload's batch error answers. Bee's `stewardshipPutHandler`
/// for its own cases (unknown or unusable → 422, no issuers → 503), and
/// [`upload_error_status`], what an upload of the same chunk would get,
/// for the rest: a full bucket or a spent relay quota → 402, a batch the
/// relay refuses otherwise → 400, one the storers reject as not on chain
/// → 422, a failing issuer (`stamp issue failed: …`, e.g. an unusable
/// stamp sidecar) → 502.
fn batch_error_status(message: &str) -> StatusCode {
    if is_unknown_batch(message) {
        StatusCode::UNPROCESSABLE_ENTITY
    } else {
        upload_error_status(message)
    }
}

/// The message for [`batch_error_status`]: bee's for its cases, the
/// node's own otherwise, so an issuer failure doesn't read as a full
/// batch.
fn batch_error_message(message: &str) -> String {
    if message.starts_with("uploads not configured") {
        message.to_string()
    } else if is_unknown_batch(message) {
        "batch not usable yet or does not exist".to_string()
    } else if is_overissued(message) {
        format!("batch is overissued: {message}")
    } else {
        format!("re-upload stopped: {message}")
    }
}

/// No issuer for the batch, or one not usable yet.
fn is_unknown_batch(message: &str) -> bool {
    !message.starts_with("uploads not configured")
        && (message.contains("not usable") || message.contains("does not exist"))
}

/// A full bucket on an immutable batch.
fn is_overissued(message: &str) -> bool {
    message.contains("overissued")
        || message.contains("saturated")
        || message.contains("bucket full")
}

/// A push error no retry can fix, which ends the whole re-upload: the
/// batch itself can't stamp (unknown, unusable, a full bucket on an
/// immutable batch, a broken issuer) or its relay refuses the chunk
/// (not on its list, a spent daily quota, a stamp it won't take — all
/// fatal for upload jobs too).
fn is_batch_error(message: &str) -> bool {
    message.starts_with("uploads not configured")
        || is_unknown_batch(message)
        || is_overissued(message)
        || message.starts_with("stamp issue failed")
        || message.starts_with("relay refused")
}

/// The storers reject the batch as not on chain. Final for a batch this
/// node bought once its propagation window is over (the node waits out
/// the window itself), but a batch bought elsewhere moments ago gets the
/// same answer for about a minute: only a chunk that still gets it after
/// all its retries ends the re-upload.
fn is_phantom_batch(message: &str) -> bool {
    message.contains("rejected by") && message.contains("not found on-chain")
}

/// Re-upload the tree under `reference` with stamps of `batch_id`.
///
/// * **The walk** is bee's traversal ([`ant_retrieval::traverse_chunk_addresses`]):
///   a SOC root is that one chunk; a mantaray manifest is walked node by
///   node, with every entry's file tree; anything else is a span tree,
///   interior nodes and leaves. Erasure-coded parity chunks are listed
///   with the leaves. A feed manifest's own nodes are covered, not the
///   feed updates it points at (as in bee).
/// * **Each chunk** is read through the node's chunk store: its local
///   copy first (pinned content is held there for good), the network
///   otherwise. It is pushed with `PushChunk`, or `PushSoc` for a
///   single-owner chunk, exactly like a fresh upload: stamped from the
///   node's issuer for `batch_id` (a chunk the batch stamped before keeps
///   its stamp and slot), through the batch's relay when it has one
///   (relay upload mode, #345), and held through a just-bought batch's
///   propagation window. Direct pushes want a receipt from the chunk's
///   own neighbourhood, as upload jobs do.
/// * **Failures:** a batch that can't stamp ends the re-upload at once
///   ([`is_batch_error`]); storers rejecting it as not on chain end it
///   once a chunk got that answer through all its retries. Any other
///   failed push or read is retried after [`REUPLOAD_RETRY_DELAYS`]; a
///   chunk that still fails is counted, and the rest go on. A chunk
///   missing locally and from the network fails the walk if it is a
///   manifest or interior node, and is counted if it is a leaf (a
///   corroborated miss isn't retried).
///
/// Returns the number of chunks pushed.
pub(crate) async fn reupload(
    handle: &GatewayHandle,
    reference: [u8; 32],
    batch_id: [u8; 32],
    tag: Option<u32>,
    guard: &ActiveRequestGuard,
) -> Result<u64, ReuploadError> {
    check_batch(handle, batch_id, reference).await?;

    let fetcher = CommandFetcher::new(handle, CHUNK_REQUEST_TIMEOUT);
    let addrs =
        ant_retrieval::traverse_chunk_addresses(&fetcher, reference, REUPLOAD_MAX_FILE_BYTES)
            .await
            .map_err(|e| ReuploadError::Walk(e.to_string()))?;
    let total = addrs.len() as u64;
    if let Some(uid) = tag {
        handle.tags.start_reupload(uid, total, reference);
    }
    guard.update(0, total, 0, 0);

    let mut pushes = futures::stream::iter(addrs)
        .map(|addr| async move { (addr, reupload_chunk(handle, addr, batch_id).await) })
        .buffer_unordered(REUPLOAD_CONCURRENCY);
    let (mut done, mut failed, mut bytes) = (0u64, 0u64, 0u64);
    let mut first_failure: Option<String> = None;
    while let Some((addr, outcome)) = pushes.next().await {
        match outcome {
            Ok(len) => {
                done += 1;
                bytes += len;
                if let Some(uid) = tag {
                    handle.tags.add_pushed(uid, 1);
                }
            }
            Err(ChunkFailure::Batch(m)) => return Err(ReuploadError::Batch(m)),
            Err(ChunkFailure::NodeGone) => return Err(ReuploadError::NodeGone),
            Err(ChunkFailure::Chunk(m)) => {
                failed += 1;
                first_failure.get_or_insert_with(|| format!("{}: {m}", hex::encode(addr)));
            }
        }
        let in_flight = (total - done - failed).min(REUPLOAD_CONCURRENCY as u64) as u32;
        guard.update(done, total, in_flight, bytes);
    }
    match first_failure {
        None => Ok(done),
        Some(first) => Err(ReuploadError::Incomplete {
            failed,
            total,
            first,
        }),
    }
}

/// Fail before the walk when the node can't stamp with `batch_id` at
/// all, as bee's `getStamper` does before `Reupload` starts. Asks the
/// batch's issuer for its record of the root.
async fn check_batch(
    handle: &GatewayHandle,
    batch_id: [u8; 32],
    reference: [u8; 32],
) -> Result<(), ReuploadError> {
    let (ack_tx, ack_rx) = oneshot::channel::<ControlAck>();
    let cmd = ControlCommand::StampedChunk {
        batch_id,
        address: reference,
        ack: ack_tx,
    };
    if handle.commands.send(cmd).await.is_err() {
        return Err(ReuploadError::NodeGone);
    }
    match tokio::time::timeout(CHUNK_REQUEST_TIMEOUT, ack_rx).await {
        Ok(Ok(ControlAck::Error { message }))
            if message.starts_with("uploads not configured")
                || message.starts_with("issuer does not exist") =>
        {
            Err(ReuploadError::Batch(message))
        }
        // A record or none, or records that can't be read (the push path
        // decides about those): the batch has an issuer.
        Ok(Ok(_)) => Ok(()),
        Ok(Err(_)) | Err(_) => Err(ReuploadError::NodeGone),
    }
}

/// Why one chunk of a re-upload wasn't pushed.
enum ChunkFailure {
    /// The batch can't stamp; see [`is_batch_error`].
    Batch(String),
    /// This chunk failed every try.
    Chunk(String),
    NodeGone,
}

/// Read `addr` and push it stamped with `batch_id`, retrying as
/// [`reupload`] describes. Returns the chunk's wire length.
async fn reupload_chunk(
    handle: &GatewayHandle,
    addr: [u8; 32],
    batch_id: [u8; 32],
) -> Result<u64, ChunkFailure> {
    let wire = read_chunk_retrying(handle, addr).await?;
    let soc = if ant_crypto::cac_valid(&addr, &wire) {
        false
    } else if ant_crypto::soc_valid(&addr, &wire) {
        true
    } else {
        return Err(ChunkFailure::Chunk(
            "read back as neither a content-addressed nor a single-owner chunk".into(),
        ));
    };
    let len = wire.len() as u64;
    let mut delays = REUPLOAD_RETRY_DELAYS.iter();
    loop {
        let message = match push_once(handle, addr, wire.clone(), batch_id, soc).await {
            Ok(()) => return Ok(len),
            Err(PushError::NodeGone) => return Err(ChunkFailure::NodeGone),
            Err(PushError::Failed(m)) if is_batch_error(&m) => return Err(ChunkFailure::Batch(m)),
            Err(PushError::Failed(m)) => m,
        };
        match delays.next() {
            Some(delay) => tokio::time::sleep(*delay).await,
            None if is_phantom_batch(&message) => return Err(ChunkFailure::Batch(message)),
            None => return Err(ChunkFailure::Chunk(message)),
        }
    }
}

/// Read `addr` through the node's chunk store (local copy first, the
/// network otherwise), retrying a failed read after
/// [`REUPLOAD_RETRY_DELAYS`]. A corroborated miss (`NotFound`) is the
/// network's answer and isn't retried.
async fn read_chunk_retrying(
    handle: &GatewayHandle,
    addr: [u8; 32],
) -> Result<Vec<u8>, ChunkFailure> {
    let mut delays = REUPLOAD_RETRY_DELAYS.iter();
    loop {
        let message = match read_once(handle, addr).await {
            Ok(wire) => return Ok(wire),
            Err(ReadError::NodeGone) => return Err(ChunkFailure::NodeGone),
            Err(ReadError::Missing(m)) => {
                return Err(ChunkFailure::Chunk(format!(
                    "not held locally or retrievable: {m}"
                )))
            }
            Err(ReadError::Failed(m)) => m,
        };
        match delays.next() {
            Some(delay) => tokio::time::sleep(*delay).await,
            None => {
                return Err(ChunkFailure::Chunk(format!(
                    "not held locally or retrievable: {message}"
                )))
            }
        }
    }
}

enum ReadError {
    /// A corroborated miss: no copy locally, and the network agrees.
    Missing(String),
    /// Anything else (not ready, timed out, an error): worth a retry.
    Failed(String),
    NodeGone,
}

/// One `GetChunkRaw` of a re-upload, keeping the ack's kind (the walk's
/// [`CommandFetcher`] folds them into one message).
async fn read_once(handle: &GatewayHandle, addr: [u8; 32]) -> Result<Vec<u8>, ReadError> {
    let (ack_tx, ack_rx) = oneshot::channel::<ControlAck>();
    // Content being moved to a new batch is expected to exist: no
    // fast-miss fan-out (issue #146).
    let cmd = ControlCommand::GetChunkRaw {
        reference: addr,
        fast_miss: false,
        bypass_cache: false,
        ack: ack_tx,
    };
    if handle.commands.send(cmd).await.is_err() {
        return Err(ReadError::NodeGone);
    }
    match tokio::time::timeout(CHUNK_REQUEST_TIMEOUT, ack_rx).await {
        Ok(Ok(ControlAck::Bytes { data })) => Ok(data),
        Ok(Ok(ControlAck::NotFound { message })) => Err(ReadError::Missing(message)),
        Ok(Ok(ControlAck::NotReady { message } | ControlAck::Error { message })) => {
            Err(ReadError::Failed(message))
        }
        Ok(Ok(other)) => Err(ReadError::Failed(format!(
            "unexpected ack from GetChunkRaw: {other:?}"
        ))),
        Ok(Err(_)) => Err(ReadError::NodeGone),
        Err(_) => Err(ReadError::Failed("chunk fetch timed out".into())),
    }
}

enum PushError {
    Failed(String),
    NodeGone,
}

/// One `PushChunk` (or `PushSoc`) of a re-upload, answered when done.
async fn push_once(
    handle: &GatewayHandle,
    addr: [u8; 32],
    wire: Vec<u8>,
    batch_id: [u8; 32],
    soc: bool,
) -> Result<(), PushError> {
    let (ack_tx, ack_rx) = oneshot::channel::<ControlAck>();
    let cmd = if soc {
        ControlCommand::PushSoc {
            address: addr,
            wire,
            batch_id,
            stamp: None,
            ack_when_stored: false,
            direct: false,
            ack: ack_tx,
        }
    } else {
        ControlCommand::PushChunk {
            wire,
            batch_id,
            stamp: None,
            // A light node has no pull-sync to move a shallow placement
            // on later; content moved to a new batch should end up where
            // it belongs, as upload jobs want.
            require_deep: true,
            ack_when_stored: false,
            direct: false,
            ack: ack_tx,
        }
    };
    if handle.commands.send(cmd).await.is_err() {
        return Err(PushError::NodeGone);
    }
    match tokio::time::timeout(DEFAULT_REQUEST_TIMEOUT, ack_rx).await {
        Ok(Ok(ControlAck::ChunkUploaded { .. })) => Ok(()),
        Ok(Ok(ControlAck::Error { message })) => Err(PushError::Failed(message)),
        Ok(Ok(other)) => Err(PushError::Failed(format!("unexpected node ack: {other:?}"))),
        Ok(Err(_)) => Err(PushError::NodeGone),
        Err(_) => Err(PushError::Failed(format!(
            "push timed out after {}s",
            DEFAULT_REQUEST_TIMEOUT.as_secs()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::eip55_address;

    /// EIP-55 test vectors from the EIP itself plus the beemock node
    /// key's address observed in the differential report.
    #[test]
    fn eip55_checksums_match_reference_vectors() {
        let cases = [
            "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed",
            "0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359",
            "0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB",
            "0xD1220A0cf47c7B9Be7A2E6BA89F429762e7b9aDb",
            "0x3B09f374c31347b5dE1F8b734873693cfB608e74",
        ];
        for want in cases {
            let mut raw = [0u8; 20];
            hex::decode_to_slice(want.trim_start_matches("0x").to_lowercase(), &mut raw).unwrap();
            assert_eq!(eip55_address(&raw), want);
        }
    }
}
