# ant-gateway

Bee-shaped HTTP gateway in front of `antd`. Lets unmodified bee
consumers — `bee-js`, `curl`, browser proxies — browse and upload
Swarm mainnet content against `antd` on `127.0.0.1:1633`.

This crate started as the smallest cut of bee's HTTP API that gets
the ultra-light read path working end-to-end (PLAN.md "Tier A");
uploads, postage, SWAP, tags, feeds, SOCs and stewardship have
landed since ([drop-in status](#bee-api-drop-in-status)). Any path
without a route answers the catch-all
`501 {code:501,message:"not implemented in ant"}`.
The compatibility contract — endpoint matrix,
JSON shapes, error envelope — is normative in [PLAN.md Appendix C][appx-c],
and the work breakdown is in [PLAN.md Appendix D][appx-d].

[appx-c]: ../../PLAN.md
[appx-d]: ../../PLAN.md

## Supported endpoints

| Path                         | Method     | Tier | Notes                                                                |
| ---------------------------- | ---------- | ---- | -------------------------------------------------------------------- |
| `/health`                    | GET        | A    | `{status, version, apiVersion}`. Constant after bind.                |
| `/readiness`                 | GET        | A    | 200 once a routing-table BZZ peer can serve (not stale; a bootnode only after 5 s in the table), 503 otherwise (#78). |
| `/node`                      | GET        | A    | `beeMode: "light"` when the node can upload, `"ultra-light"` otherwise. |
| `/addresses`                 | GET        | A    | Static identity — overlay (bare hex), ethereum (`0x…`), publicKey.   |
| `/peers`                     | GET        | A    | BZZ-handshaked peers by overlay; pre-handshake peers omitted.        |
| `/topology`                  | GET        | A    | Bee `kademlia.Snapshot`-shaped: 32-bin map plus summary fields.      |
| `/wallet`                    | GET        | A    | The node wallet's xBZZ and xDAI balances, read through the configured Gnosis RPC (`antd` falls back to a public read-only one); zero balances on Gnosis (chain ID 100) without any. |
| `/stamps`                    | GET        | A    | Every batch registered with the node, bee-shaped; an empty list when there is none. |
| `/chequebook/address`        | GET        | A    | The node's chequebook, or the all-zero address (bee's "no chequebook") when none is configured. |
| `/chequebook/balance`        | GET        | A    | The chequebook's `totalBalance` / `availableBalance`; zeros when none is configured. |
| `/chunks`                    | POST       | B    | Stamps + pushsyncs a single 32-byte content-addressed chunk.         |
| `/chunks/{addr}`             | GET / HEAD | A    | Returns wire bytes (`span ‖ payload`), matching `chunkstore.Get`.    |
| `/bytes/{addr}`              | GET / HEAD | A    | Joins the chunk tree; honors a single-range `Range` header.          |
| `/bzz`                       | POST       | B    | Single-file (`?name=…`) or tar-collection upload → Mantaray ref.     |
| `/bzz/{addr}`                | GET / HEAD | A    | Manifest root — resolves `website-index-document` if present.        |
| `/bzz/{addr}/{*path}`        | GET / HEAD | A    | Walks the manifest, joins data; `Content-Type` from manifest meta.   |
| `/v0/manifest/{addr}[/{*prefix}]` | GET   | A+   | Ant extension: paged JSON listing of a manifest in the shape of the pending bee API ([bee#5535](https://github.com/ethersphere/bee/issues/5535)): `?delimiter=&limit=&after=&sizes=` → `entries`, `commonPrefixes`, `truncated`, `nextMarker`. |
| _no route in `src/router.rs`_ | _any_     | —    | `501 {code:501, message:"not implemented in ant"}`.                  |

### Streaming, HEAD, and ranges

`/bytes`, `/bzz`, and `/chunks` all go through the streaming dispatch
path — bodies are never fully materialised in the gateway process.
`Body::from_stream` pulls ordered `BytesChunk`s from the joiner as they
land, and an HTTP client disconnect cancels the upstream retrieval task.

- **GET, no Range** — full streaming join. Headers go out as soon as the
  root span and (for `/bzz`) manifest metadata are known; the body
  follows as the joiner emits ordered subtrees.
- **HEAD** — streaming dispatch with `head_only = true`, so the daemon
  resolves manifest + root span but never fetches body chunks. Returns
  `Content-Type`, `Content-Length`, and `Accept-Ranges: bytes`.
- **GET, single Range** — streaming dispatch with a clamped interval
  mapped to the minimum set of Swarm subtrees required. Returns `206
  Partial Content` with an accurate `Content-Range`. Multi-range
  (`Range: bytes=a-b,c-d`) gets a `206 multipart/byteranges` built from
  the body collected in memory, but only for resources up to 32 MiB;
  above that the Range header is ignored and the full body streams as
  a `200`.

`GATEWAY_MAX_FILE_BYTES` (16 GiB) caps the per-request total size so a
malicious manifest claiming a multi-terabyte span is refused before any
allocation. See PLAN.md Appendix E for the full design.

### Upload endpoints (Tier B)

`POST /chunks` and `POST /bzz` are live and bee-shaped — `bee-js`'s
upload helpers and the official `swarm-cli` work against them
unchanged. Both endpoints require the `swarm-postage-batch-id`
header (32-byte hex; create one with `antctl postage create`) and
both demand that `antd` was started with a postage batch and the
batch owner's signing key:

```sh
antd \
  --gnosis-rpc-url      https://gnosis-mainnet.g.alchemy.com/v2/<key> \
  --postage-batch       0x<32-byte batch id> \
  --postage-owner-key   0x<32-byte secret>
```

`POST /chunks` accepts the wire form (`span ‖ payload`, ≤ 4104
bytes), stamps it locally with the configured `StampIssuer`, and
pushsyncs to the closest BZZ peer.

`POST /bzz` accepts either:

- A single file body — controlled by `?name=<filename>` and the
  `swarm-collection: false` header (the default). The gateway
  splits, stamps, and pushes every leaf + intermediate, then builds
  a one-entry Mantaray manifest pointing at the file root.
- A tar archive body — `swarm-collection: true` plus
  `content-type: application/x-tar`. The gateway iterates the tar
  members, splits + pushes every file, then builds a recursive
  Mantaray manifest. `swarm-index-document: <path>` and
  `swarm-error-document: <path>` set the `website-index-document` /
  `website-error-document` metadata on the root.

Response in both cases is `201 Created` with
`{"reference":"<32-byte hex>"}`. SWAP cheques are not yet emitted
when forwarders accept our pushes (see Phase 7 polish in PLAN.md
§9.0); peers tolerate this for the small volumes our upload tests
generate, but a sustained 1 GB+ upload would eventually trip
their disconnect threshold.

### `GET /chunks/stream`

One WebSocket path, two protocols, picked by the
`Sec-WebSocket-Protocol` the client offers:

- **`bee-chunk-stream-v1`** (offered by the client, selected by the
  node): bee's two-way chunk stream from
  https://github.com/ethersphere/bee/pull/5618 (bee API 9.0.0), on
  the wire exactly as bee speaks it. Each binary message is one
  protobuf `Request` (`pkg/api/pb/chunkstream.proto`): a `GetRequest`
  or a `PutRequest`. Each request gets one `GetResponse` /
  `PutResponse` keyed by the chunk address, in completion order, with
  a status (`OK`, `NOT_FOUND`, `ERROR`, `BAD_REQUEST`, `BUSY`,
  `UNAVAILABLE`). A failed request does not close the socket. Gets go
  through the `GET /chunks/{addr}` lookup, so `Swarm-Cache` /
  `?cache=` / the per-request `CacheOption` mean what `swarm-cache`
  means there (see above: `false` skips the cache read too). A Get
  that misses is `NOT_FOUND` (or `ERROR` with no peer to ask), even
  on a cold node, never `UNAVAILABLE`: `UNAVAILABLE` maps
  the same `NotReady` that `GET /chunks` answers 503, which the
  node's single-chunk lookup doesn't produce today.
  Puts are accepted only if the data rebuilds to the requested address
  as a CAC or a validly signed SOC. They are then pushed like
  `POST /chunks` / `POST /soc`, and `OK` means pushed. Stamp
  precedence: the request's pre-signed `Stamp`, its `BatchId`, then
  the connection's `Swarm-Postage-Batch-Id`, which pins every upload
  to that batch. `Swarm-Tag` is a `400` at the handshake. A bad
  connection batch is a `404` / `422` / `500` there. Close codes are
  bee's: `1003` for a non-binary, undecodable or body-less message,
  `1009` above 8 KiB (above 64 KiB the WebSocket layer itself closes
  the socket, with no code). 8 Get and 8 Put workers serve 1024-deep queues;
  a full queue answers `BUSY`, and a client that stops reading
  replies stalls the node's reads of its requests.
- **Anything else** (no subprotocol offered): the upload-only stream
  bee served before that PR, unchanged. Each binary message is a raw
  `span ‖ payload` chunk (behind a 113-byte stamp without
  `swarm-postage-batch-id`), and an empty binary message acks it.
  `swarm-tag` works, and errors close the socket. A message larger
  than a stamp plus a maximum-size SOC (4,314 bytes) closes the socket
  before it is buffered, and a client that sends nothing for 15
  minutes is dropped, as bee now does. **This differs
  from bee**, which dropped this framing and closes a raw chunk with
  `1003`: ant keeps serving it because its own clients and older
  tooling still send raw chunks. A client that wants the new protocol
  must offer `bee-chunk-stream-v1` and check that it was selected,
  which is what bee asks of its clients too.

Differences from bee on the v1 protocol:

- A pre-signed stamp is checked the way `POST /chunks` checks one: its
  signature must recover over the chunk address, and its batch must
  match a pinned connection batch. Bee's `Stamp.Valid` also checks the
  batch owner, bucket and index, which a light node has no batch store
  to read per chunk.
- A node shutting down drops the socket instead of sending bee's
  `1001`.
- A node-stamped chunk's batch is looked up in the node's own postage
  list on every chunk: `batch with id not found` when the node holds
  no issuer for it, `batch not usable yet or does not exist` once
  storers have rejected it.

### Bee-API drop-in status

The HTTP surface above gets bee-js's read path working unchanged.
The table gives today's status of the endpoints in the **drop-in**
gap of [PLAN.md "Drop-in light-node gap — prioritised
follow-on"][drop-in]. The gap class says where an endpoint was
tracked: `drop-in #N` is row N of that section; the other classes
come from its out-of-scope list, from `PLAN.md` J.5 or from an
issue. On-chain writes need an
explicit Gnosis RPC endpoint and a wallet key (in `antd`,
`--gnosis-rpc-url` and the node's own key; the read-only fallback
RPC does not sign), and answer `501` without them.

[drop-in]: ../../PLAN.md

| Path                               | Method     | Status today        | Gap class    |
| ---------------------------------- | ---------- | ------------------- | ------------ |
| `/wallet`                          | GET        | served; zeros without any Gnosis RPC | drop-in #2 |
| `/balances`, `/balances/{addr}`    | GET        | served              | drop-in #2   |
| `/settlements`, `/settlements/{addr}` | GET     | served              | drop-in #2   |
| `/timesettlements`                 | GET        | served              | drop-in #2   |
| `/chequebook/address`              | GET        | served; `0x000…` without a chequebook | drop-in #2 |
| `/chequebook/balance`              | GET        | served; zeros without a chequebook | drop-in #2 |
| `/chequebook/cheque[/{peer}]`      | GET        | served              | drop-in #2   |
| `/chequebook/deposit?amount=`      | POST       | served (on-chain write) | PLAN.md J.5 D3 |
| `/chequebook/withdraw?amount=`     | POST       | served (on-chain write) | #165 |
| `/stamps`                          | GET        | served              | drop-in #3   |
| `/stamps/{batch-id}`               | GET        | served              | drop-in #3   |
| `/stamps/{amount}/{depth}`         | POST       | served (on-chain write) | drop-in #3 |
| `/stamps/topup/{batch-id}/{amount}` | PATCH     | served (on-chain write) | drop-in #3 |
| `/stamps/dilute/{batch-id}/{depth}` | PATCH     | served (on-chain write) | drop-in #3 |
| `/tags`, `/tags/{id}`              | GET/POST/DELETE/PATCH | served    | drop-in #4   |
| `/feeds/{owner}/{topic}`           | GET/POST   | served              | drop-in #6   |
| `/soc/{owner}/{id}`                | POST       | served              | drop-in #6   |
| `/stewardship/{ref}`               | GET/PUT    | served              | drop-in #7   |
| `/envelope/{addr}`                 | POST       | served              | drop-in #7   |
| `POST /bytes` (split, no manifest) | POST       | served              | nice-to-have |
| `/pss/send/{topic}/{targets}`, `/pss/subscribe/{topic}`, `/gsoc/subscribe/{address}` | POST / GET (WebSocket) | served | Tier B+ (PLAN.md Appendix C) |
| `/transactions[/{hash}]`           | any        | 501 (permanent)     | by design — admin/restricted API |
| `/auth`, `/refresh`                | any        | 501 (permanent)     | by design — restricted-API auth |
| `/chequebook/cashout/{peer}`       | GET/POST   | 501 (permanent)     | by design — light nodes don't cash, §5.8 |
| `/pinning/*`                       | any        | 501 (permanent)     | by design — ant pins locally through `/pins` |

**Reed-Solomon recovery is on by default** (drop-in #8). Files
uploaded with a redundancy level (`Swarm-Redundancy-Level` 1-4) are
read with parity-aware geometry, and a data chunk that can't be
fetched is recovered from its siblings and parities (bee's `DATA`
strategy with recovery fallback). An unreachable root chunk falls
back to its dispersed replicas. `Swarm-Redundancy-Strategy` and
`Swarm-Redundancy-Fallback-Mode` are accepted and ignored. Nothing
needs to be switched on: `antctl get --allow-degraded-redundancy`
is a no-op, kept only so existing callers keep working.

**`Swarm-Cache: false` reads from the network** (issue #80). On
`GET`/`HEAD` `/bytes`, `/bzz` and `/chunks/{addr}` it runs the
request without the node's chunk caches: nothing is read from the
memory or disk cache and nothing retrieved is written back, so a
repeat download is as cold as the first. Bee only does the second
half (`storer.Download(false)` still serves a chunk it already holds
locally); ant also skips the read on purpose, since the header's users
(benchmarks, retrievability probes) want the network path measured,
not the local disk. Pinned and just-uploaded chunks live in the same
disk cache, so they are fetched from the network too under this
header. A value other than a Go `ParseBool` spelling is a `400`, like
bee. `/soc` and `/feeds` ignore the header.

### Web pages: `Host`, writes and WebSockets

The gateway has no auth, so it keeps web pages out by what browsers
send (issue #312, partly a port of
https://github.com/ethersphere/bee/pull/5651):

- **`Host` allowlist.** On a loopback `api-addr` only `localhost`,
  `127.0.0.1`, `[::1]`, subdomains of `localhost` (`abc.bzz.localhost`)
  and the bound IP are answered, with or without the bound port;
  anything else is `421`. This stops DNS rebinding. `allowed-hosts`
  (`--allowed-hosts`, `ant_set_gateway_allowed_hosts`) adds names
  (`host` or `host:port`, e.g. the public name a reverse proxy
  forwards; `host:443` and `host:80` also match a bare `host`, since
  browsers leave the default port out of `Host`); `*` turns the check
  off. On a non-loopback `api-addr`
  with no `allowed-hosts`, nothing is checked and a warning is logged.
  With `allowed-hosts` on a wildcard `api-addr` (`0.0.0.0`, `[::]`)
  there is no single bound IP, so IP literals clients use
  (`192.168.1.5:1633`) must be listed too.
  **This differs from bee**, which has no `Host` check.
- **Writes.** Any request other than `GET`/`HEAD`/`OPTIONS` from a web
  page is `403` unless its `Origin` is in `cors-allowed-origins`, as in
  bee. Requests with neither `Origin` nor `Sec-Fetch-Site` (curl, host
  apps) pass. **Beyond bee**, `/bzz` pages are served on the API's own
  origin, so `Sec-Fetch-Site: same-origin` (or an `Origin` naming the
  request's own `Host`) also needs the origin listed exactly; bee lets
  same-origin pages write.
- **Spending routes.** `POST /stamps/{amount}/{depth}`,
  `PATCH /stamps/topup|dilute/...`, `POST /chequebook/deposit|withdraw`,
  `POST /v0/storage/buy|extend` and `POST /v0/settlement/deposit`
  accept a web page only from an exactly listed origin; `*`, `null`
  and wildcard entries never unlock them.
- **WebSockets** (`/chunks/stream`, `/pss/subscribe`,
  `/gsoc/subscribe`): the `Origin` must be absent or listed exactly;
  `null`, `*`, wildcard entries and the API's own origin are refused
  (bee accepts its own host and `*`).
- **Preflights** get a fixed `Access-Control-Allow-Headers` list
  instead of the requested headers echoed back. A `null` entry in
  `cors-allowed-origins` logs a startup warning: every sandboxed
  iframe and cross-origin-redirected request on the web sends
  `Origin: null`.

### Other intentional non-features

- Writing or migrating to a Web3 v3 keystore (`keys/swarm.key`):
  PLAN.md D.3.2. `antd` *reads* an existing bee keystore directly
  (with `password` / `password-file` from `--config`, or
  `--password`), so operators coming from bee need no conversion; it
  never creates one. Without a keystore the node's key lives in
  `identity.json`, and `--key-file` (default `<data-dir>/signing.key`,
  64 hex characters) seeds a fresh data dir and must match an
  existing one.
- ENS resolution (`/bzz/<ens>/...`) — currently treated as a literal
  reference; bee-js's reachability checks accept the resulting `400`.
- bee-style YAML config, `antd init`, `antd start` subcommand
  shim — `antd`'s existing CLI is unchanged.
- Prometheus metrics endpoint on `:1635` and OpenAPI 3.0 spec —
  bee ships both, ant ships neither. Operator quality-of-life
  items, not part of the drop-in claim.

## How to run

The gateway is wired into `antd` and starts after the node is up.
Defaults match bee's own (`127.0.0.1:1633`), so unmodified bee-js
clients work without configuration:

```sh
# build
cargo build --release -p antd

# run with the gateway on the default address (read-only)
./target/release/antd --data-dir /tmp/ant-smoke

# or pick a different port — pass through to bee-js as $BEE_API_URL
./target/release/antd --data-dir /tmp/ant-smoke --api-addr 127.0.0.1:11633

# headless deployments (no HTTP, only the antctl UDS)
./target/release/antd --data-dir /tmp/ant-smoke --no-http-api

# enable upload endpoints (POST /chunks, /bytes, /bzz, plus SOC and feed writes)
./target/release/antd --data-dir /tmp/ant-smoke \
  --gnosis-rpc-url    https://gnosis-mainnet.g.alchemy.com/v2/<key> \
  --postage-batch     0x<32-byte batch id> \
  --postage-owner-key 0x<32-byte secret>
```

Smoke tests once peers are connected:

```sh
curl -fsS  http://127.0.0.1:1633/health
curl -fsS  http://127.0.0.1:1633/peers | jq '.peers | length'
curl -fsSI http://127.0.0.1:1633/bzz/<root>/<path>
curl -i    http://127.0.0.1:1633/transactions   # 501, not implemented

# upload (requires --postage-batch + --postage-owner-key)
curl -fsS -X POST -H 'content-type: text/plain' \
     -H "swarm-postage-batch-id: $BATCH" \
     --data-binary 'uploaded via ant' \
     'http://127.0.0.1:1633/bzz?name=hello.txt'
```

## Embedding

Embedders that want the bee API surface depend on `ant-gateway` directly:

```rust,no_run
use ant_gateway::{Gateway, GatewayHandle};

# async fn run(handle: GatewayHandle) -> anyhow::Result<()> {
let addr = "127.0.0.1:1633".parse()?;
Gateway::serve(handle, addr).await?;
# Ok(()) }
```

An embedder that must hold the port from the moment it reports success
(ant-ffi's `ant_start_gateway`) binds a `tokio::net::TcpListener` itself
and passes it to `Gateway::serve_listener(handle, listener)` instead;
`Gateway::serve` is a bind followed by that call, so both resolve the
`allowed-hosts` policy against the real bound address the same way.

Embedders that don't want the HTTP surface (most importantly the
`ant-ffi` mobile artefact) compile this crate with default features
disabled — the `http-api` feature is the only thing that pulls in
`axum` / `hyper` / `tower`, so the entire HTTP closure drops out.

## Tests

```sh
cargo test -p ant-gateway
```

Status / stub / fallback tests build the production router via the
`testkit` module and drive it through `tower::ServiceExt::oneshot` —
no socket. Retrieval tests reuse the on-disk chunk fixture in
`crates/ant-retrieval/tests/fixtures/bzz-ab7720-13-4358-2645/` (the
same one `bzz_fixture.rs` locks the joiner / mantaray walker against),
spinning up an in-process fake node loop that resolves the
`ControlCommand`s the gateway dispatches.
