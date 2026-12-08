//! `antd` — Swarm light node daemon (M1.0: mainnet dial + BZZ handshake).

mod config;
mod keystore;

use ant_control::{
    ControlAck, ControlCommand, GatewayActivity, IdentityInfo, PeerInfo, RetrievalInfo,
    StatusSnapshot, PROTOCOL_VERSION,
};
use ant_crypto::{
    ethereum_address_from_public_key, overlay_from_ethereum_address, random_overlay_nonce,
    random_secp256k1_secret, SECP256K1_SECRET_LEN,
};
use ant_gateway::{Gateway, GatewayHandle, GatewayIdentity, TagRegistry};
use ant_node::{run_node, NodeConfig};
use ant_p2p::UploadRuntime;
use anyhow::{anyhow, Context, Result};
use clap::parser::ValueSource;
use clap::{CommandFactory, FromArgMatches, Parser};
use fs4::{FileExt, TryLockError};
use k256::ecdsa::SigningKey;
use libp2p::identity::{self, Keypair};
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, oneshot, watch};
use tracing_subscriber::EnvFilter;

const AGENT: &str = concat!("antd/", env!("CARGO_PKG_VERSION"));
/// Pinned bee API version this build advertises via `/health.apiVersion`.
/// Bumped per Ant release per PLAN.md §C.5; the constant lives in the
/// binary (not in `ant-gateway`) so the gateway crate stays bee-version
/// agnostic and can be reused in other embedders.
const BEE_API_VERSION: &str = "7.2.0";

/// How often relay mode checks its allowlist file for changes. A chunk
/// on a batch that isn't listed checks it too, before it is refused
/// (`RelayPolicy::admit_reloading`, at most once a second).
const RELAY_ALLOWLIST_RELOAD: std::time::Duration = std::time::Duration::from_secs(10);

#[derive(Parser, Debug, Clone)]
#[command(name = "antd", version, about = "Ant Swarm light node (M1.0)")]
struct Opt {
    /// Path to a bee-compatible YAML config file (PLAN.md J.5.E1/E2).
    /// Lets Freedom launch `antd` with the same config it writes for
    /// bee. Explicit CLI flags override values from this file, which
    /// override the built-in defaults. Recognised keys: `api-addr`,
    /// `data-dir`, `password` / `password-file`, `mainnet` /
    /// `network-id`, `blockchain-rpc-endpoint`, `cors-allowed-origins`,
    /// `allowed-hosts`, `verbosity`, `swap-enable`, `cache-capacity`;
    /// other bee keys are accepted and ignored.
    #[arg(long)]
    config: Option<PathBuf>,

    /// Password used to decrypt a bee `keys/swarm.key` v3 keystore
    /// (PLAN.md J.5.E3). Usually supplied via the config file's
    /// `password` / `password-file`; this flag is the CLI override.
    #[arg(long)]
    password: Option<String>,

    /// File whose (trimmed) contents are the keystore password. CLI
    /// equivalent of bee's `password-file`.
    #[arg(long)]
    password_file: Option<PathBuf>,

    /// Data directory (identity + nonce persisted here).
    #[arg(long, default_value = "~/.antd")]
    data_dir: PathBuf,

    /// Swarm network id (mainnet = 1).
    #[arg(long, default_value_t = 1)]
    network_id: u64,

    /// Comma-separated bootnode multiaddrs (default: mainnet bootnodes).
    #[arg(long, value_delimiter = ',')]
    bootnodes: Option<Vec<String>>,

    /// Log level (`RUST_LOG` syntax), e.g. `info`, `debug`.
    #[arg(long, default_value = "info")]
    log_level: String,

    /// Path to the node's secp256k1 signing key: one line of 64 hex
    /// characters (an optional `0x` prefix is accepted; a raw 32-byte
    /// binary key is not). Defaults to `<data-dir>/signing.key`; a leading
    /// `~/` is expanded. An existing file is never overwritten. On a fresh
    /// data dir (no `identity.json`) it is read and becomes the node's key;
    /// if it is missing there, a random key is generated and written to it
    /// (mode 0600). If `identity.json` already exists and the file holds a
    /// different key, antd refuses to start (so data dirs that older antd
    /// pointed at one shared `--key-file`, each overwriting it with its own
    /// random key, all refuse except the one that wrote it last). When a
    /// bee keystore (`keys/swarm.key`) is present it holds the node's key,
    /// and a `--key-file` naming a different key is refused. A key file you pass
    /// that other users can read gets a warning; the default
    /// `signing.key` and `identity.json` are tightened to owner-only.
    #[arg(long)]
    key_file: Option<PathBuf>,

    /// Path to the `antctl` control socket. Defaults to `<data-dir>/antd.sock`.
    #[arg(long)]
    control_socket: Option<PathBuf>,

    /// Disable the `antctl` control socket entirely.
    #[arg(long, default_value_t = false)]
    no_control_socket: bool,

    /// Address `ant-gateway` listens on for the bee-shaped HTTP API.
    /// Default mirrors bee's own default (`127.0.0.1:1633`) so unmodified
    /// `bee-js` clients work against `antd` without configuration.
    #[arg(long, default_value = "127.0.0.1:1633")]
    api_addr: SocketAddr,

    /// Disable the bee-shaped HTTP API entirely. Useful for headless
    /// deployments that only need `antctl` access via the control
    /// socket.
    #[arg(long, default_value_t = false)]
    no_http_api: bool,

    /// CORS allowed origins for the HTTP API (bee's
    /// `cors-allowed-origins`). Comma-separated; `*` allows any origin
    /// and the literal `null` allows opaque-origin pages. Freedom sets
    /// this to `null` so its `bzz://` dweb pages can call `window.swarm`
    /// (PLAN.md J.4.8). Beyond bee, `scheme://*.host` (e.g.
    /// `https://*.bzz.example`) allows every subdomain of `host` on that
    /// scheme, without port; `host` needs at least two labels, and any
    /// other entry containing `*` is rejected at startup. Empty
    /// (default) disables CORS, matching a bee node started without the
    /// option. The list also gates writes (issue #312): a non-GET
    /// request from a web page is refused (`403`) unless its origin is
    /// in this list, and one from a page this API serves itself
    /// (`Sec-Fetch-Site: same-origin`) unless its origin is listed
    /// exactly. The wallet-spending routes (`POST /stamps/...`,
    /// `PATCH /stamps/topup|dilute/...`, `POST /chequebook/deposit|withdraw`,
    /// `POST /v0/storage/*`, `POST /v0/settlement/deposit`) and WebSocket
    /// upgrades accept a web page only when its origin is listed here
    /// exactly (`*`, `null` and wildcard entries don't unlock them).
    /// `null` matches every sandboxed or redirected page on the web;
    /// a startup warning says so.
    #[arg(long, value_delimiter = ',')]
    cors_allowed_origins: Vec<String>,

    /// Extra `Host` names the HTTP API answers (ant extension, issue
    /// #312), comma-separated: `host` (any port) or `host:port`
    /// (`host:443`/`host:80` also match a bare `host`), e.g. the public
    /// name a reverse proxy forwards. On a loopback
    /// `--api-addr` only `localhost`, `127.0.0.1`, `[::1]`, subdomains of
    /// `localhost` and the bound IP are answered without it (others get
    /// `421`), which stops DNS-rebinding pages. `*` turns the check off.
    /// On a non-loopback `--api-addr` with no entries the check is off
    /// and a warning is logged. With entries on a wildcard `--api-addr`
    /// (`0.0.0.0`, `[::]`) there is no single bound IP, so list any IP
    /// literal clients use (`192.168.1.5`) as well.
    #[arg(long, value_delimiter = ',')]
    allowed_hosts: Vec<String>,

    /// Relay mode (issue #346): also serve a public `/chunks/stream` on
    /// this address, for chunks other nodes stamped themselves with
    /// batches on `--relay-allowlist`. This node pushes them and pays
    /// SWAP, so it needs a funded chequebook. Only `/chunks/stream` and
    /// `/health` are served there; the full API stays on `--api-addr`,
    /// where `GET /v0/relay` reports per-batch usage.
    #[arg(long, requires = "relay_allowlist")]
    relay_addr: Option<SocketAddr>,

    /// The relay's allowlist: a JSON file listing the batches it accepts,
    /// each with owner, depth and bucket depth. Re-read when it changes
    /// (checked every 10 s, and before a chunk on an unlisted batch is
    /// refused).
    #[arg(long, requires = "relay_addr")]
    relay_allowlist: Option<PathBuf>,

    /// The relay's default rate limit per batch, in chunks per second.
    /// An allowlist entry's `chunksPerSecond` overrides it.
    #[arg(long, default_value_t = 100)]
    relay_chunks_per_second: u32,

    /// The relay's default quota per batch, in chunks per UTC day. Unset:
    /// none. An allowlist entry's `maxChunksPerDay` overrides it.
    #[arg(long)]
    relay_max_chunks_per_day: Option<u64>,

    /// Don't verify-and-heal relayed chunks (issue #347). By default the
    /// relay reads every chunk it pushed back from the network, pushes the
    /// missing ones again with their own stamps, and answers
    /// `POST /v0/relay/durability`; the queue lives in
    /// `<data-dir>/relay-heal`. The read-backs roughly double the relay's
    /// bandwidth.
    #[arg(long, requires = "relay_addr")]
    no_relay_heal: bool,

    /// Externally reachable multiaddrs to advertise via libp2p-identify.
    /// Bee bootnodes stall our handshake by 10 s when their peerstore lacks a
    /// publicly-routable multiaddr for us, so operators behind NAT should
    /// pass their public ip/tcp multiaddr here (comma-separated for multiple).
    #[arg(long, value_delimiter = ',')]
    external_address: Vec<String>,

    /// Dial peers' private, loopback and link-local underlays even when this
    /// host isn't on the same subnet. By default only globally routable
    /// underlays (plus private ones inside a subnet this host is attached
    /// to) are dialed, since hive gossip carries bee nodes' Docker /
    /// Kubernetes pod addresses and dialing those from a hosted server looks
    /// like a network scan. Also keeps peers' gossiped DNS-named underlays
    /// (`/dns4/…`), which are dropped by default because the name can
    /// resolve to any of those. Enable only for dev/test networks that live
    /// on a single private network or on loopback.
    #[arg(long)]
    allow_private_dials: bool,

    /// Path to the JSON peer snapshot. Defaults to `<data-dir>/peers.json`.
    /// Loaded at startup to warm the dial pipeline so the next run skips the
    /// bootnode hop, flushed every 30 s and on shutdown.
    #[arg(long)]
    peers_file: Option<PathBuf>,

    /// Disable the peer snapshot entirely. Every restart will re-bootstrap
    /// through the bootnodes; useful for diagnosing peer-discovery issues.
    #[arg(long, default_value_t = false)]
    no_peerstore: bool,

    /// Override the peer-set target — how many BZZ-handshake-complete peers
    /// the swarm loop tries to keep online. Default (`None`) leaves
    /// `ant-p2p`'s baked-in `DEFAULT_TARGET_PEERS` (100), which is the
    /// right size for cheap-CPU light-mode operation. Raise it for wider
    /// connectivity and routing-table coverage, more redundancy when
    /// peers drop, or more parallelism on a node that pays its way with
    /// a funded chequebook (SWAP). Each connected bee peer extends its
    /// own small pseudosettle (free-tier) allowance, so a larger peer set
    /// also draws more unpaid bandwidth in total; that allowance exists
    /// for light use, not as throughput to scale up. If uploads or
    /// downloads hit the free-tier wall, fund the chequebook instead.
    #[arg(long)]
    target_peers: Option<usize>,

    /// Delete `<data-dir>/peers.json` (or `--peers-file`) before startup.
    /// One-shot equivalent of `antctl peers reset` for when the daemon isn't
    /// running yet.
    #[arg(long, default_value_t = false)]
    reset_peerstore: bool,

    /// Scope the in-memory chunk cache to a single `antctl get` invocation
    /// instead of sharing it across the daemon's lifetime. Each request
    /// still gets a cache (so retries within the same request skip the
    /// network for chunks already pulled), but a second request for the
    /// same reference starts cold. Useful for reproducing transient
    /// retrieval failures and benchmarking cold-path latency.
    #[arg(long, default_value_t = false)]
    per_request_chunk_cache: bool,

    /// Dump every chunk fetched during a `GetBytes` / `GetBzz` request
    /// to `<DIR>/<hex_addr>.bin` (raw wire bytes: 8-byte LE span ||
    /// payload). Combined with the `MapFetcher::from_dir` helper this
    /// lets the integration tests in `ant-retrieval` replay a real
    /// `antctl get` offline. Debug builds only; release `antd` does not
    /// expose the flag. The directory is created if missing.
    #[cfg(debug_assertions)]
    #[arg(long, value_name = "DIR")]
    record_chunks: Option<PathBuf>,

    /// Path to the persistent (SQLite-backed) chunk cache. Defaults to
    /// `<data-dir>/chunks.sqlite`. Holds the second-tier cache that
    /// sits between the in-memory LRU and the network retrieval path
    /// (see PLAN.md § 6.1).
    #[arg(long)]
    disk_cache_path: Option<PathBuf>,

    /// Hard upper bound on the persistent chunk cache size, in
    /// gigabytes. Defaults to 10 GB (matches the `antd` desktop /
    /// Raspberry Pi default in PLAN.md § 6.1). When the on-disk total
    /// crosses this cap, the cache evicts oldest-by-`last_access`
    /// rows down to ~95% of the cap.
    #[arg(long, default_value_t = 10)]
    disk_cache_max_gb: u64,

    /// Bee's `cache-capacity`: the persistent chunk cache cap in
    /// *chunks*, turned into bytes the way bee's help text says
    /// (× 4096; bee's default 1000000 ≈ 4 GB). Also read from the
    /// `--config` file's `cache-capacity` key, so a bee config keeps its
    /// cache size. An explicit `--disk-cache-max-gb` wins over the
    /// file's value (and can't be combined with this flag); with
    /// neither set, the `--disk-cache-max-gb` default applies. Pinned
    /// chunks are outside the cap, as in bee.
    #[arg(long, value_name = "CHUNKS", conflicts_with = "disk_cache_max_gb")]
    cache_capacity: Option<u64>,

    /// Disable the persistent chunk cache entirely. Retrieval falls
    /// back to the legacy `memory -> network` lookup order. Useful
    /// when the disk has no spare capacity for a long-lived cache,
    /// or when you want every restart to start cold.
    #[arg(long, default_value_t = false)]
    no_disk_cache: bool,

    /// Gnosis Chain JSON-RPC endpoint used to read the postage batch
    /// metadata at startup (depth, bucket depth, immutability flag).
    /// Falls back to `GNOSIS_RPC_URL` env var. Required when
    /// `--postage-batch` is set.
    #[arg(long)]
    gnosis_rpc_url: Option<String>,

    /// Gnosis RPC endpoint used **only** for the startup recovery log
    /// scans (`eth_getLogs` over the xBZZ `Transfer` event) that
    /// rediscover this node's owned postage batches and chequebook from
    /// its EOA. Kept separate from `--gnosis-rpc-url` because many
    /// general-purpose RPCs (e.g. Alchemy's free tier, capped at a
    /// 10-block `eth_getLogs` range) cannot serve a wide historical log
    /// scan, while the default public endpoint here can. Falls back to
    /// the `GNOSIS_LOGS_RPC_URL` env. Set to an empty string to disable
    /// on-chain recovery entirely.
    #[arg(
        long,
        env = "GNOSIS_LOGS_RPC_URL",
        hide_env_values = true,
        default_value = "https://rpc.gnosischain.com"
    )]
    gnosis_logs_rpc_url: String,
    /// An explicitly unverified source for the wallet's transfer scan
    /// (rediscovering batches and the chequebook): one provider that
    /// serves the whole history in a single `eth_getLogs`, for when
    /// `--gnosis-logs-rpc-url` is a verified route that can only serve a
    /// few thousand blocks at a time (Freedom's chain bridge serves both).
    /// A span the logs RPC can't serve in a few requests is read from it
    /// once instead of window by window; each batch and chequebook found
    /// is still checked through the logs RPC, and `/health.walletScan`
    /// reads `confirming` until the logs RPC confirms the span in the
    /// background. While it fails, the scan reads on window by window
    /// through the logs RPC, trying it again every 64 windows. Falls back
    /// to the `GNOSIS_UNVERIFIED_LOGS_RPC_URL` env.
    /// Unset (the default), such a span is read window by window.
    #[arg(long, env = "GNOSIS_UNVERIFIED_LOGS_RPC_URL", hide_env_values = true)]
    gnosis_unverified_logs_rpc_url: Option<String>,

    /// `PostageStamp` contract address (mainnet default keeps matching
    /// upstream bee). Override only when running against a fork.
    #[arg(long, default_value = "0x45a1502382541Cd610CC9068e88727426b696293")]
    postage_contract: String,

    /// 32-byte postage batch id (`0x` + 64 hex). Enables uploads
    /// (`POST /chunks`, gateway `/bytes`) by binding stamps to this
    /// batch on the chain. Falls back to `STORAGE_STAMP_BATCH_ID` env.
    #[arg(long)]
    postage_batch: Option<String>,

    /// 32-byte secp256k1 secret of the batch owner (the address
    /// returned by `batchOwner(batch_id)` on the `PostageStamp`
    /// contract). Required to sign stamps. Falls back to
    /// `STORAGE_STAMP_PRIVATE_KEY` env. The bee node mnemonic at
    /// derivation path `m/44'/60'/0'/0/1` produces this key for the
    /// default Ant test setup.
    #[arg(long)]
    postage_owner_key: Option<String>,

    /// On startup, do **not** auto-resume upload jobs that were in
    /// `running` state when the daemon last shut down. They're
    /// loaded into memory and listed by `antctl upload list` as
    /// `paused`, so the operator can inspect them and `antctl
    /// upload resume <id>` deliberately. Default behaviour
    /// (auto-resume) matches the "I closed my laptop"
    /// expectation and is what most operators want.
    #[arg(long, default_value_t = false)]
    no_resume_uploads: bool,

    /// 20-byte chequebook contract address (`0x` + 40 hex). When set
    /// alongside `--swap-key`, the daemon enables outbound SWAP
    /// settlement: pushsync and retrieval debt share one balance per
    /// peer, as in bee, and once it reaches half the peer's payment
    /// threshold (after the free pseudosettle refresh) an EIP-712 cheque
    /// worth `units × exchange + deduction` at bee's oracle rate pays it,
    /// while `--swap-enable` is on and the chequebook has funds. Falls
    /// back to `CHEQUEBOOK_ADDRESS` env. The chequebook's on-chain
    /// `issuer()` view must return the EOA derived from `--swap-key`.
    #[arg(long)]
    chequebook: Option<String>,

    /// 32-byte secp256k1 secret of the chequebook's issuer EOA
    /// (`0x` + 64 hex). Falls back to `SWAP_OWNER_KEY` and then
    /// `WALLET_PRIVATE_KEY`. Same key bee derives at
    /// `m/44'/60'/0'/0/0` of the node mnemonic by default; we keep
    /// the convention that the wallet key is also the chequebook
    /// owner. Required when `--chequebook` is set; ignored otherwise.
    #[arg(long)]
    swap_key: Option<String>,

    /// Skip the startup `factory.deployedContracts(chequebook)`
    /// sanity check. Bee silently rejects cheques drawn on
    /// chequebooks that aren't registered with the official
    /// `SimpleSwapFactory`, so by default we refuse to enable
    /// outbound SWAP settlement against an unregistered
    /// chequebook (the daemon still starts, but with pushsync-swap
    /// disabled, so we don't waste bandwidth signing cheques
    /// peers will silently drop). Pass this flag for devnet /
    /// custom-factory scenarios where the check is the wrong
    /// answer.
    #[arg(long, default_value_t = false)]
    chequebook_allow_unverified: bool,

    /// Disable first-run chequebook auto-deploy. By default, on the
    /// first light start with a funded node wallet and no chequebook
    /// configured (`--chequebook`) or persisted, `antd` deploys a
    /// fresh factory-registered chequebook (issuer = node EOA),
    /// funds it with `--chequebook-deposit-plur` xBZZ, and persists
    /// the association at `<data-dir>/chequebook.json` so subsequent
    /// starts reuse it (deploy-once, reuse-forever — same shape as
    /// bee's statestore). The same resolution runs again after a
    /// `POST /stamps` buy while settlement is still off (a wallet that
    /// was unfunded at startup). Pass this to opt out of all automatic
    /// chequebook spending, the deploy and the deposit top-up alike,
    /// and run without outbound SWAP settlement until you supply a
    /// chequebook manually.
    #[arg(long, default_value_t = false)]
    no_auto_chequebook: bool,

    /// Read the node wallet's whole xBZZ transfer history again at
    /// startup instead of continuing the scan saved in
    /// `<data-dir>/transfer-scan-<chain>-0x<eoa>.json`, and replace it.
    /// Each start normally reads only the blocks since the last one; if
    /// an RPC once answered a window incompletely (a backend far behind
    /// the head), a postage batch bought in it isn't rediscovered until
    /// this flag is passed. As slow as a first start behind a
    /// range-capped log RPC; it reads through the logs RPC only, never
    /// `--gnosis-unverified-logs-rpc-url`. The scan for batches another
    /// address created for the node (#344) reads its history again too,
    /// also through the logs RPC only. (Before deploying a
    /// chequebook, `antd` confirms "none" on its own by reading again
    /// every block no full pass has confirmed yet.)
    #[arg(long, default_value_t = false)]
    rescan_chain_history: bool,

    /// Target xBZZ deposit behind the node's chequebook, in PLUR
    /// (1 BZZ = 1e16 PLUR). A freshly deployed chequebook is funded
    /// with it, and an antd-managed one is topped back up to it at
    /// startup and after each `POST /stamps` buy. Never withdrawn from; capped
    /// to the node wallet's xBZZ, so a thin wallet gives a smaller (or
    /// zero) deposit rather than a failed transfer. Default 0.001 xBZZ,
    /// shared with `ant-ffi`
    /// (`ant_chain::chequebook_store::DEFAULT_CHEQUEBOOK_DEPOSIT_PLUR`).
    /// Ignored for a manually supplied chequebook. A host adds more on
    /// demand with `POST /v0/settlement/deposit?amount=<PLUR>&maxXdaiWei=<wei>`
    /// (the cap from `GET /v0/settlement/deposit?amount=`). Falls
    /// back to `CHEQUEBOOK_DEPOSIT_PLUR` env.
    #[arg(
        long,
        env = "CHEQUEBOOK_DEPOSIT_PLUR",
        default_value_t = ant_chain::chequebook_store::DEFAULT_CHEQUEBOOK_DEPOSIT_PLUR
    )]
    chequebook_deposit_plur: u128,

    /// SWAP settlement on or off for the node: bee's `swap-enable`
    /// (also read from the `--config` file's `swap-enable` key; the flag
    /// wins). On (the default), downloads (issue #121) and uploads
    /// (issue #127) pay peers with SWAP cheques from the chequebook once
    /// the debt to a peer reaches half its payment threshold, after the
    /// free pseudosettle refresh, as bee does: one balance per peer,
    /// cheques worth `units × exchange + deduction` at bee's oracle rate
    /// (about 0.75 xBZZ per fully paid GB), never more than the
    /// chequebook holds. That lifts downloads past the free tier's ~5-6
    /// Mbit/s ceiling. Needs a funded chequebook and a Gnosis RPC to read
    /// its balance; without them it does nothing. `false` keeps both on
    /// the free tier even with a funded chequebook. The default differs
    /// from bee's, which is `false` (`cmd/bee/cmd/cmd.go`): a bee config
    /// that leaves the key out pays here, so set `swap-enable: false` to
    /// match it. Also readable and settable at runtime over the API
    /// (`GET`/`PUT /v0/settlement/swap`). Falls back to
    /// `ANT_SWAP_ENABLE` env.
    #[arg(
        long = "swap-enable",
        env = "ANT_SWAP_ENABLE",
        default_value_t = true,
        action = clap::ArgAction::Set,
        value_name = "BOOL"
    )]
    swap_enable: bool,

    /// Confirm the outstanding liability of a chequebook (`0x…`) whose
    /// cheque figures were lost with an unparseable outbound ledger, and
    /// let the node pay cheques from it again, for downloads and uploads
    /// alike. While the ledger's `.lost` marker names a loss, the node pays
    /// no cheques (downloads or uploads) from any chequebook that used
    /// the file (the node logs it, and `/chequebook/balance` reports
    /// `chequeLedgerLost`). Confirming accepts that peers paid before the
    /// loss hold cheques the node can't see: they may refuse new cheques,
    /// and disconnect the node, until its restarted cumulatives pass what
    /// they hold. An unparseable marker is replaced by one confirming only
    /// this chequebook (every other one stays lost), so it never has to be
    /// deleted by hand. A chequebook deployed after the loss, and one whose
    /// ledger was open when the file was lost, need no confirmation.
    /// Repeatable; applied at start, before the node runs.
    #[arg(long = "confirm-cheque-liability", value_name = "CHEQUEBOOK")]
    confirm_cheque_liability: Vec<String>,
}

#[derive(Serialize, Deserialize)]
struct IdentityFile {
    /// 32-byte secp256k1 secret (hex).
    signing_key: String,
    /// 32-byte overlay nonce (hex).
    overlay_nonce: String,
    /// libp2p identity as protobuf (hex), or regenerated from signing key if absent.
    #[serde(default)]
    libp2p_keypair: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let process_start = Instant::now();
    // Parse via `ArgMatches` (not the `Opt::parse()` shortcut) so the
    // config-file merge can tell which settings came from the command
    // line — those win over the config file (PLAN.md J.5.E2).
    let matches = Opt::command().get_matches();
    let mut opt = match Opt::from_arg_matches(&matches) {
        Ok(o) => o,
        Err(e) => e.exit(),
    };
    let (resolved_password, ignored_config_keys) = apply_config_file(&mut opt, &matches)?;
    validate_cors_origins(&opt.cors_allowed_origins)?;
    validate_allowed_hosts(&opt.allowed_hosts)?;
    let data_dir = expand_tilde(&opt.data_dir);
    std::fs::create_dir_all(&data_dir)
        .with_context(|| format!("create data dir {}", data_dir.display()))?;

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&opt.log_level)),
        )
        .init();
    // Logged only now: the config merge above runs before the subscriber
    // exists (it decides the log level), so anything it logged was lost.
    if !ignored_config_keys.is_empty() {
        tracing::debug!(
            target: "antd",
            "ignoring {} unmodelled bee config key(s): {}",
            ignored_config_keys.len(),
            ignored_config_keys.join(", "),
        );
    }

    // Held for the lifetime of the daemon: dropping the `File` releases the
    // advisory `flock`. Bound at function scope (not in a helper) so it stays
    // alive until `main` returns.
    let _instance_lock = acquire_instance_lock(&data_dir.join("antd.lock"))?;

    // Under the instance lock, before any rediscovery copies bee's
    // stamperstore: a copy left by an earlier run that was killed mid-copy
    // can't be in use by anyone now.
    remove_stale_bee_copies(&data_dir).await;

    raise_nofile_soft_limit();

    // Under the instance lock, before the node opens the ledger.
    confirm_cheque_liabilities(&data_dir, &opt.confirm_cheque_liability)?;

    let (signing_secret, overlay_nonce, libp2p_keypair) = load_node_identity(
        &data_dir,
        opt.key_file.as_deref(),
        resolved_password.as_deref(),
    )?;

    let vk = *(SigningKey::from_bytes((&signing_secret).into())
        .context("invalid signing key")?
        .verifying_key());
    let eth = ethereum_address_from_public_key(&vk);
    let overlay = overlay_from_ethereum_address(&eth, opt.network_id, &overlay_nonce);
    let public_key_compressed = vk.to_encoded_point(true).as_bytes().to_vec();
    tracing::info!(
        target: "antd",
        "loaded identity eth=0x{} overlay=0x{}",
        hex::encode(eth),
        hex::encode(overlay),
    );

    let bootnodes: Vec<_> = match &opt.bootnodes {
        Some(v) => v.iter().filter_map(|s| s.parse().ok()).collect(),
        None => ant_p2p::default_mainnet_bootnodes(),
    };

    let external_addrs: Vec<libp2p::multiaddr::Multiaddr> = opt
        .external_address
        .iter()
        .filter_map(|s| match s.parse() {
            Ok(m) => Some(m),
            Err(e) => {
                tracing::warn!(target: "antd", "skipping invalid --external-address {s:?}: {e}");
                None
            }
        })
        .collect();

    let peer_id = libp2p_keypair.public().to_peer_id();
    let control_socket = opt
        .control_socket
        .clone()
        .map_or_else(|| data_dir.join("antd.sock"), |p| expand_tilde(&p));

    // Bind the control socket NOW, before anything else spawns: a bad
    // path (deep data dirs exceed `sun_path`'s ~104-byte limit) must
    // surface here — with a private per-user fallback and, failing that, a
    // warning — never as a fatal error seconds after the node started
    // serving (issue #39). The accept loop is spawned after the node
    // task below; connections made in between just wait in the backlog.
    #[cfg(unix)]
    let control_bound = if opt.no_control_socket {
        None
    } else {
        bind_control_socket(&control_socket, &data_dir)
    };
    #[cfg(unix)]
    let control_socket_display = control_bound
        .as_ref()
        .map_or_else(String::new, |b| b.socket_path().display().to_string());
    #[cfg(not(unix))]
    let control_socket_display = String::new();

    let started_at_unix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let initial_snapshot = StatusSnapshot {
        agent: AGENT.to_string(),
        protocol_version: PROTOCOL_VERSION,
        network_id: opt.network_id,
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
        // The path the socket actually bound to (fallback-aware), not
        // the intended one; empty when disabled or bind failed.
        control_socket: control_socket_display,
        retrieval: RetrievalInfo::default(),
        // Chain init hasn't run yet; the swarm loop republishes the
        // real value as soon as it starts, and flips it to `true` when
        // the `LateChainInit` lands.
        chain_ready: false,
        settlement: ant_control::SettlementInfo::default(),
    };
    let (status_tx, status_rx) = watch::channel(initial_snapshot);

    let peerstore_path = if opt.no_peerstore {
        None
    } else {
        Some(
            opt.peers_file
                .clone()
                .map_or_else(|| data_dir.join("peers.json"), |p| expand_tilde(&p)),
        )
    };
    if let Some(p) = &peerstore_path {
        tracing::info!(target: "antd", "peer snapshot at {}", p.display());
        if opt.reset_peerstore {
            match std::fs::remove_file(p) {
                Ok(()) => tracing::info!(
                    target: "antd",
                    "--reset-peerstore: removed {}",
                    p.display(),
                ),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => tracing::info!(
                    target: "antd",
                    "--reset-peerstore: {} did not exist, nothing to do",
                    p.display(),
                ),
                Err(e) => tracing::warn!(
                    target: "antd",
                    "--reset-peerstore: failed to unlink {}: {e}",
                    p.display(),
                ),
            }
        }
    } else if opt.reset_peerstore {
        tracing::warn!(
            target: "antd",
            "--reset-peerstore ignored: peerstore is disabled (--no-peerstore)",
        );
    }

    // Control socket → node loop command channel. Sized at 32: control
    // commands are rare (operator-driven), and even a burst from a scripted
    // client is trivially below this depth. Allocating the channel even when
    // `--no-control-socket` is set keeps `NodeConfig` shape consistent; the
    // sender is dropped below and the receiver's select arm idles on a
    // perpetual `recv().await`.
    let (cmd_tx, cmd_rx) = mpsc::channel::<ControlCommand>(32);

    if opt.per_request_chunk_cache {
        tracing::info!(
            target: "antd",
            "chunk cache scoped to per-request (--per-request-chunk-cache)",
        );
    }

    let chunk_record_dir = resolve_chunk_record_dir(
        #[cfg(debug_assertions)]
        opt.record_chunks.as_deref(),
    )?;

    let disk_cache = if opt.no_disk_cache {
        tracing::info!(target: "antd", "persistent chunk cache disabled (--no-disk-cache)");
        None
    } else {
        let path = opt
            .disk_cache_path
            .clone()
            .map_or_else(|| data_dir.join("chunks.sqlite"), |p| expand_tilde(&p));
        let max_bytes = disk_cache_max_bytes(&opt);
        match ant_retrieval::DiskChunkCache::open(&path, max_bytes) {
            Ok(c) => {
                tracing::info!(
                    target: "antd",
                    path = %path.display(),
                    max_bytes,
                    used_bytes = c.used_bytes(),
                    "opened persistent chunk cache",
                );
                Some(Arc::new(c))
            }
            Err(e) => {
                // A failed disk-cache open is recoverable: log loudly
                // and fall back to the in-memory tier alone, rather
                // than refusing to start the daemon. Operators on a
                // full disk would otherwise lose remote retrieval
                // entirely until the disk gets cleared.
                tracing::warn!(
                    target: "antd",
                    path = %path.display(),
                    "failed to open persistent chunk cache: {e}; falling back to in-memory only",
                );
                None
            }
        }
    };

    // The node loop's in-memory chunk cache, built here (not by the
    // swarm loop) so the gateway's `/v0/cache` routes can empty it.
    let memory_cache = Arc::new(ant_retrieval::InMemoryChunkCache::with_default_capacity());
    let chunk_caches = ant_retrieval::ChunkCaches {
        disk: disk_cache.clone(),
        memory: memory_cache.clone(),
    };

    // Single shared registry for in-flight gateway HTTP requests.
    // Built unconditionally so the node loop can read from it; only
    // the gateway side ever writes when `--no-http-api` is set, in
    // which case `gateway_activity` stays empty and `antop`
    // shows zero gateway rows. Empty registry costs one `Arc` and
    // a `Mutex<HashMap>` — well below a rounding error.
    let gateway_activity: Arc<GatewayActivity> = GatewayActivity::new();

    // `antctl upload` job manager. Built unconditionally — listing
    // and inspecting jobs work even when no postage batch is
    // configured. Actually starting a new job will fail (with the
    // standard "uploads not configured" error) on `PushChunk`
    // until the operator wires postage. Persistent state lives at
    // `<data-dir>/uploads/<job_id>.json`, atomically rewritten on
    // each checkpoint (same idiom as `StampIssuer`).
    // Default batch for `antctl upload` jobs that don't name one: the
    // operator's startup `--postage-batch`, if any. Gateway uploads pass
    // the batch via the `Swarm-Postage-Batch-Id` header instead.
    let default_upload_batch = opt
        .postage_batch
        .clone()
        .or_else(|| std::env::var("STORAGE_STAMP_BATCH_ID").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .and_then(|hex_id| {
            let stripped = strip_0x(&hex_id);
            let mut out = [0u8; 32];
            hex::decode_to_slice(stripped, &mut out).ok().map(|()| out)
        });
    let upload_manager = ant_node::UploadManager::new(
        data_dir.join("uploads"),
        cmd_tx.clone(),
        default_upload_batch,
    )
    .with_context(|| {
        format!(
            "open upload state dir at {}",
            data_dir.join("uploads").display()
        )
    })?
    // Let heal re-push missing chunks from the local chunk store
    // (where the PushChunk handler already persisted them) instead of
    // re-reading the source file — so heal survives a deleted source
    // and a node restart.
    .with_disk_cache(disk_cache.clone())
    // Read the live status watch so the automatic post-upload heal can
    // also promote shallow placements once the node is well-connected
    // enough for its closest-peer probe to be trustworthy (Sketch B).
    .with_status_watch(Some(status_rx.clone()));
    let restored_jobs = upload_manager
        .rehydrate_from_disk(!opt.no_resume_uploads)
        .with_context(|| {
            format!(
                "scan upload state dir {}",
                upload_manager.state_dir().display()
            )
        })?;
    if restored_jobs > 0 {
        tracing::info!(
            target: "antd",
            count = restored_jobs,
            auto_resume = !opt.no_resume_uploads,
            "rehydrated upload jobs from disk",
        );
    }

    // SWAP listener always-on. Inbound cheques don't require us to own
    // a chequebook (we're the beneficiary, not the issuer), so the
    // only inputs we need are our EOA and the chain id. The ledger
    // persists at `<data-dir>/swap_credits.json`; cheque monotonicity
    // survives restarts.
    let swap_cfg = ant_p2p::SwapConfig {
        our_beneficiary: eth,
        chain_id: ant_chain::tx::GNOSIS_CHAIN_ID,
        ledger_path: data_dir.join("swap_credits.json"),
        events_tx: None,
    };

    // Spawn the node loop BEFORE the chain init below. The swarm needs
    // none of the chain state to bootstrap, and the startup Gnosis RPC
    // reads (postage batch validation/rediscovery, chequebook
    // resolution) cost seconds — serialized in front of `run_node` they
    // were the dominant term of `time_to_first_peer_s` (~2.8 s of a
    // 3.1 s cold start, measured 2026-07-07). The chain-derived inputs
    // (`upload`, `pushsync_swap`) follow through `late_chain_tx`; until
    // they arrive the loop treats uploads as unconfigured
    // (`StatusSnapshot::chain_ready = false` is the client-visible
    // signal). The gateway still comes up after chain init — it needs
    // `light_mode` and the chequebook address at construction.
    let (late_chain_tx, late_chain_rx) = mpsc::channel::<ant_node::LateChainInit>(1);
    let mut node_task = tokio::spawn(run_node(
        NodeConfig::mainnet_default(signing_secret, overlay_nonce, bootnodes, libp2p_keypair)
            // `--network-id` / config `network-id`: the overlay logged and
            // reported above was derived from it, so the swarm must use the
            // same value or its handshake overlay won't match.
            .with_network_id(opt.network_id)
            .with_status(status_tx)
            .with_process_start(process_start)
            .with_external_addrs(external_addrs)
            .with_allow_private_dials(opt.allow_private_dials)
            .with_peerstore_path(peerstore_path)
            .with_commands(cmd_rx)
            .with_target_peers(opt.target_peers)
            .with_per_request_chunk_cache(opt.per_request_chunk_cache)
            .with_chunk_record_dir(chunk_record_dir)
            .with_gateway_activity(Some(gateway_activity.clone()))
            .with_disk_cache(disk_cache)
            .with_memory_cache(Some(memory_cache))
            .with_swap(Some(swap_cfg))
            .with_upload_manager(Some(upload_manager))
            .with_swap_enabled(opt.swap_enable)
            .with_late_chain(Some(late_chain_rx)),
    ));

    // Serve the already-bound control socket immediately — it only
    // needs the status watch and the command channel, and the swarm is
    // already running. Waiting for chain init here (as the gateway
    // must) made the whole warm bootstrap (0→100 peers in ~3 s)
    // invisible to `antop`, which can only observe from the moment the
    // socket answers. During the chain-init window, upload-affecting
    // commands answer "not configured"; clients poll
    // `StatusSnapshot::chain_ready` — not the socket's existence — for
    // readiness.
    #[cfg(unix)]
    let control_task = control_bound.map(|bound| {
        tokio::spawn(bound.serve(AGENT.to_string(), status_rx.clone(), Some(cmd_tx.clone())))
    });

    // Bind the public HTTP API immediately as well (issue #38): every
    // snapshot-driven endpoint (`/health`, `/peers`, `/topology`,
    // retrieval) works from t≈0, so API consumers (Freedom polls
    // `/peers` every 500 ms) can watch the peer ramp instead of getting
    // connection-refused for the whole chain-init window — which is
    // unbounded against a slow RPC and was tripping Freedom's 60 s
    // health deadline. Chain-derived wiring arrives via
    // `gateway_chain_state` after chain init below; until then the
    // affected endpoints answer a retryable `503` and
    // `/health.chainReady` reports the progress.
    let gateway_chain_state: Arc<std::sync::OnceLock<ant_gateway::GatewayChainState>> =
        Arc::new(std::sync::OnceLock::new());
    let api_addr = opt.api_addr;
    // Outbound settlement after a gateway stamp buy (see
    // `SettlementOnBuy`). Built before the gateway so its hook can be
    // installed; armed with the startup outcome below, before the chain
    // state (and with it `POST /stamps`) goes live.
    let settlement_on_buy = Arc::new(SettlementOnBuy {
        opt: opt.clone(),
        data_dir: data_dir.clone(),
        signing_secret,
        eth,
        commands: cmd_tx.clone(),
        state: tokio::sync::Mutex::new(Settlement::Off),
        pending: RunCoalescer::default(),
        gateway_chequebook: std::sync::OnceLock::new(),
        wallet: WalletCoord::default(),
    });
    let relay_policy = match opt.relay_allowlist.as_ref() {
        Some(path) => {
            if opt.no_http_api {
                return Err(anyhow!(
                    "--relay-addr needs the HTTP API; drop --no-http-api"
                ));
            }
            let limits = ant_gateway::RelayLimits {
                chunks_per_second: opt.relay_chunks_per_second,
                max_chunks_per_day: opt.relay_max_chunks_per_day,
            };
            let policy = ant_gateway::RelayPolicy::load(path, limits).context("relay mode")?;
            if !opt.no_relay_heal {
                let heal = ant_gateway::RelayHeal::open(
                    data_dir.join("relay-heal"),
                    ant_gateway::HealTiming::default(),
                )
                .context("relay heal")?;
                policy.set_heal(heal);
            }
            Some(Arc::new(policy))
        }
        None => None,
    };
    let gateway_task = if opt.no_http_api {
        None
    } else {
        let handle = GatewayHandle {
            agent: Arc::new(AGENT.to_string()),
            api_version: Arc::new(BEE_API_VERSION.to_string()),
            identity: Arc::new(GatewayIdentity {
                overlay_hex: hex::encode(overlay),
                ethereum_hex: format!("0x{}", hex::encode(eth)),
                public_key_hex: hex::encode(&public_key_compressed),
                peer_id: peer_id.to_string(),
            }),
            status: status_rx.clone(),
            commands: cmd_tx.clone(),
            activity: gateway_activity.clone(),
            chain_state: gateway_chain_state.clone(),
            tags: Arc::new(TagRegistry::new()),
            cors: Arc::new(ant_gateway::CorsConfig::new(
                opt.cors_allowed_origins.iter(),
            )),
            // `Gateway::serve` resolves it against the bound address.
            hosts: Arc::new(ant_gateway::HostPolicy::new(opt.allowed_hosts.iter())),
            // ACT publisher identity = the node's swarm key, exactly
            // bee's `accesscontrol.NewDefaultSession(swarmPrivateKey)`.
            act_secret: Arc::new(signing_secret),
            on_batch_bought: Some(settlement_on_buy.hook()),
            on_chequebook_refused: Some(settlement_on_buy.refused_hook()),
            // For `/v0/cache`: the caches the node loop uses.
            cache: Some(chunk_caches),
            relay: relay_policy.clone(),
        };
        let relay = relay_policy.zip(opt.relay_addr);
        let heal_commands = cmd_tx.clone();
        // The relay listener runs in the gateway task, so a relay that
        // can't bind stops the daemon the way the API does.
        Some(tokio::spawn(async move {
            match relay {
                None => Gateway::serve(handle, api_addr).await,
                Some((policy, relay_addr)) => {
                    if let Some(heal) = policy.heal().cloned() {
                        tokio::spawn(heal.run(heal_commands));
                    }
                    let age_handle = handle.clone();
                    tokio::spawn(policy.watch(
                        RELAY_ALLOWLIST_RELOAD,
                        handle.commands.clone(),
                        move |batch_id| {
                            let handle = age_handle.clone();
                            async move {
                                ant_gateway::relay::listed_batch_age_via(&handle, batch_id).await
                            }
                        },
                    ));
                    tokio::try_join!(
                        Gateway::serve(handle.clone(), api_addr),
                        Gateway::serve_relay(handle, relay_addr),
                    )
                    .map(|_| ())
                }
            }
        }))
    };

    // With a write RPC, rediscovering batches and a chequebook from the
    // wallet's transfer history runs in the background after chain init
    // (see below), so it doesn't hold up `chainReady`: for a wallet with
    // history behind a range-capped log RPC it took many minutes (#118).
    // Without one, the upload runtime only exists if there are batches to
    // stamp with, so rediscovery has to happen first, as before.
    //
    // The trade-off: `chainReady` no longer means "every batch the wallet
    // owns is registered". Until the background rediscovery logs
    // "background batch rediscovery finished", `GET /stamps` lists only
    // the batches already on disk — on the first start of a wallet with
    // long history behind a capped RPC, that can be 15–25 minutes, and a
    // client that buys whenever it sees no usable stamp may buy a batch
    // it already owns. A data dir that kept its `postage/` store (every
    // restart of the same node) reloads its batches before `chainReady`
    // and isn't affected; ant-ffi's `ChainInit` has always run this way.
    let rediscover_later = resolve_logs_rpc(&opt).filter(|_| configured_rpc_url(&opt).is_some());

    let (upload, provisional_at_startup) = build_upload_runtime(
        opt.gnosis_rpc_url.clone(),
        resolve_logs_rpc(&opt).map(|url| scan_client(url, unverified_logs_rpc(&opt))),
        opt.postage_contract.clone(),
        opt.postage_batch.clone(),
        opt.postage_owner_key.clone(),
        signing_secret,
        eth,
        data_dir.clone(),
        rediscover_later.is_some(),
        opt.rescan_chain_history,
    )
    .await
    .map_err(|e| anyhow!("upload runtime: {e}"))?;
    // The node loop takes `upload`; the background rediscovery adds to the
    // same issuer registry.
    let upload_for_rediscovery = upload.clone();
    let upload_for_confirm = upload.clone();
    let upload_for_paid = upload.clone();
    let rediscovered_at_startup = rediscover_later.is_none();

    // The node is "light" (publish-capable) once it can stamp + pushsync
    // uploads — i.e. whenever an upload runtime exists. With a chain RPC
    // configured that's true even before any batch is bought, so Freedom
    // (which gates its whole publish UI on `GET /node.beeMode == "light"`,
    // PLAN.md J.4.1) can buy a batch at runtime and immediately upload.
    // Captured before `upload` is moved into the node loop below.
    let light_mode = upload.is_some();
    // Who the node signs stamps as: the wallet, or the legacy
    // `--postage-owner-key`. `POST /v0/storage/connect` only adopts a
    // batch this address owns, since no other owner's stamps validate.
    let stamp_owner = upload.as_ref().map(|u| u.batch_owner);

    // Outbound SWAP settlement (Phase 7b). Resolve the chequebook in
    // priority order: an operator-supplied `--chequebook` (+ `--swap-key`),
    // else a chequebook this node auto-deployed on an earlier start and
    // persisted at `<data-dir>/chequebook.json`, else — on first light
    // start with a funded node wallet — a freshly deployed,
    // factory-registered chequebook issued by the node EOA. The returned
    // address is what the chain context reports via `GET /chequebook/*`;
    // the config (when present and factory-verified) is what pushsync
    // signs cheques with. Without any of these, sustained pushsync
    // uploads stall after a few hundred chunks per peer.
    let resolved = resolve_chequebook(
        &opt,
        &data_dir,
        signing_secret,
        eth,
        light_mode,
        rediscover_later.is_none(),
        &settlement_on_buy.wallet,
    )
    .await?;
    let startup_refused = resolved.refused();
    let ResolvedChequebook {
        address: chequebook_addr,
        pushsync: pushsync_swap_cfg,
    } = resolved;

    if pushsync_swap_cfg.is_some() {
        tracing::info!(
            target: "antd",
            "outbound SWAP settlement configured — pushsync will emit cheques",
        );
    } else if rediscover_later.is_some() && startup_refused.is_none() {
        tracing::info!(
            target: "antd",
            "outbound SWAP settlement not set up yet — rediscovering (or auto-deploying) the \
             chequebook in the background",
        );
    } else {
        tracing::warn!(
            target: "antd",
            "outbound SWAP settlement NOT configured — pushsync uploads will stall \
             after ~20K chunks across the peer set; fund the node wallet (xDAI + xBZZ) \
             so antd can auto-deploy a chequebook on the next stamp buy or start, or pass \
             --chequebook + --swap-key (CHEQUEBOOK_ADDRESS + WALLET_PRIVATE_KEY)",
        );
    }
    let startup_settlement = Settlement::of(&opt, pushsync_swap_cfg.as_ref());

    // Hand the chain-derived inputs to the already-running swarm loop.
    // Capacity-1 channel and a single send: this never blocks. A send
    // error means the node loop already exited — its JoinHandle in the
    // select below will surface the reason.
    let settling_on = pushsync_swap_cfg.as_ref().map(|c| c.chequebook);
    let _ = late_chain_tx
        .send(ant_node::LateChainInit {
            upload,
            pushsync_swap: pushsync_swap_cfg,
        })
        .await;
    if let Some(chequebook) = settling_on {
        spawn_retrieval_funds_watch(&opt, chequebook, cmd_tx.clone());
    }

    // Chain context for the gateway's wallet / chequebook / status /
    // chainstate endpoints (PLAN.md J.5 A2/A3/D1/D2). Built only when a
    // Gnosis RPC endpoint is configured; the node's own Ethereum address
    // is the wallet bee-js reports balances for.
    let chain_ctx = {
        let rpc = opt
            .gnosis_rpc_url
            .clone()
            .or_else(|| std::env::var("GNOSIS_RPC_URL").ok())
            .filter(|s| !s.trim().is_empty());
        // `chequebook_addr` was resolved above (manual flag, persisted
        // auto-deploy, or a fresh first-run deploy), so `GET
        // /chequebook/{address,balance}` and the deposit write endpoint
        // all report the chequebook pushsync is actually drawing on.
        // The node's own signing key funds postage buys / chequebook
        // deposits and is the batch owner — same key that derives `eth`.
        // Reads (incl. `/stamps` `batchTTL`) fall back to the public logs
        // RPC when no operator `--gnosis-rpc-url` is set, so an
        // ultra-light node still reports a real chain-derived TTL instead
        // of the long placeholder (issue #21). Setting
        // `--gnosis-logs-rpc-url=""` (which already disables recovery)
        // opts a fully-offline node back out. Writes stay gated on `rpc`.
        ant_gateway::chainreader::build(
            rpc,
            resolve_logs_rpc(&opt),
            opt.postage_contract.clone(),
            eth,
            stamp_owner,
            chequebook_addr,
            ant_chain::tx::GNOSIS_CHAIN_ID,
            Some(signing_secret),
            managed_deposit_target(&opt),
        )
    };

    // Arm the after-buy settlement with the startup outcome and the
    // gateway's chequebook slot, before `POST /stamps` goes live below.
    settlement_on_buy
        .arm(startup_settlement, startup_refused, chain_ctx.as_deref())
        .await;
    // Top up an adopted chequebook's deposit in the background: it waits
    // on a transfer receipt, and the chain state below must not.
    {
        let settlement_on_buy = Arc::clone(&settlement_on_buy);
        tokio::spawn(async move { settlement_on_buy.top_up_managed().await });
    }

    // Install the chain-derived wiring into the already-serving
    // gateway: `/node`, `/wallet`, `/chequebook/*`, `/stamps` writes
    // stop answering the chain-initializing `503` from here on, and
    // `/health.chainReady` flips to `true`. `set` only fails if the
    // slot were already filled, which nothing else does.
    // `/health.walletScan` reads `pending` from before `chainReady`, so a
    // host never sees the chain ready with no rediscovery reported.
    if rediscover_later.is_some() {
        ant_chain::discover::wallet_scan_pending(&eth);
    } else if provisional_at_startup.is_some() {
        // Without a write RPC the rediscovery ran before the upload
        // runtime; it read part of the history only from the unverified
        // source, which the background task below confirms.
        ant_chain::discover::wallet_scan_track(
            &eth,
            ant_chain::discover::WalletScanState::Confirming,
        );
    }
    let _ = gateway_chain_state.set(ant_gateway::GatewayChainState {
        light_mode,
        chain: chain_ctx,
    });

    // Now the background part of chain init (#118): batches the wallet
    // owns on chain but not on disk, then — if settlement is still off —
    // the chequebook resolution's rediscovery and auto-deploy steps, as a
    // stamp buy would run them. Both read the saved transfer scan, so only
    // the first start scans the full history. A failed batch rediscovery
    // is retried with backoff (its scan keeps its progress) until it
    // succeeds; `/health.walletScan` reports each state. A history read
    // only from `--gnosis-unverified-logs-rpc-url` is confirmed afterwards
    // (see `confirm_unverified_scan`).
    if let Some(logs_rpc) = rediscover_later {
        let settlement_on_buy = Arc::clone(&settlement_on_buy);
        let postage_contract = opt.postage_contract.clone();
        let data_dir = data_dir.clone();
        let settle_wanted =
            matches!(startup_settlement, Settlement::Off) && startup_refused.is_none();
        let mut full_rescan = opt.rescan_chain_history;
        let rescan_paid = opt.rescan_chain_history;
        let client = scan_client(logs_rpc, unverified_logs_rpc(&opt));
        tokio::spawn(async move {
            let mut settle = settle_wanted;
            let mut provisional = None;
            for attempt in 0u32.. {
                let rediscovered = match &upload_for_rediscovery {
                    Some(rt) => {
                        rediscover_into(
                            rt,
                            &client,
                            &postage_contract,
                            &data_dir,
                            &mut full_rescan,
                            &eth,
                        )
                        .await
                    }
                    None => Ok(None),
                };
                match &rediscovered {
                    Ok(_) => ant_chain::discover::wallet_scan_done(&eth),
                    Err(e) => ant_chain::discover::wallet_scan_failed(&eth, &e.to_string()),
                }
                // Settlement once, after the first attempt, through the
                // coalescer like a stamp buy: a buy that already queued a
                // run covers this one. Its own scan failing leaves it off
                // without deploying (see `resolve_chequebook`); the next
                // buy retries it.
                if std::mem::take(&mut settle) && settlement_on_buy.pending.request() {
                    settlement_on_buy.run().await;
                }
                match rediscovered {
                    Ok(since) => {
                        provisional = since;
                        break;
                    }
                    Err(e) => {
                        let delay = ant_chain::discover::rediscovery_retry_delay(attempt);
                        tracing::warn!(
                            target: "antd",
                            "postage batch rediscovery scan failed: {e}; retrying in {}s",
                            delay.as_secs(),
                        );
                        tokio::time::sleep(delay).await;
                    }
                }
            }
            // Then the batches another address paid for, which take a
            // slower scan the wallet's own don't wait on (#344).
            if let Some(rt) = &upload_for_rediscovery {
                spawn_paid_rediscovery(
                    Arc::clone(rt),
                    client.clone(),
                    postage_contract.clone(),
                    data_dir.clone(),
                    rescan_paid,
                );
            }
            if let (Some(since), Some(rt)) = (provisional, &upload_for_rediscovery) {
                confirm_unverified_scan(
                    Some(rt),
                    &rt.batch_owner,
                    &client,
                    &postage_contract,
                    &data_dir,
                    &eth,
                    since,
                    settle_wanted.then_some(&*settlement_on_buy),
                )
                .await;
            }
        });
    }

    // Without a write RPC, the startup rediscovery's unverified blocks are
    // confirmed here: the same loop, with nothing to settle (no write RPC
    // can deploy or switch on a chequebook).
    if let (true, Some((since, owner)), Some(logs_rpc)) = (
        rediscovered_at_startup,
        provisional_at_startup,
        resolve_logs_rpc(&opt),
    ) {
        let client = scan_client(logs_rpc, unverified_logs_rpc(&opt));
        let postage_contract = opt.postage_contract.clone();
        let data_dir = data_dir.clone();
        let rt = upload_for_confirm;
        tokio::spawn(async move {
            confirm_unverified_scan(
                rt.as_deref(),
                &owner,
                &client,
                &postage_contract,
                &data_dir,
                &eth,
                since,
                None,
            )
            .await;
        });
    }

    // Without a write RPC the wallet's own rediscovery ran at startup;
    // the batches another address paid for follow here, in the background
    // (#344). A read-only node (no batch, no way to buy) has nothing to
    // register them into.
    if let (true, Some(rt), Some(logs_rpc)) = (
        rediscovered_at_startup,
        upload_for_paid,
        resolve_logs_rpc(&opt),
    ) {
        spawn_paid_rediscovery(
            rt,
            scan_client(logs_rpc, unverified_logs_rpc(&opt)),
            opt.postage_contract.clone(),
            data_dir.clone(),
            opt.rescan_chain_history,
        );
    }

    if opt.no_control_socket && opt.no_http_api {
        drop(cmd_tx);
        return join_node_task(node_task.await);
    }

    let gateway_fut = async move {
        match gateway_task {
            Some(task) => match task.await {
                Ok(res) => res.map_err(|e| anyhow::anyhow!("gateway: {e}")),
                Err(e) => Err(anyhow::anyhow!("gateway task: {e}")),
            },
            None => std::future::pending::<Result<()>>().await,
        }
    };

    // The `antctl`/`antop` control socket is a Unix domain socket; it
    // only exists on Unix targets. On Windows antd runs the node loop +
    // HTTP gateway and operators drive it through the bee-shaped HTTP
    // API instead. `--no-control-socket` forces that same path on Unix,
    // and so does a failed bind (issue #39): the daemon then runs on
    // the node loop + HTTP API alone instead of exiting.
    #[cfg(unix)]
    let serve_control = control_task.is_some();
    #[cfg(not(unix))]
    let serve_control = false;

    if !serve_control {
        drop(cmd_tx);
        return tokio::select! {
            res = &mut node_task => join_node_task(res),
            res = gateway_fut => res,
            () = shutdown_signal() => Ok(()),
        };
    }

    #[cfg(unix)]
    {
        // The socket itself has been serving since right after the node
        // spawn (see `control_task` above); here we only join its task
        // into the daemon's exit conditions.
        let mut control_task =
            control_task.expect("serve_control implies the control task was spawned");
        tokio::select! {
            res = &mut node_task => join_node_task(res),
            res = &mut control_task => match res {
                Ok(Ok(())) => Ok(()),
                Ok(Err(e)) => Err(anyhow::anyhow!("control socket: {e}")),
                Err(e) => Err(anyhow::anyhow!("control socket task: {e}")),
            },
            res = gateway_fut => res,
            () = shutdown_signal() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    unreachable!("serve_control is always false on non-unix targets")
}

/// Bind the control socket at its intended path, falling back to a
/// short per-data-dir path in a private per-user directory
/// ([`ant_control::private_runtime_socket`]) when that fails
/// (deep data dirs — Electron `userData`, containers, CI workspaces —
/// routinely exceed `sun_path`'s ~104-byte limit; issue #39). On
/// fallback, a [`ant_control::SOCKET_POINTER_FILE`] in the data dir
/// tells `antctl`/`antop` where the socket really is. Returns `None`
/// (daemon runs without a control socket, WARN logged) only when both
/// binds fail — never aborts the daemon.
#[cfg(unix)]
fn bind_control_socket(
    intended: &Path,
    data_dir: &Path,
) -> Option<ant_control::BoundControlSocket> {
    let pointer = data_dir.join(ant_control::SOCKET_POINTER_FILE);
    match ant_control::bind(intended.to_path_buf()) {
        Ok(bound) => {
            // A pointer left over from an earlier fallback run would
            // send clients to a dead socket now that the intended path
            // works.
            let _ = std::fs::remove_file(&pointer);
            tracing::info!(
                target: "antd",
                "control socket at {}",
                bound.socket_path().display(),
            );
            Some(bound)
        }
        Err(primary) => {
            let fallback = match fallback_control_socket_path(data_dir) {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(
                        target: "antd",
                        "control socket disabled: bind failed at {} ({primary}) and no \
                         private fallback directory is available ({e}); antctl/antop will \
                         be unavailable, the node and HTTP API are unaffected",
                        intended.display(),
                    );
                    let _ = std::fs::remove_file(&pointer);
                    return None;
                }
            };
            match ant_control::bind(fallback.clone()) {
                Ok(bound) => {
                    tracing::warn!(
                        target: "antd",
                        "control socket cannot bind at {} ({primary}); using fallback {} \
                         (pointer file at {})",
                        intended.display(),
                        fallback.display(),
                        pointer.display(),
                    );
                    if let Err(e) = std::fs::write(&pointer, format!("{}\n", fallback.display())) {
                        tracing::warn!(
                            target: "antd",
                            "cannot write socket pointer file {}: {e}; pass --socket {} \
                             to antctl/antop explicitly",
                            pointer.display(),
                            fallback.display(),
                        );
                    }
                    Some(bound)
                }
                Err(secondary) => {
                    tracing::warn!(
                        target: "antd",
                        "control socket disabled: bind failed at {} ({primary}) and at \
                         fallback {} ({secondary}); antctl/antop will be unavailable, \
                         the node and HTTP API are unaffected",
                        intended.display(),
                        fallback.display(),
                    );
                    let _ = std::fs::remove_file(&pointer);
                    None
                }
            }
        }
    }
}

/// Short, deterministic-per-run fallback socket path:
/// `antd-<hash-of-data-dir>.sock` in a directory only this user can
/// reach (`$XDG_RUNTIME_DIR`, else `<temp>/antd-<uid>`, `0700`; issue
/// #307 — a bare name in the shared temp dir could be pre-created or
/// squatted by another local user). `$XDG_RUNTIME_DIR` is skipped when
/// the socket wouldn't fit `sun_path` there; `<temp>/antd-<uid>` fits
/// on every platform we ship unless `$TMPDIR` itself is very long, in
/// which case the fallback bind fails with `SUN_LEN` like the primary one.
/// Clients don't need to recompute the hash — the pointer file carries
/// the actual path.
#[cfg(unix)]
fn fallback_control_socket_path(data_dir: &Path) -> std::io::Result<PathBuf> {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    data_dir.hash(&mut h);
    ant_control::private_runtime_socket(&format!("antd-{:016x}.sock", h.finish()))
}

/// Flatten the spawned node loop's `JoinHandle` outcome into the
/// daemon's exit result: a task-level `JoinError` (panic/cancel) is as
/// fatal as a `NodeError` from the loop itself.
fn join_node_task(
    res: Result<Result<(), ant_node::NodeError>, tokio::task::JoinError>,
) -> Result<()> {
    match res {
        Ok(inner) => inner.map_err(|e| anyhow::anyhow!("{e}")),
        Err(e) => Err(anyhow::anyhow!("node loop task: {e}")),
    }
}

/// Resolve when the process receives `SIGTERM` or `SIGINT` (Ctrl-C).
///
/// systemd / Freedom stop the daemon with `SIGTERM` and expect a prompt
/// (< 5 s) exit (PLAN.md J.5.E4). Returning from `main` drops every
/// runtime handle and exits cleanly; the durable state
/// (`StampIssuer`, upload jobs, peerstore, SWAP ledger) is already
/// checkpointed incrementally, so a clean return needs no extra flush
/// step. We win over the OS default disposition only to log the cause
/// and to give the `select!` an arm that completes — that's what lets
/// the racing futures (node loop, gateway, control socket) be dropped
/// in order rather than the process being torn down mid-syscall.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(target: "antd", "cannot install SIGTERM handler: {e}");
                std::future::pending::<()>().await;
                return;
            }
        };
        let mut int = match signal(SignalKind::interrupt()) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(target: "antd", "cannot install SIGINT handler: {e}");
                std::future::pending::<()>().await;
                return;
            }
        };
        let sig = tokio::select! {
            _ = term.recv() => "SIGTERM",
            _ = int.recv() => "SIGINT",
        };
        tracing::info!(target: "antd", "received {sig}; shutting down");
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!(target: "antd", "received Ctrl-C; shutting down");
    }
}

/// Resolve the optional `--record-chunks <DIR>` value to an absolute path
/// (with `~` expanded) and ensure the directory exists, so the
/// `RoutingFetcher` write path can drop a chunk into it without first
/// stat-ing the parent. Returns `Ok(None)` in release builds (the flag
/// is hidden from clap there) and when the operator didn't pass the
/// flag in debug builds; `Err` if `mkdir -p` failed.
fn resolve_chunk_record_dir(
    #[cfg(debug_assertions)] record_chunks: Option<&Path>,
) -> Result<Option<PathBuf>> {
    #[cfg(debug_assertions)]
    {
        if let Some(p) = record_chunks {
            let dir = expand_tilde(p);
            std::fs::create_dir_all(&dir)
                .with_context(|| format!("create --record-chunks dir {}", dir.display()))?;
            tracing::info!(
                target: "antd",
                "recording every fetched chunk to {} (--record-chunks)",
                dir.display(),
            );
            return Ok(Some(dir));
        }
    }
    Ok(None)
}

/// Take an exclusive advisory lock on `<data-dir>/antd.lock` so a second
/// `antd` against the same data directory fails fast instead of silently
/// joining the listen queue on `antd.sock` (which leads to split-brain
/// answers — half your `antctl` calls hit the new daemon, half the old).
///
/// Uses `flock(2)` via fs4. The lock lives on the file *descriptor*, so it
/// is released automatically when the process exits — clean shutdown,
/// panic, OOM, or `kill -9`. No stale-pid guesswork required.
fn acquire_instance_lock(lock_path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(lock_path)
        .with_context(|| format!("open instance lock {}", lock_path.display()))?;
    match FileExt::try_lock(&file) {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            let owner = std::fs::read_to_string(lock_path).unwrap_or_default();
            let owner = owner.trim();
            let hint = if owner.is_empty() {
                String::new()
            } else {
                format!(" (pid {owner})")
            };
            return Err(anyhow!(
                "another antd is already running against {}{hint}; \
                 refusing to start (delete the file only if you're sure no antd is alive)",
                lock_path.display(),
            ));
        }
        Err(TryLockError::Error(e)) => {
            return Err(anyhow!(e)).with_context(|| format!("flock {}", lock_path.display()));
        }
    }
    let mut writable = &file;
    writable.set_len(0).ok();
    writable.seek(SeekFrom::Start(0)).ok();
    writeln!(writable, "{}", std::process::id()).ok();
    tracing::info!(
        target: "antd",
        "acquired instance lock {} (pid {})",
        lock_path.display(),
        std::process::id(),
    );
    Ok(file)
}

/// Bump the soft `RLIMIT_NOFILE` to the hard cap so a busy peer set + dial
/// fan-out doesn't trip the default 1024-fd ulimit on macOS / Linux. We
/// silently keep whatever the OS already gave us if the bump fails — running
/// with too few fds is a degraded but legitimate state, not a startup error.
///
/// No-op on non-Unix (Windows has no `RLIMIT_NOFILE`); the descriptor
/// ceiling there is governed differently and isn't a startup concern.
#[cfg(not(unix))]
fn raise_nofile_soft_limit() {}

#[cfg(unix)]
fn raise_nofile_soft_limit() {
    use rlimit::{getrlimit, setrlimit, Resource};
    let Ok((soft, hard)) = getrlimit(Resource::NOFILE) else {
        return;
    };
    // macOS' real per-process cap is `OPEN_MAX = 10240`, even when `hard`
    // reports `RLIM_INFINITY`. Clamp so `setrlimit` doesn't EINVAL on Darwin.
    let target = hard.min(10240).max(soft);
    if target == soft {
        return;
    }
    if let Err(e) = setrlimit(Resource::NOFILE, target, hard) {
        tracing::warn!(
            target: "antd",
            "could not raise RLIMIT_NOFILE from {soft} to {target}: {e}; \
             expect 'too many open files' under load",
        );
        return;
    }
    tracing::info!(target: "antd", "raised RLIMIT_NOFILE soft limit {soft} → {target}");
}

fn expand_tilde(p: &Path) -> PathBuf {
    if let Some(s) = p.to_str() {
        if let Some(rest) = s.strip_prefix("~/") {
            return dirs::home_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join(rest);
        }
    }
    p.to_path_buf()
}

/// Reject a malformed `cors-allowed-origins` entry (CLI or config file)
/// instead of letting [`ant_gateway::CorsConfig::new`] drop it silently
/// — a typo such as `*.bzz.example` (no scheme) would otherwise leave
/// CORS disabled with no hint why.
fn validate_cors_origins(origins: &[String]) -> Result<()> {
    for o in origins {
        ant_gateway::CorsConfig::check_entry(o)
            .map_err(|e| anyhow::anyhow!("cors-allowed-origins: {e}"))?;
    }
    Ok(())
}

/// Reject a malformed `allowed-hosts` entry (CLI or config file) rather
/// than letting [`ant_gateway::HostPolicy::new`] drop it, which would
/// leave the name refused with no hint why.
fn validate_allowed_hosts(hosts: &[String]) -> Result<()> {
    for h in hosts {
        ant_gateway::HostPolicy::check_entry(h).map_err(|e| anyhow::anyhow!("{e}"))?;
    }
    Ok(())
}

/// Bee counts `cache-capacity` in chunks and sizes it at 4096 bytes
/// each ("multiply by 4096 to get approximate capacity in bytes").
const BEE_CACHE_CHUNK_BYTES: u64 = 4096;

/// The disk cache byte cap: `--cache-capacity` (bee's chunk count, from
/// the CLI or the config file) when set — `apply_config_file` only lets
/// the file's value in when `--disk-cache-max-gb` wasn't given — else
/// `--disk-cache-max-gb`. Saturating, so an absurd value (a GB count
/// that overflows on multiplication) means "as big as we can
/// represent", not a wrapped tiny cap.
fn disk_cache_max_bytes(opt: &Opt) -> u64 {
    match opt.cache_capacity {
        Some(chunks) => chunks.saturating_mul(BEE_CACHE_CHUNK_BYTES),
        None => opt.disk_cache_max_gb.saturating_mul(1024 * 1024 * 1024),
    }
}

/// Load `--config` (if given), merging its values into `opt` for every
/// setting the operator did **not** pass on the command line. Returns
/// the config keys it doesn't model (for the caller to log once the
/// tracing subscriber exists) and the resolved keystore password (from
/// `--password` / `--password-file`
/// or the config's `password` / `password-file`), if any.
///
/// CLI > config file > default — the same precedence bee uses, so a
/// Freedom-written config behaves predictably while an operator can
/// still override one knob on the command line.
fn apply_config_file(
    opt: &mut Opt,
    matches: &clap::ArgMatches,
) -> Result<(Option<String>, Vec<String>)> {
    let from_cli = |id: &str| matches.value_source(id) == Some(ValueSource::CommandLine);

    // CLI password flags take precedence; fall back to the config file
    // below once it's loaded.
    let cli_password = opt.password.clone();
    let cli_password_file = opt.password_file.clone();

    let cfg = match opt.config.as_ref() {
        Some(path) => Some(config::BeeConfig::load(&expand_tilde(path))?),
        None => None,
    };

    if let Some(cfg) = &cfg {
        if !from_cli("data_dir") {
            if let Some(d) = &cfg.data_dir {
                opt.data_dir = PathBuf::from(d);
            }
        }
        if !from_cli("api_addr") {
            if let Some(addr) = cfg.api_socket_addr()? {
                opt.api_addr = addr;
            }
        }
        if !from_cli("network_id") {
            if let Some(n) = cfg.network_id() {
                opt.network_id = n;
            }
        }
        if !from_cli("gnosis_rpc_url") {
            if let Some(rpc) = &cfg.blockchain_rpc_endpoint {
                opt.gnosis_rpc_url = Some(rpc.clone());
            }
        }
        if !from_cli("cors_allowed_origins") {
            let origins = cfg.cors_origins_vec();
            if !origins.is_empty() {
                opt.cors_allowed_origins = origins;
            }
        }
        if !from_cli("allowed_hosts") {
            let hosts = cfg.allowed_hosts_vec();
            if !hosts.is_empty() {
                opt.allowed_hosts = hosts;
            }
        }
        if !from_cli("log_level") {
            if let Some(level) = cfg.log_level() {
                opt.log_level = level;
            }
        }
        if !from_cli("swap_enable") {
            if let Some(on) = cfg.swap_enable {
                opt.swap_enable = on;
            }
        }
        // Either cache flag on the command line beats the file's
        // `cache-capacity`.
        if !from_cli("cache_capacity") && !from_cli("disk_cache_max_gb") {
            if let Some(chunks) = cfg.cache_capacity_chunks()? {
                opt.cache_capacity = Some(chunks);
            }
        }
    }
    let ignored_keys: Vec<String> = cfg
        .as_ref()
        .map_or_default(|c| c.extra.keys().cloned().collect());

    // Resolve the password: CLI flag wins, then CLI password-file, then
    // the config file's `password` / `password-file`.
    let password = if let Some(p) = cli_password {
        Some(p)
    } else if let Some(file) = cli_password_file {
        let raw = std::fs::read_to_string(&file)
            .with_context(|| format!("read --password-file {}", file.display()))?;
        Some(raw.trim_end_matches(['\n', '\r']).to_string())
    } else if let Some(cfg) = &cfg {
        cfg.resolve_password()?
    } else {
        None
    };
    Ok((password, ignored_keys))
}

/// Load the node identity from a bee Web3 v3 keystore at
/// `<data-dir>/keys/swarm.key` (PLAN.md J.5.E3). The decrypted 32-byte
/// secp256k1 secret becomes our signing key; the libp2p keypair is
/// derived from it and the overlay nonce is zero (bee's default for a
/// node whose nonce isn't separately configured). Using the
/// Freedom-managed keystore as the source of truth means the daemon's
/// Ethereum identity matches the one Freedom provisioned.
fn load_identity_from_keystore(
    swarm_key_path: &std::path::Path,
    password: Option<&str>,
) -> Result<([u8; SECP256K1_SECRET_LEN], [u8; 32], Keypair)> {
    let password = password.ok_or_else(|| {
        anyhow!(
            "found a bee keystore at {} but no password is configured; \
             set `password` / `password-file` in the --config file or pass --password",
            swarm_key_path.display(),
        )
    })?;
    let json = std::fs::read_to_string(swarm_key_path)
        .with_context(|| format!("read keystore {}", swarm_key_path.display()))?;
    let signing_secret = keystore::decrypt_v3(&json, password)
        .with_context(|| format!("decrypt keystore {}", swarm_key_path.display()))?;
    let overlay_nonce = [0u8; 32];
    let kp = secp256k1_keypair_from_signing_secret(&signing_secret)?;
    tracing::info!(
        target: "antd",
        keystore = %swarm_key_path.display(),
        "loaded node identity from bee v3 keystore",
    );
    Ok((signing_secret, overlay_nonce, kp))
}

/// The node's signing key, nonce and libp2p keypair, from wherever this
/// data dir keeps them.
///
/// A bee-managed Web3 v3 keystore at `<data-dir>/keys/swarm.key`
/// (Freedom's injected identity) takes precedence over our own
/// `identity.json` (PLAN.md J.5.E3); only fall back to generate / load our
/// native identity when no keystore is present. `key_file` is the
/// `--key-file` flag as given (`~/` is expanded here, like every other
/// path flag); without it the key file is `<data-dir>/signing.key`.
fn load_node_identity(
    data_dir: &Path,
    key_file: Option<&Path>,
    password: Option<&str>,
) -> Result<([u8; SECP256K1_SECRET_LEN], [u8; 32], Keypair)> {
    let id_path = data_dir.join("identity.json");
    let key_path = key_file_path(data_dir, key_file);
    let swarm_key_path = data_dir.join("keys").join("swarm.key");
    if !swarm_key_path.exists() {
        return load_or_create_identity(&id_path, &key_path, key_file.is_some());
    }
    let loaded = load_identity_from_keystore(&swarm_key_path, password)?;
    // The keystore wins, but an explicit `--key-file` naming a different
    // key is refused rather than silently ignored. The default
    // `<data-dir>/signing.key` may be a stale leftover from before the
    // keystore and isn't checked.
    if key_file.is_some() {
        check_key_file_matches(
            &key_path,
            read_key_file(&key_path)?.as_ref(),
            &loaded.0,
            &swarm_key_path,
        )?;
    }
    Ok(loaded)
}

/// `--key-file` with `~/` expanded, or `<data-dir>/signing.key`.
fn key_file_path(data_dir: &Path, key_file: Option<&Path>) -> PathBuf {
    key_file.map_or_else(|| data_dir.join("signing.key"), expand_tilde)
}

/// What a key file on disk holds.
enum KeyFileContents {
    /// The file does not exist.
    Missing,
    /// One valid secp256k1 secret.
    Key([u8; SECP256K1_SECRET_LEN]),
    /// The file exists but doesn't hold one valid secret. `raw` is kept
    /// so a caller can recognise a truncated copy (never printed: it may
    /// be most of a key).
    Malformed { raw: Vec<u8>, err: anyhow::Error },
}

/// Read the key file at `key_path` (`--key-file`, or
/// `<data-dir>/signing.key`). Only a genuinely missing file is
/// [`KeyFileContents::Missing`]; any other read failure is an error, and
/// contents that aren't one 64-hex secp256k1 secret (an optional `0x`
/// prefix and trailing whitespace are tolerated) are
/// [`KeyFileContents::Malformed`]. Neither is ever a reason to fall back
/// to a random key.
fn read_key_file_contents(key_path: &Path) -> Result<KeyFileContents> {
    let raw = match std::fs::read(key_path) {
        Ok(raw) => raw,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(KeyFileContents::Missing),
        Err(e) => return Err(e).with_context(|| format!("read key file {}", key_path.display())),
    };
    Ok(match parse_key_file(key_path, &raw) {
        Ok(k) => KeyFileContents::Key(k),
        Err(err) => KeyFileContents::Malformed { raw, err },
    })
}

/// [`read_key_file_contents`], with malformed contents as an error.
fn read_key_file(key_path: &Path) -> Result<Option<[u8; SECP256K1_SECRET_LEN]>> {
    match read_key_file_contents(key_path)? {
        KeyFileContents::Missing => Ok(None),
        KeyFileContents::Key(k) => Ok(Some(k)),
        KeyFileContents::Malformed { err, .. } => Err(err),
    }
}

fn parse_key_file(key_path: &Path, raw: &[u8]) -> Result<[u8; SECP256K1_SECRET_LEN]> {
    let body = std::str::from_utf8(raw).ok().map(|text| {
        let trimmed = text.trim_end();
        trimmed.strip_prefix("0x").unwrap_or(trimmed)
    });
    let Some(body) = body.filter(|b| {
        b.len() == 2 * SECP256K1_SECRET_LEN && b.bytes().all(|c| c.is_ascii_hexdigit())
    }) else {
        // The old help text said "32 raw bytes hex", which reads either way.
        let raw_hint = if raw.len() == SECP256K1_SECRET_LEN {
            " This file is 32 bytes long: if it holds the key as raw binary, \
             hex-encode it first (e.g. `xxd -p -c 32 FILE`)."
        } else {
            ""
        };
        return Err(anyhow!(
            "key file {} must hold one secp256k1 secret as 64 hex characters \
             (optionally 0x-prefixed, trailing whitespace allowed).{raw_hint}",
            key_path.display(),
        ));
    };
    let mut secret = [0u8; SECP256K1_SECRET_LEN];
    hex::decode_to_slice(body, &mut secret)
        .with_context(|| format!("decode key file {}", key_path.display()))?;
    SigningKey::from_bytes((&secret).into()).map_err(|e| {
        anyhow!(
            "key file {} is not a valid secp256k1 key: {e}",
            key_path.display()
        )
    })?;
    Ok(secret)
}

/// `0x`-prefixed Ethereum address of a signing secret, for error messages.
fn eth_address_hex(secret: &[u8; SECP256K1_SECRET_LEN]) -> String {
    match SigningKey::from_bytes(secret.into()) {
        Ok(sk) => format!(
            "0x{}",
            hex::encode(ethereum_address_from_public_key(sk.verifying_key()))
        ),
        Err(_) => "<invalid key>".to_string(),
    }
}

/// Create `path` with `contents`, readable only by the owner (0600 on
/// Unix). Fails with `AlreadyExists` if the file already exists, so a key
/// is never overwritten.
fn create_secret_file(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(path)?;
    f.write_all(contents)?;
    f.sync_all()
}

/// [`create_secret_file`], but `path` only ever appears complete: the
/// contents go to a private temp file next to it, which is then
/// hard-linked into place (a link never replaces an existing file). So a
/// second antd that loses the race to create a shared `--key-file` reads
/// the winner's whole key, never an empty or half-written file.
///
/// A `path` that is a dangling symlink (`key.hex -> secrets/key.hex`,
/// target not there yet) is created at the link's target, as a plain
/// write through the link would: linking onto the symlink's own name
/// would fail with `AlreadyExists` although nothing can be read there.
///
/// On a filesystem without hard links this falls back to a direct
/// [`create_secret_file`], which is *not* atomic: a concurrent reader
/// can see the file empty or partly written for a moment, so a caller
/// that loses the race must read it with [`read_key_file_settled`].
fn publish_secret_file(path: &Path, contents: &[u8]) -> std::io::Result<()> {
    publish_secret_file_with(path, contents, |src, dst| std::fs::hard_link(src, dst))
}

/// [`publish_secret_file`] with the link step injectable, so tests can
/// exercise the no-hard-link fallback.
fn publish_secret_file_with(
    path: &Path,
    contents: &[u8],
    link: impl Fn(&Path, &Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let target = resolve_dangling_symlink(path);
    let path = target.as_path();
    let name = path.file_name().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("{} has no file name", path.display()),
        )
    })?;
    let tmp = path.with_file_name(format!(
        ".{}.tmp-{}",
        name.to_string_lossy(),
        hex::encode(&random_overlay_nonce()[..8]),
    ));
    create_secret_file(&tmp, contents)?;
    let linked = link(&tmp, path);
    let _ = std::fs::remove_file(&tmp);
    match linked {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Err(e),
        Err(_) => create_secret_file(path, contents),
    }
}

/// Where a write to `path` would land: `path` itself unless it is a
/// symlink chain ending in a missing file, then that missing file.
/// Anything else (a regular file, a live link, an unreadable link, a
/// loop) returns `path` unchanged and is left to the caller's own I/O.
fn resolve_dangling_symlink(path: &Path) -> PathBuf {
    let mut cur = path.to_path_buf();
    // Linux's own limit on symlink hops (ELOOP past 40).
    for _ in 0..40 {
        match std::fs::symlink_metadata(&cur) {
            Ok(meta) if meta.file_type().is_symlink() => {
                let Ok(next) = std::fs::read_link(&cur) else {
                    return path.to_path_buf();
                };
                cur = match cur.parent() {
                    Some(parent) if next.is_relative() => parent.join(next),
                    _ => next,
                };
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && cur != path => return cur,
            _ => return path.to_path_buf(),
        }
    }
    path.to_path_buf()
}

/// How long [`read_key_file_settled`] waits for a concurrently created
/// key file to finish being written.
const KEY_FILE_SETTLE: std::time::Duration = std::time::Duration::from_secs(2);

/// Read a key file another process has just created (we lost the
/// `create_new` race to it). With hard links it is already complete; on
/// [`publish_secret_file`]'s no-hard-link fallback it may still be empty
/// or partly written, so malformed contents are re-read for up to
/// [`KEY_FILE_SETTLE`] before they count as an error.
fn read_key_file_settled(key_path: &Path) -> Result<Option<[u8; SECP256K1_SECRET_LEN]>> {
    let deadline = Instant::now() + KEY_FILE_SETTLE;
    loop {
        match read_key_file_contents(key_path)? {
            KeyFileContents::Missing => return Ok(None),
            KeyFileContents::Key(k) => return Ok(Some(k)),
            KeyFileContents::Malformed { err, .. } => {
                if Instant::now() >= deadline {
                    return Err(err);
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
    }
}

/// Clear the group/other permission bits of a file that holds a key, for
/// data dirs created before antd wrote them owner-only. Best effort: a
/// failure is logged, not fatal.
fn restrict_to_owner(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let Ok(meta) = std::fs::metadata(path) else {
            return;
        };
        let mode = meta.permissions().mode() & 0o7777;
        let tight = mode & !0o077;
        if tight == mode {
            return;
        }
        match std::fs::set_permissions(path, std::fs::Permissions::from_mode(tight)) {
            Ok(()) => tracing::info!(
                target: "antd",
                path = %path.display(),
                "it holds the node's key: tightened mode {mode:o} → {tight:o}",
            ),
            Err(e) => tracing::warn!(
                target: "antd",
                path = %path.display(),
                "it holds the node's key but is mode {mode:o}; could not restrict it to the owner: {e}",
            ),
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

/// Warn (without changing it) when an operator-supplied key file is
/// readable by others: its permissions are the operator's call.
fn warn_if_shared(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(path) {
            let mode = meta.permissions().mode() & 0o7777;
            if mode & !0o077 != mode {
                tracing::warn!(
                    target: "antd",
                    key_file = %path.display(),
                    "key file is mode {mode:o}, readable by other users; consider `chmod 600`",
                );
            }
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

/// Refuse to start when an existing key file names a different key
/// than the identity the node actually loaded (`identity.json` or the bee
/// keystore), instead of silently running as one of them.
fn check_key_file_matches(
    key_path: &Path,
    key_from_file: Option<&[u8; SECP256K1_SECRET_LEN]>,
    loaded: &[u8; SECP256K1_SECRET_LEN],
    loaded_from: &Path,
) -> Result<()> {
    match key_from_file {
        Some(k) if k != loaded => Err(anyhow!(
            "key file {} holds the key for {}, but {} holds the key for {}; \
             refusing to start rather than pick one. Move one of them aside \
             (or point --key-file / --data-dir at the matching pair)",
            key_path.display(),
            eth_address_hex(k),
            loaded_from.display(),
            eth_address_hex(loaded),
        )),
        _ => Ok(()),
    }
}

/// The fresh-data-dir, no-key-file step of [`load_or_create_identity`]:
/// generate a random key and create the key file with it via `publish`
/// ([`publish_secret_file`]). If another antd (a second fresh data dir
/// on the same `--key-file`) created the file first, adopt its key.
fn create_or_adopt_key_file(
    key_path: &Path,
    publish: impl Fn(&Path, &[u8]) -> std::io::Result<()>,
) -> Result<[u8; SECP256K1_SECRET_LEN]> {
    let fresh = random_secp256k1_secret();
    Ok(match publish(key_path, hex::encode(fresh).as_bytes()) {
        Ok(()) => fresh,
        // Another antd (a second fresh data dir on the same
        // `--key-file`) created it since we looked: that key is
        // the one the file names, so it is the one we use.
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let k = read_key_file_settled(key_path)?.ok_or_else(|| {
                anyhow!(
                    "key file {} appeared and vanished while antd was creating it",
                    key_path.display(),
                )
            })?;
            tracing::info!(
                target: "antd",
                key_file = %key_path.display(),
                "key file was created concurrently by another process; using its key",
            );
            k
        }
        Err(e) => {
            // A copy of the key for tooling; identity.json below is
            // the node's own record, so a failure here is not fatal.
            tracing::warn!(
                target: "antd",
                key_file = %key_path.display(),
                "could not write the key file: {e}",
            );
            fresh
        }
    })
}

/// Load the node's native identity, or create it on a fresh data dir.
///
/// - `identity.json` present: load it; if the key file exists too it must
///   hold the same key, or startup is refused. The one exception is a
///   key file that is a strict prefix of `identity.json`'s key (empty
///   included): the truncated copy older antd's best-effort write could
///   leave on a full disk. It is ignored with a warning, not rewritten.
/// - `identity.json` absent: the key comes from the key file when it
///   exists (it is read, never rewritten). Else a fresh random key is
///   generated and the key file is created with it *before*
///   `identity.json`; if another antd created the same key file first,
///   its key is adopted instead, so two fresh data dirs started at once
///   on one key file agree.
///
/// `identity.json` and a newly created key file are written 0600 and
/// never overwritten. An existing `identity.json` and default
/// `signing.key` (`key_file_explicit == false`) readable by others are
/// tightened to owner-only; an operator-supplied `--key-file` only gets
/// a warning.
fn load_or_create_identity(
    id_path: &Path,
    key_path: &Path,
    key_file_explicit: bool,
) -> Result<([u8; SECP256K1_SECRET_LEN], [u8; 32], Keypair)> {
    let secure_key_file = |key_path: &Path| {
        if key_file_explicit {
            warn_if_shared(key_path);
        } else {
            restrict_to_owner(key_path);
        }
    };

    if id_path.exists() {
        let raw = std::fs::read_to_string(id_path)
            .with_context(|| format!("read {}", id_path.display()))?;
        let id: IdentityFile = serde_json::from_str(&raw).context("parse identity.json")?;
        let mut signing_secret = [0u8; SECP256K1_SECRET_LEN];
        hex::decode_to_slice(&id.signing_key, &mut signing_secret).context("decode signing_key")?;
        let key_from_file = match read_key_file_contents(key_path)? {
            KeyFileContents::Missing => None,
            KeyFileContents::Key(k) => Some(k),
            KeyFileContents::Malformed { raw, err } => {
                let full = hex::encode(signing_secret);
                if raw.len() < full.len() && full.as_bytes().starts_with(&raw) {
                    tracing::warn!(
                        target: "antd",
                        key_file = %key_path.display(),
                        "key file is a truncated copy of identity.json's key ({} of {} \
                         characters), likely from an interrupted write by an older antd; \
                         ignoring it (identity.json holds the node's key). Delete it to \
                         silence this warning",
                        raw.len(),
                        full.len(),
                    );
                    None
                } else {
                    return Err(err);
                }
            }
        };
        check_key_file_matches(key_path, key_from_file.as_ref(), &signing_secret, id_path)?;
        restrict_to_owner(id_path);
        if key_from_file.is_some() {
            secure_key_file(key_path);
        }
        let mut overlay_nonce = [0u8; 32];
        hex::decode_to_slice(&id.overlay_nonce, &mut overlay_nonce)
            .context("decode overlay_nonce")?;
        let kp = if let Some(ref enc) = id.libp2p_keypair {
            let bytes = hex::decode(enc).context("decode libp2p_keypair")?;
            Keypair::from_protobuf_encoding(&bytes).context("libp2p keypair protobuf")?
        } else {
            secp256k1_keypair_from_signing_secret(&signing_secret)?
        };
        return Ok((signing_secret, overlay_nonce, kp));
    }

    let signing_secret = if let Some(k) = read_key_file(key_path)? {
        secure_key_file(key_path);
        tracing::info!(
            target: "antd",
            key_file = %key_path.display(),
            "creating identity.json from the existing key file",
        );
        k
    } else {
        create_or_adopt_key_file(key_path, publish_secret_file)?
    };
    let overlay_nonce = random_overlay_nonce();
    let kp = secp256k1_keypair_from_signing_secret(&signing_secret)?;

    let id = IdentityFile {
        signing_key: hex::encode(signing_secret),
        overlay_nonce: hex::encode(overlay_nonce),
        libp2p_keypair: Some(hex::encode(kp.to_protobuf_encoding()?)),
    };
    let json = serde_json::to_string_pretty(&id).context("serialize identity")?;
    publish_secret_file(id_path, json.as_bytes())
        .with_context(|| format!("write {}", id_path.display()))?;

    Ok((signing_secret, overlay_nonce, kp))
}

/// Build a [`UploadRuntime`] — the live registry of postage batches the
/// node can stamp uploads with.
///
/// The node wallet (`signing_secret` / `node_eth`) owns every batch it
/// buys on-chain, so a single stamp key signs for all of them; the
/// registry is keyed by batch id and grows at runtime via
/// [`ant_control::ControlCommand::RegisterBatch`] when Freedom buys a
/// batch through `POST /stamps/{amount}/{depth}`.
///
/// At startup we:
///  1. **Reload persisted batches** by scanning `<data_dir>/postage/*.bin`
///     and reopening each [`StampIssuer`] from its header, so a restart
///     resumes every previously-bought batch's counters (no index is
///     ever re-issued — bee peers reject double-spends).
///  2. **Pre-register `--postage-batch`** (back-compat for operators):
///     fetch its on-chain `batchOwner / depth / bucketDepth / immutable`,
///     check the owner against the stamp key, and open its store.
///
/// Returns `Ok(None)` (ultra-light, read-only) only when the node can
/// neither buy (no RPC / chain writer) nor stamp an existing batch.
/// Whenever an RPC endpoint is configured we return `Some` even with an
/// empty registry, so `GET /node` reports `beeMode:"light"` and Freedom
/// lets the publish flow proceed.
///
/// `cli_key` (`--postage-owner-key` / `STORAGE_STAMP_PRIVATE_KEY`) keeps
/// the legacy single-owner behaviour: when set it becomes the stamp key
/// and the configured batch must be owned by it. When absent the node's
/// own wallet key signs stamps (the bee light-node model).
// Startup wiring: each argument is an independent config/identity input
// threaded from `main`; bundling them into a struct would only move the
// list elsewhere without improving clarity.
#[allow(clippy::too_many_arguments)]
async fn build_upload_runtime(
    cli_rpc: Option<String>,
    logs: Option<ant_chain::ChainClient>,
    postage_contract: String,
    cli_batch: Option<String>,
    cli_key: Option<String>,
    signing_secret: [u8; SECP256K1_SECRET_LEN],
    node_eth: [u8; 20],
    data_dir: PathBuf,
    rediscover_later: bool,
    full_rescan: bool,
) -> Result<(Option<Arc<UploadRuntime>>, Option<(u64, [u8; 20])>)> {
    let postage_dir = data_dir.join("postage");

    let rpc_url = cli_rpc
        .or_else(|| std::env::var("GNOSIS_RPC_URL").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let can_stamp = rpc_url.is_some();

    let batch_hex = cli_batch
        .or_else(|| std::env::var("STORAGE_STAMP_BATCH_ID").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let key_hex = cli_key
        .or_else(|| std::env::var("STORAGE_STAMP_PRIVATE_KEY").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    // Stamp key + owner. Default to the node wallet so batches bought at
    // runtime (owned by the node EOA) validate; a legacy owner key keeps
    // the old single-owner pre-configured-batch behaviour.
    let (stamp_key, batch_owner) = match &key_hex {
        Some(k) => {
            let mut sk = [0u8; SECP256K1_SECRET_LEN];
            hex::decode_to_slice(strip_0x(k), &mut sk).context("decode postage owner key")?;
            let eth = {
                let s =
                    SigningKey::from_bytes((&sk).into()).context("postage owner key invalid")?;
                ethereum_address_from_public_key(s.verifying_key())
            };
            (sk, eth)
        }
        None => (signing_secret, node_eth),
    };

    let mut issuers: std::collections::HashMap<[u8; 32], ant_postage::StampIssuer> =
        std::collections::HashMap::new();

    // 1. Reload batches persisted from a previous run.
    if postage_dir.is_dir() {
        match std::fs::read_dir(&postage_dir) {
            Ok(entries) => {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.extension().and_then(|e| e.to_str()) != Some("bin") {
                        continue;
                    }
                    match ant_postage::StampIssuer::open_existing(path.clone()) {
                        Ok(iss) => {
                            let id = *iss.batch_id();
                            // Phantom-batch guard (2026-07-12): a
                            // persisted issuer proves only that WE once
                            // held the batch — not that the chain still
                            // does (it may have expired; a failed/foreign-
                            // chain buy never registered it). Storer
                            // peers validate every stamp against their
                            // chain-synced batchstore, so an
                            // unconfirmable batch means every push is
                            // rejected while /stamps reads green.
                            // When an RPC is configured, confirm each
                            // reloaded batch on-chain and SKIP the ones
                            // the chain disowns (the .bin stays on disk
                            // — a later re-buy or re-sync recovers).
                            // RPC read errors keep the batch
                            // (unconfirmed ≠ dead); no RPC keeps the
                            // historical trust-the-disk behaviour. The
                            // verdict is shared with `ant-ffi`'s reload.
                            if let Some(rpc) = rpc_url.clone() {
                                use ant_chain::discover::PersistedBatchVerdict;
                                let chain = ant_chain::ChainClient::new(rpc);
                                match ant_chain::discover::verify_persisted_batch(
                                    &chain,
                                    &postage_contract,
                                    &id,
                                    &batch_owner,
                                )
                                .await
                                {
                                    PersistedBatchVerdict::NotFound => {
                                        tracing::warn!(
                                            target: "antd",
                                            batch = %format!("0x{}", hex::encode(id)),
                                            store = %path.display(),
                                            "persisted batch NOT FOUND on-chain (expired or never created) — not registering it; uploads with it would be rejected by every storer",
                                        );
                                        continue;
                                    }
                                    PersistedBatchVerdict::Expired => {
                                        tracing::warn!(
                                            target: "antd",
                                            batch = %format!("0x{}", hex::encode(id)),
                                            store = %path.display(),
                                            "persisted batch has EXPIRED on-chain (remainingBalance 0) — not registering it; uploads with it would be rejected by every storer",
                                        );
                                        continue;
                                    }
                                    PersistedBatchVerdict::ForeignOwner(on_chain_owner) => {
                                        tracing::warn!(
                                            target: "antd",
                                            batch = %format!("0x{}", hex::encode(id)),
                                            on_chain_owner = %format!("0x{}", hex::encode(on_chain_owner)),
                                            our_owner = %format!("0x{}", hex::encode(batch_owner)),
                                            "persisted batch is owned by a different key on-chain — not registering it (stamps we sign would be rejected)",
                                        );
                                        continue;
                                    }
                                    PersistedBatchVerdict::Owned => {}
                                    PersistedBatchVerdict::Unverified(e) => tracing::warn!(
                                        target: "antd",
                                        batch = %format!("0x{}", hex::encode(id)),
                                        "could not confirm persisted batch on-chain ({e}); registering it unverified",
                                    ),
                                }
                            }
                            tracing::info!(
                                target: "antd",
                                batch = %format!("0x{}", hex::encode(id)),
                                store = %path.display(),
                                resumed_indices = iss.issued_count(),
                                "reloaded persisted postage batch",
                            );
                            issuers.insert(id, iss);
                        }
                        Err(e) => tracing::warn!(
                            target: "antd",
                            store = %path.display(),
                            "skipping unreadable postage store: {e}",
                        ),
                    }
                }
            }
            Err(e) => tracing::warn!(
                target: "antd",
                dir = %postage_dir.display(),
                "scan postage dir: {e}",
            ),
        }
    }

    // 2. Pre-register an operator-configured batch (--postage-batch).
    if let Some(batch_hex) = &batch_hex {
        let rpc = rpc_url.clone().ok_or_else(|| {
            anyhow!("--postage-batch set but --gnosis-rpc-url / GNOSIS_RPC_URL missing")
        })?;
        let mut batch_id = [0u8; 32];
        hex::decode_to_slice(strip_0x(batch_hex), &mut batch_id)
            .with_context(|| format!("decode batch id {batch_hex}"))?;
        let chain = ant_chain::ChainClient::new(rpc);
        let meta = ant_chain::fetch_postage_batch_meta(&chain, &postage_contract, &batch_id)
            .await
            .with_context(|| format!("fetch postage batch meta from {postage_contract}"))?;
        if batch_owner != meta.batch_owner_eth {
            return Err(anyhow!(
                "postage stamp owner 0x{} does not match on-chain batchOwner 0x{} for batch {}",
                hex::encode(batch_owner),
                hex::encode(meta.batch_owner_eth),
                batch_hex,
            ));
        }
        // The postage-dir scan above may have already reloaded this
        // batch's store — and it holds the store's exclusive lock, so
        // re-opening here would refuse against *ourselves* and fail the
        // boot. The on-chain owner check above still ran; the reloaded
        // issuer's counters/sidecar are strictly fresher than a re-open.
        match issuers.entry(batch_id) {
            std::collections::hash_map::Entry::Occupied(_) => {
                tracing::info!(
                    target: "antd",
                    batch = %format!("0x{}", hex::encode(batch_id)),
                    "operator postage batch already reloaded from the postage dir",
                );
            }
            std::collections::hash_map::Entry::Vacant(slot) => {
                let store_path = postage_dir.join(format!("{}.bin", hex::encode(batch_id)));
                let issuer = ant_postage::StampIssuer::open_or_new(
                    store_path.clone(),
                    batch_id,
                    meta.depth,
                    meta.bucket_depth,
                    meta.immutable,
                )
                .map_err(|e| anyhow!("StampIssuer: {e}"))?;
                tracing::info!(
                    target: "antd",
                    batch = %format!("0x{}", hex::encode(batch_id)),
                    owner = %format!("0x{}", hex::encode(meta.batch_owner_eth)),
                    depth = meta.depth,
                    bucket_depth = meta.bucket_depth,
                    immutable = meta.immutable,
                    store = %store_path.display(),
                    "pre-registered operator postage batch",
                );
                slot.insert(issuer);
            }
        }
    }

    // 3. Rediscover owned batches from chain (bee-parity recovery). A
    //    node started on a bee data dir owns funded batches on-chain
    //    that aren't in any local registry; surface them as usable
    //    issuers, carrying over bee's bucket counters when a
    //    `stamperstore` is present. Independent of storage incentives
    //    (a light node tracks its own batches). Best-effort: a flaky or
    //    range-capped RPC must never stop the daemon from starting. With
    //    a write RPC the caller runs this after chain init instead
    //    (`rediscover_later`).
    //    A scan that read part of the history only from the unverified
    //    source returns since when, and for which owner (`provisional`),
    //    so the caller confirms it in the background, as
    //    `rediscover_later`'s task does.
    let mut provisional = None;
    if !rediscover_later {
        if let Some(client) = logs {
            match rediscover_batches(
                &client,
                &postage_contract,
                &batch_owner,
                &data_dir,
                &mut { full_rescan },
                None,
                &|id| issuers.contains_key(id),
            )
            .await
            {
                Ok((found, since)) => {
                    issuers.extend(found);
                    provisional = since.map(|since| (since, batch_owner));
                }
                Err(e) => tracing::warn!(
                    target: "antd",
                    "postage batch rediscovery scan failed: {e}; continuing without it",
                ),
            }
        }
    }

    // Nothing to stamp with and no way to buy → ultra-light.
    if !can_stamp && issuers.is_empty() {
        tracing::info!(
            target: "antd",
            "uploads disabled: no blockchain-rpc-endpoint and no postage batch — node is ultra-light (read-only)",
        );
        return Ok((None, provisional));
    }

    tracing::info!(
        target: "antd",
        batches = issuers.len(),
        can_buy = can_stamp,
        owner = %format!("0x{}", hex::encode(batch_owner)),
        "upload runtime ready (postage stamping)",
    );

    Ok((
        Some(Arc::new(UploadRuntime {
            issuers: std::sync::Mutex::new(issuers),
            stamp_key,
            batch_owner,
            postage_dir,
        })),
        provisional,
    ))
}

/// Batches `owner` holds on chain that `known` doesn't have yet, opened
/// as issuers (carrying over bee's counters when a `stamperstore` is
/// present). Reads the saved transfer scan, so only the first start scans
/// the full history (#118); with `full_rescan` (`--rescan-chain-history`)
/// it reads the whole history again and replaces the saved scan. Once that
/// rescan has completed, `full_rescan` is cleared, so a retry after a
/// later step failed only continues the saved scan; a rescan that failed
/// part-way is continued by the next one, not restarted. With
/// `status_key` (the node's address) the scan reports to
/// `/health.walletScan`. A batch that can't be opened is logged and
/// skipped; a failed chain read is the error. Also returns when the scan
/// still holds blocks read only from the unverified source
/// ([`ant_chain::discover::TransferScan::provisional_since`]).
async fn rediscover_batches(
    client: &ant_chain::ChainClient,
    postage_contract: &str,
    owner: &[u8; 20],
    data_dir: &Path,
    full_rescan: &mut bool,
    status_key: Option<&[u8; 20]>,
    known: &(dyn Fn(&[u8; 32]) -> bool + Sync),
) -> Result<(Vec<([u8; 32], ant_postage::StampIssuer)>, Option<u64>), ant_chain::RpcError> {
    let scan = if let Some(status_key) = status_key {
        ant_chain::discover::rediscovery_scan(
            client,
            ant_chain::GNOSIS_BZZ_TOKEN,
            owner,
            data_dir,
            *full_rescan,
            status_key,
        )
        .await?
    } else if *full_rescan {
        ant_chain::discover::rescan_transfer_history(
            client,
            ant_chain::GNOSIS_BZZ_TOKEN,
            owner,
            data_dir,
        )
        .await?
    } else {
        ant_chain::discover::refresh_transfer_scan(
            client,
            ant_chain::GNOSIS_BZZ_TOKEN,
            owner,
            data_dir,
        )
        .await?
    };
    *full_rescan = false;
    let found = ant_chain::discover::owned_batches_in(client, postage_contract, &scan).await?;
    // Already reloaded / pre-registered. A batch registered while the
    // blocking open below runs is caught by the caller's `or_insert`.
    let found: Vec<_> = found.into_iter().filter(|b| !known(&b.batch_id)).collect();
    let out = if found.is_empty() {
        Vec::new()
    } else {
        // Copying bee's stamperstore (one record per stamped chunk, can be
        // GBs) and opening the counter files is blocking I/O: keep it off
        // the runtime's worker threads.
        let data_dir = data_dir.to_path_buf();
        match tokio::task::spawn_blocking(move || open_rediscovered(found, &data_dir)).await {
            Ok(out) => out,
            Err(e) => {
                tracing::warn!(
                    target: "antd",
                    "opening rediscovered batches failed: {e}; continuing without them",
                );
                Vec::new()
            }
        }
    };
    Ok((out, scan.provisional_since))
}

/// Remove the private stamperstore copies an earlier, killed run left in
/// `data_dir` ([`ant_postage::beestore::remove_stale_copies`]). Must run
/// under the instance lock and before any rediscovery. Best effort: a
/// copy that can't be removed is logged, not fatal.
async fn remove_stale_bee_copies(data_dir: &Path) {
    let dir = data_dir.to_path_buf();
    let swept =
        tokio::task::spawn_blocking(move || ant_postage::beestore::remove_stale_copies(&dir)).await;
    match swept {
        Ok(Ok(0)) => {}
        Ok(Ok(n)) => tracing::info!(
            target: "antd",
            removed = n,
            "removed bee stamperstore copies left by an interrupted run",
        ),
        Ok(Err(e)) => tracing::warn!(
            target: "antd",
            "could not remove a stale bee stamperstore copy: {e}",
        ),
        Err(e) => tracing::warn!(
            target: "antd",
            "sweeping stale bee stamperstore copies failed: {e}",
        ),
    }
}

/// Open the rediscovered batches as issuers. Bee's `stamperstore` is
/// copied (into `data_dir`) at most once for the whole pass, and only if
/// some batch actually needs its counters. A batch that can't be opened is
/// logged and skipped. Blocking (file copy, `LevelDB` reads): run it on a
/// blocking thread, as [`rediscover_batches`] does. The `LevelDB` handle
/// isn't `Send`, so it lives and dies inside this call.
fn open_rediscovered(
    found: Vec<ant_chain::discover::DiscoveredBatch>,
    data_dir: &Path,
) -> Vec<([u8; 32], ant_postage::StampIssuer)> {
    let mut bee = BeeCounters::new(data_dir);
    let postage_dir = data_dir.join("postage");
    let mut out = Vec::new();
    for b in found {
        let store_path = postage_dir.join(format!("{}.bin", hex::encode(b.batch_id)));
        match open_recovered_issuer(&mut bee, &store_path, &b) {
            Ok(iss) => {
                tracing::info!(
                    target: "antd",
                    batch = %format!("0x{}", hex::encode(b.batch_id)),
                    depth = b.depth,
                    bucket_depth = b.bucket_depth,
                    immutable = b.immutable,
                    remaining_balance = b.remaining_balance,
                    "rediscovered owned postage batch from chain",
                );
                out.push((b.batch_id, iss));
            }
            Err(e) => tracing::warn!(
                target: "antd",
                batch = %format!("0x{}", hex::encode(b.batch_id)),
                "could not open rediscovered batch: {e}",
            ),
        }
    }
    out
}

/// Bee's `<data-dir>/stamperstore`, copied and opened on first use and
/// shared by every batch of one rediscovery pass. A failed copy/open is
/// remembered for the pass (the next pass tries again).
struct BeeCounters {
    stamperstore: PathBuf,
    scratch: PathBuf,
    opened: Option<std::result::Result<Option<ant_postage::beestore::BeeStamperStore>, String>>,
}

impl BeeCounters {
    fn new(data_dir: &Path) -> Self {
        Self {
            stamperstore: data_dir.join("stamperstore"),
            scratch: data_dir.to_path_buf(),
            opened: None,
        }
    }

    fn recover(
        &mut self,
        b: &ant_chain::discover::DiscoveredBatch,
    ) -> std::result::Result<Option<ant_postage::beestore::RecoveredIssuer>, String> {
        let opened = self.opened.get_or_insert_with(|| {
            ant_postage::beestore::BeeStamperStore::open(&self.stamperstore, &self.scratch)
                .map_err(|e| e.to_string())
        });
        match opened {
            Err(e) => Err(e.clone()),
            Ok(None) => Ok(None),
            Ok(Some(store)) => store
                .recover(&b.batch_id, b.depth, b.bucket_depth)
                .map_err(|e| e.to_string()),
        }
    }
}

/// One background batch rediscovery: register the batches the saved
/// transfer scan shows that `rt` doesn't hold yet, reporting the scan to
/// `/health.walletScan` under `status_key` (the node's address; see
/// [`rediscover_batches`] for `full_rescan`). Returns when the scan still
/// holds blocks read only from the unverified source.
async fn rediscover_into(
    rt: &UploadRuntime,
    client: &ant_chain::ChainClient,
    postage_contract: &str,
    data_dir: &Path,
    full_rescan: &mut bool,
    status_key: &[u8; 20],
) -> Result<Option<u64>, ant_chain::RpcError> {
    let known = |id: &[u8; 32]| {
        rt.issuers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(id)
    };
    let (found, provisional) = rediscover_batches(
        client,
        postage_contract,
        &rt.batch_owner,
        data_dir,
        full_rescan,
        Some(status_key),
        &known,
    )
    .await?;
    let added = found.len();
    let mut issuers = rt
        .issuers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (id, issuer) in found {
        issuers.entry(id).or_insert(issuer);
    }
    tracing::info!(
        target: "antd",
        rediscovered = added,
        batches = issuers.len(),
        unconfirmed = provisional.is_some(),
        "background batch rediscovery finished; /stamps lists every batch found",
    );
    Ok(provisional)
}

/// Register the batches another address created for `rt`'s owner (#344),
/// in the background: [`ant_chain::discover::paid_batches`], retried with
/// the shared backoff until a pass succeeds. Its scan is saved, so a
/// retry, like a later start, reads only what's left. With `full_rescan`
/// (`--rescan-chain-history`) the first pass reads the history again, and
/// every retry continues that rescan (still verified) from where it failed.
fn spawn_paid_rediscovery(
    rt: Arc<UploadRuntime>,
    client: ant_chain::ChainClient,
    postage_contract: String,
    data_dir: PathBuf,
    full_rescan: bool,
) {
    tokio::spawn(async move {
        for attempt in 0u32.. {
            // A full rescan that failed part-way kept its progress from the
            // deploy block on (in memory, not over the saved scan): the
            // retry is a full rescan too, which continues it through the
            // verified route rather than reading the rest of the history
            // from the unverified source the rescan is the way back from.
            match rediscover_paid_into(&rt, &client, &postage_contract, &data_dir, full_rescan)
                .await
            {
                Ok(()) => return,
                Err(e) => {
                    let delay = ant_chain::discover::rediscovery_retry_delay(attempt);
                    tracing::warn!(
                        target: "antd",
                        "scan for batches another address paid for failed: {e}; retrying in {}s",
                        delay.as_secs(),
                    );
                    tokio::time::sleep(delay).await;
                }
            }
        }
    });
}

/// One pass of [`spawn_paid_rediscovery`]: open the batches it finds that
/// `rt` doesn't hold yet, as [`rediscover_into`] does, and register them.
async fn rediscover_paid_into(
    rt: &UploadRuntime,
    client: &ant_chain::ChainClient,
    postage_contract: &str,
    data_dir: &Path,
    full_rescan: bool,
) -> Result<(), ant_chain::RpcError> {
    let known = |id: &[u8; 32]| {
        rt.issuers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(id)
    };
    let found: Vec<_> = ant_chain::discover::paid_batches(
        client,
        postage_contract,
        &rt.batch_owner,
        data_dir,
        full_rescan,
    )
    .await?
    .into_iter()
    .filter(|b| !known(&b.batch_id))
    .collect();
    if found.is_empty() {
        return Ok(());
    }
    let dir = data_dir.to_path_buf();
    let opened = match tokio::task::spawn_blocking(move || open_rediscovered(found, &dir)).await {
        Ok(opened) => opened,
        Err(e) => {
            tracing::warn!(
                target: "antd",
                "opening batches another address paid for failed: {e}; continuing without them",
            );
            Vec::new()
        }
    };
    let mut issuers = rt
        .issuers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (id, issuer) in opened {
        if issuers.contains_key(&id) {
            continue;
        }
        tracing::info!(
            target: "antd",
            batch = %format!("0x{}", hex::encode(id)),
            "registered a postage batch another address paid for",
        );
        issuers.insert(id, issuer);
    }
    Ok(())
}

/// Confirm a transfer scan that read part of the history only from the
/// unverified source (`--gnosis-unverified-logs-rpc-url`, unconfirmed since
/// `since`, unix seconds): at most `MAX_VERIFIED_WINDOWS` (64) verified
/// windows per try — one request once the logs RPC serves the whole span —
/// with the shared backoff, never a crawl. Once it's confirmed, register any batch the
/// unverified read missed and move `/health.walletScan` to `done`. With
/// `settlement` (startup left it off), give the chequebook resolution
/// another go once its "none" is confirmed — or once the deploy decision
/// has waited long enough to read the span window by window
/// (`CONFIRM_CRAWL_AFTER_SECS`, inside `find_owned_chequebook`).
///
/// `owner` is the batch owner whose scan is confirmed (`rt`'s, when there
/// is one). Without `rt` (no write RPC and no batch: the node is
/// read-only) there is nothing to register into; the confirmed scan is
/// saved, so the next start registers what it found, and a batch the
/// unverified read missed is logged.
#[allow(clippy::too_many_arguments)]
async fn confirm_unverified_scan(
    rt: Option<&UploadRuntime>,
    owner: &[u8; 20],
    client: &ant_chain::ChainClient,
    postage_contract: &str,
    data_dir: &Path,
    node_eth: &[u8; 20],
    since: u64,
    settlement: Option<&SettlementOnBuy>,
) {
    let mut settled_after_wait = false;
    for attempt in 0u32.. {
        let delay = ant_chain::discover::confirm_retry_delay(attempt);
        tokio::time::sleep(delay).await;
        match ant_chain::discover::confirm_transfer_scan(
            client,
            ant_chain::GNOSIS_BZZ_TOKEN,
            owner,
            data_dir,
            node_eth,
        )
        .await
        {
            Ok(Some(scan)) => {
                let registered = match rt {
                    Some(rt) => rediscover_into(
                        rt,
                        client,
                        postage_contract,
                        data_dir,
                        &mut false,
                        node_eth,
                    )
                    .await
                    .map(drop),
                    None => ant_chain::discover::owned_batches_in(client, postage_contract, &scan)
                        .await
                        .map(|found| {
                            if !found.is_empty() {
                                tracing::warn!(
                                    target: "antd",
                                    batches = found.len(),
                                    "the confirmed wallet history holds postage batches the \
                                     unverified source left out; restart antd to stamp with them",
                                );
                            }
                        }),
                };
                match registered {
                    Ok(()) => {
                        ant_chain::discover::wallet_scan_done(node_eth);
                        tracing::info!(
                            target: "antd",
                            "the wallet history read from the unverified source is confirmed",
                        );
                        if let Some(settlement) = settlement {
                            settlement.settle_if_off().await;
                        }
                        return;
                    }
                    Err(e) => tracing::warn!(
                        target: "antd",
                        "registering the confirmed wallet history failed: {e}; retrying",
                    ),
                }
            }
            Ok(None) => {
                let waited = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_secs())
                    .saturating_sub(since);
                if waited >= ant_chain::discover::CONFIRM_CRAWL_AFTER_SECS && !settled_after_wait {
                    settled_after_wait = true;
                    if let Some(settlement) = settlement {
                        settlement.settle_if_off().await;
                    }
                }
                tracing::info!(
                    target: "antd",
                    "the logs RPC can't confirm the wallet history read from the unverified source \
                     yet; trying again in {}s",
                    ant_chain::discover::confirm_retry_delay(attempt + 1).as_secs(),
                );
            }
            Err(e) => tracing::warn!(
                target: "antd",
                "confirming the wallet history failed: {e}; trying again",
            ),
        }
    }
}

/// Open a [`ant_postage::StampIssuer`] for a batch rediscovered on
/// chain, carrying over bee's per-bucket counters from a
/// `stamperstore` when one is present (option a) and falling back to a
/// fresh issuer with all-zero counters when there is no store or it
/// holds nothing for the batch (option b). A store that is present but
/// can't be read is an error, not option b. The
/// counters are the only batch state not on-chain; seeding them keeps
/// the node from re-stamping `(batchId, bucket, index)` slots the
/// network has already seen.
fn open_recovered_issuer(
    bee: &mut BeeCounters,
    store_path: &Path,
    b: &ant_chain::discover::DiscoveredBatch,
) -> Result<ant_postage::StampIssuer> {
    // The bucket depth comes from the chain, where anyone can create a
    // batch owned by this node with any depth: bound it before sizing
    // anything from it (the issuer refuses the batch on its own too).
    if b.bucket_depth > ant_postage::MAX_BUCKET_DEPTH {
        return Err(anyhow!(
            "batch bucket depth {} exceeds the maximum {}",
            b.bucket_depth,
            ant_postage::MAX_BUCKET_DEPTH
        ));
    }
    let want = 1usize
        .checked_shl(u32::from(b.bucket_depth))
        .ok_or_else(|| anyhow!("batch bucket depth {} too large", b.bucket_depth))?;
    let fresh = || {
        ant_postage::StampIssuer::open_or_new(
            store_path.to_path_buf(),
            b.batch_id,
            b.depth,
            b.bucket_depth,
            b.immutable,
        )
        .map_err(|e| anyhow!("{e}"))
    };
    // An existing counter file wins over any seed (`open_or_new_seeded`
    // ignores it), so there's nothing to read from bee for it.
    if store_path.exists() {
        return fresh();
    }
    match bee.recover(b) {
        Ok(Some(rec)) if rec.bucket_depth == b.bucket_depth && rec.buckets.len() == want => {
            let issued: u64 = rec.buckets.iter().map(|&c| u64::from(c)).sum();
            tracing::info!(
                target: "antd",
                batch = %format!("0x{}", hex::encode(b.batch_id)),
                issued,
                "carried over bee stamp-issuer bucket counters (recovery option a)",
            );
            ant_postage::StampIssuer::open_or_new_seeded(
                store_path.to_path_buf(),
                b.batch_id,
                b.depth,
                b.bucket_depth,
                b.immutable,
                &rec.buckets,
            )
            .map_err(|e| anyhow!("{e}"))
        }
        Ok(Some(rec)) => {
            tracing::warn!(
                target: "antd",
                batch = %format!("0x{}", hex::encode(b.batch_id)),
                bee_bucket_depth = rec.bucket_depth,
                chain_bucket_depth = b.bucket_depth,
                "bee bucket-counter shape mismatch; starting issuer fresh (recovery option b)",
            );
            fresh()
        }
        Ok(None) => {
            tracing::info!(
                target: "antd",
                batch = %format!("0x{}", hex::encode(b.batch_id)),
                "no bee stamperstore counters for batch; fresh issuer at 0 (recovery option b)",
            );
            fresh()
        }
        // A store that is there but couldn't be read (copy failed, scratch
        // space full, corrupt records) says nothing about what bee issued:
        // zeroed counters would reissue slots the network has already
        // seen. Leave the batch unregistered (logged by the caller); antd
        // rediscovers at every start, so a restart after fixing the cause
        // retries it. Moving `stamperstore` aside is the deliberate way to
        // start the batch at 0.
        Err(e) => Err(anyhow!(
            "bee stamperstore recovery failed: {e}; not starting the issuer at 0 \
             over counters bee may have used (fix the store, or move it aside to \
             accept a fresh issuer)"
        )),
    }
}

/// Outcome of resolving the outbound-settlement chequebook: the
/// address to report through the chain context's `GET /chequebook/*`
/// endpoints, and the (factory-verified) pushsync config used to sign
/// cheques. Both are `None` when no settlement is configured.
struct ResolvedChequebook {
    address: Option<[u8; 20]>,
    pushsync: Option<ant_p2p::PushsyncSwapConfig>,
}

impl ResolvedChequebook {
    /// The chequebook the resolution found but the startup chain check
    /// disqualified: every path that yields an address builds the swap
    /// config unless [`verify_then_build_swap`] said no. The gateway
    /// records it as refused ([`ant_gateway::ChequebookSlot::refuse`]),
    /// so a buy neither prices in nor swaps for a deposit that would
    /// never be made.
    fn refused(&self) -> Option<[u8; 20]> {
        self.address.filter(|_| self.pushsync.is_none())
    }
}

/// Resolve the chequebook for outbound SWAP settlement, in priority
/// order:
///
/// 1. **Manual** — an operator-supplied `--chequebook` (+ `--swap-key`
///    / env). Never auto-persisted; the operator owns its lifecycle.
/// 2. **Persisted** — a chequebook this node auto-deployed on an
///    earlier start, reloaded from `<data-dir>/chequebook.json`. Issuer
///    is the node EOA, so the node `signing_secret` signs cheques.
/// 3. **Rediscovered** — on a data dir carried over from bee (or one
///    whose `chequebook.json` was lost), the node EOA's chequebook is
///    rediscovered on-chain from the node key, adopted, and persisted.
/// 4. **Auto-deploy** — on first light start with a funded node wallet
///    and none of the above, deploy a fresh factory-registered
///    chequebook (issuer = node EOA), fund it with xBZZ, and persist it.
///
/// A standalone `--swap-key` without a chequebook keeps the historical
/// "disabled" behaviour rather than auto-deploying with a non-node
/// issuer — auto-deploy never injects an external key. Only an
/// authoritative step-3 answer ("this EOA owns no chequebook") reaches
/// step 4: a rediscovery scan that *failed* starts the node without
/// settlement instead, since deploying on unread chain state would
/// strand the deposit in a chequebook we simply could not see.
async fn resolve_chequebook(
    opt: &Opt,
    data_dir: &Path,
    signing_secret: [u8; SECP256K1_SECRET_LEN],
    node_eth: [u8; 20],
    light_mode: bool,
    scan: bool,
    wallet: &WalletCoord,
) -> Result<ResolvedChequebook> {
    let rpc_url = configured_rpc_url(opt);
    let manual_cb = manual_chequebook(opt);
    let manual_key = opt
        .swap_key
        .clone()
        .or_else(|| std::env::var("SWAP_OWNER_KEY").ok())
        .or_else(|| std::env::var("WALLET_PRIVATE_KEY").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let ledger_path = data_dir.join("pushsync_outbound.json");
    let persist_path = data_dir.join("chequebook.json");

    // 1. Manual chequebook — operator-managed, never auto-persisted.
    if let Some(cb_hex) = manual_cb {
        let mut chequebook = [0u8; 20];
        hex::decode_to_slice(strip_0x(&cb_hex), &mut chequebook)
            .with_context(|| format!("decode --chequebook {cb_hex}"))?;
        let Some(key_hex) = manual_key else {
            return Err(anyhow!(
                "--chequebook is set but no --swap-key / SWAP_OWNER_KEY / WALLET_PRIVATE_KEY \
                 found; outbound SWAP settlement needs both",
            ));
        };
        let mut swap_secret = [0u8; SECP256K1_SECRET_LEN];
        hex::decode_to_slice(strip_0x(&key_hex), &mut swap_secret).context("decode --swap-key")?;
        let swap_eoa = {
            let sk = SigningKey::from_bytes((&swap_secret).into()).context("--swap-key invalid")?;
            ethereum_address_from_public_key(sk.verifying_key())
        };
        tracing::info!(
            target: "antd",
            chequebook = %format!("0x{}", hex::encode(chequebook)),
            issuer_eoa = %format!("0x{}", hex::encode(swap_eoa)),
            "outbound SWAP settlement: chequebook + issuer key configured (manual)",
        );
        let pushsync = verify_then_build_swap(
            chequebook,
            swap_secret,
            rpc_url.as_deref(),
            opt.chequebook_allow_unverified,
            &ledger_path,
            None,
        )
        .await;
        return Ok(ResolvedChequebook {
            address: Some(chequebook),
            pushsync,
        });
    }

    // A standalone swap key without a chequebook: if it nominates a
    // *different* issuer EOA than the node, the operator wants a
    // specific issuer but hasn't deployed its contract — keep the
    // historical "disabled" behaviour rather than auto-deploying one
    // issued by the node EOA. If it just matches the node key (the
    // common case — e.g. `WALLET_PRIVATE_KEY` == the node identity in a
    // dev `.env`), fall through to persisted / auto-deploy.
    if let Some(key_hex) = &manual_key {
        let mut swap_secret = [0u8; SECP256K1_SECRET_LEN];
        hex::decode_to_slice(strip_0x(key_hex), &mut swap_secret)
            .context("decode SWAP_OWNER_KEY / WALLET_PRIVATE_KEY")?;
        let swap_eoa = {
            let sk = SigningKey::from_bytes((&swap_secret).into())
                .context("SWAP_OWNER_KEY / WALLET_PRIVATE_KEY invalid")?;
            ethereum_address_from_public_key(sk.verifying_key())
        };
        if swap_eoa != node_eth {
            tracing::info!(
                target: "antd",
                issuer_eoa = %format!("0x{}", hex::encode(swap_eoa)),
                "swap key nominates a non-node issuer EOA but no --chequebook / \
                 CHEQUEBOOK_ADDRESS; outbound SWAP settlement disabled (run \
                 `antctl chequebook deploy` for that issuer, or unset the swap key to let \
                 antd auto-deploy a chequebook issued by the node EOA)",
            );
            return Ok(ResolvedChequebook {
                address: None,
                pushsync: None,
            });
        }
    }

    // 2. Persisted auto-deployed chequebook — reuse forever, but only if
    //    it was issued by *this* node key. A record left behind when the
    //    key changed under the same data dir (e.g. Freedom swapped
    //    `keys/swarm.key`) would have us sign cheques every peer drops;
    //    it reads as "none" (with a warning) so we rediscover or deploy
    //    our own below. The old account's chequebook stays rediscoverable
    //    on-chain from its key. Same loader `ant-ffi` uses.
    if let Some(persisted) =
        ant_chain::chequebook_store::load_persisted_chequebook_for(&persist_path, &node_eth)?
    {
        tracing::info!(
            target: "antd",
            chequebook = %format!("0x{}", hex::encode(persisted)),
            store = %persist_path.display(),
            "reusing persisted auto-deployed chequebook (issuer = node EOA)",
        );
        // The deposit top-up runs later, off this path (see
        // `SettlementOnBuy::top_up_managed`): it waits on a transfer
        // receipt, which must not hold up the gateway's chain state.
        let pushsync = verify_then_build_swap(
            persisted,
            signing_secret,
            rpc_url.as_deref(),
            opt.chequebook_allow_unverified,
            &ledger_path,
            Some(&persist_path),
        )
        .await;
        return Ok(ResolvedChequebook {
            address: Some(persisted),
            pushsync,
        });
    }

    // Steps 3 and 4 can wait: at startup with a write RPC they run in the
    // background after chain init (`SettlementOnBuy::run`), so the
    // transfer-history scan doesn't hold up `chainReady` (#118).
    if !scan {
        return Ok(ResolvedChequebook {
            address: None,
            pushsync: None,
        });
    }

    // 3. Rediscover a chequebook this node already deployed (bee-parity
    //    recovery). On a data dir carried over from bee, or one whose
    //    `chequebook.json` was lost, the node EOA's chequebook is
    //    rediscoverable on-chain from the node key. Adopt it (persist
    //    the association so future starts skip the scan) rather than
    //    deploying a fresh one and stranding the old balance.
    //    The lookup reads the saved transfer scan (only the blocks since
    //    the last one, #118). When step 4 will deploy on a "none", that
    //    answer is first confirmed (`find_owned_chequebook`'s
    //    `confirm_none`): the blocks no full pass from the xBZZ deploy
    //    block has confirmed are read again — the whole history only if
    //    no pass has (the confirmed mark is saved with the scan), so a
    //    saved scan that missed a deposit must not lead to a second
    //    chequebook. A lookup that already answered "none" in this
    //    process isn't repeated: only our own deploy can change that
    //    answer. A deploy that succeeded is persisted (step 2
    //    finds it); one that failed may still have landed with no record,
    //    so it re-arms the lookup (`WalletCoord::note_deploy_attempt`).
    let scan_rpc = resolve_logs_rpc(opt).filter(|_| {
        !wallet
            .no_owned_chequebook
            .load(std::sync::atomic::Ordering::Relaxed)
    });
    if let Some(logs_rpc) = scan_rpc {
        let client = scan_client(logs_rpc, unverified_logs_rpc(opt));
        // Step 4's gates: whether a "none" here leads to a deploy.
        let will_deploy = !opt.no_auto_chequebook && rpc_url.is_some() && light_mode;
        let owned = ant_chain::discover::find_owned_chequebook(
            &client,
            &ant_chain::chequebook::GNOSIS_CHEQUEBOOK_FACTORY,
            &opt.postage_contract,
            ant_chain::GNOSIS_BZZ_TOKEN,
            &node_eth,
            data_dir,
            will_deploy,
        )
        .await;
        match owned {
            Ok(Some(cb)) => {
                tracing::info!(
                    target: "antd",
                    chequebook = %format!("0x{}", hex::encode(cb)),
                    issuer = %format!("0x{}", hex::encode(node_eth)),
                    "rediscovered node-owned chequebook on-chain; adopting it (no fresh deploy)",
                );
                // Persist so subsequent starts reload it directly (the
                // scan becomes a one-time cost). Salt / deploy tx are
                // unknown for a rediscovered chequebook; the issuer is
                // the node EOA, so `signing_secret` signs cheques.
                if let Err(e) = ant_chain::chequebook_store::persist_chequebook(
                    &persist_path,
                    &ant_chain::chequebook_store::ChequebookFile::rediscovered(&cb, &node_eth),
                ) {
                    tracing::warn!(
                        target: "antd",
                        error = %format!("{e:#}"),
                        "could not persist rediscovered chequebook association; will rediscover next start",
                    );
                }
                let pushsync = verify_then_build_swap(
                    cb,
                    signing_secret,
                    rpc_url.as_deref(),
                    opt.chequebook_allow_unverified,
                    &ledger_path,
                    None,
                )
                .await;
                return Ok(ResolvedChequebook {
                    address: Some(cb),
                    pushsync,
                });
            }
            // Authoritative: every candidate was read, none is ours —
            // the only answer that may lead to an auto-deploy.
            Ok(None) => {
                wallet
                    .no_owned_chequebook
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                tracing::info!(
                    target: "antd",
                    "no node-owned chequebook found on-chain; will auto-deploy if enabled",
                );
            }
            // A scan that *failed* is not "no chequebook exists":
            // auto-deploying on it burns gas and strands the deposit in
            // the chequebook we could not see. Start without outbound
            // settlement instead and let the next start rescan — that is
            // recoverable, a stranded deposit is not.
            Err(e) => {
                tracing::warn!(
                    target: "antd",
                    "chequebook rediscovery scan failed: {e}; starting without outbound SWAP \
                     settlement rather than deploying a chequebook on chain state we could not \
                     read (the next start retries the scan)",
                );
                return Ok(ResolvedChequebook {
                    address: None,
                    pushsync: None,
                });
            }
        }
    }

    // 4. First-run auto-deploy. Gated on light mode (we only issue
    //    cheques when we can upload), an RPC endpoint, and the operator
    //    not opting out.
    if opt.no_auto_chequebook {
        return Ok(ResolvedChequebook {
            address: None,
            pushsync: None,
        });
    }
    let Some(rpc) = rpc_url.clone() else {
        return Ok(ResolvedChequebook {
            address: None,
            pushsync: None,
        });
    };
    if !light_mode {
        tracing::info!(
            target: "antd",
            "node is read-only (no upload runtime); skipping chequebook auto-deploy",
        );
        return Ok(ResolvedChequebook {
            address: None,
            pushsync: None,
        });
    }

    let client = ant_chain::ChainClient::new(&rpc);
    let node_wallet = match ant_chain::tx::Wallet::new(
        signing_secret,
        ant_chain::tx::GNOSIS_CHAIN_ID,
    ) {
        Ok(w) => w,
        Err(e) => {
            tracing::warn!(
                target: "antd",
                error = %format!("{e:#}"),
                "could not derive node wallet for chequebook auto-deploy; starting without outbound SWAP settlement",
            );
            return Ok(ResolvedChequebook {
                address: None,
                pushsync: None,
            });
        }
    };
    let deployed = {
        let _tx = wallet.tx_guard().await;
        ant_chain::chequebook_store::auto_deploy_chequebook(
            &client,
            &node_wallet,
            &node_eth,
            opt.chequebook_deposit_plur,
            &persist_path,
        )
        .await
    };
    wallet.note_deploy_attempt(&deployed);
    // Brand new, so it has issued no cheques: a lost outbound ledger on
    // record doesn't apply to it (PR #126 R1-M3). That holds too for one
    // recorded unverified (`RecordedUnverified`): the next
    // `resolve_chequebook` run adopts it from `chequebook.json` (step 2),
    // a path that never marks it fresh. That run is either the next start
    // or, in this same process, `SettlementOnBuy::enable` on a
    // `POST /stamps` buy while settlement is off.
    let fresh = match &deployed {
        Ok(cb) => Some(*cb),
        Err(e) => e.recorded_fresh(),
    };
    if let Some(cb) = fresh {
        if let Err(e) = ant_p2p::swap::note_fresh_chequebook(&ledger_path, cb) {
            tracing::warn!(
                target: "antd",
                "new chequebook not fully recorded: {e}",
            );
        }
    }
    match deployed {
        Ok(cb) => {
            // Freshly factory-deployed, so it's registered by construction
            // — skip the redundant `deployedContracts` round-trip.
            let pushsync = ant_p2p::PushsyncSwapConfig::new(
                cb,
                signing_secret,
                ant_chain::tx::GNOSIS_CHAIN_ID,
                ledger_path,
                ant_p2p::PeerEthMap::new(),
            );
            Ok(ResolvedChequebook {
                address: Some(cb),
                pushsync: Some(pushsync),
            })
        }
        Err(e) => {
            // Auto-deploy is best-effort: a thin/unfunded wallet or a
            // flaky RPC must not stop the node from starting (reads,
            // small uploads still work). Log loudly and run without
            // outbound settlement.
            tracing::warn!(
                target: "antd",
                error = %format!("{e:#}"),
                "chequebook auto-deploy failed; starting without outbound SWAP settlement",
            );
            Ok(ResolvedChequebook {
                address: None,
                pushsync: None,
            })
        }
    }
}

/// Top an adopted chequebook's deposit back up to
/// `--chequebook-deposit-plur` from the node wallet, via the shared
/// `top_up_chequebook` that `ant-ffi` uses too. A chequebook reloaded
/// from disk or rediscovered on-chain can hold less than the target, or
/// nothing at all. One that backs nothing stalls uploads once peers stop
/// extending credit (#73). Best-effort; needs an RPC; skipped under
/// `--no-auto-chequebook`, which opts out of all automatic chequebook
/// spending.
///
/// The shared top-up re-runs the chequebook checks right before any
/// transfer and sends only on a positive answer to both. Returns `true`
/// when the chain rejected the chequebook there (nothing was sent): the
/// caller switches settlement off for it, as the startup check would
/// have, unless `--chequebook-allow-unverified` is set. A factory "not
/// registered" for the chequebook antd itself just deployed (per
/// `persist_path`) can be an RPC that hasn't seen the deploy yet: that
/// only skips the deposit this time, as `ant-ffi` does, via the shared
/// `not_registered_may_be_lag`.
///
/// The transfer runs under the gateway's wallet tx lock, so it can't
/// race a `POST /stamps` (or any other gateway write) for a nonce or
/// for the xBZZ that buy's balance guard counted.
async fn top_up_adopted_chequebook(
    opt: &Opt,
    rpc_url: Option<&str>,
    signing_secret: [u8; SECP256K1_SECRET_LEN],
    node_eth: &[u8; 20],
    chequebook: [u8; 20],
    persist_path: &Path,
    wallet_coord: &WalletCoord,
) -> bool {
    use ant_chain::chequebook_store::{
        not_registered_may_be_lag, top_up_chequebook, ChequebookVerdict, TopUp,
    };

    if opt.no_auto_chequebook {
        return false;
    }
    let Some(rpc) = rpc_url else {
        return false;
    };
    let wallet = match ant_chain::tx::Wallet::new(signing_secret, ant_chain::tx::GNOSIS_CHAIN_ID) {
        Ok(w) => w,
        Err(e) => {
            tracing::warn!(target: "antd", "chequebook deposit top-up skipped (wallet): {e:#}");
            return false;
        }
    };
    let client = ant_chain::ChainClient::new(rpc);
    let outcome = {
        let _tx = wallet_coord.tx_guard().await;
        top_up_chequebook(
            &client,
            &wallet,
            node_eth,
            &chequebook,
            opt.chequebook_deposit_plur,
        )
        .await
    };
    match outcome {
        Ok(TopUp::NotNeeded) => {}
        Ok(TopUp::Funded { amount, tx }) => tracing::info!(
            target: "antd",
            chequebook = %format!("0x{}", hex::encode(chequebook)),
            deposit_plur = amount,
            tx = %format!("0x{}", hex::encode(tx)),
            "topped the chequebook's settlement deposit back up",
        ),
        Ok(TopUp::WalletEmpty { shortfall }) => tracing::warn!(
            target: "antd",
            chequebook = %format!("0x{}", hex::encode(chequebook)),
            shortfall_plur = shortfall,
            "chequebook deposit is below target and the node wallet has no xBZZ to top it up; \
             uploads stall once peers stop extending credit",
        ),
        Ok(TopUp::Refused(ChequebookVerdict::NotRegistered))
            if not_registered_may_be_lag(&client, persist_path, &chequebook).await =>
        {
            tracing::warn!(
                target: "antd",
                chequebook = %format!("0x{}", hex::encode(chequebook)),
                "the RPC doesn't know our just-deployed chequebook yet; not depositing into \
                 it this time (the next stamp buy tries again)",
            );
        }
        Ok(TopUp::Refused(verdict)) => {
            tracing::error!(
                target: "antd",
                chequebook = %format!("0x{}", hex::encode(chequebook)),
                ?verdict,
                "chequebook failed its on-chain checks right before the deposit top-up; \
                 nothing was sent, and bee peers drop every cheque drawn on it",
            );
            return true;
        }
        Err(e) => tracing::warn!(
            target: "antd",
            chequebook = %format!("0x{}", hex::encode(chequebook)),
            "chequebook deposit top-up failed: {e}",
        ),
    }
    false
}

/// The operator's `--gnosis-rpc-url` (or `GNOSIS_RPC_URL`), if set.
fn configured_rpc_url(opt: &Opt) -> Option<String> {
    opt.gnosis_rpc_url
        .clone()
        .or_else(|| std::env::var("GNOSIS_RPC_URL").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// The operator-supplied `--chequebook` (or `CHEQUEBOOK_ADDRESS`), if set.
fn manual_chequebook(opt: &Opt) -> Option<String> {
    opt.chequebook
        .clone()
        .or_else(|| std::env::var("CHEQUEBOOK_ADDRESS").ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// The chequebook deposit antd keeps topped up itself, so a
/// `/v0/storage/quote` prices it into a new plan and the xDAI buy
/// acquires it: `--chequebook-deposit-plur`, unless the operator runs a
/// manual `--chequebook` or opted out of automatic chequebook spending
/// with `--no-auto-chequebook`.
fn managed_deposit_target(opt: &Opt) -> Option<u128> {
    (!opt.no_auto_chequebook && manual_chequebook(opt).is_none())
        .then_some(opt.chequebook_deposit_plur)
}

/// What antd's own chain work shares with the gateway and across
/// chequebook resolutions (startup and after-buy).
#[derive(Default)]
struct WalletCoord {
    /// The gateway's wallet tx lock, once the chain context exists.
    /// antd holds it for every transaction it sends from the node
    /// wallet outside the gateway (chequebook deploy, deposit top-up).
    /// Before the gateway has a chain context no gateway write can run,
    /// so there is nothing to coordinate with.
    tx_lock: std::sync::OnceLock<ant_gateway::WalletTxLock>,
    /// A rediscovery scan answered authoritatively "this EOA owns no
    /// chequebook": later resolutions skip the scan. Cleared by any
    /// deploy attempt that may have reached the chain (see
    /// [`Self::note_deploy_attempt`]).
    no_owned_chequebook: std::sync::atomic::AtomicBool,
}

impl WalletCoord {
    /// Forget the remembered "no chequebook" answer after an auto-deploy
    /// attempt, unless it provably never sent a transaction.
    ///
    /// The answer only stays true while nothing was deployed. A
    /// successful deploy is persisted (step 2 finds it), but a failed
    /// one can still have broadcast the deploy: a receipt wait that
    /// timed out, an RPC error while polling for the receipt, or a
    /// `chequebook.json` write that failed after the deploy mined. The
    /// chequebook then exists on-chain with no record, and only the
    /// rediscovery scan can find it; skipping the scan would deploy a
    /// second one. The one error known to be raised before any
    /// transaction is the gas pre-check's `InsufficientGas`, so that
    /// alone keeps the answer (a wallet still waiting for xDAI doesn't
    /// rescan the log history on every buy).
    fn note_deploy_attempt(
        &self,
        outcome: &std::result::Result<[u8; 20], ant_chain::chequebook_store::ChequebookError>,
    ) {
        use ant_chain::chequebook_store::ChequebookError;
        if !matches!(outcome, Err(ChequebookError::InsufficientGas { .. })) {
            self.no_owned_chequebook
                .store(false, std::sync::atomic::Ordering::Relaxed);
        }
    }

    async fn tx_guard(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        match self.tx_lock.get() {
            Some(lock) => Some(Arc::clone(lock).lock_owned().await),
            None => None,
        }
    }
}

/// At most one queued run behind the one in progress, for
/// [`SettlementOnBuy::hook`].
#[derive(Default)]
struct RunCoalescer(std::sync::atomic::AtomicBool);

impl RunCoalescer {
    /// A buy wants a run. `true`: spawn one; `false`: a run is already
    /// queued and hasn't started yet, so it covers this buy too.
    fn request(&self) -> bool {
        !self.0.swap(true, std::sync::atomic::Ordering::AcqRel)
    }

    /// The queued run got the state lock and starts its work.
    fn started(&self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Where outbound SWAP settlement stands, for [`SettlementOnBuy`].
#[derive(Debug, Clone, Copy)]
enum Settlement {
    /// Not configured: a buy re-runs the startup chequebook resolution.
    Off,
    /// Running on a chequebook antd manages (persisted, rediscovered or
    /// auto-deployed): a buy keeps its deposit topped up.
    Managed([u8; 20]),
    /// Running on an operator-supplied `--chequebook`: funding it is the
    /// operator's call.
    Manual,
}

impl Settlement {
    fn of(opt: &Opt, pushsync: Option<&ant_p2p::PushsyncSwapConfig>) -> Self {
        match pushsync {
            None => Self::Off,
            Some(_) if manual_chequebook(opt).is_some() => Self::Manual,
            Some(cfg) => Self::Managed(cfg.chequebook),
        }
    }
}

/// Outbound SWAP settlement after a gateway stamp buy, as `ant-ffi`
/// does. antd resolves its chequebook once at startup, and each
/// `POST /stamps` buy then does the following:
///
/// - **Settlement off** (e.g. the wallet was still unfunded at startup:
///   Freedom's first run): re-run the same startup resolution
///   (`resolve_chequebook`: manual flags; persisted, then rediscovered,
///   then auto-deploy under `--no-auto-chequebook`'s control) and switch
///   settlement on in the running node. That is only what the next
///   restart would have done, done now.
/// - **Settlement on an antd-managed chequebook**: top its deposit up
///   to the target, as `ant-ffi` does on every buy. A chequebook
///   deployed while the wallet held no xBZZ yet starts at zero; Freedom's
///   setup order (xDAI, light mode, then xBZZ) does exactly that. It
///   would otherwise stay empty until the next restart, and uploads
///   stall once peers stop extending credit.
/// - **Settlement on a `--chequebook`**: nothing; it's the operator's.
///
/// A chequebook set up here is also written to the gateway's chequebook
/// slot, so `/chequebook/*`, `/wallet` and `POST /chequebook/deposit`
/// see it without a restart.
///
/// The startup top-up of an adopted chequebook runs here too
/// ([`Self::top_up_managed`]), after the gateway's chain state is live,
/// so its transfer receipt doesn't hold `/stamps` and `/wallet` at 503.
struct SettlementOnBuy {
    opt: Opt,
    data_dir: PathBuf,
    signing_secret: [u8; SECP256K1_SECRET_LEN],
    eth: [u8; 20],
    commands: mpsc::Sender<ControlCommand>,
    /// Held for the whole resolution or top-up, so two quick buys can't
    /// both deploy (or both top up).
    state: tokio::sync::Mutex<Settlement>,
    /// Coalesces after-buy runs: at most one waits behind the one in
    /// progress (see [`Self::hook`]).
    pending: RunCoalescer,
    /// The gateway chain context's chequebook slot, once built.
    gateway_chequebook: std::sync::OnceLock<ant_gateway::ChequebookSlot>,
    /// Shared with the startup resolution.
    wallet: WalletCoord,
}

impl SettlementOnBuy {
    /// Record the startup outcome and the gateway's chequebook slot.
    /// Called once, before `POST /stamps` can fire the hook.
    ///
    /// `refused` is the chequebook the startup check disqualified
    /// ([`ResolvedChequebook::refused`]): the slot records it as refused,
    /// as [`Self::disable`] does for one disqualified later, so
    /// `/v0/storage/*` prices and buys the plan alone instead of swapping
    /// xDAI for a deposit no path will make.
    async fn arm(
        &self,
        state: Settlement,
        refused: Option<[u8; 20]>,
        chain: Option<&ant_gateway::ChainContext>,
    ) {
        *self.state.lock().await = state;
        if let Some(chain) = chain {
            let _ = self.gateway_chequebook.set(chain.chequebook.clone());
            let _ = self.wallet.tx_lock.set(chain.tx_lock.clone());
        }
        if let Some(chequebook) = refused {
            self.refuse_in_gateway(chequebook);
        }
    }

    /// Mark `chequebook` refused in the gateway's slot, if the slot still
    /// holds it.
    fn refuse_in_gateway(&self, chequebook: [u8; 20]) {
        if let Some(slot) = self.gateway_chequebook.get() {
            if slot.get() == Some(chequebook) {
                slot.refuse(chequebook);
            }
        }
    }

    /// Top up the deposit of the antd-managed chequebook settlement runs
    /// on, if any (the startup top-up; a buy does the same through
    /// [`Self::run`]).
    async fn top_up_managed(&self) {
        let mut state = self.state.lock().await;
        if let Settlement::Managed(chequebook) = *state {
            self.top_up_or_disable(&mut state, chequebook).await;
        }
    }

    async fn top_up_or_disable(&self, state: &mut Settlement, chequebook: [u8; 20]) {
        let rejected = top_up_adopted_chequebook(
            &self.opt,
            configured_rpc_url(&self.opt).as_deref(),
            self.signing_secret,
            &self.eth,
            chequebook,
            &self.data_dir.join("chequebook.json"),
            &self.wallet,
        )
        .await;
        if rejected && !self.opt.chequebook_allow_unverified {
            self.disable(chequebook).await;
            *state = Settlement::Off;
        }
    }

    /// The gateway hook: the work runs on its own task, so the buy
    /// response doesn't wait for it.
    ///
    /// A run can hold the state lock for a transfer receipt (up to a
    /// minute) or a log scan. Buys that land meanwhile don't each queue
    /// their own run: one run waits behind the current one and covers
    /// them all, since each run re-reads the chain from scratch.
    fn hook(self: &Arc<Self>) -> ant_gateway::BatchBoughtHook {
        let this = Arc::clone(self);
        Arc::new(move |_batch_id| {
            if !this.pending.request() {
                return;
            }
            let this = Arc::clone(&this);
            tokio::spawn(async move { this.run().await });
        })
    }

    /// Re-run the chequebook resolution if settlement is still off, as a
    /// stamp buy would (coalesced with one): the background confirmation
    /// of the wallet history may have changed what its "none" may lead to.
    async fn settle_if_off(&self) {
        let off = matches!(*self.state.lock().await, Settlement::Off);
        if off && self.pending.request() {
            self.run().await;
        }
    }

    async fn run(&self) {
        let mut state = self.state.lock().await;
        // From here on a new buy needs a new run: this one may already
        // have read the balances that buy changed.
        self.pending.started();
        match *state {
            Settlement::Manual => {}
            Settlement::Managed(chequebook) => {
                self.top_up_or_disable(&mut state, chequebook).await;
            }
            Settlement::Off => {
                if let Some(now) = self.enable().await {
                    *state = now;
                }
            }
        }
    }

    /// Switch settlement off for a chequebook the chain rejected after
    /// startup (the top-up's pre-transfer check said no), as the startup
    /// check would have: the node stops emitting cheques every peer
    /// drops, and the gateway stops reporting (and funding) it. The
    /// next buy re-runs the resolution, whose own check keeps it off.
    async fn disable(&self, chequebook: [u8; 20]) {
        let (ack_tx, ack_rx) = oneshot::channel();
        let cmd = ControlCommand::DisablePushsyncSwap {
            chequebook,
            ack: ack_tx,
        };
        if self.commands.send(cmd).await.is_ok() {
            match ack_rx.await {
                Ok(ControlAck::Ok { message }) => tracing::warn!(target: "antd", "{message}"),
                Ok(ControlAck::Error { message }) => {
                    tracing::warn!(target: "antd", "disable outbound SWAP settlement: {message}");
                }
                _ => {}
            }
        }
        stop_retrieval_funds_watch(chequebook);
        self.refuse_in_gateway(chequebook);
    }

    /// The gateway's refused-chequebook hook: `POST /v0/settlement/deposit`
    /// found the chain refusing `chequebook` and sent nothing.
    fn refused_hook(self: &Arc<Self>) -> ant_gateway::ChequebookRefusedHook {
        let this = Arc::clone(self);
        Arc::new(move |chequebook, refusal| {
            let this = Arc::clone(&this);
            Box::pin(async move { this.refused(chequebook, refusal).await })
        })
    }

    /// Whether a chain refusal of `chequebook` stands; if it does,
    /// treat it as the after-buy top-up does ([`Self::top_up_or_disable`]).
    ///
    /// A factory "not registered" for the chequebook antd deployed
    /// moments ago goes through the shared lag check first
    /// (`not_registered_may_be_lag`), which must not switch anything off.
    /// Otherwise, unless `--chequebook-allow-unverified`, settlement
    /// running on it is switched off ([`Self::disable`]); a chequebook
    /// settlement isn't running on is just no longer reported or funded
    /// by the gateway. Called by the route after it released the wallet
    /// tx lock, so taking the state lock here keeps the lock order.
    async fn refused(&self, chequebook: [u8; 20], refusal: ant_gateway::ChequebookRefusal) -> bool {
        if refusal == ant_gateway::ChequebookRefusal::NotRegistered {
            if let Some(rpc) = configured_rpc_url(&self.opt) {
                let lagging = ant_chain::chequebook_store::not_registered_may_be_lag(
                    &ant_chain::ChainClient::new(rpc),
                    &self.data_dir.join("chequebook.json"),
                    &chequebook,
                )
                .await;
                if lagging {
                    tracing::warn!(
                        target: "antd",
                        chequebook = %format!("0x{}", hex::encode(chequebook)),
                        "the RPC doesn't know our just-deployed chequebook yet; not depositing \
                         into it this time",
                    );
                    return false;
                }
            }
        }
        tracing::error!(
            target: "antd",
            chequebook = %format!("0x{}", hex::encode(chequebook)),
            ?refusal,
            "chequebook failed its on-chain checks right before a deposit top-up; nothing was \
             sent, and bee peers drop every cheque drawn on it",
        );
        if self.opt.chequebook_allow_unverified {
            return true;
        }
        let mut state = self.state.lock().await;
        match *state {
            Settlement::Managed(cb) if cb == chequebook => {
                self.disable(chequebook).await;
                *state = Settlement::Off;
            }
            _ => self.refuse_in_gateway(chequebook),
        }
        true
    }

    /// Re-run the startup resolution and, when it yields a chequebook,
    /// top up its deposit (antd-managed only) and switch settlement on
    /// in the running node. Returns the new state.
    async fn enable(&self) -> Option<Settlement> {
        let resolved = match resolve_chequebook(
            &self.opt,
            &self.data_dir,
            self.signing_secret,
            self.eth,
            true,
            true,
            &self.wallet,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(
                    target: "antd",
                    "could not set up outbound SWAP settlement at runtime: {e:#}",
                );
                return None;
            }
        };
        // A chequebook the check disqualified again: keep the gateway
        // from pricing in a deposit for it (as at startup).
        if let Some(chequebook) = resolved.refused() {
            self.refuse_in_gateway(chequebook);
        }
        // `resolve_chequebook` already logged why when there's none.
        let cfg = resolved.pushsync?;
        if let Settlement::Managed(chequebook) = Settlement::of(&self.opt, Some(&cfg)) {
            let rejected = top_up_adopted_chequebook(
                &self.opt,
                configured_rpc_url(&self.opt).as_deref(),
                self.signing_secret,
                &self.eth,
                chequebook,
                &self.data_dir.join("chequebook.json"),
                &self.wallet,
            )
            .await;
            if rejected && !self.opt.chequebook_allow_unverified {
                return None;
            }
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        let cmd = ControlCommand::EnablePushsyncSwap {
            chequebook: cfg.chequebook,
            swap_secret: cfg.swap_secret,
            chain_id: cfg.chain_id,
            outbound_ledger_path: cfg.outbound_ledger_path.to_string_lossy().into_owned(),
            ack: ack_tx,
        };
        self.commands.send(cmd).await.ok()?;
        match ack_rx.await {
            Ok(ControlAck::Ok { .. }) => {
                if let Some(slot) = self.gateway_chequebook.get() {
                    slot.set(cfg.chequebook);
                }
                tracing::info!(
                    target: "antd",
                    chequebook = %format!("0x{}", hex::encode(cfg.chequebook)),
                    "outbound SWAP settlement enabled at runtime — pushsync will emit cheques",
                );
                spawn_retrieval_funds_watch(&self.opt, cfg.chequebook, self.commands.clone());
                Some(Settlement::of(&self.opt, Some(&cfg)))
            }
            Ok(ControlAck::Error { message }) => {
                tracing::warn!(
                    target: "antd",
                    "enable outbound SWAP settlement: {message}",
                );
                None
            }
            _ => None,
        }
    }
}

/// Apply `--confirm-cheque-liability`: clear the lost-figures state of
/// each named chequebook in the data dir's outbound ledger (see
/// `ant_p2p::swap::confirm_cheque_liability`). Fails on a malformed
/// address or a marker it can't update, so a typo isn't mistaken for a
/// confirmation.
fn confirm_cheque_liabilities(data_dir: &Path, chequebooks: &[String]) -> Result<()> {
    let ledger = data_dir.join("pushsync_outbound.json");
    for raw in chequebooks {
        let mut chequebook = [0u8; 20];
        hex::decode_to_slice(raw.trim().trim_start_matches("0x"), &mut chequebook).with_context(
            || format!("--confirm-cheque-liability {raw:?}: not a 20-byte address"),
        )?;
        let cleared = ant_p2p::swap::confirm_cheque_liability(&ledger, chequebook)
            .with_context(|| format!("--confirm-cheque-liability {raw}"))?;
        if !cleared {
            tracing::info!(
                target: "antd",
                chequebook = %raw,
                "--confirm-cheque-liability: no lost cheque figures on record for this chequebook",
            );
        }
    }
    Ok(())
}

/// Keep the node's view of what `chequebook` can pay for downloads and
/// uploads current (issues #121, #127): run the shared
/// `ant_chain::chequebook_store::watch_retrieval_funds` (as `ant-ffi`
/// does), publishing each read into `ControlCommand::SetRetrievalFunds`.
/// Reads go to `--gnosis-rpc-url`, else the public logs RPC (as the
/// gateway's reads do). Without either nothing runs and downloads and
/// uploads stay on the free tier. It runs whatever `--swap-enable` says, so switching
/// SWAP on at runtime (`ControlCommand::SetSwapEnabled`) finds the funds
/// already known; the node applies the switch.
///
/// One watch per process: starting one for another chequebook stops the
/// previous one (else a disabled chequebook's watch would keep
/// overwriting the node's funds with its own, switching payments off
/// until the new one's next read), and a repeat for the same chequebook
/// keeps the running one.
fn spawn_retrieval_funds_watch(
    opt: &Opt,
    chequebook: [u8; 20],
    commands: mpsc::Sender<ControlCommand>,
) {
    let mut watch = RETRIEVAL_FUNDS_WATCH
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some((running, task)) = watch.as_ref() {
        if *running == chequebook && !task.is_finished() {
            return;
        }
    }
    if let Some((_, task)) = watch.take() {
        task.abort();
    }
    let Some(rpc) = configured_rpc_url(opt).or_else(|| resolve_logs_rpc(opt)) else {
        tracing::info!(
            target: "antd",
            "no Gnosis RPC to read the chequebook balance from; downloads and uploads stay on \
             the free tier",
        );
        return;
    };
    let task = tokio::spawn(ant_chain::chequebook_store::watch_retrieval_funds(
        ant_chain::ChainClient::new(rpc),
        chequebook,
        move |funds| publish_retrieval_funds(commands.clone(), chequebook, funds),
    ));
    *watch = Some((chequebook, task.abort_handle()));
}

/// The retrieval-funds watch [`spawn_retrieval_funds_watch`] runs, and
/// its chequebook.
static RETRIEVAL_FUNDS_WATCH: std::sync::Mutex<Option<([u8; 20], tokio::task::AbortHandle)>> =
    std::sync::Mutex::new(None);

/// Stop the retrieval-funds watch if it is `chequebook`'s: settlement
/// no longer runs on it.
fn stop_retrieval_funds_watch(chequebook: [u8; 20]) {
    let mut watch = RETRIEVAL_FUNDS_WATCH
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if watch
        .as_ref()
        .is_some_and(|(running, _)| *running == chequebook)
    {
        if let Some((_, task)) = watch.take() {
            task.abort();
        }
    }
}

/// Hand one [`ant_chain::chequebook_store::RetrievalFunds`] read to the
/// node. `false` once the node is gone, which ends the watch.
async fn publish_retrieval_funds(
    commands: mpsc::Sender<ControlCommand>,
    chequebook: [u8; 20],
    funds: ant_chain::chequebook_store::RetrievalFunds,
) -> bool {
    let (ack, ack_rx) = oneshot::channel();
    let sent = commands
        .send(ControlCommand::SetRetrievalFunds {
            chequebook,
            deposited_plur: funds.deposited_plur,
            exchange_rate_plur: funds.exchange_rate_plur,
            deduction_plur: funds.deduction_plur,
            ack,
        })
        .await;
    sent.is_ok() && ack_rx.await.is_ok()
}

/// Run the startup `factory.deployedContracts(chequebook)` check and,
/// unless it fails (and `--chequebook-allow-unverified` is unset),
/// build the pushsync swap config. Cheques drawn on a chequebook the
/// factory doesn't know about are silently dropped by bee's
/// `chequeStore.ReceiveCheque`, so emitting them just wastes bandwidth.
/// Without an RPC we can't check and build unconditionally, matching
/// the historical manual behaviour.
async fn verify_then_build_swap(
    chequebook: [u8; 20],
    swap_secret: [u8; SECP256K1_SECRET_LEN],
    rpc_url: Option<&str>,
    allow_unverified: bool,
    ledger_path: &Path,
    deployed_record: Option<&Path>,
) -> Option<ant_p2p::PushsyncSwapConfig> {
    if let Some(rpc) = rpc_url {
        let client = ant_chain::ChainClient::new(rpc);
        // Issuer-match check (Fix 4). bee accepts a cheque only when its
        // signer matches the chequebook's on-chain `issuer()`; a node
        // whose cheque-signing key differs emits cheques every peer
        // silently drops, leaving uploads on pseudosettle credit only.
        // Verify it before enabling outbound SWAP rather than discover
        // it as a settlement stall under load. Derived up front so the
        // `issuer()` read is skipped when there's nothing to compare.
        let swap_eoa = match SigningKey::from_bytes((&swap_secret).into()) {
            Ok(sk) => Some(ethereum_address_from_public_key(sk.verifying_key())),
            Err(e) => {
                tracing::warn!(
                    target: "antd",
                    error = %e,
                    "could not derive cheque-signing EOA from swap key; skipping issuer-match check",
                );
                None
            }
        };
        // Both reads come from the shared helper `ant-ffi` uses too; the
        // arms below report each check separately and apply the same
        // rule as `ChequebookChecks::verdict` ("no" disqualifies, a
        // failed read is skipped), plus `--chequebook-allow-unverified`.
        // `issuer()` is only read when its answer is reported: not
        // without a signing EOA, and not after a factory "no" that
        // already disables settlement (with the override on, both
        // checks are still reported).
        let issuer_read = match (swap_eoa, allow_unverified) {
            (None, _) => ant_chain::chequebook_store::IssuerRead::Never,
            (Some(_), true) => ant_chain::chequebook_store::IssuerRead::Always,
            (Some(_), false) => ant_chain::chequebook_store::IssuerRead::UnlessUnregistered,
        };
        let checks =
            ant_chain::chequebook_store::check_chequebook(&client, &chequebook, issuer_read).await;
        // A "not registered" for the chequebook antd itself deployed
        // moments ago (a restart right after the deploy) can be a
        // load-balanced RPC a few blocks behind; the shared lag check
        // (`ant-ffi` runs it too) tells the two apart.
        let lagging = !allow_unverified
            && matches!(checks.registered, Ok(false))
            && match deployed_record {
                Some(record) => {
                    ant_chain::chequebook_store::not_registered_may_be_lag(
                        &client,
                        record,
                        &chequebook,
                    )
                    .await
                }
                None => false,
            };
        match &checks.registered {
            Ok(true) => tracing::info!(
                target: "antd",
                chequebook = %format!("0x{}", hex::encode(chequebook)),
                "factory check passed — chequebook is registered with the Swarm chequebook factory",
            ),
            Ok(false) if lagging => tracing::warn!(
                target: "antd",
                chequebook = %format!("0x{}", hex::encode(chequebook)),
                "the RPC reports our just-deployed chequebook as unregistered, but it hasn't \
                 caught up with the deploy yet; using it",
            ),
            Ok(false) if allow_unverified => tracing::warn!(
                target: "antd",
                chequebook = %format!("0x{}", hex::encode(chequebook)),
                "chequebook is NOT registered with the Swarm chequebook factory, but --chequebook-allow-unverified was set; bee will reject cheques drawn on this chequebook",
            ),
            Ok(false) => {
                tracing::error!(
                    target: "antd",
                    chequebook = %format!("0x{}", hex::encode(chequebook)),
                    "chequebook is NOT registered with the Swarm chequebook factory; \
                     bee will silently reject every cheque we emit. \
                     Disabling outbound SWAP settlement. \
                     Run `antctl chequebook deploy` to deploy a new factory-registered chequebook, \
                     or pass --chequebook-allow-unverified to override (devnet only).",
                );
                return None;
            }
            Err(e) => tracing::warn!(
                target: "antd",
                chequebook = %format!("0x{}", hex::encode(chequebook)),
                error = %e,
                "factory.deployedContracts call failed; skipping startup factory check",
            ),
        }

        if let (Some(swap_eoa), Some(issuer)) = (swap_eoa, checks.issuer) {
            match issuer {
                Ok(issuer) if issuer == swap_eoa => tracing::info!(
                    target: "antd",
                    chequebook = %format!("0x{}", hex::encode(chequebook)),
                    issuer = %format!("0x{}", hex::encode(issuer)),
                    "issuer check passed — chequebook issuer() matches the cheque-signing key",
                ),
                Ok(issuer) if allow_unverified => tracing::warn!(
                    target: "antd",
                    chequebook = %format!("0x{}", hex::encode(chequebook)),
                    issuer = %format!("0x{}", hex::encode(issuer)),
                    swap_eoa = %format!("0x{}", hex::encode(swap_eoa)),
                    "chequebook issuer() does NOT match the cheque-signing key, but --chequebook-allow-unverified was set; bee peers will reject every cheque we emit",
                ),
                Ok(issuer) => {
                    tracing::error!(
                        target: "antd",
                        chequebook = %format!("0x{}", hex::encode(chequebook)),
                        issuer = %format!("0x{}", hex::encode(issuer)),
                        swap_eoa = %format!("0x{}", hex::encode(swap_eoa)),
                        "chequebook issuer() ({}) does not match the cheque-signing key ({}); \
                         bee peers silently reject every cheque drawn on this chequebook, so \
                         uploads would run on pseudosettle credit only. Disabling outbound SWAP \
                         settlement. Use a chequebook whose issuer() equals the swap key's EOA \
                         (deploy one with `antctl chequebook deploy`), or pass \
                         --chequebook-allow-unverified to override (devnet only).",
                        format!("0x{}", hex::encode(issuer)),
                        format!("0x{}", hex::encode(swap_eoa)),
                    );
                    return None;
                }
                Err(e) => tracing::warn!(
                    target: "antd",
                    chequebook = %format!("0x{}", hex::encode(chequebook)),
                    error = %e,
                    "chequebook.issuer() call failed; skipping issuer-match check",
                ),
            }
        }
    }
    // Placeholder `PeerEthMap`; `ant-node::run_node` overwrites the
    // field with the live one shared with the swarm loop before the
    // config reaches `run`.
    Some(ant_p2p::PushsyncSwapConfig::new(
        chequebook,
        swap_secret,
        ant_chain::tx::GNOSIS_CHAIN_ID,
        ledger_path.to_path_buf(),
        ant_p2p::PeerEthMap::new(),
    ))
}

/// Resolve the RPC endpoint used for the startup recovery log scans.
/// Defaults to the public Gnosis endpoint (`--gnosis-logs-rpc-url`);
/// an empty value disables on-chain recovery entirely.
fn resolve_logs_rpc(opt: &Opt) -> Option<String> {
    let s = opt.gnosis_logs_rpc_url.trim();
    if s.is_empty() {
        None
    } else {
        Some(s.to_string())
    }
}

/// `--gnosis-unverified-logs-rpc-url`, when set and not blank.
fn unverified_logs_rpc(opt: &Opt) -> Option<String> {
    opt.gnosis_unverified_logs_rpc_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// The client the wallet's transfer scan reads through: the logs RPC,
/// with the unverified source to fall back on for a wide span.
fn scan_client(logs_rpc: String, unverified: Option<String>) -> ant_chain::ChainClient {
    ant_chain::ChainClient::new(logs_rpc).with_unverified_logs(unverified)
}

fn strip_0x(s: &str) -> &str {
    s.strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .unwrap_or(s)
}

fn secp256k1_keypair_from_signing_secret(secret: &[u8; SECP256K1_SECRET_LEN]) -> Result<Keypair> {
    let mut sk_copy = *secret;
    let sk = identity::secp256k1::SecretKey::try_from_bytes(&mut sk_copy)
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    let kp = identity::secp256k1::Keypair::from(sk);
    Ok(Keypair::from(kp))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ant_chain::chequebook_store::ChequebookError;
    use std::sync::atomic::Ordering;

    /// Parse `args` the way `main` does and merge the config file.
    fn opt_from(args: &[&str]) -> Opt {
        let matches = Opt::command().try_get_matches_from(args).unwrap();
        let mut opt = Opt::from_arg_matches(&matches).unwrap();
        apply_config_file(&mut opt, &matches).unwrap();
        opt
    }

    /// RPC URLs can embed provider API keys, so `--help` must name their
    /// env vars without printing the values.
    #[test]
    fn rpc_url_env_values_are_hidden_in_help() {
        for id in ["gnosis_logs_rpc_url", "gnosis_unverified_logs_rpc_url"] {
            let cmd = Opt::command();
            let arg = cmd
                .get_arguments()
                .find(|a| a.get_id() == id)
                .unwrap_or_else(|| panic!("no arg {id}"));
            assert!(arg.get_env().is_some(), "{id} has no env");
            assert!(arg.is_hide_env_values_set(), "{id} shows its env value");
        }
        // Point the arg at a test-only env name so no parallel test that
        // parses `Opt` can see the value; `hide_env_values` stays as set.
        const ENV: &str = "ANT_TEST_288_UNVERIFIED_LOGS_RPC_URL";
        std::env::set_var(ENV, "https://rpc.example/v2/SECRETAPIKEY");
        let help = Opt::command()
            .mut_arg("gnosis_unverified_logs_rpc_url", |a| a.env(ENV))
            .render_long_help()
            .to_string();
        std::env::remove_var(ENV);
        assert!(help.contains(ENV), "{help}");
        assert!(!help.contains("SECRETAPIKEY"), "{help}");
    }

    /// Bee's `swap-enable` is honoured as the node's settlement switch
    /// (PR #126): on by default, off from the config file's key, and the
    /// `--swap-enable` flag wins over the file either way.
    #[test]
    fn swap_enable_comes_from_the_flag_then_the_config_file() {
        let dir = tempfile::tempdir().unwrap();
        let off = dir.path().join("off.yaml");
        std::fs::write(&off, "swap-enable: false\n").unwrap();
        let on = dir.path().join("on.yaml");
        std::fs::write(&on, "swap-enable: true\n").unwrap();
        let off = off.to_str().unwrap();
        let on = on.to_str().unwrap();

        assert!(opt_from(&["antd"]).swap_enable, "default on");
        assert!(!opt_from(&["antd", "--config", off]).swap_enable);
        assert!(opt_from(&["antd", "--config", on]).swap_enable);
        assert!(!opt_from(&["antd", "--swap-enable", "false"]).swap_enable);
        assert!(
            opt_from(&["antd", "--config", off, "--swap-enable", "true"]).swap_enable,
            "the flag wins over the file"
        );
        assert!(!opt_from(&["antd", "--config", on, "--swap-enable", "false"]).swap_enable);
    }

    /// Bee's `cache-capacity` (chunks × 4096) sizes the disk cache from
    /// the flag or the config file; `--disk-cache-max-gb` on the command
    /// line beats the file, and the two flags can't be combined.
    #[test]
    fn cache_capacity_comes_from_bee_spelling_flag_or_config() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("bee.yaml");
        std::fs::write(&cfg, "cache-capacity: \"262144\"\n").unwrap();
        let cfg = cfg.to_str().unwrap();
        const GIB: u64 = 1024 * 1024 * 1024;

        assert_eq!(
            disk_cache_max_bytes(&opt_from(&["antd"])),
            10 * GIB,
            "default"
        );
        assert_eq!(
            disk_cache_max_bytes(&opt_from(&["antd", "--config", cfg])),
            GIB,
            "262144 chunks x 4096"
        );
        assert_eq!(
            disk_cache_max_bytes(&opt_from(&["antd", "--cache-capacity", "131072"])),
            GIB / 2,
        );
        assert_eq!(
            disk_cache_max_bytes(&opt_from(&[
                "antd",
                "--config",
                cfg,
                "--cache-capacity",
                "131072"
            ])),
            GIB / 2,
            "the flag wins over the file"
        );
        assert_eq!(
            disk_cache_max_bytes(&opt_from(&[
                "antd",
                "--config",
                cfg,
                "--disk-cache-max-gb",
                "3"
            ])),
            3 * GIB,
            "--disk-cache-max-gb wins over the file"
        );
        assert!(Opt::command()
            .try_get_matches_from(["antd", "--cache-capacity", "1", "--disk-cache-max-gb", "1"])
            .is_err());
    }

    /// `--confirm-cheque-liability` clears exactly the named chequebook's
    /// lost-ledger state and refuses a malformed address.
    #[test]
    fn confirm_cheque_liability_flag_clears_only_the_named_chequebook() {
        let dir = tempfile::tempdir().unwrap();
        let ledger = dir.path().join("pushsync_outbound.json");
        std::fs::write(&ledger, b"{ not json").unwrap();
        let a = ant_p2p::swap::OutboundLedger::open(Some(ledger.clone()), [0xaa; 20]);
        let b = ant_p2p::swap::OutboundLedger::open(Some(ledger), [0xbb; 20]);
        assert!(a.lost_figures().is_some() && b.lost_figures().is_some());

        assert!(confirm_cheque_liabilities(dir.path(), &["0xaabb".into()]).is_err());
        assert!(
            a.lost_figures().is_some(),
            "a malformed address confirms nothing"
        );
        confirm_cheque_liabilities(dir.path(), &[format!("0x{}", hex::encode([0xaa; 20]))])
            .unwrap();
        assert!(a.lost_figures().is_none());
        assert!(b.lost_figures().is_some());
    }

    fn coord_after_none_scan() -> WalletCoord {
        let coord = WalletCoord::default();
        coord.no_owned_chequebook.store(true, Ordering::Relaxed);
        coord
    }

    /// R2-F1: a deploy that failed after it may have broadcast must
    /// re-enable the rediscovery scan, or the next resolution deploys a
    /// second chequebook next to the orphaned first one.
    #[test]
    fn failed_deploy_that_may_have_broadcast_rearms_the_scan() {
        for err in [
            ChequebookError::Chain("factory.deploySimpleSwap: receipt timeout".into()),
            ChequebookError::NoDeployLog("ab".into()),
            ChequebookError::Write("chequebook.json".into(), std::io::Error::other("disk full")),
        ] {
            let coord = coord_after_none_scan();
            coord.note_deploy_attempt(&Err(err));
            assert!(!coord.no_owned_chequebook.load(Ordering::Relaxed));
        }
        let coord = coord_after_none_scan();
        coord.note_deploy_attempt(&Ok([1u8; 20]));
        assert!(!coord.no_owned_chequebook.load(Ordering::Relaxed));
    }

    /// The gas pre-check fails before any transaction, so the "none"
    /// answer still holds and buys keep skipping the log scan.
    #[test]
    fn insufficient_gas_keeps_the_none_answer() {
        let coord = coord_after_none_scan();
        coord.note_deploy_attempt(&Err(ChequebookError::InsufficientGas {
            wallet: String::new(),
            have: "0".into(),
            need: "1".into(),
        }));
        assert!(coord.no_owned_chequebook.load(Ordering::Relaxed));
    }

    /// R2-M2: buys during a run queue exactly one follow-up.
    #[test]
    fn run_coalescer_queues_one_follow_up() {
        let c = RunCoalescer::default();
        assert!(c.request(), "first buy spawns a run");
        assert!(!c.request(), "a buy before it starts is covered by it");
        c.started();
        assert!(c.request(), "a buy during the run queues one follow-up");
        assert!(!c.request());
        assert!(!c.request());
        c.started();
        assert!(c.request());
    }

    fn settlement_for_test(
        rpc: Option<&str>,
        data_dir: PathBuf,
    ) -> (Arc<SettlementOnBuy>, mpsc::Receiver<ControlCommand>) {
        let mut opt = Opt::parse_from(["antd"]);
        opt.gnosis_rpc_url = rpc.map(str::to_string);
        let (commands, rx) = mpsc::channel(4);
        let this = Arc::new(SettlementOnBuy {
            opt,
            data_dir,
            signing_secret: [0x42; SECP256K1_SECRET_LEN],
            eth: [0xe0; 20],
            commands,
            state: tokio::sync::Mutex::new(Settlement::Off),
            pending: RunCoalescer::default(),
            gateway_chequebook: std::sync::OnceLock::new(),
            wallet: WalletCoord::default(),
        });
        (this, rx)
    }

    /// At startup with a write RPC, the chequebook resolution leaves the
    /// rediscovery scan and the auto-deploy to the background run, so
    /// `chainReady` doesn't wait on them (#118): with no chequebook on
    /// disk it answers "none yet" without touching the chain. Both RPCs
    /// are unroutable, so any scan or deploy would fail this test rather
    /// than hang it.
    #[tokio::test]
    async fn startup_resolution_leaves_the_scan_to_the_background() {
        let dir = std::env::temp_dir().join(format!("antd-no-scan-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut opt = Opt::parse_from(["antd"]);
        opt.gnosis_rpc_url = Some("http://127.0.0.1:1".into());
        opt.gnosis_logs_rpc_url = "http://127.0.0.1:1".into();
        let wallet = WalletCoord::default();

        let resolved = resolve_chequebook(
            &opt,
            &dir,
            [0x42; SECP256K1_SECRET_LEN],
            [0xe0; 20],
            true,
            false,
            &wallet,
        )
        .await
        .unwrap();
        assert!(resolved.address.is_none() && resolved.pushsync.is_none());
        assert!(
            !wallet
                .no_owned_chequebook
                .load(std::sync::atomic::Ordering::Relaxed),
            "no scan ran, so nothing may be recorded as \"no chequebook\""
        );
        assert!(!dir.join("chequebook.json").exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    /// `POST /v0/settlement/deposit` found the chain refusing the managed
    /// chequebook: settlement is switched off for it and the gateway
    /// stops pricing and funding a deposit for it, as the after-buy
    /// top-up's refusal does.
    #[tokio::test]
    async fn a_refused_deposit_switches_managed_settlement_off() {
        const CB: [u8; 20] = [0xcb; 20];
        let dir = std::env::temp_dir().join(format!("antd-refused-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (this, mut node) = settlement_for_test(None, dir.clone());
        *this.state.lock().await = Settlement::Managed(CB);
        let slot = ant_gateway::ChequebookSlot::new(Some(CB));
        let _ = this.gateway_chequebook.set(slot.clone());

        let acker = tokio::spawn(async move {
            match node.recv().await {
                Some(ControlCommand::DisablePushsyncSwap { chequebook, ack }) => {
                    let _ = ack.send(ControlAck::Ok {
                        message: "off".into(),
                    });
                    chequebook
                }
                _ => panic!("expected DisablePushsyncSwap"),
            }
        });
        let hook = this.refused_hook();
        assert!(hook(CB, ant_gateway::ChequebookRefusal::NotRegistered).await);
        assert_eq!(acker.await.unwrap(), CB);
        assert!(matches!(*this.state.lock().await, Settlement::Off));
        assert_eq!(slot.get(), None);
        assert_eq!(slot.refused(), Some(CB));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// A factory "not registered" for the chequebook antd deployed
    /// moments ago (the record carries its deploy tx) whose receipt the
    /// RPC can't show yet may be lag: nothing is switched off.
    #[tokio::test]
    async fn a_refusal_that_may_be_lag_switches_nothing_off() {
        const CB: [u8; 20] = [0xcc; 20];
        let dir = std::env::temp_dir().join(format!("antd-refused-lag-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        ant_chain::chequebook_store::persist_chequebook(
            &dir.join("chequebook.json"),
            &ant_chain::chequebook_store::ChequebookFile {
                chequebook: format!("0x{}", hex::encode(CB)),
                issuer: format!("0x{}", hex::encode([0xe0u8; 20])),
                salt: String::new(),
                deploy_tx: format!("0x{}", hex::encode([0x77u8; 32])),
            },
        )
        .unwrap();
        // Unroutable: the receipt can't be read, which is not a "no".
        let (this, mut node) = settlement_for_test(Some("http://127.0.0.1:1"), dir.clone());
        *this.state.lock().await = Settlement::Managed(CB);
        let slot = ant_gateway::ChequebookSlot::new(Some(CB));
        let _ = this.gateway_chequebook.set(slot.clone());

        let hook = this.refused_hook();
        assert!(!hook(CB, ant_gateway::ChequebookRefusal::NotRegistered).await);
        assert!(node.try_recv().is_err(), "no command sent to the node");
        assert!(matches!(*this.state.lock().await, Settlement::Managed(c) if c == CB));
        assert_eq!(slot.get(), Some(CB));
        std::fs::remove_dir_all(&dir).ok();
    }

    /// R1-M3: a chequebook the startup check disqualified is recorded as
    /// refused in the gateway slot, so `/v0/storage/buy` stops pricing in
    /// (and swapping for) a deposit that no path would make.
    #[tokio::test]
    async fn a_startup_disqualified_chequebook_is_refused_in_the_gateway() {
        const CB: [u8; 20] = [0xcd; 20];
        let disqualified = ResolvedChequebook {
            address: Some(CB),
            pushsync: None,
        };
        assert_eq!(disqualified.refused(), Some(CB));
        let none = ResolvedChequebook {
            address: None,
            pushsync: None,
        };
        assert_eq!(none.refused(), None);

        let dir = std::env::temp_dir().join(format!("antd-startup-refused-{}", std::process::id()));
        let (this, _node) = settlement_for_test(None, dir);
        let slot = ant_gateway::ChequebookSlot::new(Some(CB));
        let _ = this.gateway_chequebook.set(slot.clone());
        this.arm(Settlement::Off, disqualified.refused(), None)
            .await;
        assert_eq!(slot.get(), None);
        assert_eq!(slot.refused(), Some(CB));
    }
}

#[cfg(test)]
mod allowed_hosts_tests {
    use super::validate_allowed_hosts;

    #[test]
    fn accepts_hosts_and_star_rejects_urls() {
        let ok: Vec<String> = ["*", "vibing.at", "node.lan:1633", "[fd00::1]:1633", ""]
            .map(String::from)
            .to_vec();
        assert!(validate_allowed_hosts(&ok).is_ok());
        for bad in ["https://vibing.at", "vibing.at/ant", "*.vibing.at"] {
            let err = validate_allowed_hosts(&[bad.to_string()]).unwrap_err();
            assert!(err.to_string().contains("allowed-hosts"), "{bad}: {err}");
        }
    }
}

#[cfg(test)]
mod bee_recovery_tests {
    use super::*;

    fn batch(id: u8) -> ant_chain::discover::DiscoveredBatch {
        ant_chain::discover::DiscoveredBatch {
            batch_id: [id; 32],
            depth: 6,
            bucket_depth: 2,
            immutable: true,
            remaining_balance: 1,
        }
    }

    /// A `stamperstore` that is there but can't be read must not turn
    /// into a fresh issuer at 0 (which would reissue slots bee already
    /// used): the batch is refused and no counter file is created. With
    /// no store at all, the fresh issuer is the right answer.
    #[test]
    fn unreadable_stamperstore_refuses_instead_of_zeroing() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        // Not a LevelDB (no CURRENT/MANIFEST): opening the copy fails.
        let store = data_dir.join("stamperstore");
        std::fs::create_dir(&store).unwrap();
        std::fs::write(store.join("000001.log"), b"not a leveldb").unwrap();
        let b = batch(0x51);
        let bin = data_dir
            .join("postage")
            .join(format!("{}.bin", hex::encode(b.batch_id)));
        let mut bee = BeeCounters::new(data_dir);
        let err = open_recovered_issuer(&mut bee, &bin, &b).unwrap_err();
        assert!(
            err.to_string().contains("not starting the issuer at 0"),
            "{err}"
        );
        assert!(!bin.exists(), "a zeroed counter file was written");
        assert!(open_rediscovered(vec![b.clone()], data_dir).is_empty());
        assert!(!bin.exists());
        // Only bee's store is left in the data dir: no private copy.
        let left: Vec<_> = std::fs::read_dir(data_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left, vec![std::ffi::OsString::from("stamperstore")]);

        // Moved aside: nothing to recover, so a fresh issuer at 0.
        std::fs::rename(&store, data_dir.join("stamperstore.bad")).unwrap();
        let found = open_rediscovered(vec![b], data_dir);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].1.issued_count(), 0);
        assert!(bin.exists());
    }

    /// A stamperstore copy a killed run left in the data dir is gone after
    /// the startup sweep; the node's own files stay.
    #[tokio::test]
    async fn startup_sweeps_stamperstore_copies_left_by_a_killed_run() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        let leaked = data_dir.join(".ant-bee-stamperstore-copy-4242-1-0");
        std::fs::create_dir(&leaked).unwrap();
        std::fs::write(leaked.join("000005.ldb"), vec![0u8; 4096]).unwrap();
        std::fs::create_dir(data_dir.join("stamperstore")).unwrap();
        std::fs::create_dir(data_dir.join("postage")).unwrap();
        remove_stale_bee_copies(data_dir).await;
        assert!(!leaked.exists());
        assert!(data_dir.join("stamperstore").exists());
        assert!(data_dir.join("postage").exists());
    }
}

#[cfg(test)]
mod cors_origin_tests {
    use super::validate_cors_origins;

    #[test]
    fn accepts_bee_forms_and_wildcards() {
        let ok: Vec<String> = ["*", "null", "https://app.example", "https://*.bzz.example"]
            .map(String::from)
            .to_vec();
        assert!(validate_cors_origins(&ok).is_ok());
    }

    #[test]
    fn rejects_malformed_wildcards() {
        for bad in ["*.bzz.example", "https://*.com", "https://a.*.example"] {
            let err = validate_cors_origins(&[bad.to_string()]).unwrap_err();
            assert!(
                err.to_string().contains("cors-allowed-origins"),
                "{bad}: {err}"
            );
        }
    }
}

#[cfg(test)]
mod identity_tests {
    use super::*;

    /// A known, valid secp256k1 secret for the key-file tests.
    const TEST_KEY_HEX: &str = "4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";

    fn test_key() -> [u8; SECP256K1_SECRET_LEN] {
        let mut k = [0u8; SECP256K1_SECRET_LEN];
        hex::decode_to_slice(TEST_KEY_HEX, &mut k).unwrap();
        k
    }

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    /// Issue #265: on a fresh data dir an existing `--key-file` is the
    /// node's key, and the file is left byte-identical (accepting a `0x`
    /// prefix and a trailing newline). A second start keeps the same key.
    #[test]
    fn existing_key_file_is_loaded_and_left_untouched() {
        for contents in [
            TEST_KEY_HEX.to_string(),
            format!("0x{TEST_KEY_HEX}\n"),
            format!("{TEST_KEY_HEX}  \r\n"),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let id_path = dir.path().join("identity.json");
            let key_path = dir.path().join("key.hex");
            std::fs::write(&key_path, &contents).unwrap();

            let (secret, nonce, _) = load_or_create_identity(&id_path, &key_path, true).unwrap();
            assert_eq!(secret, test_key(), "{contents:?}");
            assert_eq!(std::fs::read_to_string(&key_path).unwrap(), contents);
            #[cfg(unix)]
            assert_eq!(mode_of(&id_path), 0o600);

            let (again, nonce_again, _) =
                load_or_create_identity(&id_path, &key_path, true).unwrap();
            assert_eq!(again, test_key());
            assert_eq!(nonce_again, nonce);
            assert_eq!(std::fs::read_to_string(&key_path).unwrap(), contents);
        }
    }

    /// A key file that isn't one 64-hex secret is an error, not a reason to
    /// fall back to a random key, and it is not rewritten.
    #[test]
    fn malformed_key_file_is_refused_and_untouched() {
        let order = "fffffffffffffffffffffffffffffffebaaedce6af48a03bbfd25e8cd0364141";
        for contents in [
            String::new(),
            "not a key".to_string(),
            TEST_KEY_HEX[..62].to_string(),
            format!("{TEST_KEY_HEX}00"),
            format!(" {TEST_KEY_HEX}"),
            format!("{TEST_KEY_HEX}\nextra"),
            "0".repeat(64),
            order.to_string(),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let id_path = dir.path().join("identity.json");
            let key_path = dir.path().join("key.hex");
            std::fs::write(&key_path, &contents).unwrap();
            let err = load_or_create_identity(&id_path, &key_path, true).unwrap_err();
            assert!(err.to_string().contains("key file"), "{contents:?}: {err}");
            assert!(!id_path.exists(), "{contents:?}");
            assert_eq!(std::fs::read_to_string(&key_path).unwrap(), contents);
        }
    }

    /// A missing key file is created with the generated key, owner-only,
    /// and agrees with `identity.json` on the next start.
    #[test]
    fn missing_key_file_is_created_owner_only() {
        let dir = tempfile::tempdir().unwrap();
        let id_path = dir.path().join("identity.json");
        let key_path = dir.path().join("signing.key");
        let (secret, _, _) = load_or_create_identity(&id_path, &key_path, true).unwrap();
        assert_eq!(
            std::fs::read_to_string(&key_path).unwrap(),
            hex::encode(secret)
        );
        #[cfg(unix)]
        {
            assert_eq!(mode_of(&key_path), 0o600);
            assert_eq!(mode_of(&id_path), 0o600);
        }
        let (again, _, _) = load_or_create_identity(&id_path, &key_path, true).unwrap();
        assert_eq!(again, secret);
    }

    /// `identity.json` and an existing key file holding different keys:
    /// refuse to start, naming both addresses, and touch neither file.
    #[test]
    fn key_file_mismatching_identity_json_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let id_path = dir.path().join("identity.json");
        let other_key = dir.path().join("other.key");
        let (id_secret, _, _) = load_or_create_identity(&id_path, &other_key, true).unwrap();
        let id_before = std::fs::read(&id_path).unwrap();

        let key_path = dir.path().join("key.hex");
        std::fs::write(&key_path, TEST_KEY_HEX).unwrap();
        let err = load_or_create_identity(&id_path, &key_path, true)
            .unwrap_err()
            .to_string();
        assert!(err.contains(&eth_address_hex(&test_key())), "{err}");
        assert!(err.contains(&eth_address_hex(&id_secret)), "{err}");
        assert_eq!(std::fs::read_to_string(&key_path).unwrap(), TEST_KEY_HEX);
        assert_eq!(std::fs::read(&id_path).unwrap(), id_before);

        // The matching key file is accepted.
        std::fs::write(&key_path, hex::encode(id_secret)).unwrap();
        let (secret, _, _) = load_or_create_identity(&id_path, &key_path, true).unwrap();
        assert_eq!(secret, id_secret);
    }

    /// `--key-file=~/key.hex` reaches antd unexpanded (no shell, systemd,
    /// bash's `=` form) and must resolve under the home dir, like
    /// `--data-dir`, not as a relative `./~/key.hex`.
    #[test]
    fn key_file_path_expands_tilde() {
        let data_dir = Path::new("/data");
        let home = dirs::home_dir().expect("home dir");
        assert_eq!(
            key_file_path(data_dir, Some(Path::new("~/key.hex"))),
            home.join("key.hex")
        );
        assert_eq!(
            key_file_path(data_dir, Some(Path::new("/k/key.hex"))),
            PathBuf::from("/k/key.hex")
        );
        assert_eq!(key_file_path(data_dir, None), data_dir.join("signing.key"));
    }

    /// Several fresh data dirs started at once on one not-yet-existing
    /// key file: whoever creates it first wins, and every other node
    /// adopts that key instead of running on its own random one (which
    /// would then be refused as a mismatch on its next restart). No
    /// node may ever read a half-written key file.
    #[test]
    fn concurrent_creators_of_one_key_file_agree() {
        const NODES: usize = 8;
        for round in 0..25 {
            let dir = tempfile::tempdir().unwrap();
            let key_path = Arc::new(dir.path().join("shared.key"));
            let barrier = Arc::new(std::sync::Barrier::new(NODES));
            let handles: Vec<_> = (0..NODES)
                .map(|i| {
                    let node_dir = dir.path().join(format!("node{i}"));
                    std::fs::create_dir(&node_dir).unwrap();
                    let key_path = Arc::clone(&key_path);
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        let id_path = node_dir.join("identity.json");
                        barrier.wait();
                        load_or_create_identity(&id_path, &key_path, true)
                            .map(|(secret, _, _)| (id_path, secret))
                    })
                })
                .collect();
            let results: Vec<_> = handles
                .into_iter()
                .map(|h| h.join().unwrap().unwrap())
                .collect();
            let file_key = read_key_file(&key_path).unwrap().unwrap();
            for (id_path, secret) in results {
                assert_eq!(secret, file_key, "round {round}");
                // ...and so is each restart: identity.json agrees with the file.
                let (again, _, _) = load_or_create_identity(&id_path, &key_path, true).unwrap();
                assert_eq!(again, file_key, "round {round}");
            }
            #[cfg(unix)]
            assert_eq!(mode_of(&key_path), 0o600);
            let leftovers: Vec<_> = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|e| e.unwrap().file_name())
                .filter(|n| n.to_string_lossy().contains(".tmp-"))
                .collect();
            assert!(leftovers.is_empty(), "{leftovers:?}");
        }
    }

    /// R2-M1: a `--key-file` that is a dangling symlink
    /// (`key.hex -> secrets/key.hex`, target absent) on a fresh data dir
    /// gets the generated key written at the link's target, as a plain
    /// write through the link would, instead of failing as "appeared and
    /// vanished". The link itself stays a link, and a second data dir on
    /// the same link adopts the key. Chained and absolute links resolve
    /// the same way.
    #[cfg(unix)]
    #[test]
    fn dangling_symlink_key_file_is_created_at_its_target() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("secrets")).unwrap();
        let target = dir.path().join("secrets/key.hex");
        let link = dir.path().join("key.hex");
        std::os::unix::fs::symlink("secrets/key.hex", &link).unwrap();
        let chained = dir.path().join("chained.hex");
        std::os::unix::fs::symlink(&link, &chained).unwrap();

        let id1 = dir.path().join("identity1.json");
        let (secret, _, _) = load_or_create_identity(&id1, &chained, true).unwrap();
        assert_eq!(
            std::fs::read_to_string(&target).unwrap(),
            hex::encode(secret)
        );
        assert_eq!(mode_of(&target), 0o600);
        assert!(std::fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(std::fs::symlink_metadata(&chained)
            .unwrap()
            .file_type()
            .is_symlink());
        let leftovers: Vec<_> = std::fs::read_dir(dir.path().join("secrets"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .filter(|n| n.to_string_lossy().contains(".tmp-"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");

        let id2 = dir.path().join("identity2.json");
        let (again, _, _) = load_or_create_identity(&id2, &link, true).unwrap();
        assert_eq!(again, secret);
    }

    /// R2-M3: on a filesystem without hard links the key file is created
    /// with a plain `create_new` + write, so a node that loses the race
    /// can briefly see it empty. It must wait for the winner's key, not
    /// fail on the empty file.
    #[test]
    fn losing_creator_waits_for_a_partly_written_key_file() {
        let dir = tempfile::tempdir().unwrap();
        let key_path = dir.path().join("shared.key");
        // The winner has created the file but not written it yet.
        std::fs::File::create(&key_path).unwrap();
        let writer = {
            let key_path = key_path.clone();
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(300));
                std::fs::write(&key_path, TEST_KEY_HEX).unwrap();
            })
        };
        let lost = |_: &Path, _: &[u8]| -> std::io::Result<()> {
            Err(std::io::ErrorKind::AlreadyExists.into())
        };
        let k = create_or_adopt_key_file(&key_path, lost).unwrap();
        writer.join().unwrap();
        assert_eq!(k, test_key());

        // Still malformed past the settle window: an error, not a key.
        std::fs::write(&key_path, "not a key").unwrap();
        let err = create_or_adopt_key_file(&key_path, lost).unwrap_err();
        assert!(err.to_string().contains("key file"), "{err}");
    }

    /// R2-M3: the race of `concurrent_creators_of_one_key_file_agree`,
    /// with hard links unavailable so every creator takes the non-atomic
    /// fallback. Every node still ends on the file's key.
    #[test]
    fn concurrent_creators_agree_without_hard_links() {
        const NODES: usize = 8;
        let no_links = |path: &Path, contents: &[u8]| {
            publish_secret_file_with(path, contents, |_, _| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "no hard links here",
                ))
            })
        };
        for round in 0..25 {
            let dir = tempfile::tempdir().unwrap();
            let key_path = Arc::new(dir.path().join("shared.key"));
            let barrier = Arc::new(std::sync::Barrier::new(NODES));
            let handles: Vec<_> = (0..NODES)
                .map(|_| {
                    let key_path = Arc::clone(&key_path);
                    let barrier = Arc::clone(&barrier);
                    std::thread::spawn(move || {
                        barrier.wait();
                        create_or_adopt_key_file(&key_path, no_links)
                    })
                })
                .collect();
            let results: Vec<_> = handles
                .into_iter()
                .map(|h| h.join().unwrap().unwrap())
                .collect();
            let file_key = read_key_file(&key_path).unwrap().unwrap();
            for secret in results {
                assert_eq!(secret, file_key, "round {round}");
            }
        }
    }

    /// Data dirs from before this change hold a world-readable
    /// identity.json and signing.key. Loading tightens both to owner-only
    /// (keeping the owner bits), but leaves an operator's own
    /// `--key-file` alone.
    #[cfg(unix)]
    #[test]
    fn loose_existing_key_files_are_tightened() {
        use std::os::unix::fs::PermissionsExt;
        let chmod = |p: &Path, m: u32| {
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(m)).unwrap();
        };
        let dir = tempfile::tempdir().unwrap();
        let id_path = dir.path().join("identity.json");
        let key_path = dir.path().join("signing.key");
        let (secret, _, _) = load_or_create_identity(&id_path, &key_path, false).unwrap();

        chmod(&id_path, 0o644);
        chmod(&key_path, 0o644);
        let (again, _, _) = load_or_create_identity(&id_path, &key_path, false).unwrap();
        assert_eq!(again, secret);
        assert_eq!(mode_of(&id_path), 0o600);
        assert_eq!(mode_of(&key_path), 0o600);

        // A stricter mode is kept as is, not loosened to 0600.
        chmod(&id_path, 0o400);
        load_or_create_identity(&id_path, &key_path, false).unwrap();
        assert_eq!(mode_of(&id_path), 0o400);
        chmod(&id_path, 0o600);

        // An explicit --key-file: identity.json is still tightened, the
        // operator's file only warned about.
        chmod(&id_path, 0o644);
        chmod(&key_path, 0o644);
        load_or_create_identity(&id_path, &key_path, true).unwrap();
        assert_eq!(mode_of(&id_path), 0o600);
        assert_eq!(mode_of(&key_path), 0o644);
    }

    /// Older antd wrote signing.key best-effort after identity.json, so a
    /// full disk could leave it empty or cut short. Such a strict prefix
    /// of identity.json's key is ignored (and left alone); anything else
    /// that isn't a key is still refused.
    #[test]
    fn truncated_key_file_copy_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let id_path = dir.path().join("identity.json");
        let key_path = dir.path().join("signing.key");
        let (secret, _, _) = load_or_create_identity(&id_path, &key_path, false).unwrap();
        let full = hex::encode(secret);
        for cut in [0, 1, 10, 63] {
            std::fs::write(&key_path, &full[..cut]).unwrap();
            let (again, _, _) = load_or_create_identity(&id_path, &key_path, false).unwrap();
            assert_eq!(again, secret, "cut at {cut}");
            assert_eq!(std::fs::read_to_string(&key_path).unwrap(), &full[..cut]);
        }
        // Not a prefix of identity.json's key: a real problem, refused.
        let other = if full.starts_with('0') { "1" } else { "0" };
        std::fs::write(&key_path, other).unwrap();
        let err = load_or_create_identity(&id_path, &key_path, false).unwrap_err();
        assert!(err.to_string().contains("key file"), "{err}");
        // On a fresh data dir a truncated file can't be told apart from
        // a bad one, so it is refused there too.
        std::fs::remove_file(&id_path).unwrap();
        std::fs::write(&key_path, &full[..10]).unwrap();
        assert!(load_or_create_identity(&id_path, &key_path, false).is_err());
        assert!(!id_path.exists());
    }

    /// A key stored as 32 raw bytes (one reading of the old "32 raw bytes
    /// hex" help) gets the format error with a hint, not a bare UTF-8
    /// read error.
    #[test]
    fn raw_binary_key_file_gets_a_format_hint() {
        let dir = tempfile::tempdir().unwrap();
        let id_path = dir.path().join("identity.json");
        let key_path = dir.path().join("raw.bin");
        std::fs::write(&key_path, test_key()).unwrap();
        let err = load_or_create_identity(&id_path, &key_path, true)
            .unwrap_err()
            .to_string();
        assert!(err.contains("64 hex characters"), "{err}");
        assert!(err.contains("raw binary"), "{err}");
        assert!(!id_path.exists());
        assert_eq!(std::fs::read(&key_path).unwrap(), test_key());
    }

    /// With a bee keystore in the data dir, the keystore is the node's
    /// key. An explicit `--key-file` naming a different key is refused,
    /// a matching one accepted, a missing one not created, and a stale
    /// default `signing.key` ignored. Drives `load_node_identity`, the
    /// function `main` calls.
    #[test]
    fn keystore_mode_checks_only_an_explicit_key_file() {
        use keystore::tests::{EXPECTED_KEY, PBKDF2_KEYSTORE};
        let mut keystore_key = [0u8; SECP256K1_SECRET_LEN];
        hex::decode_to_slice(EXPECTED_KEY, &mut keystore_key).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        std::fs::create_dir(data_dir.join("keys")).unwrap();
        std::fs::write(data_dir.join("keys").join("swarm.key"), PBKDF2_KEYSTORE).unwrap();
        let load = |key_file: Option<&Path>| {
            load_node_identity(data_dir, key_file, Some("testpassword")).map(|(k, _, _)| k)
        };

        // Mismatching explicit key file: refused, naming both addresses.
        let other = data_dir.join("other.hex");
        std::fs::write(&other, TEST_KEY_HEX).unwrap();
        let err = load(Some(&other)).unwrap_err().to_string();
        assert!(err.contains(&eth_address_hex(&test_key())), "{err}");
        assert!(err.contains(&eth_address_hex(&keystore_key)), "{err}");

        // Malformed explicit key file: refused.
        let bad = data_dir.join("bad.hex");
        std::fs::write(&bad, "nope").unwrap();
        assert!(load(Some(&bad)).is_err());

        // Matching explicit key file: accepted.
        let matching = data_dir.join("match.hex");
        std::fs::write(&matching, format!("0x{EXPECTED_KEY}\n")).unwrap();
        assert_eq!(load(Some(&matching)).unwrap(), keystore_key);

        // Missing explicit key file: not created.
        let missing = data_dir.join("missing.hex");
        assert_eq!(load(Some(&missing)).unwrap(), keystore_key);
        assert!(!missing.exists());

        // Stale default signing.key, no --key-file: ignored as before.
        std::fs::write(data_dir.join("signing.key"), TEST_KEY_HEX).unwrap();
        assert_eq!(load(None).unwrap(), keystore_key);
        assert!(!data_dir.join("identity.json").exists());
    }
}
