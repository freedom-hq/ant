//! Chain-backed read endpoints: `/wallet`, `/chequebook/*`, `/status`,
//! `/chainstate` (PLAN.md J.5 A2/A3/D1/D2).
//!
//! These need live Gnosis state (balances, block height, postage price)
//! that the node loop doesn't hold, so rather than route them through
//! the control channel they read directly from a [`ChainReader`] the
//! daemon installs on the [`GatewayHandle`]. The trait keeps
//! `ant-gateway` free of an `ant-chain` / `reqwest` dependency and lets
//! the integration tests drive every branch with a deterministic fake.
//!
//! When no chain context is configured (read-only / no RPC) the
//! balances degrade to the bee zero-stub shape and the chain-state
//! endpoints fall to `501` — exactly the behaviour bee shows on a node
//! without a configured backend, so bee-js UIs stay happy.

use std::time::Duration;

use async_trait::async_trait;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::Serialize;
use tokio::sync::oneshot;

use ant_control::{ControlAck, ControlCommand};

use crate::error::json_error;
use crate::handle::GatewayHandle;

/// Collision-bucket depth baked into every `createBatch` transaction
/// (bee's constant). The runtime issuer registered for a freshly-bought
/// batch must use the same value or its stamps won't validate.
const POSTAGE_BUCKET_DEPTH: u8 = 16;

/// Bound on every chain RPC a request makes, so a slow / wedged RPC
/// endpoint surfaces as `504` rather than hanging the HTTP handler.
const CHAIN_RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// How many times `POST /v0/storage/connect` re-reads a batch whose owner
/// reads as zero, [`CONNECT_UNSEEN_DELAY`] apart, before answering `404`.
/// A batch bought for this node moments ago may not have reached the RPC
/// backend that answers yet (the same lag `/stamps`' fresh-batch grace
/// covers); three Gnosis blocks is plenty for a lagging backend.
const CONNECT_UNSEEN_REREADS: u32 = 3;
const CONNECT_UNSEEN_DELAY: Duration = Duration::from_secs(5);

/// A batch `POST /v0/storage/connect` reads as created (or last diluted)
/// fewer than this many blocks before the head is registered as just
/// bought, so the node reports it unusable and reads storers' "not found
/// on-chain" as propagation lag, as it does after its own buy. Bee's
/// confirmation window: 10 blocks past creation plus the 4 its listener
/// trails the head (`BATCH_PROPAGATION` in `ant-p2p`).
pub(crate) const CONNECT_FRESH_BLOCKS: u64 = 10 + 4;

/// Bound on `POST /v0/storage/connect`'s best-effort age reads (the
/// batch's creation block and the head), counted from when they start,
/// after the batch's owner read. Shorter than [`CHAIN_RPC_TIMEOUT`],
/// which bounds the whole attempt, so a stalled age read is given up on
/// (and handled like a failed one) before it can time the required reads
/// out with it; after a slow owner read, the age reads are cut to end
/// [`CONNECT_AGE_MARGIN`] before that bound instead.
const CONNECT_AGE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long before the attempt's [`CHAIN_RPC_TIMEOUT`] the age reads are
/// given up on at the latest, leaving the balance read room to land.
const CONNECT_AGE_MARGIN: Duration = Duration::from_secs(1);

/// Read-only Gnosis views the chain-backed endpoints need. All amounts
/// are PLUR/wei lower-128 bits (enough for any sane balance) returned as
/// `u128`; the handlers stringify them into bee's bigint-as-string JSON.
// `#[async_trait]` marks each boxed-future method `#[must_use]`, and
// clippy 1.99's `double_must_use` flags that expansion, not our code.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait ChainReader: Send + Sync {
    async fn block_number(&self) -> Result<u64, String>;
    async fn current_price(&self) -> Result<u128, String>;
    async fn total_amount(&self) -> Result<u128, String>;
    async fn bzz_balance(&self, who: [u8; 20]) -> Result<u128, String>;
    async fn native_balance(&self, who: [u8; 20]) -> Result<u128, String>;
    async fn chequebook_balance(&self, chequebook: [u8; 20]) -> Result<u128, String>;
    /// The chequebook's `totalPaidOut()`: PLUR its beneficiaries have
    /// cashed so far.
    async fn chequebook_total_paid_out(&self, chequebook: [u8; 20]) -> Result<u128, String>;
    /// `PostageStamp.remainingBalance(batchId)` — per-chunk balance left
    /// on a batch. Used to enrich `GET /stamps` with bee's `amount` /
    /// `batchTTL`. Defaulted to "unsupported" so non-chain readers (test
    /// fakes / embedders) needn't implement it; `/stamps` then keeps its
    /// placeholders.
    async fn batch_remaining_balance(&self, _batch_id: [u8; 32]) -> Result<u128, String> {
        Err("batch_remaining_balance unsupported".to_string())
    }
    /// `PostageStamp.minimumInitialBalancePerChunk()` — the per-chunk
    /// balance floor (`minimumValidityBlocks × lastPrice`) a batch must
    /// keep after `increaseDepth` halves its balance per level, or the
    /// dilute reverts. Defaulted to "unsupported" like
    /// [`Self::batch_remaining_balance`]; the dilute route then fails
    /// (`502`) rather than send a resize it couldn't check.
    async fn minimum_balance_per_chunk(&self) -> Result<u128, String> {
        Err("minimum_balance_per_chunk unsupported".to_string())
    }
    /// `PostageStamp.batchOwner/batchDepth/batchBucketDepth/
    /// batchImmutableFlag` — the on-chain views backing the light
    /// `GET /batches/{id}` lookup. Defaulted to "unsupported" like
    /// [`Self::batch_remaining_balance`].
    async fn batch_meta(&self, _batch_id: [u8; 32]) -> Result<BatchMetaView, String> {
        Err("batch_meta unsupported".to_string())
    }
    /// `PostageStamp.batchLastUpdatedBlockNumber` — the batch's creation
    /// block, or its last dilute's. `POST /v0/storage/connect` compares
    /// it with the head to tell a batch bought moments ago (still
    /// propagating to the storers) from an older one. Defaulted to
    /// "unsupported" like [`Self::batch_remaining_balance`]; the connect
    /// route then takes the batch as fresh, as of the head.
    async fn batch_last_updated_block(&self, _batch_id: [u8; 32]) -> Result<u64, String> {
        Err("batch_last_updated_block unsupported".to_string())
    }
    /// `PostageStamp.batchOwner` alone — the single view `/stamps` needs
    /// to confirm a batch is gone (zero owner) after its balance read
    /// fails. Defaults to [`Self::batch_meta`]'s owner; real readers
    /// override it with one call instead of `batch_meta`'s four, so the
    /// check doesn't eat the shared enrichment timeout.
    async fn batch_owner(&self, batch_id: [u8; 32]) -> Result<[u8; 20], String> {
        self.batch_meta(batch_id).await.map(|meta| meta.owner)
    }
}

/// On-chain views of one postage batch, read directly from the
/// `PostageStamp` contract (no event sync). `start` (the creation
/// block) is not derivable from contract views alone, so it is absent
/// here; the `/batches/{id}` handler reports bee's `start` as `0`.
#[derive(Debug, Clone, Copy)]
pub struct BatchMetaView {
    pub owner: [u8; 20],
    pub depth: u8,
    pub bucket_depth: u8,
    pub immutable: bool,
}

/// On-chain write surface backing the postage-buy / topup / dilute and
/// chequebook-deposit endpoints (PLAN.md J.5 B2/B3, D3). Each call signs
/// and submits a Gnosis transaction and waits for the receipt, so the
/// handlers run under a longer timeout than the read path. `None` on the
/// [`ChainContext`] when no funded wallet key is configured — the write
/// endpoints then fall to `501`.
// `#[async_trait]` marks each boxed-future method `#[must_use]`, and
// clippy 1.99's `double_must_use` flags that expansion, not our code.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait ChainWriter: Send + Sync {
    /// `PostageStamp.createBatch` (after the BZZ `approve`). `amount` is
    /// the per-chunk balance (PLUR) bee's `POST /stamps/{amount}/{depth}`
    /// takes verbatim. Returns the new 32-byte batch id.
    async fn buy_batch(
        &self,
        amount_per_chunk: u128,
        depth: u8,
        immutable: bool,
    ) -> Result<NewBatch, String>;
    /// `PostageStamp.topUp(batchId, amountPerChunk)`.
    async fn topup_batch(&self, batch_id: [u8; 32], amount_per_chunk: u128) -> Result<(), String>;
    /// `PostageStamp.increaseDepth(batchId, newDepth)` (a.k.a "dilute").
    async fn dilute_batch(&self, batch_id: [u8; 32], new_depth: u8) -> Result<(), String>;
    /// Fund the chequebook by transferring `amount` xBZZ into it.
    /// Returns the 32-byte transaction hash.
    async fn deposit_chequebook(&self, amount: u128) -> Result<[u8; 32], String>;
    /// Withdraw `amount` xBZZ (PLUR) from the chequebook back to the
    /// node wallet, never more than issued cheques leave free
    /// (`ant_chain::chequebook_store::withdraw_from_chequebook`). The
    /// writer tells the node through `node`: the chequebook's lowered
    /// funds while the transaction confirms and the chain's afterwards
    /// (`SetRetrievalFunds`), and it asks the node what it has issued
    /// (`AccountingSnapshot`). Returns the 32-byte transaction hash.
    /// Defaulted to [`FundingFailure::Unsupported`] (`501`) so test fakes
    /// and other embedders needn't implement it.
    async fn withdraw_chequebook(
        &self,
        _amount: u128,
        _node: tokio::sync::mpsc::Sender<ControlCommand>,
    ) -> Result<[u8; 32], FundingFailure> {
        Err(FundingFailure::Unsupported)
    }

    // xDAI-only storage funding (`/v0/storage/*`, `/v0/settlement/deposit`):
    // the node swaps the xBZZ it lacks itself, so a user only ever sends
    // it plain xDAI. `ant_chain::funding` implements these for both
    // `antd` and `ant-ffi`. Defaulted to [`FundingFailure::Unsupported`]
    // (`501`) so test fakes and other embedders needn't implement them.

    /// Price a new plan of `depth` lasting `days`, including the
    /// chequebook deposit the purchase funds.
    async fn quote_plan(&self, _depth: u8, _days: u64) -> Result<StorageQuoteView, FundingFailure> {
        Err(FundingFailure::Unsupported)
    }
    /// Price extending `batch_id` by `days`, or with `new_depth`,
    /// resizing it while keeping its expiry plus `days`.
    async fn quote_extend(
        &self,
        _batch_id: [u8; 32],
        _new_depth: Option<u8>,
        _days: u64,
    ) -> Result<StorageQuoteView, FundingFailure> {
        Err(FundingFailure::Unsupported)
    }
    /// Buy a plan, swapping xDAI for the xBZZ it and the deposit need,
    /// at most `max_xdai_wei` of it (the quote's `swapInputWei`; a swap
    /// the cap no longer covers is refused without swapping; at most the
    /// one-time swap helper setup has gone out, and the error says so).
    /// Returns the new batch id; the route registers it.
    async fn buy_with_xdai(
        &self,
        _depth: u8,
        _amount_per_chunk: u128,
        _immutable: bool,
        _max_xdai_wei: u128,
    ) -> Result<NewBatch, FundingFailure> {
        Err(FundingFailure::Unsupported)
    }
    /// Extend (and with `new_depth`, resize) `batch_id`, swapping xDAI
    /// for the xBZZ it needs, at most `max_xdai_wei` of it as in
    /// [`Self::buy_with_xdai`]. Returns the batch's depth afterwards.
    async fn extend_with_xdai(
        &self,
        _batch_id: [u8; 32],
        _new_depth: Option<u8>,
        _amount_per_chunk: u128,
        _max_xdai_wei: u128,
    ) -> Result<u8, FundingFailure> {
        Err(FundingFailure::Unsupported)
    }
    /// The chequebook's settlement deposit and what topping it up takes;
    /// with `amount`, what growing it by that many PLUR takes (the quote
    /// for [`Self::fund_deposit_with_xdai`] with the same `amount`).
    async fn deposit_status(&self, _amount: Option<u128>) -> Result<DepositView, FundingFailure> {
        Err(FundingFailure::Unsupported)
    }
    /// Top the chequebook's deposit up to its target, or with `amount`
    /// grow it by that many PLUR, swapping xDAI for the xBZZ it needs,
    /// at most `max_xdai_wei` of it as in [`Self::buy_with_xdai`].
    /// Returns the status afterwards.
    async fn fund_deposit_with_xdai(
        &self,
        _amount: Option<u128>,
        _max_xdai_wei: u128,
    ) -> Result<DepositView, FundingFailure> {
        Err(FundingFailure::Unsupported)
    }
}

/// A batch a buy just created: its id and the block of its
/// `createBatch` receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewBatch {
    pub id: [u8; 32],
    pub block: u64,
}

/// Why an xDAI storage-funding call failed, so the route answers with
/// the right status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FundingFailure {
    /// The writer can't fund storage with xDAI. → `501`.
    Unsupported,
    /// Bad input, or the wallet is short of xDAI. The message is written
    /// for users. → `400`.
    Rejected(String),
    /// The batch isn't on chain. → `404`.
    NotFound(String),
    /// A chain read or transaction failed. → `502`.
    Chain(String),
    /// The node can't vouch for a figure the operation needs right now
    /// (e.g. a withdrawal while its cheque total is unknown); nothing was
    /// sent. → `503`.
    Unavailable(String),
    /// The chain says no to the node's chequebook (the deposit top-up's
    /// checks): nothing was swapped or sent. The route hands it to
    /// [`GatewayHandle::on_chequebook_refused`] before answering.
    ChequebookRefused {
        chequebook: [u8; 20],
        refusal: ChequebookRefusal,
        /// For the user.
        message: String,
    },
}

/// Which chequebook check said no (`ant_chain::chequebook_store::
/// ChequebookVerdict`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChequebookRefusal {
    /// The Swarm chequebook factory doesn't know it. For a chequebook
    /// the node deployed moments ago this can be an RPC that hasn't seen
    /// the deploy yet.
    NotRegistered,
    /// Its `issuer()` is this other address, not the node wallet.
    IssuerMismatch([u8; 20]),
}

/// What paying with xDAI takes (`ant_chain::funding::Funding`). PLUR
/// for xBZZ, wei for xDAI.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FundingView {
    /// The node wallet's xBZZ, `None` when it couldn't be read.
    pub wallet_bzz: Option<u128>,
    /// The node wallet's xDAI, `None` when it couldn't be read.
    pub wallet_xdai: Option<u128>,
    pub bzz_to_acquire: u128,
    pub swap_input_wei: u128,
    pub gas_reserve_wei: u128,
    pub xdai_required_wei: u128,
    pub xdai_to_send_wei: u128,
    pub sufficient: bool,
}

/// The price of a new plan, an extension or a resize.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageQuoteView {
    /// The plan's depth: the new depth for a resize.
    pub depth: u8,
    pub days: u64,
    /// Per-chunk balance the transaction pays. Clients pass it back
    /// unchanged to buy or extend.
    pub amount_per_chunk: u128,
    pub plan_cost_plur: u128,
    /// The chequebook deposit bought along with a new plan.
    pub deposit_due_plur: u128,
    pub funding: FundingView,
}

/// The chequebook's settlement deposit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DepositView {
    /// `None` while the node has no chequebook yet.
    pub chequebook: Option<[u8; 20]>,
    /// Whether the node keeps the deposit topped up itself.
    pub managed: bool,
    pub deposited_plur: u128,
    pub target_plur: u128,
    pub shortfall_plur: u128,
    /// The wallet's balances, and what a top-up takes: the top-up
    /// figures are all zero when nothing is missing.
    pub funding: FundingView,
}

/// Lets one on-chain write *route* run at a time on a node. The write
/// routes answer `409` while another one runs instead of queueing, so a
/// client retrying a slow buy can't buy twice.
///
/// Only the HTTP write routes take it. The embedder's background chain
/// work (antd's after-buy settlement and startup top-up, ant-ffi's C
/// API and after-buy task) never does: it would otherwise `409` the
/// user's next buy for as long as a deposit transfer confirms. Those
/// tasks and the routes are kept apart by the [`WalletTxLock`] instead,
/// which a route takes *after* the gate and waits for.
///
/// # Lock order
///
/// Four locks guard the node wallet, each with its own job. Whoever
/// holds more than one took them in this order, and nothing takes an
/// earlier one while holding a later one:
///
/// 1. [`WriteGate`] (this): one write route at a time, `try` only.
/// 2. The embedder's settlement lock, if any (antd's after-buy state,
///    ant-ffi's chequebook-setup lock), which a refused-chequebook hook
///    takes; routes call that hook only after releasing 3.
/// 3. [`WalletTxLock`]: one read-then-write sequence at a time (balance
///    guard → `createBatch`, shortfall read → transfer), shared with the
///    embedder's own spend paths. Not reentrant: released before the
///    after-buy hook or any other path that takes it.
/// 4. `ant-chain`'s per-key sender lock inside every transaction send
///    (nonce read → receipt). A leaf: nothing is taken while it's held.
///    It also covers a send that shares no [`WalletTxLock`] (antd's
///    startup chequebook deploy, before the gateway's chain context
///    exists).
#[derive(Debug, Clone, Default)]
pub struct WriteGate(std::sync::Arc<tokio::sync::Mutex<()>>);

impl WriteGate {
    /// Hold the gate for one write; `None` while another write holds it.
    #[must_use]
    pub fn try_begin(&self) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        self.0.clone().try_lock_owned().ok()
    }
}

/// The node's chequebook address, as the gateway reports and funds it.
///
/// Shared between the [`ChainContext`] and the writer (cloning shares
/// the slot), and updatable after startup. The embedder resolves the
/// chequebook at startup, but it can also appear later: a deploy
/// triggered by a stamp buy, or one adopted by `ant-ffi`'s gateway-start
/// chain init. Setting it here makes `/wallet`, `/chequebook/*` and
/// `POST /chequebook/deposit` see it without a restart.
#[derive(Debug, Clone, Default)]
pub struct ChequebookSlot(
    std::sync::Arc<std::sync::RwLock<Option<[u8; 20]>>>,
    std::sync::Arc<std::sync::RwLock<Option<[u8; 20]>>>,
);

impl ChequebookSlot {
    #[must_use]
    pub fn new(chequebook: Option<[u8; 20]>) -> Self {
        Self(
            std::sync::Arc::new(std::sync::RwLock::new(chequebook)),
            std::sync::Arc::default(),
        )
    }

    /// The current chequebook, if any.
    #[must_use]
    pub fn get(&self) -> Option<[u8; 20]> {
        *self
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record the chequebook the node now settles with.
    pub fn set(&self, chequebook: [u8; 20]) {
        *self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(chequebook);
        self.set_refused(None);
    }

    /// Forget the chequebook: the node no longer settles with one (e.g.
    /// the chain check disqualified it), so `/chequebook/*` reports none
    /// and `POST /chequebook/deposit` has nothing to fund.
    pub fn clear(&self) {
        *self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self.set_refused(None);
    }

    /// Forget `chequebook` because the chain check disqualified it:
    /// like [`Self::clear`], and the node still *has* that chequebook,
    /// so a buy won't deploy another one. `/v0/storage/quote` then
    /// prices no deposit and `/v0/settlement/deposit` funds none.
    /// [`Self::set`] (a chequebook that checks out) undoes it.
    pub fn refuse(&self, chequebook: [u8; 20]) {
        self.clear();
        self.set_refused(Some(chequebook));
    }

    /// The chequebook [`Self::refuse`] recorded, while no usable one
    /// replaced it.
    #[must_use]
    pub fn refused(&self) -> Option<[u8; 20]> {
        *self
            .1
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn set_refused(&self, chequebook: Option<[u8; 20]>) {
        *self
            .1
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = chequebook;
    }
}

impl From<Option<[u8; 20]>> for ChequebookSlot {
    fn from(chequebook: Option<[u8; 20]>) -> Self {
        Self::new(chequebook)
    }
}

/// Serializes every transaction sent from the node wallet.
///
/// The wallet fetches its nonce as "pending count" per tx, so two
/// senders interleaving (a second `POST /stamps` while the first is
/// still confirming, or the embedder topping up the chequebook in the
/// background after a buy) race for the same nonce, and a transfer can
/// drain the xBZZ a buy's balance guard just counted. The write
/// endpoints hold it from their pre-checks through the last receipt;
/// an embedder that sends from the same wallet outside the gateway
/// clones it from [`ChainContext::tx_lock`] (antd) or passes its own to
/// [`crate::chainreader::build_with_transport`] (ant-ffi, which rebuilds
/// the context on every gateway start) and holds it the same way. It
/// only serializes senders that share the one lock. Taken after the
/// [`WriteGate`] and before `ant-chain`'s per-key sender lock; see
/// [`WriteGate`]'s lock order.
pub type WalletTxLock = std::sync::Arc<tokio::sync::Mutex<()>>;

/// Everything the chain-backed endpoints need beyond the reader: the
/// wallet address whose balances `/wallet` reports, the chequebook
/// address (if one is deployed), the chain id bee-js branches on, and
/// the optional [`ChainWriter`] for the on-chain mutation endpoints.
pub struct ChainContext {
    pub reader: std::sync::Arc<dyn ChainReader>,
    pub wallet_eth: [u8; 20],
    /// The address the node signs stamps as, when it isn't
    /// [`Self::wallet_eth`]: `antd --postage-owner-key` /
    /// `STORAGE_STAMP_PRIVATE_KEY` (the legacy single-owner setup).
    /// `None`: the wallet key signs stamps. See [`Self::stamp_owner`].
    pub stamp_owner: Option<[u8; 20]>,
    pub chequebook: ChequebookSlot,
    pub chain_id: u64,
    /// Signer for the on-chain write endpoints. `None` → those endpoints
    /// return `501`.
    pub writer: Option<std::sync::Arc<dyn ChainWriter>>,
    /// One on-chain write *route* at a time: the write routes answer
    /// `409` while another runs; see [`WriteGate`].
    pub writes: WriteGate,
    /// Held across every wallet transaction; see [`WalletTxLock`].
    pub tx_lock: WalletTxLock,
}

impl ChainContext {
    /// The address every stamp this node issues is signed by, so the
    /// owner a batch must have on chain for those stamps to validate.
    #[must_use]
    pub fn stamp_owner(&self) -> [u8; 20] {
        self.stamp_owner.unwrap_or(self.wallet_eth)
    }
}

/// Write txs (approve + createBatch, topUp, transfer) must clear a
/// Gnosis block and confirm. One tx is a nonce read and a send, each
/// bounded by `ant_chain::RPC_REQUEST_TIMEOUT` (30 s) on the configured
/// URL, then the `Wallet`'s receipt wait of up to 60 s plus
/// `ant_chain::tx::RECEIPT_POLL_TIMEOUT` (10 s) for a poll still open at
/// that deadline: 130 s. The reads a route makes inside this bound count
/// too, each up to 30 s (a deposit-funds read, three calls, up to 60 s):
/// a buy is two txs (260 s); a top-up one batch-depth read (a single
/// `eth_call`, not the batch's four-call metadata) and two txs (290 s);
/// a withdrawal the issuer, funds and liquid-balance reads, one tx, then
/// the funds re-read (30 + 60 + 30 + 130 + 60 = 310 s). Bound the
/// handler at 6 minutes.
const CHAIN_TX_TIMEOUT: Duration = Duration::from_mins(6);

const ZERO_ADDRESS: &str = "0x0000000000000000000000000000000000000000";

/// Run a chain future under [`CHAIN_RPC_TIMEOUT`], mapping the error /
/// timeout to a bee-shaped response so handlers stay terse.
#[allow(clippy::result_large_err)] // axum Response-as-Err, see lib.rs
async fn guarded<F, T>(fut: F) -> Result<T, Response>
where
    F: std::future::Future<Output = Result<T, String>>,
{
    match tokio::time::timeout(CHAIN_RPC_TIMEOUT, fut).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(json_error(
            StatusCode::BAD_GATEWAY,
            format!("chain rpc: {}", ant_chain::without_urls(&e)),
        )),
        Err(_) => Err(json_error(
            StatusCode::GATEWAY_TIMEOUT,
            "chain rpc request timed out",
        )),
    }
}

#[derive(Serialize)]
struct WalletBody {
    #[serde(rename = "bzzBalance")]
    bzz_balance: String,
    #[serde(rename = "nativeTokenBalance")]
    native_token_balance: String,
    #[serde(rename = "chainID")]
    chain_id: u64,
    /// Node wallet (EOA) address. bee-js's `WalletBalance` parser requires
    /// this as a string — omitting it makes `getWalletBalance()` throw
    /// (issue #5).
    #[serde(rename = "walletAddress")]
    wallet_address: String,
    /// Deployed chequebook contract address, or the all-zero sentinel when
    /// none is configured. Also required-as-string by bee-js.
    #[serde(rename = "chequebookContractAddress")]
    chequebook_contract_address: String,
}

/// `GET /wallet`. Real `bzzBalance` (xBZZ ERC-20) + `nativeTokenBalance`
/// (xDAI) for the node's wallet when a chain is configured; bee's
/// zero-stub with `chainID:100` otherwise (PLAN.md D1). Includes
/// `walletAddress` + `chequebookContractAddress` so bee-js's
/// `getWalletBalance()` parser is satisfied (issue #5).
pub async fn wallet(State(handle): State<GatewayHandle>) -> Response {
    let Some(chain) = handle.chain() else {
        if handle.chain_state().is_none() {
            return crate::error::chain_initializing();
        }
        return Json(WalletBody {
            bzz_balance: "0".into(),
            native_token_balance: "0".into(),
            chain_id: 100,
            wallet_address: ZERO_ADDRESS.into(),
            chequebook_contract_address: ZERO_ADDRESS.into(),
        })
        .into_response();
    };
    let bzz = match guarded(chain.reader.bzz_balance(chain.wallet_eth)).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let native = match guarded(chain.reader.native_balance(chain.wallet_eth)).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    Json(WalletBody {
        bzz_balance: bzz.to_string(),
        native_token_balance: native.to_string(),
        chain_id: chain.chain_id,
        wallet_address: format!("0x{}", hex::encode(chain.wallet_eth)),
        chequebook_contract_address: chain.chequebook.get().map_or_else(
            || ZERO_ADDRESS.to_string(),
            |a| format!("0x{}", hex::encode(a)),
        ),
    })
    .into_response()
}

#[derive(Serialize)]
struct ChequebookAddressBody {
    #[serde(rename = "chequebookAddress")]
    chequebook_address: String,
}

/// `GET /chequebook/address`. The deployed chequebook address, or the
/// all-zero sentinel when none is configured (bee's "no chequebook"
/// signal — Freedom keys "publish ready" off a non-zero value).
pub async fn chequebook_address(State(handle): State<GatewayHandle>) -> Response {
    // Freedom keys "publish ready" off a non-zero value, so during
    // chain init a premature zero would read as "no chequebook";
    // answer the retryable 503 instead.
    if handle.chain_state().is_none() {
        return crate::error::chain_initializing();
    }
    let addr = handle.chain().and_then(|c| c.chequebook.get()).map_or_else(
        || ZERO_ADDRESS.to_string(),
        |a| format!("0x{}", hex::encode(a)),
    );
    Json(ChequebookAddressBody {
        chequebook_address: addr,
    })
    .into_response()
}

#[derive(Serialize)]
struct ChequebookBalanceBody {
    #[serde(rename = "totalBalance")]
    total_balance: String,
    #[serde(rename = "availableBalance")]
    available_balance: String,
    /// Set when `availableBalance` couldn't be worked out (the node's
    /// issued-cheques total or the chequebook's `totalPaidOut()` didn't
    /// come back): `availableBalance` is then `totalBalance`, an upper
    /// bound, and this says why. Not a bee field.
    #[serde(
        rename = "availableBalanceError",
        skip_serializing_if = "Option::is_none"
    )]
    available_balance_error: Option<String>,
    /// Set while this chequebook's cheque figures are lost — the node's
    /// outbound ledger was unparseable and moved aside, or its pre-section
    /// figures may belong to this chequebook (an unparsable fresh-chequebook
    /// marker, or a fresh deploy that couldn't be recorded as such), and no
    /// operator has confirmed the outstanding liability since — saying
    /// which and how to clear it. Downloads don't pay from the chequebook meanwhile.
    /// Not a bee field.
    #[serde(rename = "chequeLedgerLost", skip_serializing_if = "Option::is_none")]
    cheque_ledger_lost: Option<String>,
}

/// `GET /chequebook/balance`. `totalBalance` is the chequebook
/// contract's xBZZ balance (bee's `Balance()` is just
/// `BZZ.balanceOf(chequebook)`). `availableBalance` is bee's
/// `AvailableBalance`: that balance plus what beneficiaries already
/// cashed (`totalPaidOut()`) minus every cheque the node has issued, so
/// it drops as soon as uploads or downloads (issue #121) pay with
/// cheques, not only once peers cash them. The node's total is for the
/// chequebook its snapshot names (the running settlement's, or the last
/// one switched off); it is only subtracted when that is this
/// chequebook. While outbound settlement has never run the node has
/// issued nothing it can count, and `availableBalance` is the balance. Zeros when no chequebook is
/// configured (PLAN.md D2).
///
/// Only the balance read is required: when the node's snapshot or the
/// `totalPaidOut()` read fails, the snapshot counts another chequebook,
/// or the node's outbound ledger is unreadable, the response still carries
/// `totalBalance`, with `availableBalance` set to it and
/// `availableBalanceError` saying it isn't the real figure. The same
/// holds when the ledger lost this chequebook's figures (moved aside as
/// unparseable, PR #126 R4-M1, or see `chequeLedgerLost`'s field doc for
/// the other causes); `chequeLedgerLost` then says which and how an
/// operator clears it.
pub async fn chequebook_balance(State(handle): State<GatewayHandle>) -> Response {
    let zero = || {
        Json(ChequebookBalanceBody {
            total_balance: "0".into(),
            available_balance: "0".into(),
            available_balance_error: None,
            cheque_ledger_lost: None,
        })
        .into_response()
    };
    let Some(chain) = handle.chain() else {
        if handle.chain_state().is_none() {
            return crate::error::chain_initializing();
        }
        return zero();
    };
    let Some(cb) = chain.chequebook.get() else {
        return zero();
    };
    let bal = match guarded(chain.reader.chequebook_balance(cb)).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let mut cheque_ledger_lost = None;
    let available: Result<u128, String> = async {
        let snapshot = crate::settlements::fetch_snapshot(&handle)
            .await
            .map_err(|_| "the node's issued-cheques total is unavailable".to_string())?;
        // The total belongs to one chequebook; it only comes off this
        // one's balance if they are the same.
        let issued = match snapshot.cheques_issued_chequebook.as_deref() {
            // Outbound settlement never ran: nothing issued to count.
            None if snapshot.cheques_issued_plur.is_none() => return Ok(bal),
            Some(theirs) if !theirs.eq_ignore_ascii_case(&hex::encode(cb)) => {
                return Err(format!(
                    "the node's issued-cheques total is for chequebook 0x{theirs}, not 0x{}",
                    hex::encode(cb),
                ));
            }
            // `None` with a total: a node from before the field.
            None | Some(_) => snapshot.cheques_issued_plur,
        };
        let Some(issued) = issued else {
            return Err("the node's outbound cheque ledger is unreadable".to_string());
        };
        // Lost figures: the total counts only cheques since the loss.
        if let Some(lost) = snapshot.cheques_ledger_lost {
            cheque_ledger_lost = Some(lost);
            return Err(
                "the node's outbound cheque ledger lost this chequebook's earlier cheques \
                 (see chequeLedgerLost)"
                    .to_string(),
            );
        }
        let paid_out = tokio::time::timeout(
            CHAIN_RPC_TIMEOUT,
            chain.reader.chequebook_total_paid_out(cb),
        )
        .await
        .map_err(|_| "chequebook.totalPaidOut timed out".to_string())?
        .map_err(|e| format!("chequebook.totalPaidOut: {e}"))?;
        // More issued than u128 holds is more than any chequebook.
        let issued = issued.parse::<u128>().unwrap_or(u128::MAX);
        Ok(bal.saturating_add(paid_out).saturating_sub(issued))
    }
    .await;
    let (available, available_balance_error) = match available {
        Ok(v) => (v, None),
        Err(e) => {
            tracing::warn!(target: "ant_gateway", "chequebook availableBalance: {e}");
            (bal, Some(ant_chain::without_urls(&e)))
        }
    };
    Json(ChequebookBalanceBody {
        total_balance: bal.to_string(),
        available_balance: available.to_string(),
        available_balance_error,
        cheque_ledger_lost,
    })
    .into_response()
}

#[derive(Serialize)]
struct StatusBody {
    overlay: String,
    #[serde(rename = "beeMode")]
    bee_mode: &'static str,
    #[serde(rename = "connectedPeers")]
    connected_peers: u32,
    #[serde(rename = "lastSyncedBlock")]
    last_synced_block: u64,
    proximity: u32,
    #[serde(rename = "reserveSize")]
    reserve_size: u64,
    #[serde(rename = "reserveSizeWithinRadius")]
    reserve_size_within_radius: u64,
    #[serde(rename = "pullsyncRate")]
    pullsync_rate: f64,
    #[serde(rename = "storageRadius")]
    storage_radius: u32,
    #[serde(rename = "neighborhoodSize")]
    neighborhood_size: u32,
    #[serde(rename = "requestFailed")]
    request_failed: bool,
    #[serde(rename = "batchCommitment")]
    batch_commitment: u64,
    #[serde(rename = "isReachable")]
    is_reachable: bool,
    #[serde(rename = "committedDepth")]
    committed_depth: u32,
}

/// `GET /status`. Freedom's sync-progress UI reads `lastSyncedBlock`;
/// the rest of bee's status body is emitted (mostly zeros for a light
/// node) so bee-js's `Status` parser sees every field it expects
/// (PLAN.md A2). Falls to `501` when no chain is configured.
pub async fn status(State(handle): State<GatewayHandle>) -> Response {
    let Some(chain) = handle.chain() else {
        if handle.chain_state().is_none() {
            return crate::error::chain_initializing();
        }
        return json_error(
            StatusCode::NOT_IMPLEMENTED,
            "status requires a configured chain RPC endpoint",
        );
    };
    let block = match guarded(chain.reader.block_number()).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let connected = handle.status.borrow().peers.connected;
    Json(StatusBody {
        overlay: format!("0x{}", handle.identity.overlay_hex),
        // The chain-initializing early-return above guarantees the
        // chain state is resolved by the time we read `light_mode`.
        bee_mode: if handle.chain_state().is_some_and(|s| s.light_mode) {
            "light"
        } else {
            "ultra-light"
        },
        connected_peers: connected,
        last_synced_block: block,
        proximity: 0,
        reserve_size: 0,
        reserve_size_within_radius: 0,
        pullsync_rate: 0.0,
        storage_radius: 0,
        neighborhood_size: 0,
        request_failed: false,
        batch_commitment: 0,
        is_reachable: true,
        committed_depth: 0,
    })
    .into_response()
}

#[derive(Serialize)]
struct ChainStateBody {
    #[serde(rename = "chainTip")]
    chain_tip: u64,
    block: u64,
    #[serde(rename = "totalAmount")]
    total_amount: String,
    #[serde(rename = "currentPrice")]
    current_price: String,
}

/// `GET /chainstate`. bee-js's stamp-cost math reads `currentPrice`;
/// `block` / `chainTip` / `totalAmount` round out the bee body
/// (PLAN.md A3, reclassified from the full-node 501). Falls to `501`
/// when no chain is configured.
pub async fn chainstate(State(handle): State<GatewayHandle>) -> Response {
    let Some(chain) = handle.chain() else {
        if handle.chain_state().is_none() {
            return crate::error::chain_initializing();
        }
        return json_error(
            StatusCode::NOT_IMPLEMENTED,
            "chainstate requires a configured chain RPC endpoint",
        );
    };
    let block = match guarded(chain.reader.block_number()).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let price = match guarded(chain.reader.current_price()).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    let total = match guarded(chain.reader.total_amount()).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    Json(ChainStateBody {
        chain_tip: block,
        block,
        total_amount: total.to_string(),
        current_price: price.to_string(),
    })
    .into_response()
}

// --- on-chain write endpoints (PLAN.md J.5 B2/B3, D3) ---

use axum::extract::{Path, Query};
use std::collections::HashMap;

/// Run a write (tx-submitting) chain future under [`CHAIN_TX_TIMEOUT`].
#[allow(clippy::result_large_err)] // axum Response-as-Err, see lib.rs
async fn guarded_tx<F, T>(fut: F) -> Result<T, Response>
where
    F: std::future::Future<Output = Result<T, String>>,
{
    match tokio::time::timeout(CHAIN_TX_TIMEOUT, fut).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(json_error(
            StatusCode::BAD_GATEWAY,
            format!("chain tx: {}", ant_chain::without_urls(&e)),
        )),
        Err(_) => Err(json_error(
            StatusCode::GATEWAY_TIMEOUT,
            "chain transaction timed out",
        )),
    }
}

/// The chain context and its writer, or the chain-init `503`, or the
/// bee-shaped `501` used when no funded wallet is configured. A write
/// route takes the context's [`WriteGate`], then holds its
/// [`WalletTxLock`] across its transactions.
#[allow(clippy::result_large_err)]
fn writer(
    handle: &GatewayHandle,
) -> Result<
    (
        std::sync::Arc<ChainContext>,
        std::sync::Arc<dyn ChainWriter>,
    ),
    Response,
> {
    if handle.chain_state().is_none() {
        return Err(crate::error::chain_initializing());
    }
    handle
        .chain()
        .and_then(|c| c.writer.clone().map(|w| (c, w)))
        .ok_or_else(|| {
            json_error(
                StatusCode::NOT_IMPLEMENTED,
                "on-chain writes require a configured wallet key + RPC endpoint",
            )
        })
}

/// The owner rule for a batch about to be changed: a zero owner is a
/// batch the contract doesn't have (`404`); a resize (`increaseDepth`,
/// owner-only) needs `node` to own it (`400`). A plain extension
/// (`topUp`) is open to any payer, so it passes `resize = false`.
pub(crate) fn check_batch_owner(
    owner: [u8; 20],
    node: &[u8; 20],
    resize: bool,
) -> Result<(), FundingFailure> {
    if owner == [0u8; 20] {
        return Err(FundingFailure::NotFound("batch not found on chain".into()));
    }
    if resize && &owner != node {
        return Err(FundingFailure::Rejected(format!(
            "batch is owned by 0x{}, not this node (0x{}); only its owner can resize it",
            hex::encode(owner),
            hex::encode(node),
        )));
    }
    Ok(())
}

/// The `409` a write route answers while another write holds the
/// [`WriteGate`].
fn busy() -> Response {
    json_error(
        StatusCode::CONFLICT,
        "another on-chain operation of this node is in progress; retry when it finishes",
    )
}

#[allow(clippy::result_large_err)]
fn parse_batch_id(s: &str) -> Result<[u8; 32], Response> {
    let s = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .unwrap_or(s);
    let mut id = [0u8; 32];
    hex::decode_to_slice(s, &mut id)
        .map_err(|_| json_error(StatusCode::BAD_REQUEST, "batch id must be 32-byte hex"))?;
    Ok(id)
}

/// Register (or refresh) a freshly bought / diluted batch with the
/// running node so it can immediately stamp uploads against it — the
/// crux of bee/Freedom's "buy then publish" flow. Returns a bee-shaped
/// error response if the node loop can't be reached or rejects the
/// batch; the caller surfaces it instead of a misleading `201`.
#[allow(clippy::result_large_err)]
async fn register_batch(
    handle: &GatewayHandle,
    batch_id: [u8; 32],
    depth: u8,
    immutable: bool,
    bought_at_block: Option<u64>,
) -> Result<(), Response> {
    register_batch_with(
        handle,
        batch_id,
        depth,
        POSTAGE_BUCKET_DEPTH,
        immutable,
        bought_at_block,
    )
    .await
}

/// [`register_batch`] for a batch whose bucket depth is read from the
/// chain rather than the one this node buys with.
#[allow(clippy::result_large_err)] // axum Response-as-Err, see lib.rs
async fn register_batch_with(
    handle: &GatewayHandle,
    batch_id: [u8; 32],
    depth: u8,
    bucket_depth: u8,
    immutable: bool,
    bought_at_block: Option<u64>,
) -> Result<(), Response> {
    let (ack_tx, ack_rx) = oneshot::channel::<ControlAck>();
    let cmd = ControlCommand::RegisterBatch {
        batch_id,
        depth,
        bucket_depth,
        immutable,
        bought_at_block,
        ack: ack_tx,
    };
    if handle.commands.send(cmd).await.is_err() {
        return Err(json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "node loop is no longer accepting commands",
        ));
    }
    match tokio::time::timeout(CHAIN_RPC_TIMEOUT, ack_rx).await {
        Ok(Ok(ControlAck::Ok { .. })) => Ok(()),
        Ok(Ok(ControlAck::Error { message })) => Err(json_error(
            StatusCode::BAD_GATEWAY,
            format!("batch registration failed: {message}"),
        )),
        Ok(Ok(other)) => Err(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("unexpected node ack for batch registration: {other:?}"),
        )),
        Ok(Err(_)) => Err(json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "node loop dropped the batch registration request",
        )),
        Err(_) => Err(json_error(
            StatusCode::GATEWAY_TIMEOUT,
            "batch registration timed out",
        )),
    }
}

#[derive(Serialize)]
struct BatchIdBody {
    #[serde(rename = "batchID")]
    batch_id: String,
}

#[derive(Serialize)]
struct TxHashBody {
    #[serde(rename = "transactionHash")]
    transaction_hash: String,
}

/// `POST /stamps/{amount}/{depth}`. Buys a postage batch on-chain
/// (`approve` → `createBatch`) and returns its `batchID` (PLAN.md B2).
/// `amount` is the per-chunk balance (PLUR). The batch is immutable
/// unless the `immutable` header (bee-js) or `?immutable=` query says
/// `false`. Freedom then polls `GET /stamps/{id}` for `usable`.
pub async fn buy_stamp(
    State(handle): State<GatewayHandle>,
    Path((amount, depth)): Path<(String, u8)>,
    Query(q): Query<HashMap<String, String>>,
    headers: axum::http::HeaderMap,
) -> Response {
    let Some(chain) = handle.chain() else {
        if handle.chain_state().is_none() {
            return crate::error::chain_initializing();
        }
        return json_error(
            StatusCode::NOT_IMPLEMENTED,
            "on-chain writes require a configured wallet key + RPC endpoint",
        );
    };
    let Some(w) = chain.writer.clone() else {
        return json_error(
            StatusCode::NOT_IMPLEMENTED,
            "on-chain writes require a configured wallet key + RPC endpoint",
        );
    };
    let amount: u128 = match amount.parse() {
        Ok(a) => a,
        Err(_) => return json_error(StatusCode::BAD_REQUEST, "amount must be a decimal integer"),
    };
    let Some(_one_write) = chain.writes.try_begin() else {
        return busy();
    };
    // Mirror bee's `CreateBatch` pre-submit guards so an obviously-bad buy
    // fails the bee way (a `400`) instead of falling through to a reverted
    // transaction surfaced as `502` (issue #5). bee requires `depth` to
    // exceed the bucket depth and the wallet's xBZZ balance to cover the
    // total cost `amount × 2^depth`.
    if depth <= POSTAGE_BUCKET_DEPTH {
        return json_error(StatusCode::BAD_REQUEST, "invalid depth");
    }
    let total_cost = 1u128
        .checked_shl(u32::from(depth))
        .and_then(|factor| amount.checked_mul(factor));
    // Held from the balance guard through the buy's last receipt, so a
    // background top-up can't spend the xBZZ counted here or take the
    // buy's nonce.
    let tx = chain.tx_lock.lock().await;
    let balance = match guarded(chain.reader.bzz_balance(chain.wallet_eth)).await {
        Ok(v) => v,
        Err(r) => return r,
    };
    // `total_cost == None` means it overflowed `u128`, i.e. it dwarfs any
    // realistic balance → treat as unaffordable.
    if total_cost.is_none_or(|cost| balance < cost) {
        return json_error(StatusCode::BAD_REQUEST, "out of funds");
    }
    // bee-js sends the flag as an `immutable` header; antd used to read
    // only the query, so every bee-js buy came out mutable. Honour both
    // (the query wins when both are set) and default to immutable, like
    // bee: a full mutable batch silently overwrites its oldest chunks,
    // where a full immutable one fails the upload and can be resized.
    let immutable = match flag(
        q.get("immutable")
            .map(String::as_str)
            .or_else(|| headers.get("immutable").and_then(|v| v.to_str().ok())),
        "immutable",
        true,
    ) {
        Ok(v) => v,
        Err(r) => return r,
    };
    let new = match guarded_tx(w.buy_batch(amount, depth, immutable)).await {
        Ok(new) => new,
        Err(r) => return r,
    };
    drop(tx);
    bought(&handle, new, depth, immutable).await
}

/// Finish a buy: register the batch, fire the after-buy hook, answer
/// `201 {batchID}`. Shared by `POST /stamps` and `POST /v0/storage/buy`.
/// The caller has already released the [`WalletTxLock`]: the hook's
/// settlement work takes it itself.
///
/// The issuer is registered with the running node *before* the `201`,
/// so Freedom's immediate `POST /bzz … Swarm-Postage-Batch-Id: <id>`
/// finds a usable batch without a restart. It's built from the known
/// buy params (depth, `bucket_depth` = 16, immutable); the batch is never
/// read back from chain, because Gnosis indexing lags the receipt.
async fn bought(handle: &GatewayHandle, new: NewBatch, depth: u8, immutable: bool) -> Response {
    // With its creation block, the node reports the batch `usable:
    // false` until the storers have synced it (bee's confirmation
    // window), instead of letting the first upload be rejected.
    if let Err(r) = register_batch(handle, new.id, depth, immutable, Some(new.block)).await {
        return r;
    }
    if let Some(hook) = &handle.on_batch_bought {
        hook(new.id);
    }
    (
        StatusCode::CREATED,
        Json(BatchIdBody {
            batch_id: hex::encode(new.id),
        }),
    )
        .into_response()
}

/// `PATCH /stamps/topup/{id}/{amount}`. Tops up an existing batch's
/// per-chunk balance, extending its TTL (PLAN.md B3).
pub async fn topup_stamp(
    State(handle): State<GatewayHandle>,
    Path((id, amount)): Path<(String, String)>,
) -> Response {
    let (chain, w) = match writer(&handle) {
        Ok(cw) => cw,
        Err(r) => return r,
    };
    let Some(_one_write) = chain.writes.try_begin() else {
        return busy();
    };
    let batch_id = match parse_batch_id(&id) {
        Ok(b) => b,
        Err(r) => return r,
    };
    let amount: u128 = match amount.parse() {
        Ok(a) => a,
        Err(_) => return json_error(StatusCode::BAD_REQUEST, "amount must be a decimal integer"),
    };
    let _tx = chain.tx_lock.lock().await;
    if let Err(r) = guarded_tx(w.topup_batch(batch_id, amount)).await {
        return r;
    }
    Json(BatchIdBody { batch_id: id }).into_response()
}

/// `PATCH /stamps/dilute/{id}/{depth}`. Increases a batch's depth
/// (doubling capacity per +1) — bee's "dilute" (PLAN.md B3). The batch
/// is read first: a depth that doesn't raise it, a batch the node
/// doesn't own, an expired one (`remainingBalance` `0`), or one whose
/// balance after the resize (`remainingBalance >> (depth - batchDepth)`)
/// would fall under the contract's `minimumInitialBalancePerChunk` is a
/// `400` (a batch not on chain a `404`) and nothing is sent. The floor
/// check keeps a margin ([`DILUTE_MARGIN_BLOCKS`] of storage rent off the
/// balance, [`DILUTE_FLOOR_HEADROOM`] on the floor), since the
/// transaction executes a few blocks after the read. A batch this
/// node bought (or connected) within the last few minutes that the
/// chain read can't see yet (a lagging RPC backend) is checked against
/// the node's own view of it instead of answering `404` — but only when
/// the wallet also signs stamps ([`ChainContext::stamp_owner`] is
/// `None`), since that view assumes the wallet owns the batch. With
/// antd's legacy `--postage-owner-key`, a connected batch is owned by
/// the stamp key, which `increaseDepth` (owner-only) would refuse from
/// the wallet, so there the zero owner stands (`404`) until the chain
/// read catches up.
pub async fn dilute_stamp(
    State(handle): State<GatewayHandle>,
    Path((id, depth)): Path<(String, u8)>,
) -> Response {
    let (chain, w) = match writer(&handle) {
        Ok(cw) => cw,
        Err(r) => return r,
    };
    let Some(_one_write) = chain.writes.try_begin() else {
        return busy();
    };
    let batch_id = match parse_batch_id(&id) {
        Ok(b) => b,
        Err(r) => return r,
    };
    let tx = chain.tx_lock.lock().await;
    // `increaseDepth` is owner-only and must raise the depth; anything
    // else reverts and burns the gas. Read the batch first and refuse
    // it the bee way (`400`), sending nothing. A failed read fails the
    // route (`502`/`504`) rather than letting the transaction through.
    let meta = match guarded(chain.reader.batch_meta(batch_id)).await {
        Ok(m) => m,
        Err(r) => return r,
    };
    // A zero owner is "not on chain", unless this node bought (or
    // connected) the batch moments ago: then the RPC backend that
    // answered most likely hasn't seen its block yet (the `/stamps`
    // grace), and the node's own view stands in for it, skipping the
    // owner check. That is sound only when every batch the view can hold
    // is the wallet's: the node's own buys always are, and connect
    // adopts batches owned by the stamp key, which is the wallet unless
    // antd runs with a separate `--postage-owner-key`. With that split
    // key a just-connected batch is the stamp key's, and the wallet's
    // `increaseDepth` would revert and burn the gas; the view can't tell
    // a buy from a connect, so the split-key node takes no shortcut and
    // the zero owner answers `404` (the view's depth follows each
    // dilute).
    let just_bought = if meta.owner == [0u8; 20] && chain.stamp_owner.is_none() {
        match crate::stamps::just_bought_batch(&handle, batch_id).await {
            Ok(v) => v,
            Err(r) => return r,
        }
    } else {
        None
    };
    let current_depth = if let Some(view) = &just_bought {
        view.batch_depth
    } else {
        if let Err(f) = check_batch_owner(meta.owner, &chain.wallet_eth, true) {
            return failure_response(f);
        }
        meta.depth
    };
    if depth <= current_depth {
        return json_error(
            StatusCode::BAD_REQUEST,
            format!(
                "invalid depth: the batch is already depth {current_depth}; a dilute must raise it"
            ),
        );
    }
    // `increaseDepth` also reverts on an expired batch (its balance is
    // used up: `remainingBalance` reads `0`), and on one whose balance,
    // halved per level gained, would fall under the contract's
    // per-chunk floor (`InsufficientBalance`). A just-bought batch
    // can't be expired, and a backend that hasn't seen it would revert
    // the read; its floor is left to the chain.
    if just_bought.is_none() {
        let remaining = match guarded(chain.reader.batch_remaining_balance(batch_id)).await {
            Ok(r) => r,
            Err(r) => return r,
        };
        if remaining == 0 {
            return json_error(
                StatusCode::BAD_REQUEST,
                "batch expired: its balance is used up, so it can't be diluted",
            );
        }
        let floor = match guarded(chain.reader.minimum_balance_per_chunk()).await {
            Ok(f) => f,
            Err(r) => return r,
        };
        // Both reads are as of the block the backend answered at;
        // `increaseDepth` runs a few blocks later, after each block's
        // payout (`lastPrice` per chunk) has come off the balance and
        // possibly after an oracle price update has raised the floor.
        // Check against that later state, not the read's.
        let price = match guarded(chain.reader.current_price()).await {
            Ok(p) => p,
            Err(r) => return r,
        };
        let levels = depth - current_depth;
        let after = diluted_balance(remaining, levels);
        if !dilute_clears_floor(remaining, levels, floor, price) {
            return json_error(
                StatusCode::BAD_REQUEST,
                format!(
                    "insufficient balance: diluting to depth {depth} leaves {after} PLUR per \
                     chunk, too close to the contract's minimum of {floor} to still clear it \
                     once the transaction lands; top the batch up first"
                ),
            );
        }
    }
    if let Err(r) = guarded_tx(w.dilute_batch(batch_id, depth)).await {
        return r;
    }
    drop(tx);
    // Bump the live issuer's depth so subsequent uploads use the larger
    // capacity. `immutable` is irrelevant for an existing issuer (the
    // register handler only updates depth when the batch is already
    // live), so pass `false`.
    if let Err(r) = register_batch(&handle, batch_id, depth, false, None).await {
        return r;
    }
    Json(BatchIdBody { batch_id: id }).into_response()
}

/// The per-chunk balance `increaseDepth` leaves a batch raised by
/// `levels`: the contract's `remainingBalance / 2^levels` (`0` once the
/// shift passes the value's width).
fn diluted_balance(remaining: u128, levels: u8) -> u128 {
    remaining.checked_shr(u32::from(levels)).unwrap_or(0)
}

/// Blocks of storage rent (`lastPrice` per chunk each) [`dilute_stamp`]
/// takes off a batch's balance before checking the floor: the
/// `increaseDepth` transaction executes after the balance read, by
/// which time per-block payout has lowered `remainingBalance`. Twelve
/// Gnosis blocks is a minute, room for a slow inclusion.
const DILUTE_MARGIN_BLOCKS: u128 = 12;

/// Headroom [`dilute_stamp`] adds on the contract's floor, as a divisor
/// (`floor / 256`, about 0.4%): `minimumInitialBalancePerChunk` is
/// `minimumValidityBlocks × lastPrice`, so an oracle price update
/// between the read and the transaction raises it. One update moves
/// the price by well under that, and fewer than one lands in
/// [`DILUTE_MARGIN_BLOCKS`].
const DILUTE_FLOOR_HEADROOM: u128 = 256;

/// Whether raising a batch by `levels` still clears the contract's
/// per-chunk `floor` once the transaction lands: the balance less
/// [`DILUTE_MARGIN_BLOCKS`] of payout at `price`, halved per level,
/// against the floor plus [`DILUTE_FLOOR_HEADROOM`].
fn dilute_clears_floor(remaining: u128, levels: u8, floor: u128, price: u128) -> bool {
    let at_execution = remaining.saturating_sub(price.saturating_mul(DILUTE_MARGIN_BLOCKS));
    let floor = floor.saturating_add(floor / DILUTE_FLOOR_HEADROOM);
    diluted_balance(at_execution, levels) >= floor
}

/// Waits before each re-read of a wallet balance that reads short of a
/// chequebook deposit: about two Gnosis blocks (5s each) in all, so a
/// backend a block or two behind the one that credited the wallet
/// catches up before the deposit is refused.
const DEPOSIT_BALANCE_RECHECKS: [Duration; 2] = [Duration::from_secs(5), Duration::from_secs(5)];

/// `POST /chequebook/deposit?amount=`. Funds the chequebook by
/// transferring xBZZ into it; returns the `transactionHash` (PLAN.md
/// D3). Freedom auto-deposits post-purchase. An amount of `0`, no
/// chequebook to deposit into, or an amount above the wallet's xBZZ
/// balance is a `400` and nothing is sent. A balance that reads short
/// is re-read for about two blocks first, so a lagging RPC backend
/// that hasn't seen the xBZZ just credited (a swap moments earlier)
/// doesn't refuse a deposit the chain would take.
pub async fn chequebook_deposit(
    State(handle): State<GatewayHandle>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let (chain, w) = match writer(&handle) {
        Ok(cw) => cw,
        Err(r) => return r,
    };
    let Some(_one_write) = chain.writes.try_begin() else {
        return busy();
    };
    let amount: u128 = match q.get("amount").map(|a| a.parse()) {
        Some(Ok(0)) => {
            return json_error(StatusCode::BAD_REQUEST, "amount must be more than 0 PLUR");
        }
        Some(Ok(a)) => a,
        Some(Err(_)) => {
            return json_error(StatusCode::BAD_REQUEST, "amount must be a decimal integer")
        }
        None => {
            return json_error(
                StatusCode::BAD_REQUEST,
                "missing required ?amount= query param",
            )
        }
    };
    // Same answer as `/chequebook/withdraw` without one; checked before
    // the balance so it isn't masked by an "out of funds". (The writer
    // checks again: the slot can change.)
    if chain.chequebook.get().is_none() {
        return json_error(
            StatusCode::BAD_REQUEST,
            "no chequebook configured to deposit into",
        );
    }
    // Held from the balance check through the receipt, so another
    // wallet transaction can't spend the xBZZ counted here (like the
    // buy's guard). An unaffordable transfer would revert on chain.
    let _tx = chain.tx_lock.lock().await;
    // A short read may only be a lagging RPC backend that hasn't seen
    // the block crediting the wallet (Freedom deposits right after a
    // swap/purchase), so read again across a block or two before the
    // definitive "out of funds".
    let mut rechecks = DEPOSIT_BALANCE_RECHECKS.iter();
    loop {
        let balance = match guarded(chain.reader.bzz_balance(chain.wallet_eth)).await {
            Ok(v) => v,
            Err(r) => return r,
        };
        if amount <= balance {
            break;
        }
        match rechecks.next() {
            Some(wait) => tokio::time::sleep(*wait).await,
            None => return json_error(StatusCode::BAD_REQUEST, "out of funds"),
        }
    }
    let tx = match guarded_tx(w.deposit_chequebook(amount)).await {
        Ok(h) => h,
        Err(r) => return r,
    };
    (
        StatusCode::CREATED,
        Json(TxHashBody {
            transaction_hash: format!("0x{}", hex::encode(tx)),
        }),
    )
        .into_response()
}

/// `POST /chequebook/withdraw?amount=` (bee's
/// `chequebookWithdrawHandler`). Moves `amount` xBZZ (PLUR) out of the
/// chequebook back to the node wallet; answers `200
/// {transactionHash}`. Never takes xBZZ that backs a cheque the node
/// already issued: an amount above the deposit less every issued cheque
/// (bee's `availableBalance`), or above the contract's liquid balance,
/// is a `400` and nothing is sent; while the node's issued total isn't
/// known (no ledger loaded for this chequebook, or one that lost its
/// figures) it's a `503`. The node stops signing cheques against the
/// amount before the transaction goes out, and gets the chequebook's
/// new funds once it confirms.
///
/// Spending-route guards like `POST /v0/settlement/deposit`: the
/// [`WriteGate`] (`409` while another write runs), the [`WalletTxLock`],
/// and (in the router) `cors::wallet_spend_guard`, which refuses
/// requests from web pages.
pub async fn chequebook_withdraw(
    State(handle): State<GatewayHandle>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let (chain, w) = match writer(&handle) {
        Ok(cw) => cw,
        Err(r) => return r,
    };
    let amount: u128 = match required(&q, "amount") {
        Ok(0) => {
            return json_error(StatusCode::BAD_REQUEST, "amount must be more than 0 PLUR");
        }
        Ok(a) => a,
        Err(r) => return r,
    };
    let Some(_one_write) = chain.writes.try_begin() else {
        return busy();
    };
    let tx = chain.tx_lock.lock().await;
    let withdrawn = tokio::time::timeout(
        CHAIN_TX_TIMEOUT,
        w.withdraw_chequebook(amount, handle.commands.clone()),
    )
    .await;
    drop(tx);
    match withdrawn {
        Ok(Ok(hash)) => Json(TxHashBody {
            transaction_hash: format!("0x{}", hex::encode(hash)),
        })
        .into_response(),
        Ok(Err(FundingFailure::Unsupported)) => json_error(
            StatusCode::NOT_IMPLEMENTED,
            "this node can't withdraw from its chequebook",
        ),
        Ok(Err(f)) => failure_response(f),
        Err(_) => json_error(StatusCode::GATEWAY_TIMEOUT, "chain transaction timed out"),
    }
}

// --- xDAI storage funding (`/v0/storage/*`, `/v0/settlement/deposit`) ---
//
// Ant-specific routes, namespaced under `/v0/` like `/v0/manifest`. They
// price and pay for storage from the node wallet's plain xDAI: the node
// swaps whatever xBZZ it lacks itself (`ant_chain::funding`). Amounts
// are decimal strings, PLUR for xBZZ and wei for xDAI.

/// Bound on a quote or deposit read: several RPC reads (price, pool,
/// balances, chequebook), so longer than one [`CHAIN_RPC_TIMEOUT`].
const FUNDING_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Bound on an xDAI-funded write. Each transaction takes up to 130 s
/// (a nonce read and a send of up to `ant_chain::RPC_REQUEST_TIMEOUT`,
/// 30 s, each, then the `Wallet`'s 60 s receipt wait plus
/// `ant_chain::tx::RECEIPT_POLL_TIMEOUT` for a receipt poll still open
/// at that deadline), possibly queued behind one more the node is
/// already sending; each of the flow's own reads (balances, pool price,
/// swap-helper code, the capped-swap dry run, chequebook checks) takes
/// up to 30 s, one after another. Worst cases:
///
/// - buy: 6 reads, then helper deploy, swap, approve, `createBatch`
///   (+1 queued): 180 s + 5 × 130 s = 830 s;
/// - extend: 7 reads (the batch's owner and depth, one `eth_call`
///   each, then the five before the swap), then helper deploy, swap,
///   approve, `topUp`, `increaseDepth` (+1 queued):
///   210 s + 6 × 130 s = 990 s;
/// - deposit top-up: 15 reads (deposit, wallet xBZZ, the chequebook
///   checks before the swap and again before the transfer, the swap's
///   four, the transfer's two balances, the closing deposit status),
///   then helper deploy, swap, transfer (+1 queued):
///   450 s + 4 × 130 s = 970 s.
///
/// 17 minutes (1020 s) holds the largest, so a slow-but-answering RPC
/// isn't cut mid-flow (#102).
const FUNDING_TX_TIMEOUT: Duration = Duration::from_mins(17);

#[allow(clippy::result_large_err)] // axum Response-as-Err, see lib.rs
async fn funding_call<F, T>(limit: Duration, timed_out: &str, fut: F) -> Result<T, Response>
where
    F: std::future::Future<Output = Result<T, FundingFailure>>,
{
    match tokio::time::timeout(limit, fut).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(f)) => Err(failure_response(f)),
        Err(_) => Err(json_error(StatusCode::GATEWAY_TIMEOUT, timed_out)),
    }
}

fn failure_response(f: FundingFailure) -> Response {
    match f {
        FundingFailure::Unsupported => json_error(
            StatusCode::NOT_IMPLEMENTED,
            "this node can't fund storage with xDAI",
        ),
        FundingFailure::Rejected(m) | FundingFailure::ChequebookRefused { message: m, .. } => {
            json_error(StatusCode::BAD_REQUEST, m)
        }
        FundingFailure::NotFound(m) => json_error(StatusCode::NOT_FOUND, m),
        // Chain error text may quote an RPC URL (and its API key).
        FundingFailure::Chain(m) => {
            json_error(StatusCode::BAD_GATEWAY, ant_chain::without_urls(&m))
        }
        FundingFailure::Unavailable(m) => json_error(StatusCode::SERVICE_UNAVAILABLE, m),
    }
}

/// `?name=` parsed as `T`, `None` when absent.
#[allow(clippy::result_large_err)]
fn param<T: std::str::FromStr>(
    q: &HashMap<String, String>,
    name: &str,
) -> Result<Option<T>, Response> {
    q.get(name)
        .map(|v| {
            v.trim()
                .parse()
                .map_err(|_| json_error(StatusCode::BAD_REQUEST, format!("invalid ?{name}=")))
        })
        .transpose()
}

/// The deposit routes' optional `?amount=<PLUR>`: a zero is refused.
#[allow(clippy::result_large_err)]
fn deposit_amount(q: &HashMap<String, String>) -> Result<Option<u128>, Response> {
    match param::<u128>(q, "amount")? {
        Some(0) => Err(json_error(
            StatusCode::BAD_REQUEST,
            "amount must be more than 0 PLUR",
        )),
        a => Ok(a),
    }
}

#[allow(clippy::result_large_err)]
fn required<T: std::str::FromStr>(q: &HashMap<String, String>, name: &str) -> Result<T, Response> {
    param(q, name)?.ok_or_else(|| {
        json_error(
            StatusCode::BAD_REQUEST,
            format!("missing required ?{name}= query param"),
        )
    })
}

/// A boolean flag given as `true`/`false`/`1`/`0`.
#[allow(clippy::result_large_err)]
fn flag(value: Option<&str>, name: &str, default: bool) -> Result<bool, Response> {
    match value.map(str::trim) {
        None => Ok(default),
        Some(v) if v.eq_ignore_ascii_case("true") || v == "1" => Ok(true),
        Some(v) if v.eq_ignore_ascii_case("false") || v == "0" => Ok(false),
        Some(_) => Err(json_error(
            StatusCode::BAD_REQUEST,
            format!("{name} must be true or false"),
        )),
    }
}

#[allow(clippy::result_large_err)]
fn valid_depth(depth: u8) -> Result<u8, Response> {
    if depth <= POSTAGE_BUCKET_DEPTH {
        return Err(json_error(StatusCode::BAD_REQUEST, "invalid depth"));
    }
    Ok(depth)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FundingBody {
    wallet_address: String,
    /// `null` when the balance couldn't be read: unknown, not empty.
    wallet_bzz_plur: Option<String>,
    /// `null` when the balance couldn't be read: unknown, not empty.
    wallet_xdai_wei: Option<String>,
    bzz_to_acquire_plur: String,
    swap_input_wei: String,
    gas_reserve_wei: String,
    xdai_required_wei: String,
    xdai_to_send_wei: String,
    sufficient_funds: bool,
}

impl FundingBody {
    fn of(wallet: [u8; 20], f: &FundingView) -> Self {
        Self {
            wallet_address: format!("0x{}", hex::encode(wallet)),
            wallet_bzz_plur: f.wallet_bzz.map(|v| v.to_string()),
            wallet_xdai_wei: f.wallet_xdai.map(|v| v.to_string()),
            bzz_to_acquire_plur: f.bzz_to_acquire.to_string(),
            swap_input_wei: f.swap_input_wei.to_string(),
            gas_reserve_wei: f.gas_reserve_wei.to_string(),
            xdai_required_wei: f.xdai_required_wei.to_string(),
            xdai_to_send_wei: f.xdai_to_send_wei.to_string(),
            sufficient_funds: f.sufficient,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QuoteBody {
    depth: u8,
    days: u64,
    amount_per_chunk: String,
    plan_cost_plur: String,
    settlement_deposit_plur: String,
    #[serde(flatten)]
    funding: FundingBody,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DepositBody {
    chequebook: Option<String>,
    managed: bool,
    deposit_plur: String,
    target_plur: String,
    shortfall_plur: String,
    needs_top_up: bool,
    #[serde(flatten)]
    funding: FundingBody,
}

fn deposit_response(wallet: [u8; 20], d: &DepositView) -> Response {
    Json(DepositBody {
        chequebook: d.chequebook.map(|cb| format!("0x{}", hex::encode(cb))),
        managed: d.managed,
        deposit_plur: d.deposited_plur.to_string(),
        target_plur: d.target_plur.to_string(),
        shortfall_plur: d.shortfall_plur.to_string(),
        needs_top_up: d.shortfall_plur > 0,
        funding: FundingBody::of(wallet, &d.funding),
    })
    .into_response()
}

/// `GET /v0/storage/quote?depth=&days=` prices a new plan;
/// `?batchId=&days=` prices extending a batch by `days`, and
/// `?batchId=&days=&depth=` resizing it to `depth` while keeping its
/// expiry plus `days` (which may be 0). No transaction is sent, and the
/// write gate isn't taken: a quote is answered during a buy too.
pub async fn storage_quote(
    State(handle): State<GatewayHandle>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let (chain, w) = match writer(&handle) {
        Ok(cw) => cw,
        Err(r) => return r,
    };
    let quote = async {
        let days: u64 = required(&q, "days")?;
        let depth = param::<u8>(&q, "depth")?.map(valid_depth).transpose()?;
        #[allow(clippy::result_large_err)] // axum Response-as-Err, see lib.rs
        let batch_id = q.get("batchId").map(|id| parse_batch_id(id)).transpose()?;
        let fut = async {
            match (batch_id, depth) {
                (Some(id), new_depth) => w.quote_extend(id, new_depth, days).await,
                (None, Some(depth)) => w.quote_plan(depth, days).await,
                (None, None) => Err(FundingFailure::Rejected(
                    "missing required ?depth= (new plan) or ?batchId= (extend)".into(),
                )),
            }
        };
        if days == 0 && (batch_id.is_none() || depth.is_none()) {
            return Err(json_error(
                StatusCode::BAD_REQUEST,
                "days must be at least 1 (0 only when resizing)",
            ));
        }
        funding_call(FUNDING_READ_TIMEOUT, "chain rpc request timed out", fut).await
    };
    match quote.await {
        Ok(v) => Json(QuoteBody {
            depth: v.depth,
            days: v.days,
            amount_per_chunk: v.amount_per_chunk.to_string(),
            plan_cost_plur: v.plan_cost_plur.to_string(),
            settlement_deposit_plur: v.deposit_due_plur.to_string(),
            funding: FundingBody::of(chain.wallet_eth, &v.funding),
        })
        .into_response(),
        Err(r) => r,
    }
}

/// `POST /v0/storage/buy?depth=&amountPerChunk=&maxXdaiWei=&immutable=`
/// buys a plan paid from the node wallet's xDAI (swapping for the xBZZ it
/// and the chequebook deposit need), registers it, and runs the same
/// after-buy settlement as `POST /stamps`. `immutable` defaults to
/// `true`, like bee. `amountPerChunk` comes from the matching quote, and
/// so does the required `maxXdaiWei`: its `swapInputWei`, the most xDAI
/// the swap may send. The swap is re-priced when it runs; one priced
/// above `maxXdaiWei` (the pool moved, or its read was forged) is a `400`
/// without the swap sent (#305; at most the one-time swap helper setup
/// has gone out, and the message says so).
pub async fn storage_buy(
    State(handle): State<GatewayHandle>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let (chain, w) = match writer(&handle) {
        Ok(cw) => cw,
        Err(r) => return r,
    };
    #[allow(clippy::result_large_err)] // axum Response-as-Err, see lib.rs
    let params = (|| {
        let depth = valid_depth(required(&q, "depth")?)?;
        let amount: u128 = required(&q, "amountPerChunk")?;
        let max_xdai: u128 = required(&q, "maxXdaiWei")?;
        let immutable = flag(q.get("immutable").map(String::as_str), "immutable", true)?;
        Ok::<_, Response>((depth, amount, max_xdai, immutable))
    })();
    let (depth, amount, max_xdai, immutable) = match params {
        Ok(p) => p,
        Err(r) => return r,
    };
    let Some(_one_write) = chain.writes.try_begin() else {
        return busy();
    };
    // Held from the balance reads through the last receipt, so the
    // embedder's background settlement can't spend the xBZZ counted
    // here; released before `bought` fires the after-buy hook, whose
    // settlement work takes it itself.
    let tx = chain.tx_lock.lock().await;
    let new = match funding_call(
        FUNDING_TX_TIMEOUT,
        "chain transaction timed out",
        w.buy_with_xdai(depth, amount, immutable, max_xdai),
    )
    .await
    {
        Ok(new) => new,
        Err(r) => return r,
    };
    drop(tx);
    bought(&handle, new, depth, immutable).await
}

/// `POST /v0/storage/extend?batchId=&amountPerChunk=&maxXdaiWei=[&depth=]`
/// tops a batch up paid from the node wallet's xDAI; with `depth`, then
/// resizes it and re-registers it at the new depth. `amountPerChunk` and
/// the required `maxXdaiWei` (its `swapInputWei`) come from the matching
/// quote (same `depth`), as for `POST /v0/storage/buy`.
pub async fn storage_extend(
    State(handle): State<GatewayHandle>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let (chain, w) = match writer(&handle) {
        Ok(cw) => cw,
        Err(r) => return r,
    };
    #[allow(clippy::result_large_err)] // axum Response-as-Err, see lib.rs
    let params = (|| {
        let batch_id = parse_batch_id(q.get("batchId").map_or("", String::as_str))?;
        let amount: u128 = required(&q, "amountPerChunk")?;
        let max_xdai: u128 = required(&q, "maxXdaiWei")?;
        let new_depth = param::<u8>(&q, "depth")?.map(valid_depth).transpose()?;
        Ok::<_, Response>((batch_id, amount, max_xdai, new_depth))
    })();
    let (batch_id, amount, max_xdai, new_depth) = match params {
        Ok(p) => p,
        Err(r) => return r,
    };
    let Some(_one_write) = chain.writes.try_begin() else {
        return busy();
    };
    let tx = chain.tx_lock.lock().await;
    let depth = match funding_call(
        FUNDING_TX_TIMEOUT,
        "chain transaction timed out",
        w.extend_with_xdai(batch_id, new_depth, amount, max_xdai),
    )
    .await
    {
        Ok(d) => d,
        Err(r) => return r,
    };
    drop(tx);
    if new_depth.is_some() {
        // Bump the live issuer's depth so uploads use the new capacity
        // (`immutable` is ignored for an existing issuer, see
        // `dilute_stamp`).
        if let Err(r) = register_batch(&handle, batch_id, depth, false, None).await {
            return r;
        }
    }
    Json(BatchIdBody {
        batch_id: hex::encode(batch_id),
    })
    .into_response()
}

/// `GET /v0/settlement/deposit`: the chequebook's settlement deposit and
/// what topping it up to its target takes, priced in xDAI. No
/// transaction is sent.
///
/// `?amount=<PLUR>` prices depositing that much more instead (the
/// funding figures; the rest still describes the deposit against its
/// target): the quote whose `swapInputWei` is the `maxXdaiWei` for
/// `POST /v0/settlement/deposit?amount=` with the same amount.
pub async fn settlement_deposit(
    State(handle): State<GatewayHandle>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let (chain, w) = match writer(&handle) {
        Ok(cw) => cw,
        Err(r) => return r,
    };
    let amount = match deposit_amount(&q) {
        Ok(a) => a,
        Err(r) => return r,
    };
    match funding_call(
        FUNDING_READ_TIMEOUT,
        "chain rpc request timed out",
        w.deposit_status(amount),
    )
    .await
    {
        Ok(d) => deposit_response(chain.wallet_eth, &d),
        Err(r) => r,
    }
}

/// `POST /v0/settlement/deposit` tops the chequebook's deposit up to
/// its target, paid from the node wallet's xDAI. A no-op when it's
/// already there. Returns the status afterwards.
///
/// `?amount=<PLUR>` deposits that much more instead, whatever the
/// target: a host topping up browsing credit beyond the node's default
/// deposit (`--chequebook-deposit-plur`). Same guards and the same
/// product flow (the xDAI→xBZZ swap covers only what the wallet lacks);
/// a missing, non-numeric or zero amount is a `400`.
///
/// `?maxXdaiWei=` is required: the most xDAI the swap may send, the
/// `swapInputWei` of the `GET /v0/settlement/deposit` (with the same
/// `amount`) the user approved, or `0` to forbid a swap and deposit only
/// xBZZ the wallet already holds. A swap the cap no longer covers (a price
/// move past what the quote's swap buffer absorbs) is a `400` without
/// the swap sent (#305; at most the one-time swap helper setup has gone
/// out, and the message says so).
///
/// The deposit and balances are read under the [`WalletTxLock`], so a
/// background top-up that just landed isn't paid twice. Nothing is
/// spent on a chequebook the chain rejects (`ant_chain::funding`); such
/// a refusal goes to [`GatewayHandle::on_chequebook_refused`] once the
/// lock is released, and the embedder decides whether it stands (and
/// switches settlement off) or is an RPC that hasn't seen its deploy.
pub async fn settlement_fund_deposit(
    State(handle): State<GatewayHandle>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let (chain, w) = match writer(&handle) {
        Ok(cw) => cw,
        Err(r) => return r,
    };
    let amount = match deposit_amount(&q) {
        Ok(a) => a,
        Err(r) => return r,
    };
    let max_xdai: u128 = match required(&q, "maxXdaiWei") {
        Ok(m) => m,
        Err(r) => return r,
    };
    let Some(_one_write) = chain.writes.try_begin() else {
        return busy();
    };
    let tx = chain.tx_lock.lock().await;
    let funded = tokio::time::timeout(
        FUNDING_TX_TIMEOUT,
        w.fund_deposit_with_xdai(amount, max_xdai),
    )
    .await;
    drop(tx);
    match funded {
        Ok(Ok(d)) => deposit_response(chain.wallet_eth, &d),
        Ok(Err(FundingFailure::ChequebookRefused {
            chequebook,
            refusal,
            message,
        })) => {
            let stands = match &handle.on_chequebook_refused {
                Some(hook) => hook(chequebook, refusal).await,
                None => true,
            };
            if stands {
                json_error(StatusCode::BAD_REQUEST, message)
            } else {
                json_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "the chain RPC hasn't caught up with this node's just-deployed chequebook \
                     yet; nothing was sent, try again in a few minutes",
                )
            }
        }
        Ok(Err(f)) => failure_response(f),
        Err(_) => json_error(StatusCode::GATEWAY_TIMEOUT, "chain transaction timed out"),
    }
}

#[cfg(test)]
mod dilute_floor_tests {
    use super::*;

    /// The margin binds exactly at its boundary: the balance less
    /// twelve blocks of payout, halved per level, must reach the floor
    /// plus its headroom.
    #[test]
    fn dilute_floor_check_keeps_a_payout_and_price_margin() {
        let (floor, price) = (256_000u128, 1_000u128);
        let need = (floor + floor / DILUTE_FLOOR_HEADROOM) * 4 + price * DILUTE_MARGIN_BLOCKS;
        assert!(dilute_clears_floor(need, 2, floor, price));
        assert!(!dilute_clears_floor(need - 1, 2, floor, price));
        // Clearing the bare floor at the read's block is not enough.
        assert!(diluted_balance(floor * 4, 2) >= floor);
        assert!(!dilute_clears_floor(floor * 4, 2, floor, price));
        // No underflow or overflow at the extremes.
        assert!(!dilute_clears_floor(0, 1, floor, u128::MAX));
        assert!(!dilute_clears_floor(u128::MAX, 255, floor, price));
    }
}

/// `POST /v0/storage/connect` body.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ConnectBody {
    batch_id: String,
    relay: Option<String>,
}

/// `POST /v0/storage/connect {"batchId", "relay"?}` (ant extension): adopt
/// a batch someone else paid for, such as a storage provider that bought it
/// for this node (freedom-browser#1404's `swarm_addBatch`). It must be owned
/// by the address this node signs stamps as ([`ChainContext::stamp_owner`]:
/// its wallet, or antd's `--postage-owner-key`) and not have run out; it is
/// then registered with its on-chain depth and bucket depth, so the node
/// stamps with it, and, with `relay`, bound to that relay (relay upload
/// mode, #345). Refuses web pages, like the spending routes.
///
/// A batch created (or diluted) fewer than [`CONNECT_FRESH_BLOCKS`]
/// blocks before the head, and not already registered, is registered as
/// just bought: `propagating` through the propagation window, as after
/// the node's own buy. The answer's `relay` is the
/// batch's binding after the call: the given one, or, without `relay` in
/// the body, whatever binding the batch already had (`null`: direct push).
/// The batch's age is read best-effort: a creation block or head that
/// fails, or stalls past [`CONNECT_AGE_TIMEOUT`], doesn't fail the
/// connect; only the owner and balance reads are required.
///
/// A malformed `relay` is refused (`400`) before anything is read or
/// registered. A batch whose owner reads as zero is re-read for up to
/// [`CONNECT_UNSEEN_REREADS`] × [`CONNECT_UNSEEN_DELAY`] before the route
/// answers `404`: the provider usually calls this seconds after its buy
/// landed, and the RPC backend that answers may not have that block yet.
pub async fn storage_connect(
    State(handle): State<GatewayHandle>,
    body: Result<Json<ConnectBody>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Ok(Json(body)) = body else {
        return json_error(
            StatusCode::BAD_REQUEST,
            "expected {\"batchId\": \"<64 hex>\", \"relay\"?: \"wss://…/chunks/stream\"}",
        );
    };
    let Some(batch_id) = hex::decode(body.batch_id.trim_start_matches("0x"))
        .ok()
        .and_then(|b| <[u8; 32]>::try_from(b).ok())
    else {
        return json_error(StatusCode::BAD_REQUEST, "invalid batchId");
    };
    // Check the relay before touching the chain or the node: a batch
    // registered without the relay it was meant for would upload by
    // pushing directly, which a token-less node can't pay for.
    if let Some(Err(e)) = body
        .relay
        .as_deref()
        .map(ant_retrieval::relay_client::validate_relay_url)
    {
        return json_error(StatusCode::BAD_REQUEST, e.to_string());
    }
    let Some(chain) = handle.chain() else {
        if handle.chain_state().is_none() {
            return crate::error::chain_initializing();
        }
        return json_error(StatusCode::NOT_IMPLEMENTED, "no chain RPC configured");
    };
    let mut rereads = 0;
    let (meta, remaining, created) = loop {
        let read = tokio::time::timeout(CHAIN_RPC_TIMEOUT, async {
            // The age reads get their own, shorter deadline: a read that
            // stalls rather than errors must not hold the attempt until
            // the outer timeout fires and fails the whole connect.
            // It counts from when they start, after the owner read, so a
            // slow owner read doesn't eat their budget, but is capped short
            // of the attempt's own bound, so they are still given up on
            // before it fires.
            let attempt_deadline = tokio::time::Instant::now() + CHAIN_RPC_TIMEOUT;
            let meta = chain.reader.batch_meta(batch_id).await?;
            if meta.owner == [0u8; 20] {
                return Ok::<_, String>((meta, 0, None));
            }
            let age_deadline = (tokio::time::Instant::now() + CONNECT_AGE_TIMEOUT)
                .min(attempt_deadline - CONNECT_AGE_MARGIN);
            let age_read = |fut| async move {
                tokio::time::timeout_at(age_deadline, fut)
                    .await
                    .unwrap_or_else(|_| Err("timed out".to_string()))
            };
            let (remaining, updated, head) = tokio::join!(
                chain.reader.batch_remaining_balance(batch_id),
                age_read(chain.reader.batch_last_updated_block(batch_id)),
                age_read(chain.reader.block_number()),
            );
            // The batch's age only decides how it is registered (see
            // `bought_at_block` below), so a failed or stalled read of it
            // doesn't fail the connect. Without its creation block, the batch
            // is taken as fresh, as of the head: at worst it reads
            // `propagating` for a minute, and uploads still go ahead.
            // Without the head, it is registered as an ordinary batch.
            let created = match (updated, head) {
                (Ok(updated), Ok(head)) => Some((updated, head)),
                (Err(e), Ok(head)) => {
                    tracing::warn!(target: "ant_gateway", error = %e, "batch connect: creation block unread; taking the batch as fresh");
                    Some((0, head))
                }
                (_, Err(e)) => {
                    tracing::warn!(target: "ant_gateway", error = %e, "batch connect: head block unread; taking the batch as settled");
                    None
                }
            };
            Ok((meta, remaining?, created))
        })
        .await;
        match read {
            Ok(Ok((meta, _, _))) if meta.owner == [0u8; 20] => {
                if rereads == CONNECT_UNSEEN_REREADS {
                    return json_error(
                        StatusCode::NOT_FOUND,
                        format!(
                            "batch not found on chain (still unseen after {}s; if it was \
                             bought moments ago, retry once the chain node has its block)",
                            (CONNECT_UNSEEN_DELAY * CONNECT_UNSEEN_REREADS).as_secs()
                        ),
                    );
                }
                rereads += 1;
                tokio::time::sleep(CONNECT_UNSEEN_DELAY).await;
            }
            Ok(Ok(r)) => break r,
            Ok(Err(e)) => {
                tracing::warn!(target: "ant_gateway", error = %e, "batch connect: chain read failed");
                return json_error(
                    StatusCode::BAD_GATEWAY,
                    "could not read the batch from the chain",
                );
            }
            Err(_) => {
                return json_error(StatusCode::GATEWAY_TIMEOUT, "reading the batch timed out");
            }
        }
    };
    // The node's stamps validate only for a batch owned by the key that
    // signs them: the wallet, or antd's legacy `--postage-owner-key`.
    let stamp_owner = chain.stamp_owner();
    if meta.owner != stamp_owner {
        return json_error(
            StatusCode::FORBIDDEN,
            format!(
                "batch is owned by 0x{}, not this node (0x{})",
                hex::encode(meta.owner),
                hex::encode(stamp_owner)
            ),
        );
    }
    if remaining == 0 {
        return json_error(StatusCode::GONE, "batch has expired");
    }
    // The node's current view of the batch, if it already stamps with
    // it: its relay binding, and whether this is a re-connect.
    let known = {
        let id = hex::encode(batch_id);
        match crate::stamps::fetch_postage_list(&handle).await {
            Ok(views) => views.into_iter().find(|v| {
                v.batch_id
                    .strip_prefix("0x")
                    .unwrap_or(&v.batch_id)
                    .eq_ignore_ascii_case(&id)
            }),
            Err(resp) => return resp,
        }
    };
    // A batch bought moments ago (the usual case: a worker buys it, then
    // the client connects it) hasn't reached the storers yet. Register it
    // as bought at its creation block, like the node's own buy, so it
    // reads unusable (`propagating`; uploads still go ahead) through the
    // propagation window and a push's failures in it ("not found
    // on-chain", exhausted peers) are waited out instead of failing. The
    // window runs from registration, so it can outlast the real one by
    // the block's age (under 70 s), and a batch diluted within the window
    // reads as fresh too. A batch the node
    // already stamps with is left alone: re-connecting it must not mark
    // a batch in use unusable. A zero creation block next to a non-zero
    // owner is a backend that hasn't caught up: fresh, as of the head. So
    // is a creation block that couldn't be read (see the read above).
    let bought_at_block = match created {
        Some((updated, head)) if known.is_none() => {
            if updated == 0 {
                Some(head)
            } else {
                (head.saturating_sub(updated) < CONNECT_FRESH_BLOCKS).then_some(updated)
            }
        }
        _ => None,
    };
    if let Err(resp) = register_batch_with(
        &handle,
        batch_id,
        meta.depth,
        meta.bucket_depth,
        meta.immutable,
        bought_at_block,
    )
    .await
    {
        return resp;
    }
    if let Some(relay) = &body.relay {
        let (ack_tx, ack_rx) = oneshot::channel::<ControlAck>();
        let cmd = ControlCommand::SetBatchRelay {
            batch_id,
            relay: Some(relay.clone()),
            ack: ack_tx,
        };
        if handle.commands.send(cmd).await.is_err() {
            return json_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "node loop is no longer accepting commands",
            );
        }
        // The batch is registered by now; every failure says so, so the
        // caller retries the relay (`PUT /v0/storage/{batch}/relay` or this
        // route again) rather than assuming nothing happened.
        match tokio::time::timeout(CHAIN_RPC_TIMEOUT, ack_rx).await {
            Ok(Ok(ControlAck::Ok { .. })) => {}
            Ok(Ok(ControlAck::Error { message })) => {
                return json_error(
                    crate::stamps::relay_error_status(&message),
                    format!("batch registered, but its relay was not set: {message}"),
                );
            }
            Ok(Ok(other)) => {
                return json_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("batch registered, but setting its relay got {other:?}"),
                );
            }
            Ok(Err(_)) | Err(_) => {
                return json_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "batch registered, but the node did not answer setting its relay",
                );
            }
        }
    }
    // Answer the batch's actual binding: without `relay` in the body an
    // earlier one is kept, and the caller reads `null` as direct push.
    let relay = body.relay.or_else(|| known.and_then(|v| v.relay));
    Json(serde_json::json!({
        "batchID": hex::encode(batch_id),
        "owner": hex::encode(meta.owner),
        "depth": meta.depth,
        "bucketDepth": meta.bucket_depth,
        "immutable": meta.immutable,
        "relay": relay,
    }))
    .into_response()
}
