//! EIP-155 raw transaction signing and Gnosis JSON-RPC submission.
//!
//! Built for the postage-stamp workflows in M3 Phase 8: BZZ
//! `approve()` followed by `PostageStamp.createBatch / topUp /
//! increaseDepth`. We avoid pulling in the full alloy / ethers stack
//! by implementing the narrowly-scoped subset we need:
//!
//! - Legacy (pre-EIP-1559) tx envelope; Gnosis still accepts these and
//!   bee's own tx layer (`pkg/transaction`) does the same.
//! - EIP-155 chain-id replay protection (`v = chain_id * 2 + 35 + recid`).
//! - Calldata builders for `IERC20.approve(address,uint256)` and the
//!   three `PostageStamp` write methods.
//! - Receipt polling (`eth_getTransactionReceipt`) with a configurable
//!   timeout and per-poll backoff so a stuck mempool surfaces as a
//!   structured error instead of hanging forever.
//!
//! The signing module re-uses `ant_crypto::sign_prehash`, which already
//! returns a 65-byte `r ‖ s ‖ v` signature over a raw digest — exactly
//! what RLP-encoded EIP-155 expects.

#[cfg(feature = "chain-rpc")]
use std::time::Duration;
#[cfg(feature = "chain-rpc")]
use tokio::time::Instant;

use ant_crypto::{sign_prehash, SECP256K1_SECRET_LEN};
use primitive_types::U256;
#[cfg(feature = "chain-rpc")]
use serde_json::json;
use sha3::{Digest, Keccak256};
use thiserror::Error;

#[cfg(feature = "chain-rpc")]
use crate::{ChainClient, RpcError};

/// Gnosis chain id (mainnet xDai). Used as the EIP-155 replay prefix
/// for every tx we sign here.
pub const GNOSIS_CHAIN_ID: u64 = 100;

/// Default gas price used when the operator doesn't pass one explicitly:
/// 2 gwei. Gnosis treats a flat 1 gwei minimum as the network floor;
/// 2 gwei keeps us above any rounding-up most validators do without
/// burning unnecessary xDAI.
pub const DEFAULT_GAS_PRICE_WEI: u64 = 2_000_000_000;

/// `approve` on the BZZ ERC-20: ~50 k gas, capped at 100 k.
pub const ERC20_APPROVE_GAS: u64 = 100_000;
/// Gas limit of `PostageStamp.createBatch`, and of `topUp` and
/// `increaseDepth` below: bee's floor for the same three writes
/// (`transaction.DefaultGasLimit`, bee `ea7b459d`).
///
/// Their cost is set by the contract's state, not by the caller. Each
/// one moves its batch in the contract's ordered batch tree
/// (`tree.remove` / `tree.insert`), whose writes depend on the tree's
/// size and shape, that is on how many batches are live; `createBatch`
/// and `increaseDepth` also sweep every batch that expired since the
/// last sweep (`expireLimited`). `topUp` took ~370 k when these limits
/// were first set, and 633,661 when issue #85 measured it on Gnosis,
/// past the 600 k it was then sent with. Bee keeps this floor under its
/// own estimate too, which can come up 200 k short one block later.
///
/// A limit only caps a transaction: a mined one pays for the gas it
/// used, except one that runs out, which pays for all of it.
pub const POSTAGE_CREATE_BATCH_GAS: u64 = 1_000_000;
/// Gas limit of `PostageStamp.topUp`; see [`POSTAGE_CREATE_BATCH_GAS`].
pub const POSTAGE_TOP_UP_GAS: u64 = 1_000_000;
/// Gas limit of `PostageStamp.increaseDepth`; see
/// [`POSTAGE_CREATE_BATCH_GAS`].
pub const POSTAGE_INCREASE_DEPTH_GAS: u64 = 1_000_000;
/// `Chequebook.cashChequeBeneficiary` gas limit — bee uses ~115k in
/// production; we round up to 200k so a cold paidOut slot or a
/// 0-balance fail still has runway.
pub const CHEQUEBOOK_CASH_GAS: u64 = 200_000;
/// `SimpleSwapFactory.deploySimpleSwap` gas limit. The factory does
/// a CREATE2 of the `SimpleSwap` proxy, calls `setIssuer` on it, and
/// flips a `deployedContracts[swap]` storage slot. Empirically
/// ~700 K on Gnosis; we cap at 1.5 M for headroom against future
/// EIP gas-cost bumps. A successful tx still only burns the actual
/// gas used, so over-capping costs nothing.
pub const FACTORY_DEPLOY_CHEQUEBOOK_GAS: u64 = 1_500_000;
/// Plain `IERC20.transfer(to, value)` to fund a freshly-deployed
/// chequebook. Same shape as `approve`, so 100 K is plenty.
pub const ERC20_TRANSFER_GAS: u64 = 100_000;
/// `SimpleSwap.withdraw` gas: an issuer check, a liquid-balance read and
/// one xBZZ transfer back to the issuer.
pub const CHEQUEBOOK_WITHDRAW_GAS: u64 = 150_000;
/// One-time CREATE2 deployment of the `BzzSwapHelper` (~1.2 KB of init
/// code) through the deterministic deployer. Empirically ~250 K; cap at
/// 600 K for headroom.
pub const SWAP_HELPER_DEPLOY_GAS: u64 = 600_000;
/// `BzzSwapHelper.swapXdaiForBzz`: WXDAI `deposit` + a single V3 pool
/// `swap` + ERC-20 transfer in the callback. Measured ~180 K; cap 400 K.
pub const SWAP_HELPER_SWAP_GAS: u64 = 400_000;

/// Creation bytecode for `contracts/BzzSwapHelper.sol`, compiled with
/// `solc --optimize`. Embedded so the node can self-deploy the helper
/// (via CREATE2) the first time anyone funds storage with xDAI. Keep in
/// sync with the committed `.bin` artifact; [`tests`] pins its hash.
pub const SWAP_HELPER_INITCODE_HEX: &str = include_str!("../../../contracts/BzzSwapHelper.bin");

/// `BzzSwapHelper.swapXdaiForBzz(address recipient, uint256 amountOutMin)`.
#[must_use]
pub fn swap_helper_calldata(recipient: &[u8; 20], amount_out_min: &U256) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 32 + 32);
    data.extend_from_slice(&keccak256(b"swapXdaiForBzz(address,uint256)")[0..4]);
    data.extend_from_slice(&pad_word_address(recipient));
    data.extend_from_slice(&u256_be_word(amount_out_min));
    data
}

/// Whether a successful `swapXdaiForBzz` dry run really ran the swap:
/// its `uint256 bzzOut` return word must be there and cover
/// `amount_out_min`. Empty output is what an `eth_call` to an address
/// with no code returns (a lagging RPC backend that doesn't see the
/// helper yet), not a passed check.
#[cfg(feature = "chain-rpc")]
pub(crate) fn check_swap_dry_run(out: &[u8], amount_out_min: U256) -> Result<(), crate::RpcError> {
    let Some(word) = out.get(..32) else {
        return Err(crate::RpcError::Decode(format!(
            "the swap dry run returned {} bytes, not the xBZZ it buys (is the swap helper \
             deployed on this RPC yet?)",
            out.len()
        )));
    };
    let bzz_out = U256::from_big_endian(word);
    if bzz_out < amount_out_min {
        return Err(crate::RpcError::Decode(format!(
            "the swap dry run buys {bzz_out} PLUR of xBZZ, less than the {amount_out_min} needed"
        )));
    }
    Ok(())
}

/// Salt used for the helper's CREATE2 deployment. Zero — the init code
/// already fully determines the address, and we only ever want one
/// canonical instance.
const SWAP_HELPER_SALT: [u8; 32] = [0u8; 32];

/// Decode a `0x`-prefixed 20-byte hex address constant. Panics on a
/// malformed literal — only ever called on our own `const` strings, so a
/// bad value is a build-time bug, not a runtime input.
fn decode_addr_const(s: &str) -> [u8; 20] {
    let s = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .unwrap_or(s);
    let mut out = [0u8; 20];
    hex::decode_to_slice(s, &mut out).expect("valid 20-byte address constant");
    out
}

/// The helper's creation bytecode as bytes.
#[must_use]
pub fn swap_helper_initcode() -> Vec<u8> {
    hex::decode(SWAP_HELPER_INITCODE_HEX.trim()).expect("valid helper initcode hex")
}

/// Deterministic address the `BzzSwapHelper` deploys to via the CREATE2
/// deployer: `keccak256(0xff ‖ deployer ‖ salt ‖ keccak256(initcode))[12..]`.
#[must_use]
pub fn swap_helper_address() -> [u8; 20] {
    let deployer = decode_addr_const(crate::CREATE2_DEPLOYER);
    let init_hash = keccak256(&swap_helper_initcode());
    let mut pre = Vec::with_capacity(1 + 20 + 32 + 32);
    pre.push(0xff);
    pre.extend_from_slice(&deployer);
    pre.extend_from_slice(&SWAP_HELPER_SALT);
    pre.extend_from_slice(&init_hash);
    let h = keccak256(&pre);
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&h[12..32]);
    addr
}

/// Calldata for the deterministic deployer: `salt(32) ‖ initcode`.
#[cfg(feature = "chain-rpc")]
#[must_use]
fn create2_deploy_calldata() -> Vec<u8> {
    let init = swap_helper_initcode();
    let mut data = Vec::with_capacity(32 + init.len());
    data.extend_from_slice(&SWAP_HELPER_SALT);
    data.extend_from_slice(&init);
    data
}

#[derive(Debug, Error)]
pub enum TxError {
    #[cfg(feature = "chain-rpc")]
    #[error("rpc: {0}")]
    Rpc(#[from] RpcError),
    #[error("crypto: {0}")]
    Crypto(#[from] ant_crypto::CryptoError),
    #[error("rlp: {0}")]
    Rlp(String),
    /// Mined, and failed: its receipt's status isn't `0x1`, so nothing
    /// the transaction would have done happened. A receipt doesn't say
    /// why, so the message reads the cause off `gas_used`, a heuristic:
    /// all of the gas limit used is out of gas (bee draws the same
    /// line); within 1/64 of it most likely is too, out of gas in a
    /// sub-call (a postage write's BZZ `transferFrom`), where EIP-150
    /// keeps back 1/64 of the gas for the caller, which then reverts.
    /// Anything less reads as a revert on the contract's checks, which
    /// hands back the gas it didn't use (issue #85).
    #[error("{}", reverted_message(receipt_status, *gas_used, *gas_limit))]
    Reverted {
        /// The receipt's `status` (`0x0`, or empty when it had none).
        receipt_status: String,
        /// The receipt's `gasUsed`, when it carried one.
        gas_used: Option<u64>,
        /// The gas limit the transaction was signed with: set for one
        /// sent through `Wallet`, `None` from a bare receipt wait.
        gas_limit: Option<u64>,
    },
    /// No receipt for a transaction that was sent, within the wait. "Sent"
    /// includes a send the RPC never answered (timed out, dropped): it
    /// may have reached a node all the same. It may still be mined: not a
    /// "nothing happened" answer, so a caller must not send the same
    /// write again on this error alone.
    /// `last_error` is the last receipt poll's transport error (without
    /// the RPC URL), when the RPC wasn't answering at the end (#253).
    /// `wait_secs` is the wait asked for; `waited_secs` how long it
    /// actually ran (up to `wait + RECEIPT_POLL_TIMEOUT` when a poll
    /// was still open at the deadline), which is what the message says.
    #[error(
        "transaction 0x{tx_hash} was sent but no receipt arrived within {waited_secs}s; it may \
         still be mined{}",
        last_error.as_ref().map_or_else(String::new, |e| format!(" (last receipt poll: {e})"))
    )]
    Timeout {
        tx_hash: String,
        wait_secs: u64,
        waited_secs: u64,
        last_error: Option<String>,
    },
    #[error("decode: {0}")]
    Decode(String),
    /// The receipt polled for the transaction we signed carries another
    /// (or no) `transactionHash`: its logs would describe someone else's
    /// tx (issue #284). An `eth_sendRawTransaction` answering another
    /// hash is not this error; the write waits on its own hash instead.
    #[error("{what} is {answered}, not the signed transaction 0x{sent}")]
    HashMismatch {
        what: &'static str,
        sent: String,
        answered: String,
    },
}

/// [`TxError::Reverted`]'s message: out of gas when the receipt shows
/// the whole gas limit used, most likely out of gas in a sub-call when
/// it shows all but the 1/64 EIP-150 keeps back for the caller, a plain
/// revert otherwise. A heuristic: see [`TxError::Reverted`].
fn reverted_message(status: &str, gas_used: Option<u64>, gas_limit: Option<u64>) -> String {
    match (gas_used, gas_limit) {
        (Some(used), Some(limit)) if used >= limit => format!(
            "transaction ran out of gas: used all of its {limit} gas limit (receipt status {status})"
        ),
        (Some(used), Some(limit)) if used >= limit - limit / 64 => format!(
            "transaction reverted after using {used} of its {limit} gas limit, most likely out \
             of gas in a contract call it made (receipt status {status})"
        ),
        _ => format!("transaction reverted: {status}"),
    }
}

/// Parameters that fully describe an EIP-155 legacy transaction.
#[derive(Debug, Clone)]
pub struct LegacyTx {
    pub nonce: u64,
    pub gas_price_wei: u64,
    pub gas_limit: u64,
    /// Recipient contract / address. `None` for contract creation —
    /// not supported by the workflows here, so always `Some` in this
    /// module's helpers.
    pub to: [u8; 20],
    pub value_wei: U256,
    pub data: Vec<u8>,
    pub chain_id: u64,
}

/// RLP-encode and sign `tx` with `secret`, returning the raw bytes
/// suitable for `eth_sendRawTransaction` and the keccak256 tx hash.
pub fn sign_legacy_tx(
    secret: &[u8; SECP256K1_SECRET_LEN],
    tx: &LegacyTx,
) -> Result<(Vec<u8>, [u8; 32]), TxError> {
    let signing_payload = rlp_encode_legacy(tx, /* signing */ true, /* sig */ None);
    let digest = keccak256(&signing_payload);

    let sig = sign_prehash(secret, &digest)?;
    let r = &sig[0..32];
    let s = &sig[32..64];
    // `sign_prehash` returns recid in {27, 28}. EIP-155 wants
    // v = chain_id * 2 + 35 + recid where recid is in {0, 1}.
    let recid = sig[64]
        .checked_sub(27)
        .ok_or_else(|| TxError::Decode(format!("invalid recovery id {} from signer", sig[64])))?;
    let v = tx
        .chain_id
        .saturating_mul(2)
        .saturating_add(35)
        .saturating_add(u64::from(recid));

    let raw = rlp_encode_legacy(
        tx,
        /* signing */ false,
        Some(SignatureBytes {
            v,
            r: r.try_into().unwrap(),
            s: s.try_into().unwrap(),
        }),
    );
    let tx_hash = keccak256(&raw);
    Ok((raw, tx_hash))
}

struct SignatureBytes {
    v: u64,
    r: [u8; 32],
    s: [u8; 32],
}

/// RLP-encode the transaction. When `signing` is true and `sig` is
/// `None`, emit the EIP-155 signing payload (nine fields, last three
/// being `[chain_id, 0, 0]`). When `sig` is `Some`, emit the final
/// signed envelope (nine fields, last three being `[v, r, s]`).
fn rlp_encode_legacy(tx: &LegacyTx, signing: bool, sig: Option<SignatureBytes>) -> Vec<u8> {
    let mut s = rlp::RlpStream::new_list(9);
    rlp_append_u64(&mut s, tx.nonce);
    rlp_append_u64(&mut s, tx.gas_price_wei);
    rlp_append_u64(&mut s, tx.gas_limit);
    s.append(&tx.to.as_ref());
    rlp_append_u256(&mut s, &tx.value_wei);
    s.append(&tx.data.as_slice());
    match (signing, sig) {
        (true, None) => {
            rlp_append_u64(&mut s, tx.chain_id);
            s.append_empty_data();
            s.append_empty_data();
        }
        (false, Some(sig)) => {
            rlp_append_u64(&mut s, sig.v);
            rlp_append_truncated_be(&mut s, &sig.r);
            rlp_append_truncated_be(&mut s, &sig.s);
        }
        _ => unreachable!("rlp_encode_legacy called with conflicting (signing, sig)"),
    }
    s.out().to_vec()
}

fn rlp_append_u64(s: &mut rlp::RlpStream, v: u64) {
    if v == 0 {
        s.append_empty_data();
    } else {
        let bytes = v.to_be_bytes();
        let off = bytes.iter().position(|&b| b != 0).unwrap_or(7);
        s.append(&&bytes[off..]);
    }
}

fn rlp_append_u256(s: &mut rlp::RlpStream, v: &U256) {
    if v.is_zero() {
        s.append_empty_data();
        return;
    }
    let buf = v.to_big_endian();
    let off = buf.iter().position(|&b| b != 0).unwrap_or(31);
    s.append(&&buf[off..]);
}

fn rlp_append_truncated_be(s: &mut rlp::RlpStream, v: &[u8; 32]) {
    let off = v.iter().position(|&b| b != 0).unwrap_or(31);
    s.append(&&v[off..]);
}

fn keccak256(data: &[u8]) -> [u8; 32] {
    let h = Keccak256::digest(data);
    let mut out = [0u8; 32];
    out.copy_from_slice(&h);
    out
}

// --- ABI calldata builders ---

/// `IERC20.approve(address spender, uint256 value)` calldata.
#[must_use]
pub fn erc20_approve_calldata(spender: &[u8; 20], value: &U256) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 32 + 32);
    data.extend_from_slice(&keccak256(b"approve(address,uint256)")[0..4]);
    data.extend_from_slice(&pad_word_address(spender));
    data.extend_from_slice(&u256_be_word(value));
    data
}

/// `IERC20.transfer(address to, uint256 value)` calldata. Used by
/// `Wallet::erc20_transfer` to fund a freshly-deployed chequebook
/// directly from the operator's wallet (the `SimpleSwap` contract
/// has no `deposit()` view; its `balance()` is just
/// `BZZ.balanceOf(swap)`, so a plain transfer is the funding path).
#[must_use]
pub fn erc20_transfer_calldata(to: &[u8; 20], value: &U256) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 32 + 32);
    data.extend_from_slice(&keccak256(b"transfer(address,uint256)")[0..4]);
    data.extend_from_slice(&pad_word_address(to));
    data.extend_from_slice(&u256_be_word(value));
    data
}

/// `PostageStamp.createBatch(address owner, uint256 initialBalancePerChunk,
///                           uint8 depth, uint8 bucketDepth, bytes32 nonce, bool immutableFlag)`.
#[must_use]
pub fn postage_create_batch_calldata(
    owner: &[u8; 20],
    initial_balance_per_chunk: &U256,
    depth: u8,
    bucket_depth: u8,
    nonce: &[u8; 32],
    immutable: bool,
) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 32 * 6);
    data.extend_from_slice(
        &keccak256(b"createBatch(address,uint256,uint8,uint8,bytes32,bool)")[0..4],
    );
    data.extend_from_slice(&pad_word_address(owner));
    data.extend_from_slice(&u256_be_word(initial_balance_per_chunk));
    data.extend_from_slice(&pad_word_u8(depth));
    data.extend_from_slice(&pad_word_u8(bucket_depth));
    data.extend_from_slice(nonce);
    data.extend_from_slice(&pad_word_bool(immutable));
    data
}

/// `PostageStamp.topUp(bytes32 batchId, uint256 topupAmountPerChunk)`.
#[must_use]
pub fn postage_top_up_calldata(batch_id: &[u8; 32], topup_per_chunk: &U256) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 32 + 32);
    data.extend_from_slice(&keccak256(b"topUp(bytes32,uint256)")[0..4]);
    data.extend_from_slice(batch_id);
    data.extend_from_slice(&u256_be_word(topup_per_chunk));
    data
}

/// `PostageStamp.increaseDepth(bytes32 batchId, uint8 newDepth)`.
#[must_use]
pub fn postage_increase_depth_calldata(batch_id: &[u8; 32], new_depth: u8) -> Vec<u8> {
    let mut data = Vec::with_capacity(4 + 32 + 32);
    data.extend_from_slice(&keccak256(b"increaseDepth(bytes32,uint8)")[0..4]);
    data.extend_from_slice(batch_id);
    data.extend_from_slice(&pad_word_u8(new_depth));
    data
}

/// 4-byte selector for the `BatchCreated` event (used by
/// `eth_getLogs` filtering when watching for our own create txs).
#[must_use]
pub fn batch_created_event_topic() -> [u8; 32] {
    keccak256(b"BatchCreated(bytes32,uint256,uint256,address,uint8,uint8,bool)")
}

fn pad_word_address(addr: &[u8; 20]) -> [u8; 32] {
    let mut w = [0u8; 32];
    w[12..32].copy_from_slice(addr);
    w
}

const fn pad_word_u8(v: u8) -> [u8; 32] {
    let mut w = [0u8; 32];
    w[31] = v;
    w
}

fn pad_word_bool(v: bool) -> [u8; 32] {
    pad_word_u8(u8::from(v))
}

fn u256_be_word(v: &U256) -> [u8; 32] {
    v.to_big_endian()
}

// --- RPC helpers (write side) ---

#[cfg(feature = "chain-rpc")]
impl ChainClient {
    /// Get the next nonce (`pending` block tag, so two back-to-back tx
    /// submissions don't collide on the same nonce).
    pub async fn eth_get_transaction_count_pending(
        &self,
        addr: &[u8; 20],
    ) -> Result<u64, RpcError> {
        let params = json!([format!("0x{}", hex::encode(addr)), "pending"]);
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1u64,
            "method": "eth_getTransactionCount",
            "params": params,
        });
        let v = self.rpc(&body).await?;
        if let Some(err) = crate::rpc_error_json(&v) {
            return Err(RpcError::Rpc(err));
        }
        let s = crate::rpc_result_str(&v)?;
        let s = s.strip_prefix("0x").unwrap_or(s);
        let s = if s.is_empty() { "0" } else { s };
        u64::from_str_radix(s, 16).map_err(|e| RpcError::Decode(e.to_string()))
    }

    /// Submit a pre-signed raw transaction. Returns the 32-byte tx hash
    /// the RPC answered with. That should be the one `sign_legacy_tx`
    /// already computed locally, but a broken or malicious relay can
    /// answer with any hash; [`Wallet`] compares the two and waits on
    /// its own (issue #284).
    pub async fn eth_send_raw_transaction(&self, raw: &[u8]) -> Result<[u8; 32], RpcError> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1u64,
            "method": "eth_sendRawTransaction",
            "params": [format!("0x{}", hex::encode(raw))],
        });
        let v = self.rpc(&body).await?;
        if let Some(err) = crate::rpc_error_json(&v) {
            return Err(RpcError::Rpc(err));
        }
        // Answered, but with no hash: not a refusal, so a `Decode` (the
        // transaction may be out), not the `Rpc` "missing result".
        let s = v
            .get("result")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| RpcError::Decode("eth_sendRawTransaction answered no hash".into()))?;
        let s = s.strip_prefix("0x").unwrap_or(s);
        let mut out = [0u8; 32];
        hex::decode_to_slice(s, &mut out).map_err(|e| RpcError::Decode(e.to_string()))?;
        Ok(out)
    }

    /// One-shot `eth_getTransactionReceipt`. Returns `Ok(None)` when the
    /// tx isn't mined yet (or is unknown to the node), `Ok(Some(_))`
    /// with the parsed logs once it is. Unlike [`Self::wait_for_receipt`]
    /// this does not poll and does not treat a reverted tx as an error —
    /// the recovery scan only reads logs from already-confirmed txs and
    /// just needs whatever events are present.
    pub async fn eth_get_transaction_receipt(
        &self,
        tx_hash: &[u8; 32],
    ) -> Result<Option<TxReceipt>, RpcError> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1u64,
            "method": "eth_getTransactionReceipt",
            "params": [format!("0x{}", hex::encode(tx_hash))],
        });
        let v = self.rpc(&body).await?;
        if let Some(err) = crate::rpc_error_json(&v) {
            return Err(RpcError::Rpc(err));
        }
        let Some(receipt) = v.get("result").filter(|r| !r.is_null()) else {
            return Ok(None);
        };
        let block_number = receipt
            .get("blockNumber")
            .and_then(|s| s.as_str())
            .unwrap_or("");
        let logs = receipt.get("logs").and_then(|l| l.as_array()).map_or_else(
            || Ok(Vec::new()),
            |arr| arr.iter().map(parse_log).collect::<Result<Vec<_>, _>>(),
        )?;
        Ok(Some(TxReceipt {
            tx_hash: *tx_hash,
            block_number: parse_hex_u64(block_number).unwrap_or(0),
            logs,
        }))
    }

    /// Poll `eth_getTransactionReceipt` until the receipt arrives or
    /// `wait` elapses. Returns the receipt as a structured `TxReceipt`;
    /// reverted txs become `TxError::Reverted` so a successful return
    /// always means the EVM accepted the tx. A receipt whose
    /// `transactionHash` is missing or isn't `tx_hash` is an error
    /// ([`TxError::HashMismatch`]), checked before its status: its logs
    /// would describe some other transaction (issue #284).
    ///
    /// The receipt read is idempotent and the transaction is already
    /// out, so a poll the RPC didn't answer (a transport error,
    /// [`RpcError::is_transport`]: a dropped keep-alive connection, a
    /// refused connect, a request cut at [`crate::RPC_REQUEST_TIMEOUT`],
    /// an unreadable or oversized body) says nothing about it: it is
    /// logged and counted as "not mined yet", and polling goes on until
    /// `wait` runs out (#253). A JSON-RPC error answer still fails at
    /// once.
    ///
    /// A slow poll is never thrown away while the wait has time left:
    /// its answer is taken whenever it comes, so a host transport that
    /// uses its full one-minute allowance still gets its receipt
    /// accepted. (A poll to the configured URL ends by itself at
    /// [`crate::RPC_REQUEST_TIMEOUT`], as a transport error.) Once the
    /// newest poll has been silent for [`RECEIPT_POLL_TIMEOUT`], a fresh
    /// one goes out *alongside* it (a hung keep-alive connection doesn't
    /// eat the whole wait), but only while no poll is parked in the host
    /// transport: that call runs on a blocking thread nothing can stop,
    /// so a wait never has more than one host call in flight. At most
    /// [`RECEIPT_POLLS_OPEN_MAX`] polls are open at once.
    ///
    /// No poll goes out after the deadline and the back-off sleep never
    /// passes it: a back-off that would has its poll sent at the
    /// deadline itself, so the end of the wait is polled too. A poll still open at the deadline (however early it
    /// went out) is heard for up to [`RECEIPT_POLL_TIMEOUT`] past it,
    /// so a slow host's answer that lands just after the deadline is
    /// still taken, and this returns within
    /// `wait + RECEIPT_POLL_TIMEOUT` whatever the RPC does. It only
    /// reads: nothing is ever sent again from here, and a
    /// [`TxError::Timeout`] means "sent, outcome unknown".
    pub async fn wait_for_receipt(
        &self,
        tx_hash: &[u8; 32],
        wait: Duration,
    ) -> Result<TxReceipt, TxError> {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use std::task::Poll;

        type Answer = Result<serde_json::Value, RpcError>;
        /// One receipt poll still waiting for its answer.
        struct Open<'a> {
            id: u64,
            sent_at: Instant,
            asking_host: Arc<AtomicBool>,
            answer: Pin<Box<dyn Future<Output = Answer> + Send + 'a>>,
        }
        /// The first open poll to answer, taken out of `open`.
        async fn first_answer(open: &mut Vec<Open<'_>>) -> (u64, Answer) {
            std::future::poll_fn(|cx| {
                for i in 0..open.len() {
                    if let Poll::Ready(answer) = open[i].answer.as_mut().poll(cx) {
                        return Poll::Ready((open.remove(i).id, answer));
                    }
                }
                Poll::Pending
            })
            .await
        }

        let hash = format!("0x{}", hex::encode(tx_hash));
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1u64,
            "method": "eth_getTransactionReceipt",
            "params": [hash],
        });
        let started = Instant::now();
        let deadline = started + wait;
        let mut delay = Duration::from_millis(500);
        let mut last_error = None;
        let mut open: Vec<Open<'_>> = Vec::new();
        let mut sent = 0u64;
        let mut newest_sent = started;
        // `Some(at)`: the newest poll has answered, send the next at
        // `at`. `None`: the newest poll is still open.
        let mut next_poll = Some(started);
        loop {
            let now = Instant::now();
            let host_busy = open.iter().any(|p| p.asking_host.load(Ordering::SeqCst));
            let due = match next_poll {
                Some(at) => now >= at,
                None => now >= newest_sent + RECEIPT_POLL_TIMEOUT && !host_busy,
            };
            // The back-off clamps the last poll to the deadline itself
            // (`now + delay.min(left)`), so a poll scheduled for it still
            // goes out once woken there (R5-F1); a silent poll is only
            // re-sent before the deadline.
            let in_time = next_poll.map_or(now < deadline, |at| at <= deadline);
            if due && (sent == 0 || in_time) {
                if next_poll.is_none() {
                    last_error = Some(format!(
                        "no answer within {}s",
                        RECEIPT_POLL_TIMEOUT.as_secs()
                    ));
                    tracing::warn!(
                        target: "ant_chain::tx",
                        tx = %hash,
                        "receipt poll has had no answer; polling again alongside it",
                    );
                }
                if open.len() >= RECEIPT_POLLS_OPEN_MAX {
                    // Only URL polls can be open here (see `host_busy`),
                    // and dropping one of those closes its request.
                    if let Some(i) = open
                        .iter()
                        .position(|p| !p.asking_host.load(Ordering::SeqCst))
                    {
                        open.remove(i);
                    }
                }
                let asking_host = Arc::new(AtomicBool::new(false));
                let flag = asking_host.clone();
                let body = &body;
                open.push(Open {
                    id: sent,
                    sent_at: now,
                    asking_host,
                    answer: Box::pin(async move { self.rpc_noting_host(body, &flag).await }),
                });
                sent += 1;
                newest_sent = now;
                next_poll = None;
            }
            // Any poll still open at the deadline is heard for up to
            // `RECEIPT_POLL_TIMEOUT` past it, however long ago it went
            // out and whether or not a newer one has answered since: a
            // slow answer landing just after the deadline is still taken
            // (R2-F1, R3-M1). With nothing open, the deadline is the end.
            let end = if open.is_empty() {
                deadline
            } else {
                deadline + RECEIPT_POLL_TIMEOUT
            };
            if now >= end {
                if let Some(latest) = open.iter().map(|p| p.sent_at).max() {
                    last_error = Some(format!(
                        "no answer within {}s",
                        now.saturating_duration_since(latest).as_secs()
                    ));
                }
                return Err(TxError::Timeout {
                    tx_hash: hex::encode(tx_hash),
                    wait_secs: wait.as_secs(),
                    waited_secs: now.saturating_duration_since(started).as_secs(),
                    last_error,
                });
            }
            let wake = match next_poll {
                // No poll goes out past the deadline: only the open
                // ones' answers (or the end) are left to wait for.
                _ if now >= deadline => end,
                Some(at) => at,
                None if now < newest_sent + RECEIPT_POLL_TIMEOUT => {
                    newest_sent + RECEIPT_POLL_TIMEOUT
                }
                // Silent long enough, but a host call is parked: look
                // again shortly (it may have moved on to the URL).
                None => now + Duration::from_secs(1),
            }
            .min(end);
            let answered = tokio::select! {
                answered = first_answer(&mut open), if !open.is_empty() => Some(answered),
                () = tokio::time::sleep_until(wake) => None,
            };
            let Some((id, answer)) = answered else {
                continue;
            };
            let newest = id + 1 == sent;
            match answer {
                Ok(v) => {
                    if let Some(err) = crate::rpc_error_json(&v) {
                        return Err(RpcError::Rpc(err).into());
                    }
                    if let Some(receipt) = v.get("result").filter(|r| !r.is_null()) {
                        return receipt_for(tx_hash, receipt);
                    }
                    if newest {
                        last_error = None;
                    }
                }
                Err(e) if e.is_transport() => {
                    // URL-free already (`RpcError::Http` drops it).
                    let e = e.to_string();
                    tracing::warn!(
                        target: "ant_chain::tx",
                        tx = %hash,
                        error = %e,
                        "receipt poll got no answer; the transaction is already sent, polling on",
                    );
                    last_error = Some(e);
                }
                Err(e) => return Err(e.into()),
            }
            if newest {
                let now = Instant::now();
                let left = deadline.saturating_duration_since(now);
                next_poll = Some(now + delay.min(left));
                delay = (delay * 2).min(Duration::from_secs(8));
            }
        }
    }
}

/// How long the newest receipt poll in
/// [`ChainClient::wait_for_receipt`] may stay silent before a fresh one
/// goes out alongside it (never thrown away while the wait has time
/// left). Also how far past its `wait` a receipt wait can run: a poll
/// still open at the deadline is heard this much longer.
#[cfg(feature = "chain-rpc")]
pub const RECEIPT_POLL_TIMEOUT: Duration = Duration::from_secs(10);

/// Most receipt polls one [`ChainClient::wait_for_receipt`] keeps open
/// at once; a fresh poll past it closes the oldest open URL request.
#[cfg(feature = "chain-rpc")]
pub const RECEIPT_POLLS_OPEN_MAX: usize = 4;

/// Check a `eth_getTransactionReceipt` result for `tx_hash` and turn it
/// into a [`TxReceipt`] (see [`ChainClient::wait_for_receipt`]).
#[cfg(feature = "chain-rpc")]
fn receipt_for(tx_hash: &[u8; 32], receipt: &serde_json::Value) -> Result<TxReceipt, TxError> {
    let answered = receipt
        .get("transactionHash")
        .and_then(|h| h.as_str())
        .unwrap_or("");
    if !answered.eq_ignore_ascii_case(&format!("0x{}", hex::encode(tx_hash))) {
        return Err(TxError::HashMismatch {
            what: "receipt transactionHash",
            sent: hex::encode(tx_hash),
            answered: answered.to_string(),
        });
    }
    let status = receipt.get("status").and_then(|s| s.as_str()).unwrap_or("");
    let block_number = receipt
        .get("blockNumber")
        .and_then(|s| s.as_str())
        .unwrap_or("");
    if status != "0x1" {
        return Err(TxError::Reverted {
            receipt_status: status.to_string(),
            gas_used: receipt
                .get("gasUsed")
                .and_then(|g| g.as_str())
                .and_then(parse_hex_u64),
            // A receipt doesn't carry it; `Wallet`'s send fills it in.
            gas_limit: None,
        });
    }
    let logs = receipt.get("logs").and_then(|l| l.as_array()).map_or_else(
        || Ok(Vec::new()),
        |arr| arr.iter().map(parse_log).collect::<Result<Vec<_>, _>>(),
    )?;
    Ok(TxReceipt {
        tx_hash: *tx_hash,
        block_number: parse_hex_u64(block_number).unwrap_or(0),
        logs,
    })
}

#[cfg(feature = "chain-rpc")]
fn parse_log(v: &serde_json::Value) -> Result<EventLog, RpcError> {
    let address_hex = v
        .get("address")
        .and_then(|a| a.as_str())
        .ok_or_else(|| RpcError::Decode("log missing address".into()))?
        .trim_start_matches("0x");
    let mut address = [0u8; 20];
    hex::decode_to_slice(address_hex, &mut address)
        .map_err(|e| RpcError::Decode(format!("address: {e}")))?;
    let topics = v
        .get("topics")
        .and_then(|t| t.as_array())
        .ok_or_else(|| RpcError::Decode("log missing topics".into()))?
        .iter()
        .map(|t| {
            let s = t
                .as_str()
                .ok_or_else(|| RpcError::Decode("non-string topic".into()))?;
            let s = s.trim_start_matches("0x");
            let mut out = [0u8; 32];
            hex::decode_to_slice(s, &mut out)
                .map_err(|e| RpcError::Decode(format!("topic: {e}")))?;
            Ok(out)
        })
        .collect::<Result<Vec<_>, RpcError>>()?;
    let data_hex = v
        .get("data")
        .and_then(|d| d.as_str())
        .unwrap_or("0x")
        .trim_start_matches("0x");
    let data = hex::decode(data_hex).map_err(|e| RpcError::Decode(format!("data: {e}")))?;
    Ok(EventLog {
        address,
        topics,
        data,
    })
}

#[cfg(feature = "chain-rpc")]
fn parse_hex_u64(s: &str) -> Option<u64> {
    let s = s.trim_start_matches("0x");
    let s = if s.is_empty() { "0" } else { s };
    u64::from_str_radix(s, 16).ok()
}

/// Decoded event log emitted by a tx we sent. Just enough fields to
/// pull `BatchCreated.batchId` out of a `createBatch` receipt — see
/// [`extract_created_batch_id`].
#[derive(Debug, Clone)]
pub struct EventLog {
    pub address: [u8; 20],
    pub topics: Vec<[u8; 32]>,
    pub data: Vec<u8>,
}

/// Tx receipt reduced to the fields the postage workflow needs:
/// confirmation block number plus all emitted logs.
#[derive(Debug, Clone)]
pub struct TxReceipt {
    pub tx_hash: [u8; 32],
    pub block_number: u64,
    pub logs: Vec<EventLog>,
}

/// Pull the new `batchId` out of a `createBatch` receipt by matching
/// the `BatchCreated` event topic and reading the batch id from
/// topic[1] (it's an indexed parameter). Only a log emitted by
/// `postage` (the `PostageStamp` contract the batch was bought from)
/// counts: any contract can emit a look-alike event in the same tx.
/// Returns `None` if no such event is in the receipt.
#[must_use]
pub fn extract_created_batch_id(receipt: &TxReceipt, postage: &[u8; 20]) -> Option<[u8; 32]> {
    let topic = batch_created_event_topic();
    receipt
        .logs
        .iter()
        .find(|l| &l.address == postage && l.topics.first() == Some(&topic) && l.topics.len() > 1)
        .map(|l| l.topics[1])
}

/// One-shot helper that holds a signing key + chain id and submits
/// signed txs against a [`ChainClient`]. The high-level methods
/// (`approve_bzz`, `create_batch`, `top_up`, `increase_depth`)
/// pipeline nonce-fetch → calldata → sign → send → wait so the
/// operator only deals with a `Result<TxReceipt, TxError>`.
///
/// The whole struct is `chain-rpc`-only — without that feature the
/// crate exposes only the offline tx-construction helpers
/// (`sign_legacy_tx`, RLP, calldata builders), which is all the iOS
/// download client needs.
#[cfg(feature = "chain-rpc")]
pub struct Wallet {
    secret: [u8; SECP256K1_SECRET_LEN],
    address: [u8; 20],
    chain_id: u64,
    /// Default per-tx confirmation cap. 60 s comfortably covers
    /// Gnosis's ~5 s block time even when the mempool is busy; bigger
    /// callers can override with [`Wallet::wait_for`]. A wait can run
    /// up to [`RECEIPT_POLL_TIMEOUT`] past it (its last poll).
    pub default_wait: Duration,
    /// Default gas price (wei). Set to [`DEFAULT_GAS_PRICE_WEI`]
    /// unless the operator has a reason to bid higher (chain
    /// congestion).
    pub default_gas_price_wei: u64,
}

#[cfg(feature = "chain-rpc")]
impl Wallet {
    /// Build a wallet from a 32-byte secret. Derives the Ethereum
    /// address locally so the operator can cross-check it before
    /// sending value-bearing txs.
    pub fn new(secret: [u8; SECP256K1_SECRET_LEN], chain_id: u64) -> Result<Self, TxError> {
        let sk = k256_signing_key(&secret)?;
        let vk = *sk.verifying_key();
        let address = ant_crypto::ethereum_address_from_public_key(&vk);
        Ok(Self {
            secret,
            address,
            chain_id,
            default_wait: Duration::from_mins(1),
            default_gas_price_wei: DEFAULT_GAS_PRICE_WEI,
        })
    }

    #[must_use]
    pub const fn address(&self) -> &[u8; 20] {
        &self.address
    }

    /// Override the default wait timeout.
    #[must_use]
    pub const fn wait_for(mut self, d: Duration) -> Self {
        self.default_wait = d;
        self
    }
}

#[cfg(feature = "chain-rpc")]
impl Wallet {
    /// `IERC20.approve(spender, value)` against `token`. Returns the
    /// receipt once the tx has confirmed. Use this before
    /// `create_batch` / `top_up` so the `PostageStamp` contract has
    /// permission to pull BZZ from the wallet.
    pub async fn approve_bzz(
        &self,
        client: &ChainClient,
        token: &[u8; 20],
        spender: &[u8; 20],
        value: U256,
    ) -> Result<TxReceipt, TxError> {
        self.send_signed(
            client,
            *token,
            erc20_approve_calldata(spender, &value),
            ERC20_APPROVE_GAS,
        )
        .await
    }

    /// `PostageStamp.createBatch(...)`. Returns the receipt; pull the
    /// new batch id with [`extract_created_batch_id`], passing the same
    /// `postage` address.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_batch(
        &self,
        client: &ChainClient,
        postage: &[u8; 20],
        owner: &[u8; 20],
        initial_balance_per_chunk: U256,
        depth: u8,
        bucket_depth: u8,
        nonce: &[u8; 32],
        immutable: bool,
    ) -> Result<TxReceipt, TxError> {
        let data = postage_create_batch_calldata(
            owner,
            &initial_balance_per_chunk,
            depth,
            bucket_depth,
            nonce,
            immutable,
        );
        self.send_signed(client, *postage, data, POSTAGE_CREATE_BATCH_GAS)
            .await
    }

    /// `PostageStamp.topUp(batchId, topupAmountPerChunk)`. Re-fills an
    /// existing batch's per-chunk balance, extending its TTL.
    pub async fn top_up(
        &self,
        client: &ChainClient,
        postage: &[u8; 20],
        batch_id: &[u8; 32],
        topup_per_chunk: U256,
    ) -> Result<TxReceipt, TxError> {
        let data = postage_top_up_calldata(batch_id, &topup_per_chunk);
        self.send_signed(client, *postage, data, POSTAGE_TOP_UP_GAS)
            .await
    }

    /// `PostageStamp.increaseDepth(batchId, newDepth)` (a.k.a "dilute").
    /// Doubles capacity per +1 of `new_depth`; halves the per-chunk
    /// balance because the same total cost now covers twice the
    /// chunks.
    pub async fn increase_depth(
        &self,
        client: &ChainClient,
        postage: &[u8; 20],
        batch_id: &[u8; 32],
        new_depth: u8,
    ) -> Result<TxReceipt, TxError> {
        let data = postage_increase_depth_calldata(batch_id, new_depth);
        self.send_signed(client, *postage, data, POSTAGE_INCREASE_DEPTH_GAS)
            .await
    }

    /// `Chequebook.cashChequeBeneficiary(recipient, cumulativePayout, sig)`.
    ///
    /// Submitter (`self.address`) **must equal** the beneficiary in
    /// the EIP-712 cheque digest, because the chequebook contract
    /// recomputes that digest with `msg.sender` as the beneficiary
    /// before recovering the issuer. Mismatch → `invalid signature`
    /// revert.
    pub async fn cash_cheque_beneficiary(
        &self,
        client: &ChainClient,
        chequebook: &[u8; 20],
        recipient: &[u8; 20],
        cumulative_payout: U256,
        signature: &[u8; 65],
    ) -> Result<TxReceipt, TxError> {
        let data = crate::chequebook::cash_cheque_beneficiary_calldata(
            recipient,
            cumulative_payout,
            signature,
        );
        self.send_signed(client, *chequebook, data, CHEQUEBOOK_CASH_GAS)
            .await
    }

    /// `SimpleSwapFactory.deploySimpleSwap(issuer, defaultHardDepositTimeoutDuration, salt)`.
    /// Returns the receipt; pull the new chequebook address with
    /// [`crate::chequebook::extract_deployed_chequebook`], passing the
    /// same `factory`. The
    /// wallet (`self`) just pays gas — the *issuer* baked into the
    /// chequebook is the `issuer` argument, which can be any EOA
    /// (so the operator can run cold-storage issuer keys without
    /// ever exposing them to a Gnosis RPC node).
    pub async fn deploy_chequebook(
        &self,
        client: &ChainClient,
        factory: &[u8; 20],
        issuer: &[u8; 20],
        default_hard_deposit_timeout: U256,
        salt: &[u8; 32],
    ) -> Result<TxReceipt, TxError> {
        let data = crate::chequebook::deploy_chequebook_calldata(
            issuer,
            default_hard_deposit_timeout,
            salt,
        );
        self.send_signed(client, *factory, data, FACTORY_DEPLOY_CHEQUEBOOK_GAS)
            .await
    }

    /// `IERC20.transfer(to, value)` against `token`. The chequebook
    /// `balance()` view just reads `BZZ.balanceOf(swap)`, so
    /// funding a chequebook is literally a token transfer.
    pub async fn erc20_transfer(
        &self,
        client: &ChainClient,
        token: &[u8; 20],
        to: &[u8; 20],
        value: U256,
    ) -> Result<TxReceipt, TxError> {
        self.send_signed(
            client,
            *token,
            erc20_transfer_calldata(to, &value),
            ERC20_TRANSFER_GAS,
        )
        .await
    }

    /// `SimpleSwap.withdraw(amount)` on `chequebook`: the contract sends
    /// `amount` xBZZ back to its issuer, which must be this wallet (it
    /// reverts otherwise, and above `liquidBalance()`). Use
    /// [`crate::chequebook_store::withdraw_from_chequebook`], which caps
    /// the amount at what issued cheques leave free, rather than this
    /// directly.
    pub async fn withdraw_from_chequebook(
        &self,
        client: &ChainClient,
        chequebook: &[u8; 20],
        amount: U256,
    ) -> Result<TxReceipt, TxError> {
        self.send_signed(
            client,
            *chequebook,
            crate::chequebook::chequebook_withdraw_calldata(amount),
            CHEQUEBOOK_WITHDRAW_GAS,
        )
        .await
    }

    async fn send_signed(
        &self,
        client: &ChainClient,
        to: [u8; 20],
        data: Vec<u8>,
        gas_limit: u64,
    ) -> Result<TxReceipt, TxError> {
        self.send_signed_value(client, to, data, gas_limit, U256::zero())
            .await
    }

    /// Like [`Self::send_signed`] but attaches native xDAI `value` — used
    /// for the swap helper, which is `payable` and wraps the attached
    /// xDAI into WXDAI before swapping.
    ///
    /// Holds [`sender_lock`] for this address from the nonce read until
    /// the receipt, so every transaction this process signs with one key
    /// goes out one after the other. Every request to the configured
    /// URL is bounded ([`crate::RPC_REQUEST_TIMEOUT`]), so a hung RPC
    /// releases the lock with an error; a host transport's `serve` is
    /// bounded by the host.
    ///
    /// The nonce is the RPC's pending count, or the one after the last
    /// transaction mined here when the count is behind it
    /// ([`UsedNonces`], issue #375).
    ///
    /// Once the signed transaction has been handed to the RPC, the only
    /// outcomes are its receipt or an error that doesn't say "not sent":
    /// a send that got no usable answer (timed out, dropped, unreadable)
    /// may have reached a node, so it is waited on like an answered one
    /// and ends in the receipt or [`TxError::Timeout`] ("may still be
    /// mined"), never in a plain error a caller could take as "nothing
    /// happened" and buy or deposit again on. Only a JSON-RPC error
    /// answer (the node's own verdict on it) or a failed connect returns
    /// at once.
    async fn send_signed_value(
        &self,
        client: &ChainClient,
        to: [u8; 20],
        data: Vec<u8>,
        gas_limit: u64,
        value: U256,
    ) -> Result<TxReceipt, TxError> {
        let lock = sender_lock(&self.address);
        let mut used_nonces = lock.lock().await;
        let counted = client
            .eth_get_transaction_count_pending(&self.address)
            .await?;
        let nonce = used_nonces.next(self.chain_id, counted);
        if nonce != counted {
            tracing::info!(
                target: "ant_chain::tx",
                counted,
                nonce,
                "the RPC's transaction count is behind the last transaction mined; counting on",
            );
        }
        let tx = LegacyTx {
            nonce,
            gas_price_wei: self.default_gas_price_wei,
            gas_limit,
            to,
            value_wei: value,
            data,
            chain_id: self.chain_id,
        };
        let (raw, tx_hash) = sign_legacy_tx(&self.secret, &tx)?;
        // Wait on the hash we computed, never on the one the RPC hands
        // back: a relay answering with some other mined tx's hash would
        // otherwise get that tx's receipt (and its logs: a chequebook
        // or batch that isn't ours) accepted as ours (issue #284).
        //
        // A different answer is not an error by itself: the signed tx
        // is already with the relay and may still be mined. Failing
        // here would report a write that lands as failed, and a retry
        // would spend a second time (a top-up re-reading its shortfall
        // before the first transfer shows) or orphan a deploy. Waiting
        // on our own hash is as safe as failing, since
        // `wait_for_receipt` only accepts a receipt whose
        // `transactionHash` is that hash.
        match client.eth_send_raw_transaction(&raw).await {
            Ok(answered) if answered != tx_hash => tracing::warn!(
                target: "ant_chain::tx",
                sent = %format!("0x{}", hex::encode(tx_hash)),
                answered = %format!("0x{}", hex::encode(answered)),
                "eth_sendRawTransaction answered another tx's hash; ignoring it and \
                 waiting on the hash we signed",
            ),
            Ok(_) => {}
            Err(e) if send_may_have_landed(&e) => tracing::warn!(
                target: "ant_chain::tx",
                tx = %format!("0x{}", hex::encode(tx_hash)),
                error = %e,
                "eth_sendRawTransaction got no usable answer; the transaction may be out, \
                 waiting on its receipt rather than reporting it unsent",
            ),
            Err(e) => return Err(e.into()),
        }
        let outcome = client.wait_for_receipt(&tx_hash, self.default_wait).await;
        // Only a receipt says the nonce is used, a reverted one's too.
        // After a `Timeout` it may never be, and counting past it would
        // hold up every later transaction.
        if matches!(outcome, Ok(_) | Err(TxError::Reverted { .. })) {
            used_nonces.mark_used(self.chain_id, nonce);
        }
        outcome.map_err(|e| match e {
            // Only the sender knows the limit the receipt's
            // `gasUsed` is measured against (issue #85).
            TxError::Reverted {
                receipt_status,
                gas_used,
                ..
            } => TxError::Reverted {
                receipt_status,
                gas_used,
                gas_limit: Some(gas_limit),
            },
            e => e,
        })
    }

    /// Ensure the `BzzSwapHelper` is deployed and return its (constant,
    /// CREATE2-derived) address. If no bytecode is present yet, deploy it
    /// once through the deterministic deployer — a one-time cost the first
    /// xDAI-funder pays; everyone afterwards reuses the same instance.
    /// The `bool` is whether this call sent that deploy, so a caller
    /// refusing the swap afterwards can say so instead of claiming
    /// nothing was sent.
    pub async fn ensure_swap_helper(
        &self,
        client: &ChainClient,
    ) -> Result<([u8; 20], bool), TxError> {
        let helper = swap_helper_address();
        let code = client
            .eth_get_code(&format!("0x{}", hex::encode(helper)))
            .await?;
        if !code.is_empty() {
            return Ok((helper, false));
        }
        let deployer = decode_addr_const(crate::CREATE2_DEPLOYER);
        self.send_signed(
            client,
            deployer,
            create2_deploy_calldata(),
            SWAP_HELPER_DEPLOY_GAS,
        )
        .await?;
        Ok((helper, true))
    }

    /// Swap `value` wei of native xDAI into xBZZ via the helper,
    /// delivering the xBZZ to `recipient` and reverting unless at least
    /// `amount_out_min` (PLUR) comes out.
    pub async fn swap_xdai_for_bzz(
        &self,
        client: &ChainClient,
        helper: &[u8; 20],
        recipient: &[u8; 20],
        value: U256,
        amount_out_min: U256,
    ) -> Result<TxReceipt, TxError> {
        let data = swap_helper_calldata(recipient, &amount_out_min);
        self.send_signed_value(client, *helper, data, SWAP_HELPER_SWAP_GAS, value)
            .await
    }

    /// Dry-run [`Self::swap_xdai_for_bzz`] with `eth_call` (same sender,
    /// value, calldata and gas limit) without sending anything. `Ok`
    /// when the swap would go through at the latest block; a would-be
    /// revert (`amountOutMin` not met) is an [`crate::RpcError::Rpc`].
    ///
    /// `Ok` also needs the call's `bzzOut` return word, at least
    /// `amount_out_min`. An `eth_call` to an address with no code
    /// succeeds with empty output, so a load-balanced RPC whose backend
    /// doesn't see the just-deployed helper yet would otherwise pass a
    /// swap it never ran. A missing or short answer is an
    /// [`crate::RpcError::Decode`]: the check couldn't be made.
    pub async fn simulate_swap_xdai_for_bzz(
        &self,
        client: &ChainClient,
        helper: &[u8; 20],
        recipient: &[u8; 20],
        value: u128,
        amount_out_min: U256,
    ) -> Result<(), crate::RpcError> {
        let data = swap_helper_calldata(recipient, &amount_out_min);
        let out = client
            .eth_call_value(&self.address, helper, &data, value, SWAP_HELPER_SWAP_GAS)
            .await?;
        check_swap_dry_run(&out, amount_out_min)
    }
}

/// Whether an `eth_sendRawTransaction` that failed with `e` should be
/// waited on as possibly sent. A JSON-RPC error answer is the node's own
/// verdict and is returned as is (as before #296), and a connect that
/// never got through sent nothing; a timeout, a dropped connection, or an
/// answer ant couldn't read or decode may all follow a node accepting it.
#[cfg(feature = "chain-rpc")]
fn send_may_have_landed(e: &RpcError) -> bool {
    match e {
        RpcError::Http(e) => !e.is_connect(),
        RpcError::Body(_) | RpcError::TooLarge(_) | RpcError::Decode(_) => true,
        RpcError::Rpc(_) => false,
    }
}

/// The lock every transaction signed by `address` holds from its nonce
/// read until its receipt.
///
/// The nonce comes from `eth_getTransactionCount(…, "pending")`. Two
/// transactions from one key sent concurrently can read the same value,
/// and the second is then rejected or replaces the first. That happened
/// when a stamp buy overlapped a chequebook deposit, or a second buy.
/// `antd` and `ant-ffi` both send from the node key through several
/// independent paths (gateway routes, after-buy settlement, the C API),
/// so the lock is process-wide and keyed by address rather than held by
/// one `Wallet` value. Waiting for the receipt, not just the broadcast,
/// also makes it rare that a load-balanced RPC whose nodes disagree
/// about the pending count hands out a nonce twice. [`UsedNonces`], which
/// the lock guards, catches a count that is behind that receipt.
///
/// It is the innermost of the node wallet's locks (after the gateway's
/// `WriteGate` and the embedder's `WalletTxLock`, which guard whole
/// read-then-write sequences rather than one send): nothing is taken
/// while it's held, so it can't deadlock with them. It also covers a
/// send that shares no `WalletTxLock`.
#[cfg(feature = "chain-rpc")]
fn sender_lock(address: &[u8; 20]) -> std::sync::Arc<tokio::sync::Mutex<UsedNonces>> {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock, PoisonError};

    type Locks = Mutex<HashMap<[u8; 20], Arc<tokio::sync::Mutex<UsedNonces>>>>;
    static LOCKS: OnceLock<Locks> = OnceLock::new();
    LOCKS
        .get_or_init(Locks::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(*address)
        .or_default()
        .clone()
}

/// How long [`UsedNonces`] overrules the RPC's count: long enough for a
/// server that is behind to catch up, and short enough not to skip for
/// long a nonce that is free again, after a reorg that lost the
/// transaction or a reset dev chain. A transaction sent in the meantime
/// isn't mined before that nonce is used again.
#[cfg(feature = "chain-rpc")]
const USED_NONCE_LIFETIME: Duration = Duration::from_mins(2);

/// The last nonce of one key that was used, per chain ID, and when its
/// receipt came.
///
/// Behind one RPC URL the receipt can come from a server that has the
/// block and the pending count right after it from one that hasn't: that
/// count still names the nonce just used. A transaction signed with it is
/// refused (`nonce too low`), or taken without an error and never mined,
/// and a purchase stops between its `approve` and its `createBatch`
/// (issue #375). It knows only what this process sent and saw mined: not
/// what another program sent with the key, nor a transaction whose
/// receipt never came.
#[cfg(feature = "chain-rpc")]
#[derive(Default)]
struct UsedNonces(std::collections::HashMap<u64, (u64, Instant)>);

#[cfg(feature = "chain-rpc")]
impl UsedNonces {
    /// The nonce to sign with when the RPC counts `counted`.
    fn next(&self, chain_id: u64, counted: u64) -> u64 {
        match self.0.get(&chain_id) {
            Some((used, at)) if at.elapsed() < USED_NONCE_LIFETIME => {
                counted.max(used.saturating_add(1))
            }
            _ => counted,
        }
    }

    fn mark_used(&mut self, chain_id: u64, nonce: u64) {
        self.0.insert(chain_id, (nonce, Instant::now()));
    }
}

#[cfg(any(feature = "chain-rpc", test))]
fn k256_signing_key(
    secret: &[u8; SECP256K1_SECRET_LEN],
) -> Result<k256::ecdsa::SigningKey, TxError> {
    k256::ecdsa::SigningKey::from_bytes(secret.into())
        .map_err(|e| TxError::Decode(format!("signing key from secret: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Selector for `transfer(address,uint256)` — well-known ERC-20
    /// constant `0xa9059cbb`. Catches any keccak-vs-keccak256 mistake
    /// in our calldata builders.
    #[test]
    fn keccak_selector_matches_known() {
        let sel = &keccak256(b"transfer(address,uint256)")[0..4];
        assert_eq!(hex::encode(sel), "a9059cbb");
    }

    /// The embedded `BzzSwapHelper` bytecode must hash to the same value
    /// it had when its CREATE2 address was computed — otherwise the node
    /// would deploy to / look for the wrong address. Pins both the init
    /// code hash and the resulting deterministic address (cross-checked
    /// against a live Gnosis CREATE2-deployer `eth_call`).
    #[test]
    fn swap_helper_address_is_pinned() {
        let init_hash = keccak256(&swap_helper_initcode());
        assert_eq!(
            hex::encode(init_hash),
            "3f1b4a8dd6abc44dbf26a787aa9f7828520af83754f4b04df70bd8ffc2c3ea3a",
            "helper bytecode changed — recompute the CREATE2 address"
        );
        assert_eq!(
            hex::encode(swap_helper_address()),
            "5f346eee2056edfae2a98e6675f63f34702c3f68",
        );
    }

    /// `swapXdaiForBzz(address,uint256)` selector matches the compiled
    /// dispatcher (`0x3b88d7af` in the helper's bytecode).
    #[test]
    fn swap_helper_selector() {
        let calldata = swap_helper_calldata(&[0u8; 20], &U256::zero());
        assert_eq!(hex::encode(&calldata[0..4]), "3b88d7af");
        assert_eq!(calldata.len(), 4 + 32 + 32);
    }

    /// `approve(address,uint256)` known selector `0x095ea7b3`.
    #[test]
    fn erc20_approve_selector() {
        let calldata = erc20_approve_calldata(&[0u8; 20], &U256::zero());
        assert_eq!(hex::encode(&calldata[0..4]), "095ea7b3");
        assert_eq!(calldata.len(), 4 + 32 + 32);
    }

    /// `createBatch(address,uint256,uint8,uint8,bytes32,bool)` —
    /// known selector verified against a live Gnosis `BatchCreated` tx
    /// (`0xc9e741a0…` at `PostageStamp` `0x45a1502382541Cd610CC9068e88727426b696293`):
    /// the tx input begins with `0x5239af71`, the keccak256-derived
    /// 4-byte selector for the canonical signature.
    #[test]
    fn create_batch_selector() {
        let calldata =
            postage_create_batch_calldata(&[0u8; 20], &U256::zero(), 17, 16, &[0u8; 32], true);
        assert_eq!(hex::encode(&calldata[0..4]), "5239af71");
        // 4 selector + 6 words.
        assert_eq!(calldata.len(), 4 + 32 * 6);
    }

    /// `topUp(bytes32,uint256)` known selector — used by bee's tx layer.
    /// Computed manually: keccak256("topUp(bytes32,uint256)")[0..4].
    #[test]
    fn top_up_selector_round_trip() {
        let want = &keccak256(b"topUp(bytes32,uint256)")[0..4];
        let calldata = postage_top_up_calldata(&[0u8; 32], &U256::from(1u64));
        assert_eq!(&calldata[0..4], want);
    }

    /// `increaseDepth(bytes32,uint8)` selector round-trip.
    #[test]
    fn increase_depth_selector_round_trip() {
        let want = &keccak256(b"increaseDepth(bytes32,uint8)")[0..4];
        let calldata = postage_increase_depth_calldata(&[0u8; 32], 18);
        assert_eq!(&calldata[0..4], want);
    }

    /// EIP-155 v computation: given Gnosis chain id 100 and recid 0,
    /// v should be 100 * 2 + 35 + 0 = 235. Validates the math without
    /// requiring a real RPC.
    #[test]
    fn eip155_v_computation() {
        // Build a tiny tx, sign it with a known key, decode v from the
        // signed envelope's RLP. We only verify v lives in the
        // EIP-155 range (235 or 236) — not the exact recid, since
        // that depends on the random k.
        let secret = [0x42u8; SECP256K1_SECRET_LEN];
        let tx = LegacyTx {
            nonce: 0,
            gas_price_wei: DEFAULT_GAS_PRICE_WEI,
            gas_limit: ERC20_APPROVE_GAS,
            to: [0x11u8; 20],
            value_wei: U256::zero(),
            data: vec![],
            chain_id: GNOSIS_CHAIN_ID,
        };
        let (raw, _hash) = sign_legacy_tx(&secret, &tx).unwrap();
        // Decode the outer RLP list and inspect the seventh field (v).
        let list: Vec<rlp::Rlp> = rlp::Rlp::new(&raw).into_iter().collect();
        assert_eq!(list.len(), 9);
        let v: u64 = list[6].as_val().unwrap();
        assert!(
            v == 235 || v == 236,
            "EIP-155 v for Gnosis must be in {{235, 236}}, got {v}",
        );
    }

    /// Round-trip the `BatchCreated` topic computation against a
    /// hex pulled from a live Gnosis `BatchCreated` log so a future
    /// signature change in the contract is caught immediately.
    /// Verified by `eth_getLogs` against `PostageStamp`
    /// `0x45a1502382541Cd610CC9068e88727426b696293` — the topic[0]
    /// of every observed `BatchCreated` event matches.
    #[test]
    fn batch_created_topic_matches_known() {
        let topic = batch_created_event_topic();
        assert_eq!(
            hex::encode(topic),
            "9b088e2c89b322a3c1d81515e1c88db3d386d022926f0e2d0b9b5813b7413d58",
        );
    }

    /// Sign a tx with a known key, then recover the signer from the
    /// outer (raw) RLP. Recovery must yield the same Ethereum address
    /// the wallet derives from the same secret. This exercises the
    /// full happy path of the signing pipeline (RLP, EIP-155 v
    /// compution, recid translation back to {0, 1}) end-to-end
    /// without needing a real RPC.
    #[test]
    fn round_trip_sign_then_recover() {
        let secret = [0x42u8; SECP256K1_SECRET_LEN];
        let want_addr = {
            let sk = k256_signing_key(&secret).unwrap();
            let vk = *sk.verifying_key();
            ant_crypto::ethereum_address_from_public_key(&vk)
        };

        let tx = LegacyTx {
            nonce: 7,
            gas_price_wei: DEFAULT_GAS_PRICE_WEI,
            gas_limit: ERC20_APPROVE_GAS,
            to: [0xaau8; 20],
            value_wei: U256::zero(),
            data: erc20_approve_calldata(&[0xbbu8; 20], &U256::from(123u64)),
            chain_id: GNOSIS_CHAIN_ID,
        };
        let signing_payload = rlp_encode_legacy(&tx, true, None);
        let digest = keccak256(&signing_payload);

        let (raw, _) = sign_legacy_tx(&secret, &tx).unwrap();

        // Decode the v / r / s out of the raw RLP envelope.
        let parsed: Vec<rlp::Rlp> = rlp::Rlp::new(&raw).into_iter().collect();
        assert_eq!(parsed.len(), 9);
        let v: u64 = parsed[6].as_val().unwrap();
        let r: Vec<u8> = parsed[7].as_val().unwrap();
        let s: Vec<u8> = parsed[8].as_val().unwrap();
        // Build a 65-byte sig in the {r, s, v=27|28} shape ant-crypto expects.
        let mut sig = [0u8; 65];
        sig[32 - r.len()..32].copy_from_slice(&r);
        sig[64 - s.len()..64].copy_from_slice(&s);
        // Reverse EIP-155: recid = v - chain_id*2 - 35; then add 27.
        let recid = (v - tx.chain_id * 2 - 35) as u8;
        sig[64] = recid + 27;

        let recovered = ant_crypto::recover_public_key_from_prehash(&sig, &digest).unwrap();
        let recovered_addr = ant_crypto::ethereum_address_from_public_key(&recovered);
        assert_eq!(recovered_addr, want_addr);
    }

    /// `extract_created_batch_id` pulls topic[1] when the topic[0] matches
    /// and the postage contract emitted the log.
    #[test]
    fn extract_batch_id_from_synthetic_receipt() {
        let postage = [0x45; 20];
        let mut topics = vec![batch_created_event_topic()];
        let mut want_batch = [0u8; 32];
        want_batch[0] = 0xab;
        want_batch[31] = 0xcd;
        topics.push(want_batch);
        let receipt = TxReceipt {
            tx_hash: [0u8; 32],
            block_number: 1,
            logs: vec![EventLog {
                address: postage,
                topics,
                data: vec![],
            }],
        };
        assert_eq!(
            extract_created_batch_id(&receipt, &postage),
            Some(want_batch)
        );
    }

    /// Issue #284 (d): a `BatchCreated` log some other contract emitted
    /// in the same tx is not our batch, even ahead of the real one.
    #[test]
    fn batch_id_from_a_non_postage_emitter_is_none() {
        let postage = [0x45; 20];
        let log = |address, batch| EventLog {
            address,
            topics: vec![batch_created_event_topic(), batch],
            data: vec![],
        };
        let decoy = TxReceipt {
            tx_hash: [0u8; 32],
            block_number: 1,
            logs: vec![log([0x66; 20], [0xee; 32])],
        };
        assert_eq!(extract_created_batch_id(&decoy, &postage), None);
        let both = TxReceipt {
            logs: vec![log([0x66; 20], [0xee; 32]), log(postage, [0x11; 32])],
            ..decoy
        };
        assert_eq!(extract_created_batch_id(&both, &postage), Some([0x11; 32]));
    }

    /// Two transactions from one key started at the same moment go out
    /// one after the other: the second reads its nonce only after the
    /// first is mined. Without [`sender_lock`] both read the same pending
    /// nonce, which is how a stamp buy and a chequebook deposit collided.
    #[cfg(feature = "chain-rpc")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn one_key_sends_one_transaction_at_a_time() {
        use crate::ChainTransport;
        use std::sync::{Arc, Mutex};

        /// Scripted chain: the pending nonce is the number of mined
        /// transactions, and each one is mined on its second receipt
        /// poll, so an unserialised sender has time to read a stale
        /// nonce.
        #[derive(Default)]
        struct Chain {
            events: Mutex<Vec<String>>,
            mined: Mutex<u64>,
            sent: Mutex<u64>,
            polls: Mutex<std::collections::HashMap<String, u32>>,
        }

        impl ChainTransport for Chain {
            fn serve(&self, request_json: &str) -> Option<String> {
                let req: serde_json::Value = serde_json::from_str(request_json).unwrap();
                let id = req["id"].clone();
                let result = match req["method"].as_str().unwrap() {
                    "eth_getTransactionCount" => {
                        let nonce = *self.mined.lock().unwrap();
                        self.events.lock().unwrap().push(format!("nonce {nonce}"));
                        json!(format!("0x{nonce:x}"))
                    }
                    "eth_sendRawTransaction" => {
                        let raw = hex::decode(&req["params"][0].as_str().unwrap()[2..]).unwrap();
                        *self.sent.lock().unwrap() += 1;
                        self.events.lock().unwrap().push("send".into());
                        json!(format!("0x{}", hex::encode(ant_crypto::keccak256(&raw))))
                    }
                    "eth_getTransactionReceipt" => {
                        let hash = req["params"][0].as_str().unwrap().to_string();
                        let mut polls = self.polls.lock().unwrap();
                        let n = polls.entry(hash.clone()).or_default();
                        *n += 1;
                        if *n < 2 {
                            serde_json::Value::Null
                        } else {
                            *self.mined.lock().unwrap() += 1;
                            self.events.lock().unwrap().push("mined".into());
                            json!({"transactionHash": hash, "status": "0x1",
                                "blockNumber": "0x1", "logs": []})
                        }
                    }
                    other => panic!("unscripted method {other}"),
                };
                Some(json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string())
            }
        }

        let chain = Arc::new(Chain::default());
        // An unroutable URL: a fall-through would fail loudly.
        let client = ChainClient::new("http://127.0.0.1:1").with_transport(Some(chain.clone()));
        let a = Wallet::new([9u8; 32], GNOSIS_CHAIN_ID).unwrap();
        let b = Wallet::new([9u8; 32], GNOSIS_CHAIN_ID).unwrap();
        let (ra, rb) = tokio::join!(
            a.approve_bzz(&client, &[1u8; 20], &[2u8; 20], U256::one()),
            b.erc20_transfer(&client, &[1u8; 20], &[3u8; 20], U256::one()),
        );
        ra.unwrap();
        rb.unwrap();

        let events = chain.events.lock().unwrap().clone();
        assert_eq!(
            events,
            ["nonce 0", "send", "mined", "nonce 1", "send", "mined"],
            "the second transaction must read its nonce after the first is mined",
        );
    }
}

/// A pending count that is behind the last transaction mined (issue #375).
#[cfg(all(test, feature = "chain-rpc"))]
mod used_nonce_tests {
    use super::*;
    use crate::ChainTransport;
    use std::sync::{Arc, Mutex};

    /// What becomes of the first transaction with a nonce. A later one
    /// with the same nonce is taken without an error and never mined.
    #[derive(Clone, Copy)]
    enum Fate {
        Mined,
        Reverted,
        Lost,
    }

    /// A chain whose count is always one transaction behind.
    struct Chain {
        fate: Fate,
        nonces: Mutex<Vec<u64>>,
        mined: Mutex<Vec<String>>,
    }

    impl ChainTransport for Chain {
        fn serve(&self, request_json: &str) -> Option<String> {
            let req: serde_json::Value = serde_json::from_str(request_json).unwrap();
            let mut mined = self.mined.lock().unwrap();
            let result = match req["method"].as_str().unwrap() {
                "eth_getTransactionCount" => json!(format!("0x{:x}", mined.len().max(1) - 1)),
                "eth_sendRawTransaction" => {
                    let raw = hex::decode(&req["params"][0].as_str().unwrap()[2..]).unwrap();
                    let nonce = rlp::Rlp::new(&raw).val_at(0).unwrap();
                    let hash = format!("0x{}", hex::encode(ant_crypto::keccak256(&raw)));
                    let mut nonces = self.nonces.lock().unwrap();
                    if !nonces.contains(&nonce) && !matches!(self.fate, Fate::Lost) {
                        mined.push(hash.clone());
                    }
                    nonces.push(nonce);
                    json!(hash)
                }
                "eth_getTransactionReceipt" => {
                    let hash = req["params"][0].as_str().unwrap().to_string();
                    let status = match self.fate {
                        Fate::Reverted => "0x0",
                        _ => "0x1",
                    };
                    if mined.contains(&hash) {
                        json!({"transactionHash": hash, "status": status,
                            "blockNumber": "0x1", "logs": []})
                    } else {
                        serde_json::Value::Null
                    }
                }
                other => panic!("unscripted method {other}"),
            };
            Some(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}).to_string())
        }
    }

    /// Two transactions one after the other: their results, and the
    /// nonces they went out with. `secret` is a key no other test in this
    /// crate sends from: what was used is remembered per key,
    /// process-wide.
    async fn send_two(
        fate: Fate,
        secret: u8,
        chain_id: u64,
    ) -> ([Result<TxReceipt, TxError>; 2], Vec<u64>) {
        let chain = Arc::new(Chain {
            fate,
            nonces: Mutex::default(),
            mined: Mutex::default(),
        });
        // An unroutable URL: a fall-through would fail loudly.
        let client = ChainClient::new("http://127.0.0.1:1").with_transport(Some(chain.clone()));
        let wallet = Wallet::new([secret; 32], chain_id)
            .unwrap()
            .wait_for(Duration::from_secs(1));
        let results = [
            wallet
                .approve_bzz(&client, &[1u8; 20], &[2u8; 20], U256::one())
                .await,
            wallet
                .erc20_transfer(&client, &[1u8; 20], &[3u8; 20], U256::one())
                .await,
        ];
        let nonces = chain.nonces.lock().unwrap().clone();
        (results, nonces)
    }

    #[tokio::test]
    async fn a_count_behind_a_mined_transaction_is_not_reused() {
        let ([first, second], nonces) = send_two(Fate::Mined, 0xa1, GNOSIS_CHAIN_ID).await;
        assert_eq!(nonces, [0, 1]);
        first.unwrap();
        second.unwrap();

        let (_, nonces) = send_two(Fate::Mined, 0xa1, 1).await;
        assert_eq!(nonces, [0, 1], "the key starts over on another chain");
    }

    /// A reverted transaction has used its nonce, too.
    #[tokio::test]
    async fn a_count_behind_a_reverted_transaction_is_not_reused() {
        let ([first, second], nonces) = send_two(Fate::Reverted, 0xa2, GNOSIS_CHAIN_ID).await;
        assert_eq!(nonces, [0, 1]);
        assert!(matches!(first, Err(TxError::Reverted { .. })), "{first:?}");
        assert!(
            matches!(second, Err(TxError::Reverted { .. })),
            "{second:?}"
        );
    }

    /// Nobody knows whether a transaction without a receipt will be
    /// mined. Counting past it would leave a gap nothing after it gets
    /// over, so the RPC's count stands.
    #[tokio::test]
    async fn a_transaction_without_a_receipt_leaves_the_count_alone() {
        let ([first, second], nonces) = send_two(Fate::Lost, 0xa3, GNOSIS_CHAIN_ID).await;
        assert_eq!(nonces, [0, 0]);
        assert!(matches!(first, Err(TxError::Timeout { .. })), "{first:?}");
        assert!(matches!(second, Err(TxError::Timeout { .. })), "{second:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_used_nonce_counts_for_its_chain_and_for_a_while() {
        let mut used = UsedNonces::default();
        assert_eq!(used.next(100, 4), 4);
        used.mark_used(100, 4);
        assert_eq!(used.next(100, 4), 5, "the server is behind");
        assert_eq!(used.next(100, 5), 5, "it has caught up");
        assert_eq!(used.next(100, 9), 9, "someone else sent with the key");
        assert_eq!(used.next(1, 4), 4, "another chain");
        tokio::time::advance(Duration::from_secs(119)).await;
        assert_eq!(used.next(100, 4), 5, "a server may take that long");
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(used.next(100, 4), 4, "the nonce must be free again");
    }
}

/// Receipt waits against a real HTTP stub for the configured RPC URL
/// (issue #253): a transport error on one receipt poll is "no answer
/// yet", never the end of the wait, and never a reason to send again.
#[cfg(all(test, feature = "chain-rpc"))]
mod receipt_wait_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// What the stub does with one request.
    enum Reply {
        /// Answer with this `result`.
        Result(serde_json::Value),
        /// Answer with this JSON-RPC `error`.
        Error(serde_json::Value),
        /// Read the request, then close the connection without a word:
        /// a keep-alive connection the server dropped under the client.
        Drop,
        /// Read the request and never answer.
        Hang,
        /// Answer with this `result`, but only after this long.
        After(Duration, serde_json::Value),
    }

    /// A scripted JSON-RPC server. `script` gets the request and, for a
    /// receipt poll, how many receipt polls came before it.
    struct Stub {
        url: String,
        sends: Arc<AtomicUsize>,
        polls: Arc<AtomicUsize>,
        methods: Arc<Mutex<Vec<String>>>,
    }

    type Script = dyn Fn(&serde_json::Value, usize) -> Reply + Send + Sync;

    async fn spawn_stub(script: Arc<Script>) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/rpc/secret-key", listener.local_addr().unwrap());
        let sends = Arc::new(AtomicUsize::new(0));
        let polls = Arc::new(AtomicUsize::new(0));
        let methods = Arc::new(Mutex::new(Vec::new()));
        let (s, p, m) = (sends.clone(), polls.clone(), methods.clone());
        tokio::spawn(async move {
            let mut hung = Vec::new();
            while let Ok((mut sock, _)) = listener.accept().await {
                let Some(req) = read_request(&mut sock).await else {
                    continue;
                };
                let method = req["method"].as_str().unwrap_or("?").to_string();
                m.lock().unwrap().push(method.clone());
                let reply = match method.as_str() {
                    "eth_sendRawTransaction" => {
                        s.fetch_add(1, Ordering::SeqCst);
                        script(&req, 0)
                    }
                    "eth_getTransactionReceipt" => script(&req, p.fetch_add(1, Ordering::SeqCst)),
                    _ => script(&req, 0),
                };
                let answer = match reply {
                    Reply::Result(result) => {
                        Some(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}))
                    }
                    Reply::Error(error) => {
                        Some(json!({"jsonrpc": "2.0", "id": req["id"], "error": error}))
                    }
                    Reply::Drop => None,
                    Reply::Hang => {
                        hung.push(sock);
                        continue;
                    }
                    Reply::After(after, result) => {
                        let answer = json!({"jsonrpc": "2.0", "id": req["id"], "result": result});
                        tokio::spawn(async move {
                            tokio::time::sleep(after).await;
                            let body = answer.to_string();
                            let out = format!(
                                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                                 content-length: {}\r\nconnection: close\r\n\r\n{body}",
                                body.len(),
                            );
                            let _ = sock.write_all(out.as_bytes()).await;
                            let _ = sock.flush().await;
                        });
                        continue;
                    }
                };
                // `Drop`: the socket closes here, unanswered.
                if let Some(answer) = answer {
                    let body = answer.to_string();
                    let out = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\n\
                         content-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len(),
                    );
                    let _ = sock.write_all(out.as_bytes()).await;
                    let _ = sock.flush().await;
                }
            }
        });
        Stub {
            url,
            sends,
            polls,
            methods,
        }
    }

    async fn read_request(sock: &mut tokio::net::TcpStream) -> Option<serde_json::Value> {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let body_at = loop {
            let n = sock.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&chunk[..n]);
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
        };
        let head = String::from_utf8_lossy(&buf[..body_at]).to_lowercase();
        let len: usize = head
            .split("content-length:")
            .nth(1)
            .and_then(|s| s.split("\r\n").next())
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0);
        while buf.len() < body_at + len {
            let n = sock.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        serde_json::from_slice(&buf[body_at..body_at + len]).ok()
    }

    fn mined(req: &serde_json::Value) -> Reply {
        Reply::Result(json!({
            "transactionHash": req["params"][0],
            "status": "0x1",
            "blockNumber": "0x10",
            "logs": [],
        }))
    }

    /// Answers the nonce and send reads a funding step makes before
    /// its receipt wait; `receipt` scripts the polls.
    fn chain(
        receipt: impl Fn(&serde_json::Value, usize) -> Reply + Send + Sync + 'static,
    ) -> Arc<Script> {
        Arc::new(move |req, n| match req["method"].as_str().unwrap() {
            "eth_getTransactionCount" => Reply::Result(json!("0x0")),
            "eth_sendRawTransaction" => {
                let raw = hex::decode(&req["params"][0].as_str().unwrap()[2..]).unwrap();
                Reply::Result(json!(format!("0x{}", hex::encode(keccak256(&raw)))))
            }
            "eth_getTransactionReceipt" => receipt(req, n),
            other => panic!("unscripted method {other}"),
        })
    }

    /// Freedom's keep-alive race (#253): pending, then a dropped
    /// connection, then the receipt. The wait carries on through the
    /// dropped poll and returns the receipt.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_receipt_poll_is_not_the_end_of_the_wait() {
        let stub = spawn_stub(chain(|req, n| match n {
            0 => Reply::Result(serde_json::Value::Null),
            1 | 2 => Reply::Drop,
            _ => mined(req),
        }))
        .await;
        let client = ChainClient::new(&stub.url);
        let hash = [0x11u8; 32];
        let receipt = client
            .wait_for_receipt(&hash, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(receipt.tx_hash, hash);
        assert_eq!(receipt.block_number, 0x10);
        assert_eq!(stub.polls.load(Ordering::SeqCst), 4);
    }

    /// A JSON-RPC error answer still fails at once: only a missing
    /// answer is retried.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_json_rpc_error_answer_still_fails_at_once() {
        let stub = spawn_stub(chain(|_, _| {
            Reply::Error(json!({"code": -32601, "message": "nope"}))
        }))
        .await;
        let err = ChainClient::new(&stub.url)
            .wait_for_receipt(&[0x22u8; 32], Duration::from_secs(30))
            .await
            .unwrap_err();
        assert!(matches!(err, TxError::Rpc(RpcError::Rpc(_))), "{err}");
        assert_eq!(stub.polls.load(Ordering::SeqCst), 1);
    }

    /// An RPC that is gone for the whole wait ends it at the deadline
    /// with [`TxError::Timeout`]: it names the hash, says the
    /// transaction may still be mined, and carries the last transport
    /// error without the RPC URL (which can hold an API key).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unreachable_rpc_times_out_at_the_deadline() {
        let stub = spawn_stub(chain(|_, _| Reply::Drop)).await;
        let client = ChainClient::new(&stub.url);
        let wait = Duration::from_secs(2);
        let started = std::time::Instant::now();
        let err = client
            .wait_for_receipt(&[0x33u8; 32], wait)
            .await
            .unwrap_err();
        let took = started.elapsed();
        let TxError::Timeout {
            ref tx_hash,
            wait_secs,
            waited_secs,
            ref last_error,
        } = err
        else {
            panic!("expected a timeout, got {err}");
        };
        assert_eq!(tx_hash, &hex::encode([0x33u8; 32]));
        assert_eq!(wait_secs, 2);
        assert!(waited_secs >= 2, "{waited_secs}");
        assert!(last_error.is_some());
        let shown = err.to_string();
        assert!(shown.contains("may still be mined"), "{shown}");
        assert!(!shown.contains("secret-key"), "{shown}");
        assert!(!shown.contains("127.0.0.1"), "{shown}");
        assert!(took >= wait, "{took:?}");
        assert!(took < wait + Duration::from_secs(2), "{took:?}");
        // Polled more than once: the first dropped poll didn't end it.
        assert!(stub.polls.load(Ordering::SeqCst) >= 3);
    }

    /// A URL that never answers a poll: a fresh poll goes out beside
    /// it, and the wait still ends within `wait + RECEIPT_POLL_TIMEOUT`
    /// (and with it the sender lock it runs under). A zero wait hears
    /// its one poll out for exactly that long. Paused clock over real
    /// sockets, so this asserts only what the client sees (R1-M2): the
    /// stub may not have read a request before time moves on.
    #[tokio::test(start_paused = true)]
    async fn a_hung_receipt_poll_ends_within_its_bound() {
        let stub = spawn_stub(chain(|_, _| Reply::Hang)).await;
        let client = ChainClient::new(&stub.url);
        for wait in [Duration::ZERO, Duration::from_secs(30)] {
            let started = tokio::time::Instant::now();
            let err = client
                .wait_for_receipt(&[0x44u8; 32], wait)
                .await
                .unwrap_err();
            let took = started.elapsed();
            let TxError::Timeout { ref last_error, .. } = err else {
                panic!("expected a timeout, got {err}");
            };
            assert!(
                last_error
                    .as_deref()
                    .is_some_and(|e| e.contains("no answer")),
                "{err}"
            );
            assert!(took >= wait, "{took:?}");
            assert!(took <= wait + RECEIPT_POLL_TIMEOUT, "{took:?}");
            if wait.is_zero() {
                assert_eq!(took, RECEIPT_POLL_TIMEOUT);
            }
        }
    }

    /// A hung keep-alive connection doesn't eat the wait: once the
    /// first poll has been silent for [`RECEIPT_POLL_TIMEOUT`], a fresh
    /// one goes out beside it and its receipt is taken. Real time (the
    /// stub must answer before the deadline), so this takes ~10 s.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hung_receipt_poll_gets_a_fresh_one_beside_it() {
        let stub = spawn_stub(chain(|req, n| match n {
            0 => Reply::Hang,
            _ => mined(req),
        }))
        .await;
        let started = std::time::Instant::now();
        let receipt = ChainClient::new(&stub.url)
            .wait_for_receipt(&[0x45u8; 32], Duration::from_secs(30))
            .await
            .unwrap();
        let took = started.elapsed();
        assert_eq!(receipt.block_number, 0x10);
        assert!(took >= RECEIPT_POLL_TIMEOUT, "{took:?}");
        assert!(
            took < RECEIPT_POLL_TIMEOUT + Duration::from_secs(5),
            "{took:?}"
        );
        assert_eq!(stub.polls.load(Ordering::SeqCst), 2);
    }

    /// A poll still open at the deadline is heard past it even when a
    /// newer poll has answered "not yet" since (R3-M1): the first poll
    /// is silent until 14 s, a second goes out beside it at 10 s and it
    /// and every later one says "pending", and the first's receipt,
    /// landing 2 s past a 12 s deadline, is taken. Real time (~14 s).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_early_poll_open_at_the_deadline_is_heard_past_it() {
        let stub = spawn_stub(chain(|req, n| match n {
            0 => match mined(req) {
                Reply::Result(r) => Reply::After(Duration::from_secs(14), r),
                _ => unreachable!(),
            },
            _ => Reply::Result(serde_json::Value::Null),
        }))
        .await;
        let started = std::time::Instant::now();
        let receipt = ChainClient::new(&stub.url)
            .wait_for_receipt(&[0x49u8; 32], Duration::from_secs(12))
            .await
            .unwrap();
        let took = started.elapsed();
        assert_eq!(receipt.block_number, 0x10);
        assert!(took >= Duration::from_secs(14), "{took:?}");
        assert!(
            took < Duration::from_secs(12) + RECEIPT_POLL_TIMEOUT,
            "{took:?}"
        );
        // The newest poll answered before the deadline: more than one went out.
        assert!(stub.polls.load(Ordering::SeqCst) >= 2);
    }

    /// A host transport whose receipt answers block until released,
    /// counting calls and the most it ever had in flight at once.
    struct SlowHost {
        entered: AtomicUsize,
        in_flight: AtomicUsize,
        most_in_flight: AtomicUsize,
        /// Calls left to answer "not mined yet" before the receipt.
        pending: AtomicUsize,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl crate::ChainTransport for SlowHost {
        fn serve(&self, request_json: &str) -> Option<String> {
            let req: serde_json::Value = serde_json::from_str(request_json).unwrap();
            assert_eq!(req["method"], "eth_getTransactionReceipt");
            self.entered.fetch_add(1, Ordering::SeqCst);
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_in_flight.fetch_max(now, Ordering::SeqCst);
            let _ = self.release.lock().unwrap().recv();
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            // One call at a time (asserted), so load-then-sub is fine.
            if self.pending.load(Ordering::SeqCst) > 0 {
                self.pending.fetch_sub(1, Ordering::SeqCst);
                return Some(
                    json!({"jsonrpc": "2.0", "id": req["id"], "result": null}).to_string(),
                );
            }
            let Reply::Result(result) = mined(&req) else {
                unreachable!()
            };
            Some(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}).to_string())
        }
    }

    fn slow_host() -> (Arc<SlowHost>, std::sync::mpsc::Sender<()>) {
        let (tx, rx) = std::sync::mpsc::channel();
        let host = Arc::new(SlowHost {
            entered: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            most_in_flight: AtomicUsize::new(0),
            pending: AtomicUsize::new(0),
            release: Mutex::new(rx),
        });
        (host, tx)
    }

    /// A parked `spawn_blocking` keeps the paused clock from
    /// auto-advancing, so move it by hand, a second at a time.
    async fn advance(by: Duration) {
        let step = Duration::from_secs(1);
        let mut left = by;
        while !left.is_zero() {
            tokio::time::advance(step.min(left)).await;
            left = left.saturating_sub(step);
            tokio::task::yield_now().await;
        }
    }

    /// Wait in real time (the paused clock stays put) until `done`, so
    /// a blocking host call has entered or returned before the test
    /// moves time on: on a loaded box that thread can lag (R1-M2).
    async fn settle(done: impl Fn() -> bool) {
        for _ in 0..10_000 {
            if done() {
                return;
            }
            tokio::task::yield_now().await;
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// A host transport may take up to a minute per call (its
    /// `ant_set_chain_transport` contract). A receipt it answers after
    /// 11 s, or after 55 s of a 60 s wait, is taken (R1-F1), and the
    /// wait never asks the host again while that call is parked.
    #[tokio::test(start_paused = true)]
    async fn a_slow_host_answer_is_taken_with_one_call_in_flight() {
        for (wait, answer_at) in [(25, 11), (60, 55)] {
            let (host, release) = slow_host();
            // An unroutable URL: a fall-through would fail loudly.
            let client = ChainClient::new("http://127.0.0.1:1").with_transport(Some(host.clone()));
            let started = tokio::time::Instant::now();
            let waiting = tokio::spawn(async move {
                client
                    .wait_for_receipt(&[0x46u8; 32], Duration::from_secs(wait))
                    .await
            });
            settle(|| host.entered.load(Ordering::SeqCst) == 1).await;
            advance(Duration::from_secs(answer_at)).await;
            release.send(()).unwrap();
            // Let the released call's answer reach the wait before time
            // moves on (it can't, pre-fix: a re-asked call stays parked).
            settle(|| waiting.is_finished()).await;
            // A wait that had re-asked the host would still have a call
            // parked here, so step the clock rather than just await.
            for _ in 0..wait + 20 {
                if waiting.is_finished() {
                    break;
                }
                advance(Duration::from_secs(1)).await;
            }
            // Unpark anything left so a failure can't hang the runtime.
            drop(release);
            let receipt = waiting.await.unwrap().unwrap();
            assert_eq!(receipt.block_number, 0x10);
            let took = started.elapsed();
            assert!(
                took >= Duration::from_secs(answer_at)
                    && took <= Duration::from_secs(answer_at + 1),
                "{took:?}"
            );
            assert_eq!(host.entered.load(Ordering::SeqCst), 1, "wait {wait}s");
            assert_eq!(host.most_in_flight.load(Ordering::SeqCst), 1);
        }
    }

    /// A host that takes 30 s per call, under the default 60 s wait:
    /// the first poll says "not yet" at 30 s, the second goes out at
    /// ~31 s and answers mined at 61 s, past the deadline. That answer
    /// is taken (R2-F1), not cut off at 60 s because the poll went out
    /// more than [`RECEIPT_POLL_TIMEOUT`] before the deadline.
    #[tokio::test(start_paused = true)]
    async fn a_slow_host_answer_just_past_the_deadline_is_taken() {
        let (host, release) = slow_host();
        host.pending.store(1, Ordering::SeqCst);
        let client = ChainClient::new("http://127.0.0.1:1").with_transport(Some(host.clone()));
        let wait = Duration::from_secs(60);
        let started = tokio::time::Instant::now();
        let waiting =
            tokio::spawn(async move { client.wait_for_receipt(&[0x48u8; 32], wait).await });
        settle(|| host.entered.load(Ordering::SeqCst) == 1).await;
        advance(Duration::from_secs(30)).await;
        release.send(()).unwrap();
        settle(|| host.in_flight.load(Ordering::SeqCst) == 0).await;
        // The back-off (500 ms) sends the second poll.
        while host.entered.load(Ordering::SeqCst) < 2 {
            assert!(!waiting.is_finished());
            advance(Duration::from_secs(1)).await;
            settle(|| host.entered.load(Ordering::SeqCst) == 2).await;
        }
        while started.elapsed() < wait + Duration::from_secs(1) {
            advance(Duration::from_secs(1)).await;
        }
        assert!(!waiting.is_finished(), "cut off at the deadline");
        release.send(()).unwrap();
        settle(|| waiting.is_finished()).await;
        drop(release);
        let receipt = waiting.await.unwrap().unwrap();
        assert_eq!(receipt.block_number, 0x10);
        assert_eq!(host.entered.load(Ordering::SeqCst), 2);
        assert_eq!(host.most_in_flight.load(Ordering::SeqCst), 1);
    }

    /// A host call still parked at the deadline is heard
    /// [`RECEIPT_POLL_TIMEOUT`] past it and then ends the wait, with
    /// that one call the only one ever made.
    #[tokio::test(start_paused = true)]
    async fn a_host_parked_past_the_deadline_times_out_once() {
        let (host, release) = slow_host();
        let client = ChainClient::new("http://127.0.0.1:1").with_transport(Some(host.clone()));
        let wait = Duration::from_secs(25);
        let waiting =
            tokio::spawn(async move { client.wait_for_receipt(&[0x47u8; 32], wait).await });
        let started = tokio::time::Instant::now();
        settle(|| host.entered.load(Ordering::SeqCst) == 1).await;
        while !waiting.is_finished() {
            assert!(started.elapsed() <= wait + RECEIPT_POLL_TIMEOUT);
            advance(Duration::from_secs(1)).await;
        }
        let took = started.elapsed();
        let err = waiting.await.unwrap().unwrap_err();
        let TxError::Timeout { ref last_error, .. } = err else {
            panic!("expected a timeout, got {err}");
        };
        assert_eq!(last_error.as_deref(), Some("no answer within 35s"), "{err}");
        // One duration in the message, the one the wait actually ran
        // (R5-M1), not the 25 s asked for beside the poll's 35 s.
        let shown = err.to_string();
        assert!(shown.contains("no receipt arrived within 35s"), "{shown}");
        assert!(!shown.contains("25s"), "{shown}");
        // Seen at the next one-second step.
        let end = wait + RECEIPT_POLL_TIMEOUT;
        assert!(
            took >= end && took <= end + Duration::from_secs(1),
            "{took:?}"
        );
        assert_eq!(host.entered.load(Ordering::SeqCst), 1);
        release.send(()).unwrap();
    }

    /// A host that answers every receipt poll at once: the back-off
    /// clamps the last poll to the deadline, and that poll goes out
    /// (R5-F1). Default 60 s wait polls at 0, 0.5, ..., 47.5, 55.5 and
    /// then at 60; a transaction mined at 57 s is taken there instead
    /// of timing out with the last 4.5 s unpolled. Same for a 10 s
    /// wait mined at 8 s. The wait still ends by the deadline.
    #[tokio::test(start_paused = true)]
    async fn the_poll_clamped_to_the_deadline_goes_out() {
        struct AtOnceHost {
            started: tokio::time::Instant,
            mined_at: Duration,
            polls: AtomicUsize,
        }
        impl crate::ChainTransport for AtOnceHost {
            fn serve(&self, request_json: &str) -> Option<String> {
                let req: serde_json::Value = serde_json::from_str(request_json).unwrap();
                self.polls.fetch_add(1, Ordering::SeqCst);
                let result = if self.started.elapsed() >= self.mined_at {
                    let Reply::Result(r) = mined(&req) else {
                        unreachable!()
                    };
                    r
                } else {
                    serde_json::Value::Null
                };
                Some(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}).to_string())
            }
        }
        for (wait, mined_at) in [(60, 57), (10, 8)] {
            let started = tokio::time::Instant::now();
            let host = Arc::new(AtOnceHost {
                started,
                mined_at: Duration::from_secs(mined_at),
                polls: AtomicUsize::new(0),
            });
            let client = ChainClient::new("http://127.0.0.1:1").with_transport(Some(host.clone()));
            let receipt = client
                .wait_for_receipt(&[0x4au8; 32], Duration::from_secs(wait))
                .await
                .unwrap_or_else(|e| panic!("wait {wait}s, mined at {mined_at}s: {e}"));
            assert_eq!(receipt.block_number, 0x10);
            assert_eq!(started.elapsed(), Duration::from_secs(wait), "wait {wait}s");
            assert!(host.polls.load(Ordering::SeqCst) >= 2);
        }
    }

    /// Through a real funding step (`top_up_batch`: approve, then
    /// `topUp`): dropped receipt polls under both transactions still
    /// complete the step, and each transaction is sent exactly once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_funding_step_survives_dropped_polls_and_sends_each_tx_once() {
        let stub = spawn_stub(chain(|req, n| {
            // Per transaction: pending, dropped, dropped, mined.
            match n % 4 {
                0 => Reply::Result(serde_json::Value::Null),
                1 | 2 => Reply::Drop,
                _ => mined(req),
            }
        }))
        .await;
        let client = ChainClient::new(&stub.url);
        let wallet = Wallet::new([0x53u8; 32], GNOSIS_CHAIN_ID).unwrap();
        let payer = crate::funding::Payer::gnosis(&client, &wallet);
        crate::funding::top_up_batch(&payer, &[7u8; 32], 17, 1_000)
            .await
            .unwrap();
        assert_eq!(stub.sends.load(Ordering::SeqCst), 2);
        assert_eq!(stub.polls.load(Ordering::SeqCst), 8);
    }

    /// The same step when the receipt never shows (the RPC drops every
    /// poll): it fails at the first transaction with a timeout, after
    /// sending it once, and never sends it again nor goes on to `topUp`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_timed_out_funding_step_never_sends_again() {
        let stub = spawn_stub(chain(|_, _| Reply::Drop)).await;
        let client = ChainClient::new(&stub.url);
        let wallet = Wallet::new([0x54u8; 32], GNOSIS_CHAIN_ID)
            .unwrap()
            .wait_for(Duration::from_secs(2));
        let payer = crate::funding::Payer::gnosis(&client, &wallet);
        let err = crate::funding::top_up_batch(&payer, &[7u8; 32], 17, 1_000)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                crate::funding::FundingError::Tx {
                    what: "authorise payment",
                    source: TxError::Timeout { .. },
                }
            ),
            "{err}"
        );
        assert_eq!(stub.sends.load(Ordering::SeqCst), 1);
        let methods = stub.methods.lock().unwrap().clone();
        assert_eq!(
            methods
                .iter()
                .filter(|m| m.as_str() != "eth_getTransactionReceipt")
                .collect::<Vec<_>>(),
            ["eth_getTransactionCount", "eth_sendRawTransaction"],
        );
    }

    /// Issue #296: a request the RPC never answers ends at the request
    /// timeout as a transport error, so a write stuck on its nonce read
    /// fails in bounded time and releases the per-key sender lock: the
    /// next transaction from the same key goes out and confirms.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hung_request_fails_bounded_and_releases_the_sender_lock() {
        let nonce_reads = Arc::new(AtomicUsize::new(0));
        let reads = nonce_reads.clone();
        let receipts = chain(|req, _| mined(req));
        let stub = spawn_stub(Arc::new(move |req, n| {
            if req["method"] == "eth_getTransactionCount"
                && reads.fetch_add(1, Ordering::SeqCst) == 0
            {
                return Reply::Hang;
            }
            receipts(req, n)
        }))
        .await;
        let client = ChainClient::new(&stub.url).with_request_timeout(Duration::from_secs(1));
        let wallet = Wallet::new([0x61u8; 32], GNOSIS_CHAIN_ID).unwrap();

        let started = std::time::Instant::now();
        let err = wallet
            .erc20_transfer(&client, &[1u8; 20], &[2u8; 20], U256::one())
            .await
            .unwrap_err();
        assert!(
            matches!(err, TxError::Rpc(RpcError::Http(ref e)) if e.is_timeout()),
            "{err}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{:?}",
            started.elapsed()
        );
        assert!(!err.to_string().contains("secret-key"), "{err}");
        assert_eq!(stub.sends.load(Ordering::SeqCst), 0, "nothing was sent");

        // The lock is free again: the same key's next transaction runs.
        let receipt = tokio::time::timeout(
            Duration::from_secs(10),
            Wallet::new([0x61u8; 32], GNOSIS_CHAIN_ID)
                .unwrap()
                .erc20_transfer(&client, &[1u8; 20], &[2u8; 20], U256::one()),
        )
        .await
        .expect("the sender lock was not released")
        .unwrap();
        assert_eq!(receipt.block_number, 0x10);
        assert_eq!(stub.sends.load(Ordering::SeqCst), 1);
    }

    /// A send whose answer never comes (cut at the request timeout) may
    /// still have reached a node: the write waits on the hash it signed
    /// and returns the receipt, having sent once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_timed_out_send_is_waited_on_not_reported_unsent() {
        let receipts = chain(|req, _| mined(req));
        let stub = spawn_stub(Arc::new(move |req, n| {
            if req["method"] == "eth_sendRawTransaction" {
                return Reply::Hang;
            }
            receipts(req, n)
        }))
        .await;
        let client = ChainClient::new(&stub.url).with_request_timeout(Duration::from_secs(1));
        let wallet = Wallet::new([0x62u8; 32], GNOSIS_CHAIN_ID).unwrap();
        let receipt = wallet
            .erc20_transfer(&client, &[1u8; 20], &[2u8; 20], U256::one())
            .await
            .unwrap();
        assert_eq!(receipt.block_number, 0x10);
        assert_eq!(stub.sends.load(Ordering::SeqCst), 1);
        assert!(stub.polls.load(Ordering::SeqCst) >= 1);
    }

    /// The same with a connection dropped instead of answered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dropped_send_is_waited_on_not_reported_unsent() {
        let receipts = chain(|req, _| mined(req));
        let stub = spawn_stub(Arc::new(move |req, n| {
            if req["method"] == "eth_sendRawTransaction" {
                return Reply::Drop;
            }
            receipts(req, n)
        }))
        .await;
        let client = ChainClient::new(&stub.url);
        let wallet = Wallet::new([0x63u8; 32], GNOSIS_CHAIN_ID).unwrap();
        wallet
            .erc20_transfer(&client, &[1u8; 20], &[2u8; 20], U256::one())
            .await
            .unwrap();
        assert_eq!(stub.sends.load(Ordering::SeqCst), 1);
    }

    /// A send refused with a JSON-RPC error answer still fails at once,
    /// without a receipt wait: the node said it didn't take it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_send_fails_at_once() {
        let receipts = chain(|req, _| mined(req));
        let stub = spawn_stub(Arc::new(move |req, n| {
            if req["method"] == "eth_sendRawTransaction" {
                return Reply::Error(json!({"code": -32000, "message": "nonce too low"}));
            }
            receipts(req, n)
        }))
        .await;
        let client = ChainClient::new(&stub.url);
        let wallet = Wallet::new([0x64u8; 32], GNOSIS_CHAIN_ID).unwrap();
        let err = wallet
            .erc20_transfer(&client, &[1u8; 20], &[2u8; 20], U256::one())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("nonce too low"), "{err}");
        assert_eq!(stub.polls.load(Ordering::SeqCst), 0);
    }

    /// Only a failed connect (nothing left) and a JSON-RPC answer skip the
    /// receipt wait after a failed send; a timed-out request may have
    /// reached the node.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_failed_connect_or_an_answer_reads_as_unsent() {
        let refused = ChainClient::new("http://127.0.0.1:1/rpc")
            .eth_send_raw_transaction(&[0u8; 8])
            .await
            .unwrap_err();
        assert!(!send_may_have_landed(&refused), "{refused}");

        let stub = spawn_stub(Arc::new(|_, _| Reply::Hang)).await;
        let timed_out = ChainClient::new(&stub.url)
            .with_request_timeout(Duration::from_secs(1))
            .eth_send_raw_transaction(&[0u8; 8])
            .await
            .unwrap_err();
        assert!(send_may_have_landed(&timed_out), "{timed_out}");

        assert!(!send_may_have_landed(&RpcError::Rpc(
            "nonce too low".into()
        )));
        assert!(send_may_have_landed(&RpcError::Body("not JSON".into())));
    }

    /// A buy step whose send times out and whose receipt never shows
    /// ends in [`TxError::Timeout`] ("may still be mined") after one
    /// send, and goes no further: never a plain error a caller could
    /// take as "nothing happened" and buy again on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_timed_out_send_with_no_receipt_never_sends_again() {
        let stub = spawn_stub(Arc::new(|req, _| match req["method"].as_str().unwrap() {
            "eth_getTransactionCount" => Reply::Result(json!("0x0")),
            "eth_sendRawTransaction" => Reply::Hang,
            _ => Reply::Result(serde_json::Value::Null),
        }))
        .await;
        let client = ChainClient::new(&stub.url).with_request_timeout(Duration::from_secs(1));
        let wallet = Wallet::new([0x65u8; 32], GNOSIS_CHAIN_ID)
            .unwrap()
            .wait_for(Duration::from_secs(2));
        let payer = crate::funding::Payer::gnosis(&client, &wallet);
        let err = crate::funding::buy_batch(&payer, 1_000, 17, true)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                crate::funding::FundingError::Tx {
                    what: "authorise payment",
                    source: TxError::Timeout { .. },
                }
            ),
            "{err}"
        );
        assert_eq!(stub.sends.load(Ordering::SeqCst), 1);
        let methods = stub.methods.lock().unwrap().clone();
        assert_eq!(
            methods
                .iter()
                .filter(|m| m.as_str() != "eth_getTransactionReceipt")
                .collect::<Vec<_>>(),
            ["eth_getTransactionCount", "eth_sendRawTransaction"],
        );
    }

    /// A receipt poll the RPC never answers is cut at the request
    /// timeout and polled again, well before the 10 s "poll alongside"
    /// would have kicked in.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_hung_receipt_poll_is_cut_at_the_request_timeout() {
        let stub = spawn_stub(chain(|req, n| match n {
            0 => Reply::Hang,
            _ => mined(req),
        }))
        .await;
        let client = ChainClient::new(&stub.url).with_request_timeout(Duration::from_secs(1));
        let started = std::time::Instant::now();
        client
            .wait_for_receipt(&[0x66u8; 32], Duration::from_secs(30))
            .await
            .unwrap();
        assert!(
            started.elapsed() < RECEIPT_POLL_TIMEOUT,
            "{:?}",
            started.elapsed()
        );
        assert_eq!(stub.polls.load(Ordering::SeqCst), 2);
    }
}

/// Gas limits of the `PostageStamp` writes, and how a failed receipt
/// reads (issue #85): against a scripted chain that charges gas by
/// call, the way the deployed contracts do.
#[cfg(all(test, feature = "chain-rpc"))]
mod gas_limit_tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    /// Decides a mined transaction from its selector and gas limit:
    /// whether it succeeded, and the gas it used.
    type Verdict = dyn Fn([u8; 4], u64) -> (bool, u64) + Send + Sync;

    /// A chain whose every mined transaction is judged by `verdict`. The
    /// selector and gas limit of each transaction ant signed are kept,
    /// in sending order.
    struct GasChain {
        verdict: Box<Verdict>,
        mined: Mutex<u64>,
        sent: Mutex<HashMap<String, ([u8; 4], u64)>>,
        limits: Mutex<Vec<([u8; 4], u64)>>,
    }

    impl GasChain {
        fn new(verdict: impl Fn([u8; 4], u64) -> (bool, u64) + Send + Sync + 'static) -> Arc<Self> {
            Arc::new(Self {
                verdict: Box::new(verdict),
                mined: Mutex::new(0),
                sent: Mutex::new(HashMap::new()),
                limits: Mutex::new(Vec::new()),
            })
        }

        /// A client that only this chain answers (the URL is unroutable).
        fn client(self: &Arc<Self>) -> ChainClient {
            ChainClient::new("http://127.0.0.1:1").with_transport(Some(self.clone()))
        }
    }

    impl crate::ChainTransport for GasChain {
        fn serve(&self, request_json: &str) -> Option<String> {
            let req: serde_json::Value = serde_json::from_str(request_json).unwrap();
            let method = req["method"].as_str().unwrap();
            let result = match method {
                "eth_getTransactionCount" => json!(format!("0x{:x}", *self.mined.lock().unwrap())),
                "eth_sendRawTransaction" => {
                    let raw = hex::decode(&req["params"][0].as_str().unwrap()[2..]).unwrap();
                    let tx = rlp::Rlp::new(&raw);
                    let gas_limit: u64 = tx.at(2).unwrap().as_val().unwrap();
                    let data = tx.at(5).unwrap().data().unwrap();
                    let selector: [u8; 4] = data[..4].try_into().unwrap();
                    let hash = format!("0x{}", hex::encode(keccak256(&raw)));
                    self.limits.lock().unwrap().push((selector, gas_limit));
                    self.sent
                        .lock()
                        .unwrap()
                        .insert(hash.clone(), (selector, gas_limit));
                    json!(hash)
                }
                // A write sends nothing else: the receipt poll is the rest.
                _ => {
                    assert_eq!(method, "eth_getTransactionReceipt", "unscripted method");
                    let hash = req["params"][0].as_str().unwrap();
                    let (selector, gas_limit) = self.sent.lock().unwrap()[hash];
                    let (ok, gas_used) = (self.verdict)(selector, gas_limit);
                    *self.mined.lock().unwrap() += 1;
                    json!({
                        "transactionHash": hash,
                        "status": if ok { "0x1" } else { "0x0" },
                        "gasUsed": format!("0x{gas_used:x}"),
                        "blockNumber": "0x1",
                        "logs": [],
                    })
                }
            };
            Some(json!({"jsonrpc": "2.0", "id": req["id"], "result": result}).to_string())
        }
    }

    /// Every call needs `gas`: a transaction given less runs out of gas,
    /// using all of its limit, as the EVM charges it.
    fn needs(gas: u64) -> impl Fn([u8; 4], u64) -> (bool, u64) + Send + Sync + 'static {
        move |_, limit| {
            if limit >= gas {
                (true, gas)
            } else {
                (false, limit)
            }
        }
    }

    const POSTAGE: [u8; 20] = [0x45; 20];
    const BATCH: [u8; 32] = [0xab; 32];

    /// Issue #85: `PostageStamp.topUp` needed 633,661 gas on Gnosis
    /// (`eth_estimateGas` at the parent block of the failed top-ups), and
    /// ant signed it with 600,000, so it ran out of gas, twice. A top-up
    /// that needs that much confirms.
    #[tokio::test]
    async fn a_top_up_needing_633661_gas_confirms() {
        let chain = GasChain::new(needs(633_661));
        let wallet = Wallet::new([0x85; 32], GNOSIS_CHAIN_ID).unwrap();
        let topped_up = wallet
            .top_up(
                &chain.client(),
                &POSTAGE,
                &BATCH,
                U256::from(53_125_632_001u64),
            )
            .await;
        assert!(topped_up.is_ok(), "{}", topped_up.unwrap_err());
    }

    /// Bee sends every `PostageStamp` write with at least 1,000,000 gas
    /// (`transaction.DefaultGasLimit`, bee `ea7b459d`): their cost moves
    /// with the contract's batch tree and its expired-batch sweep, and an
    /// estimate can be 200 k short one block later. ant's three postage
    /// writes carry at least as much.
    #[tokio::test]
    async fn postage_writes_carry_bees_gas_floor() {
        let chain = GasChain::new(needs(21_000));
        let client = chain.client();
        let wallet = Wallet::new([0x86; 32], GNOSIS_CHAIN_ID).unwrap();
        let owner = *wallet.address();
        wallet
            .create_batch(
                &client,
                &POSTAGE,
                &owner,
                U256::one(),
                20,
                16,
                &[1; 32],
                false,
            )
            .await
            .unwrap();
        wallet
            .top_up(&client, &POSTAGE, &BATCH, U256::one())
            .await
            .unwrap();
        wallet
            .increase_depth(&client, &POSTAGE, &BATCH, 21)
            .await
            .unwrap();
        let limits = chain.limits.lock().unwrap().clone();
        assert_eq!(limits.len(), 3);
        for (selector, limit) in limits {
            assert!(
                limit >= 1_000_000,
                "0x{} was signed with {limit} gas",
                hex::encode(selector)
            );
        }
    }

    /// A transaction that used every unit of its gas limit ran out of
    /// gas, and its error says so with the limit. #85 read 600,000 used
    /// of 600,000 as `transaction reverted: 0x0`, the same text as a
    /// revert on the contract's checks. It is still a
    /// [`TxError::Reverted`]: mined, failed, nothing moved.
    #[tokio::test]
    async fn an_out_of_gas_write_says_out_of_gas() {
        let chain = GasChain::new(needs(5_000_000));
        let wallet = Wallet::new([0x87; 32], GNOSIS_CHAIN_ID).unwrap();
        let err = wallet
            .top_up(&chain.client(), &POSTAGE, &BATCH, U256::one())
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "transaction ran out of gas: used all of its {POSTAGE_TOP_UP_GAS} gas limit \
                 (receipt status 0x0)"
            )
        );
        assert!(matches!(err, TxError::Reverted { .. }), "{err:?}");
    }

    /// Out of gas inside a sub-call (the postage contract's BZZ
    /// `transferFrom`): EIP-150 keeps 1/64 of the gas back for the
    /// caller, which then reverts, so the receipt shows a little under
    /// the limit used. It still reads as out of gas, not a bare revert.
    #[tokio::test]
    async fn an_out_of_gas_sub_call_says_out_of_gas() {
        let chain = GasChain::new(|_, limit| (false, limit - limit / 64 + 1_000));
        let wallet = Wallet::new([0x89; 32], GNOSIS_CHAIN_ID).unwrap();
        let err = wallet
            .top_up(&chain.client(), &POSTAGE, &BATCH, U256::one())
            .await
            .unwrap_err();
        let used = POSTAGE_TOP_UP_GAS - POSTAGE_TOP_UP_GAS / 64 + 1_000;
        assert_eq!(
            err.to_string(),
            format!(
                "transaction reverted after using {used} of its {POSTAGE_TOP_UP_GAS} gas limit, \
                 most likely out of gas in a contract call it made (receipt status 0x0)"
            )
        );
        assert!(matches!(err, TxError::Reverted { .. }), "{err:?}");
    }

    /// Where the lines fall: all of the limit, within 1/64 of it, and
    /// below that or with no limit/receipt figure to compare.
    #[test]
    fn reverted_message_draws_its_lines_at_the_limit_and_one_64th() {
        let limit = 1_000_000;
        assert!(reverted_message("0x0", Some(limit), Some(limit)).contains("ran out of gas"));
        assert!(
            reverted_message("0x0", Some(limit - limit / 64), Some(limit))
                .contains("most likely out of gas")
        );
        assert_eq!(
            reverted_message("0x0", Some(limit - limit / 64 - 1), Some(limit)),
            "transaction reverted: 0x0"
        );
        assert_eq!(
            reverted_message("0x0", Some(limit), None),
            "transaction reverted: 0x0"
        );
        assert_eq!(
            reverted_message("0x0", None, Some(limit)),
            "transaction reverted: 0x0"
        );
    }

    /// A transaction the contract's checks revert hands back the gas it
    /// didn't use: a revert, not out of gas.
    #[tokio::test]
    async fn a_revert_with_gas_left_is_not_out_of_gas() {
        let chain = GasChain::new(|_, _| (false, 30_000));
        let wallet = Wallet::new([0x88; 32], GNOSIS_CHAIN_ID).unwrap();
        let err = wallet
            .top_up(&chain.client(), &POSTAGE, &BATCH, U256::one())
            .await
            .unwrap_err();
        assert_eq!(err.to_string(), "transaction reverted: 0x0");
    }
}
