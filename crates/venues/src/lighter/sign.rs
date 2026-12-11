//! Pure-Rust Lighter / RH Lighter L2 transaction signer (zero external DLL).
//!
//! Signs Lighter L2 transactions (`CreateOrder`, `CancelOrder`, `CancelAllOrders`,
//! `UpdateLeverage`) and private API/WS `AuthToken`s natively using:
//! - Poseidon2 over the Goldilocks field (`poseidon-hash`) matching `lighter-go`'s
//!   `types/txtypes/*.go` element layouts.
//! - Schnorr over the ECgFp5 curve (`goldilocks-crypto`) with hedged OS-random +
//!   SHA3-512 nonce derivation and an in-memory duplicate-nonce guard so a nonce
//!   can never be reused (reusing a Schnorr nonce reveals the API private key).

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine;
use goldilocks_crypto::{Goldilocks, ScalarField, sign_hashed_message};
use num_bigint::BigUint;
use poseidon_hash::hash_to_quintic_extension;
use rand::RngCore;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use sha3::{Digest, Sha3_256, Sha3_512};
use zeroize::Zeroize;

/// Lighter L2 transaction types (`lighter-go/types/txtypes/constants.go`).
pub const TX_TYPE_CREATE_ORDER: u8 = 14;
pub const TX_TYPE_CANCEL_ORDER: u8 = 15;
pub const TX_TYPE_CANCEL_ALL_ORDERS: u8 = 16;
pub const TX_TYPE_UPDATE_LEVERAGE: u8 = 20;

/// Bytes in a Goldilocks quintic extension element / scalar / message hash.
pub const ELEMENT_BYTES: usize = 40;
/// Bytes in an ECgFp5 Schnorr signature `(s || e)` (40 + 40).
pub const SIGNATURE_BYTES: usize = 80;

/// ECgFp5 subgroup order `n` (big-endian hex).
const ECGFP5_ORDER_HEX: &str =
    "7ffffffd800000077ffffff1000000167fffffe6cfb80639e8885c39d724a09ce80fd996948bffe1";
/// Domain separator for hedged Schnorr nonce derivation.
const NONCE_DOMAIN: &[u8] = b"deun/lighter/schnorr-nonce/v1";
/// Domain separator for nonce fingerprint deduplication.
const FINGERPRINT_DOMAIN: &[u8] = b"deun/lighter/nonce-fingerprint/v1";
/// Bounded memory of used nonce fingerprints per signer instance.
const MAX_REMEMBERED_NONCES: usize = 250_000;

/// Default transaction validity window (~10 minutes minus 1s clock slack).
const TX_EXPIRE_WINDOW_MS: i64 = 10 * 60 * 1_000 - 1_000;
/// Default 28-day order expiry window for GTT / post-only / trigger orders.
const DEFAULT_GTT_WINDOW_MS: i64 = 28 * 24 * 3600 * 1_000 - 60_000;
/// Default auth token lifetime (7 hours; WS rotates proactively at 6 hours).
const DEFAULT_AUTH_TOKEN_SECS: i64 = 7 * 3600;

/// One signed Lighter L2 transaction ready for `sendTx` or WS `jsonapi/sendtx`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedTx {
    pub tx_type: u8,
    pub tx_info: String,
    pub tx_hash: String,
}

/// Normalize an API key private key: strip optional `0x`, verify 80 hex chars
/// (40 bytes), and return `0x`-prefixed lowercase hex. Error names the field,
/// never the secret value.
pub fn normalize_api_key(key: &str) -> Result<String, String> {
    let hex_str = key
        .trim()
        .strip_prefix("0x")
        .or_else(|| key.trim().strip_prefix("0X"))
        .unwrap_or(key.trim());
    if hex_str.len() != 80 || !hex_str.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err("API Key 私钥格式无效：须为 80 位十六进制（40 字节）".to_string());
    }
    Ok(format!("0x{}", hex_str.to_ascii_lowercase()))
}

/// Decode a validated 40-byte hex private key into raw bytes.
fn decode_api_key_bytes(key: &str) -> Result<[u8; ELEMENT_BYTES], String> {
    let normalized = normalize_api_key(key)?;
    let raw = hex::decode(&normalized[2..])
        .map_err(|_| "API Key 私钥十六进制解码失败".to_string())?;
    let mut out = [0u8; ELEMENT_BYTES];
    if raw.len() != ELEMENT_BYTES {
        return Err("API Key 私钥长度须为 40 字节".to_string());
    }
    out.copy_from_slice(&raw);
    // Validate non-zero scalar.
    if out.iter().all(|&b| b == 0) {
        return Err("API Key 私钥不能为全零".to_string());
    }
    Ok(out)
}

/// Derive Lighter's 48-bit `client_order_index` from a `0x`-prefixed hex cloid.
pub fn cloid_to_client_order_index(cloid: &str) -> Option<i64> {
    let hex_part = cloid.strip_prefix("0x")?;
    let first12 = hex_part.get(..12)?;
    let v = u64::from_str_radix(first12, 16).ok()?;
    if v >= (1 << 48) {
        return None;
    }
    Some(v as i64)
}

fn scale_10(decimals: u32) -> Decimal {
    let mut s = Decimal::ONE;
    for _ in 0..decimals {
        s *= Decimal::from(10i64);
    }
    s
}

/// Exact conversion `quantity -> quantity * 10^size_decimals`.
pub fn to_base_amount(quantity: f64, size_decimals: u32) -> Result<i64, String> {
    let q = deun_core::precision::to_decimal(quantity);
    let v = q * scale_10(size_decimals);
    if v.fract() != Decimal::ZERO {
        return Err(format!(
            "数量 {quantity} 不是最小步长 10^-{size_decimals} 的倍数"
        ));
    }
    v.to_i64()
        .ok_or_else(|| format!("数量 {quantity} 超出范围"))
}

/// Exact conversion `price -> price * 10^price_decimals`.
pub fn to_price_int(price: f64, price_decimals: u32) -> Result<u32, String> {
    if !price.is_finite() || price <= 0.0 {
        return Err("价格必须大于 0".to_string());
    }
    let p = deun_core::precision::to_decimal(price);
    let v = p * scale_10(price_decimals);
    if v.fract() != Decimal::ZERO {
        return Err(format!(
            "价格 {price} 不是最小 tick 10^-{price_decimals} 的倍数"
        ));
    }
    v.to_u32().ok_or_else(|| format!("价格 {price} 超出范围"))
}

/// Convert leverage (e.g. `10.0` for 10x) to Lighter's initial margin fraction
/// (`round(10_000 / leverage)`, in `1..=10_000`).
pub fn leverage_to_imf(leverage: f64) -> Result<u16, String> {
    if !leverage.is_finite() || !(1.0..=10_000.0).contains(&leverage) {
        return Err(format!("杠杆倍数无效：{leverage}（须在 1–10000 之间）"));
    }
    let frac = (10_000.0 / leverage).round() as i64;
    if !(1..=10_000).contains(&frac) {
        return Err(format!("计算得到的初始保证金比例无效：{frac}"));
    }
    Ok(frac as u16)
}

/// Mutable nonce-tracking state protected by a mutex inside [`LighterSigner`].
struct NonceGuard {
    counter: u64,
    seed: [u8; 32],
    seen: HashSet<[u8; 32]>,
    order: VecDeque<[u8; 32]>,
}

impl NonceGuard {
    fn new() -> Self {
        let mut seed = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut seed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let pid = std::process::id();
        let mut h = Sha3_256::new();
        h.update(NONCE_DOMAIN);
        h.update(seed);
        h.update(nanos.to_le_bytes());
        h.update(pid.to_le_bytes());
        seed.copy_from_slice(&h.finalize());
        Self {
            counter: 0,
            seed,
            seen: HashSet::new(),
            order: VecDeque::new(),
        }
    }

    /// Derive a fresh non-zero hedged Schnorr nonce scalar in `[1, n - 1]` and
    /// refuse any duplicate fingerprint.
    fn next_nonce(
        &mut self,
        key_bytes: &[u8; ELEMENT_BYTES],
        msg: &[u8; ELEMENT_BYTES],
    ) -> Result<[u8; ELEMENT_BYTES], String> {
        let order = BigUint::parse_bytes(ECGFP5_ORDER_HEX.as_bytes(), 16)
            .ok_or_else(|| "ECgFp5 阶数解析失败".to_string())?;

        for _ in 0..8 {
            self.counter = self.counter.wrapping_add(1);
            let mut os_rand = [0u8; 32];
            rand::rngs::OsRng.fill_bytes(&mut os_rand);

            let mut hasher = Sha3_512::new();
            hasher.update(NONCE_DOMAIN);
            hasher.update(key_bytes);
            hasher.update(self.seed);
            hasher.update(self.counter.to_le_bytes());
            hasher.update(msg);
            hasher.update(os_rand);
            let mut digest = hasher.finalize();

            let raw = BigUint::from_bytes_le(&digest);
            digest.zeroize();
            let reduced = raw % &order;
            if reduced == BigUint::from(0u8) {
                continue;
            }
            let le = reduced.to_bytes_le();
            if le.len() > ELEMENT_BYTES {
                continue;
            }
            let mut nonce = [0u8; ELEMENT_BYTES];
            nonce[..le.len()].copy_from_slice(&le);

            let mut fp_hasher = Sha3_256::new();
            fp_hasher.update(FINGERPRINT_DOMAIN);
            fp_hasher.update(nonce);
            let mut fp = [0u8; 32];
            fp.copy_from_slice(&fp_hasher.finalize());

            if self.seen.contains(&fp) {
                return Err("检测到重复的 Schnorr 签名随机数，已拒绝签名".to_string());
            }
            self.seen.insert(fp);
            self.order.push_back(fp);
            while self.order.len() > MAX_REMEMBERED_NONCES {
                if let Some(old) = self.order.pop_front() {
                    self.seen.remove(&old);
                }
            }
            return Ok(nonce);
        }
        Err("无法生成有效的 Schnorr 签名随机数".to_string())
    }
}

/// Pure-Rust Lighter / RH Lighter signer.
pub struct LighterSigner {
    chain_id: u32,
    api_key_index: u8,
    account_index: i64,
    key_bytes: [u8; ELEMENT_BYTES],
    nonce_guard: Mutex<NonceGuard>,
}

impl Drop for LighterSigner {
    fn drop(&mut self) {
        self.key_bytes.zeroize();
    }
}

impl LighterSigner {
    pub fn new(
        chain_id: u32,
        api_key_index: u8,
        account_index: i64,
        api_key_private_key: &str,
    ) -> Result<Self, String> {
        let key_bytes = decode_api_key_bytes(api_key_private_key)?;
        // Verify scalar parses cleanly upfront.
        ScalarField::from_bytes_le(&key_bytes)
            .map_err(|_| "API Key 私钥标量格式无效".to_string())?;
        Ok(Self {
            chain_id,
            api_key_index,
            account_index,
            key_bytes,
            nonce_guard: Mutex::new(NonceGuard::new()),
        })
    }

    /// Sign a 40-byte Poseidon2 message hash, returning an 80-byte Schnorr signature.
    pub fn sign_hash(&self, msg_hash: &[u8; ELEMENT_BYTES]) -> Result<[u8; SIGNATURE_BYTES], String> {
        let mut nonce = self
            .nonce_guard
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .next_nonce(&self.key_bytes, msg_hash)?;
        let res = sign_hashed_message(&self.key_bytes, msg_hash, &nonce)
            .map_err(|e| format!("Lighter Schnorr 签名失败：{e:?}"))
            .and_then(|v| {
                v.try_into()
                    .map_err(|_| "Lighter Schnorr 签名长度不是 80 字节".to_string())
            });
        nonce.zeroize();
        res
    }

    fn default_expired_at_ms() -> i64 {
        crate::common::now_ms() + TX_EXPIRE_WINDOW_MS
    }

    /// Resolve `ORDER_EXPIRY_GTT (-1)` to an explicit 28-day future timestamp in ms.
    fn resolve_order_expiry(order_expiry: i64) -> i64 {
        if order_expiry < 0 {
            crate::common::now_ms() + DEFAULT_GTT_WINDOW_MS
        } else {
            order_expiry
        }
    }

    /// Compute the 40-byte Poseidon2 hash for `L2CreateOrderTxInfo`.
    #[allow(clippy::too_many_arguments)]
    pub fn hash_create_order(
        &self,
        market_index: i64,
        client_order_index: i64,
        base_amount: i64,
        price: u32,
        is_ask: bool,
        order_type: u8,
        time_in_force: u8,
        reduce_only: bool,
        trigger_price: u32,
        order_expiry: i64,
        nonce: i64,
        expired_at_ms: i64,
    ) -> [u8; ELEMENT_BYTES] {
        let elems = [
            Goldilocks::from_noncanonical_u64(u64::from(self.chain_id)),
            Goldilocks::from_noncanonical_u64(u64::from(TX_TYPE_CREATE_ORDER)),
            Goldilocks::from_noncanonical_u64(nonce as u64),
            Goldilocks::from_noncanonical_u64(expired_at_ms as u64),
            Goldilocks::from_noncanonical_u64(self.account_index as u64),
            Goldilocks::from_noncanonical_u64(u64::from(self.api_key_index)),
            Goldilocks::from_noncanonical_u64(market_index as u64),
            Goldilocks::from_noncanonical_u64(client_order_index as u64),
            Goldilocks::from_noncanonical_u64(base_amount as u64),
            Goldilocks::from_noncanonical_u64(u64::from(price)),
            Goldilocks::from_noncanonical_u64(u64::from(is_ask)),
            Goldilocks::from_noncanonical_u64(u64::from(order_type)),
            Goldilocks::from_noncanonical_u64(u64::from(time_in_force)),
            Goldilocks::from_noncanonical_u64(u64::from(reduce_only)),
            Goldilocks::from_noncanonical_u64(u64::from(trigger_price)),
            Goldilocks::from_noncanonical_u64(order_expiry as u64),
        ];
        hash_to_quintic_extension(&elems).to_bytes_le()
    }

    /// Sign a `CreateOrder` L2 transaction.
    #[allow(clippy::too_many_arguments)]
    pub fn sign_create_order(
        &self,
        market_index: i64,
        client_order_index: i64,
        base_amount: i64,
        price: u32,
        is_ask: bool,
        order_type: u8,
        time_in_force: u8,
        reduce_only: bool,
        trigger_price: u32,
        order_expiry: i64,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let expired_at = Self::default_expired_at_ms();
        let resolved_expiry = Self::resolve_order_expiry(order_expiry);
        let msg = self.hash_create_order(
            market_index,
            client_order_index,
            base_amount,
            price,
            is_ask,
            order_type,
            time_in_force,
            reduce_only,
            trigger_price,
            resolved_expiry,
            nonce,
            expired_at,
        );
        let sig = self.sign_hash(&msg)?;
        let sig_b64 = base64::engine::general_purpose::STANDARD.encode(sig);
        let tx_info = format!(
            "{{\"AccountIndex\":{},\"ApiKeyIndex\":{},\"MarketIndex\":{market_index},\
             \"ClientOrderIndex\":{client_order_index},\"BaseAmount\":{base_amount},\
             \"Price\":{price},\"IsAsk\":{},\"Type\":{order_type},\
             \"TimeInForce\":{time_in_force},\"ReduceOnly\":{},\
             \"TriggerPrice\":{trigger_price},\"OrderExpiry\":{resolved_expiry},\
             \"ExpiredAt\":{expired_at},\"Nonce\":{nonce},\"Sig\":\"{sig_b64}\",\
             \"L2TxAttributes\":null}}",
            self.account_index,
            self.api_key_index,
            u8::from(is_ask),
            u8::from(reduce_only),
        );
        Ok(SignedTx {
            tx_type: TX_TYPE_CREATE_ORDER,
            tx_info,
            tx_hash: hex::encode(msg),
        })
    }

    /// Compute the 40-byte Poseidon2 hash for `L2CancelOrderTxInfo`.
    pub fn hash_cancel_order(
        &self,
        market_index: i64,
        order_index: i64,
        nonce: i64,
        expired_at_ms: i64,
    ) -> [u8; ELEMENT_BYTES] {
        let elems = [
            Goldilocks::from_noncanonical_u64(u64::from(self.chain_id)),
            Goldilocks::from_noncanonical_u64(u64::from(TX_TYPE_CANCEL_ORDER)),
            Goldilocks::from_noncanonical_u64(nonce as u64),
            Goldilocks::from_noncanonical_u64(expired_at_ms as u64),
            Goldilocks::from_noncanonical_u64(self.account_index as u64),
            Goldilocks::from_noncanonical_u64(u64::from(self.api_key_index)),
            Goldilocks::from_noncanonical_u64(market_index as u64),
            Goldilocks::from_noncanonical_u64(order_index as u64),
        ];
        hash_to_quintic_extension(&elems).to_bytes_le()
    }

    /// Sign a `CancelOrder` L2 transaction (`order_index` may be client or exchange index).
    pub fn sign_cancel_order(
        &self,
        market_index: i64,
        order_index: i64,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let expired_at = Self::default_expired_at_ms();
        let msg = self.hash_cancel_order(market_index, order_index, nonce, expired_at);
        let sig = self.sign_hash(&msg)?;
        let sig_b64 = base64::engine::general_purpose::STANDARD.encode(sig);
        let tx_info = format!(
            "{{\"AccountIndex\":{},\"ApiKeyIndex\":{},\"MarketIndex\":{market_index},\
             \"Index\":{order_index},\"ExpiredAt\":{expired_at},\"Nonce\":{nonce},\
             \"Sig\":\"{sig_b64}\",\"L2TxAttributes\":null}}",
            self.account_index, self.api_key_index,
        );
        Ok(SignedTx {
            tx_type: TX_TYPE_CANCEL_ORDER,
            tx_info,
            tx_hash: hex::encode(msg),
        })
    }

    /// Compute the 40-byte Poseidon2 hash for `L2UpdateLeverageTxInfo` (`tx_type = 20`).
    pub fn hash_update_leverage(
        &self,
        market_index: i64,
        initial_margin_fraction: u16,
        margin_mode: u8,
        nonce: i64,
        expired_at_ms: i64,
    ) -> [u8; ELEMENT_BYTES] {
        let elems = [
            Goldilocks::from_noncanonical_u64(u64::from(self.chain_id)),
            Goldilocks::from_noncanonical_u64(u64::from(TX_TYPE_UPDATE_LEVERAGE)),
            Goldilocks::from_noncanonical_u64(nonce as u64),
            Goldilocks::from_noncanonical_u64(expired_at_ms as u64),
            Goldilocks::from_noncanonical_u64(self.account_index as u64),
            Goldilocks::from_noncanonical_u64(u64::from(self.api_key_index)),
            Goldilocks::from_noncanonical_u64(market_index as u64),
            Goldilocks::from_noncanonical_u64(u64::from(initial_margin_fraction)),
            Goldilocks::from_noncanonical_u64(u64::from(margin_mode)),
        ];
        hash_to_quintic_extension(&elems).to_bytes_le()
    }

    /// Sign an `UpdateLeverage` L2 transaction (`margin_mode`: 0 = cross, 1 = isolated).
    pub fn sign_update_leverage(
        &self,
        market_index: i64,
        initial_margin_fraction: u16,
        margin_mode: u8,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let expired_at = Self::default_expired_at_ms();
        let msg = self.hash_update_leverage(
            market_index,
            initial_margin_fraction,
            margin_mode,
            nonce,
            expired_at,
        );
        let sig = self.sign_hash(&msg)?;
        let sig_b64 = base64::engine::general_purpose::STANDARD.encode(sig);
        let tx_info = format!(
            "{{\"AccountIndex\":{},\"ApiKeyIndex\":{},\"MarketIndex\":{market_index},\
             \"InitialMarginFraction\":{initial_margin_fraction},\"MarginMode\":{margin_mode},\
             \"ExpiredAt\":{expired_at},\"Nonce\":{nonce},\"Sig\":\"{sig_b64}\",\
             \"L2TxAttributes\":null}}",
            self.account_index, self.api_key_index,
        );
        Ok(SignedTx {
            tx_type: TX_TYPE_UPDATE_LEVERAGE,
            tx_info,
            tx_hash: hex::encode(msg),
        })
    }

    /// Create an authenticated REST / private WS token (`deadline:account:key:hex_sig`).
    pub fn auth_token_with_deadline(&self, deadline_unix_s: i64) -> Result<String, String> {
        let message = format!(
            "{deadline_unix_s}:{}:{}",
            self.account_index, self.api_key_index
        );
        let elements: Vec<Goldilocks> = message
            .as_bytes()
            .chunks(8)
            .map(|chunk| {
                let mut bytes = [0u8; 8];
                bytes[..chunk.len()].copy_from_slice(chunk);
                Goldilocks::from_canonical_u64(u64::from_le_bytes(bytes))
            })
            .collect();
        let hash = hash_to_quintic_extension(&elements).to_bytes_le();
        let sig = self.sign_hash(&hash)?;
        Ok(format!("{message}:{}", hex::encode(sig)))
    }

    /// Create a fresh auth token valid for 7 hours.
    pub fn auth_token(&self) -> Result<String, String> {
        let now_s = crate::common::now_ms() / 1_000;
        self.auth_token_with_deadline(now_s + DEFAULT_AUTH_TOKEN_SECS)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn sign_create_order_async(
        self: &Arc<Self>,
        market_index: i64,
        client_order_index: i64,
        base_amount: i64,
        price: u32,
        is_ask: bool,
        order_type: u8,
        time_in_force: u8,
        reduce_only: bool,
        trigger_price: u32,
        order_expiry: i64,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let signer = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            signer.sign_create_order(
                market_index,
                client_order_index,
                base_amount,
                price,
                is_ask,
                order_type,
                time_in_force,
                reduce_only,
                trigger_price,
                order_expiry,
                nonce,
            )
        })
        .await
        .map_err(|e| format!("Lighter 签名任务异常：{e}"))?
    }

    pub async fn sign_cancel_order_async(
        self: &Arc<Self>,
        market_index: i64,
        order_index: i64,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let signer = Arc::clone(self);
        tokio::task::spawn_blocking(move || signer.sign_cancel_order(market_index, order_index, nonce))
            .await
            .map_err(|e| format!("Lighter 撤单签名任务异常：{e}"))?
    }

    pub async fn sign_update_leverage_async(
        self: &Arc<Self>,
        market_index: i64,
        initial_margin_fraction: u16,
        margin_mode: u8,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let signer = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            signer.sign_update_leverage(market_index, initial_margin_fraction, margin_mode, nonce)
        })
        .await
        .map_err(|e| format!("Lighter 杠杆签名任务异常：{e}"))?
    }

    pub async fn auth_token_async(self: &Arc<Self>) -> Result<String, String> {
        let signer = Arc::clone(self);
        tokio::task::spawn_blocking(move || signer.auth_token())
            .await
            .map_err(|e| format!("Lighter 认证令牌任务异常：{e}"))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use goldilocks_crypto::{Point, verify_signature};

    const TEST_KEY: &str =
        "0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";

    fn pubkey_bytes(key_hex: &str) -> [u8; ELEMENT_BYTES] {
        let raw = decode_api_key_bytes(key_hex).unwrap();
        let sk = ScalarField::from_bytes_le(&raw).unwrap();
        Point::generator().mul(&sk).encode().to_bytes_le()
    }

    #[test]
    fn normalize_and_scaling_helpers() {
        assert_eq!(
            normalize_api_key(&TEST_KEY.to_uppercase()).unwrap(),
            TEST_KEY
        );
        assert!(normalize_api_key("0x1234").is_err());
        assert_eq!(
            cloid_to_client_order_index("0x0000000000ff112233445566778899aa"),
            Some(255)
        );
        assert_eq!(to_base_amount(0.125, 3).unwrap(), 125);
        assert!(to_base_amount(0.1255, 3).is_err());
        assert_eq!(to_price_int(95_123.4, 1).unwrap(), 951_234);
        assert!(to_price_int(0.0, 1).is_err());
        assert_eq!(leverage_to_imf(10.0).unwrap(), 1_000);
        assert_eq!(leverage_to_imf(50.0).unwrap(), 200);
        assert!(leverage_to_imf(0.0).is_err());
    }

    #[test]
    fn pure_rust_signer_verifies_create_cancel_leverage_and_auth_token() {
        let signer = LighterSigner::new(304, 4, 42, TEST_KEY).unwrap();
        let pk = pubkey_bytes(TEST_KEY);

        // CreateOrder
        let signed = signer
            .sign_create_order(1, 12345, 1_000, 950_000, false, 0, 1, false, 0, -1, 7)
            .unwrap();
        assert_eq!(signed.tx_type, TX_TYPE_CREATE_ORDER);
        let parsed: serde_json::Value = serde_json::from_str(&signed.tx_info).unwrap();
        assert_eq!(parsed["AccountIndex"], 42);
        assert_eq!(parsed["ApiKeyIndex"], 4);
        assert_eq!(parsed["MarketIndex"], 1);
        let sig_bytes = base64::engine::general_purpose::STANDARD
            .decode(parsed["Sig"].as_str().unwrap())
            .unwrap();
        let msg_bytes = hex::decode(&signed.tx_hash).unwrap();
        assert!(verify_signature(&sig_bytes, &msg_bytes, &pk).unwrap());

        // CancelOrder
        let cancel = signer.sign_cancel_order(1, 12345, 8).unwrap();
        assert_eq!(cancel.tx_type, TX_TYPE_CANCEL_ORDER);
        let parsed_c: serde_json::Value = serde_json::from_str(&cancel.tx_info).unwrap();
        let sig_c = base64::engine::general_purpose::STANDARD
            .decode(parsed_c["Sig"].as_str().unwrap())
            .unwrap();
        let msg_c = hex::decode(&cancel.tx_hash).unwrap();
        assert!(verify_signature(&sig_c, &msg_c, &pk).unwrap());

        // UpdateLeverage
        let lev = signer.sign_update_leverage(1, 1_000, 0, 9).unwrap();
        assert_eq!(lev.tx_type, TX_TYPE_UPDATE_LEVERAGE);
        let parsed_l: serde_json::Value = serde_json::from_str(&lev.tx_info).unwrap();
        assert_eq!(parsed_l["InitialMarginFraction"], 1_000);
        assert_eq!(parsed_l["MarginMode"], 0);
        let sig_l = base64::engine::general_purpose::STANDARD
            .decode(parsed_l["Sig"].as_str().unwrap())
            .unwrap();
        let msg_l = hex::decode(&lev.tx_hash).unwrap();
        assert!(verify_signature(&sig_l, &msg_l, &pk).unwrap());

        // AuthToken
        let token = signer.auth_token_with_deadline(1_800_000_000).unwrap();
        let parts: Vec<&str> = token.split(':').collect();
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[0], "1800000000");
        assert_eq!(parts[1], "42");
        assert_eq!(parts[2], "4");
        let sig_t = hex::decode(parts[3]).unwrap();
        let auth_msg = "1800000000:42:4";
        let elems: Vec<Goldilocks> = auth_msg
            .as_bytes()
            .chunks(8)
            .map(|c| {
                let mut b = [0u8; 8];
                b[..c.len()].copy_from_slice(c);
                Goldilocks::from_canonical_u64(u64::from_le_bytes(b))
            })
            .collect();
        let hash_t = hash_to_quintic_extension(&elems).to_bytes_le();
        assert!(verify_signature(&sig_t, &hash_t, &pk).unwrap());
    }
}
