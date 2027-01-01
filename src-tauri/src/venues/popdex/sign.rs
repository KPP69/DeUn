//! PopDEX (Morph Tachyon) EIP-155 legacy transaction signing and Solidity ABI encoding.
//!
//! PopDEX order placement, cancellation, and leverage updates execute on-chain
//! via precompile contracts (`Order = 0x1000`, `UserConfig = 0x1009`) using
//! zero-gas (`gasPrice = 0`) EIP-155 legacy transactions signed by an
//! authorized secp256k1 Agent Key with a monotonic millisecond timestamp nonce.

use std::fmt;

use k256::ecdsa::SigningKey;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use sha3::{Digest, Keccak256};

pub const POPDEX_CHAIN_ID: u64 = 2184;
pub const DEFAULT_GAS_LIMIT: u64 = 1_000_000;

/// Order precompile address: `0x0000000000000000000000000000000000001000`.
pub const ORDER_PRECOMPILE: [u8; 20] = [
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x10, 0x00,
];

/// UserConfig precompile address: `0x0000000000000000000000000000000000001009`.
pub const USER_CONFIG_PRECOMPILE: [u8; 20] = [
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x10, 0x09,
];

/// PopDEX `orderParams` enum values (from `popdex.xyz/docs/smart-contract/common`).
pub const CATEGORY_FUTURES: u8 = 2;

pub const ORDER_TYPE_LIMIT: u8 = 0;
pub const ORDER_TYPE_MARKET: u8 = 1;
pub const ORDER_TYPE_PLAN: u8 = 2;

pub const SIDE_BUY: u8 = 0;
pub const SIDE_SELL: u8 = 1;

pub const TIF_GTC: u8 = 1;
pub const TIF_IOC: u8 = 2;
pub const TIF_FOK: u8 = 3;
pub const TIF_POST_ONLY: u8 = 4;

pub const POSITION_SIDE_NONE: u8 = 0;
pub const POSITION_SIDE_LONG: u8 = 1;
pub const POSITION_SIDE_SHORT: u8 = 2;

pub const MARGIN_MODE_NONE: u8 = 0;
pub const MARGIN_MODE_CROSS: u8 = 1;

pub const TRIGGER_PRICE_MARK: u8 = 1;
pub const EXEC_ORDER_LIMIT: u8 = 0;
pub const EXEC_ORDER_MARKET: u8 = 1;

/// Secp256k1 Agent Key signer for PopDEX legacy transactions.
pub struct PopdexSigner {
    signing_key: SigningKey,
    address: [u8; 20],
    address_hex: String,
}

impl fmt::Debug for PopdexSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PopdexSigner")
            .field("address", &self.address_hex)
            .field("signing_key", &"[REDACTED]")
            .finish()
    }
}

impl PopdexSigner {
    pub fn from_secret_hex(hex_str: &str) -> Result<Self, String> {
        let trimmed = hex_str.trim();
        let stripped = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
            .unwrap_or(trimmed);
        if stripped.len() != 64 {
            return Err("Agent 私钥必须是 64 位十六进制（32 字节）".to_string());
        }
        let mut raw = zeroize::Zeroizing::new([0u8; 32]);
        hex::decode_to_slice(stripped, &mut *raw)
            .map_err(|_| "Agent 私钥包含非法十六进制字符".to_string())?;
        let signing_key = SigningKey::from_bytes((&*raw).into())
            .map_err(|_| "Agent 私钥不是合法的 secp256k1 标量".to_string())?;

        let verifying = signing_key.verifying_key();
        let uncompressed = verifying.to_encoded_point(false);
        let pub_bytes = uncompressed.as_bytes();
        if pub_bytes.len() != 65 || pub_bytes[0] != 0x04 {
            return Err("无法派生 Agent 公钥".to_string());
        }
        let hash = keccak256(&pub_bytes[1..]);
        let mut address = [0u8; 20];
        address.copy_from_slice(&hash[12..32]);
        let address_hex = format!("0x{}", hex::encode(address));
        Ok(Self {
            signing_key,
            address,
            address_hex,
        })
    }

    pub fn address(&self) -> [u8; 20] {
        self.address
    }

    pub fn address_hex(&self) -> &str {
        &self.address_hex
    }

    /// Sign a zero-gas EIP-155 legacy transaction and return `(raw_tx_0x_hex, tx_hash_0x_hex)`.
    pub fn sign_legacy_tx(
        &self,
        nonce: u64,
        to: [u8; 20],
        data: &[u8],
        gas_limit: u64,
        chain_id: u64,
    ) -> Result<(String, String), String> {
        // EIP-155 signing preimage: rlp([nonce, gasPrice=0, gasLimit, to, value=0, data, chainId, 0, 0])
        let unsigned_rlp = rlp_encode_list(&[
            rlp_encode_u64(nonce),
            rlp_encode_u64(0),
            rlp_encode_u64(gas_limit),
            rlp_encode_bytes(&to),
            rlp_encode_u64(0),
            rlp_encode_bytes(data),
            rlp_encode_u64(chain_id),
            rlp_encode_u64(0),
            rlp_encode_u64(0),
        ]);
        let sighash = keccak256(&unsigned_rlp);

        let (sig, rec_id) = self
            .signing_key
            .sign_prehash_recoverable(&sighash)
            .map_err(|e| format!("PopDEX 交易签名失败：{e}"))?;
        let sig_bytes = sig.to_bytes();
        let r = strip_leading_zeros(&sig_bytes[..32]);
        let s = strip_leading_zeros(&sig_bytes[32..64]);
        let v = chain_id
            .checked_mul(2)
            .and_then(|x| x.checked_add(35))
            .and_then(|x| x.checked_add(u64::from(rec_id.to_byte())))
            .ok_or_else(|| "chain_id 溢出".to_string())?;

        let signed_rlp = rlp_encode_list(&[
            rlp_encode_u64(nonce),
            rlp_encode_u64(0),
            rlp_encode_u64(gas_limit),
            rlp_encode_bytes(&to),
            rlp_encode_u64(0),
            rlp_encode_bytes(data),
            rlp_encode_u64(v),
            rlp_encode_bytes(r),
            rlp_encode_bytes(s),
        ]);
        let tx_hash = keccak256(&signed_rlp);
        Ok((
            format!("0x{}", hex::encode(&signed_rlp)),
            format!("0x{}", hex::encode(tx_hash)),
        ))
    }
}

/// Validate and decode a 20-byte EVM address (`0x` optional).
pub fn parse_evm_address(s: &str) -> Result<([u8; 20], String), String> {
    let trimmed = s.trim();
    let stripped = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if stripped.len() != 40 {
        return Err("钱包地址必须是 40 位十六进制 EVM 地址（含 0x 共 42 位）".to_string());
    }
    let mut out = [0u8; 20];
    hex::decode_to_slice(stripped, &mut out)
        .map_err(|_| "钱包地址包含非法十六进制字符".to_string())?;
    Ok((out, format!("0x{}", hex::encode(out))))
}

/// Sanitize and encode a `clientOrderId` into PopDEX's `bytes32`.
///
/// PopDEX reverts on underscores (`_`) or periods (`.`) in `clientOrderId`.
/// Keep only ASCII alphanumeric and `-`, right-padded with zero bytes.
pub fn sanitize_client_order_id(cloid: &str) -> String {
    let mut out = String::with_capacity(cloid.len().min(32));
    for ch in cloid.chars() {
        if out.len() >= 32 {
            break;
        }
        if ch.is_ascii_alphanumeric() || ch == '-' {
            out.push(ch);
        } else if ch == '_' || ch == '.' {
            out.push('-');
        }
    }
    out
}

pub fn encode_client_order_id(cloid: &str) -> [u8; 32] {
    let clean = sanitize_client_order_id(cloid);
    let mut out = [0u8; 32];
    let bytes = clean.as_bytes();
    let n = bytes.len().min(32);
    out[..n].copy_from_slice(&bytes[..n]);
    out
}

/// Generate a PopDEX-compatible `clientOrderId`: `"0x"` + 30 lowercase hex chars (32 chars exact).
/// Fits PopDEX's `bytes32` with zero truncation and satisfies `starts_with("0x")`.
pub fn generate_popdex_cloid() -> String {
    use rand::Rng;
    let mut bytes = [0u8; 15];
    rand::thread_rng().fill(&mut bytes);
    format!("0x{}", hex::encode(bytes))
}

/// Convert a non-negative finite `f64` into an 18-decimal big-endian `uint256`.
/// Uses shortest round-trip decimal formatting (`val.to_string()`) rather than
/// `Decimal::from_f64_retain`, avoiding IEEE-754 binary64 noise (e.g. `0.09`
/// becoming `0.089999999999999996` and reverting PopDEX step-size validation).
pub fn f64_to_u256_18(val: f64) -> Result<[u8; 32], String> {
    if !val.is_finite() || val < 0.0 {
        return Err(format!("非法数值（必须为非负有限数）：{val}"));
    }
    if val == 0.0 {
        return Ok([0u8; 32]);
    }
    let text = val.to_string();
    let dec = Decimal::from_str_exact(&text)
        .or_else(|_| Decimal::from_scientific(&text))
        .or_else(|_| Decimal::try_from(val))
        .map_err(|_| format!("无法将数值转为十进制：{val}"))?;
    let scale = Decimal::from(1_000_000_000_000_000_000u64);
    let scaled = dec
        .checked_mul(scale)
        .ok_or_else(|| format!("数值缩放 1e18 溢出：{val}"))?
        .trunc();
    let units = scaled
        .to_u128()
        .ok_or_else(|| format!("数值超出 u128 范围：{val}"))?;
    Ok(abi_u128(units))
}

#[derive(Clone, Copy, Debug)]
pub struct OrderParamsInput {
    pub order_type: u8,
    pub side: u8,
    pub time_in_force: u8,
    pub reduce_only: bool,
    pub position_side: u8,
    pub margin_mode: u8,
    pub plan_trigger_price_type: u8,
    pub plan_execute_order_type: u8,
}

/// Encode PopDEX's 32-byte `orderParams` bit-packed field.
pub fn encode_order_params(p: OrderParamsInput) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[0] = CATEGORY_FUTURES;
    out[1] = p.order_type;
    out[2] = p.side;
    out[3] = p.time_in_force;
    out[4] = 0; // marketUnit = Base
    out[5] = 0; // bbo = None
    out[6] = u8::from(p.reduce_only);
    out[7] = p.position_side;
    out[8] = p.margin_mode;
    out[9] = 0; // stpMode = None
                // [10..15] RESERVED = 0
    out[16] = p.plan_trigger_price_type;
    out[17] = p.plan_execute_order_type;
    // [18..31] TPSL / RESERVED = 0
    out
}

/// `placeOrder(address,bytes32,uint16,bytes32,uint256,uint256,uint256,address,uint256)`
pub fn encode_place_order_calldata(
    account: [u8; 20],
    client_order_id: [u8; 32],
    symbol_id: u16,
    order_params: [u8; 32],
    price_u256: [u8; 32],
    qty_u256: [u8; 32],
    slippage_u256: [u8; 32],
) -> Vec<u8> {
    let sel = selector(
        "placeOrder(address,bytes32,uint16,bytes32,uint256,uint256,uint256,address,uint256)",
    );
    let mut out = Vec::with_capacity(4 + 9 * 32);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&abi_address(account));
    out.extend_from_slice(&client_order_id);
    out.extend_from_slice(&abi_u64(u64::from(symbol_id)));
    out.extend_from_slice(&order_params);
    out.extend_from_slice(&price_u256);
    out.extend_from_slice(&qty_u256);
    out.extend_from_slice(&slippage_u256);
    out.extend_from_slice(&[0u8; 32]); // builder = address(0)
    out.extend_from_slice(&[0u8; 32]); // builderFeeRate = 0
    out
}

/// `placeTriggerOrder(address,bytes32,uint16,bytes32,uint256,uint256,uint256,address,uint256)`
pub fn encode_place_trigger_order_calldata(
    account: [u8; 20],
    client_order_id: [u8; 32],
    symbol_id: u16,
    order_params: [u8; 32],
    qty_u256: [u8; 32],
    trigger_price_u256: [u8; 32],
    execute_price_u256: [u8; 32],
) -> Vec<u8> {
    let sel = selector(
        "placeTriggerOrder(address,bytes32,uint16,bytes32,uint256,uint256,uint256,address,uint256)",
    );
    let mut out = Vec::with_capacity(4 + 9 * 32);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&abi_address(account));
    out.extend_from_slice(&client_order_id);
    out.extend_from_slice(&abi_u64(u64::from(symbol_id)));
    out.extend_from_slice(&order_params);
    out.extend_from_slice(&qty_u256);
    out.extend_from_slice(&trigger_price_u256);
    out.extend_from_slice(&execute_price_u256);
    out.extend_from_slice(&[0u8; 32]); // builder = address(0)
    out.extend_from_slice(&[0u8; 32]); // builderFeeRate = 0
    out
}

/// `cancelOrder(address,uint128,bytes32)`
pub fn encode_cancel_order_calldata(
    account: [u8; 20],
    order_id: u128,
    client_order_id: [u8; 32],
) -> Vec<u8> {
    let sel = selector("cancelOrder(address,uint128,bytes32)");
    let mut out = Vec::with_capacity(4 + 3 * 32);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&abi_address(account));
    out.extend_from_slice(&abi_u128(order_id));
    out.extend_from_slice(&client_order_id);
    out
}

/// `cancelTriggerOrder(address,uint128,bytes32)`
pub fn encode_cancel_trigger_order_calldata(
    account: [u8; 20],
    order_id: u128,
    client_order_id: [u8; 32],
) -> Vec<u8> {
    let sel = selector("cancelTriggerOrder(address,uint128,bytes32)");
    let mut out = Vec::with_capacity(4 + 3 * 32);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&abi_address(account));
    out.extend_from_slice(&abi_u128(order_id));
    out.extend_from_slice(&client_order_id);
    out
}

/// `updateLeverage(address,(uint8,uint16,address,uint8))`
///
/// Solidity ABI encodes static struct tuples inline (no offset pointer).
pub fn encode_update_leverage_calldata(
    account: [u8; 20],
    new_leverage: u8,
    symbol_id: u16,
) -> Vec<u8> {
    let sel = selector("updateLeverage(address,(uint8,uint16,address,uint8))");
    let mut out = Vec::with_capacity(4 + 5 * 32);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&abi_address(account));
    out.extend_from_slice(&abi_u64(u64::from(new_leverage)));
    out.extend_from_slice(&abi_u64(u64::from(symbol_id)));
    out.extend_from_slice(&[0u8; 32]); // tokenAddress = address(0)
    out.extend_from_slice(&abi_u64(u64::from(CATEGORY_FUTURES)));
    out
}

pub fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(data);
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(digest.as_ref());
    out
}

pub fn selector(signature: &str) -> [u8; 4] {
    let h = keccak256(signature.as_bytes());
    [h[0], h[1], h[2], h[3]]
}

fn abi_address(addr: [u8; 20]) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[12..32].copy_from_slice(&addr);
    out
}

fn abi_u64(v: u64) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[24..32].copy_from_slice(&v.to_be_bytes());
    out
}

fn abi_u128(v: u128) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[16..32].copy_from_slice(&v.to_be_bytes());
    out
}

fn strip_leading_zeros(bytes: &[u8]) -> &[u8] {
    let first_nz = bytes.iter().position(|&b| b != 0).unwrap_or(bytes.len());
    &bytes[first_nz..]
}

fn encode_be_length(len: usize) -> Vec<u8> {
    let raw = (len as u64).to_be_bytes();
    strip_leading_zeros(&raw).to_vec()
}

pub(crate) fn rlp_encode_bytes(bytes: &[u8]) -> Vec<u8> {
    if bytes.len() == 1 && bytes[0] < 0x80 {
        return vec![bytes[0]];
    }
    if bytes.len() <= 55 {
        let mut out = Vec::with_capacity(1 + bytes.len());
        out.push(0x80 + bytes.len() as u8);
        out.extend_from_slice(bytes);
        out
    } else {
        let len_bytes = encode_be_length(bytes.len());
        let mut out = Vec::with_capacity(1 + len_bytes.len() + bytes.len());
        out.push(0xb7 + len_bytes.len() as u8);
        out.extend_from_slice(&len_bytes);
        out.extend_from_slice(bytes);
        out
    }
}

pub(crate) fn rlp_encode_u64(v: u64) -> Vec<u8> {
    if v == 0 {
        return vec![0x80];
    }
    let raw = v.to_be_bytes();
    rlp_encode_bytes(strip_leading_zeros(&raw))
}

pub(crate) fn rlp_encode_list(items: &[Vec<u8>]) -> Vec<u8> {
    let payload_len: usize = items.iter().map(Vec::len).sum();
    let mut out = if payload_len <= 55 {
        let mut v = Vec::with_capacity(1 + payload_len);
        v.push(0xc0 + payload_len as u8);
        v
    } else {
        let len_bytes = encode_be_length(payload_len);
        let mut v = Vec::with_capacity(1 + len_bytes.len() + payload_len);
        v.push(0xf7 + len_bytes.len() as u8);
        v.extend_from_slice(&len_bytes);
        v
    };
    for item in items {
        out.extend_from_slice(item);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use k256::ecdsa::{RecoveryId, Signature, VerifyingKey};

    #[test]
    fn signer_derives_standard_evm_address_and_redacts_debug() {
        // Hardhat / Foundry well-known test private key #0.
        let pk = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
        let signer = PopdexSigner::from_secret_hex(pk).expect("valid test key");
        assert_eq!(
            signer.address_hex(),
            "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266"
        );
        let dbg = format!("{signer:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(!dbg.contains("ac0974"));
    }

    #[test]
    fn eip155_legacy_tx_signature_recovers_signer_address() {
        let pk = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
        let signer = PopdexSigner::from_secret_hex(pk).expect("valid key");
        let (acc, _) =
            parse_evm_address("0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266").expect("addr");
        let calldata = encode_cancel_order_calldata(acc, 42, encode_client_order_id("deun-1"));
        let nonce = 1_773_228_715_001u64;
        let (raw_hex, hash_hex) = signer
            .sign_legacy_tx(
                nonce,
                ORDER_PRECOMPILE,
                &calldata,
                DEFAULT_GAS_LIMIT,
                POPDEX_CHAIN_ID,
            )
            .expect("sign ok");
        assert!(raw_hex.starts_with("0x"));
        assert_eq!(hash_hex.len(), 66);

        // Recompute prehash and verify recovery matches signer address.
        let unsigned = rlp_encode_list(&[
            rlp_encode_u64(nonce),
            rlp_encode_u64(0),
            rlp_encode_u64(DEFAULT_GAS_LIMIT),
            rlp_encode_bytes(&ORDER_PRECOMPILE),
            rlp_encode_u64(0),
            rlp_encode_bytes(&calldata),
            rlp_encode_u64(POPDEX_CHAIN_ID),
            rlp_encode_u64(0),
            rlp_encode_u64(0),
        ]);
        let prehash = keccak256(&unsigned);
        let (sig, rec) = signer
            .signing_key
            .sign_prehash_recoverable(&prehash)
            .expect("recoverable");
        let recovered = VerifyingKey::recover_from_prehash(
            &prehash,
            &Signature::from_bytes(&sig.to_bytes()).expect("sig"),
            RecoveryId::try_from(rec.to_byte()).expect("rec"),
        )
        .expect("recover");
        let pub_bytes = recovered.to_encoded_point(false);
        let addr_hash = keccak256(&pub_bytes.as_bytes()[1..]);
        assert_eq!(&addr_hash[12..32], &signer.address());
    }

    #[test]
    fn client_order_id_strips_underscores_and_dots() {
        assert_eq!(sanitize_client_order_id("ZEC_USDT.B1"), "ZEC-USDT-B1");
        let encoded = encode_client_order_id("deun_123.45");
        assert_eq!(&encoded[..11], b"deun-123-45");
        assert!(encoded[11..].iter().all(|&b| b == 0));
    }

    #[test]
    fn generate_popdex_cloid_is_32_chars_and_roundtrips_without_truncation() {
        let cloid = generate_popdex_cloid();
        assert_eq!(cloid.len(), 32);
        assert!(cloid.starts_with("0x"));
        assert!(cloid[2..]
            .chars()
            .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));
        assert_eq!(sanitize_client_order_id(&cloid), cloid);
        let encoded = encode_client_order_id(&cloid);
        assert_eq!(&encoded[..32], cloid.as_bytes());
    }

    #[test]
    fn f64_to_u256_18_scales_precisely_and_rejects_invalid() {
        assert_eq!(f64_to_u256_18(0.0).expect("0.0"), abi_u128(0));
        assert_eq!(f64_to_u256_18(1.0).expect("1.0"), abi_u128(1_000_000_000_000_000_000u128));
        assert_eq!(f64_to_u256_18(0.01).expect("0.01"), abi_u128(10_000_000_000_000_000u128));
        // Regression: IEEE-754 binary64 values that previously truncated to ...99996 / ...22737
        assert_eq!(f64_to_u256_18(0.09).expect("0.09"), abi_u128(90_000_000_000_000_000u128));
        assert_eq!(f64_to_u256_18(886.6).expect("886.6"), abi_u128(886_600_000_000_000_000_000u128));
        assert_eq!(f64_to_u256_18(886.8).expect("886.8"), abi_u128(886_800_000_000_000_000_000u128));
        assert_eq!(f64_to_u256_18(886.9).expect("886.9"), abi_u128(886_900_000_000_000_000_000u128));
        assert_eq!(f64_to_u256_18(1e-9).expect("1e-9"), abi_u128(1_000_000_000u128));
        for i in 1u128..=1000u128 {
            let v = (i as f64) / 100.0;
            assert_eq!(
                f64_to_u256_18(v).expect("cent"),
                abi_u128(i * 10_000_000_000_000_000u128),
                "drift at {v}"
            );
        }
        assert!(f64_to_u256_18(-1.0).is_err());
        assert!(f64_to_u256_18(f64::NAN).is_err());
    }

    #[test]
    fn order_params_and_calldata_lengths_match_abi() {
        let params = encode_order_params(OrderParamsInput {
            order_type: ORDER_TYPE_LIMIT,
            side: SIDE_BUY,
            time_in_force: TIF_POST_ONLY,
            reduce_only: true,
            position_side: POSITION_SIDE_NONE,
            margin_mode: MARGIN_MODE_NONE,
            plan_trigger_price_type: 0,
            plan_execute_order_type: 0,
        });
        assert_eq!(params[0], CATEGORY_FUTURES);
        assert_eq!(params[1], ORDER_TYPE_LIMIT);
        assert_eq!(params[2], SIDE_BUY);
        assert_eq!(params[3], TIF_POST_ONLY);
        assert_eq!(params[6], 1);
        assert_eq!(params[7], POSITION_SIDE_NONE);

        let place = encode_place_order_calldata(
            [1u8; 20],
            [2u8; 32],
            7,
            params,
            abi_u128(100),
            abi_u128(200),
            abi_u128(0),
        );
        assert_eq!(place.len(), 4 + 9 * 32);

        let trig = encode_place_trigger_order_calldata(
            [1u8; 20],
            [2u8; 32],
            7,
            params,
            abi_u128(200),
            abi_u128(100),
            abi_u128(99),
        );
        assert_eq!(trig.len(), 4 + 9 * 32);

        let lev = encode_update_leverage_calldata([1u8; 20], 10, 7);
        assert_eq!(lev.len(), 4 + 5 * 32);
    }
}
