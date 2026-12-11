//! Hyperliquid L1 action signing — pure Rust (`k256` + `sha3`), zero
//! external msgpack/alloy crates.
//!
//! Matches the official Hyperliquid Python SDK `sign_l1_action`:
//! - `action_hash = keccak256(msgpack(action) || nonce_be8 || 0x00)`
//! - EIP-712 domain `{ name: "Exchange", version: "1", chainId: 1337, verifyingContract: 0x0 }`
//! - Phantom agent `{ source: "a", connectionId: action_hash }`
//! - RFC 6979 deterministic ECDSA `{ r, s, v }` (`v` in `{27, 28}`).

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use k256::ecdsa::signature::hazmat::PrehashSigner;
use k256::ecdsa::{RecoveryId, Signature, SigningKey, VerifyingKey};
use rand::Rng;
use sha3::{Digest, Keccak256};

use crate::common::now_ms;

const L1_CHAIN_ID: u64 = 1337;

/// Ordered msgpack value preserving map key insertion order (required by HL).
#[derive(Clone, Debug)]
pub enum Mp<'a> {
    Nil,
    Bool(bool),
    UInt(u64),
    Int(i64),
    Str(&'a str),
    Array(Vec<Mp<'a>>),
    Map(Vec<(&'a str, Mp<'a>)>),
}

/// Minimal msgpack encoder pinned to Hyperliquid SDK golden vectors.
pub fn encode_msgpack(v: &Mp, out: &mut Vec<u8>) {
    match v {
        Mp::Nil => out.push(0xc0),
        Mp::Bool(true) => out.push(0xc3),
        Mp::Bool(false) => out.push(0xc2),
        Mp::UInt(n) => encode_uint(*n, out),
        Mp::Int(n) => encode_int(*n, out),
        Mp::Str(s) => {
            let b = s.as_bytes();
            match b.len() {
                0..=31 => out.push(0xa0 | b.len() as u8),
                32..=255 => {
                    out.push(0xd9);
                    out.push(b.len() as u8);
                }
                256..=65535 => {
                    out.push(0xda);
                    out.extend_from_slice(&(b.len() as u16).to_be_bytes());
                }
                _ => {
                    out.push(0xdb);
                    out.extend_from_slice(&(b.len() as u32).to_be_bytes());
                }
            }
            out.extend_from_slice(b);
        }
        Mp::Array(items) => {
            match items.len() {
                0..=15 => out.push(0x90 | items.len() as u8),
                16..=65535 => {
                    out.push(0xdc);
                    out.extend_from_slice(&(items.len() as u16).to_be_bytes());
                }
                _ => {
                    out.push(0xdd);
                    out.extend_from_slice(&(items.len() as u32).to_be_bytes());
                }
            }
            for item in items {
                encode_msgpack(item, out);
            }
        }
        Mp::Map(entries) => {
            match entries.len() {
                0..=15 => out.push(0x80 | entries.len() as u8),
                16..=65535 => {
                    out.push(0xde);
                    out.extend_from_slice(&(entries.len() as u16).to_be_bytes());
                }
                _ => {
                    out.push(0xdf);
                    out.extend_from_slice(&(entries.len() as u32).to_be_bytes());
                }
            }
            for (k, val) in entries {
                encode_msgpack(&Mp::Str(k), out);
                encode_msgpack(val, out);
            }
        }
    }
}

fn encode_uint(n: u64, out: &mut Vec<u8>) {
    match n {
        0..=127 => out.push(n as u8),
        128..=255 => {
            out.push(0xcc);
            out.push(n as u8);
        }
        256..=65535 => {
            out.push(0xcd);
            out.extend_from_slice(&(n as u16).to_be_bytes());
        }
        65536..=4_294_967_295 => {
            out.push(0xce);
            out.extend_from_slice(&(n as u32).to_be_bytes());
        }
        _ => {
            out.push(0xcf);
            out.extend_from_slice(&n.to_be_bytes());
        }
    }
}

fn encode_int(n: i64, out: &mut Vec<u8>) {
    if n >= 0 {
        encode_uint(n as u64, out);
        return;
    }
    match n {
        -32..=-1 => out.push(0xe0 | (n + 32) as u8),
        -128..=-33 => {
            out.push(0xd0);
            out.push(n as u8);
        }
        -32768..=-129 => {
            out.push(0xd1);
            out.extend_from_slice(&(n as i16).to_be_bytes());
        }
        -2_147_483_648..=-32_769 => {
            out.push(0xd2);
            out.extend_from_slice(&(n as i32).to_be_bytes());
        }
        _ => {
            out.push(0xd3);
            out.extend_from_slice(&n.to_be_bytes());
        }
    }
}

fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut h = Keccak256::new();
    h.update(data);
    h.finalize().into()
}

/// `keccak256(msgpack(action) || nonce_be8 || 0x00)`.
pub fn action_hash(action: &Mp, nonce: u64) -> [u8; 32] {
    let mut data = Vec::new();
    encode_msgpack(action, &mut data);
    data.extend_from_slice(&nonce.to_be_bytes());
    data.push(0x00);
    keccak256(&data)
}

fn l1_digest(hash: [u8; 32]) -> [u8; 32] {
    let domain_type = keccak256(
        b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
    );
    let mut enc = Vec::with_capacity(32 * 5);
    enc.extend_from_slice(&domain_type);
    enc.extend_from_slice(&keccak256(b"Exchange"));
    enc.extend_from_slice(&keccak256(b"1"));
    let mut chain = [0u8; 32];
    chain[24..32].copy_from_slice(&L1_CHAIN_ID.to_be_bytes());
    enc.extend_from_slice(&chain);
    enc.extend_from_slice(&[0u8; 32]);
    let domain_sep = keccak256(&enc);

    let agent_type = keccak256(b"Agent(string source,bytes32 connectionId)");
    let mut s = Vec::with_capacity(32 * 3);
    s.extend_from_slice(&agent_type);
    s.extend_from_slice(&keccak256(b"a"));
    s.extend_from_slice(&hash);
    let struct_hash = keccak256(&s);

    let mut d = Vec::with_capacity(66);
    d.extend_from_slice(&[0x19, 0x01]);
    d.extend_from_slice(&domain_sep);
    d.extend_from_slice(&struct_hash);
    keccak256(&d)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HlSignature {
    pub r: String,
    pub s: String,
    pub v: u8,
}

pub fn sign_l1_action(secret: &[u8; 32], action: &Mp, nonce: u64) -> Result<HlSignature, String> {
    let sk = SigningKey::from_bytes((&secret[..]).into())
        .map_err(|_| "Agent 钱包私钥格式不正确".to_string())?;
    let digest = l1_digest(action_hash(action, nonce));
    let sig: Signature = sk
        .sign_prehash(&digest)
        .map_err(|e| format!("EIP-712 签名失败：{e}"))?;
    for id in [0u8, 1] {
        let recid = RecoveryId::from_byte(id).ok_or_else(|| "EIP-712 签名失败".to_string())?;
        if let Ok(vk) = VerifyingKey::recover_from_prehash(&digest, &sig, recid)
            && vk == *sk.verifying_key()
        {
            let b = sig.to_bytes();
            return Ok(HlSignature {
                r: format!("0x{}", hex::encode(&b[..32])),
                s: format!("0x{}", hex::encode(&b[32..])),
                v: id + 27,
            });
        }
    }
    Err("EIP-712 签名失败：无法确定 recovery id".to_string())
}

/// Strictly increasing nonce allocator shared across Hyperliquid and Entropy
/// for the same signing address.
pub struct NonceAllocator;

static NONCE_LAST: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();

fn nonce_last() -> &'static Mutex<HashMap<String, u64>> {
    NONCE_LAST.get_or_init(|| Mutex::new(HashMap::new()))
}

impl NonceAllocator {
    pub fn next(address: &str) -> u64 {
        Self::next_at(address, now_ms() as u64)
    }

    pub fn next_at(address: &str, now: u64) -> u64 {
        let mut map = nonce_last().lock().unwrap_or_else(|e| e.into_inner());
        let last = map.get(address).copied().unwrap_or(0);
        let next = now.max(last.saturating_add(1));
        map.insert(address.to_string(), next);
        next
    }
}

/// Generate a fresh 16-byte `0x...` client order id (`cloid`).
pub fn generate_cloid() -> String {
    let mut rng = rand::thread_rng();
    let mut bytes = [0u8; 16];
    rng.fill(&mut bytes);
    format!("0x{}", hex::encode(bytes))
}

/// Decode and validate a 32-byte secp256k1 agent private key (optional `0x`).
pub fn decode_agent_secret(hex_str: &str) -> Result<[u8; 32], String> {
    let s = hex_str.trim();
    let s = s.strip_prefix("0x").unwrap_or(s);
    let bytes = hex::decode(s)
        .map_err(|_| "Agent 钱包私钥格式不正确（应为 64 位十六进制）".to_string())?;
    let arr: [u8; 32] = bytes
        .try_into()
        .map_err(|_| "Agent 钱包私钥格式不正确（应为 64 位十六进制）".to_string())?;
    SigningKey::from_bytes((&arr[..]).into())
        .map_err(|_| "Agent 钱包私钥无效（超出 secp256k1 合法范围）".to_string())?;
    Ok(arr)
}

/// Derive lowercase Ethereum address from a 32-byte private key.
pub fn try_address_from_secret(secret: &[u8; 32]) -> Result<String, String> {
    let sk = SigningKey::from_bytes((&secret[..]).into())
        .map_err(|_| "Agent 钱包私钥无效（超出 secp256k1 合法范围）".to_string())?;
    let pt = sk.verifying_key().to_encoded_point(false);
    let hash = keccak256(&pt.as_bytes()[1..]);
    Ok(format!("0x{}", hex::encode(&hash[12..])))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NONCE: u64 = 1_700_000_000_000;

    fn pack_hex(v: &Mp) -> String {
        let mut out = Vec::new();
        encode_msgpack(v, &mut out);
        hex::encode(out)
    }

    #[test]
    fn msgpack_and_trigger_golden_vectors_match_official_sdk() {
        use crate::hyperliquid::order::{OrderTypeWire, build_order_action};
        let (mp, json) = build_order_action(
            0,
            true,
            "90000",
            "0.01",
            true,
            OrderTypeWire::Trigger {
                is_market: true,
                trigger_px: "90000",
                tpsl: "sl",
            },
            "0x1234567890abcdef1234567890abcdef",
        );
        assert_eq!(
            pack_hex(&mp),
            "83a474797065a56f72646572a66f72646572739187a16100a162c3a170a53930303030a173a4302e3031a172c3a17481a77472696767657283a869734d61726b6574c3a9747269676765725078a53930303030a47470736ca2736ca163d92230783132333435363738393061626364656631323334353637383930616263646566a867726f7570696e67ac706f736974696f6e5470736c"
        );
        assert_eq!(
            hex::encode(action_hash(&mp, NONCE)),
            "458006e4203cc76df55e2527d51e36d62c10e00c3ec7b55d9b371d8351881d75"
        );
        assert_eq!(json["grouping"].as_str(), Some("positionTpsl"));

        let secret = [0x11u8; 32];
        assert_eq!(
            try_address_from_secret(&secret).unwrap(),
            "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a"
        );
        let sig = sign_l1_action(&secret, &mp, NONCE).expect("sign");
        assert!(sig.r.starts_with("0x") && sig.r.len() == 66);
        assert!(sig.s.starts_with("0x") && sig.s.len() == 66);
        assert!(sig.v == 27 || sig.v == 28);
    }

    #[test]
    fn nonce_allocator_is_strictly_monotonic() {
        let a = NonceAllocator::next_at("0xtest_mono", 100);
        let b = NonceAllocator::next_at("0xtest_mono", 100);
        let c = NonceAllocator::next_at("0xtest_mono", 50);
        assert_eq!(a, 100);
        assert_eq!(b, 101);
        assert_eq!(c, 102);
    }
}
