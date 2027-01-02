//! Hyperliquid L1 action signing (phase 5A §4) — pure Rust, no
//! alloy/ethers/msgpack crates.
//!
//! The construction is the official Python SDK's `sign_l1_action`
//! (`hyperliquid/utils/signing.py`, verified 2026-11-26 against the
//! SDK source and the API docs):
//!
//! ```text
//! action_hash = keccak256(msgpack(action) || nonce_be8 || 0x00)
//!     // vaultAddress is always None here (no vaults/subaccounts):
//!     // a 0x00 flag byte, nothing else. expires_after is None:
//!     // nothing appended.
//! phantom agent = { source: "a" (mainnet), connectionId: action_hash }
//! EIP-712: domain { name: "Exchange", version: "1", chainId: 1337,
//!          verifyingContract: 0x0 }
//!          type Agent(string source, bytes32 connectionId)
//! signature = { r, s, v } over the EIP-712 digest, v = 27/28.
//! ```
//!
//! The msgpack encoder below is a minimal hand-roll for the action
//! shapes only (maps, arrays, strings, uints, bools). Key order is
//! the SDK's insertion order and MUST be preserved — the server
//! re-encodes the action the same way, so a different order breaks
//! the signature. Every encoder output is covered by golden vectors
//! generated with the real SDK (same key, action and nonce) in the
//! tests at the bottom of this file.
//!
//! The signing key is the account's Agent/API wallet private key.
//! It never enters a log line or an error message.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use k256::ecdsa::SigningKey;
use rand::Rng;
use sha3::{Digest, Keccak256};

use crate::core::util::now_ms;

/// EIP-712 domain chain id for L1 actions (NOT 42161 — the SDK's
/// `l1_payload` uses 1337).
const L1_CHAIN_ID: u64 = 1337;

/// Ordered msgpack value. Maps keep insertion order on purpose.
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

/// Zero-heap stack buffer for Hyperliquid L1 msgpack encoding (falls back to a
/// heap `Vec<u8>` only if an unexpectedly large batch action exceeds `N` bytes).
pub struct MsgpackBuf<const N: usize> {
    stack: [u8; N],
    len: usize,
    overflow: Option<Vec<u8>>,
}

impl<const N: usize> Default for MsgpackBuf<N> {
    fn default() -> Self {
        Self::new()
    }
}

impl<const N: usize> MsgpackBuf<N> {
    pub fn new() -> Self {
        Self {
            stack: [0u8; N],
            len: 0,
            overflow: None,
        }
    }

    pub fn push(&mut self, b: u8) {
        if let Some(v) = &mut self.overflow {
            v.push(b);
            return;
        }
        if self.len < N {
            self.stack[self.len] = b;
            self.len += 1;
        } else {
            let mut v = Vec::with_capacity(N.saturating_mul(2).max(16));
            v.extend_from_slice(&self.stack[..self.len]);
            v.push(b);
            self.overflow = Some(v);
        }
    }

    pub fn extend_from_slice(&mut self, slice: &[u8]) {
        if let Some(v) = &mut self.overflow {
            v.extend_from_slice(slice);
            return;
        }
        if self.len.saturating_add(slice.len()) <= N {
            self.stack[self.len..self.len + slice.len()].copy_from_slice(slice);
            self.len += slice.len();
        } else {
            let mut v = Vec::with_capacity(self.len.saturating_add(slice.len()).max(N));
            v.extend_from_slice(&self.stack[..self.len]);
            v.extend_from_slice(slice);
            self.overflow = Some(v);
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        match &self.overflow {
            Some(v) => v.as_slice(),
            None => &self.stack[..self.len],
        }
    }

    pub fn is_heap_backed(&self) -> bool {
        self.overflow.is_some()
    }
}

pub trait MsgpackSink {
    fn push_byte(&mut self, b: u8);
    fn push_slice(&mut self, s: &[u8]);
}

impl MsgpackSink for Vec<u8> {
    #[inline]
    fn push_byte(&mut self, b: u8) {
        self.push(b);
    }
    #[inline]
    fn push_slice(&mut self, s: &[u8]) {
        self.extend_from_slice(s);
    }
}

impl<const N: usize> MsgpackSink for MsgpackBuf<N> {
    #[inline]
    fn push_byte(&mut self, b: u8) {
        self.push(b);
    }
    #[inline]
    fn push_slice(&mut self, s: &[u8]) {
        self.extend_from_slice(s);
    }
}

/// Minimal msgpack encoder (spec: fixmap/fixarray/fixstr, uint
/// 8/16/32/64, int 8/16/32/64, str8/16/32, array16/32, map16/32).
/// Only the value kinds actions use are supported; anything else
/// (floats, binary) is a hard error, never silently mis-encoded.
pub fn encode_msgpack(v: &Mp, out: &mut Vec<u8>) {
    encode_msgpack_into(v, out);
}

pub fn encode_msgpack_into<S: MsgpackSink>(v: &Mp, out: &mut S) {
    match v {
        Mp::Nil => out.push_byte(0xc0),
        Mp::Bool(true) => out.push_byte(0xc3),
        Mp::Bool(false) => out.push_byte(0xc2),
        Mp::UInt(n) => encode_uint(*n, out),
        Mp::Int(n) => encode_int(*n, out),
        Mp::Str(s) => {
            let b = s.as_bytes();
            match b.len() {
                0..=31 => out.push_byte(0xa0 | b.len() as u8),
                32..=255 => {
                    out.push_byte(0xd9);
                    out.push_byte(b.len() as u8);
                }
                256..=65535 => {
                    out.push_byte(0xda);
                    out.push_slice(&(b.len() as u16).to_be_bytes());
                }
                _ => {
                    out.push_byte(0xdb);
                    out.push_slice(&(b.len() as u32).to_be_bytes());
                }
            }
            out.push_slice(b);
        }
        Mp::Array(items) => {
            match items.len() {
                0..=15 => out.push_byte(0x90 | items.len() as u8),
                16..=65535 => {
                    out.push_byte(0xdc);
                    out.push_slice(&(items.len() as u16).to_be_bytes());
                }
                _ => {
                    out.push_byte(0xdd);
                    out.push_slice(&(items.len() as u32).to_be_bytes());
                }
            }
            for item in items {
                encode_msgpack_into(item, out);
            }
        }
        Mp::Map(entries) => {
            match entries.len() {
                0..=15 => out.push_byte(0x80 | entries.len() as u8),
                16..=65535 => {
                    out.push_byte(0xde);
                    out.push_slice(&(entries.len() as u16).to_be_bytes());
                }
                _ => {
                    out.push_byte(0xdf);
                    out.push_slice(&(entries.len() as u32).to_be_bytes());
                }
            }
            for (k, val) in entries {
                encode_msgpack_into(&Mp::Str(k), out);
                encode_msgpack_into(val, out);
            }
        }
    }
}

fn encode_uint<S: MsgpackSink>(n: u64, out: &mut S) {
    match n {
        0..=127 => out.push_byte(n as u8),
        128..=255 => {
            out.push_byte(0xcc);
            out.push_byte(n as u8);
        }
        256..=65535 => {
            out.push_byte(0xcd);
            out.push_slice(&(n as u16).to_be_bytes());
        }
        65536..=4_294_967_295 => {
            out.push_byte(0xce);
            out.push_slice(&(n as u32).to_be_bytes());
        }
        _ => {
            out.push_byte(0xcf);
            out.push_slice(&n.to_be_bytes());
        }
    }
}

fn encode_int<S: MsgpackSink>(n: i64, out: &mut S) {
    if n >= 0 {
        encode_uint(n as u64, out);
        return;
    }
    match n {
        -32..=-1 => out.push_byte(0xe0 | (n + 32) as u8),
        -128..=-33 => {
            out.push_byte(0xd0);
            out.push_byte(n as u8);
        }
        -32768..=-129 => {
            out.push_byte(0xd1);
            out.push_slice(&(n as i16).to_be_bytes());
        }
        -2_147_483_648..=-32_769 => {
            out.push_byte(0xd2);
            out.push_slice(&(n as i32).to_be_bytes());
        }
        _ => {
            out.push_byte(0xd3);
            out.push_slice(&n.to_be_bytes());
        }
    }
}

fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut h = Keccak256::new();
    h.update(data);
    h.finalize().into()
}

/// `action_hash` from the SDK: keccak256(msgpack(action) || nonce
/// (8 bytes big-endian) || 0x00). The trailing 0x00 is the
/// vault-address flag for `vaultAddress = None`; no `expires_after`
/// is ever appended (we never set one).
pub fn action_hash(action: &Mp, nonce: u64) -> [u8; 32] {
    action_hash_with_expiry(action, nonce, None)
}

pub fn action_hash_with_expiry(action: &Mp, nonce: u64, expires_after: Option<u64>) -> [u8; 32] {
    let mut data = MsgpackBuf::<1024>::new();
    encode_msgpack_into(action, &mut data);
    data.extend_from_slice(&nonce.to_be_bytes());
    data.push(0x00);
    if let Some(exp) = expires_after {
        data.push(0x00);
        data.extend_from_slice(&exp.to_be_bytes());
    }
    keccak256(data.as_slice())
}

static DOMAIN_SEP: OnceLock<[u8; 32]> = OnceLock::new();
static AGENT_TYPE_HASH: OnceLock<[u8; 32]> = OnceLock::new();
static SOURCE_HASH: OnceLock<[u8; 32]> = OnceLock::new();

fn domain_sep() -> &'static [u8; 32] {
    DOMAIN_SEP.get_or_init(|| {
        let domain_type = keccak256(
            b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
        );
        let mut enc = [0u8; 32 * 5];
        enc[0..32].copy_from_slice(&domain_type);
        enc[32..64].copy_from_slice(&keccak256(b"Exchange"));
        enc[64..96].copy_from_slice(&keccak256(b"1"));
        // chainId is a uint256: 32 bytes, big-endian, left-padded.
        enc[120..128].copy_from_slice(&L1_CHAIN_ID.to_be_bytes());
        // bytes 128..160 remain 0x00 (verifyingContract = 0x0).
        keccak256(&enc)
    })
}

fn agent_type_hash() -> &'static [u8; 32] {
    AGENT_TYPE_HASH.get_or_init(|| keccak256(b"Agent(string source,bytes32 connectionId)"))
}

fn source_hash() -> &'static [u8; 32] {
    SOURCE_HASH.get_or_init(|| keccak256(b"a"))
}

/// EIP-712 digest of the phantom agent `{ source: "a", connectionId:
/// hash }` under domain Exchange/1/1337/0x0.
fn l1_digest(hash: [u8; 32]) -> [u8; 32] {
    let mut s = [0u8; 32 * 3];
    s[0..32].copy_from_slice(agent_type_hash());
    s[32..64].copy_from_slice(source_hash());
    s[64..96].copy_from_slice(&hash);
    let struct_hash = keccak256(&s);

    let mut d = [0u8; 66];
    d[0] = 0x19;
    d[1] = 0x01;
    d[2..34].copy_from_slice(domain_sep());
    d[34..66].copy_from_slice(&struct_hash);
    keccak256(&d)
}

/// The `/exchange` signature object: r/s as `0x`-prefixed 32-byte
/// hex, v as 27/28.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HlSignature {
    pub r: String,
    pub s: String,
    pub v: u8,
}

/// Parse a validated secp256k1 `SigningKey` directly from a 32-byte agent secret.
/// Adapters own the parsed `SigningKey` directly (zero global mutex cache).
pub fn signing_key_from_secret(secret: &[u8; 32]) -> Result<SigningKey, String> {
    SigningKey::from_bytes((&secret[..]).into())
        .map_err(|_| "Agent 钱包私钥格式不正确".to_string())
}

/// Sign an L1 action directly with an adapter-owned `SigningKey` (zero global
/// mutex lookup, zero key re-parsing, zero-heap stack msgpack encoding).
pub fn sign_l1_action_with_key(
    sk: &SigningKey,
    action: &Mp,
    nonce: u64,
    expires_after: Option<u64>,
) -> Result<HlSignature, String> {
    let digest = l1_digest(action_hash_with_expiry(action, nonce, expires_after));
    let (sig, recid) = sk
        .sign_prehash_recoverable(&digest)
        .map_err(|e| format!("EIP-712 签名失败：{e}"))?;
    let b = sig.to_bytes();
    Ok(HlSignature {
        r: format!("0x{}", hex::encode(&b[..32])),
        s: format!("0x{}", hex::encode(&b[32..])),
        v: recid.to_byte() + 27,
    })
}

/// Sign an L1 action with an agent private key. Deterministic
/// (RFC 6979) ECDSA, so the same key + action + nonce always yields
/// the same signature — the golden-vector tests rely on that.
pub fn sign_l1_action(secret: &[u8; 32], action: &Mp, nonce: u64) -> Result<HlSignature, String> {
    sign_l1_action_with_expiry(secret, action, nonce, None)
}

pub fn sign_l1_action_with_expiry(
    secret: &[u8; 32],
    action: &Mp,
    nonce: u64,
    expires_after: Option<u64>,
) -> Result<HlSignature, String> {
    let sk = signing_key_from_secret(secret)?;
    sign_l1_action_with_key(&sk, action, nonce, expires_after)
}

/// One globally shared, strictly increasing nonce per signing
/// address (task book §4). Hyperliquid and Entropy share the same
/// signing address space, so a single allocator for both is what
/// keeps their nonces from colliding. `next` never returns a value
/// below the current wall-clock millisecond, and never repeats.
pub struct NonceAllocator;

static NONCE_LAST: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();

fn nonce_last() -> &'static Mutex<HashMap<String, u64>> {
    NONCE_LAST.get_or_init(|| Mutex::new(HashMap::new()))
}

impl NonceAllocator {
    pub fn next(address: &str) -> u64 {
        Self::next_at(address, now_ms() as u64)
    }

    /// Testable core: `now` is injected so tests are deterministic.
    pub fn next_at(address: &str, now: u64) -> u64 {
        let key = address.to_ascii_lowercase();
        let mut map = nonce_last().lock().unwrap_or_else(|e| e.into_inner());
        let last = map.get(&key).copied().unwrap_or(0);
        let next = now.max(last.saturating_add(1));
        map.insert(key, next);
        next
    }
}

/// A fresh client order id: 16 random bytes as `0x` + 32 hex chars
/// (the docs' cloid format). Unique per order; the exchange rejects
/// a reused cloid.
pub fn generate_cloid() -> String {
    let mut rng = rand::thread_rng();
    let mut bytes = [0u8; 16];
    rng.fill(&mut bytes);
    format!("0x{}", hex::encode(bytes))
}

/// Decode and validate an EVM agent private key (64 hex chars, optional 0x prefix,
/// valid non-zero secp256k1 scalar < N). Shared by Hyperliquid/Entropy.
pub fn decode_agent_secret(hex_str: &str) -> Result<zeroize::Zeroizing<[u8; 32]>, String> {
    let trimmed = hex_str.trim();
    let s = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    let bytes = zeroize::Zeroizing::new(
        hex::decode(s).map_err(|_| "Agent 钱包私钥格式不正确（应为 64 位十六进制）".to_string())?,
    );
    if bytes.len() != 32 {
        return Err("Agent 钱包私钥格式不正确（应为 64 位十六进制）".to_string());
    }
    let mut arr = zeroize::Zeroizing::new([0u8; 32]);
    arr.copy_from_slice(&bytes);
    k256::ecdsa::SigningKey::from_bytes((&arr[..]).into())
        .map_err(|_| "Agent 钱包私钥无效（超出 secp256k1 合法范围）".to_string())?;
    Ok(arr)
}

/// Ethereum address of an EVM agent private key (lowercase, no checksum).
/// Returns `Err` instead of panicking on invalid scalars.
pub fn try_address_from_secret(secret: &[u8; 32]) -> Result<String, String> {
    let sk = k256::ecdsa::SigningKey::from_bytes((&secret[..]).into())
        .map_err(|_| "Agent 钱包私钥无效（超出 secp256k1 合法范围）".to_string())?;
    let pt = sk.verifying_key().to_encoded_point(false);
    let hash = keccak256(&pt.as_bytes()[1..]);
    Ok(format!("0x{}", hex::encode(&hash[12..])))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fixed test key (never a real key). Its address, per the SDK:
    /// 0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a.
    fn test_secret() -> [u8; 32] {
        [0x11u8; 32]
    }

    const NONCE: u64 = 1_700_000_000_000;

    #[test]
    fn msgpack_buf_zero_heap_and_overflow_fallback() {
        let mut stack_buf = MsgpackBuf::<1024>::new();
        encode_msgpack_into(&order_action(), &mut stack_buf);
        assert!(!stack_buf.is_heap_backed());

        let mut vec_buf = Vec::new();
        encode_msgpack(&order_action(), &mut vec_buf);
        assert_eq!(stack_buf.as_slice(), vec_buf.as_slice());

        let mut tiny_buf = MsgpackBuf::<8>::new();
        encode_msgpack_into(&order_action(), &mut tiny_buf);
        assert!(tiny_buf.is_heap_backed());
        assert_eq!(tiny_buf.as_slice(), vec_buf.as_slice());
    }

    #[test]
    fn sign_l1_action_with_owned_key_matches_secret_wrapper() {
        let secret = test_secret();
        let sk = signing_key_from_secret(&secret).expect("valid key");
        let sig_a = sign_l1_action(&secret, &order_action(), NONCE).expect("wrapper");
        let sig_b =
            sign_l1_action_with_key(&sk, &order_action(), NONCE, None).expect("owned key");
        assert_eq!(sig_a, sig_b);
    }


    /// The order action from the golden-vector run, in SDK key order.
    fn order_action<'a>() -> Mp<'a> {
        Mp::Map(vec![
            ("type", Mp::Str("order")),
            (
                "orders",
                Mp::Array(vec![Mp::Map(vec![
                    ("a", Mp::UInt(0)),
                    ("b", Mp::Bool(true)),
                    ("p", Mp::Str("90000")),
                    ("s", Mp::Str("0.01")),
                    ("r", Mp::Bool(false)),
                    (
                        "t",
                        Mp::Map(vec![("limit", Mp::Map(vec![("tif", Mp::Str("Gtc"))]))]),
                    ),
                    ("c", Mp::Str("0x1234567890abcdef1234567890abcdef")),
                ])]),
            ),
            ("grouping", Mp::Str("na")),
        ])
    }

    fn cancel_action<'a>() -> Mp<'a> {
        Mp::Map(vec![
            ("type", Mp::Str("cancel")),
            (
                "cancels",
                Mp::Array(vec![Mp::Map(vec![
                    ("a", Mp::UInt(0)),
                    ("o", Mp::UInt(77_738_308)),
                ])]),
            ),
        ])
    }

    fn cancel_by_cloid_action<'a>() -> Mp<'a> {
        Mp::Map(vec![
            ("type", Mp::Str("cancelByCloid")),
            (
                "cancels",
                Mp::Array(vec![Mp::Map(vec![
                    ("asset", Mp::UInt(0)),
                    ("cloid", Mp::Str("0x1234567890abcdef1234567890abcdef")),
                ])]),
            ),
        ])
    }

    fn pack_hex(v: &Mp) -> String {
        let mut out = Vec::new();
        encode_msgpack(v, &mut out);
        hex::encode(out)
    }

    /// Regenerated 2026-11-27 with the CURRENT official Python SDK:
    /// `float_to_wire(90000.0)` is now "90000" (the old vector's
    /// "90000.0" no longer matches what the SDK emits — see D8).
    #[test]
    fn msgpack_matches_the_official_sdk() {
        assert_eq!(
            pack_hex(&order_action()),
            "83a474797065a56f72646572a66f72646572739187a16100a162c3a170a53930303030a173a4302e3031a172c2a17481a56c696d697481a3746966a3477463a163d92230783132333435363738393061626364656631323334353637383930616263646566a867726f7570696e67a26e61"
        );
        assert_eq!(
            pack_hex(&cancel_action()),
            "82a474797065a663616e63656ca763616e63656c739182a16100a16fce04a23144"
        );
        assert_eq!(
            pack_hex(&cancel_by_cloid_action()),
            "82a474797065ad63616e63656c4279436c6f6964a763616e63656c739182a5617373657400a5636c6f6964d92230783132333435363738393061626364656631323334353637383930616263646566"
        );
        // Spec spot checks: fixmap/fixstr/fixint boundaries.
        assert_eq!(pack_hex(&Mp::Map(vec![("a", Mp::UInt(1))])), "81a16101");
        assert_eq!(pack_hex(&Mp::UInt(127)), "7f");
        assert_eq!(pack_hex(&Mp::UInt(128)), "cc80");
        assert_eq!(pack_hex(&Mp::Int(-1)), "ff");
        assert_eq!(pack_hex(&Mp::Int(-33)), "d0df");
        assert_eq!(pack_hex(&Mp::Bool(true)), "c3");
        assert_eq!(pack_hex(&Mp::Nil), "c0");
    }

    /// Trigger (TP/SL) order action, built by the PRODUCTION builder
    /// (`venues::hyperliquid::order::build_order_action`) — not a
    /// hand-built copy — so this covers the path `place_order`
    /// actually sends. Expected bytes were produced by running the
    /// official Python SDK (2026-11-27):
    /// `order_request_to_order_wire` (limit_px 90000.0, trigger
    /// {triggerPx 90000.0, isMarket True, tpsl "sl"}, reduce_only
    /// True, cloid 0x1234…cdef) + `order_wires_to_order_action`
    /// (grouping "positionTpsl"), then `msgpack.packb`. The SDK's
    /// `float_to_wire` normalizes 90000.0 to "90000" — the same
    /// strings our `decimal_to_wire` emits.
    #[test]
    fn trigger_order_action_matches_the_official_sdk() {
        use crate::venues::hyperliquid::order::{build_order_action, OrderTypeWire};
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
        // The JSON body mirrors the signed action (same values,
        // same trigger variant, positionTpsl grouping).
        assert_eq!(json["grouping"].as_str(), Some("positionTpsl"));
        assert_eq!(
            json["orders"][0]["t"]["trigger"]["triggerPx"].as_str(),
            Some("90000")
        );
        assert_eq!(
            json["orders"][0]["t"]["trigger"]["tpsl"].as_str(),
            Some("sl")
        );
        assert_eq!(json["orders"][0]["r"].as_bool(), Some(true));
    }

    #[test]
    fn action_hash_matches_the_official_sdk() {
        assert_eq!(
            hex::encode(action_hash(&order_action(), NONCE)),
            "f9472055867c66bfa69652f2d14acbef1417433df82e5ed8edeb4217b76fecef"
        );
        assert_eq!(
            hex::encode(action_hash(&cancel_action(), NONCE)),
            "99f95e9c3ec4a58b28dd8ea91529b4d305494e7601c1b6e6fe631fac3168c298"
        );
        assert_eq!(
            hex::encode(action_hash(&cancel_by_cloid_action(), NONCE)),
            "435c79a1720d068d43b842b0e6b5386afe432bf4d9eb2950dd4c07b67cef7322"
        );
    }

    #[test]
    fn l1_signature_matches_the_official_sdk() {
        let sig = sign_l1_action(&test_secret(), &order_action(), NONCE).unwrap();
        assert_eq!(
            sig.r,
            "0xe10269ab7ef1aeb276caed45037bc41ef59cdc51e09a09d5f8019958e5e0a00b"
        );
        assert_eq!(
            sig.s,
            "0x78c359113c7f8ce401cfaeba766be53bf7239481b9bd74a0f0dcc917a9118e97"
        );
        assert_eq!(sig.v, 27);

        let sig = sign_l1_action(&test_secret(), &cancel_action(), NONCE).unwrap();
        assert_eq!(
            sig.r,
            "0x3986d56d1ab47591cb36a259d0d3d912538e9dac40ce0971da65ebcef560c138"
        );
        assert_eq!(
            sig.s,
            "0x2fc8ac319585fe8df01871cd7b4e62b389614bf2510b0e0c7fc9aea0abd22d3c"
        );
        assert_eq!(sig.v, 28);

        let sig = sign_l1_action(&test_secret(), &cancel_by_cloid_action(), NONCE).unwrap();
        assert_eq!(
            sig.r,
            "0x3076116ebf4f6f1b5cab4c1a85db2ab4e1a178c539ccfa3ce485466e0f346cbd"
        );
        assert_eq!(
            sig.s,
            "0x796b0c80874293d153546a099cfc5b7c1f6d5a1367fd7fbf482d2bfef2ebb079"
        );
        assert_eq!(sig.v, 27);
    }

    #[test]
    fn nonce_allocator_is_strictly_increasing_under_concurrency() {
        let addr = "0xnonce-test-concurrent";
        let mut handles = Vec::new();
        for _ in 0..8 {
            handles.push(std::thread::spawn(move || {
                (0..100)
                    .map(|_| NonceAllocator::next(addr))
                    .collect::<Vec<u64>>()
            }));
        }
        let mut all: Vec<u64> = Vec::new();
        for h in handles {
            all.extend(h.join().unwrap());
        }
        all.sort_unstable();
        assert_eq!(all.len(), 800);
        for w in all.windows(2) {
            assert!(w[1] > w[0], "nonce repeated or went backwards");
        }
    }

    #[test]
    fn nonce_allocator_never_goes_below_wall_clock() {
        let addr = "0xnonce-test-clock";
        let a = NonceAllocator::next_at(addr, 1_000);
        let b = NonceAllocator::next_at(addr, 500);
        assert_eq!(a, 1_000);
        assert_eq!(b, 1_001, "a smaller `now` must still move forward");
        let c = NonceAllocator::next_at("0xnonce-test-other", 500);
        assert_eq!(c, 500, "different addresses are independent");
    }

    #[test]
    fn nonce_allocator_normalizes_address_case() {
        let n1 = NonceAllocator::next_at("0xAbCdEf0000000000000000000000000000000099", 5_000);
        let n2 = NonceAllocator::next_at("0xabcdef0000000000000000000000000000000099", 5_000);
        let n3 = NonceAllocator::next_at("0xABCDEF0000000000000000000000000000000099", 4_000);
        assert_eq!(n1, 5_000);
        assert_eq!(n2, 5_001);
        assert_eq!(n3, 5_002);
    }

    #[test]
    fn cloid_format_is_128_bit_hex() {
        let c = generate_cloid();
        assert!(c.starts_with("0x"));
        assert_eq!(c.len(), 34);
        assert!(c[2..].chars().all(|ch| ch.is_ascii_hexdigit()));
        assert_ne!(generate_cloid(), generate_cloid());
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{decode_agent_secret, try_address_from_secret};

    proptest! {
        #[test]
        fn p_n7_evm_secret_decode_never_panics(bytes in prop::array::uniform32(any::<u8>())) {
            let hex_str = format!("0x{}", hex::encode(bytes));
            let dec = decode_agent_secret(&hex_str);
            let addr = try_address_from_secret(&bytes);
            prop_assert_eq!(dec.is_ok(), addr.is_ok());
            if let Ok(a) = addr {
                prop_assert!(a.starts_with("0x") && a.len() == 42);
            }
        }
    }
}
