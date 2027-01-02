//! Pure Rust Lighter / RH Lighter signing: Schnorr over ECgFp5 with
//! Poseidon2 over the Goldilocks field, matching `elliottech/lighter-go` v1.0.12.
//!
//! Cryptographic design adapted from `monad-xyz/monte` (`crates/venues/src/lighter/signing.rs`,
//! Apache-2.0):
//! - Fixed-base 7-bit signed-window precomputed table of `G` with constant-time
//!   lookup (`subtle`) so secret nonce digits never leak via cache timing.
//! - Hedged Schnorr nonces: `k = SHA3-512(domain, key, seed, message, 32B OS random) mod n`,
//!   rejecting `k == 0`, plus per-signer in-memory fingerprint deduplication
//!   (`NONCES_REMEMBERED = 1_000_000`) to guarantee no nonce is ever reused.
//! - Private key bytes and seed are zeroized on `Drop` via `zeroize` and never
//!   appear in `Debug` output or error messages.
//! - Each `LighterSigner` instance owns its own `(chain_id, account_index, api_key_index, secret)`
//!   so Lighter Mainnet (`304`) and RH Lighter (`466324`) sign concurrently with zero
//!   global lock or client switching.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};

use goldilocks_crypto::{AffinePoint, Fp5Element, Goldilocks, Point, ScalarField};
use k256::ecdsa::{RecoveryId, Signature as EcdsaSignature, SigningKey, VerifyingKey};
use num_bigint::BigUint;
use poseidon_hash::hash_to_quintic_extension;
use rand::rngs::OsRng;
use rand::RngCore as _;
use sha3::{Digest, Keccak256, Sha3_256, Sha3_512};
use subtle::{Choice, ConditionallySelectable, ConstantTimeEq};
use zeroize::Zeroize;

use super::tx::{
    auth_message_hash, resolve_order_expiry, Tx, TxContext, DEFAULT_AUTH_TOKEN_TTL_SECS,
    DEFAULT_TX_EXPIRE_MS,
};
use super::LighterNetwork;

/// Separates hedged Schnorr nonces from any other hash of the key.
const NONCE_DOMAIN: &[u8] = b"deun/lighter/schnorr-nonce/v1";
/// Separates per-signer startup seed derivation.
const SEED_DOMAIN: &[u8] = b"deun/lighter/signer-seed/v1";
/// Separates nonce fingerprints stored for repeat detection.
const FINGERPRINT_DOMAIN: &[u8] = b"deun/lighter/nonce-fingerprint/v1";
/// ECgFp5 group order `n`, big-endian hex.
const ORDER_HEX: &str =
    "7ffffffd800000077ffffff1000000167fffffe6cfb80639e8885c39d724a09ce80fd996948bffe1";
/// Maximum recent nonce fingerprints retained per signer instance.
const NONCES_REMEMBERED: usize = 1_000_000;

/// Bytes of a scalar, field element, or hashed message (ECgFp5 Schnorr / Poseidon2).
pub const ELEMENT_BYTES: usize = 40;
pub const SIGNATURE_BYTES: usize = 80;

/// Bytes of a secp256k1 ECDSA private key and `r || s` signature (no `v`).
pub const ECDSA_KEY_BYTES: usize = 32;
pub const ECDSA_SIGNATURE_BYTES: usize = 64;

/// Lighter `/api/v1/apikeys` `key_type` discriminator.
pub const KEY_TYPE_SCHNORR_LEGACY: u8 = 0;
pub const KEY_TYPE_ECDSA: u8 = 1;

/// Revoked ECDSA public key sentinel returned by `/api/v1/apikeys` (`0x02` + 32 zero bytes).
pub const REVOKED_ECDSA_PUBLIC_KEY: &str =
    "0x020000000000000000000000000000000000000000000000000000000000000000";

/// Positive multiples `1..=64` per 7-bit window in signed radix-128 recoding
/// (`46 * 64 = 2,944` affine points of 80 bytes, ~230 KiB).
const WINDOW_BITS: usize = 7;
const WINDOW_ROWS: usize = 319_usize.div_ceil(WINDOW_BITS);
const WINDOW_MULTIPLES: usize = 1 << (WINDOW_BITS - 1);

/// One signed L2 transaction: the type the sequencer expects plus
/// the signed `txInfo` JSON and its hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SignedTx {
    pub tx_type: u8,
    pub tx_info: String,
    pub tx_hash: String,
}

/// Precomputed fixed-base table for the ECgFp5 generator `G`:
/// `table[row * 64 + (d - 1)] = d * 2^(7 * row) * G`
/// for `row in 0..46` and `d in 1..=64`.
fn generator_table() -> &'static [AffinePoint] {
    static TABLE: OnceLock<Box<[AffinePoint]>> = OnceLock::new();
    TABLE.get_or_init(|| {
        let total = WINDOW_ROWS * WINDOW_MULTIPLES;
        let mut projective = Vec::with_capacity(total);
        let mut base = Point::generator();
        for row in 0..WINDOW_ROWS {
            let mut acc = base;
            projective.push(acc);
            for _ in 1..WINDOW_MULTIPLES {
                acc = acc.add(&base);
                projective.push(acc);
            }
            if row + 1 < WINDOW_ROWS {
                base = acc.double();
            }
        }
        batch_to_affine(&projective).into_boxed_slice()
    })
}

/// Reduce each Goldilocks limb of `value` to `[0, p - 1]`.
fn canonicalize_fp5(value: Fp5Element) -> Fp5Element {
    Fp5Element([
        Goldilocks::from_canonical_u64(value.0[0].to_canonical_u64()),
        Goldilocks::from_canonical_u64(value.0[1].to_canonical_u64()),
        Goldilocks::from_canonical_u64(value.0[2].to_canonical_u64()),
        Goldilocks::from_canonical_u64(value.0[3].to_canonical_u64()),
        Goldilocks::from_canonical_u64(value.0[4].to_canonical_u64()),
    ])
}

/// Convert projective ECgFp5 points to affine coordinates with a single
/// `Fp5Element::inverse` via Montgomery's trick.
fn batch_to_affine(points: &[Point]) -> Vec<AffinePoint> {
    let n = points.len();
    if n == 0 {
        return Vec::new();
    }
    let mut zt = Vec::with_capacity(n);
    let mut prefix = Vec::with_capacity(n);
    let mut acc = Fp5Element::one();
    for p in points {
        let prod = p.z.mul(&p.t);
        zt.push(prod);
        acc = acc.mul(&prod);
        prefix.push(acc);
    }
    let mut inv_acc = acc.inverse();
    let mut affine = vec![AffinePoint::neutral(); n];
    for i in (0..n).rev() {
        let inv_zt = if i > 0 {
            inv_acc.mul(&prefix[i - 1])
        } else {
            inv_acc
        };
        inv_acc = inv_acc.mul(&zt[i]);
        let p = &points[i];
        affine[i] = AffinePoint {
            x: canonicalize_fp5(p.x.mul(&p.t).mul(&inv_zt)),
            u: canonicalize_fp5(p.u.mul(&p.z).mul(&inv_zt)),
        };
    }
    affine
}

/// Constant-time lookup of `|digit| * 2^(7 * row) * G`, negated when `digit < 0`,
/// or the neutral point `(0, 0)` when `digit == 0`.
fn lookup_signed(row: &[AffinePoint], digit: i32) -> AffinePoint {
    let negative = (digit >> 31) as u32;
    let magnitude = ((digit as u32) ^ negative).wrapping_sub(negative);
    let mut x = [0u64; 5];
    let mut u = [0u64; 5];
    for (index, entry) in row.iter().enumerate() {
        let hit = magnitude.ct_eq(&(index as u32 + 1));
        for limb in 0..5 {
            x[limb].conditional_assign(&entry.x.0[limb].0, hit);
            u[limb].conditional_assign(&entry.u.0[limb].0, hit);
        }
    }
    let mut point = AffinePoint {
        x: Fp5Element(x.map(Goldilocks)),
        u: Fp5Element(u.map(Goldilocks)),
    };
    let negated = point.u.neg();
    let negate = Choice::from((negative & 1) as u8);
    for limb in 0..5 {
        point.u.0[limb]
            .0
            .conditional_assign(&negated.0[limb].0, negate);
    }
    point
}

/// Constant-time fixed-base scalar multiplication `scalar * G` for a canonical
/// little-endian scalar (`< n < 2^319`).
fn mul_generator(scalar_le: &[u8; ELEMENT_BYTES]) -> Point {
    assert!(
        scalar_le[ELEMENT_BYTES - 1] <= 0x7f,
        "mul_generator needs a canonical scalar"
    );
    const MASK: u32 = (1 << WINDOW_BITS) - 1;
    const HALF: i32 = 1 << (WINDOW_BITS - 1);
    let table = generator_table();
    let mut acc = Point::neutral();
    let mut carry = 0i32;
    for row_index in 0..WINDOW_ROWS {
        let bit_pos = row_index * WINDOW_BITS;
        let byte_idx = bit_pos / 8;
        let bit_off = bit_pos % 8;
        let mut word = u32::from(scalar_le[byte_idx]);
        if byte_idx + 1 < ELEMENT_BYTES {
            word |= u32::from(scalar_le[byte_idx + 1]) << 8;
        }
        let val = ((word >> bit_off) & MASK) as i32 + carry;
        carry = ((HALF - val) >> 31) & 1;
        let digit = val - (carry << WINDOW_BITS);
        let row = &table[row_index * WINDOW_MULTIPLES..][..WINDOW_MULTIPLES];
        acc = acc.add_affine(&lookup_signed(row, digit));
    }
    assert_eq!(carry, 0, "a canonical scalar leaves no final carry");
    acc
}

/// Reduce a 5-limb canonical `Fp5Element` modulo the group order `n` into a
/// `ScalarField` without heap allocations.
fn fp5_to_scalar(e_fp5: &Fp5Element) -> ScalarField {
    let mut limbs = [
        e_fp5.0[0].to_canonical_u64(),
        e_fp5.0[1].to_canonical_u64(),
        e_fp5.0[2].to_canonical_u64(),
        e_fp5.0[3].to_canonical_u64(),
        e_fp5.0[4].to_canonical_u64(),
    ];
    for _ in 0..2 {
        let mut diff = [0u64; 5];
        let mut borrow = 0u64;
        for i in 0..5 {
            let (d1, b1) = limbs[i].overflowing_sub(ScalarField::N.0[i]);
            let (d2, b2) = d1.overflowing_sub(borrow);
            diff[i] = d2;
            borrow = u64::from(b1) + u64::from(b2);
        }
        if borrow == 0 {
            limbs = diff;
        }
    }
    ScalarField(limbs)
}

/// Schnorr signature over a pre-hashed 40-byte Poseidon2 message, identical
/// byte-for-byte to `goldilocks_crypto::sign_hashed_message`.
fn sign_hashed_message_fast(
    secret: &[u8; ELEMENT_BYTES],
    hashed_message_fp5: &[u8; ELEMENT_BYTES],
    nonce: &[u8; ELEMENT_BYTES],
) -> Result<[u8; SIGNATURE_BYTES], String> {
    let r_encoded = canonicalize_fp5(mul_generator(nonce).encode());
    let mut private_scalar = ScalarField::from_bytes_le(secret)
        .map_err(|e| format!("Lighter 私钥标量解析失败：{e}"))?;
    let mut nonce_scalar = ScalarField::from_bytes_le(nonce)
        .map_err(|e| format!("Lighter 随机数标量解析失败：{e}"))?;
    let message_fp5 = Fp5Element::from_bytes_le(hashed_message_fp5)
        .map_err(|e| format!("Lighter 消息哈希解析失败：{e}"))?;

    let mut pre_image = [Goldilocks::zero(); 10];
    pre_image[..5].copy_from_slice(&r_encoded.0);
    pre_image[5..].copy_from_slice(&message_fp5.0);
    let e_fp5 = hash_to_quintic_extension(&pre_image);
    let e_scalar = fp5_to_scalar(&e_fp5);

    let mut e_times_private = e_scalar.mul(&private_scalar);
    let s = nonce_scalar.sub(e_times_private);
    nonce_scalar.zeroize();
    private_scalar.zeroize();
    e_times_private.zeroize();

    let mut signature = [0u8; SIGNATURE_BYTES];
    signature[..ELEMENT_BYTES].copy_from_slice(&s.to_bytes_le());
    signature[ELEMENT_BYTES..].copy_from_slice(&e_scalar.to_bytes_le());
    Ok(signature)
}

fn order() -> &'static BigUint {
    static ORDER: OnceLock<BigUint> = OnceLock::new();
    ORDER.get_or_init(|| {
        BigUint::parse_bytes(ORDER_HEX.as_bytes(), 16).expect("ECgFp5 group order is valid hex")
    })
}

fn canonical_scalar(bytes: &[u8]) -> Option<BigUint> {
    let value = BigUint::from_bytes_le(bytes);
    (value < *order()).then_some(value)
}

fn scalar_bytes(value: &BigUint) -> [u8; ELEMENT_BYTES] {
    let mut bytes = [0u8; ELEMENT_BYTES];
    let le = value.to_bytes_le();
    bytes[..le.len()].copy_from_slice(&le);
    bytes
}

fn nonce_fingerprint(nonce: &[u8; ELEMENT_BYTES]) -> [u8; 16] {
    let mut hasher = Sha3_256::new();
    hasher.update(FINGERPRINT_DOMAIN);
    hasher.update(nonce);
    let mut digest = hasher.finalize();
    let mut fingerprint = [0u8; 16];
    fingerprint.copy_from_slice(&digest[..16]);
    digest.as_mut_slice().zeroize();
    fingerprint
}

/// `SHA3-512(domain, secret, seed, message, fresh) mod n`: canonical and non-zero.
fn hedged_nonce(
    secret: &[u8; ELEMENT_BYTES],
    seed: &[u8; 32],
    message: &[u8; ELEMENT_BYTES],
    fresh: &[u8; 32],
) -> Result<[u8; ELEMENT_BYTES], String> {
    let mut hasher = Sha3_512::new();
    hasher.update(NONCE_DOMAIN);
    hasher.update(secret);
    hasher.update(seed);
    hasher.update(message);
    hasher.update(fresh);
    let mut digest = hasher.finalize();
    let value = BigUint::from_bytes_le(&digest) % order();
    digest.as_mut_slice().zeroize();
    if value == BigUint::ZERO {
        return Err("Lighter 签名随机数归零，拒绝签名".to_string());
    }
    Ok(scalar_bytes(&value))
}

/// Normalize an API key private key: an optional `0x` prefix is stripped,
/// accepting either 64 hex chars (32 bytes, ECDSA `key_type: 1`) or 80 hex chars
/// (40 bytes, legacy ECgFp5 Schnorr `key_type: 0`), and returning the `0x`-prefixed
/// lowercase form. The error names the field, never the value.
pub fn normalize_api_key(key: &str) -> Result<String, String> {
    let trimmed = key.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if !matches!(hex.len(), 64 | 80) || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(
            "API Key 私钥格式无效：须为 64 位（ECDSA 32 字节）或 80 位（旧版 Schnorr 40 字节）十六进制"
                .to_string(),
        );
    }
    Ok(format!("0x{}", hex.to_ascii_lowercase()))
}

/// Format a 20-byte Ethereum-style address with EIP-55 mixed-case checksum.
pub fn eip55_address_from_bytes(addr: &[u8; 20]) -> String {
    let lower = hex::encode(addr);
    let hash = Keccak256::digest(lower.as_bytes());
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    for (idx, ch) in lower.chars().enumerate() {
        let nibble = if idx % 2 == 0 {
            hash[idx / 2] >> 4
        } else {
            hash[idx / 2] & 0x0f
        };
        if ch.is_ascii_alphabetic() && nibble >= 8 {
            out.push(ch.to_ascii_uppercase());
        } else {
            out.push(ch);
        }
    }
    out
}

/// Derive Lighter's domain-separated EIP-55 ECDSA API key address:
/// `keccak256(network.ecdsa_domain_prefix() || uncompressed_pubkey[1..65])[12..32]`.
pub fn derive_lighter_ecdsa_address(
    verifying_key: &VerifyingKey,
    network: LighterNetwork,
) -> Result<String, String> {
    let encoded = verifying_key.to_encoded_point(false);
    let raw = encoded.as_bytes();
    if raw.len() != 65 || raw[0] != 0x04 {
        return Err("Lighter ECDSA 未压缩公钥格式异常（须为 65 字节 0x04 前缀）".to_string());
    }
    let mut hasher = Keccak256::new();
    hasher.update(network.ecdsa_domain_prefix());
    hasher.update(&raw[1..65]);
    let digest = hasher.finalize();
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&digest[12..32]);
    Ok(eip55_address_from_bytes(&addr))
}

/// EIP-191 personal_sign digest: `keccak256("\x19Ethereum Signed Message:\n{len}" || payload)`.
fn eip191_digest(payload: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(b"\x19Ethereum Signed Message:\n");
    hasher.update(payload.len().to_string().as_bytes());
    hasher.update(payload);
    hasher.finalize().into()
}

/// Sign `payload` with EIP-191 + secp256k1 low-s ECDSA (`k256 0.13.4`).
/// Handles `sig.normalize_s()` `Option` safely (no `.unwrap()`), flipping
/// `RecoveryId::is_y_odd()` when normalized, and returns 64-byte `r || s` (no `v`).
fn sign_ecdsa_eip191(
    signing_key: &SigningKey,
    payload: &[u8],
) -> Result<([u8; ECDSA_SIGNATURE_BYTES], RecoveryId), String> {
    let digest = eip191_digest(payload);
    let (sig, rec_id): (EcdsaSignature, RecoveryId) = signing_key
        .sign_prehash_recoverable(&digest)
        .map_err(|e| format!("Lighter ECDSA 签名失败：{e}"))?;
    let (norm_sig, norm_rec_id) = match sig.normalize_s() {
        Some(low_s) => (
            low_s,
            RecoveryId::new(!rec_id.is_y_odd(), rec_id.is_x_reduced()),
        ),
        None => (sig, rec_id),
    };
    let raw = norm_sig.to_bytes();
    let out: [u8; ECDSA_SIGNATURE_BYTES] = raw
        .as_slice()
        .try_into()
        .map_err(|_| "Lighter ECDSA 签名长度异常".to_string())?;
    Ok((out, norm_rec_id))
}

/// Derive the Lighter client order index (uint48) from our cloid.
/// The cloid is `0x` + 32 hex chars (128-bit random); the first 12
/// hex chars (48 bits) are the client order index.
pub fn cloid_to_client_order_index(cloid: &str) -> Option<i64> {
    let hex = cloid.strip_prefix("0x")?;
    if hex.len() < 12 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let first12 = hex.get(..12)?;
    let v = u64::from_str_radix(first12, 16).ok()?;
    if v >= (1 << 48) {
        return None;
    }
    Some(v as i64)
}

/// 10^`decimals` as a Decimal (rust_decimal has no `powi`).
/// Rejects `decimals > 28` and overflow instead of panicking.
fn scale_10(decimals: u32) -> Result<rust_decimal::Decimal, String> {
    if decimals > 28 {
        return Err(format!("精度位数 {decimals} 超出 Decimal 支持范围 (0..=28)"));
    }
    let ten = rust_decimal::Decimal::from(10i64);
    let mut s = rust_decimal::Decimal::ONE;
    for _ in 0..decimals {
        s = s
            .checked_mul(ten)
            .ok_or_else(|| format!("精度缩放 10^{decimals} 超出范围"))?;
    }
    Ok(s)
}

/// Exact conversion quantity → integer base amount
/// (`quantity × 10^size_decimals`). Rejects a quantity that is not
/// an exact multiple of the step, and values outside i64.
pub fn to_base_amount(quantity: f64, size_decimals: u32) -> Result<i64, String> {
    use rust_decimal::prelude::ToPrimitive;
    if !quantity.is_finite() || quantity < 0.0 {
        return Err("数量必须为非负有限数值".to_string());
    }
    let q = crate::core::precision::to_decimal(quantity);
    let scale = scale_10(size_decimals)?;
    let v = q
        .checked_mul(scale)
        .ok_or_else(|| format!("数量 {} 超出范围", crate::core::util::fmt_price_or_qty(quantity)))?;
    if v.fract() != rust_decimal::Decimal::ZERO {
        return Err(format!(
            "数量 {} 不是最小步长 10^-{size_decimals} 的倍数",
            crate::core::util::fmt_price_or_qty(quantity)
        ));
    }
    v.to_i64()
        .ok_or_else(|| format!("数量 {} 超出范围", crate::core::util::fmt_price_or_qty(quantity)))
}

/// Exact conversion price → integer price
/// (`price × 10^price_decimals`). Rejects a price that is not an
/// exact multiple of the tick, and values outside u32.
pub fn to_price_int(price: f64, price_decimals: u32) -> Result<u32, String> {
    use rust_decimal::prelude::ToPrimitive;
    if !price.is_finite() || price <= 0.0 {
        return Err("价格必须大于 0".to_string());
    }
    let p = crate::core::precision::to_decimal(price);
    let scale = scale_10(price_decimals)?;
    let v = p
        .checked_mul(scale)
        .ok_or_else(|| format!("价格 {} 超出范围", crate::core::util::fmt_price_or_qty(price)))?;
    if v.fract() != rust_decimal::Decimal::ZERO {
        return Err(format!(
            "价格 {} 不是最小 tick 10^-{price_decimals} 的倍数",
            crate::core::util::fmt_price_or_qty(price)
        ));
    }
    v.to_u32()
        .ok_or_else(|| format!("价格 {} 超出范围", crate::core::util::fmt_price_or_qty(price)))
}

/// Convert leverage (e.g. `10.0` for 10x) to Lighter's initial margin fraction
/// (`round(10_000 / leverage)`). Must be in `1..=10_000`.
pub fn leverage_to_imf(leverage: f64) -> Result<i32, String> {
    if !leverage.is_finite() || !(1.0..=10_000.0).contains(&leverage) {
        return Err(format!("杠杆倍数无效：{leverage}（须在 1–10000 之间）"));
    }
    let frac = (10_000.0 / leverage).round() as i32;
    if !(1..=10_000).contains(&frac) {
        return Err(format!("计算得到的初始保证金比例无效：{frac}"));
    }
    Ok(frac)
}

#[derive(Default)]
struct NonceGuard {
    seen: HashSet<[u8; 16]>,
    order: VecDeque<[u8; 16]>,
}

impl NonceGuard {
    fn remember(&mut self, nonce: &[u8; ELEMENT_BYTES]) -> Result<(), String> {
        let fp = nonce_fingerprint(nonce);
        if !self.seen.insert(fp) {
            return Err("检测到 Lighter 签名随机数重复，已拒绝签名以防私钥泄露".to_string());
        }
        self.order.push_back(fp);
        if self.order.len() > NONCES_REMEMBERED {
            if let Some(oldest) = self.order.pop_front() {
                self.seen.remove(&oldest);
            }
        }
        Ok(())
    }
}

struct SchnorrLegacyKey {
    secret: [u8; ELEMENT_BYTES],
    public: [u8; ELEMENT_BYTES],
    seed: [u8; 32],
    nonce_guard: Mutex<NonceGuard>,
}

impl Drop for SchnorrLegacyKey {
    fn drop(&mut self) {
        self.secret.zeroize();
        self.seed.zeroize();
    }
}

impl SchnorrLegacyKey {
    fn from_bytes(mut secret: [u8; ELEMENT_BYTES]) -> Result<Self, String> {
        let valid = canonical_scalar(&secret).is_some_and(|v| v != BigUint::ZERO);
        if !valid {
            secret.zeroize();
            return Err("API Key 私钥不是合法的 ECgFp5 标量".to_string());
        }
        let mut raw_seed = [0u8; 32];
        OsRng
            .try_fill_bytes(&mut raw_seed)
            .map_err(|e| format!("无法从操作系统获取随机种子：{e}"))?;
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let mut seed_hasher = Sha3_256::new();
        seed_hasher.update(SEED_DOMAIN);
        seed_hasher.update(raw_seed);
        seed_hasher.update(now_ns.to_le_bytes());
        seed_hasher.update(std::process::id().to_le_bytes());
        raw_seed.zeroize();
        let seed: [u8; 32] = seed_hasher.finalize().into();

        // Warm the fixed-base generator table and derive the public key.
        let public = canonicalize_fp5(mul_generator(&secret).encode()).to_bytes_le();
        Ok(Self {
            secret,
            public,
            seed,
            nonce_guard: Mutex::new(NonceGuard::default()),
        })
    }

    fn sign_message(&self, message: &[u8; ELEMENT_BYTES]) -> Result<[u8; SIGNATURE_BYTES], String> {
        let mut fresh = [0u8; 32];
        OsRng
            .try_fill_bytes(&mut fresh)
            .map_err(|e| format!("无法从操作系统获取签名随机数：{e}"))?;
        let res = self.sign_message_with_fresh_bytes(message, &fresh);
        fresh.zeroize();
        res
    }

    fn sign_message_with_fresh_bytes(
        &self,
        message: &[u8; ELEMENT_BYTES],
        fresh: &[u8; 32],
    ) -> Result<[u8; SIGNATURE_BYTES], String> {
        let mut nonce = hedged_nonce(&self.secret, &self.seed, message, fresh)?;
        let remember_res = {
            let mut guard = self.nonce_guard.lock().unwrap_or_else(|e| e.into_inner());
            guard.remember(&nonce)
        };
        if let Err(err) = remember_res {
            nonce.zeroize();
            return Err(err);
        }
        let sig = sign_hashed_message_fast(&self.secret, message, &nonce);
        nonce.zeroize();
        sig
    }
}

enum SignerKey {
    /// secp256k1 ECDSA (`key_type: 1`, 32-byte private key).
    Ecdsa {
        signing_key: SigningKey,
        address_eip55: String,
        compressed_pubkey: [u8; 33],
    },
    /// Legacy ECgFp5 Schnorr (`key_type: 0`, 40-byte private key, deprecated 2027-01-15).
    SchnorrLegacy(SchnorrLegacyKey),
}

/// Pure Rust Lighter / RH Lighter signer. Each instance holds its own
/// network, chain ID, account index, API key index, and private key (zeroized on Drop).
pub struct LighterSigner {
    network: LighterNetwork,
    context: TxContext,
    key: SignerKey,
    cached_auth_token: Mutex<Option<(std::time::Instant, String)>>,
}

impl std::fmt::Debug for LighterSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LighterSigner")
            .field("network", &self.network)
            .field("chain_id", &self.context.chain_id)
            .field("account_index", &self.context.account_index)
            .field("api_key_index", &self.context.api_key_index)
            .field("key_type", &self.key_type())
            .field("public", &self.public_key_hex())
            .finish_non_exhaustive()
    }
}

/// Parameters for signing a Lighter create-order transaction.
#[derive(Clone, Copy, Debug)]
pub struct CreateOrderSignParams {
    pub market_index: i64,
    pub client_order_index: i64,
    pub base_amount: i64,
    pub price: u32,
    pub is_ask: bool,
    pub order_type: u8,
    pub time_in_force: u8,
    pub reduce_only: bool,
    pub trigger_price: u32,
    pub order_expiry: i64,
    pub nonce: i64,
}

impl LighterSigner {
    /// Construct a signer bound to `network`'s canonical chain ID (`304` Mainnet / `466324` Robinhood).
    pub fn new(
        network: LighterNetwork,
        api_key_index: i32,
        account_index: i64,
        api_key_private_key: String,
    ) -> Result<Self, String> {
        Self::with_chain_id(
            network,
            network.chain_id() as i32,
            api_key_index,
            account_index,
            api_key_private_key,
        )
    }

    /// Construct a signer with an explicit `chain_id` (e.g. testnet `300`) while keeping
    /// `LighterNetwork` explicit so `LIGHTER_L2_ECDSA_V1` vs `LIGHTER_RH_ECDSA_V1` is never
    /// inferred from `chain_id`.
    pub fn with_chain_id(
        network: LighterNetwork,
        chain_id: i32,
        api_key_index: i32,
        account_index: i64,
        mut api_key_private_key: String,
    ) -> Result<Self, String> {
        let chain_id =
            u32::try_from(chain_id).map_err(|_| format!("Lighter chain_id 无效：{chain_id}"))?;
        let api_key_index = u8::try_from(api_key_index)
            .map_err(|_| format!("Lighter API Key Index 无效：{api_key_index}"))?;

        let normalized = normalize_api_key(&api_key_private_key);
        api_key_private_key.zeroize();
        let mut normalized = normalized?;

        let hex_digits = normalized.strip_prefix("0x").unwrap_or(&normalized);
        let decoded_res = hex::decode(hex_digits).map_err(|_| {
            "API Key 私钥格式无效：须为 64 位（ECDSA 32 字节）或 80 位（旧版 Schnorr 40 字节）十六进制"
                .to_string()
        });
        normalized.zeroize();
        let mut decoded = decoded_res?;

        let key = match decoded.len() {
            ECDSA_KEY_BYTES => {
                let signing_key = SigningKey::from_slice(&decoded)
                    .map_err(|_| "API Key 私钥不是合法的 secp256k1 标量".to_string());
                decoded.zeroize();
                let signing_key = signing_key?;
                let verifying_key = signing_key.verifying_key();
                let address_eip55 = derive_lighter_ecdsa_address(verifying_key, network)?;
                let compressed = verifying_key.to_encoded_point(true);
                let compressed_pubkey: [u8; 33] = compressed
                    .as_bytes()
                    .try_into()
                    .map_err(|_| "Lighter ECDSA 压缩公钥长度异常".to_string())?;
                SignerKey::Ecdsa {
                    signing_key,
                    address_eip55,
                    compressed_pubkey,
                }
            }
            ELEMENT_BYTES => {
                let mut secret = [0u8; ELEMENT_BYTES];
                secret.copy_from_slice(&decoded);
                decoded.zeroize();
                SignerKey::SchnorrLegacy(SchnorrLegacyKey::from_bytes(secret)?)
            }
            _ => {
                decoded.zeroize();
                return Err(
                    "API Key 私钥格式无效：须为 64 位（ECDSA 32 字节）或 80 位（旧版 Schnorr 40 字节）十六进制"
                        .to_string(),
                );
            }
        };

        Ok(Self {
            network,
            context: TxContext {
                chain_id,
                account_index,
                api_key_index,
            },
            key,
            cached_auth_token: Mutex::new(None),
        })
    }

    pub fn network(&self) -> LighterNetwork {
        self.network
    }

    pub fn key_type(&self) -> u8 {
        match self.key {
            SignerKey::Ecdsa { .. } => KEY_TYPE_ECDSA,
            SignerKey::SchnorrLegacy(_) => KEY_TYPE_SCHNORR_LEGACY,
        }
    }

    pub fn is_legacy_schnorr(&self) -> bool {
        matches!(self.key, SignerKey::SchnorrLegacy(_))
    }

    /// Expected `public_key` value returned by `/api/v1/apikeys`:
    /// - For ECDSA (`key_type: 1`): EIP-55 checksummed `"0x..."` address.
    /// - For SchnorrLegacy (`key_type: 0`): 80-char lowercase hex (40 bytes, without `0x`).
    pub fn public_key_hex(&self) -> String {
        match &self.key {
            SignerKey::Ecdsa { address_eip55, .. } => address_eip55.clone(),
            SignerKey::SchnorrLegacy(legacy) => hex::encode(legacy.public),
        }
    }

    /// EIP-55 checksummed address for ECDSA keys (`None` for legacy Schnorr).
    pub fn ecdsa_address_eip55(&self) -> Option<&str> {
        match &self.key {
            SignerKey::Ecdsa { address_eip55, .. } => Some(address_eip55.as_str()),
            SignerKey::SchnorrLegacy(_) => None,
        }
    }

    /// 33-byte compressed secp256k1 public key as `"0x..."` hex (`None` for legacy Schnorr).
    pub fn compressed_pubkey_hex(&self) -> Option<String> {
        match &self.key {
            SignerKey::Ecdsa {
                compressed_pubkey, ..
            } => Some(format!("0x{}", hex::encode(compressed_pubkey))),
            SignerKey::SchnorrLegacy(_) => None,
        }
    }

    #[cfg(test)]
    fn sign_message(&self, message: &[u8; ELEMENT_BYTES]) -> Result<[u8; SIGNATURE_BYTES], String> {
        match &self.key {
            SignerKey::SchnorrLegacy(legacy) => legacy.sign_message(message),
            SignerKey::Ecdsa { .. } => {
                Err("ECDSA 签名器不支持旧版 80 字节 Schnorr 签名接口".to_string())
            }
        }
    }

    #[cfg(test)]
    fn sign_message_with_fresh_bytes(
        &self,
        message: &[u8; ELEMENT_BYTES],
        fresh: &[u8; 32],
    ) -> Result<[u8; SIGNATURE_BYTES], String> {
        match &self.key {
            SignerKey::SchnorrLegacy(legacy) => legacy.sign_message_with_fresh_bytes(message, fresh),
            SignerKey::Ecdsa { .. } => {
                Err("ECDSA 签名器不支持旧版 Schnorr fresh-bytes 接口".to_string())
            }
        }
    }

    fn sign_tx(&self, tx: &Tx, nonce: i64, expired_at_ms: i64) -> Result<SignedTx, String> {
        if nonce < 0 {
            return Err(format!("Lighter 交易 nonce 无效：{nonce}"));
        }
        let message = tx.message_hash(&self.context, nonce, expired_at_ms);
        let tx_info = match &self.key {
            SignerKey::Ecdsa { signing_key, .. } => {
                let (sig64, _) = sign_ecdsa_eip191(signing_key, &message)?;
                tx.tx_info(&self.context, nonce, expired_at_ms, &sig64)
            }
            SignerKey::SchnorrLegacy(legacy) => {
                let sig80 = legacy.sign_message(&message)?;
                tx.tx_info(&self.context, nonce, expired_at_ms, &sig80)
            }
        };
        Ok(SignedTx {
            tx_type: tx.tx_type(),
            tx_info,
            tx_hash: hex::encode(message),
        })
    }

    /// Sign one create-order tx (explicit nonce, offline).
    pub fn sign_create_order(&self, mut params: CreateOrderSignParams) -> Result<SignedTx, String> {
        let now_ms = crate::core::util::now_ms();
        let expired_at_ms = now_ms + DEFAULT_TX_EXPIRE_MS;
        params.order_expiry = resolve_order_expiry(params.order_expiry, now_ms)?;
        self.sign_create_order_at(params, expired_at_ms)
    }

    pub(crate) fn sign_create_order_at(
        &self,
        params: CreateOrderSignParams,
        expired_at_ms: i64,
    ) -> Result<SignedTx, String> {
        let tx = Tx::CreateOrder {
            market_index: params.market_index,
            client_order_index: params.client_order_index,
            base_amount: params.base_amount,
            price: params.price,
            is_ask: params.is_ask,
            order_type: params.order_type,
            time_in_force: params.time_in_force,
            reduce_only: params.reduce_only,
            trigger_price: params.trigger_price,
            order_expiry: params.order_expiry,
        };
        self.sign_tx(&tx, params.nonce, expired_at_ms)
    }

    /// Sign one cancel-order tx (explicit nonce, offline).
    pub fn sign_cancel_order(
        &self,
        market_index: i64,
        order_index: i64,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let expired_at_ms = crate::core::util::now_ms() + DEFAULT_TX_EXPIRE_MS;
        self.sign_cancel_order_at(market_index, order_index, nonce, expired_at_ms)
    }

    pub(crate) fn sign_cancel_order_at(
        &self,
        market_index: i64,
        order_index: i64,
        nonce: i64,
        expired_at_ms: i64,
    ) -> Result<SignedTx, String> {
        let tx = Tx::CancelOrder {
            market_index,
            index: order_index,
        };
        self.sign_tx(&tx, nonce, expired_at_ms)
    }

    /// Sign one update-leverage tx (`margin_mode`: 0 = cross, 1 = isolated).
    pub fn sign_update_leverage(
        &self,
        market_index: i64,
        fraction: i32,
        margin_mode: i32,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let expired_at_ms = crate::core::util::now_ms() + DEFAULT_TX_EXPIRE_MS;
        self.sign_update_leverage_at(market_index, fraction, margin_mode, nonce, expired_at_ms)
    }

    pub(crate) fn sign_update_leverage_at(
        &self,
        market_index: i64,
        fraction: i32,
        margin_mode: i32,
        nonce: i64,
        expired_at_ms: i64,
    ) -> Result<SignedTx, String> {
        if !(1..=10_000).contains(&fraction) {
            return Err(format!("初始保证金比例无效：{fraction}（须在 1–10000 之间）"));
        }
        let margin_mode = u8::try_from(margin_mode)
            .ok()
            .filter(|&m| m <= 1)
            .ok_or_else(|| format!("保证金模式无效：{margin_mode}"))?;
        let tx = Tx::UpdateLeverage {
            market_index,
            initial_margin_fraction: fraction as u16,
            margin_mode,
        };
        self.sign_tx(&tx, nonce, expired_at_ms)
    }

    /// Generate an auth token (`"{deadline}:{account_index}:{api_key_index}:{hex(sig)}"`)
    /// valid for 7 hours.
    pub fn auth_token(&self) -> Result<String, String> {
        let deadline_unix_s = (crate::core::util::now_ms() / 1000) + DEFAULT_AUTH_TOKEN_TTL_SECS;
        self.auth_token_at(deadline_unix_s)
    }

    pub(crate) fn auth_token_at(&self, deadline_unix_s: i64) -> Result<String, String> {
        let message = format!(
            "{deadline_unix_s}:{}:{}",
            self.context.account_index, self.context.api_key_index
        );
        let sig_hex = match &self.key {
            SignerKey::Ecdsa { signing_key, .. } => {
                let (sig64, _) = sign_ecdsa_eip191(signing_key, message.as_bytes())?;
                hex::encode(sig64)
            }
            SignerKey::SchnorrLegacy(legacy) => {
                let sig80 = legacy.sign_message(&auth_message_hash(&message))?;
                hex::encode(sig80)
            }
        };
        Ok(format!("{message}:{sig_hex}"))
    }

    pub async fn sign_create_order_async(
        self: &Arc<Self>,
        params: CreateOrderSignParams,
    ) -> Result<SignedTx, String> {
        let signer = Arc::clone(self);
        tokio::task::spawn_blocking(move || signer.sign_create_order(params))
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
        fraction: i32,
        margin_mode: i32,
        nonce: i64,
    ) -> Result<SignedTx, String> {
        let signer = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            signer.sign_update_leverage(market_index, fraction, margin_mode, nonce)
        })
        .await
        .map_err(|e| format!("Lighter 杠杆签名任务异常：{e}"))?
    }

    pub async fn auth_token_async(self: &Arc<Self>) -> Result<String, String> {
        // Lighter auth tokens are valid for 7 hours; cache for 6 hours to avoid
        // repeating ECgFp5 Schnorr signing on every authenticated GET.
        const AUTH_TOKEN_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(6 * 3600);
        if let Some((_, tok)) = self
            .cached_auth_token
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .filter(|(t, _)| t.elapsed() < AUTH_TOKEN_CACHE_TTL)
        {
            return Ok(tok.clone());
        }
        let signer = Arc::clone(self);
        let tok = tokio::task::spawn_blocking(move || signer.auth_token())
            .await
            .map_err(|e| format!("Lighter 认证令牌任务异常：{e}"))??;
        *self
            .cached_auth_token
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((std::time::Instant::now(), tok.clone()));
        Ok(tok)
    }

    /// W3-4: Always mint a fresh 7h auth token (and update cache) for WS reconnects so a
    /// near-expiry cached token never silently loses `account_all_orders` / `account_all_trades`.
    pub async fn auth_token_fresh_async(self: &Arc<Self>) -> Result<String, String> {
        let signer = Arc::clone(self);
        let tok = tokio::task::spawn_blocking(move || signer.auth_token())
            .await
            .map_err(|e| format!("Lighter 认证令牌任务异常：{e}"))??;
        *self
            .cached_auth_token
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some((std::time::Instant::now(), tok.clone()));
        Ok(tok)
    }
}

/// Verify an ECgFp5 Schnorr signature over a 40-byte Poseidon2 message hash.
#[cfg(test)]
pub(crate) fn verify(
    public: &[u8; ELEMENT_BYTES],
    message: &[u8; ELEMENT_BYTES],
    signature: &[u8; SIGNATURE_BYTES],
) -> bool {
    let (s, e) = signature.split_at(ELEMENT_BYTES);
    canonical_scalar(s).is_some()
        && canonical_scalar(e).is_some()
        && matches!(
            goldilocks_crypto::verify_signature(signature, message, public),
            Ok(true)
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use serde_json::Value;

    /// Official Go signer (`lighter-sdk` 1.2.0 / `lighter-go`) test key from `monad-xyz/monte`.
    const TEST_KEY: &str =
        "0x81209612dbbed60bd97e24ca1b1d9a03bb5859c12f8f0e2a955b672534d2f6aef9c90cadd5e7c071";
    const TEST_PUBLIC_KEY: &str =
        "bb016b3f98872c2db007eec1448c8397be056570d465c77a67f592e34ac9c7b93ca5334b8c7100c9";

    fn public_key_bytes() -> [u8; ELEMENT_BYTES] {
        hex::decode(TEST_PUBLIC_KEY).unwrap().try_into().unwrap()
    }

    fn test_signer(network: LighterNetwork) -> LighterSigner {
        LighterSigner::new(network, 4, 12345, TEST_KEY.to_string()).unwrap()
    }

    fn legacy_key(signer: &LighterSigner) -> &SchnorrLegacyKey {
        match &signer.key {
            SignerKey::SchnorrLegacy(k) => k,
            SignerKey::Ecdsa { .. } => panic!("expected SchnorrLegacy signer"),
        }
    }

    fn without_signature(tx_info: &str) -> (Value, String) {
        let mut value: Value = serde_json::from_str(tx_info).unwrap();
        let signature = value["Sig"].as_str().unwrap().to_owned();
        value["Sig"] = Value::Null;
        (value, signature)
    }

    fn message(seed: u8) -> [u8; ELEMENT_BYTES] {
        let mut msg = [0u8; ELEMENT_BYTES];
        for (idx, b) in msg.iter_mut().enumerate() {
            if idx % 8 < 7 {
                *b = seed.wrapping_mul(31).wrapping_add(idx as u8);
            }
        }
        msg
    }

    #[test]
    fn public_key_matches_official_go_signer_and_debug_hides_secret() {
        let signer = test_signer(LighterNetwork::Mainnet);
        assert_eq!(signer.public_key_hex(), TEST_PUBLIC_KEY);
        assert!(
            !format!("{signer:?}").contains("8120961"),
            "Debug must never expose private key"
        );
    }

    #[test]
    fn invalid_scalar_keys_are_refused() {
        for key in ["0x00", &"00".repeat(40), &"ff".repeat(40), "zz"] {
            assert!(LighterSigner::new(LighterNetwork::Mainnet, 4, 12345, key.to_string()).is_err(), "{key}");
        }
    }

    #[test]
    fn signing_same_message_twice_produces_distinct_valid_signatures() {
        let signer = test_signer(LighterNetwork::Mainnet);
        let pub_bytes = public_key_bytes();
        let msg = message(1);
        let sig1 = signer.sign_message(&msg).unwrap();
        let sig2 = signer.sign_message(&msg).unwrap();
        assert_ne!(sig1, sig2, "hedged nonce must differ on every call");
        assert!(verify(&pub_bytes, &msg, &sig1));
        assert!(verify(&pub_bytes, &msg, &sig2));

        let mut tampered = sig1;
        tampered[0] ^= 1;
        assert!(!verify(&pub_bytes, &msg, &tampered));
        assert!(!verify(&pub_bytes, &message(2), &sig1));
    }

    #[test]
    fn repeated_randomness_never_repeats_nonce_across_messages_and_refuses_replay() {
        let signer = test_signer(LighterNetwork::Mainnet);
        let stuck = [7u8; 32];
        let a = hedged_nonce(&legacy_key(&signer).secret, &legacy_key(&signer).seed, &message(1), &stuck).unwrap();
        let b = hedged_nonce(&legacy_key(&signer).secret, &legacy_key(&signer).seed, &message(2), &stuck).unwrap();
        assert_ne!(a, b);
        signer.sign_message_with_fresh_bytes(&message(1), &stuck).unwrap();
        signer.sign_message_with_fresh_bytes(&message(2), &stuck).unwrap();
        let err = signer
            .sign_message_with_fresh_bytes(&message(1), &stuck)
            .unwrap_err();
        assert!(err.contains("重复"), "{err}");
    }

    #[test]
    fn fast_signer_matches_goldilocks_crypto_byte_for_byte() {
        let signer = test_signer(LighterNetwork::Mainnet);
        for i in 0..16u8 {
            let msg = message(i);
            let fresh = [i.wrapping_add(3); 32];
            let nonce = hedged_nonce(&legacy_key(&signer).secret, &legacy_key(&signer).seed, &msg, &fresh).unwrap();
            let expected =
                goldilocks_crypto::sign_hashed_message(&legacy_key(&signer).secret, &msg, &nonce).unwrap();
            let actual = sign_hashed_message_fast(&legacy_key(&signer).secret, &msg, &nonce).unwrap();
            assert_eq!(actual.as_slice(), expected.as_slice(), "case {i}");
        }
    }

    /// Official Go signer vectors from `monad-xyz/monte` (`CreateOrder` PostOnly/GTT/IOC + `CancelOrder`):
    /// message hash and `tx_info` JSON must match byte-for-byte (modulo fresh signature).
    #[test]
    fn create_and_cancel_vectors_match_official_go_signer_byte_for_byte() {
        let vectors: [(&str, Tx, u8, &str, &str); 4] = [
            (
                "post_only_buy",
                Tx::CreateOrder {
                    market_index: 91,
                    client_order_index: 1_795_800_000_001,
                    base_amount: 2500,
                    price: 980,
                    is_ask: false,
                    order_type: 0,
                    time_in_force: 2,
                    reduce_only: false,
                    trigger_price: 0,
                    order_expiry: 1_798_392_000_000,
                },
                14,
                r#"{"AccountIndex":12345,"ApiKeyIndex":4,"MarketIndex":91,"ClientOrderIndex":1795800000001,"BaseAmount":2500,"Price":980,"IsAsk":0,"Type":0,"TimeInForce":2,"ReduceOnly":0,"TriggerPrice":0,"OrderExpiry":1798392000000,"ExpiredAt":1795850662492,"Nonce":7,"Sig":"7seiFv3c+gFeyV8FINVwUkswNumKuq6kBZM1YAhuyMJi4RKBywboSBCQP/ASW8TqrhSaHihcBMVv8Wy0ZYhpb9CoQ/jJdWfEhpKviauP2EU=","L2TxAttributes":null}"#,
                "09296e9b47f9c2a262a419a12e0a4410ddd257a3e91cc9fc9be70452599e93b74d70c41216ca62c2",
            ),
            (
                "gtt_sell",
                Tx::CreateOrder {
                    market_index: 91,
                    client_order_index: 1_795_800_000_002,
                    base_amount: 12345,
                    price: 1001,
                    is_ask: true,
                    order_type: 0,
                    time_in_force: 1,
                    reduce_only: false,
                    trigger_price: 0,
                    order_expiry: 1_798_392_000_123,
                },
                14,
                r#"{"AccountIndex":12345,"ApiKeyIndex":4,"MarketIndex":91,"ClientOrderIndex":1795800000002,"BaseAmount":12345,"Price":1001,"IsAsk":1,"Type":0,"TimeInForce":1,"ReduceOnly":0,"TriggerPrice":0,"OrderExpiry":1798392000123,"ExpiredAt":1795850662493,"Nonce":8,"Sig":"KnhjMZAxnO+ZrDBdq5fzcjvsfusscbPVsXofh5qxpMr/KDJRu4/xNaM/kpcg/7VYix9iFg7y+GpzhJOtIjT+i1h4lkKI4XllyBj2O8RpoQ0=","L2TxAttributes":null}"#,
                "efe996cd7b4c4a24683605dc416af78c798766c866596cf2fee63c93b200317630bb064f42c71cb3",
            ),
            (
                "ioc_buy",
                Tx::CreateOrder {
                    market_index: 91,
                    client_order_index: 1_795_800_000_003,
                    base_amount: 2500,
                    price: 990,
                    is_ask: false,
                    order_type: 0,
                    time_in_force: 0,
                    reduce_only: false,
                    trigger_price: 0,
                    order_expiry: 0,
                },
                14,
                r#"{"AccountIndex":12345,"ApiKeyIndex":4,"MarketIndex":91,"ClientOrderIndex":1795800000003,"BaseAmount":2500,"Price":990,"IsAsk":0,"Type":0,"TimeInForce":0,"ReduceOnly":0,"TriggerPrice":0,"OrderExpiry":0,"ExpiredAt":1795850662493,"Nonce":9,"Sig":"V+Z86jE+MNLQJ1wHS6Q9c1w6d/E2uX0Be2Ba+2uGLBJdsMXez48zCmJLMzugDNQ6DP38PoVQWdLpi6KPQD25i79eFNo31HeT1dXQ612p1yA=","L2TxAttributes":null}"#,
                "03245505c0a826a639daad2f507cd96cc99dc2e3ae6526338e03fb920e19beb0b99302ce88a694ba",
            ),
            (
                "cancel",
                Tx::CancelOrder {
                    market_index: 91,
                    index: 1_795_800_000_001,
                },
                15,
                r#"{"AccountIndex":12345,"ApiKeyIndex":4,"MarketIndex":91,"Index":1795800000001,"ExpiredAt":1795850662494,"Nonce":10,"Sig":"tSlA3J4PUKnK/ZL6n4qD4Flfuja8+7ND6xGpmopyGG+uxIDPdF6cZYJrjRy1eKiUO2H2OMnVzSclkBOATHkFe16inDmPLSN4TaI4VTfTTBw=","L2TxAttributes":null}"#,
                "a75c664d2b17e78c5d211e2c49c76ad871af24d37e6e9e6b44cb4ca247c7b21e7cac7cafcf4ab4cd",
            ),
        ];

        let signer = test_signer(LighterNetwork::Mainnet);
        let pub_bytes = public_key_bytes();

        for (name, tx, expected_type, expected_json, expected_hash) in vectors {
            let (ref_val, ref_sig_b64) = without_signature(expected_json);
            let nonce = ref_val["Nonce"].as_i64().unwrap();
            let expired_at = ref_val["ExpiredAt"].as_i64().unwrap();

            // Verify official Go signer's signature against our hash.
            let msg_hash = tx.message_hash(&signer.context, nonce, expired_at);
            assert_eq!(hex::encode(msg_hash), expected_hash, "{name}");
            let ref_sig: [u8; SIGNATURE_BYTES] = base64::engine::general_purpose::STANDARD
                .decode(&ref_sig_b64)
                .unwrap()
                .try_into()
                .unwrap();
            assert!(verify(&pub_bytes, &msg_hash, &ref_sig), "{name}");

            // Sign with our pure Rust signer and check exact JSON & signature verification.
            let signed = signer.sign_tx(&tx, nonce, expired_at).unwrap();
            assert_eq!(signed.tx_type, expected_type, "{name}");
            assert_eq!(signed.tx_hash, expected_hash, "{name}");
            let (our_val, our_sig_b64) = without_signature(&signed.tx_info);
            assert_ne!(our_sig_b64, ref_sig_b64, "{name}");
            assert_eq!(
                signed.tx_info.replace(&our_sig_b64, &ref_sig_b64),
                expected_json,
                "{name}"
            );
            assert_eq!(our_val, ref_val, "{name}");
            let our_sig: [u8; SIGNATURE_BYTES] = base64::engine::general_purpose::STANDARD
                .decode(&our_sig_b64)
                .unwrap()
                .try_into()
                .unwrap();
            assert!(verify(&pub_bytes, &msg_hash, &our_sig), "{name}");
        }
    }

    #[test]
    fn auth_token_matches_official_go_signer_vector() {
        let reference = "1795900000:12345:4:e9dfc335d46b9f2864db7d1bbf4304ebd70e31ace7b3721aaedb02a72862a99881a10b724d32214dfd01ba46f88ca2da843a425d4aeaed3c519a9129f1b06a3aa7e6826db75f1910e78c5aa53ea05147";
        let (msg, ref_sig_hex) = reference.rsplit_once(':').unwrap();
        let ref_sig: [u8; SIGNATURE_BYTES] = hex::decode(ref_sig_hex).unwrap().try_into().unwrap();
        let pub_bytes = public_key_bytes();
        assert!(verify(&pub_bytes, &auth_message_hash(msg), &ref_sig));

        let signer = test_signer(LighterNetwork::Mainnet);
        let ours = signer.auth_token_at(1_795_900_000).unwrap();
        let (our_msg, our_sig_hex) = ours.rsplit_once(':').unwrap();
        assert_eq!(our_msg, msg);
        let our_sig: [u8; SIGNATURE_BYTES] = hex::decode(our_sig_hex).unwrap().try_into().unwrap();
        assert!(verify(&pub_bytes, &auth_message_hash(msg), &our_sig));
    }

    #[test]
    fn create_order_covers_reduce_only_trigger_order_types_and_28d_expiry_expansion() {
        let signer = test_signer(LighterNetwork::Mainnet);
        let pub_bytes = public_key_bytes();

        // 1. Order expiry == -1 expands to ~now + 28d - 60s (never -1 in JSON or hash).
        let before_ms = crate::core::util::now_ms();
        let signed_sl = signer
            .sign_create_order(CreateOrderSignParams {
                market_index: 1,
                client_order_index: 42,
                base_amount: 500,
                price: 59_000,
                is_ask: true,
                order_type: super::super::order::ORDER_TYPE_STOP_LOSS,
                time_in_force: super::super::order::TIF_IOC,
                reduce_only: true,
                trigger_price: 60_000,
                order_expiry: super::super::order::ORDER_EXPIRY_GTT, // -1
                nonce: 100,
            })
            .unwrap();
        let after_ms = crate::core::util::now_ms();
        assert_eq!(signed_sl.tx_type, 14);
        let v: Value = serde_json::from_str(&signed_sl.tx_info).unwrap();
        assert_eq!(v["Type"], 2);
        assert_eq!(v["TimeInForce"], 0);
        assert_eq!(v["ReduceOnly"], 1);
        assert_eq!(v["TriggerPrice"], 60_000);
        let expiry = v["OrderExpiry"].as_i64().unwrap();
        assert!(
            expiry >= before_ms + super::super::tx::DEFAULT_28_DAY_ORDER_EXPIRY_MS
                && expiry <= after_ms + super::super::tx::DEFAULT_28_DAY_ORDER_EXPIRY_MS,
            "order_expiry -1 must expand to ~28d, got {expiry}"
        );
        let hash_bytes: [u8; ELEMENT_BYTES] =
            hex::decode(&signed_sl.tx_hash).unwrap().try_into().unwrap();
        let sig_bytes: [u8; SIGNATURE_BYTES] = base64::engine::general_purpose::STANDARD
            .decode(v["Sig"].as_str().unwrap())
            .unwrap()
            .try_into()
            .unwrap();
        assert!(verify(&pub_bytes, &hash_bytes, &sig_bytes));

        // 2. Market + IOC with order_expiry == 0 stays 0; TP Limit with trigger_price > 0 & reduce_only.
        let signed_mkt = signer
            .sign_create_order(CreateOrderSignParams {
                market_index: 1,
                client_order_index: 43,
                base_amount: 500,
                price: 61_000,
                is_ask: false,
                order_type: super::super::order::ORDER_TYPE_MARKET,
                time_in_force: super::super::order::TIF_IOC,
                reduce_only: false,
                trigger_price: 0,
                order_expiry: super::super::order::ORDER_EXPIRY_IOC,
                nonce: 101,
            })
            .unwrap();
        let vm: Value = serde_json::from_str(&signed_mkt.tx_info).unwrap();
        assert_eq!(vm["Type"], 1);
        assert_eq!(vm["OrderExpiry"], 0);
        assert_eq!(vm["ReduceOnly"], 0);
        assert_eq!(vm["TriggerPrice"], 0);

        let signed_tp = signer
            .sign_create_order(CreateOrderSignParams {
                market_index: 1,
                client_order_index: 44,
                base_amount: 500,
                price: 65_000,
                is_ask: true,
                order_type: super::super::order::ORDER_TYPE_TAKE_PROFIT_LIMIT,
                time_in_force: super::super::order::TIF_GTT,
                reduce_only: true,
                trigger_price: 64_500,
                order_expiry: super::super::order::ORDER_EXPIRY_GTT,
                nonce: 102,
            })
            .unwrap();
        let vt: Value = serde_json::from_str(&signed_tp.tx_info).unwrap();
        assert_eq!(vt["Type"], 5);
        assert_eq!(vt["TimeInForce"], 1);
        assert_eq!(vt["ReduceOnly"], 1);
        assert_eq!(vt["TriggerPrice"], 64_500);
        assert!(vt["OrderExpiry"].as_i64().unwrap() > 0);
    }

    #[test]
    fn update_leverage_tx_type_20_hash_and_json_match_lighter_go_v1_0_12() {
        let signer = test_signer(LighterNetwork::Mainnet);
        let pub_bytes = public_key_bytes();
        let market_index = 1i64;
        let fraction = 1000i32; // 10x leverage
        let margin_mode = 1i32; // isolated
        let nonce = 15i64;
        let expired_at = 1_795_850_662_500i64;

        let signed = signer
            .sign_update_leverage_at(market_index, fraction, margin_mode, nonce, expired_at)
            .unwrap();
        assert_eq!(signed.tx_type, 20);

        // Compute expected hash independently per `lighter-go` v1.0.12 `update_leverage.go`:
        // elems = [chain_id, 20, nonce, expired_at, account_index, api_key_index, market_index, imf, margin_mode]
        let expected_elems = [
            Goldilocks::from_noncanonical_u64(304),
            Goldilocks::from_noncanonical_u64(20),
            Goldilocks::from_noncanonical_u64(nonce as u64),
            Goldilocks::from_noncanonical_u64(expired_at as u64),
            Goldilocks::from_noncanonical_u64(12345),
            Goldilocks::from_noncanonical_u64(4),
            Goldilocks::from_noncanonical_u64(market_index as u64),
            Goldilocks::from_noncanonical_u64(fraction as u64),
            Goldilocks::from_noncanonical_u64(margin_mode as u64),
        ];
        let expected_hash = hash_to_quintic_extension(&expected_elems).to_bytes_le();
        assert_eq!(signed.tx_hash, hex::encode(expected_hash));

        // Check exact JSON key order & fields matching L2UpdateLeverageTxInfo.
        let v: Value = serde_json::from_str(&signed.tx_info).unwrap();
        let sig_b64 = v["Sig"].as_str().unwrap();
        let expected_json = format!(
            r#"{{"AccountIndex":12345,"ApiKeyIndex":4,"MarketIndex":1,"InitialMarginFraction":1000,"MarginMode":1,"ExpiredAt":1795850662500,"Nonce":15,"Sig":"{sig_b64}","L2TxAttributes":null}}"#
        );
        assert_eq!(signed.tx_info, expected_json);

        let sig_bytes: [u8; SIGNATURE_BYTES] = base64::engine::general_purpose::STANDARD
            .decode(sig_b64)
            .unwrap()
            .try_into()
            .unwrap();
        assert!(verify(&pub_bytes, &expected_hash, &sig_bytes));
    }

    #[test]
    fn dual_chain_isolation_same_key_produces_different_tx_hash() {
        let mainnet = test_signer(LighterNetwork::Mainnet);
        let rh = test_signer(LighterNetwork::Robinhood);

        let tx_main = mainnet
            .sign_cancel_order_at(91, 1_795_800_000_001, 10, 1_795_850_662_494)
            .unwrap();
        let tx_rh = rh
            .sign_cancel_order_at(91, 1_795_800_000_001, 10, 1_795_850_662_494)
            .unwrap();
        assert_ne!(
            tx_main.tx_hash, tx_rh.tx_hash,
            "Lighter (304) and RH Lighter (466324) must hash to distinct tx_hash values"
        );

        let pub_bytes = public_key_bytes();
        for tx in [&tx_main, &tx_rh] {
            let h: [u8; ELEMENT_BYTES] = hex::decode(&tx.tx_hash).unwrap().try_into().unwrap();
            let v: Value = serde_json::from_str(&tx.tx_info).unwrap();
            let sig: [u8; SIGNATURE_BYTES] = base64::engine::general_purpose::STANDARD
                .decode(v["Sig"].as_str().unwrap())
                .unwrap()
                .try_into()
                .unwrap();
            assert!(verify(&pub_bytes, &h, &sig));
        }
    }

    #[test]
    fn normalize_api_key_accepts_hex_with_or_without_prefix() {
        let key = "ab".repeat(40);
        assert_eq!(normalize_api_key(&key).unwrap(), format!("0x{}", key));
        assert_eq!(
            normalize_api_key(&format!("0x{key}")).unwrap(),
            format!("0x{}", key)
        );
        let upper = "AB".repeat(40);
        assert_eq!(normalize_api_key(&upper).unwrap(), format!("0x{}", key));
        assert!(normalize_api_key("ab").is_err());
        assert!(normalize_api_key(&"ab".repeat(41)).is_err());
        assert!(normalize_api_key(&format!("{}zz", "ab".repeat(39))).is_err());
        assert!(normalize_api_key("").is_err());
        let err = normalize_api_key("xx").unwrap_err();
        assert!(err.contains("API Key 私钥"), "{err}");
        assert!(!err.contains("xx"), "{err}");
    }

    #[test]
    fn cloid_to_client_order_index_is_the_first_48_bits() {
        let cloid = "0x000000000001ffffffffffffffffffffffff";
        assert_eq!(cloid_to_client_order_index(cloid), Some(1));
        assert_eq!(
            cloid_to_client_order_index("0xffffffffffffffffffffffffffffffff"),
            Some((1 << 48) - 1)
        );
        let c = "0x1234567890abcdef1234567890abcdef";
        assert_eq!(
            cloid_to_client_order_index(c),
            cloid_to_client_order_index(c)
        );
        assert_eq!(cloid_to_client_order_index(c), Some(0x1234567890ab));
        assert_eq!(cloid_to_client_order_index("12345"), None);
        assert_eq!(cloid_to_client_order_index("0xzz"), None);
        assert_eq!(cloid_to_client_order_index(""), None);
        assert_eq!(cloid_to_client_order_index("0x1234"), None);
    }

    #[test]
    fn base_amount_and_price_are_exact_integers() {
        assert_eq!(to_base_amount(0.001, 5), Ok(100));
        assert_eq!(to_base_amount(0.00001, 5), Ok(1));
        assert!(to_base_amount(0.000015, 5).is_err());
        assert_eq!(to_price_int(60000.1, 1), Ok(600001));
        assert_eq!(to_price_int(60000.0, 1), Ok(600000));
        assert!(to_price_int(60000.05, 1).is_err());
        assert!(to_price_int(0.0, 1).is_err());
        assert!(to_price_int(-1.0, 1).is_err());
        assert_eq!(to_base_amount(0.5, 4), Ok(5000));
        assert_eq!(to_price_int(3000.25, 2), Ok(300025));
        assert_eq!(to_price_int(250_000.0, 4), Ok(2_500_000_000u32));
        assert!(to_price_int(500_000.0, 4).is_err());
        assert_eq!(to_base_amount(0.0, 5), Ok(0));
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(32))]
        /// Pure-Rust Lighter ECgFp5/Poseidon2 signer property:
        /// 1) `fp5_to_scalar` boundary reduction in `[2*N, 2^320)` equals exact `BigUint % order()`;
        /// 2) arbitrary canonical secret & Fp5 message matches `goldilocks_crypto` byte-for-byte and verifies.
        #[test]
        fn prop_lighter_fast_signer_matches_reference_and_verifies(
            raw_secret_vec in proptest::collection::vec(proptest::prelude::any::<u8>(), 40),
            raw_msg_vec in proptest::collection::vec(proptest::prelude::any::<u8>(), 40),
            fresh in proptest::array::uniform32(proptest::prelude::any::<u8>()),
            limbs_hi in proptest::array::uniform5(0xffff_fffe_0000_0000u64..=0xffff_ffff_0000_0000u64),
        ) {
            use goldilocks_crypto::{Goldilocks, ScalarField, Fp5Element};
            use num_bigint::BigUint;

            let raw_secret: [u8; 40] = raw_secret_vec.try_into().unwrap();
            let raw_msg: [u8; 40] = raw_msg_vec.try_into().unwrap();
            let order = BigUint::parse_bytes(ORDER_HEX.as_bytes(), 16).unwrap();
            let to_le40 = |v: &BigUint| -> [u8; 40] {
                let mut out = [0u8; 40];
                let b = v.to_bytes_le();
                let n = b.len().min(40);
                out[..n].copy_from_slice(&b[..n]);
                out
            };

            // 1) Boundary fp5_to_scalar reduction
            let fp5 = Fp5Element(limbs_hi.map(Goldilocks::from_canonical_u64));
            let fast_sc = fp5_to_scalar(&fp5).to_bytes_le();
            let ref_sc = to_le40(&(BigUint::from_bytes_le(&fp5.to_bytes_le()) % &order));
            proptest::prop_assert_eq!(fast_sc, ref_sc);

            // 2) Fast signer vs goldilocks_crypto reference + verify
            let mut sec_int = BigUint::from_bytes_le(&raw_secret) % &order;
            if sec_int == BigUint::from(0u32) {
                sec_int = BigUint::from(1u32);
            }
            let sec = to_le40(&sec_int);
            let msg_fp5 = Fp5Element(std::array::from_fn(|i| {
                let mut b = [0u8; 8];
                b.copy_from_slice(&raw_msg[i * 8..(i + 1) * 8]);
                Goldilocks::from_noncanonical_u64(u64::from_le_bytes(b))
            }));
            let msg = canonicalize_fp5(msg_fp5).to_bytes_le();
            let nonce = hedged_nonce(&sec, &[9u8; 32], &msg, &fresh).unwrap();
            let fast = sign_hashed_message_fast(&sec, &msg, &nonce).unwrap();
            let reference = goldilocks_crypto::sign_hashed_message(&sec, &msg, &nonce).unwrap();
            proptest::prop_assert_eq!(fast.as_slice(), reference.as_slice());
            let pk = canonicalize_fp5(mul_generator(&sec).encode()).to_bytes_le();
            let sc_pk = ScalarField::from_bytes_le(&sec).unwrap().to_bytes_le();
            proptest::prop_assert_eq!(sc_pk, sec);
            proptest::prop_assert!(verify(&pk, &msg, &fast));
        }
    }

    #[test]
    fn to_base_amount_rejects_non_finite_and_negative() {
        assert!(to_base_amount(f64::NAN, 4).is_err());
        assert!(to_base_amount(f64::INFINITY, 4).is_err());
        assert!(to_base_amount(f64::NEG_INFINITY, 4).is_err());
        assert!(to_base_amount(-0.5, 4).is_err());
        assert_eq!(to_base_amount(0.0, 4).unwrap(), 0);
        assert_eq!(to_base_amount(0.25, 4).unwrap(), 2500);
    }

    #[test]
    fn scale_10_and_conversions_reject_decimals_gt_28_and_overflow() {
        assert!(scale_10(29).is_err());
        assert!(scale_10(u32::MAX).is_err());
        assert!(to_base_amount(1.0, 29).is_err());
        assert!(to_price_int(1.0, 29).is_err());
        assert!(to_base_amount(1e20, 12).is_err());
        assert!(to_price_int(1e20, 12).is_err());
    }

    #[test]
    fn cloid_to_client_order_index_validates_full_hex_portion() {
        assert_eq!(
            cloid_to_client_order_index("0x000000000001abcdef00112233445566"),
            Some(1)
        );
        assert_eq!(cloid_to_client_order_index("0x000000000001zzzz"), None);
        assert_eq!(cloid_to_client_order_index("0x00000000001"), None);
        assert_eq!(cloid_to_client_order_index("000000000001"), None);
    }

    // ── PR-0: Lighter ECDSA key_type: 1 tests ─────────────────────────────────

    const TEST_ECDSA_KEY: &str =
        "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";

    #[test]
    fn normalize_api_key_accepts_32b_ecdsa_and_40b_schnorr_and_rejects_others() {
        let key32 = "ab".repeat(32);
        assert_eq!(normalize_api_key(&key32).unwrap(), format!("0x{key32}"));
        assert_eq!(
            normalize_api_key(&format!("0X{}", "AB".repeat(32))).unwrap(),
            format!("0x{key32}")
        );
        // Reject 31B, 33B, 39B, 41B
        for bad_len in [31usize, 33, 39, 41] {
            let bad = "ab".repeat(bad_len);
            assert!(normalize_api_key(&bad).is_err(), "len={bad_len}");
        }
        // Reject zero secp256k1 scalar and >= n scalar
        assert!(LighterSigner::new(
            LighterNetwork::Mainnet,
            4,
            12345,
            format!("0x{}", "00".repeat(32)),
        )
        .is_err());
        assert!(LighterSigner::new(
            LighterNetwork::Mainnet,
            4,
            12345,
            format!("0x{}", "ff".repeat(32)),
        )
        .is_err());
    }

    #[test]
    fn ecdsa_network_enum_isolates_domain_prefix_even_on_shared_chain_id_300() {
        let core_300 = LighterSigner::with_chain_id(
            LighterNetwork::Mainnet,
            300,
            4,
            12345,
            TEST_ECDSA_KEY.to_string(),
        )
        .unwrap();
        let rh_300 = LighterSigner::with_chain_id(
            LighterNetwork::Robinhood,
            300,
            4,
            12345,
            TEST_ECDSA_KEY.to_string(),
        )
        .unwrap();
        assert_eq!(core_300.key_type(), KEY_TYPE_ECDSA);
        assert!(!core_300.is_legacy_schnorr());
        assert_eq!(rh_300.key_type(), KEY_TYPE_ECDSA);

        let core_addr = core_300.ecdsa_address_eip55().unwrap();
        let rh_addr = rh_300.ecdsa_address_eip55().unwrap();
        assert_eq!(core_addr.len(), 42);
        assert_eq!(rh_addr.len(), 42);
        assert!(core_addr.starts_with("0x"));
        assert!(rh_addr.starts_with("0x"));
        assert_ne!(
            core_addr.to_ascii_lowercase(),
            rh_addr.to_ascii_lowercase(),
            "Core and Robinhood must derive distinct ECDSA addresses even with chain_id=300"
        );
        // Debug never leaks secret key
        assert!(!format!("{core_300:?}").contains("4c0883a6"));

        // Independently recompute EIP-55 address from uncompressed 65B pubkey (0x04 || x || y)
        let sk_bytes = hex::decode(TEST_ECDSA_KEY.strip_prefix("0x").unwrap()).unwrap();
        let sk = SigningKey::from_slice(&sk_bytes).unwrap();
        let uncompressed = sk.verifying_key().to_encoded_point(false);
        let raw = uncompressed.as_bytes();
        assert_eq!(raw.len(), 65);
        assert_eq!(raw[0], 0x04);
        let mut h = Keccak256::new();
        h.update(b"LIGHTER_L2_ECDSA_V1");
        h.update(&raw[1..65]);
        let d = h.finalize();
        let mut addr20 = [0u8; 20];
        addr20.copy_from_slice(&d[12..32]);
        assert_eq!(core_addr, eip55_address_from_bytes(&addr20));
    }

    #[test]
    fn ecdsa_l2_tx_sig_is_64b_low_s_base64_and_verifies_over_eip191_40b_poseidon_hash() {
        let signer = LighterSigner::new(
            LighterNetwork::Mainnet,
            4,
            12345,
            TEST_ECDSA_KEY.to_string(),
        )
        .unwrap();
        let signed = signer
            .sign_cancel_order_at(91, 1_795_800_000_001, 10, 1_795_850_662_494)
            .unwrap();
        assert_eq!(signed.tx_type, 15);
        assert_eq!(signed.tx_hash.len(), 80); // 40-byte Poseidon2 hash hex

        let v: Value = serde_json::from_str(&signed.tx_info).unwrap();
        let sig_b64 = v["Sig"].as_str().unwrap();
        assert_eq!(sig_b64.len(), 88, "64-byte Base64 must be 88 chars");
        assert!(sig_b64.ends_with("=="), "64-byte Base64 must end with ==");
        let sig_bytes = base64::engine::general_purpose::STANDARD
            .decode(sig_b64)
            .unwrap();
        assert_eq!(sig_bytes.len(), ECDSA_SIGNATURE_BYTES);

        // Verify low-s and cryptographic validity against EIP-191(\x19Ethereum Signed Message:\n40 || txHash)
        let sig = EcdsaSignature::from_slice(&sig_bytes).unwrap();
        assert!(sig.normalize_s().is_none(), "signature must be canonical low-s");

        let tx_hash_bytes = hex::decode(&signed.tx_hash).unwrap();
        assert_eq!(tx_hash_bytes.len(), 40);
        let digest = eip191_digest(&tx_hash_bytes);
        let sk_bytes = hex::decode(TEST_ECDSA_KEY.strip_prefix("0x").unwrap()).unwrap();
        let sk = SigningKey::from_slice(&sk_bytes).unwrap();
        let vk = sk.verifying_key();
        use k256::ecdsa::signature::hazmat::PrehashVerifier as _;
        assert!(vk.verify_prehash(&digest, &sig).is_ok());
    }

    #[test]
    fn ecdsa_auth_token_uses_dynamic_eip191_len_and_128_char_lowercase_hex() {
        let signer = LighterSigner::new(
            LighterNetwork::Mainnet,
            4,
            12345,
            TEST_ECDSA_KEY.to_string(),
        )
        .unwrap();
        let tok = signer.auth_token_at(1_795_900_000).unwrap();
        let (msg, sig_hex) = tok.rsplit_once(':').unwrap();
        assert_eq!(msg, "1795900000:12345:4");
        assert_eq!(sig_hex.len(), 128, "64-byte hex signature must be 128 chars");
        assert_eq!(sig_hex, sig_hex.to_ascii_lowercase());

        let sig_bytes = hex::decode(sig_hex).unwrap();
        assert_eq!(sig_bytes.len(), 64);
        let sig = EcdsaSignature::from_slice(&sig_bytes).unwrap();
        assert!(sig.normalize_s().is_none(), "auth token signature must be low-s");

        let digest = eip191_digest(msg.as_bytes());
        let sk_bytes = hex::decode(TEST_ECDSA_KEY.strip_prefix("0x").unwrap()).unwrap();
        let sk = SigningKey::from_slice(&sk_bytes).unwrap();
        let vk = sk.verifying_key();
        use k256::ecdsa::signature::hazmat::PrehashVerifier as _;
        assert!(vk.verify_prehash(&digest, &sig).is_ok());

        // Also verify recovery ID parity flip matches VerifyingKey across multiple payloads
        for i in 0..32u8 {
            let payload = format!("17959000{:02}:12345:{}", i, i + 4);
            let (raw64, rec_id) = sign_ecdsa_eip191(&sk, payload.as_bytes()).unwrap();
            let s = EcdsaSignature::from_slice(&raw64).unwrap();
            assert!(s.normalize_s().is_none());
            let d = eip191_digest(payload.as_bytes());
            let recovered = VerifyingKey::recover_from_prehash(&d, &s, rec_id).unwrap();
            assert_eq!(&recovered, vk);
        }
    }
}
