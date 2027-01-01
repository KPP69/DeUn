//! Arch Perps signing (BIP-340 Schnorr via `k256::schnorr`, tagged SHA-256 via `ring`, Borsh encoding).
//!
//! Spec: `https://www.arch.network/docs/perps-api/signing`
//! Digest: `sha256(sha256(tag) || sha256(tag) || exchange_32b || borsh(msg))`

use k256::schnorr::SigningKey;
use rand::RngCore;
use ring::digest::{digest, SHA256};
use std::fmt;

/// Decode a 32-byte hex string into a zeroizing buffer (zeroizes intermediate heap bytes).
pub(crate) fn decode_hex_32_zeroizing(
    hex_str: &str,
    field_name: &str,
) -> Result<zeroize::Zeroizing<[u8; 32]>, String> {
    let trimmed = hex_str.trim();
    let stripped = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if stripped.len() != 64 {
        return Err(format!(
            "{field_name} must be 64 hex characters (32 bytes), got {}",
            stripped.len()
        ));
    }
    let bytes = zeroize::Zeroizing::new(
        hex::decode(stripped).map_err(|e| format!("{field_name} is not valid hex: {e}"))?,
    );
    if bytes.len() != 32 {
        return Err(format!("{field_name} must decode to exactly 32 bytes"));
    }
    let mut out = zeroize::Zeroizing::new([0u8; 32]);
    out.copy_from_slice(&bytes);
    Ok(out)
}

/// Decode a 32-byte lowercase/uppercase hex string (optional `0x` / `0X` prefix).
pub(crate) fn decode_hex_32(hex_str: &str, field_name: &str) -> Result<[u8; 32], String> {
    decode_hex_32_zeroizing(hex_str, field_name).map(|z| *z)
}

/// BIP-340 Schnorr signer holding the secp256k1 signing key and cached x-only pubkey hex.
pub(crate) struct ArchSigner {
    signing_key: SigningKey,
    pubkey_hex: String,
}

impl fmt::Debug for ArchSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ArchSigner")
            .field("pubkey_hex", &self.pubkey_hex)
            .field("signing_key", &"<redacted>")
            .finish()
    }
}

impl ArchSigner {
    /// Construct a signer from a 64-hex-char (32-byte) secp256k1 secret key.
    pub(crate) fn from_secret_hex(secret_hex: &str) -> Result<Self, String> {
        let secret_bytes = decode_hex_32_zeroizing(secret_hex, "secret_key")?;
        let signing_key = SigningKey::from_bytes(&secret_bytes[..])
            .map_err(|e| format!("invalid Arch secp256k1 secret key: {e}"))?;
        let pubkey_hex = hex::encode(signing_key.verifying_key().to_bytes());
        Ok(Self {
            signing_key,
            pubkey_hex,
        })
    }

    /// 64 lowercase hex characters representing the 32-byte x-only public key.
    pub(crate) fn public_key_hex(&self) -> String {
        self.pubkey_hex.clone()
    }

    /// Sign a 32-byte tagged digest with fresh OS randomness (`aux_rand`).
    /// Returns 128 lowercase hex characters (64-byte BIP-340 signature).
    pub(crate) fn try_sign_digest(&self, digest_bytes: &[u8; 32]) -> Result<String, String> {
        let mut aux_rand = zeroize::Zeroizing::new([0u8; 32]);
        rand::rngs::OsRng.fill_bytes(&mut *aux_rand);
        self.sign_digest_with_aux(digest_bytes, &aux_rand)
    }


    /// Sign a 32-byte tagged digest with caller-supplied `aux_rand`.
    /// Returns 128 lowercase hex characters (64-byte BIP-340 signature).
    pub(crate) fn sign_digest_with_aux(
        &self,
        digest_bytes: &[u8; 32],
        aux_rand: &[u8; 32],
    ) -> Result<String, String> {
        self.signing_key
            .sign_raw(digest_bytes, aux_rand)
            .map(|sig| hex::encode(sig.to_bytes()))
            .map_err(|e| format!("Arch BIP-340 签名失败：{e}"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArchOrderKind {
    Market,
    #[allow(dead_code)]
    Rfq {
        rfq_id: u64,
    },
    Limit,
    Trigger {
        trigger_price: u64,
        above: bool,
    },
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ArchOrderPayload {
    pub(crate) account: [u8; 32],
    pub(crate) market: u16,
    pub(crate) is_buy: bool,
    pub(crate) lots: u64,
    pub(crate) kind: ArchOrderKind,
    pub(crate) limit_price: u64,
    pub(crate) reduce_only: bool,
    pub(crate) expires_at_ms: u64,
    pub(crate) nonce: u64,
    pub(crate) isolated_margin: u64,
}

/// Compute BIP-340-style domain-separated tagged SHA-256 digest:
/// `sha256(sha256(tag) || sha256(tag) || exchange_32b || borsh)`.
fn cached_tag_hash(tag: &str) -> [u8; 32] {
    use std::sync::OnceLock;
    static ORDER_V1: OnceLock<[u8; 32]> = OnceLock::new();
    static CANCEL_V1: OnceLock<[u8; 32]> = OnceLock::new();
    static AUTH_V1: OnceLock<[u8; 32]> = OnceLock::new();
    let compute = |t: &str| {
        let d = digest(&SHA256, t.as_bytes());
        let mut arr = [0u8; 32];
        arr.copy_from_slice(d.as_ref());
        arr
    };
    match tag {
        "arch-perps/order/v1" => *ORDER_V1.get_or_init(|| compute(tag)),
        "arch-perps/cancel/v1" => *CANCEL_V1.get_or_init(|| compute(tag)),
        "arch-perps/auth/v1" => *AUTH_V1.get_or_init(|| compute(tag)),
        _ => compute(tag),
    }
}

pub(crate) fn digest_tagged(exchange: &[u8; 32], tag: &str, borsh: &[u8]) -> [u8; 32] {
    let tag_hash = cached_tag_hash(tag);
    let mut preimage = Vec::with_capacity(64 + 32 + borsh.len());
    preimage.extend_from_slice(&tag_hash);
    preimage.extend_from_slice(&tag_hash);
    preimage.extend_from_slice(exchange);
    preimage.extend_from_slice(borsh);
    let out = digest(&SHA256, &preimage);
    let mut arr = [0u8; 32];
    arr.copy_from_slice(out.as_ref());
    arr
}

/// Borsh-encode an Arch v1 order payload.
/// Tag: `"arch-perps/order/v1"`.
pub(crate) fn encode_order_v1(order: &ArchOrderPayload) -> (&'static str, Vec<u8>) {
    let mut buf = Vec::with_capacity(96);
    buf.extend_from_slice(&order.account);
    buf.extend_from_slice(&order.market.to_le_bytes());
    buf.push(if order.is_buy { 0 } else { 1 });
    buf.extend_from_slice(&order.lots.to_le_bytes());
    match order.kind {
        ArchOrderKind::Market => {
            buf.push(0);
        }
        ArchOrderKind::Rfq { rfq_id } => {
            buf.push(1);
            buf.extend_from_slice(&rfq_id.to_le_bytes());
        }
        ArchOrderKind::Limit => {
            buf.push(2);
        }
        ArchOrderKind::Trigger {
            trigger_price,
            above,
        } => {
            buf.push(3);
            buf.extend_from_slice(&trigger_price.to_le_bytes());
            buf.push(if above { 1 } else { 0 });
        }
    }
    buf.extend_from_slice(&order.limit_price.to_le_bytes());
    buf.push(if order.reduce_only { 1 } else { 0 });
    buf.extend_from_slice(&order.expires_at_ms.to_le_bytes());
    buf.extend_from_slice(&order.nonce.to_le_bytes());
    buf.extend_from_slice(&order.isolated_margin.to_le_bytes());
    ("arch-perps/order/v1", buf)
}

/// Borsh-encode an Arch v1 cancel payload.
/// Tag: `"arch-perps/cancel/v1"`.
pub(crate) fn encode_cancel_v1(account: &[u8; 32], order_id: u64) -> (&'static str, Vec<u8>) {
    let mut buf = Vec::with_capacity(40);
    buf.extend_from_slice(account);
    buf.extend_from_slice(&order_id.to_le_bytes());
    ("arch-perps/cancel/v1", buf)
}

/// Borsh-encode an Arch v1 leverage update payload.
/// Tag: `"arch-perps/leverage/v1"`.
pub(crate) fn encode_leverage_v1(
    account: &[u8; 32],
    market: u16,
    leverage_x100: u32,
    nonce: u64,
) -> (&'static str, Vec<u8>) {
    let mut buf = Vec::with_capacity(46);
    buf.extend_from_slice(account);
    buf.extend_from_slice(&market.to_le_bytes());
    buf.extend_from_slice(&leverage_x100.to_le_bytes());
    buf.extend_from_slice(&nonce.to_le_bytes());
    ("arch-perps/leverage/v1", buf)
}

/// Borsh-encode an Arch v1 isolated margin adjustment payload.
/// Tag: `"arch-perps/margin/v1"`.
pub(crate) fn encode_margin_v1(
    account: &[u8; 32],
    market: u16,
    delta: i64,
    nonce: u64,
) -> (&'static str, Vec<u8>) {
    let mut buf = Vec::with_capacity(50);
    buf.extend_from_slice(account);
    buf.extend_from_slice(&market.to_le_bytes());
    buf.extend_from_slice(&delta.to_le_bytes());
    buf.extend_from_slice(&nonce.to_le_bytes());
    ("arch-perps/margin/v1", buf)
}

/// Borsh-encode an Arch v1 auth payload.
/// Tag: `"arch-perps/auth/v1"`.
pub(crate) fn encode_auth_v1(account: &[u8; 32], expires_at_ms: u64) -> (&'static str, Vec<u8>) {
    let mut buf = Vec::with_capacity(40);
    buf.extend_from_slice(account);
    buf.extend_from_slice(&expires_at_ms.to_le_bytes());
    ("arch-perps/auth/v1", buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use k256::schnorr::Signature;

    #[test]
    fn official_arch_order_v1_test_vector() {
        let secret_hex = "11".repeat(32);
        let signer = ArchSigner::from_secret_hex(&secret_hex).expect("valid test secret");
        assert_eq!(
            signer.public_key_hex(),
            "4f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa"
        );

        let account = decode_hex_32(&signer.public_key_hex(), "account").expect("pubkey 32b");
        let exchange = [0x22u8; 32];
        let order = ArchOrderPayload {
            account,
            market: 2,
            is_buy: true,
            lots: 12345,
            kind: ArchOrderKind::Market,
            limit_price: 0,
            reduce_only: false,
            expires_at_ms: 1_800_000_060_000,
            nonce: 1_800_000_000_000_123,
            isolated_margin: 0,
        };

        let (tag, borsh) = encode_order_v1(&order);
        assert_eq!(tag, "arch-perps/order/v1");
        assert_eq!(
            hex::encode(&borsh),
            "4f355bdcb7cc0af728ef3cceb9615d90684bb5b2ca5f859ab0f0b704075871aa020000393000000000000000000000000000000000603a5d18a30100007b809828176506000000000000000000"
        );

        let d = digest_tagged(&exchange, tag, &borsh);
        assert_eq!(
            hex::encode(d),
            "f01e897251702269eff2d13d89219f3a392db1c5d42f8e894b7ec52088d9570c"
        );

        let sig_hex = signer.sign_digest_with_aux(&d, &[0u8; 32]).expect("sign");
        assert_eq!(
            sig_hex,
            "1ab6fe747d749ab80f9b93cefc3b4286e4a32d3d44ac8ac51446486ef095c483bc6ee20407a6180f2e7dd667532df31ba3cd5731661c910b09c6800748e7d9db"
        );

        // Fresh random-aux signature must be 128 lowercase hex chars and verify.
        let rand_sig_hex = signer.try_sign_digest(&d).expect("sign");
        assert_eq!(rand_sig_hex.len(), 128);
        assert_eq!(rand_sig_hex, rand_sig_hex.to_ascii_lowercase());
        let rand_sig_bytes: [u8; 64] = hex::decode(&rand_sig_hex).unwrap().try_into().unwrap();
        let rand_sig = Signature::try_from(rand_sig_bytes.as_slice()).unwrap();
        assert!(signer
            .signing_key
            .verifying_key()
            .verify_raw(&d, &rand_sig)
            .is_ok());
    }

    #[test]
    fn order_kinds_encode_exact_discriminants() {
        let account = [0xAAu8; 32];
        let base = ArchOrderPayload {
            account,
            market: 1,
            is_buy: false,
            lots: 10,
            kind: ArchOrderKind::Limit,
            limit_price: 500,
            reduce_only: true,
            expires_at_ms: 99,
            nonce: 42,
            isolated_margin: 7,
        };

        let (_, limit_b) = encode_order_v1(&base);
        // 32 account + 2 market + 1 side + 8 lots = 43 -> kind byte is at index 43
        assert_eq!(limit_b[34], 1); // sell
        assert_eq!(limit_b[43], 2); // Limit
        assert_eq!(limit_b[52], 1); // reduce_only

        let rfq = ArchOrderPayload {
            kind: ArchOrderKind::Rfq {
                rfq_id: 0x0102030405060708,
            },
            ..base
        };
        let (_, rfq_b) = encode_order_v1(&rfq);
        assert_eq!(rfq_b[43], 1);
        assert_eq!(&rfq_b[44..52], &0x0102030405060708u64.to_le_bytes());

        let trig = ArchOrderPayload {
            kind: ArchOrderKind::Trigger {
                trigger_price: 123_456,
                above: true,
            },
            ..base
        };
        let (_, trig_b) = encode_order_v1(&trig);
        assert_eq!(trig_b[43], 3);
        assert_eq!(&trig_b[44..52], &123_456u64.to_le_bytes());
        assert_eq!(trig_b[52], 1); // above = true
        assert_eq!(trig_b[61], 1); // reduce_only = true
    }

    #[test]
    fn non_order_encoders_match_spec() {
        let account = [0x33u8; 32];

        let (tag, b) = encode_cancel_v1(&account, 77);
        assert_eq!(tag, "arch-perps/cancel/v1");
        assert_eq!(b.len(), 40);
        assert_eq!(&b[..32], &account);
        assert_eq!(&b[32..40], &77u64.to_le_bytes());

        let (tag, b) = encode_leverage_v1(&account, 3, 1250, 999);
        assert_eq!(tag, "arch-perps/leverage/v1");
        assert_eq!(b.len(), 46);
        assert_eq!(&b[..32], &account);
        assert_eq!(&b[32..34], &3u16.to_le_bytes());
        assert_eq!(&b[34..38], &1250u32.to_le_bytes());
        assert_eq!(&b[38..46], &999u64.to_le_bytes());

        let (tag, b) = encode_margin_v1(&account, 4, -500_000, 1001);
        assert_eq!(tag, "arch-perps/margin/v1");
        assert_eq!(b.len(), 50);
        assert_eq!(&b[..32], &account);
        assert_eq!(&b[32..34], &4u16.to_le_bytes());
        assert_eq!(&b[34..42], &(-500_000i64).to_le_bytes());
        assert_eq!(&b[42..50], &1001u64.to_le_bytes());

        let (tag, b) = encode_auth_v1(&account, 1_800_000_000_000);
        assert_eq!(tag, "arch-perps/auth/v1");
        assert_eq!(b.len(), 40);
        assert_eq!(&b[..32], &account);
        assert_eq!(&b[32..40], &1_800_000_000_000u64.to_le_bytes());
    }

    #[test]
    fn invalid_keys_rejected_and_debug_hides_secret() {
        assert!(ArchSigner::from_secret_hex("").is_err());
        assert!(ArchSigner::from_secret_hex("11").is_err());
        assert!(ArchSigner::from_secret_hex(&"zz".repeat(32)).is_err());
        assert!(ArchSigner::from_secret_hex(&"00".repeat(32)).is_err());

        let secret = "11".repeat(32);
        let with_prefix = format!("0x{secret}");
        let signer = ArchSigner::from_secret_hex(&with_prefix).expect("0x prefix accepted");
        let dbg = format!("{signer:?}");
        assert!(!dbg.contains(&secret));
        assert!(dbg.contains("<redacted>"));
        assert!(dbg.contains(&signer.public_key_hex()));
    }
}
