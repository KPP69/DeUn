//! Arcus Scheme 1 (canonical JSON) and Scheme 2 (legacy action) Ed25519 signing (`ring`).

use std::sync::atomic::{AtomicI64, Ordering};

use ring::signature::KeyPair;
use serde_json::Value;

static LAST_NS: AtomicI64 = AtomicI64::new(0);
static CLOCK_OFFSET_NS: AtomicI64 = AtomicI64::new(0);

/// Ed25519 signer carrying the keypair and its lowercase hex public key (`X-API-Key`).
pub struct ArcusSigner {
    keypair: ring::signature::Ed25519KeyPair,
    pubkey_hex: String,
}

impl ArcusSigner {
    pub fn from_seed(seed: &[u8; 32]) -> Result<Self, String> {
        let keypair = ring::signature::Ed25519KeyPair::from_seed_unchecked(seed)
            .map_err(|e| format!("Ed25519 密钥无效：{e}"))?;
        let pubkey_hex = hex::encode(keypair.public_key().as_ref());
        Ok(Self {
            keypair,
            pubkey_hex,
        })
    }

    pub fn public_key_hex(&self) -> &str {
        &self.pubkey_hex
    }

    pub fn sign(&self, msg: &[u8]) -> Vec<u8> {
        self.keypair.sign(msg).as_ref().to_vec()
    }

    pub fn sign_hex(&self, msg: &[u8]) -> String {
        hex::encode(self.sign(msg))
    }

    /// Scheme 2 legacy signing (e.g. `setLeverage`): `"{ts_ns}{action}{body_json}"`.
    pub fn sign_legacy_action(&self, ts_ns: i64, action: &str, body_json: &str) -> String {
        let msg = legacy_action_message(ts_ns, action, body_json);
        self.sign_hex(msg.as_bytes())
    }
}

pub fn legacy_action_message(ts_ns: i64, action: &str, body_json: &str) -> String {
    format!("{ts_ns}{action}{body_json}")
}

/// Decode a 64-hex-char (32-byte) Ed25519 seed with optional `0x` prefix.
pub fn decode_seed(s: &str) -> Result<[u8; 32], String> {
    let trimmed = s.trim();
    let hex_part = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    let bytes =
        hex::decode(hex_part).map_err(|_| "API 签名私钥格式不正确（应为 64 位十六进制）".to_string())?;
    bytes
        .try_into()
        .map_err(|_| "API 签名私钥格式不正确（应为 64 位十六进制）".to_string())
}

/// Compact key-sorted canonical JSON (`serde_json::Map` is backed by `BTreeMap`).
pub fn canonical_json(pairs: &[(&str, Value)]) -> String {
    let mut map = serde_json::Map::new();
    for (k, v) in pairs {
        map.insert((*k).to_string(), v.clone());
    }
    serde_json::to_string(&Value::Object(map)).unwrap_or_default()
}

/// Parse an IMF-fixdate HTTP `Date` header (e.g. `"Fri, 11 Dec 2026 04:50:00 GMT"`)
/// into Unix seconds without pulling in `chrono`.
fn parse_http_date_secs(date_hdr: &str) -> Option<i64> {
    let parts: Vec<&str> = date_hdr.split_whitespace().collect();
    if parts.len() < 5 {
        return None;
    }
    let day: i64 = parts[1].parse().ok()?;
    let month: i64 = match parts[2] {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts[3].parse().ok()?;
    let mut hms = parts[4].split(':');
    let hour: i64 = hms.next()?.parse().ok()?;
    let min: i64 = hms.next()?.parse().ok()?;
    let sec: i64 = hms.next()?.parse().ok()?;
    // Howard Hinnant civil-from-days inverse algorithm.
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(days * 86_400 + hour * 3_600 + min * 60 + sec)
}

/// Compute `server_ns - local_ns` from an HTTP `Date` header.
pub fn compute_http_date_offset_ns(date_hdr: &str, local_ns: i64) -> Option<i64> {
    let server_secs = parse_http_date_secs(date_hdr.trim())?;
    let server_ns = server_secs.checked_mul(1_000_000_000)?;
    Some(server_ns.saturating_sub(local_ns))
}

/// Calibrate `CLOCK_OFFSET_NS` from an Arcus HTTP `Date` response header.
pub fn sync_clock_from_http_date(date_hdr: &str) {
    let local_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0);
    let Some(new_offset) = compute_http_date_offset_ns(date_hdr, local_ns) else {
        return;
    };
    let cur = CLOCK_OFFSET_NS.load(Ordering::Relaxed);
    if (new_offset - cur).abs() > 500_000_000 {
        CLOCK_OFFSET_NS.store(new_offset, Ordering::Relaxed);
    }
}

fn adjusted_wall_ns() -> i64 {
    let local = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0);
    local.saturating_add(CLOCK_OFFSET_NS.load(Ordering::Relaxed))
}

/// Strictly monotonic server-adjusted nanoseconds since Unix epoch.
pub fn now_ns() -> i64 {
    let now = adjusted_wall_ns();
    let mut prev = LAST_NS.load(Ordering::Relaxed);
    loop {
        let next = now.max(prev + 1);
        match LAST_NS.compare_exchange_weak(prev, next, Ordering::SeqCst, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(actual) => prev = actual,
        }
    }
}

/// `goodTilTime` in microseconds: server-adjusted now + 40 days.
pub fn good_til_us() -> i64 {
    let now_us = adjusted_wall_ns() / 1_000;
    now_us + 40 * 24 * 3600 * 1_000_000
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rfc8032_test1_and_canonical_json_match() {
        let seed = decode_seed("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60")
            .unwrap();
        let signer = ArcusSigner::from_seed(&seed).unwrap();
        assert_eq!(
            signer.public_key_hex(),
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
        );
        assert_eq!(
            signer.sign_hex(b""),
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155\
             5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
        );

        let msg = canonical_json(&[
            ("v", json!(1)),
            ("ad", json!("0x1111111111111111111111111111111111111111")),
            ("ai", json!(0)),
        ]);
        assert_eq!(
            msg,
            r#"{"ad":"0x1111111111111111111111111111111111111111","ai":0,"v":1}"#
        );
    }

    #[test]
    fn http_date_parser_handles_imf_fixdate() {
        let secs = parse_http_date_secs("Thu, 01 Jan 1970 00:00:00 GMT").unwrap();
        assert_eq!(secs, 0);
        let secs_2026 = parse_http_date_secs("Fri, 11 Dec 2026 04:50:00 GMT").unwrap();
        assert_eq!(secs_2026, 1_796_964_600);
    }

    #[test]
    fn now_ns_is_strictly_monotonic() {
        let mut prev = now_ns();
        for _ in 0..100 {
            let next = now_ns();
            assert!(next > prev);
            prev = next;
        }
    }
}
