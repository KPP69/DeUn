//! Ondo Perps HMAC-SHA256 signing for REST and WebSocket authentication.
//!
//! Official spec (`docs.ondoperps.xyz/api-reference/api_key_authentication`):
//! - REST headers:
//!   - `ONDO-KEY-ID`: API key ID (verbatim, including `ondoKeyId_` prefix)
//!   - `ONDO-TIMESTAMP`: Unix epoch milliseconds as decimal string
//!   - `ONDO-SIGN`: lowercase hex of `HMAC-SHA256(api_secret, timestamp + UPPERCASE_METHOD + requestPathWithQuery + body)`
//! - WS login:
//!   `{"op":"login","args":{"key":"<api_key_id>","time":"<ms>","sign":"<hex(HMAC-SHA256(api_secret, time + 'ondo_perps_ws_login'))>"}}`

use std::sync::atomic::{AtomicI64, Ordering};

use ring::hmac;

/// Process-wide Ondo Perps server clock offset in milliseconds (`server_ms - local_ms`).
/// Ondo rejects timestamps >1s ahead of server time (while allowing up to 10s behind),
/// so we calibrate from HTTP `Date` headers and millisecond-exact `current time unixMilli`
/// error payloads.
static CLOCK_OFFSET_MS: AtomicI64 = AtomicI64::new(0);

/// Wall-clock timestamp in milliseconds adjusted by the calibrated Ondo server offset.
pub fn adjusted_now_ms() -> i64 {
    crate::core::util::now_ms().saturating_add(CLOCK_OFFSET_MS.load(Ordering::Relaxed))
}

/// Pure helper: parse an RFC 2822 HTTP `Date` header and return `server_ms - local_ms`,
/// biased -500ms so whole-second header rounding never lands in Ondo's strict >+1s future zone.
pub fn compute_http_date_offset_ms(date_hdr: &str, local_ms: i64) -> Option<i64> {
    let dt = chrono::DateTime::parse_from_rfc2822(date_hdr.trim()).ok()?;
    let server_ms = dt.timestamp_millis();
    Some(server_ms.saturating_sub(local_ms).saturating_sub(500))
}

/// Calibrate `CLOCK_OFFSET_MS` from an Ondo HTTP `Date` response header.
/// Updates only when the new offset differs by >600ms to avoid 1-second rounding jitter.
pub fn sync_clock_from_http_date(date_hdr: &str) {
    let local_ms = crate::core::util::now_ms();
    let Some(new_offset) = compute_http_date_offset_ms(date_hdr, local_ms) else {
        return;
    };
    let cur = CLOCK_OFFSET_MS.load(Ordering::Relaxed);
    if new_offset.saturating_sub(cur).unsigned_abs() > 600 {
        CLOCK_OFFSET_MS.store(new_offset, Ordering::Relaxed);
    }
}

/// Pure helper: extract `current time unixMilli <digits>` from Ondo's `timestamp_too_far` error.
pub fn extract_server_ms_from_error(msg: &str) -> Option<i64> {
    let marker = "current time unixMilli ";
    let idx = msg.find(marker)?;
    let rest = &msg[idx + marker.len()..];
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.len() < 12 {
        return None;
    }
    digits.parse::<i64>().ok()
}

/// Calibrate `CLOCK_OFFSET_MS` directly from Ondo's millisecond-exact error message.
/// Returns `true` if a server timestamp was found and applied.
pub fn sync_clock_from_error_msg(msg: &str) -> bool {
    let Some(server_ms) = extract_server_ms_from_error(msg) else {
        return false;
    };
    let local_ms = crate::core::util::now_ms();
    CLOCK_OFFSET_MS.store(server_ms.saturating_sub(local_ms), Ordering::Relaxed);
    true
}

/// HMAC-SHA256 signer holding the API key pair (kept in memory only, never logged).
pub struct OndoPerpsSigner {
    api_key_id: String,
    key: hmac::Key,
}

impl OndoPerpsSigner {
    pub fn new(api_key_id: &str, api_secret: &str) -> Result<Self, String> {
        let id = api_key_id.trim();
        let secret = api_secret.trim();
        if id.is_empty() {
            return Err("缺少 API Key ID".to_string());
        }
        if secret.is_empty() {
            return Err("缺少 API Secret".to_string());
        }
        Ok(Self {
            api_key_id: id.to_string(),
            key: hmac::Key::new(hmac::HMAC_SHA256, secret.as_bytes()),
        })
    }

    pub fn api_key_id(&self) -> &str {
        &self.api_key_id
    }

    /// Sign a REST request. `path_and_query` must start with `/` and include any `?query`.
    /// `body` is `""` for requests without a body (e.g. GET / DELETE).
    /// Returns `(timestamp_ms_str, lowercase_hex_signature)`.
    pub fn sign_rest(
        &self,
        timestamp_ms: i64,
        method: &str,
        path_and_query: &str,
        body: &str,
    ) -> (String, String) {
        let ts = timestamp_ms.to_string();
        let prehash = format!("{ts}{}{}{}", method.to_ascii_uppercase(), path_and_query, body);
        let tag = hmac::sign(&self.key, prehash.as_bytes());
        (ts, hex::encode(tag.as_ref()))
    }

    /// Build the signed WebSocket `login` JSON frame.
    pub fn ws_login_frame(&self, timestamp_ms: i64) -> String {
        let ts = timestamp_ms.to_string();
        let prehash = format!("{ts}ondo_perps_ws_login");
        let tag = hmac::sign(&self.key, prehash.as_bytes());
        let sign_hex = hex::encode(tag.as_ref());
        serde_json::json!({
            "op": "login",
            "args": {
                "key": self.api_key_id,
                "time": ts,
                "sign": sign_hex,
            }
        })
        .to_string()
    }
}

/// Mask an Ondo API Key ID for display in SQLite / UI without leaking the full key.
pub fn mask_key_id(key_id: &str) -> String {
    let s = key_id.trim();
    if s.len() <= 14 {
        return s.to_string();
    }
    let head: String = s.chars().take(12).collect();
    let tail: String = s.chars().rev().take(4).collect::<String>().chars().rev().collect();
    format!("{head}…{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rest_hmac_signature_matches_rfc2104_vector() {
        let signer = OndoPerpsSigner::new("ondoKeyId_test123", "ondoApiSecret_secret456").unwrap();
        let (ts, sig) = signer.sign_rest(1_700_000_000_000, "get", "/v1/perps/balance", "");
        assert_eq!(ts, "1700000000000");
        assert_eq!(sig.len(), 64);
        assert!(sig.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()));

        // Independent recomputation of the exact prehash string.
        let expected_key = hmac::Key::new(hmac::HMAC_SHA256, b"ondoApiSecret_secret456");
        let expected = hex::encode(
            hmac::sign(&expected_key, b"1700000000000GET/v1/perps/balance").as_ref(),
        );
        assert_eq!(sig, expected);

        // POST with JSON body includes body verbatim.
        let body = r#"{"market":"AAPL-USD.P","side":"buy","size":"1","type":"limit","price":"200"}"#;
        let (_, post_sig) = signer.sign_rest(1_700_000_000_001, "POST", "/v1/perps/orders", body);
        let expected_post = hex::encode(
            hmac::sign(
                &expected_key,
                format!("1700000000001POST/v1/perps/orders{body}").as_bytes(),
            )
            .as_ref(),
        );
        assert_eq!(post_sig, expected_post);
    }

    #[test]
    fn ws_login_frame_format_and_signature() {
        let signer = OndoPerpsSigner::new("ondoKeyId_abc", "ondoApiSecret_xyz").unwrap();
        let frame = signer.ws_login_frame(1_700_000_123_456);
        let v: serde_json::Value = serde_json::from_str(&frame).unwrap();
        assert_eq!(v["op"], "login");
        assert_eq!(v["args"]["key"], "ondoKeyId_abc");
        assert_eq!(v["args"]["time"], "1700000123456");

        let expected_key = hmac::Key::new(hmac::HMAC_SHA256, b"ondoApiSecret_xyz");
        let expected = hex::encode(
            hmac::sign(&expected_key, b"1700000123456ondo_perps_ws_login").as_ref(),
        );
        assert_eq!(v["args"]["sign"], expected);
    }

    #[test]
    fn rejects_empty_credentials_and_masks_key_id() {
        assert!(OndoPerpsSigner::new("", "sec").is_err());
        assert!(OndoPerpsSigner::new("id", "   ").is_err());
        assert_eq!(
            mask_key_id("ondoKeyId_1234567890abcdef"),
            "ondoKeyId_12…cdef"
        );
    }

    #[test]
    fn extracts_exact_server_ms_from_timestamp_too_far_error() {
        let msg = "timestamp_too_far: timestamp too far in the future. current time unixMilli 1796944512625, timestamp 1796944519778";
        assert_eq!(extract_server_ms_from_error(msg), Some(1_796_944_512_625));
        assert_eq!(extract_server_ms_from_error("signature_mismatch"), None);
    }

    #[test]
    fn computes_http_date_offset_with_negative_safety_bias() {
        // Thu, 10 Dec 2026 23:16:13 GMT == 1796944573000 ms
        let offset = compute_http_date_offset_ms("Thu, 10 Dec 2026 23:16:13 GMT", 1_796_944_580_000)
            .expect("valid RFC 2822");
        assert_eq!(offset, -7500);
    }
}
