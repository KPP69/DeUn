//! Arcus Scheme 1 signing (Ed25519, `ring`).
//!
//! The signed message is the canonical JSON of the payload:
//! compact, keys sorted, no whitespace, integers unquoted. Only
//! `ad` is case-folded (lowercase); `c` / `id` go in verbatim.
//! The same nanosecond timestamp feeds both `ct` and the
//! `X-Timestamp` header — one source, never two clocks.
//!
//! `goodTilTime` is always now + 40 days (≥ 1 month, per the
//! auth doc); the body carries it as a microsecond string, the
//! signed `g` as nanoseconds (µs × 1000).

use std::sync::atomic::{AtomicI64, Ordering};

use ring::signature::KeyPair;
use serde_json::Value;

static LAST_NS: AtomicI64 = AtomicI64::new(0);
/// Serializes `CLOCK_OFFSET_NS` and `LAST_NS` updates so a concurrent backward
/// clock rewind never races with `now_ns()` monotonicity.
static CLOCK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Ed25519 signer: the keypair plus its public key in hex (the
/// `X-API-Key` header value). Built once from the 32-byte seed;
/// the seed itself is never stored beyond construction.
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

    /// Scheme 2 legacy signing (e.g. `setLeverage`): Ed25519 sign of
    /// `"{ts_ns}{action}{body_json}"` where `body_json` is canonical
    /// key-sorted compact JSON.
    pub fn sign_legacy_action(&self, ts_ns: i64, action: &str, body_json: &str) -> String {
        let msg = legacy_action_message(ts_ns, action, body_json);
        self.sign_hex(msg.as_bytes())
    }
}

/// Build the Scheme 2 legacy signing payload: `"{ts_ns}{action}{body_json}"`.
pub fn legacy_action_message(ts_ns: i64, action: &str, body_json: &str) -> String {
    format!("{ts_ns}{action}{body_json}")
}

/// Decode the API signing key the user pastes: 64 hex chars
/// (optional `0x` prefix), 32 bytes. Hex only — the same format
/// as a 64-hex private key; base64 is not accepted.
pub fn decode_seed(s: &str) -> Result<zeroize::Zeroizing<[u8; 32]>, String> {
    let trimmed = s.trim();
    let s = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if s.len() != 64 {
        return Err("API 签名私钥格式不正确（应为 64 位十六进制）".to_string());
    }
    let mut seed = zeroize::Zeroizing::new([0u8; 32]);
    hex::decode_to_slice(s, &mut *seed)
        .map_err(|_| "API 签名私钥格式不正确（应为 64 位十六进制）".to_string())?;
    Ok(seed)
}

/// Canonical JSON: the pairs in key-sorted order, compact, no
/// whitespace. `serde_json::Map` is a BTreeMap (no preserve_order
/// feature), so serializing it sorts the keys.
pub fn canonical_json(pairs: &[(&str, Value)]) -> String {
    let mut map = serde_json::Map::new();
    for (k, v) in pairs {
        map.insert((*k).to_string(), v.clone());
    }
    serde_json::to_string(&Value::Object(map)).unwrap_or_default()
}

/// Process-wide Arcus server clock offset in nanoseconds (`server_ns - local_ns`),
/// calibrated from Arcus HTTP `Date` headers so local PC clock drift (>30s)
/// never triggers `TimestampExpired`.
static CLOCK_OFFSET_NS: AtomicI64 = AtomicI64::new(0);

const HTTP_DATE_MIDPOINT_BIAS_NS: i64 = 500_000_000;
const SERVER_MS_DEADBAND_NS: i64 = 500_000_000;
const HTTP_DATE_DEADBAND_NS: i64 = 1_500_000_000;

/// Pure helper: parse an RFC 2822 HTTP `Date` header and return
/// `server_ns + 500ms - local_ns` in nanoseconds, centering `[0, 1000ms)`
/// RFC 2822 whole-second truncation.
pub fn compute_http_date_offset_ns(date_hdr: &str, local_ns: i64) -> Option<i64> {
    let dt = chrono::DateTime::parse_from_rfc2822(date_hdr.trim()).ok()?;
    let server_ns = dt.timestamp_nanos_opt()?;
    Some(
        server_ns
            .saturating_add(HTTP_DATE_MIDPOINT_BIAS_NS)
            .saturating_sub(local_ns),
    )
}

fn raw_now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Apply a newly computed server clock offset (`server_ns - local_ns`) when it
/// differs from the current offset by `> deadband_ns`. When
/// `allow_rewind_last_ns` is `true` (authoritative millisecond sync), `LAST_NS`
/// is reset to `calibrated` so backward clock recovery is immediate. When
/// `false` (coarse HTTP `Date` header), `LAST_NS` only advances via
/// `fetch_max` so a lagging/unsynchronized header never rewinds signing
/// timestamps.
fn apply_clock_offset_ns(
    local_ns: i64,
    new_offset: i64,
    deadband_ns: i64,
    allow_rewind_last_ns: bool,
) {
    let _g = crate::core::util::lock_recover(&CLOCK_LOCK);
    let cur = CLOCK_OFFSET_NS.load(Ordering::SeqCst);
    let calibrated = local_ns.saturating_add(new_offset);
    if new_offset.saturating_sub(cur).unsigned_abs() > (deadband_ns.max(0) as u64) {
        if allow_rewind_last_ns {
            CLOCK_OFFSET_NS.store(new_offset, Ordering::SeqCst);
            LAST_NS.store(calibrated, Ordering::SeqCst);
        } else {
            let last_ns = LAST_NS.load(Ordering::SeqCst);
            if calibrated >= last_ns {
                CLOCK_OFFSET_NS.store(new_offset, Ordering::SeqCst);
                LAST_NS.fetch_max(calibrated, Ordering::SeqCst);
            }
        }
    } else if allow_rewind_last_ns
        && LAST_NS.load(Ordering::SeqCst) > calibrated.saturating_add(deadband_ns)
    {
        LAST_NS.store(calibrated, Ordering::SeqCst);
    }
}

/// Calibrate `CLOCK_OFFSET_NS` from an authoritative Arcus server millisecond
/// timestamp (e.g. `GET /v1/time`). Resets `LAST_NS` when the offset changes by
/// >500ms so backward adjustments take effect on the very next `now_ns()` call.
pub fn sync_clock_from_server_ms(server_ms: i64) {
    if server_ms <= 0 {
        return;
    }
    let local_ns = raw_now_ns();
    let server_ns = server_ms.saturating_mul(1_000_000);
    let new_offset = server_ns.saturating_sub(local_ns);
    apply_clock_offset_ns(local_ns, new_offset, SERVER_MS_DEADBAND_NS, true);
}

/// Calibrate `CLOCK_OFFSET_NS` from an Arcus HTTP `Date` response header.
/// Updates only when the new offset differs by >1.5s to avoid 1-second HTTP
/// header truncation jitter regressing `now_ns()` on an already-synced clock,
/// and never rewinds `CLOCK_OFFSET_NS` or `LAST_NS` backward.
pub fn sync_clock_from_http_date(date_hdr: &str) {
    let local_ns = raw_now_ns();
    let Some(new_offset) = compute_http_date_offset_ns(date_hdr, local_ns) else {
        return;
    };
    apply_clock_offset_ns(local_ns, new_offset, HTTP_DATE_DEADBAND_NS, false);
}

fn adjusted_wall_ns() -> i64 {
    raw_now_ns().saturating_add(CLOCK_OFFSET_NS.load(Ordering::SeqCst))
}

/// Strictly monotonic server-adjusted wall-clock nanoseconds since Unix epoch
/// (one source for `ct` and `X-Timestamp`). Never reuses or regresses even
/// under concurrent calls or backward clock adjustments.
pub fn now_ns() -> i64 {
    let _g = crate::core::util::lock_recover(&CLOCK_LOCK);
    let now = adjusted_wall_ns();
    let prev = LAST_NS.load(Ordering::Relaxed);
    let next = now.max(prev.saturating_add(1));
    LAST_NS.store(next, Ordering::SeqCst);
    next
}

/// goodTilTime, microseconds: server-adjusted now + 40 days (≥ 1 month, the
/// guide's value). Uses `adjusted_wall_ns().max(LAST_NS)` so it never falls
/// behind `now_ns()`. The signed `g` is this × 1000 (nanoseconds).
pub fn good_til_us() -> i64 {
    let now_us = adjusted_wall_ns().max(LAST_NS.load(Ordering::SeqCst)) / 1_000;
    now_us + 40 * 24 * 3600 * 1_000_000
}

pub fn good_til_us_for(expires_after_ms: Option<i64>) -> i64 {
    let now_us = adjusted_wall_ns().max(LAST_NS.load(Ordering::SeqCst)) / 1_000;
    match expires_after_ms {
        Some(ms) if ms > 0 => ms.saturating_mul(1_000).max(now_us + 5_000_000),
        _ => now_us + 40 * 24 * 3600 * 1_000_000,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    static CLOCK_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct ClockResetGuard;
    impl Drop for ClockResetGuard {
        fn drop(&mut self) {
            CLOCK_OFFSET_NS.store(0, Ordering::SeqCst);
            LAST_NS.store(raw_now_ns(), Ordering::SeqCst);
        }
    }

    /// A fixed place payload (op 1), pairs deliberately unsorted
    /// to prove the builder sorts them.
    fn place_pairs() -> Vec<(&'static str, Value)> {
        vec![
            ("v", json!(1)),
            ("t", json!(0)),
            ("s", json!(0)),
            ("r", json!(0)),
            ("q", json!(100000)),
            ("p", json!(600001)),
            ("op", json!(1)),
            ("m", json!(1)),
            ("g", json!(1799044490732000000i64)),
            ("ct", json!(1795588490732000000i64)),
            ("c", json!("0xabc")),
            ("ai", json!(0)),
            ("ad", json!("0x1111111111111111111111111111111111111111")),
        ]
    }

    #[test]
    fn canonical_json_sorts_keys_and_is_compact() {
        let msg = canonical_json(&place_pairs());
        assert_eq!(
            msg,
            r#"{"ad":"0x1111111111111111111111111111111111111111","ai":0,"c":"0xabc","ct":1795588490732000000,"g":1799044490732000000,"m":1,"op":1,"p":600001,"q":100000,"r":0,"s":0,"t":0,"v":1}"#
        );
    }

    #[test]
    fn rfc8032_test1_empty_message() {
        // RFC 8032 §7.1 TEST 1 (verified against the RFC text):
        // seed 9d61…7f60 → pubkey d75a…11a, empty message →
        // signature e556…00b. This validates the Ed25519 primitive
        // itself, not just that signing "ran once".
        let seed = decode_seed("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60")
            .expect("rfc seed");
        let signer = ArcusSigner::from_seed(&seed).expect("keypair");
        assert_eq!(
            signer.public_key_hex(),
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
        );
        assert_eq!(
            signer.sign_hex(b""),
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155\
             5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
        );
    }

    #[test]
    fn self_constructed_place_vector() {
        // Derivation: fixed seed [0x11; 32] (the HL golden-test
        // key) + the fixed canonical place payload above, signed
        // with Ed25519 (deterministic per RFC 8032 — the same
        // seed + message always yields this signature).
        let signer = ArcusSigner::from_seed(&[0x11; 32]).expect("keypair");
        let msg = canonical_json(&place_pairs());
        let sig = signer.sign_hex(msg.as_bytes());
        assert_eq!(
            sig,
            "cf5e4a3773cb87412ab50dd38625e07237b2d23edef4fb29b5bf98e57887b1642\
             3667d3f5561e9452bb007b0725261491042c9ac0b9c4e8728ea4237458cc30d"
        );
    }

    #[test]
    fn good_til_is_40_days_out() {
        let _guard = CLOCK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let now_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or(0);
        let g = good_til_us();
        // ≥ 1 month ahead, and within a minute of now + 40d.
        assert!(g > now_us + 30 * 24 * 3600 * 1_000_000);
        assert!((g - (now_us + 40 * 24 * 3600 * 1_000_000)).abs() < 60 * 1_000_000);
    }

    #[test]
    fn decode_seed_accepts_hex_only() {
        assert_eq!(*decode_seed(&"11".repeat(32)).unwrap(), [0x11; 32]);
        assert_eq!(
            *decode_seed(&format!("0x{}", "ab".repeat(32))).unwrap(),
            [0xab; 32]
        );
        assert!(decode_seed("zz").is_err());
        assert!(decode_seed(&"11".repeat(16)).is_err());
    }

    #[test]
    fn now_ns_is_strictly_monotonic() {
        let _guard = CLOCK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let mut prev = now_ns();
        for _ in 0..1000 {
            let next = now_ns();
            assert!(next > prev, "expected {next} > {prev}");
            prev = next;
        }
    }

    #[test]
    fn backward_clock_sync_resets_last_ns_latch() {
        let _guard = CLOCK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _reset = ClockResetGuard;

        let base_ms = raw_now_ns() / 1_000_000;
        // Latch LAST_NS 60s into the future.
        sync_clock_from_server_ms(base_ms + 60_000);
        let future_ts = now_ns();
        assert!(
            future_ts >= (base_ms + 59_000) * 1_000_000,
            "expected +60s latched timestamp, got {future_ts}"
        );

        // Now calibrate backward to -60s from local wall clock.
        let target_ms = raw_now_ns() / 1_000_000 - 60_000;
        sync_clock_from_server_ms(target_ms);
        let recovered_ts = now_ns();
        let target_ns = target_ms * 1_000_000;

        assert!(
            (recovered_ts - target_ns).abs() < 2_000_000_000,
            "expected recovered timestamp near {target_ns}, got {recovered_ts} (future_ts={future_ts})"
        );
        assert!(
            recovered_ts < future_ts - 100_000_000_000,
            "LAST_NS remained latched in the future: recovered_ts={recovered_ts}, future_ts={future_ts}"
        );
        // Strictly monotonic again after recovery.
        assert!(now_ns() > recovered_ts);
    }

    #[test]
    fn legacy_action_signing_message_format() {
        let body = canonical_json(&[
            ("marketId", json!(1)),
            ("leverage", json!(10)),
            ("isolated", json!(false)),
            ("address", json!("0x1111111111111111111111111111111111111111")),
            ("accountIndex", json!(0)),
        ]);
        assert_eq!(
            body,
            r#"{"accountIndex":0,"address":"0x1111111111111111111111111111111111111111","isolated":false,"leverage":10,"marketId":1}"#
        );
        let ts = 1795588490732000000i64;
        let msg = legacy_action_message(ts, "setLeverage", &body);
        assert_eq!(
            msg,
            r#"1795588490732000000setLeverage{"accountIndex":0,"address":"0x1111111111111111111111111111111111111111","isolated":false,"leverage":10,"marketId":1}"#
        );
        let signer = ArcusSigner::from_seed(&[0x11; 32]).expect("keypair");
        let sig = signer.sign_legacy_action(ts, "setLeverage", &body);
        assert_eq!(sig, signer.sign_hex(msg.as_bytes()));
        assert_eq!(sig.len(), 128);
    }

    #[test]
    fn http_date_truncation_jitter_does_not_regress_now_ns() {
        let _guard = CLOCK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _reset = ClockResetGuard;

        // Sync clock from exact server ms timestamp.
        let base_ms = raw_now_ns() / 1_000_000;
        sync_clock_from_server_ms(base_ms + 5_000);
        let before = now_ns();

        // Feed RFC 2822 HTTP Date headers representing the truncated whole second
        // (0..1000ms behind the true server timestamp). With +500ms bias and
        // 1.5s deadband, neither same-second truncation nor -1s boundary jitter
        // may regress now_ns().
        let sec = (base_ms + 5_000) / 1_000;
        for delta_sec in [0i64, -1i64] {
            let dt = chrono::DateTime::from_timestamp(sec + delta_sec, 0).expect("valid ts");
            sync_clock_from_http_date(&dt.to_rfc2822());
            let after = now_ns();
            assert!(
                after > before,
                "HTTP Date truncation jitter (delta={delta_sec}s) regressed now_ns(): before={before}, after={after}"
            );
        }
    }

    #[test]
    fn lagging_http_date_never_rewinds_now_ns() {
        let _guard = CLOCK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _reset = ClockResetGuard;

        // Authoritative sync 10s ahead of local wall clock.
        let base_ms = raw_now_ns() / 1_000_000;
        sync_clock_from_server_ms(base_ms + 10_000);
        let ts1 = now_ns();

        // Feed lagging HTTP Date headers far outside the 1.5s deadband.
        let sec = (base_ms + 10_000) / 1_000;
        let lag5 = chrono::DateTime::from_timestamp(sec - 5, 0).expect("valid ts");
        sync_clock_from_http_date(&lag5.to_rfc2822());
        let ts2 = now_ns();
        assert!(
            ts2 > ts1,
            "lagging HTTP Date (-5s) rewound now_ns(): ts1={ts1}, ts2={ts2}"
        );

        let lag60 = chrono::DateTime::from_timestamp(sec - 60, 0).expect("valid ts");
        sync_clock_from_http_date(&lag60.to_rfc2822());
        let ts3 = now_ns();
        assert!(
            ts3 > ts2,
            "lagging HTTP Date (-60s) rewound now_ns(): ts2={ts2}, ts3={ts3}"
        );
    }

    #[test]
    fn lagging_http_date_keeps_good_til_ahead_of_now_and_server_ms_recalibrates() {
        let _guard = CLOCK_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _reset = ClockResetGuard;

        // Authoritative sync 60s ahead of local wall clock.
        let base_ms = raw_now_ns() / 1_000_000;
        sync_clock_from_server_ms(base_ms + 60_000);
        let offset_before = CLOCK_OFFSET_NS.load(Ordering::SeqCst);
        let ts_before = now_ns();
        let good_til_before = good_til_us();

        // Feed a lagging HTTP Date header 120s behind local wall clock (180s behind server).
        let lag_sec = (base_ms - 120_000) / 1_000;
        let lag_dt = chrono::DateTime::from_timestamp(lag_sec, 0).expect("valid ts");
        sync_clock_from_http_date(&lag_dt.to_rfc2822());

        let offset_after_http = CLOCK_OFFSET_NS.load(Ordering::SeqCst);
        let ts_after_http = now_ns();
        let good_til_after_http = good_til_us();

        assert_eq!(
            offset_after_http, offset_before,
            "coarse HTTP Date must not rewind CLOCK_OFFSET_NS behind LAST_NS"
        );
        assert!(ts_after_http > ts_before);
        assert!(
            good_til_after_http >= good_til_before,
            "good_til_us regressed after lagging HTTP Date: before={good_til_before}, after={good_til_after_http}"
        );
        assert!(
            good_til_after_http > ts_after_http / 1_000 + 39 * 24 * 3600 * 1_000_000,
            "good_til_us fell behind now_ns()"
        );

        // Authoritative server-ms sync cleanly recalibrates both CLOCK_OFFSET_NS and LAST_NS.
        let target_ms = raw_now_ns() / 1_000_000 - 30_000;
        sync_clock_from_server_ms(target_ms);
        let ts_recalibrated = now_ns();
        let target_ns = target_ms * 1_000_000;
        assert!(
            (ts_recalibrated - target_ns).abs() < 2_000_000_000,
            "authoritative sync did not recalibrate: ts={ts_recalibrated}, target={target_ns}"
        );
        assert!(good_til_us() > ts_recalibrated / 1_000 + 39 * 24 * 3600 * 1_000_000);
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{compute_http_date_offset_ns, HTTP_DATE_MIDPOINT_BIAS_NS};

    proptest! {
        #[test]
        fn prop_arcus_clock_offset_recovers_arbitrary_drift(
            server_sec in 1_700_000_000i64..1_900_000_000,
            drift_sec in -300i64..300,
        ) {
            let dt = chrono::DateTime::from_timestamp(server_sec, 0).unwrap();
            let hdr = dt.to_rfc2822();
            let local_ns = (server_sec + drift_sec) * 1_000_000_000;
            let offset = compute_http_date_offset_ns(&hdr, local_ns).expect("valid rfc2822");
            prop_assert_eq!(local_ns + offset, server_sec * 1_000_000_000 + HTTP_DATE_MIDPOINT_BIAS_NS);
        }
    }
}
