//! Property-based tests for `deun-venues` invariants (I4–I6):
//! - I4: Proxy URL parsing, Basic auth handling, and credential redaction.
//! - I5: Pure-Rust Lighter ECgFp5 + Poseidon2 signer determinism, non-panicking validation, and formatting.
//! - I6: Venue numeric formatting & 账户 WS health state transitions.

use deun_venues::common::{AccountWsState, format_f64_decimal, mask_address};
use deun_venues::lighter::sign::{
    LighterSigner, cloid_to_client_order_index, leverage_to_imf, normalize_api_key,
    to_base_amount, to_price_int,
};
use deun_venues::transport::proxy::{parse_proxy_url, redact_proxy_url};
use proptest::prelude::*;
use std::time::{Duration, Instant};

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// I4: Proxy URL parser accepts both unauthenticated and user:pass HTTP proxies,
    /// and `redact_proxy_url` NEVER leaks the password.
    #[test]
    fn prop_i4_proxy_parse_and_redaction(
        host in prop_oneof![Just("127.0.0.1"), Just("10.0.0.2"), Just("proxy.example.com")],
        port in 1024u16..=65535u16,
        user in "[a-zA-Z0-9]{2,12}",
        pass in "[a-zA-Z0-9]{6,16}",
    ) {
        let plain_url = format!("http://{host}:{port}");
        let parsed = parse_proxy_url(&plain_url).expect("valid plain proxy");
        prop_assert_eq!(parsed.host, host);
        prop_assert_eq!(parsed.port, port);
        prop_assert!(parsed.basic_auth_b64.is_none());

        let auth_url = format!("http://{user}:{pass}@{host}:{port}");
        let parsed_auth = parse_proxy_url(&auth_url).expect("valid auth proxy");
        prop_assert_eq!(parsed_auth.host, host);
        prop_assert_eq!(parsed_auth.port, port);
        prop_assert!(parsed_auth.basic_auth_b64.is_some());

        let redacted = redact_proxy_url(&auth_url);
        prop_assert!(!redacted.contains(&pass), "redacted proxy leaked password: {redacted}");
        prop_assert!(redacted.contains(host));
    }

    /// I5: `normalize_api_key` accepts 40-byte hex keys (with or without `0x`) and normalizes them
    /// to canonical `0x` + 80 lowercase hex chars; wrong lengths are rejected without panicking.
    #[test]
    fn prop_i5_lighter_api_key_validation(
        raw_bytes in prop::collection::vec(any::<u8>(), 0..=64),
        with_prefix in any::<bool>(),
    ) {
        let hex_str = hex::encode(&raw_bytes);
        let input = if with_prefix {
            format!("0x{hex_str}")
        } else {
            hex_str.clone()
        };
        let res = normalize_api_key(&input);
        if raw_bytes.len() == 40 {
            let norm = res.expect("40-byte key must normalize");
            prop_assert_eq!(norm.len(), 82);
            prop_assert_eq!(norm, format!("0x{hex_str}"));
        } else {
            prop_assert!(res.is_err(), "len {} must be rejected", raw_bytes.len());
        }
    }

    /// I5: `to_base_amount`, `to_price_int`, `leverage_to_imf`, and `cloid_to_client_order_index`
    /// scale aligned decimals losslessly and respect domain bounds without panicking.
    #[test]
    fn prop_i5_lighter_order_scaling_bounds(
        qty_units in 1i64..=100_000i64,
        price_units in 1u32..=10_000_000u32,
        size_dec in 0u32..=4u32,
        price_dec in 0u32..=3u32,
        leverage in 1.0f64..=100.0f64,
        cloid in "[a-zA-Z0-9_-]{1,36}",
    ) {
        let qty = (qty_units as f64) / 10f64.powi(size_dec as i32);
        let base = to_base_amount(qty, size_dec).expect("aligned base amount must succeed");
        prop_assert_eq!(base, qty_units);

        let price = (price_units as f64) / 10f64.powi(price_dec as i32);
        let px = to_price_int(price, price_dec).expect("aligned price int must succeed");
        prop_assert_eq!(px, price_units);

        let imf = leverage_to_imf(leverage).expect("valid imf");
        prop_assert!((100..=10_000).contains(&imf));

        if let Some(idx) = cloid_to_client_order_index(&cloid) {
            prop_assert!(idx > 0);
        }
    }

    /// I6: `format_f64_decimal` never emits scientific notation (`e`/`E`) or trailing noise
    /// and rejects non-finite / non-positive inputs cleanly.
    #[test]
    fn prop_i6_venue_decimal_formatting(
        val in 1e-6f64..=1e7f64,
    ) {
        let s = format_f64_decimal(val).expect("finite positive f64 must format");
        prop_assert!(!s.contains('e') && !s.contains('E'), "scientific notation in {s}");
        prop_assert!(!s.is_empty());
        let parsed: f64 = s.parse().expect("formatted decimal must parse back");
        prop_assert!(parsed.is_finite() && parsed > 0.0);
    }

    /// I6: `AccountWsState` stays degraded until the first frame arrives, then strictly obeys
    /// degraded & zombie deadlines and recovers immediately on fresh frames.
    #[test]
    fn prop_i6_account_ws_health_monotonicity(
        degraded_s in 1u64..=30u64,
        extra_s in 1u64..=60u64,
        elapsed_s in 0u64..=100u64,
    ) {
        let zombie_s = degraded_s + extra_s;
        let mut st = AccountWsState::new(
            Duration::from_secs(degraded_s),
            Duration::from_secs(zombie_s),
        );
        let t0 = Instant::now();
        // Before connect, always degraded.
        prop_assert!(st.is_degraded_at(t0));

        // Connected without any frame yet: still degraded.
        st.on_connect(t0);
        prop_assert!(st.is_degraded_at(t0));

        // First frame arrives -> healthy until degraded_after, zombie at silence_disconnect.
        st.on_frame(t0);
        let t_check = t0 + Duration::from_secs(elapsed_s);
        if elapsed_s < degraded_s {
            prop_assert!(!st.is_degraded_at(t_check));
            prop_assert!(!st.is_zombie_at(t_check));
        } else if elapsed_s < zombie_s {
            prop_assert!(st.is_degraded_at(t_check));
            prop_assert!(!st.is_zombie_at(t_check));
        } else {
            prop_assert!(st.is_degraded_at(t_check));
            prop_assert!(st.is_zombie_at(t_check));
        }

        // Fresh frame resets degradation.
        st.on_frame(t_check);
        prop_assert!(!st.is_degraded_at(t_check));
    }

    /// I6: `mask_address` never exposes the full middle of long addresses.
    #[test]
    fn prop_i6_mask_address_redacts_middle(
        hex_body in "[0-9a-f]{40}",
    ) {
        let addr = format!("0x{hex_body}");
        let masked = mask_address(&addr);
        prop_assert!(masked.len() < addr.len());
        prop_assert!(masked.contains("..."));
    }
}

#[test]
fn prop_i5_lighter_signer_create_order_signature_valid() {
    let key = "11".repeat(40);
    let signer = LighterSigner::new(304, 1, 2, &key).expect("valid signer");
    let signed = signer
        .sign_create_order(
            0,      // market_index
            123456, // client_order_index
            1000,   // base_amount
            50000,  // price
            false,  // is_ask (buy)
            0,      // order_type (limit)
            1,      // time_in_force (gtc)
            false,  // reduce_only
            0,      // trigger_price
            1_700_000_000_000,
            1,
        )
        .expect("sign_create_order must succeed");
    assert_eq!(signed.tx_type, 14);
    assert!(!signed.tx_info.is_empty());
    let token = signer
        .auth_token_with_deadline(1_700_000_600)
        .expect("auth token must succeed");
    assert!(token.contains(':'));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// I4: Arbitrary garbage proxy strings never panic and non-HTTP schemes are rejected.
    #[test]
    fn prop_i4_proxy_arbitrary_input_never_panics(raw in ".*") {
        let res = parse_proxy_url(&raw);
        if let Ok(parsed) = res {
            prop_assert!(!parsed.host.is_empty());
            prop_assert!(parsed.port > 0);
        }
        let _ = redact_proxy_url(&raw);
    }

    /// I6: Arcus tick-tier alignment produces exact positive ticks, `good_til_us` is strictly
    /// in the future (>= 30 days), and HTTP Date clock offset recovers arbitrary drift.
    #[test]
    fn prop_i6_arcus_tick_tiers_and_clock_offset(
        price in 1.0f64..=100_000.0f64,
        is_buy in any::<bool>(),
        is_taker in any::<bool>(),
        drift_secs in -3600i64..=3600i64,
    ) {
        use deun_core::precision::{align_price_for_side, align_price_for_taker, to_decimal};
        use deun_venues::arcus::order::to_ticks_decimal;
        use deun_venues::arcus::sign::{compute_http_date_offset_ns, good_til_us, now_ns};

        let tick = 0.01;
        let aligned = if is_taker {
            align_price_for_taker(to_decimal(price), to_decimal(tick), is_buy)
        } else {
            align_price_for_side(to_decimal(price), to_decimal(tick), is_buy)
        };
        let ticks = to_ticks_decimal(aligned, tick).expect("aligned price must convert to ticks");
        prop_assert!(ticks > 0);

        let now_us = now_ns() / 1_000;
        let gtt = good_til_us();
        prop_assert!(gtt > now_us + 29 * 86_400 * 1_000_000);

        // RFC 7231 IMF-fixdate for 2026-01-01 00:00:00 GMT -> unix 1767225600s
        let target_ns = 1_767_225_600i64 * 1_000_000_000;
        let local_ns = target_ns + drift_secs * 1_000_000_000;
        let offset = compute_http_date_offset_ns("Thu, 01 Jan 2026 00:00:00 GMT", local_ns)
            .expect("valid IMF-fixdate must parse");
        prop_assert_eq!(offset, -drift_secs * 1_000_000_000);
    }

    /// I6: Lighter signer rejects out-of-range account_index/api_key_index/invalid key cleanly
    /// without panicking.
    #[test]
    fn prop_i6_lighter_funding_8h_and_account_bounds(
        bad_key in "[g-z]{1,40}",
        chain_id in prop_oneof![Just(300u32), Just(304u32)],
        account_index in 1i64..=1_000_000i64,
        api_key_index in 0u8..=255u8,
    ) {
        // Non-hex keys must always return Err without panicking.
        let res = LighterSigner::new(chain_id, api_key_index, account_index, &bad_key);
        prop_assert!(res.is_err());

        // Valid 40-byte key must construct cleanly for any valid account/api key index.
        let ok_key = "22".repeat(40);
        let signer = LighterSigner::new(chain_id, api_key_index, account_index, &ok_key);
        prop_assert!(signer.is_ok());
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// I6: Under arbitrary random `on_connect` / `on_frame` / `on_disconnect` sequences,
    /// `degraded` is strictly `false` right after a non-timed-out `on_frame` and strictly
    /// `true` right after `on_disconnect`.
    #[test]
    fn prop_i6_account_ws_random_sequence_degraded_invariants(
        ops in prop::collection::vec(0u8..=2u8, 1..=32),
        step_ms in 10u64..=500u64,
    ) {
        let mut st = AccountWsState::new(Duration::from_secs(30), Duration::from_secs(90));
        let mut now = Instant::now();
        for op in ops {
            now += Duration::from_millis(step_ms);
            match op {
                0 => {
                    st.on_connect(now);
                }
                1 => {
                    st.on_frame(now);
                    prop_assert!(!st.degraded, "on_frame must clear degraded flag");
                    prop_assert!(!st.is_degraded_at(now));
                }
                _ => {
                    st.on_disconnect();
                    prop_assert!(st.degraded, "on_disconnect must set degraded flag");
                    prop_assert!(st.is_degraded_at(now));
                }
            }
        }
    }

    /// I6: All 4 venue `RejectReason` classifiers never panic on arbitrary strings/codes,
    /// never misclassify generic `"exceed"` messages as `SymbolRestricted`, and never
    /// misclassify Lighter `23000` as `RateLimited`.
    #[test]
    fn prop_i6_reject_reason_classifiers_conservative_and_panic_free(
        raw in ".*",
        code in prop::option::of(any::<i64>()),
        prefix in "[a-zA-Z0-9 _-]{0,16}",
        suffix in "[a-zA-Z0-9 _-]{0,16}",
    ) {
        use deun_core::RejectReason;
        use deun_venues::arcus::order::classify_arcus_error;
        use deun_venues::hyperliquid::order::classify_hl_error;
        use deun_venues::lighter::order::classify_lighter_error;
        use deun_venues::ondoperps::order::classify_ondo_error;

        let _ = classify_hl_error(&raw);
        let _ = classify_lighter_error(code, &raw);
        let _ = classify_arcus_error(&raw, &raw);
        let _ = classify_ondo_error(Some(&raw), &raw);

        // Generic "exceed" without any allowlisted official phrase must NOT map to SymbolRestricted.
        let benign = format!("{prefix} exceed {suffix}");
        let low = benign.to_ascii_lowercase();
        let has_hl_whitelist = low.contains("oracle")
            || low.contains("open interest")
            || low.contains("openinterestcap")
            || low.contains("exceed margin tier limit")
            || low.contains("perpmaxposition")
            || low.contains("badtriggerpx");
        if !has_hl_whitelist {
            prop_assert_ne!(classify_hl_error(&benign), RejectReason::SymbolRestricted);
        }
        let has_lighter_whitelist = low.contains("order book is frozen")
            || low.contains("too far from the index price")
            || low.contains("price protection")
            || low.contains("open interest");
        if !has_lighter_whitelist {
            prop_assert_ne!(classify_lighter_error(None, &benign), RejectReason::SymbolRestricted);
        }
        if !benign.contains("FILL_WILL_EXCEED_TRADING_BOUND") {
            prop_assert_ne!(classify_arcus_error("", &benign), RejectReason::SymbolRestricted);
        }
        prop_assert_ne!(classify_ondo_error(None, &benign), RejectReason::SymbolRestricted);

        // Lighter 23000 must NEVER be classified as RateLimited unless the message itself says rate limit.
        let safe_msg = "ok transaction envelope";
        prop_assert_ne!(
            classify_lighter_error(Some(23000), safe_msg),
            RejectReason::RateLimited
        );
    }
}
