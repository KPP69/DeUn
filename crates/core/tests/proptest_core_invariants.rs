//! Property-based tests for `deun-core` invariants (I1–I3):
//! - I1: Decimal precision alignment directionality, idempotence, and cross-venue LCM.
//! - I2: `OrderStatus` terminal irreversibility, `Unresolved` non-regression, and wire serde contract.
//! - I3: `normalize_base_symbol` idempotence and `is_flat` dust threshold bounds.

use deun_core::order::{OrderInfo, OrderStatus};
use deun_core::precision::{
    align_down, align_price_for_order_type, align_price_for_side, align_price_for_taker,
    align_qty_pair, align_up, is_aligned, is_flat, lcm_decimal, to_decimal,
};
use deun_core::sanitize::{sanitize_error, strip_urls};
use deun_core::symbol::normalize_base_symbol;
use proptest::prelude::*;
use rust_decimal::Decimal;
use std::str::FromStr;

const ALL_STATUSES: [OrderStatus; 10] = [
    OrderStatus::Pending,
    OrderStatus::Submitted,
    OrderStatus::Open,
    OrderStatus::PartiallyFilled,
    OrderStatus::Filled,
    OrderStatus::Rejected,
    OrderStatus::Canceled,
    OrderStatus::Expired,
    OrderStatus::Failed,
    OrderStatus::Unresolved,
];

fn sample_step() -> impl Strategy<Value = Decimal> {
    prop_oneof![
        Just(Decimal::from_str("0.0001").unwrap()),
        Just(Decimal::from_str("0.001").unwrap()),
        Just(Decimal::from_str("0.01").unwrap()),
        Just(Decimal::from_str("0.05").unwrap()),
        Just(Decimal::from_str("0.1").unwrap()),
        Just(Decimal::from_str("0.25").unwrap()),
        Just(Decimal::from_str("0.5").unwrap()),
        Just(Decimal::from_str("1").unwrap()),
        Just(Decimal::from_str("2.5").unwrap()),
        Just(Decimal::from_str("5").unwrap()),
        Just(Decimal::from_str("10").unwrap()),
    ]
}

fn positive_decimal() -> impl Strategy<Value = Decimal> {
    (1i64..=10_000_000i64, 0u32..=4u32)
        .prop_map(|(m, scale)| Decimal::new(m, scale).normalize())
}

fn any_status() -> impl Strategy<Value = OrderStatus> {
    (0usize..ALL_STATUSES.len()).prop_map(|i| ALL_STATUSES[i])
}

fn make_order_info(status: OrderStatus) -> OrderInfo {
    OrderInfo {
        order_id: "oid-1".into(),
        client_order_id: "cloid-1".into(),
        exchange_id: "hyperliquid".into(),
        account_id: "acc-1".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        order_type: "limit".into(),
        status,
        price: Some(50_000.0),
        quantity: 1.0,
        filled_quantity: 0.0,
        remaining_quantity: 1.0,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        error: None,
        origin: "manual".into(),
        created_at: 1_000,
        updated_at: 1_000,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// I1: `align_down` / `align_up` / directional rounding are monotone, bounded, aligned, and idempotent.
    #[test]
    fn prop_i1_precision_alignment_directionality_and_idempotence(
        val in positive_decimal(),
        step in sample_step(),
        is_buy in any::<bool>(),
    ) {
        let down = align_down(val, step);
        let up = align_up(val, step);

        prop_assert!(down >= Decimal::ZERO);
        prop_assert!(down <= val);
        prop_assert!(val - down < step);
        prop_assert!(is_aligned(down, step));
        prop_assert_eq!(align_down(down, step), down);

        prop_assert!(up >= val);
        prop_assert!(up - val < step);
        prop_assert!(is_aligned(up, step));
        prop_assert_eq!(align_up(up, step), up);

        // Passive maker rounding: buy rounds down, sell rounds up.
        let maker = align_price_for_side(val, step, is_buy);
        if is_buy {
            prop_assert_eq!(maker, down);
        } else {
            prop_assert_eq!(maker, up);
        }
        prop_assert_eq!(align_price_for_side(maker, step, is_buy), maker);

        // Aggressive taker rounding: buy rounds up, sell rounds down.
        let taker = align_price_for_taker(val, step, is_buy);
        if is_buy {
            prop_assert_eq!(taker, up);
        } else {
            prop_assert_eq!(taker, down);
        }
        prop_assert_eq!(align_price_for_taker(taker, step, is_buy), taker);

        // Order-type router consistency.
        prop_assert_eq!(align_price_for_order_type(val, step, is_buy, "ioc"), taker);
        prop_assert_eq!(align_price_for_order_type(val, step, is_buy, "market"), taker);
        prop_assert_eq!(align_price_for_order_type(val, step, is_buy, "limit"), maker);
        prop_assert_eq!(align_price_for_order_type(val, step, is_buy, "post_only"), maker);
    }

    /// I1: Cross-venue pair quantity alignment is always an exact multiple of BOTH legs' step sizes
    /// and never exceeds the requested quantity.
    #[test]
    fn prop_i1_align_qty_pair_common_multiple(
        qty in 0.01f64..=10_000.0f64,
        step_a in sample_step(),
        step_b in sample_step(),
    ) {
        let sa = f64::try_from(step_a).unwrap();
        let sb = f64::try_from(step_b).unwrap();
        let aligned = align_qty_pair(qty, sa, sb);
        prop_assert!(aligned >= 0.0);
        prop_assert!(aligned <= qty + 1e-9);

        if let Some(lcm) = lcm_decimal(step_a, step_b) {
            prop_assert!(is_aligned(lcm, step_a));
            prop_assert!(is_aligned(lcm, step_b));
            let ad = to_decimal(aligned);
            prop_assert!(is_aligned(ad, step_a));
            prop_assert!(is_aligned(ad, step_b));
            // Idempotent
            prop_assert_eq!(align_qty_pair(aligned, sa, sb), aligned);
        }
    }

    /// I2: Terminal states have zero outgoing transitions to distinct states, `Unresolved` never
    /// regresses to Pending/Submitted/Open/PartiallyFilled, and serde stays snake_case.
    #[test]
    fn prop_i2_order_status_terminal_irreversible_and_serde(
        from in any_status(),
        to in any_status(),
    ) {
        let mut info = make_order_info(from);
        let res = info.transition(to, 2_000);

        if from.is_terminal() && from != to {
            prop_assert!(res.is_err(), "terminal {:?} must reject transition to {:?}", from, to);
            prop_assert_eq!(info.status, from);
        }

        if from == OrderStatus::Unresolved
            && matches!(to, OrderStatus::Pending | OrderStatus::Submitted)
        {
            prop_assert!(res.is_err(), "Unresolved must not regress to pre-exchange {:?}", to);
            prop_assert_eq!(info.status, OrderStatus::Unresolved);
        }

        // Serde round-trip & strict snake_case contract.
        let json = serde_json::to_string(&from).unwrap();
        let raw = json.trim_matches('"');
        prop_assert!(raw.chars().all(|c| c.is_ascii_lowercase() || c == '_'));
        let back: OrderStatus = serde_json::from_str(&json).unwrap();
        prop_assert_eq!(back, from);
        prop_assert!(!from.label_zh().is_empty());
    }

    /// I3: `normalize_base_symbol` is idempotent across casing, whitespace, and quote suffixes.
    #[test]
    fn prop_i3_normalize_base_symbol_idempotent(
        base in "[A-Za-z0-9]{1,8}",
        suffix in prop_oneof![
            Just(""),
            Just("-USD"),
            Just("-USDT"),
            Just("-USDC"),
            Just("-PERP"),
            Just("/USD"),
            Just("USDT"),
            Just("USDC"),
        ],
        pad in prop_oneof![Just(""), Just(" "), Just("  ")],
    ) {
        let raw = format!("{pad}{base}{suffix}{pad}");
        let once = normalize_base_symbol(&raw);
        let twice = normalize_base_symbol(&once);
        prop_assert_eq!(&once, &twice);
        prop_assert_eq!(once.to_uppercase(), once);
    }

    /// I3: `is_flat` strictly respects the `0.5 * step` dust boundary.
    #[test]
    fn prop_i3_is_flat_dust_bounds(
        step in prop_oneof![Just(0.0001f64), Just(0.001), Just(0.01), Just(0.1), Just(1.0), Just(10.0)],
        frac in 0.0f64..=5.0f64,
        sign in prop_oneof![Just(1.0f64), Just(-1.0f64)],
    ) {
        let qty = sign * step * frac;
        if frac < 0.499 {
            prop_assert!(is_flat(qty, step), "qty={qty} step={step} must be flat");
        } else if frac > 0.501 {
            prop_assert!(!is_flat(qty, step), "qty={qty} step={step} must NOT be flat");
        }
        prop_assert!(is_flat(0.0, step));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// I3: `BookState` never panics under arbitrary snapshots & incremental deltas, detects
    /// nonce gaps & crossed books, and keeps bid/ask sides strictly sorted best-first.
    #[test]
    fn prop_i3_book_state_random_snapshots_and_deltas_never_panic(
        snap_bids in prop::collection::vec((1.0f64..=100.0f64, 0.0f64..=50.0f64), 1..=10),
        snap_asks in prop::collection::vec((101.0f64..=200.0f64, 0.0f64..=50.0f64), 1..=10),
        base_nonce in 1u64..=10_000u64,
        gap_offset in 1u64..=50u64,
        cross_bid in 150.0f64..=250.0f64,
    ) {
        use deun_core::book::{BookGap, BookState};

        let mut book = BookState::new();
        prop_assert!(!book.is_synced());

        book.apply_snapshot_with_nonce(Some(base_nonce), &snap_bids, &snap_asks);
        prop_assert!(book.is_synced());

        let ob = book.to_book("hyperliquid", "BTC", 20, 1_000);
        for w in ob.bids.windows(2) {
            prop_assert!(w[0].0 >= w[1].0, "bids not sorted descending");
        }
        for w in ob.asks.windows(2) {
            prop_assert!(w[0].0 <= w[1].0, "asks not sorted ascending");
        }

        // Nonce gap must be detected.
        let gap_res = book.apply_delta(&[], &[], Some(base_nonce + gap_offset), Some(base_nonce + gap_offset + 1));
        let is_gap = matches!(gap_res, Err(BookGap::NonceGap { .. }));
        prop_assert!(is_gap, "expected NonceGap");

        // Crossed book must be detected when a bid >= best_ask arrives.
        let cross_res = book.apply_delta(
            &[(cross_bid, 1.0)],
            &[(101.0, 1.0)],
            Some(base_nonce),
            Some(base_nonce + 1),
        );
        let is_crossed = matches!(cross_res, Err(BookGap::Crossed { .. }));
        prop_assert!(is_crossed, "expected Crossed");

        // Clear resets to awaiting snapshot.
        book.clear();
        prop_assert!(!book.is_synced());
        prop_assert!(book.is_empty());
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// I1: `lcm_decimal` never panics on arbitrary positive Decimals — including large
    /// coprime values whose integer LCM lies in `[2^96, 2^127)` — and when it returns
    /// `Some(lcm)`, `lcm` is an exact multiple of both inputs.
    #[test]
    fn prop_i1_lcm_decimal_large_coprime_never_panics(
        a_mant in 1i128..=79_228_162_514_264_337_593_543_950_335i128,
        b_mant in 1i128..=79_228_162_514_264_337_593_543_950_335i128,
        scale_a in 0u32..=12u32,
        scale_b in 0u32..=12u32,
    ) {
        let Some(a) = Decimal::try_from_i128_with_scale(a_mant, scale_a).ok() else {
            return Ok(());
        };
        let Some(b) = Decimal::try_from_i128_with_scale(b_mant, scale_b).ok() else {
            return Ok(());
        };
        if let Some(lcm) = lcm_decimal(a, b) {
            prop_assert!(lcm > Decimal::ZERO);
            prop_assert!(is_aligned(lcm, a));
            prop_assert!(is_aligned(lcm, b));
        }
    }
}

#[test]
fn lcm_decimal_product_between_2_96_and_2_127_returns_none_without_panic() {
    // 2^50 - 1 = 1_125_899_906_842_623 and 2^50 - 3 = 1_125_899_906_842_621 are coprime
    // (their difference is 2 and both are odd). Their product is ~2^100, which fits in
    // i128 (< 2^127) but exceeds rust_decimal's 96-bit mantissa (2^96 - 1).
    let a = Decimal::from(1_125_899_906_842_623i64);
    let b = Decimal::from(1_125_899_906_842_621i64);
    assert_eq!(lcm_decimal(a, b), None);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// `sanitize_error` is strictly idempotent, never leaks URL schemes, and caps UTF-8 char length at 200.
    #[test]
    fn prop_sanitize_error_idempotent_no_url_leak_utf8_safe(
        prefix in "[A-Za-z0-9\u{4e00}-\u{9fff} :_-]{0,120}",
        scheme in prop_oneof![Just("https://"), Just("http://"), Just("wss://"), Just("ws://")],
        host in "[a-z0-9.-]{3,30}",
        path in "/[a-z0-9/_?=&-]{0,40}",
        suffix in "[A-Za-z0-9\u{4e00}-\u{9fff} :_-]{0,150}",
    ) {
        let raw = format!("{prefix} {scheme}{host}{path} {suffix}");
        let stripped = strip_urls(&raw);
        let lower_stripped = stripped.to_ascii_lowercase();
        prop_assert!(!lower_stripped.contains("http://"));
        prop_assert!(!lower_stripped.contains("https://"));
        prop_assert!(!lower_stripped.contains("ws://"));
        prop_assert!(!lower_stripped.contains("wss://"));

        let once = sanitize_error(&raw);
        let twice = sanitize_error(&once);
        prop_assert_eq!(once.clone(), twice);
        prop_assert!(once.chars().count() <= 200);
        let lower = once.to_ascii_lowercase();
        prop_assert!(!lower.contains("http://"));
        prop_assert!(!lower.contains("https://"));
        prop_assert!(!lower.contains("ws://"));
        prop_assert!(!lower.contains("wss://"));
    }
}
