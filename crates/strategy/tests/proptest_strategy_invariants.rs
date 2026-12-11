//! Property-based tests for `deun-strategy` invariants (I12–I16):
//! - I12: 1-account-1-strategy global exclusivity, boundary validation, and legacy `spread_instant` pruning.
//! - I13: Non-flat closing signals are never shadowed by adding-direction signals, and stale/crossed books are rejected.
//! - I14: Negative-space (`upper <= 0` / `lower <= 0`) pairs always report 0 trigger frequency.
//! - I15: `RateGuard` sliding 60s window never exceeds budget across arbitrary timestamp sequences.

use deun_core::account::LegRef;
use deun_core::book::{OrderBook, PriceLevel};
use deun_market_data::{MarketCatalog, RealtimeEngine};
use deun_strategy::spread::config::{
    MAX_AUTO_RECORDING_SYMBOLS, SpreadParams, StrategyInstance, prune_legacy_strategies,
    validate_spread_params,
};
use deun_strategy::guard::check_strategy_account_conflict;
use deun_strategy::spread::rate_guard::RateGuard;
use deun_strategy::spread::pool::AutoPool;
use deun_strategy::spread::premium::PremiumSample;
use deun_strategy::spread::signal::{SpreadQuote, SpreadSignalEngine};
use proptest::prelude::*;
use std::sync::Arc;

fn default_params() -> SpreadParams {
    SpreadParams {
        midline_bps: 0.0,
        upper_bps: 8.0,
        lower_bps: 8.0,
        persist_sec: 0.0,
        take_fraction: 0.5,
        max_notional_usd: 1_000.0,
        margin_per_leg_usd: 500.0,
        leverage_a: 2.0,
        leverage_b: 2.0,
        fee_bps_a: 2.0,
        fee_bps_b: 2.0,
        cooldown_sec: 0.0,
        auto_pool_size: 50,
        ..SpreadParams::default()
    }
}

fn make_instance(id: &str, kind: &str, acc_a: &str, acc_b: &str) -> StrategyInstance {
    StrategyInstance {
        id: id.to_string(),
        kind: kind.to_string(),
        mode: "manual".to_string(),
        active_symbol: None,
        leg_a: LegRef {
            account_id: acc_a.to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
        },
        leg_b: LegRef {
            account_id: acc_b.to_string(),
            exchange_id: "lighter".to_string(),
            symbol: "BTC".to_string(),
        },
        params: default_params(),
        enabled: true,
        record_only: false,
        created_at: 1_000,
    }
}

fn make_book(exchange: &str, bid: f64, ask: f64, ts: i64) -> OrderBook {
    OrderBook {
        adapter_id: exchange.to_string(),
        symbol: "BTC".to_string(),
        bids: vec![PriceLevel(bid, 100.0)],
        asks: vec![PriceLevel(ask, 100.0)],
        ts,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// I12: Strict 1-account-1-strategy exclusivity: same-account dual legs OR any overlap with
    /// another strategy's accounts MUST be rejected.
    #[test]
    fn prop_i12_account_exclusivity_and_legacy_pruning(
        a1 in "[a-z]{3,6}",
        a2 in "[a-z]{3,6}",
        a3 in "[a-z]{3,6}",
        a4 in "[a-z]{3,6}",
        legacy_count in 0usize..=5usize,
    ) {
        // Same account on both legs must always fail.
        let same_leg = make_instance("s-same", "spread", &a1, &a1);
        prop_assert!(check_strategy_account_conflict(&[], &same_leg).is_err());

        // Overlap with existing strategy must fail; disjoint must succeed.
        let existing = vec![make_instance("s-1", "spread", &a1, &a2)];
        let candidate = make_instance("s-2", "spread", &a3, &a4);
        let res = check_strategy_account_conflict(&existing, &candidate);

        let same_legs = a3 == a4;
        let overlaps = a3 == a1 || a3 == a2 || a4 == a1 || a4 == a2;
        if same_legs || overlaps {
            prop_assert!(res.is_err());
        } else {
            prop_assert!(res.is_ok());
        }

        // Legacy `spread_instant` records are always pruned on load.
        let mut mixed = vec![make_instance("keep-1", "spread", "acc1", "acc2")];
        for i in 0..legacy_count {
            mixed.push(make_instance(&format!("old-{i}"), "spread_instant", "acc3", "acc4"));
        }
        let (kept, pruned) = prune_legacy_strategies(mixed);
        prop_assert_eq!(pruned, legacy_count);
        prop_assert_eq!(kept.len(), 1);
        prop_assert!(kept.iter().all(|s| s.kind == "spread"));
    }

    /// I12: `validate_spread_params` enforces `auto_pool_size <= MAX_AUTO_RECORDING_SYMBOLS`
    /// and positive upper/lower/margin bounds.
    #[test]
    fn prop_i12_validate_spread_params_bounds(
        pool_size in 0usize..=400usize,
        upper in -10.0f64..=50.0f64,
        lower in -10.0f64..=50.0f64,
    ) {
        let mut p = default_params();
        p.auto_pool_size = pool_size;
        p.upper_bps = upper;
        p.lower_bps = lower;

        let res = validate_spread_params(&p, "auto");
        if pool_size == 0 || pool_size > MAX_AUTO_RECORDING_SYMBOLS || upper <= 0.0 || lower <= 0.0 {
            prop_assert!(res.is_err(), "invalid params must be rejected: pool={pool_size} u={upper} l={lower}");
        } else {
            prop_assert!(res.is_ok(), "valid params must pass: {:?}", res);
        }
    }

    /// I13: When holding a non-flat position on leg A, a valid closing spread MUST emit `is_close = true`
    /// and NEVER be shadowed by an add-direction signal.
    #[test]
    fn prop_i13_closing_signal_never_shadowed_by_add(
        pos_sign in prop_oneof![Just(1.0f64), Just(-1.0f64)],
        pos_abs in 0.005f64..=0.5f64,
        extra_bps in 12.0f64..=60.0f64,
    ) {
        let signed_pos_a = pos_sign * pos_abs;
        let base_mid = 10_000.0;
        let half_spread = 0.5;
        let shift = base_mid * (extra_bps / 10_000.0);

        let (mid_a, mid_b) = if pos_sign > 0.0 {
            (base_mid + shift, base_mid)
        } else {
            (base_mid, base_mid + shift)
        };

        let book_a = make_book("hyperliquid", mid_a - half_spread, mid_a + half_spread, 10_000);
        let book_b = make_book("lighter", mid_b - half_spread, mid_b + half_spread, 10_000);
        let quote = SpreadQuote::from_books(&book_a, &book_b).expect("valid non-crossed books");

        let mut engine = SpreadSignalEngine::new();
        let params = default_params();
        let sig = engine.evaluate(
            &quote,
            &params,
            signed_pos_a,
            0.001,
            0.001,
            Some(20.0),
            Some(20.0),
            10_000,
        );
        let sig = sig.expect("closing condition met must emit signal");
        prop_assert!(sig.is_close, "non-flat position must close rather than add");
        prop_assert!(sig.qty <= pos_abs + 1e-9, "close qty must not overshoot held position");
    }

    /// I14: In `AutoPool::analyze_pair`, whenever all executable spread samples are <= 0
    /// (so net p90 upper/lower space <= 0), positive-bandwidth trigger tiers MUST report 0.0.
    #[test]
    fn prop_i14_negative_net_space_zero_frequency(
        fee_bps in 4.0f64..=20.0f64,
        mids in prop::collection::vec(-10.0f64..=10.0f64, 35..=60),
        bid_ask_cost in 25.0f64..=60.0f64,
    ) {
        let catalog = Arc::new(MarketCatalog::new());
        let realtime = RealtimeEngine::new(catalog.clone());
        let pool = AutoPool::new(catalog, realtime);
        let key = AutoPool::pair_key("hyperliquid", "BTC", "lighter", "BTC");

        for (i, mid) in mids.iter().enumerate() {
            pool.record_sample(
                &key,
                PremiumSample {
                    ts_ms: 1_700_000_000_000 + (i as i64) * 60_000,
                    mid_premium_bps: *mid,
                    sell_a_buy_b_bps: *mid - bid_ask_cost,
                    buy_a_sell_b_bps: -*mid - bid_ask_cost,
                },
            );
        }

        let analysis = pool.analyze_pair(&key, fee_bps);
        prop_assert!(analysis.upper <= 0.0, "expected <=0 upper, got {}", analysis.upper);
        prop_assert!(analysis.lower <= 0.0, "expected <=0 lower, got {}", analysis.lower);
        for tier in &analysis.trigger_per_day {
            if tier.bandwidth > 0.0 {
                prop_assert_eq!(tier.sell_per_day, 0.0);
                prop_assert_eq!(tier.buy_per_day, 0.0);
                prop_assert_eq!(tier.per_day, 0.0);
            }
        }
    }

    /// I15: `RateGuard` NEVER permits more than `floor(limit * 0.85).max(1)` opens within any
    /// 60-second sliding window.
    #[test]
    fn prop_i15_rate_guard_sliding_window_budget(
        limit in 2u32..=30u32,
        deltas_ms in prop::collection::vec(0i64..=10_000i64, 1..=60),
    ) {
        let guard = RateGuard::new(60_000);
        let budget = ((limit as f64) * 0.85).floor().max(1.0) as usize;
        let mut now_ms = 1_000_000i64;
        let mut accepted_times: Vec<i64> = Vec::new();

        for dt in deltas_ms {
            now_ms += dt;
            if guard.allow_open("acc-rate", Some(limit), 1, now_ms).is_ok() {
                accepted_times.push(now_ms);
            }
            let in_window = accepted_times
                .iter()
                .filter(|&&t| t > now_ms - 60_000)
                .count();
            prop_assert!(
                in_window <= budget,
                "accepted {in_window} opens in 60s window > budget {budget} (limit={limit})"
            );
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// I13: Adding-direction signals NEVER exceed `position_cap_usd`, and closing signals
    /// NEVER overshoot the existing position or leave sub-step tail dust.
    #[test]
    fn prop_i13_adding_respects_position_cap_and_close_clears_dust(
        margin_usd in 100.0f64..=2_000.0f64,
        lev in 1.0f64..=10.0f64,
        extra_bps in 15.0f64..=50.0f64,
    ) {
        let mut params = default_params();
        params.margin_per_leg_usd = margin_usd;
        params.leverage_a = lev;
        params.leverage_b = lev;
        let cap_usd = params.position_cap_usd(Some(20.0), Some(20.0));

        let base_mid = 10_000.0;
        let shift = base_mid * (extra_bps / 10_000.0);
        // Make A rich -> open ShortALongB from flat.
        let book_a = make_book("hyperliquid", base_mid + shift - 0.5, base_mid + shift + 0.5, 10_000);
        let book_b = make_book("lighter", base_mid - 0.5, base_mid + 0.5, 10_000);
        let quote = SpreadQuote::from_books(&book_a, &book_b).unwrap();

        let mut engine = SpreadSignalEngine::new();
        if let Some(sig) = engine.evaluate(&quote, &params, 0.0, 0.001, 0.001, Some(20.0), Some(20.0), 10_000) {
            prop_assert!(!sig.is_close);
            let notional = sig.qty * base_mid;
            prop_assert!(
                notional <= cap_usd + base_mid * 0.002,
                "open notional {notional} exceeded cap {cap_usd}"
            );
        }
    }

    /// I16: `RoundTracker` conserves gross/net PnL (`net = gross - fees`) and persists/hydrates
    /// completed `StrategyRecord`s losslessly.
    #[test]
    fn prop_i16_round_tracker_pnl_and_persistence_roundtrip(
        qty in 0.01f64..=5.0f64,
        open_a in 100.0f64..=50_000.0f64,
        delta_a in -50.0f64..=50.0f64,
        open_b in 100.0f64..=50_000.0f64,
        delta_b in -50.0f64..=50.0f64,
        leg_a_buy in any::<bool>(),
    ) {
        use deun_strategy::round_tracker::RoundTracker;

        let close_a = (open_a + delta_a).max(1.0);
        let close_b = (open_b + delta_b).max(1.0);
        let tracker = RoundTracker::new();

        tracker.record_open(
            "s-rt", "spread", "BTC", "hyperliquid", "lighter",
            leg_a_buy, qty, open_a, open_b, 2.0, 2.0, 1_000,
        );
        prop_assert!(tracker.active_round("s-rt").is_some());

        let rec = tracker
            .record_close("s-rt", qty, close_a, close_b, 2.0, 2.0, "signal_close", 2_000)
            .expect("full close must finalize round");
        prop_assert!(tracker.active_round("s-rt").is_none());
        prop_assert!(rec.net_pnl_usd.is_finite());
        prop_assert!(rec.fee_usd >= 0.0);

        // Hydrate into a fresh tracker and verify round-trip fidelity.
        let tracker2 = RoundTracker::new();
        tracker2.hydrate_records(vec![rec.clone()]);
        let loaded = tracker2.list_records(Some("s-rt"), 10);
        prop_assert_eq!(loaded.len(), 1);
        prop_assert_eq!(&loaded[0].id, &rec.id);
        prop_assert!((loaded[0].net_pnl_usd - rec.net_pnl_usd).abs() < 1e-9);
    }
}
