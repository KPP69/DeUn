//! Property-based tests for `deun-strategy` invariants (I12–I18):
//! - I12: 1-account-1-strategy global exclusivity, boundary validation, and unsupported-kind pruning.
//! - I13: Non-flat closing signals are never shadowed by adding-direction signals, 50% TP close,
//!   and adding never exceeds `position_cap_usd`.
//! - I14: Net-of-fee P50/P90 calibration rounding & floor, and negative-space 0 trigger frequency.
//! - I15: `RateGuard` sliding 60s window never exceeds budget across arbitrary timestamp sequences.
//! - I16: Marginal-profit `crossable_base` never consumes unprofitable levels.
//! - I17: `normalized_inventory_ramp` is bounded in `[0, scale]` and monotonic in utilization.
//! - I18: `plan_close_qty_anti_dust` aligns partial closes strictly to `lcm(step_a, step_b)`
//!   and returns exact `(pos_a_abs, pos_b_abs)` on full close.

use deun_core::account::LegRef;
use deun_core::book::{OrderBook, PriceLevel};
use deun_core::precision::{lcm_decimal, to_decimal};
use deun_market_data::{CommonSymbolRank, MarketCatalog, RealtimeEngine};
use deun_strategy::guard::check_strategy_account_conflict;
use deun_strategy::spread::config::{
    MAX_AUTO_RECORDING_SYMBOLS, SpreadParams, StrategyInstance, prune_legacy_strategies,
    validate_spread_params,
};
use deun_strategy::spread::pool::AutoPool;
use deun_strategy::spread::premium::PremiumSample;
use deun_strategy::spread::rate_guard::RateGuard;
use deun_strategy::spread::signal::{
    ClosePlan, SpreadDirection, SpreadSignalEngine, crossable_base, normalized_inventory_ramp,
    plan_close_qty_anti_dust,
};
use proptest::prelude::*;
use rust_decimal::Decimal;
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
        let same_leg = make_instance("s-same", "spread", &a1, &a1);
        prop_assert!(check_strategy_account_conflict(&[], &same_leg).is_err());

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

        let mut mixed = vec![make_instance("keep-1", "spread", "acc1", "acc2")];
        for i in 0..legacy_count {
            mixed.push(make_instance(&format!("old-{i}"), "legacy_unsupported", "acc3", "acc4"));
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

    /// I13: When holding a hedged dual-leg position, a valid closing spread MUST emit
    /// `is_close = true` and NEVER be shadowed by an add-direction signal.
    #[test]
    fn prop_i13_closing_signal_never_shadowed_by_add(
        pos_sign in prop_oneof![Just(1.0f64), Just(-1.0f64)],
        pos_abs in 0.005f64..=0.5f64,
        extra_bps in 12.0f64..=60.0f64,
    ) {
        let signed_pos_a = pos_sign * pos_abs;
        let signed_pos_b = -signed_pos_a;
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

        let mut engine = SpreadSignalEngine::new();
        let params = default_params();
        let sig = engine.evaluate_with_books(
            &book_a,
            &book_b,
            &params,
            signed_pos_a,
            signed_pos_b,
            0.001,
            0.001,
            10.0,
            10.0,
            Some(20.0),
            Some(20.0),
            10_000,
        );
        let sig = sig.expect("closing condition met must emit signal");
        prop_assert!(sig.is_close, "non-flat position must close rather than add");
        prop_assert!(sig.qty <= pos_abs + 1e-9, "close qty must not overshoot held position");
    }

    /// I14: Net-of-fee calibration: `midline` rounded to 0.1 bps, `upper`/`lower` rounded
    /// to 0.5 bps with `>= 1.0` floor when non-empty; negative-space samples still yield
    /// 0 trigger frequency for all positive bandwidth tiers.
    #[test]
    fn prop_i14_net_of_fee_calibration_and_negative_space_zero_frequency(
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
        // Net-of-fee calibration floors at 1.0 when non-empty, rounded to 0.5 bps.
        prop_assert!(analysis.upper >= 1.0, "expected >= 1.0 upper floor, got {}", analysis.upper);
        prop_assert!(analysis.lower >= 1.0, "expected >= 1.0 lower floor, got {}", analysis.lower);
        prop_assert!(((analysis.upper * 2.0).round() - analysis.upper * 2.0).abs() < 1e-9);
        prop_assert!(((analysis.lower * 2.0).round() - analysis.lower * 2.0).abs() < 1e-9);
        prop_assert!(((analysis.midline * 10.0).round() - analysis.midline * 10.0).abs() < 1e-9);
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

    /// I16: `crossable_base` NEVER consumes any level pair whose marginal net spread is
    /// below `net_threshold_bps`.
    #[test]
    fn prop_i16_crossable_base_marginal_profit_invariant(
        fee_bps in 0.0f64..=10.0f64,
        threshold_bps in 2.0f64..=20.0f64,
        top_edge_bps in 25.0f64..=50.0f64,
        deep_penalty_bps in 5.0f64..=40.0f64,
    ) {
        let mid = 10_000.0;
        let buy_l1 = mid;
        let sell_l1 = mid * (1.0 + (top_edge_bps + fee_bps) / 10_000.0);
        let sell_l2 = mid * (1.0 + (threshold_bps - deep_penalty_bps + fee_bps) / 10_000.0);
        let bids = vec![PriceLevel(sell_l1, 1.5), PriceLevel(sell_l2, 10.0)];
        let asks = vec![PriceLevel(buy_l1, 20.0)];

        let res = crossable_base(&bids, &asks, mid, fee_bps, threshold_bps, 10.0)
            .expect("top level is profitable");
        prop_assert!((res.fillable_qty - 1.5).abs() < 1e-9, "must stop before unprofitable L2");
        let worst_marginal = ((res.worst_sell - res.worst_buy) / mid) * 10_000.0 - fee_bps;
        prop_assert!(worst_marginal + 1e-9 >= threshold_bps);
    }

    /// I17: `normalized_inventory_ramp` is bounded in `[0, scale_bps]` and monotonically
    /// non-decreasing with position utilization.
    #[test]
    fn prop_i17_normalized_ramp_bounds_and_monotonicity(
        u1 in 0.0f64..=1.0f64,
        u2 in 0.0f64..=1.0f64,
        floor in -0.5f64..=1.5f64,
        scale in 0.0f64..=30.0f64,
    ) {
        let (lo, hi) = if u1 <= u2 { (u1, u2) } else { (u2, u1) };
        let cap = 10_000.0;
        let mid = 100.0;
        let r_lo = normalized_inventory_ramp(
            lo * cap / mid,
            -lo * cap / mid,
            SpreadDirection::LongAShortB,
            mid,
            cap,
            floor,
            scale,
        );
        let r_hi = normalized_inventory_ramp(
            hi * cap / mid,
            -hi * cap / mid,
            SpreadDirection::LongAShortB,
            mid,
            cap,
            floor,
            scale,
        );
        prop_assert!(r_lo >= -1e-12 && r_lo <= scale + 1e-9);
        prop_assert!(r_hi >= -1e-12 && r_hi <= scale + 1e-9);
        prop_assert!(r_hi + 1e-12 >= r_lo);
    }

    /// I18: `plan_close_qty_anti_dust` aligns partial closes strictly to `lcm(step_a, step_b)`
    /// and returns exact `(pos_a_abs, pos_b_abs)` on full close.
    #[test]
    fn prop_i18_anti_dust_close_plan_lcm_and_exact_full(
        desired in 0.1f64..=5.0f64,
        base_pos in 1.0f64..=6.0f64,
        dust in 0.0f64..=0.03f64,
    ) {
        let step_a = 0.02;
        let step_b = 0.05;
        let lcm = lcm_decimal(to_decimal(step_a), to_decimal(step_b)).unwrap();
        let pos_a = base_pos + dust;
        let pos_b = base_pos;

        if let Some(plan) = plan_close_qty_anti_dust(
            desired, pos_a, pos_b, step_a, step_b, 100.0, 10.0, 10.0,
        ) {
            match plan {
                ClosePlan::Partial(q) => {
                    let rem = to_decimal(q) % lcm;
                    prop_assert_eq!(rem, Decimal::ZERO, "partial close must be strict LCM multiple");
                    prop_assert!(q <= pos_a.min(pos_b) + 1e-9);
                }
                ClosePlan::Full { qty_a, qty_b } => {
                    prop_assert!((qty_a - pos_a).abs() < 1e-12);
                    prop_assert!((qty_b - pos_b).abs() < 1e-12);
                }
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(96))]

    /// I13: Adding-direction signals NEVER exceed `position_cap_usd`.
    #[test]
    fn prop_i13_adding_respects_position_cap(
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
        let book_a = make_book("hyperliquid", base_mid + shift - 0.5, base_mid + shift + 0.5, 20_000);
        let book_b = make_book("lighter", base_mid - 0.5, base_mid + 0.5, 20_000);

        let mut engine = SpreadSignalEngine::new();
        if let Some(sig) = engine.evaluate_with_books(
            &book_a,
            &book_b,
            &params,
            0.0,
            0.0,
            0.001,
            0.001,
            10.0,
            10.0,
            Some(20.0),
            Some(20.0),
            20_000,
        ) {
            prop_assert!(!sig.is_close);
            let order_notional = sig.qty * base_mid;
            prop_assert!(
                order_notional <= cap_usd * 1.02 + 1.0,
                "order notional {order_notional} exceeded cap {cap_usd}"
            );
        }
    }
}

/// Full-pool rank-then-match invariant: `is_top_hit` always marks the highest-ranked
/// qualified symbol even when a higher-ranked symbol fails the min_upper/min_lower gate.
#[test]
fn full_pool_rank_then_match_picks_first_qualified_after_global_ranking() {
    let catalog = Arc::new(MarketCatalog::new());
    let realtime = RealtimeEngine::new(catalog.clone());
    let pool = AutoPool::new(catalog, realtime);

    let candidates = vec![
        CommonSymbolRank {
            base_symbol: "AAA".into(),
            symbol_a: "AAA".into(),
            symbol_b: "AAA".into(),
            price_a: Some(100.0),
            price_b: Some(100.0),
            spread_bps: 10.0,
            volume_24h_usd: 1_000_000.0,
            max_leverage_a: Some(20),
            max_leverage_b: Some(20),
            max_leverage: Some(20),
        },
        CommonSymbolRank {
            base_symbol: "BBB".into(),
            symbol_a: "BBB".into(),
            symbol_b: "BBB".into(),
            price_a: Some(100.0),
            price_b: Some(100.0),
            spread_bps: 10.0,
            volume_24h_usd: 1_000_000.0,
            max_leverage_a: Some(20),
            max_leverage_b: Some(20),
            max_leverage: Some(20),
        },
    ];

    let pk_a = AutoPool::pair_key("ex-a", "AAA", "ex-b", "AAA");
    let pk_b = AutoPool::pair_key("ex-a", "BBB", "ex-b", "BBB");
    let t0 = 1_700_000_000_000i64;
    for m in 0..35i64 {
        // AAA: asymmetric (sell 30 bps, buy 2 bps) -> high rt_room but fails min_lower = 5.0
        pool.record_sample(
            &pk_a,
            PremiumSample {
                ts_ms: t0 + m * 60_000,
                mid_premium_bps: 0.0,
                sell_a_buy_b_bps: 34.0,
                buy_a_sell_b_bps: 6.0,
            },
        );
        // BBB: balanced (sell 14 bps, buy 14 bps) -> net upper 10, net lower 10 (passes >= 5.0)
        pool.record_sample(
            &pk_b,
            PremiumSample {
                ts_ms: t0 + m * 60_000,
                mid_premium_bps: 0.0,
                sell_a_buy_b_bps: 14.0,
                buy_a_sell_b_bps: 14.0,
            },
        );
    }

    let analysis = pool.analyze_pool("ex-a", "ex-b", &candidates, 4.0, 5.0, 5.0);
    assert_eq!(analysis.ready_count, 2);
    assert_eq!(analysis.qualified_count, 1);
    assert!(analysis.entries.iter().all(|e| e.rank.is_some()));
    let top_hits: Vec<_> = analysis.entries.iter().filter(|e| e.is_top_hit).collect();
    assert_eq!(top_hits.len(), 1);
    assert_eq!(top_hits[0].symbol, "BBB");
}
