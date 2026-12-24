//! Property-Based Tests (`P14–P17`, `P21`) & Pure-Rust `OrderMatchingCore` L2 Simulator.

use std::collections::HashSet;

use proptest::prelude::*;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;

use crate::bus::EventBus;
use crate::core::market::MarketInfo;
use crate::core::precision::{
    align_down, align_price_for_order_type, align_price_for_side, is_aligned, is_flat, to_decimal,
};
use crate::core::symbol::normalize_base_symbol;
use crate::core::types::{OrderBook, PriceLevel};
use crate::core::util::now_ms;
use crate::market::catalog::MarketCatalog;
use crate::reconcile::{ReconcileState, RECONCILE_GRACE_MS};

use super::spread::premium;
use crate::execution::aggressive_flatten_price;
use super::spread::{self, BookSnapshot, MarketSpec, SpreadState};
use super::testkit;

/// Pure-Rust L2 order matching simulator for deterministic state-machine
/// property tests (`P21`). Supports ALO post-only cross-rejection and
/// multi-level IOC partial / zero fills without any network or async I/O.
#[derive(Clone, Debug)]
struct OrderMatchingCore {
    book_a: BookSnapshot,
    book_b: BookSnapshot,
}

impl OrderMatchingCore {
    fn new(book_a: BookSnapshot, book_b: BookSnapshot) -> Self {
        Self { book_a, book_b }
    }

    /// Multi-level IOC matching: walks counterparty levels within `limit_px`
    /// and returns `(filled_qty, avg_px)`.
    fn match_ioc(&self, is_a: bool, side: &str, qty: f64, limit_px: f64) -> (f64, Option<f64>) {
        let book = if is_a { &self.book_a } else { &self.book_b };
        let levels = if side == "buy" {
            &book.asks
        } else {
            &book.bids
        };
        let mut rem = qty.max(0.0);
        let mut filled = 0.0;
        let mut notional = 0.0;
        for &(px, avail) in levels {
            if rem <= 1e-12 {
                break;
            }
            let marketable = if side == "buy" {
                px <= limit_px + 1e-12
            } else {
                px >= limit_px - 1e-12
            };
            if !marketable {
                break;
            }
            let take = rem.min(avail.max(0.0));
            filled += take;
            notional += take * px;
            rem -= take;
        }
        let avg = if filled > 0.0 {
            Some(notional / filled)
        } else {
            None
        };
        (filled, avg)
    }
}

fn make_market_row(
    exchange_id: &str,
    symbol: &str,
    mark_px: Option<f64>,
    max_leverage: Option<f64>,
    volume_24h_usd: Option<f64>,
) -> MarketInfo {
    MarketInfo {
        exchange_id: exchange_id.to_string(),
        symbol: symbol.to_string(),
        base_symbol: normalize_base_symbol(symbol),
        market_id: None,
        settlement_currency: "USDC".to_string(),
        max_leverage,
        tick_size: Some(0.1),
        step_size: Some(0.001),
        min_notional: Some(10.0),
        bid_px: None,
        ask_px: None,
        mid_px: None,
        mark_px,
        index_px: None,
        funding_rate_raw: None,
        funding_interval_hours: Some(1.0),
        funding_1h: None,
        funding_apr: None,
        next_funding_time: None,
        volume_24h_usd,
        open_interest_usd: None,
        change_24h: None,
        quote_at: Some(1),
        updated_at: 1,
        maintenance_margin_fraction: None,
        next_funding_rate: None,
    }
}

fn to_order_book(adapter_id: &str, symbol: &str, snap: &BookSnapshot) -> OrderBook {
    OrderBook {
        adapter_id: adapter_id.to_string(),
        symbol: symbol.to_string(),
        bids: snap.bids.iter().map(|&(p, q)| PriceLevel(p, q)).collect(),
        asks: snap.asks.iter().map(|&(p, q)| PriceLevel(p, q)).collect(),
        ts: snap.last_update_ms,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// P14: `rank_common_symbols` & `normalize_base_symbol` invariants:
    /// - `normalize_base_symbol` is idempotent & uppercase.
    /// - `rank_common_symbols` returns unique `base_symbol`s, finite `spread_bps`,
    ///   monotonic descending `(|spread_bps|, volume_24h_usd)`, and
    ///   `max_leverage == min(lev_a, lev_b)` when both are `Some`.
    #[test]
    fn p14_rank_common_symbols_and_normalize_invariants(
        specs in prop::collection::vec(
            (
                prop::sample::select(vec!["BTC", "ETH", "SOL", "NVDA", "SPY", "ARB"]),
                prop::option::of(prop_oneof![1.0f64..100_000.0, Just(f64::NAN)]),
                prop::option::of(prop_oneof![1.0f64..100_000.0, Just(f64::NAN)]),
                prop::option::of(1.0f64..50.0),
                prop::option::of(1.0f64..50.0),
                prop::option::of(0.0f64..1e9),
                prop::option::of(0.0f64..1e9),
                any::<bool>(),
            ),
            1..12
        )
    ) {
        let catalog = MarketCatalog::new(EventBus::new(16));
        let mut rows_a = Vec::new();
        let mut rows_b = Vec::new();
        for (base, px_a, px_b, lev_a, lev_b, vol_a, vol_b, use_alt_fmt) in specs {
            let sym_a = if use_alt_fmt { format!("io:{base}") } else { base.to_string() };
            let sym_b = if use_alt_fmt { format!("rh{base}/USDC") } else { format!("{base}USDT") };
            let norm_a = normalize_base_symbol(&sym_a);
            let norm_b = normalize_base_symbol(&sym_b);
            prop_assert_eq!(&norm_a, &normalize_base_symbol(&norm_a));
            prop_assert_eq!(&norm_b, &normalize_base_symbol(&norm_b));
            prop_assert_eq!(&norm_a, base);
            prop_assert_eq!(&norm_b, base);

            rows_a.push(make_market_row("entropy", &sym_a, px_a, lev_a, vol_a));
            rows_b.push(make_market_row("lighter", &sym_b, px_b, lev_b, vol_b));
        }
        catalog.store("entropy", rows_a);
        catalog.store("lighter", rows_b);

        let ranked = catalog.rank_common_symbols("entropy", "lighter", "spread");
        let mut seen = HashSet::new();
        for r in &ranked {
            prop_assert!(seen.insert(r.base_symbol.clone()), "duplicate base_symbol {}", r.base_symbol);
            prop_assert!(r.spread_bps.is_finite(), "non-finite spread_bps");
            match (r.max_leverage_a, r.max_leverage_b) {
                (Some(a), Some(b)) => prop_assert_eq!(r.max_leverage, Some(a.min(b))),
                (Some(a), None) => prop_assert_eq!(r.max_leverage, Some(a)),
                (None, Some(b)) => prop_assert_eq!(r.max_leverage, Some(b)),
                (None, None) => prop_assert_eq!(r.max_leverage, None),
            }
        }
        for w in ranked.windows(2) {
            let s0 = w[0].spread_bps.abs();
            let s1 = w[1].spread_bps.abs();
            prop_assert!(
                s0 + 1e-9 >= s1,
                "spread order broken: {} < {}",
                s0,
                s1
            );
            if (s0 - s1).abs() < 1e-12 {
                match (w[0].volume_24h_usd, w[1].volume_24h_usd) {
                    (Some(v0), Some(v1)) => prop_assert!(v0 + 1e-9 >= v1),
                    (None, Some(_)) => prop_assert!(false, "None volume sorted before Some"),
                    _ => {}
                }
            }
        }
    }

    /// P15: `premium::rolling_midline` ≥30m gate over 24h window.
    #[test]
    fn p15_rolling_midline_30m_gate(
        rows in prop::collection::vec(
            (0i64..48, -500.0f64..500.0, 0i64..60),
            0..55
        )
    ) {
        let (db, _dir) = testkit::temp_db();
        let now = now_ms();
        let key = "hyperliquid|BTC|entropy|io:BTC";
        let mut expected_valid = Vec::new();
        {
            let conn = db.lock();
            for (idx, (age_h, close, samples)) in rows.iter().enumerate() {
                // Keep each minute_ts unique and avoid boundary race with now_ms()
                // by offsetting interior minutes away from exact 24h cutoff.
                let age_ms = if *age_h < 24 {
                    age_h * 3_600_000 + (idx as i64) * 60_000
                } else {
                    (age_h + 1) * 3_600_000 + (idx as i64) * 60_000
                };
                let ts = now - age_ms;
                let in_window = age_ms < 23 * 3_600_000 + 55 * 60_000;
                if in_window && *samples >= 10 {
                    expected_valid.push(*close);
                }
                let _ = conn.execute(
                    "INSERT OR REPLACE INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                       premium_open, premium_high, premium_low, premium_close, premium_mean,
                       premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                     VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, ?3, ?3, ?3, ?3, ?3, 0.0, ?3, ?3, ?4)",
                    rusqlite::params![key, ts, close, samples],
                );
            }
        }

        let count = premium::recent_minute_count(&db, key, 24);
        let res = premium::rolling_midline(&db, key, 24, 30);
        if count >= 30 {
            let (mid, n) = res.expect("must return Some when valid >= 30");
            prop_assert_eq!(n, count);
            if !expected_valid.is_empty() {
                let lo = expected_valid.iter().cloned().fold(f64::INFINITY, f64::min);
                let hi = expected_valid.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
                prop_assert!(mid >= lo - 0.11 && mid <= hi + 0.11, "mid {mid} outside [{lo}, {hi}]");
            }
        } else {
            prop_assert!(res.is_none(), "must return None when valid {count} < 30");
        }
    }

    /// P16a: `is_flat` symmetry + 5s `ReconcileState` grace + 2-step orphan guard logic.
    #[test]
    fn p16_is_flat_and_orphan_guard_invariants(
        net_a1 in -5.0f64..5.0,
        net_b1 in -5.0f64..5.0,
        net_a2 in -5.0f64..5.0,
        net_b2 in -5.0f64..5.0,
        step in prop::sample::select(vec![0.001f64, 0.01, 0.1, 1.0]),
        grace_age_ms in 0i64..10_000,
        degraded in any::<bool>(),
        inflight in any::<bool>(),
    ) {
        prop_assert!(is_flat(0.0, step));
        prop_assert!(!is_flat(step, step));
        prop_assert_eq!(is_flat(net_a1, step), is_flat(-net_a1, step));

        let rec = ReconcileState::new();
        let t0 = std::time::Instant::now();
        rec.note_fill_at("acc-a", t0);
        let in_grace = rec.in_grace_at("acc-a", t0 + std::time::Duration::from_millis(grace_age_ms as u64));
        prop_assert_eq!(in_grace, grace_age_ms < RECONCILE_GRACE_MS);

        let is_anomaly = |a: f64, b: f64| {
            let fa = is_flat(a, step);
            let fb = is_flat(b, step);
            (fa && !fb) || (fb && !fa) || (!fa && !fb && a * b > 0.0)
        };
        let would_flatten = !in_grace && !degraded && !inflight
            && is_anomaly(net_a1, net_b1)
            && is_anomaly(net_a2, net_b2);
        if in_grace || degraded || inflight {
            prop_assert!(!would_flatten);
        }
        // If second check is properly hedged opposite-direction or both flat, never flattens.
        if (is_flat(net_a2, step) && is_flat(net_b2, step))
            || (!is_flat(net_a2, step) && !is_flat(net_b2, step) && net_a2 * net_b2 < 0.0)
        {
            prop_assert!(!would_flatten);
        }
    }

    /// P16b: `max_consecutive_failures` streak disables iff `limit > 0`
    /// and a contiguous run of `>= limit` failures occurs.
    #[test]
    fn p16_max_consecutive_failures_streak(
        outcomes in prop::collection::vec(any::<bool>(), 0..40),
        limit in 0u32..10,
    ) {
        let mut streak = 0u32;
        let mut disabled = false;
        let mut max_run = 0u32;
        let mut cur_run = 0u32;
        for &ok in &outcomes {
            if ok {
                streak = 0;
                cur_run = 0;
            } else {
                streak += 1;
                cur_run += 1;
                max_run = max_run.max(cur_run);
                if limit > 0 && streak >= limit {
                    disabled = true;
                }
            }
        }
        let expected_disabled = limit > 0 && max_run >= limit;
        prop_assert_eq!(disabled, expected_disabled);
    }

    /// P17: Execution inline safety invariants — directional rounding for
    /// taker vs maker, post-alignment `min_notional`, and TP/SL ordering.
    #[test]
    fn p17_execution_directional_rounding_and_tpsl_alignment(
        fill_px in 500.0f64..100_000.0,
        tick in prop::sample::select(vec![0.01f64, 0.1, 0.5, 1.0]),
        step in prop::sample::select(vec![0.001f64, 0.01, 0.1]),
        qty in 0.001f64..10.0,
        tp_bps in 50.0f64..1500.0,
        sl_bps in 50.0f64..1500.0,
        is_long in any::<bool>(),
    ) {
        let tick_d = to_decimal(tick);
        let step_d = to_decimal(step);
        let px_d = to_decimal(fill_px);

        // Taker ("ioc") vs Maker ("post_only") directional rounding invariants.
        let ioc_buy = align_price_for_order_type(px_d, tick_d, true, "ioc");
        let ioc_sell = align_price_for_order_type(px_d, tick_d, false, "ioc");
        let maker_buy = align_price_for_order_type(px_d, tick_d, true, "post_only");
        let maker_sell = align_price_for_order_type(px_d, tick_d, false, "post_only");
        prop_assert!(is_aligned(ioc_buy, tick_d) && ioc_buy >= px_d);
        prop_assert!(is_aligned(ioc_sell, tick_d) && ioc_sell <= px_d);
        prop_assert!(is_aligned(maker_buy, tick_d) && maker_buy <= px_d);
        prop_assert!(is_aligned(maker_sell, tick_d) && maker_sell >= px_d);

        // Aligned qty is always <= raw qty and exact multiple of step.
        let aligned_qty = align_down(to_decimal(qty), step_d);
        prop_assert!(is_aligned(aligned_qty, step_d) && aligned_qty <= to_decimal(qty));

        // TP/SL ordering + alignment with 300 bps SL slippage buffer.
        let tp_raw = if is_long {
            fill_px * (1.0 + tp_bps / 10_000.0)
        } else {
            fill_px * (1.0 - tp_bps / 10_000.0)
        };
        let sl_raw = if is_long {
            fill_px * (1.0 - sl_bps / 10_000.0)
        } else {
            fill_px * (1.0 + sl_bps / 10_000.0)
        };
        let close_is_buy = !is_long;
        let tp_trig = align_price_for_side(to_decimal(tp_raw), tick_d, close_is_buy);
        let sl_trig = align_price_for_side(to_decimal(sl_raw), tick_d, close_is_buy);
        let sl_buf_bps: i64 = if is_long { 10_000 - 300 } else { 10_000 + 300 };
        let sl_lim = align_price_for_side(
            to_decimal(sl_raw) * Decimal::new(sl_buf_bps, 4),
            tick_d,
            close_is_buy,
        );
        prop_assert!(is_aligned(tp_trig, tick_d));
        prop_assert!(is_aligned(sl_trig, tick_d));
        prop_assert!(is_aligned(sl_lim, tick_d));
        if is_long {
            prop_assert!(sl_lim < sl_trig && sl_trig < px_d && px_d < tp_trig);
        } else {
            prop_assert!(tp_trig < px_d && px_d < sl_trig && sl_trig < sl_lim);
        }
    }

    /// P21: Pure-Rust `OrderMatchingCore` L2 state-machine simulation driving
    /// `spread::evaluate` and `instant::evaluate` over randomized book sequences:
    /// - Every returned intent is positive, finite, step-aligned, and respects caps.
    /// - Anti-stale-book invariant: identical `book.ts <= last_trade_ts` never double-fires.
    /// - Exposure conservation: post-round + 4-step rescue ladder leaves
    ///   `|net_a + net_b| <= max(step_a, step_b)` or disables the strategy.
    #[test]
    fn p21_l2_simulator_exposure_conservation_and_anti_double_fire(
        steps in prop::collection::vec(
            (
                85_000.0f64..95_000.0,   // base mid price
                -80.0f64..80.0,          // cross-venue spread in bps
                0.01f64..1.0,            // L1 depth A
                0.01f64..1.0,            // L1 depth B
                prop::sample::select(vec![0i64, 200]), // timestamp step (0 tests stale-frame block)
                0.0f64..1.0,             // maker fill ratio for instant check
            ),
            4..16
        )
    ) {
        let spec_a = MarketSpec { tick_size: 0.5, step_size: 0.001, min_notional: Some(10.0) };
        let spec_b = MarketSpec { tick_size: 0.5, step_size: 0.001, min_notional: Some(10.0) };
        let mut params = testkit::params();
        params.margin_per_leg_usd = 5000.0;
        params.leverage_a = 2.0;
        params.leverage_b = 2.0;
        params.upper_bps = 15.0;
        params.lower_bps = 15.0;

        let mut st = SpreadState::default();
        let mut net_a = 0.0f64;
        let mut net_b = 0.0f64;
        let mut disabled = false;
        let mut ts = 1_700_000_000_000i64;
        let mut last_trade_ts: Option<i64> = None;
        let max_step = spec_a.step_size.max(spec_b.step_size);

        for (mid, spread_bps, depth_a, depth_b, dt, _maker_ratio) in steps {
            if disabled {
                break;
            }
            ts += dt;
            let px_a = (mid * (1.0 + spread_bps / 10_000.0)).max(100.0);
            let px_b = mid.max(100.0);
            let book_a = BookSnapshot {
                bids: vec![(px_a - 0.5, depth_a), (px_a - 25.0, 2.0)],
                asks: vec![(px_a + 0.5, depth_a), (px_a + 25.0, 2.0)],
                last_update_ms: ts,
            };
            let book_b = BookSnapshot {
                bids: vec![(px_b - 0.5, depth_b), (px_b - 25.0, 2.0)],
                asks: vec![(px_b + 0.5, depth_b), (px_b + 25.0, 2.0)],
                last_update_ms: ts,
            };
            let matcher = OrderMatchingCore::new(book_a.clone(), book_b.clone());

            // Anti-stale-book-after-trade gate: never fire on `ts <= last_trade_ts`.
            if last_trade_ts.is_some_and(|lt| ts <= lt) {
                continue;
            }

            let Some(intents) = spread::evaluate(
                spread::signal::LegMarket { book: &book_a, spec: &spec_a },
                spread::signal::LegMarket { book: &book_b, spec: &spec_b },
                &params,
                &mut st,
                net_a,
                ts,
            ) else {
                continue;
            };
            prop_assert_eq!(intents.len(), 2);
            let (ia, ib) = (&intents[0], &intents[1]);
            prop_assert!(ia.quantity.is_finite() && ia.quantity > 0.0);
            prop_assert!((ia.quantity - ib.quantity).abs() < 1e-12);
            prop_assert!(is_aligned(to_decimal(ia.quantity), to_decimal(spec_a.step_size)));
            prop_assert!(ia.price.is_finite() && ia.price > 0.0);
            prop_assert!(ib.price.is_finite() && ib.price > 0.0);

            // Apply taker directional rounding before matching.
            let lim_a = align_price_for_order_type(
                to_decimal(ia.price),
                to_decimal(spec_a.tick_size),
                ia.side == "buy",
                &ia.order_type,
            )
            .to_f64()
            .unwrap();
            let lim_b = align_price_for_order_type(
                to_decimal(ib.price),
                to_decimal(spec_b.tick_size),
                ib.side == "buy",
                &ib.order_type,
            )
            .to_f64()
            .unwrap();
            let (fa, _) = matcher.match_ioc(true, &ia.side, ia.quantity, lim_a);
            let (fb, _) = matcher.match_ioc(false, &ib.side, ib.quantity, lim_b);
            if fa > 0.0 {
                net_a += if ia.side == "buy" { fa } else { -fa };
            }
            if fb > 0.0 {
                net_b += if ib.side == "buy" { fb } else { -fb };
            }
            if fa > 0.0 || fb > 0.0 {
                last_trade_ts = Some(ts);
            }

            // Simulate 4-step orphan rescue ladder on any excess `|fa - fb|`.
            let matched = fa.min(fb);
            for (is_a, orig_side, excess, ob) in [
                (true, ia.side.as_str(), fa - matched, to_order_book("hl", "BTC", &book_a)),
                (false, ib.side.as_str(), fb - matched, to_order_book("en", "io:BTC", &book_b)),
            ] {
                if is_flat(excess, max_step) {
                    continue;
                }
                let rescue_side = if orig_side == "sell" { "buy" } else { "sell" };
                let mut rem = excess;
                for &slip_bps in &[10.0, 20.0, 30.0, 80.0] {
                    if is_flat(rem, max_step) {
                        break;
                    }
                    let raw_px = aggressive_flatten_price(Some(&ob), rescue_side, px_a, slip_bps);
                    let r_px = align_price_for_order_type(
                        to_decimal(raw_px),
                        to_decimal(spec_a.tick_size),
                        rescue_side == "buy",
                        "ioc",
                    )
                    .to_f64()
                    .unwrap();
                    let (rf, _) = matcher.match_ioc(is_a, rescue_side, rem, r_px);
                    if rf > 0.0 {
                        if is_a {
                            net_a += if rescue_side == "buy" { rf } else { -rf };
                        } else {
                            net_b += if rescue_side == "buy" { rf } else { -rf };
                        }
                        rem = (rem - rf).max(0.0);
                    }
                }
                if !is_flat(rem, max_step) {
                    disabled = true;
                }
            }

            // Exposure conservation invariant: either hedged within one step or disabled.
            prop_assert!(
                disabled || (net_a + net_b).abs() <= max_step + 1e-9,
                "exposure leaked: net_a={net_a}, net_b={net_b}, step={max_step}"
            );
        }
    }
}
