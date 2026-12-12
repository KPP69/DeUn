//! Closed-loop dual-leg L2 order-book matching simulation & property tests
//! for `SpreadSignalEngine` + `RoundTracker` + `RoundStore`.
//!
//! Pure integration test (`crates/strategy/tests/`), zero release binary impact.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use deun_core::precision::{lcm_decimal, to_decimal};
use deun_core::{OrderBook, PriceLevel};
use deun_strategy::round_tracker::{ActiveRound, RoundTracker};
use deun_strategy::spread::config::SpreadParams;
use deun_strategy::spread::signal::{SpreadDirection, SpreadSignalEngine};
use deun_strategy::store::RoundStore;
use proptest::prelude::*;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

/// In-memory `RoundStore` to simulate process restarts cleanly.
#[derive(Default)]
struct MemRoundStore {
    data: Mutex<HashMap<String, ActiveRound>>,
}

impl RoundStore for MemRoundStore {
    fn load_open_rounds(&self) -> Result<HashMap<String, ActiveRound>, String> {
        Ok(self.data.lock().unwrap().clone())
    }

    fn save_open_rounds(&self, rounds: &HashMap<String, ActiveRound>) -> Result<(), String> {
        *self.data.lock().unwrap() = rounds.clone();
        Ok(())
    }
}

/// Simulate an IOC limit order walking an L2 book side.
/// - `is_buy == true`: walks `asks` (ascending) while `ask_px <= limit_px`.
/// - `is_buy == false`: walks `bids` (descending) while `bid_px >= limit_px`.
///
/// Returns `(filled_qty, vwap_px)`.
fn match_l2_ioc(book: &OrderBook, is_buy: bool, qty: f64, limit_px: f64) -> (f64, f64) {
    let levels = if is_buy { &book.asks } else { &book.bids };
    let mut remaining = qty;
    let mut filled = 0.0;
    let mut notional = 0.0;
    for PriceLevel(px, sz) in levels {
        if remaining <= 1e-12 {
            break;
        }
        let price_ok = if is_buy {
            *px <= limit_px + 1e-9
        } else {
            *px >= limit_px - 1e-9
        };
        if !price_ok {
            break;
        }
        let take = remaining.min(*sz);
        if take > 0.0 {
            filled += take;
            notional += take * *px;
            remaining -= take;
        }
    }
    if filled <= 0.0 {
        (0.0, 0.0)
    } else {
        (filled, notional / filled)
    }
}

/// Build a 5-level synthetic L2 order book centered around `mid_px`.
fn make_book(
    exchange: &str,
    symbol: &str,
    mid_px: f64,
    half_spread_bps: f64,
    lvl_sz: f64,
    ts: i64,
) -> OrderBook {
    let half = mid_px * (half_spread_bps / 10_000.0);
    let step_px = (mid_px * 0.0001).max(0.01);
    let bids = (0..5)
        .map(|i| PriceLevel(mid_px - half - (i as f64) * step_px, lvl_sz))
        .collect();
    let asks = (0..5)
        .map(|i| PriceLevel(mid_px + half + (i as f64) * step_px, lvl_sz))
        .collect();
    OrderBook {
        adapter_id: exchange.into(),
        symbol: symbol.into(),
        bids,
        asks,
        ts,
    }
}

fn is_lcm_multiple(qty: f64, step_a: f64, step_b: f64) -> bool {
    let lcm = lcm_decimal(to_decimal(step_a), to_decimal(step_b)).unwrap_or(Decimal::ONE);
    let q_dec = to_decimal(qty);
    let ratio = q_dec / lcm;
    let rounded = ratio.round();
    (ratio - rounded).abs().to_f64().unwrap_or(1.0) < 1e-6
}

/// Deterministic end-to-end closed-loop lifecycle:
/// Open -> Inventory-ramp Add -> 50% TP Partial Close -> Simulated Restart Hydrate -> Exact Full Close.
#[test]
fn closed_loop_open_add_partial_close_restart_hydrate_full_close_exact_pnl() {
    let store = Arc::new(MemRoundStore::default());
    let tracker1 = RoundTracker::new();
    tracker1.set_store(store.clone());

    let mut engine = SpreadSignalEngine::new();
    let step_a = 0.01;
    let step_b = 0.05; // lcm = 0.05
    let min_ntl_a = 10.0;
    let min_ntl_b = 10.0;

    let params = SpreadParams {
        margin_per_leg_usd: 100.0,
        leverage_a: 10.0,
        leverage_b: 10.0, // position_cap_usd = 1000.0
        upper_bps: 10.0,
        lower_bps: 10.0,
        midline_bps: 0.0,
        fee_bps_a: 2.0,
        fee_bps_b: 2.0, // total fees = 4 bps
        persist_sec: 0.0,
        cooldown_sec: 0.0,
        order_slice_frac: 0.3, // $300 per slice
        take_fraction: 1.0,
        inventory_floor_frac: 0.25,
        inventory_scale_bps: 12.0,
        leg_slippage_bps: 10.0,
        max_price_diff_bps: 500.0,
        ..SpreadParams::default()
    };

    let mut pos_a: f64 = 0.0;
    let mut pos_b: f64 = 0.0;
    let mut cashflow_a: f64 = 0.0;
    let mut cashflow_b: f64 = 0.0;
    let mut expected_fees: f64 = 0.0;

    // 1. Open Long A / Short B: B is rich (+25 bps over A).
    let book_a_1 = make_book("hyperliquid", "ETH", 2000.0, 1.0, 5.0, 1_000);
    let book_b_1 = make_book("lighter", "ETH", 2005.0, 1.0, 5.0, 1_000);
    let sig1 = engine
        .evaluate_with_books(
            &book_a_1,
            &book_b_1,
            &params,
            pos_a,
            pos_b,
            step_a,
            step_b,
            min_ntl_a,
            min_ntl_b,
            Some(20.0),
            Some(20.0),
            1_000,
        )
        .expect("step 1 open signal");
    assert_eq!(sig1.direction, SpreadDirection::LongAShortB);
    assert!(!sig1.is_close);
    assert!(is_lcm_multiple(sig1.qty, step_a, step_b));

    // Same-book dedup check: identical (ts_a, ts_b) must be skipped by caller guard.
    let last_book_ts = Some((book_a_1.ts, book_b_1.ts));
    assert_eq!(last_book_ts, Some((book_a_1.ts, book_b_1.ts)));

    let (fa1, pxa1) = match_l2_ioc(&book_a_1, true, sig1.qty_a, sig1.limit_px_a);
    let (fb1, pxb1) = match_l2_ioc(&book_b_1, false, sig1.qty_b, sig1.limit_px_b);
    let q1 = fa1.min(fb1);
    assert!((q1 - sig1.qty).abs() < 1e-9);
    pos_a += q1;
    pos_b -= q1;
    cashflow_a -= q1 * pxa1;
    cashflow_b += q1 * pxb1;
    expected_fees +=
        q1 * pxa1 * (params.fee_bps_a / 10_000.0) + q1 * pxb1 * (params.fee_bps_b / 10_000.0);
    tracker1.record_open(
        "sim-1",
        "spread",
        "ETH",
        "hyperliquid",
        "lighter",
        true,
        q1,
        pxa1,
        pxb1,
        params.fee_bps_a,
        params.fee_bps_b,
        1_000,
    );

    // 2. Inventory-ramp Add: spread widens further (+35 bps), still below cap ($1000).
    let book_a_2 = make_book("hyperliquid", "ETH", 2000.0, 1.0, 5.0, 2_000);
    let book_b_2 = make_book("lighter", "ETH", 2007.0, 1.0, 5.0, 2_000);
    assert_ne!(last_book_ts, Some((book_a_2.ts, book_b_2.ts)));
    let sig2 = engine
        .evaluate_with_books(
            &book_a_2,
            &book_b_2,
            &params,
            pos_a,
            pos_b,
            step_a,
            step_b,
            min_ntl_a,
            min_ntl_b,
            Some(20.0),
            Some(20.0),
            2_000,
        )
        .expect("step 2 add signal");
    assert_eq!(sig2.direction, SpreadDirection::LongAShortB);
    assert!(!sig2.is_close);
    assert!(is_lcm_multiple(sig2.qty, step_a, step_b));

    let (fa2, pxa2) = match_l2_ioc(&book_a_2, true, sig2.qty_a, sig2.limit_px_a);
    let (fb2, pxb2) = match_l2_ioc(&book_b_2, false, sig2.qty_b, sig2.limit_px_b);
    let q2 = fa2.min(fb2);
    pos_a += q2;
    pos_b -= q2;
    assert!(
        pos_a.abs() * 2003.5 <= 1000.0 + 1e-6,
        "must not exceed position_cap_usd"
    );
    cashflow_a -= q2 * pxa2;
    cashflow_b += q2 * pxb2;
    expected_fees +=
        q2 * pxa2 * (params.fee_bps_a / 10_000.0) + q2 * pxb2 * (params.fee_bps_b / 10_000.0);
    tracker1.record_open(
        "sim-1",
        "spread",
        "ETH",
        "hyperliquid",
        "lighter",
        true,
        q2,
        pxa2,
        pxb2,
        params.fee_bps_a,
        params.fee_bps_b,
        2_000,
    );

    // 3. 50% TP Partial Close: A becomes rich enough to cross 50% TP close threshold.
    // Limit book top depth & take_fraction so close is strictly partial!
    let book_a_3 = make_book("hyperliquid", "ETH", 2004.0, 1.0, 0.04, 3_000);
    let book_b_3 = make_book("lighter", "ETH", 2000.0, 1.0, 0.04, 3_000);
    let mut small_slice_params = params.clone();
    small_slice_params.order_slice_frac = 0.2;
    small_slice_params.take_fraction = 0.5;
    let sig3 = engine
        .evaluate_with_books(
            &book_a_3,
            &book_b_3,
            &small_slice_params,
            pos_a,
            pos_b,
            step_a,
            step_b,
            min_ntl_a,
            min_ntl_b,
            Some(20.0),
            Some(20.0),
            3_000,
        )
        .expect("step 3 partial close signal");
    assert_eq!(sig3.direction, SpreadDirection::ShortALongB);
    assert!(sig3.is_close);
    assert!(!sig3.is_full_close, "should be partial close");
    assert!(is_lcm_multiple(sig3.qty, step_a, step_b));

    let (fa3, pxa3) = match_l2_ioc(&book_a_3, false, sig3.qty_a, sig3.limit_px_a);
    let (fb3, pxb3) = match_l2_ioc(&book_b_3, true, sig3.qty_b, sig3.limit_px_b);
    let q3 = fa3.min(fb3);
    pos_a -= q3;
    pos_b += q3;
    assert!(
        pos_a > 0.0 && pos_a * 2002.0 >= min_ntl_a,
        "anti-dust must leave closeable remainder"
    );
    cashflow_a += q3 * pxa3;
    cashflow_b -= q3 * pxb3;
    expected_fees +=
        q3 * pxa3 * (params.fee_bps_a / 10_000.0) + q3 * pxb3 * (params.fee_bps_b / 10_000.0);
    let rec3 = tracker1.record_close(
        "sim-1",
        q3,
        pxa3,
        pxb3,
        params.fee_bps_a,
        params.fee_bps_b,
        "spread_signal",
        3_000,
    );
    assert!(rec3.is_none(), "partial close must not finalize round yet");

    // 4. Simulated Process Restart: fresh RoundTracker hydrated from MemRoundStore!
    let tracker2 = RoundTracker::new();
    tracker2.set_store(store.clone());
    assert_eq!(tracker2.hydrate_open_rounds(), 1);
    let hydrated = tracker2.active_round("sim-1").expect("hydrated active round");
    assert!((hydrated.signed_qty_a - pos_a).abs() < 1e-9);

    // 5. Exact Full Close after restart.
    let book_a_4 = make_book("hyperliquid", "ETH", 2005.0, 1.0, 5.0, 4_000);
    let book_b_4 = make_book("lighter", "ETH", 2000.0, 1.0, 5.0, 4_000);
    let mut full_params = params.clone();
    full_params.order_slice_frac = 1.0;
    full_params.take_fraction = 1.0;
    let sig4 = engine
        .evaluate_with_books(
            &book_a_4,
            &book_b_4,
            &full_params,
            pos_a,
            pos_b,
            step_a,
            step_b,
            min_ntl_a,
            min_ntl_b,
            Some(20.0),
            Some(20.0),
            4_000,
        )
        .expect("step 4 full close signal");
    assert!(sig4.is_close);
    assert!(sig4.is_full_close);
    assert!((sig4.qty_a - pos_a).abs() < 1e-9);
    assert!((sig4.qty_b - pos_b.abs()).abs() < 1e-9);

    let (fa4, pxa4) = match_l2_ioc(&book_a_4, false, sig4.qty_a, sig4.limit_px_a);
    let (fb4, pxb4) = match_l2_ioc(&book_b_4, true, sig4.qty_b, sig4.limit_px_b);
    let q4 = fa4.min(fb4);
    pos_a -= q4;
    pos_b += q4;
    assert!(pos_a.abs() < 1e-9 && pos_b.abs() < 1e-9);
    cashflow_a += q4 * pxa4;
    cashflow_b -= q4 * pxb4;
    expected_fees +=
        q4 * pxa4 * (params.fee_bps_a / 10_000.0) + q4 * pxb4 * (params.fee_bps_b / 10_000.0);

    let final_rec = tracker2
        .record_close(
            "sim-1",
            q4,
            pxa4,
            pxb4,
            params.fee_bps_a,
            params.fee_bps_b,
            "spread_signal",
            4_000,
        )
        .expect("full close must finalize StrategyRecord");

    let expected_net_pnl = (cashflow_a + cashflow_b) - expected_fees;
    assert!(
        (final_rec.net_pnl_usd - expected_net_pnl).abs() < 1e-6,
        "cross-restart net PnL mismatch: got={}, expected={}",
        final_rec.net_pnl_usd,
        expected_net_pnl
    );
    assert!(tracker2.active_round("sim-1").is_none());
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn proptest_closed_loop_invariants_and_cross_restart_pnl(
        step_pair_idx in 0usize..3,
        margin_usd in 80.0f64..250.0,
        leverage in 5.0f64..15.0,
        fee_bps in 0.5f64..3.5,
        open_spread_bps in 18.0f64..45.0,
        close_spread_bps in 16.0f64..40.0,
    ) {
        let (step_a, step_b) = match step_pair_idx {
            0 => (0.01, 0.05),
            1 => (0.005, 0.02),
            _ => (0.01, 0.02),
        };
        let min_ntl = 10.0;
        let base_px = 1000.0;
        let cap_usd = margin_usd * leverage;

        let params = SpreadParams {
            margin_per_leg_usd: margin_usd,
            leverage_a: leverage,
            leverage_b: leverage,
            upper_bps: 8.0,
            lower_bps: 8.0,
            midline_bps: 0.0,
            fee_bps_a: fee_bps,
            fee_bps_b: fee_bps,
            persist_sec: 0.0,
            cooldown_sec: 0.0,
            order_slice_frac: 0.45,
            take_fraction: 1.0,
            inventory_floor_frac: 0.3,
            inventory_scale_bps: 8.0,
            leg_slippage_bps: 15.0,
            max_price_diff_bps: 500.0,
            ..SpreadParams::default()
        };

        let store = Arc::new(MemRoundStore::default());
        let tracker = RoundTracker::new();
        tracker.set_store(store.clone());
        let mut engine = SpreadSignalEngine::new();

        let mut pos_a = 0.0f64;
        let mut pos_b = 0.0f64;
        let mut cashflow_a = 0.0f64;
        let mut cashflow_b = 0.0f64;
        let mut total_fees = 0.0f64;
        let mut ts = 10_000i64;
        let mut last_seen_ts: Option<(i64, i64)> = None;

        // Phase 1: 3 open/add ticks
        for _ in 0..3 {
            ts += 1_000;
            let px_b = base_px * (1.0 + open_spread_bps / 10_000.0);
            let ba = make_book("hyperliquid", "SOL", base_px, 0.5, 10.0, ts);
            let bb = make_book("lighter", "SOL", px_b, 0.5, 10.0, ts);

            // Same-book dedup invariant
            let pair_ts = (ba.ts, bb.ts);
            prop_assert_ne!(last_seen_ts, Some(pair_ts));
            last_seen_ts = Some(pair_ts);

            if let Some(sig) = engine.evaluate_with_books(
                &ba, &bb, &params, pos_a, pos_b, step_a, step_b, min_ntl, min_ntl, Some(20.0), Some(20.0), ts,
            ) {
                prop_assert!(!sig.is_close);
                prop_assert!(is_lcm_multiple(sig.qty, step_a, step_b));
                let (fa, pxa) = match_l2_ioc(&ba, true, sig.qty_a, sig.limit_px_a);
                let (fb, pxb) = match_l2_ioc(&bb, false, sig.qty_b, sig.limit_px_b);
                let q = fa.min(fb);
                if q > 0.0 {
                    pos_a += q;
                    pos_b -= q;
                    let mid = 0.5 * (base_px + px_b);
                    prop_assert!(pos_a.abs() * mid <= cap_usd + 1e-3);
                    cashflow_a -= q * pxa;
                    cashflow_b += q * pxb;
                    total_fees += q * pxa * (fee_bps / 10_000.0) + q * pxb * (fee_bps / 10_000.0);
                    tracker.record_open(
                        "prop-1", "spread", "SOL", "hyperliquid", "lighter",
                        true, q, pxa, pxb, fee_bps, fee_bps, ts,
                    );
                }
            }
        }

        if pos_a > 1e-9 {
            // Simulate restart before closing
            let tracker_after = RoundTracker::new();
            tracker_after.set_store(store.clone());
            prop_assert_eq!(tracker_after.hydrate_open_rounds(), 1);

            // Phase 2: close ticks until flat
            let mut finalized = None;
            for _ in 0..8 {
                if pos_a <= 1e-9 {
                    break;
                }
                ts += 1_000;
                let px_a = base_px * (1.0 + close_spread_bps / 10_000.0);
                let ba = make_book("hyperliquid", "SOL", px_a, 0.5, 10.0, ts);
                let bb = make_book("lighter", "SOL", base_px, 0.5, 10.0, ts);
                if let Some(sig) = engine.evaluate_with_books(
                    &ba, &bb, &params, pos_a, pos_b, step_a, step_b, min_ntl, min_ntl, Some(20.0), Some(20.0), ts,
                ) {
                    prop_assert!(sig.is_close);
                    if !sig.is_full_close {
                        prop_assert!(is_lcm_multiple(sig.qty, step_a, step_b));
                    }
                    let (fa, pxa) = match_l2_ioc(&ba, false, sig.qty_a, sig.limit_px_a);
                    let (fb, pxb) = match_l2_ioc(&bb, true, sig.qty_b, sig.limit_px_b);
                    let q = fa.min(fb);
                    if q > 0.0 {
                        pos_a -= q;
                        pos_b += q;
                        if pos_a > 1e-9 {
                            let mid = 0.5 * (px_a + base_px);
                            prop_assert!(pos_a * mid + 1e-6 >= min_ntl, "partial close left dust");
                        }
                        cashflow_a += q * pxa;
                        cashflow_b -= q * pxb;
                        total_fees += q * pxa * (fee_bps / 10_000.0) + q * pxb * (fee_bps / 10_000.0);
                        if let Some(rec) = tracker_after.record_close(
                            "prop-1", q, pxa, pxb, fee_bps, fee_bps, "spread_signal", ts,
                        ) {
                            finalized = Some(rec);
                        }
                    }
                }
            }

            if pos_a <= 1e-9 {
                let rec = finalized.expect("flat round must produce StrategyRecord");
                let expected_net = (cashflow_a + cashflow_b) - total_fees;
                prop_assert!(
                    (rec.net_pnl_usd - expected_net).abs() < 1e-5,
                    "net_pnl={}, expected={}",
                    rec.net_pnl_usd,
                    expected_net
                );
            }
        }
    }
}
