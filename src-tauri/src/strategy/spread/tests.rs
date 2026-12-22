//! Strategy 1 (`spread` — mean reversion) end-to-end runtime & auto-pool tests.

use crate::core::types::OrderStatus;
use crate::core::util::now_ms;
use crate::strategy::runtime::tests::{
    auto_test_row, book, harness, instance_enabled, last_skip, placed, placed_accounts,
    set_available, set_available_none, set_margin_params, set_position, set_strategy_orders_status,
};
use crate::strategy::runtime::{cached_strategies, invalidate_strategy_cache, run_round};
use crate::strategy::{spread, testkit, LegRef};

#[tokio::test]
async fn both_legs_placed_concurrently_with_strategy_origin() {
    let now = now_ms();
    let h = harness(now).await;
    run_round(&h.deps, now).await;
    // Both legs were placed (join: no guaranteed order).
    assert_eq!(placed_accounts(&h.fake_a), vec!["acc-a"]);
    assert_eq!(placed_accounts(&h.fake_b), vec!["acc-b"]);
    // The stored records carry the strategy origin.
    let records = h.deps.exec.orders.list();
    assert_eq!(records.len(), 2);
    assert!(records
        .iter()
        .all(|o| o.origin == format!("strategy:{}", h.inst_id)));
    // Opposite sides, same quantity.
    let a = records.iter().find(|o| o.account_id == "acc-a").unwrap();
    let b = records.iter().find(|o| o.account_id == "acc-b").unwrap();
    assert_eq!(a.side, "sell");
    assert_eq!(b.side, "buy");
    assert!((a.quantity - b.quantity).abs() < 1e-12);
    // No reduce-only orders, no cancels, instance stays enabled.
    assert!(h
        .fake_a
        .placed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .all(|r| !r.reduce_only));
    assert!(
        crate::strategy::load_strategies(&h.deps.db)
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
            .enabled
    );
}

#[tokio::test]
async fn second_leg_failure_flattens_the_first_with_reduce_only() {
    let now = now_ms();
    let h = harness(now).await;
    // Leg B rejects; leg A fills in full.
    h.fake_b
        .fail_accounts
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-b".to_string());
    h.fake_a
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-a".to_string(), 1.0);
    run_round(&h.deps, now).await;
    // Leg A placed twice: the spread sell, then a reduce-only buy
    // for the same quantity.
    let placed = h
        .fake_a
        .placed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    assert_eq!(placed.len(), 2);
    assert_eq!(placed[0].side, "sell");
    assert!(!placed[0].reduce_only);
    assert_eq!(placed[1].side, "buy");
    assert!(placed[1].reduce_only);
    assert!((placed[1].quantity - placed[0].quantity).abs() < 1e-12);
    // Leg B placed once and failed; the instance stays enabled
    // (the flatten succeeded).
    assert_eq!(placed_accounts(&h.fake_b), vec!["acc-b"]);
    assert!(
        crate::strategy::load_strategies(&h.deps.db)
            .unwrap()
            .into_iter()
            .next()
            .unwrap()
            .enabled
    );
}

#[tokio::test]
async fn record_only_samples_without_placing() {
    let now = now_ms();
    let h = harness(now).await;
    // Flip the saved instance to record-only via a re-save.
    let mut input = testkit::input();
    input.id = Some(h.inst_id.clone());
    input.record_only = true;
    crate::strategy::save_strategy(&h.deps.db, &h.deps.exec.sync, input)
        .expect("save record-only");
    invalidate_strategy_cache(&h.deps.db);
    // The harness books are wide enough to fire — a normal
    // instance would place on both legs.
    run_round(&h.deps, now).await;
    assert!(placed_accounts(&h.fake_a).is_empty());
    assert!(placed_accounts(&h.fake_b).is_empty());
    // The recorder sampled once for the pair.
    let pair = crate::strategy::spread::premium::pair_key(
        &LegRef {
            account_id: "acc-a".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
        },
        &LegRef {
            account_id: "acc-b".to_string(),
            exchange_id: "entropy".to_string(),
            symbol: "io:BTC".to_string(),
        },
    );
    let rec = h.deps.recorder.lock().unwrap_or_else(|e| e.into_inner());
    assert_eq!(rec.samples_for(&pair), 1);
}

#[tokio::test]
async fn partial_fill_balances_only_the_excess() {
    let now = now_ms();
    let h = harness(now).await;
    // A fills fully, B fills half: B's excess is zero, A's
    // excess is half the quantity → one reduce-only buy on A.
    h.fake_a
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-a".to_string(), 1.0);
    h.fake_b
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-b".to_string(), 0.5);
    run_round(&h.deps, now).await;
    let placed_a = h
        .fake_a
        .placed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    assert_eq!(placed_a.len(), 2);
    assert!(placed_a[1].reduce_only);
    // The reduce quantity is half the spread quantity, aligned
    // down to the leg step (0.055 / 2 = 0.0275 → 0.027).
    assert!((placed_a[1].quantity - 0.027).abs() < 1e-12);
    // B placed once, no reduce on B.
    assert_eq!(
        h.fake_b
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1
    );
}

#[tokio::test]
async fn entry_orders_are_ioc() {
    let now = now_ms();
    let h = harness(now).await;
    run_round(&h.deps, now).await;
    // Both entry legs are IOC; the prices are unchanged (the
    // protection-bps worst acceptable price).
    let placed_a = placed(&h.fake_a);
    let placed_b = placed(&h.fake_b);
    assert_eq!(placed_a.len(), 1);
    assert_eq!(placed_b.len(), 1);
    assert_eq!(placed_a[0].order_type, "ioc");
    assert_eq!(placed_b[0].order_type, "ioc");
    assert_eq!(placed_a[0].price, Some(90981.0));
    assert_eq!(placed_b[0].price, Some(90018.0));
}

#[tokio::test]
async fn partial_fill_still_matches_and_hedges() {
    let now = now_ms();
    let h = harness(now).await;
    // Leg A fills in full, leg B half: matched is the smaller
    // fill, the A excess is hedged, protection covers matched.
    h.fake_a
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-a".to_string(), 1.0);
    h.fake_b
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-b".to_string(), 0.5);
    run_round(&h.deps, now).await;
    let placed_a = placed(&h.fake_a);
    let placed_b = placed(&h.fake_b);
    assert_eq!(placed_a[0].order_type, "ioc");
    assert_eq!(placed_b[0].order_type, "ioc");
    assert_eq!(placed_a.len(), 2, "entry + hedge on A");
    assert_eq!(placed_b.len(), 1, "entry on B");
    // The orphan rescue is an aggressive reduce-only IOC order.
    // Quantities are floored to the step in the pipeline, so the
    // 0.0275 excess / matched become 0.027 (0.0005 sub-step dust).
    assert_eq!(placed_a[1].order_type, "ioc");
    assert!(placed_a[1].reduce_only);
    assert_eq!(placed_a[1].side, "buy");
    assert!(
        (placed_a[1].quantity - 0.027).abs() < 1e-12,
        "hedged excess"
    );
}

#[tokio::test]
async fn no_fill_places_no_protection_and_keeps_evaluating() {
    let now = now_ms();
    let h = harness(now).await;
    h.fake_a
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    h.fake_b
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    run_round(&h.deps, now).await;
    // Nothing filled: no protection, no hedge, instance stays enabled.
    let placed_a = placed(&h.fake_a);
    let placed_b = placed(&h.fake_b);
    assert_eq!(placed_a.len(), 1);
    assert_eq!(placed_b.len(), 1);
    assert_eq!(placed_a[0].order_type, "ioc");
    assert_eq!(placed_b[0].order_type, "ioc");
    assert!(placed_a.iter().all(|r| r.trigger_px.is_none()));
    assert!(placed_b.iter().all(|r| r.trigger_px.is_none()));
    assert!(instance_enabled(&h.deps, &h.inst_id));
    // The exchange cancels the unfilled IOC remainder: same book frame must
    // NOT refire (reference last_trade_ts refreshes on every send).
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Canceled);
    run_round(&h.deps, now).await;
    assert_eq!(placed(&h.fake_a).len(), 1, "same book frame blocked after unfilled IOC");
    // Once fresh books arrive, round 2 evaluates and fires again.
    let t1 = now + 200;
    for b in [
        book("hyperliquid", "BTC", &[(91000.0, 1.0)], &[(91010.0, 1.0)], t1),
        book("entropy", "io:BTC", &[(89990.0, 1.0)], &[(90000.0, 1.0)], t1),
    ] {
        h.streams
            .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
    }
    run_round(&h.deps, t1).await;
    assert_eq!(placed(&h.fake_a).len(), 2, "round 2 fires again on fresh books");
    assert_eq!(placed(&h.fake_b).len(), 2);
    assert!(instance_enabled(&h.deps, &h.inst_id));
}

/// §三-17 (spread): required margin above the account's available
/// margin rejects the fire — no orders, and the skip names it.
#[tokio::test]
async fn spread_margin_shortfall_rejects_the_fire() {
    let now = now_ms();
    let h = harness(now).await;
    // The wide-book fire needs ~0.054 * 91000 / 1 ≈ 4914 margin;
    // leave only 100 available on leg A.
    set_available(&h.deps, "acc-a", 100.0);
    run_round(&h.deps, now).await;
    assert!(placed(&h.fake_a).is_empty(), "no A order on shortfall");
    assert!(placed(&h.fake_b).is_empty(), "no B order on shortfall");
    assert!(
        last_skip(&h.deps, &h.inst_id).contains("所需保证金"),
        "skip names the shortfall: {}",
        last_skip(&h.deps, &h.inst_id)
    );
    assert!(instance_enabled(&h.deps, &h.inst_id));
}

/// §三-17 (spread): an unknown available margin (None — the
/// venue does not report it) rejects the fire with "无法获取",
/// never with the shortfall wording.
#[tokio::test]
async fn spread_margin_unknown_rejects_as_unavailable() {
    let now = now_ms();
    let h = harness(now).await;
    set_available_none(&h.deps, "acc-a");
    run_round(&h.deps, now).await;
    assert!(placed(&h.fake_a).is_empty(), "no A order on unknown margin");
    assert!(placed(&h.fake_b).is_empty(), "no B order on unknown margin");
    let skip = last_skip(&h.deps, &h.inst_id);
    assert!(
        skip.contains("无法获取 A 腿可用保证金"),
        "skip says unavailable: {skip}"
    );
    assert!(
        !skip.contains("不足") && !skip.contains("所需保证金"),
        "unknown margin must not read as a shortfall: {skip}"
    );
    assert!(instance_enabled(&h.deps, &h.inst_id));
}

/// §三-16 (spread): at the pairs cap, adding in the same
/// direction is blocked, but closing is still allowed.
#[tokio::test]
async fn spread_pairs_cap_blocks_adding_but_allows_closing() {
    let now = now_ms();
    let h = harness(now).await;
    set_margin_params(&h.deps, &h.inst_id, 10000.0, 1.0, 1.0);
    // Short A 0.11 ≈ 2 pairs at mid ~91005 (0.11 * 91005 / 5000).
    // The wide books fire SellA, which would add to the short.
    set_position(&h.deps, "acc-a", "BTC", "short", 0.11);
    set_position(&h.deps, "acc-b", "io:BTC", "long", 0.11);
    run_round(&h.deps, now).await;
    assert!(
        placed(&h.fake_a).is_empty(),
        "at 2 pairs, no add in the same direction"
    );
    assert!(placed(&h.fake_b).is_empty());
    // Flip the books so the signal is BuyA (the closing
    // direction): it must still fire.
    for b in [
        book(
            "hyperliquid",
            "BTC",
            &[(89990.0, 1.0)],
            &[(90000.0, 1.0)],
            now + 1,
        ),
        book(
            "entropy",
            "io:BTC",
            &[(91000.0, 1.0)],
            &[(91010.0, 1.0)],
            now + 1,
        ),
    ] {
        h.streams
            .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
    }
    run_round(&h.deps, now + 1).await;
    assert_eq!(placed(&h.fake_a).len(), 1, "closing fire still allowed");
    assert_eq!(placed(&h.fake_a)[0].side, "buy");
}

#[tokio::test]
async fn three_consecutive_misses_trigger_cooldown_until_elapsed() {
    let now = now_ms();
    let h = harness(now).await;
    // Configure fake adapters to return terminal Canceled (0 fill) on IOC misses.
    h.fake_a
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    h.fake_b
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let mut input = testkit::input();
    input.id = Some(h.inst_id.clone());
    input.params.cooldown_sec = 10.0;
    crate::strategy::save_strategy(&h.deps.db, &h.deps.exec.sync, input)
        .expect("save cooldown");
    invalidate_strategy_cache(&h.deps.db);

    let push_fresh = |ts: i64| {
        for b in [
            book("hyperliquid", "BTC", &[(91000.0, 1.0)], &[(91010.0, 1.0)], ts),
            book("entropy", "io:BTC", &[(89990.0, 1.0)], &[(90000.0, 1.0)], ts),
        ] {
            h.streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        let map = h.deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        for acc in ["acc-a", "acc-b"] {
            if let Some(l) = m.get_mut(acc) {
                l.ts = ts;
            }
        }
    };

    // 3 consecutive zero-fill IOC misses on fresh books trigger 10s cooldown.
    for i in 0..3 {
        let ts = now + i * 200;
        if i > 0 {
            push_fresh(ts);
        }
        run_round(&h.deps, ts).await;
        set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Canceled);
    }
    assert_eq!(placed(&h.fake_a).len(), 3, "3 misses fired");

    // +2s after 3rd miss: still inside 10s cooldown.
    let t_cool = now + 2_400;
    push_fresh(t_cool);
    run_round(&h.deps, t_cool).await;
    assert_eq!(placed(&h.fake_a).len(), 3, "blocked by 3-strike cooldown");
    assert!(
        last_skip(&h.deps, &h.inst_id).contains("策略冷却中"),
        "skip reason mentions cooldown: {}",
        last_skip(&h.deps, &h.inst_id)
    );

    // +10.5s after 3rd miss: cooldown elapsed, fires again.
    let t_after = now + 11_000;
    push_fresh(t_after);
    run_round(&h.deps, t_after).await;
    assert_eq!(placed(&h.fake_a).len(), 4, "fires again after 10s cooldown");
}

/// Auto `spread` single-pass executable selection:
/// Candidate A (`THIN`) has a huge L1 spike (+25 bps) but only 0.01 depth
/// (fails `min_notional = 10`). Candidate B (`DEEP`) has a real executable
/// +12 bps edge with ample depth. Auto mode must skip `THIN`, select `DEEP`,
/// apply its auto p90 bands, and return precomputed intents directly.
#[tokio::test]
async fn auto_spread_selects_executable_candidate_over_thin_l1_spike() {
    let now = now_ms();
    let h = harness(now).await;
    h.deps.exec.catalog.store(
        "hyperliquid",
        vec![
            auto_test_row("hyperliquid", "THIN", "THIN", 100.25, 100.30, Some(10.0)),
            auto_test_row("hyperliquid", "DEEP", "DEEP", 100.12, 100.15, Some(10.0)),
        ],
    );
    h.deps.exec.catalog.store(
        "entropy",
        vec![
            auto_test_row("entropy", "io:THIN", "THIN", 99.95, 100.00, Some(10.0)),
            auto_test_row("entropy", "io:DEEP", "DEEP", 99.95, 100.00, Some(10.0)),
        ],
    );

    // Seed 35 minutes of calm history (midline ~ 0, p90 band ~ 3 bps) for both.
    {
        let conn = h.deps.db.lock();
        let base_min = now / 60_000 * 60_000;
        for sym in ["THIN", "DEEP"] {
            let pk = format!("hyperliquid|{sym}|entropy|io:{sym}");
            for i in 0..35 {
                let ts = base_min - (35 - i) * 60_000;
                conn.execute(
                    "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                       premium_open, premium_high, premium_low, premium_close, premium_mean,
                       premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                     VALUES (?1, ?2, 100.0, 100.1, 99.9, 100.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 9.0, 9.0, 30)",
                    rusqlite::params![pk, ts],
                )
                .unwrap();
            }
        }
    }

    for b in [
        // THIN: huge +25 bps L1 spike, but size 0.01 ($1 < min_notional $10).
        book("hyperliquid", "THIN", &[(100.25, 0.01)], &[(100.30, 5.0)], now),
        book("entropy", "io:THIN", &[(99.95, 5.0)], &[(100.00, 5.0)], now),
        // DEEP: real +12 bps edge with 15.0 depth ($1500 >= $1000 single-order notional).
        book("hyperliquid", "DEEP", &[(100.12, 15.0)], &[(100.15, 15.0)], now),
        book("entropy", "io:DEEP", &[(99.95, 15.0)], &[(100.00, 15.0)], now),
    ] {
        h.deps
            .exec
            .streams
            .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
    }

    let mut auto_inst = cached_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .find(|s| s.id == h.inst_id)
        .unwrap();
    auto_inst.mode = "auto".into();
    auto_inst.active_symbol = None;
    auto_inst.leg_a.symbol.clear();
    auto_inst.leg_b.symbol.clear();
    auto_inst.params.persist_sec = 0.0;
    auto_inst.params.fee_bps_a = 0.0;
    auto_inst.params.fee_bps_b = 0.0;
    auto_inst.params.fee_bps_a = 0.0;
    auto_inst.params.fee_bps_b = 0.0;
    auto_inst.params.margin_per_leg_usd = 100.0;

    let resolved = spread::auto_pool::resolve_auto(&h.deps, &auto_inst, now)
        .expect("auto mode must resolve DEEP");
    assert_eq!(resolved.inst.active_symbol.as_deref(), Some("DEEP"));
    assert!(
        resolved.precomputed.is_some(),
        "must return precomputed executable intents directly"
    );
}

async fn setup_asymmetric_dust_close_harness(now: i64) -> crate::strategy::runtime::tests::Harness {
    let h = harness(now).await;
    // Leg A: step 0.01, Leg B: step 0.1 (different step sizes -> lcm = 0.1).
    let mut row_a = auto_test_row("hyperliquid", "BTC", "BTC", 101.0, 101.1, Some(10.0));
    row_a.step_size = Some(0.01);
    let mut row_b = auto_test_row("entropy", "io:BTC", "BTC", 99.9, 100.0, Some(10.0));
    row_b.step_size = Some(0.1);
    h.deps.exec.catalog.store("hyperliquid", vec![row_a]);
    h.deps.exec.catalog.store("entropy", vec![row_b]);

    // A=+2.21 long, B=-2.20 short with Step 3 holding-period dust exemption on the 0.01 diff;
    // books favor SellA/BuyB (+100 bps) to close.
    set_position(&h.deps, "acc-a", "BTC", "long", 2.21);
    set_position(&h.deps, "acc-b", "io:BTC", "short", 2.20);
    h.deps
        .dust_exempt
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(h.inst_id.clone(), ("BTC".to_string(), 0.01));
    for b in [
        book("hyperliquid", "BTC", &[(101.0, 10.0)], &[(101.1, 10.0)], now),
        book("entropy", "io:BTC", &[(99.9, 10.0)], &[(100.0, 10.0)], now),
    ] {
        h.streams
            .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
    }
    h
}

#[tokio::test]
async fn asymmetric_dust_full_close_fills_both_legs_without_rescue() {
    let now = now_ms();
    let h = setup_asymmetric_dust_close_harness(now).await;
    h.fake_a
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-a".to_string(), 1.0);
    h.fake_b
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-b".to_string(), 1.0);

    run_round(&h.deps, now).await;

    let placed_a = placed(&h.fake_a);
    let placed_b = placed(&h.fake_b);
    assert_eq!(placed_a.len(), 1, "leg A must place only 1 close order (no rescue)");
    assert_eq!(placed_b.len(), 1, "leg B must place only 1 close order (no rescue)");
    assert!((placed_a[0].quantity - 2.21).abs() < 1e-12, "A closes exact 2.21");
    assert!((placed_b[0].quantity - 2.20).abs() < 1e-12, "B closes exact 2.20");
    assert_eq!(placed_a[0].side, "sell");
    assert_eq!(placed_b[0].side, "buy");
    assert!(placed_a[0].reduce_only);
    assert!(placed_b[0].reduce_only);

    let last_err = h
        .deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&h.inst_id)
        .and_then(|s| s.last_error.clone());
    assert!(last_err.is_none(), "unexpected last_error: {last_err:?}");
}

#[tokio::test]
async fn asymmetric_dust_full_close_partial_fill_rescues_exact_unfill_and_zero_fill_skips_rescue() {
    let now = now_ms();
    // Case 1: A fills 2.21 (100%), B fills 1.20 out of 2.20 -> rescue exactly 1.00 on B (not 1.01).
    let h = setup_asymmetric_dust_close_harness(now).await;
    h.fake_a
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-a".to_string(), 1.0);
    h.fake_b
        .fill_fraction
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert("acc-b".to_string(), 1.20 / 2.20);

    run_round(&h.deps, now).await;

    let placed_a = placed(&h.fake_a);
    let placed_b = placed(&h.fake_b);
    assert_eq!(placed_a.len(), 1, "leg A fully closed, no rescue on A");
    assert!((placed_a[0].quantity - 2.21).abs() < 1e-12);
    assert!(placed_b.len() >= 2, "leg B must place close + exact unfill rescue");
    assert!((placed_b[0].quantity - 2.20).abs() < 1e-12);
    assert_eq!(placed_b[1].side, "buy");
    assert!(placed_b[1].reduce_only);
    assert!(
        (placed_b[1].quantity - 1.00).abs() < 1e-12,
        "B rescue qty must be 1.00, got {}",
        placed_b[1].quantity
    );

    // Case 2: Both legs 0-fill IOC cancel -> must NOT trigger a 0.01 dust rescue.
    let h0 = setup_asymmetric_dust_close_harness(now).await;
    h0.fake_a
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    h0.fake_b
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);

    run_round(&h0.deps, now).await;

    let p0_a = placed(&h0.fake_a);
    let p0_b = placed(&h0.fake_b);
    assert_eq!(p0_a.len(), 1, "zero-fill must not rescue leg A");
    assert_eq!(p0_b.len(), 1, "zero-fill must not rescue leg B");
    assert!((p0_a[0].quantity - 2.21).abs() < 1e-12);
    assert!((p0_b[0].quantity - 2.20).abs() < 1e-12);
}

#[tokio::test]
async fn http_429_pause_blocks_open_but_never_blocks_reduce_only_close() {
    let now = 1_700_000_010_000i64;
    let h = setup_asymmetric_dust_close_harness(now).await;
    // Simulate an active HTTP 429 rate-limit pause on leg A's exchange.
    {
        let mut g = h.deps.spread_guard.lock().unwrap();
        g.pause_rate_limit("hyperliquid", now);
    }
    // Harness holds Long A (+2.21) / Short B (-2.20) with a closing SellA signal.
    // Closing MUST NOT be blocked by the 429 pause.
    run_round(&h.deps, now).await;
    assert_eq!(
        placed(&h.fake_a).len(),
        1,
        "429 pause must never block reduce_only close on leg A"
    );
    assert_eq!(
        placed(&h.fake_b).len(),
        1,
        "429 pause must never block reduce_only close on leg B"
    );
    assert!(placed(&h.fake_a)[0].reduce_only);
    assert!(placed(&h.fake_b)[0].reduce_only);
}

#[tokio::test]
async fn non_terminal_open_or_partial_order_triggers_immediate_reconcile() {
    let now = 1_700_000_020_000i64;
    let h = setup_asymmetric_dust_close_harness(now).await;
    // Leg A returns Open (fill_fraction = 0.0, ioc_miss_canceled = false), Leg B fills 1.0 ->
    // engine MUST invoke `reconcile_pair_immediately` (authoritative REST position fetch).
    h.fake_a
        .fill_fraction
        .lock()
        .unwrap()
        .insert("acc-a".to_string(), 0.0);
    run_round(&h.deps, now).await;
    let calls = h
        .fake_a
        .rest_position_calls
        .load(std::sync::atomic::Ordering::SeqCst);
    assert!(
        calls > 0,
        "OrderStatus::Open must trigger immediate reconciliation instead of being skipped"
    );
}

proptest::proptest! {
    /// P0-6 / de38149 invariant: `close_rescue_amounts` always aligns post-rescue
    /// remaining positions exactly across arbitrary asymmetric dust sizes and partial fills.
    #[test]
    fn prop_asymmetric_close_rescue_conserves_hedge(
        base_units in 10u32..500,
        dust_a_units in 0u32..9,
        fill_a_units in 0u32..509,
        fill_b_steps in 0u32..50,
    ) {
        use rust_decimal::Decimal;
        let ia_q = Decimal::new((base_units * 10 + dust_a_units) as i64, 2);
        let ib_q = Decimal::new(base_units as i64, 1);
        let fa = Decimal::new(fill_a_units.min(base_units * 10 + dust_a_units) as i64, 2);
        let fb = Decimal::new(fill_b_steps.min(base_units) as i64, 1);
        let (ra, rb) = super::engine::close_rescue_amounts(ia_q, ib_q, fa, fb);
        if fa.is_zero() && fb.is_zero() {
            proptest::prop_assert!(ra.is_zero() && rb.is_zero());
        } else {
            let rem_a = ia_q - fa - ra;
            let rem_b = ib_q - fb - rb;
            proptest::prop_assert!(rem_a >= Decimal::ZERO && rem_b >= Decimal::ZERO);
            proptest::prop_assert_eq!(rem_a, rem_b);
        }
    }
}


mod prop_tests {
    use proptest::prelude::*;

    use crate::strategy::spread::signal::{evaluate_detailed, LegMarket, SpreadState};
    use crate::strategy::spread::{evaluate, BookSnapshot, MarketSpec};
    use crate::strategy::testkit;

    fn make_spec(step: f64, tick: f64) -> MarketSpec {
        MarketSpec {
            tick_size: tick,
            step_size: step,
            min_notional: Some(1.0),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn prop_spread_closing_cap_dust_and_worst_px_notional(
            margin in 20.0f64..500.0,
            lev in 1.0f64..5.0,
            base_px in 50.0f64..500.0,
            net_qty in 0.05f64..50.0,
        ) {
            let spec_a = make_spec(0.01, 0.01);
            let spec_b = make_spec(0.01, 0.01);

            let ask_b1 = base_px;
            let ask_b2 = base_px * 1.0005;
            let bid_a1 = base_px * 1.0040;
            let bid_a2 = base_px * 1.0035;
            let book_a = BookSnapshot {
                bids: vec![(bid_a1, 100.0), (bid_a2, 500.0)],
                asks: vec![(bid_a1 * 1.0002, 100.0)],
                last_update_ms: 10_000,
            };
            let book_b = BookSnapshot {
                bids: vec![(ask_b1 * 0.9998, 100.0)],
                asks: vec![(ask_b1, 100.0), (ask_b2, 500.0)],
                last_update_ms: 10_000,
            };

            let mut p = testkit::params();
            p.margin_per_leg_usd = margin;
            p.leverage_a = lev;
            p.leverage_b = lev;
            p.upper_bps = 10.0;
            p.lower_bps = 10.0;
            p.midline_bps = 0.0;
            p.persist_sec = 0.0;
            p.take_fraction = 1.0;

            let mut st = SpreadState::default();
            if let Some(intents) = evaluate(LegMarket { book: &book_a, spec: &spec_a }, LegMarket { book: &book_b, spec: &spec_b }, &p, &mut st, net_qty, 10_000) {
                let qty = intents[0].quantity;
                prop_assert!(qty <= net_qty + 1e-9, "closing qty {qty} exceeded net_qty {net_qty}");
            }

            let mut st_open = SpreadState::default();
            if let Some(intents) = evaluate(LegMarket { book: &book_a, spec: &spec_a }, LegMarket { book: &book_b, spec: &spec_b }, &p, &mut st_open, 0.0, 10_000) {
                let qty = intents[0].quantity;
                prop_assert!(qty * ask_b1 <= margin * lev + 1e-6);
            }

            let mut st_dust = SpreadState::default();
            let dust_res = evaluate(LegMarket { book: &book_a, spec: &spec_a }, LegMarket { book: &book_b, spec: &spec_b }, &p, &mut st_dust, 0.004, 10_000);
            prop_assert!(dust_res.is_some(), "sub-step dust must not suppress opening order");
        }

        #[test]
        fn prop_spread_close_no_tail_dust_and_full_dust_clear(
            base_px in 50.0f64..300.0,
            min_notional in 5.0f64..25.0,
            pos_steps in 1u32..80,
            depth_steps in 1u32..100,
        ) {
            let step = 0.01;
            let spec_a = MarketSpec {
                tick_size: 0.01,
                step_size: step,
                min_notional: Some(min_notional),
            };
            let spec_b = MarketSpec {
                tick_size: 0.01,
                step_size: step,
                min_notional: Some(min_notional),
            };
            let net_qty = (pos_steps as f64) * step;
            let depth = (depth_steps as f64) * step;
            let ask_b = base_px;
            let bid_a = base_px * 1.005;
            let book_a = BookSnapshot {
                bids: vec![(bid_a, depth)],
                asks: vec![(bid_a * 1.0002, depth)],
                last_update_ms: 10_000,
            };
            let book_b = BookSnapshot {
                bids: vec![(ask_b * 0.9998, depth)],
                asks: vec![(ask_b, depth)],
                last_update_ms: 10_000,
            };
            let mut p = testkit::params();
            p.margin_per_leg_usd = 5.0;
            p.leverage_a = 1.0;
            p.leverage_b = 1.0;
            p.upper_bps = 10.0;
            p.lower_bps = 10.0;
            p.midline_bps = 0.0;
            p.persist_sec = 0.0;
            p.take_fraction = 1.0;

            let mut st = SpreadState::default();
            let res = evaluate(LegMarket { book: &book_a, spec: &spec_a }, LegMarket { book: &book_b, spec: &spec_b }, &p, &mut st, net_qty, 10_000);
            if depth + 1e-12 >= net_qty {
                let intents = res.expect("full close with sufficient depth must fire");
                prop_assert!(
                    (intents[0].quantity - net_qty).abs() < 1e-9,
                    "full close must equal net_qty {net_qty}, got {}",
                    intents[0].quantity
                );
            } else if let Some(intents) = res {
                let qty = intents[0].quantity;
                let rem = net_qty - qty;
                prop_assert!(qty <= depth + 1e-9);
                prop_assert!(qty * ask_b + 1e-6 >= min_notional);
                prop_assert!(qty * bid_a + 1e-6 >= min_notional);
                prop_assert!(
                    rem < 1e-9 || (rem * ask_b + 1e-6 >= min_notional && rem * bid_a + 1e-6 >= min_notional),
                    "partial close left dust remainder rem={rem} at px={ask_b} < min={min_notional}"
                );
            }
        }

        #[test]
        fn prop_spread_adding_never_exceeds_max_pos_usd(
            margin in 10.0f64..500.0,
            lev_a in 1.0f64..20.0,
            lev_b in 1.0f64..20.0,
            slice_frac in 0.1f64..=1.0,
            fill_frac in 0.0f64..0.95,
            px in 20.0f64..200.0,
        ) {
            let mut p = testkit::input().params;
            p.margin_per_leg_usd = margin;
            p.leverage_a = lev_a;
            p.leverage_b = lev_b;
            p.order_slice_frac = slice_frac;
            p.upper_bps = 5.0;
            p.lower_bps = 5.0;
            p.fee_bps_a = 0.0;
            p.fee_bps_b = 0.0;
            p.persist_sec = 0.0;
            p.take_fraction = 1.0;

            let eff_lev = lev_a.min(lev_b);
            let max_pos_usd = margin * eff_lev;
            let open_qty = (max_pos_usd * fill_frac) / px;

            let book_a = BookSnapshot {
                bids: vec![(px * 0.999, 1000.0)],
                asks: vec![(px, 1000.0)],
                last_update_ms: 1000,
            };
            let book_b = BookSnapshot {
                bids: vec![(px * 1.01, 1000.0)],
                asks: vec![(px * 1.011, 1000.0)],
                last_update_ms: 1000,
            };
            let spec = make_spec(0.01, 0.01);
            let mut st = SpreadState::default();
            if let Some(intents) = evaluate(LegMarket { book: &book_a, spec: &spec }, LegMarket { book: &book_b, spec: &spec }, &p, &mut st, open_qty, 1000) {
                let added = intents[0].quantity;
                let total_notional = (open_qty + added) * px;
                prop_assert!(total_notional <= max_pos_usd + 1e-4);
            }
        }

        #[test]
        fn p7_17_holding_negative_p90_never_closes_at_loss_or_adds_at_zero_net(
            raw_p90 in -20.0f64..=0.0f64,
            min_gate in 2.0f64..=12.0f64,
        ) {
            let spec = MarketSpec {
                tick_size: 0.01,
                step_size: 0.01,
                min_notional: Some(5.0),
            };
            let mut p = testkit::input().params;
            p.midline_bps = 0.0;
            p.fee_bps_a = 0.0;
            p.fee_bps_b = 0.0;
            p.persist_sec = 0.0;
            p.margin_per_leg_usd = 500.0;
            p.leverage_a = 1.0;
            p.leverage_b = 1.0;
            p.order_slice_frac = 0.5;
            p.inventory_scale_bps = 0.0;
            p.auto_min_upper_bps = min_gate;
            p.auto_min_lower_bps = min_gate;

            p.upper_bps = raw_p90;
            p.lower_bps = raw_p90;
            let a_loss_close = BookSnapshot {
                bids: vec![(99.99, 10.0)],
                asks: vec![(100.00, 10.0)],
                last_update_ms: 1_000,
            };
            let b_loss_close = BookSnapshot {
                bids: vec![(99.99, 10.0)],
                asks: vec![(100.00, 10.0)],
                last_update_ms: 1_000,
            };
            let mut st = SpreadState::default();
            prop_assert!(
                evaluate_detailed(LegMarket { book: &a_loss_close, spec: &spec }, LegMarket { book: &b_loss_close, spec: &spec }, &p, &mut st, 1.0, 1_000)
                    .is_none(),
                "negative upper_bps ({raw_p90}) must never trigger a losing close"
            );

            p.upper_bps = raw_p90.max(min_gate);
            p.lower_bps = raw_p90.max(min_gate);
            let a_tiny_add = BookSnapshot {
                bids: vec![(99.99, 10.0)],
                asks: vec![(100.00, 10.0)],
                last_update_ms: 1_000,
            };
            let b_tiny_add = BookSnapshot {
                bids: vec![(100.005, 10.0)],
                asks: vec![(100.015, 10.0)],
                last_update_ms: 1_000,
            };
            let mut st2 = SpreadState::default();
            let got_tiny = evaluate_detailed(
                LegMarket { book: &a_tiny_add, spec: &spec },
                LegMarket { book: &b_tiny_add, spec: &spec },
                &p,
                &mut st2,
                1.0,
                1_000,
            );
            prop_assert!(got_tiny.is_none());
        }
    }
}

