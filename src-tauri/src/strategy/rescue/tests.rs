use super::*;
use crate::core::types::{AccountLive, LivePosition, OrderBook, PriceLevel};
use crate::strategy::testkit::{self, FakeStrategyAdapter};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

fn make_live(
    account_id: &str,
    adapter_id: &str,
    pos: Option<LivePosition>,
    ts: i64,
) -> AccountLive {
    testkit::live_account(account_id, adapter_id, pos.into_iter().collect(), ts)
}

fn orphan_harness(
    now: i64,
) -> (
    RunnerDeps,
    StrategyInstance,
    Arc<FakeStrategyAdapter>,
    Arc<FakeStrategyAdapter>,
) {
    let env = testkit::pair_env(now, testkit::input());
    let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));
    (deps, env.instance, env.fake_a, env.fake_b)
}

fn assert_not_paused_no_error(deps: &RunnerDeps, inst_id: &str) {
    let stats = deps.stats.lock().unwrap();
    if let Some(st) = stats.get(inst_id) {
        assert_ne!(
            st.status_phase.as_deref(),
            Some("paused"),
            "strategy must not be paused: {st:?}"
        );
        assert!(
            st.last_error.is_none(),
            "strategy must have no last_error: {:?}",
            st.last_error
        );
    }
}

#[test]
fn rescue_price_crosses_correct_side_with_slippage() {
    let book = OrderBook {
        adapter_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        bids: vec![PriceLevel(90000.0, 1.0)],
        asks: vec![PriceLevel(90010.0, 1.0)],
        ts: 1000,
    };
    // Buying to close a short crosses the ask (+20 bps).
    let buy_px = crate::execution::aggressive_flatten_price(Some(&book), "buy", 89000.0, 20.0);
    assert!((buy_px - 90010.0 * 1.002).abs() < 1e-9, "{buy_px}");
    assert!(buy_px > book.asks[0].0);

    // Selling to close a long crosses the bid (-20 bps).
    let sell_px = crate::execution::aggressive_flatten_price(Some(&book), "sell", 91000.0, 20.0);
    assert!((sell_px - 90000.0 * 0.998).abs() < 1e-9, "{sell_px}");
    assert!(sell_px < book.bids[0].0);

    // Without a book, falls back to fallback_px with exact directional slippage.
    let buy_fb = crate::execution::aggressive_flatten_price(None, "buy", 89000.0, 20.0);
    assert!((buy_fb - 89000.0 * 1.002).abs() < 1e-9, "{buy_fb}");
    let sell_fb = crate::execution::aggressive_flatten_price(None, "sell", 91000.0, 20.0);
    assert!((sell_fb - 91000.0 * 0.998).abs() < 1e-9, "{sell_fb}");

    // Empty bids/asks fall back to fallback_px.
    let empty_book = OrderBook {
        adapter_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        bids: vec![],
        asks: vec![],
        ts: 1000,
    };
    let buy_empty =
        crate::execution::aggressive_flatten_price(Some(&empty_book), "buy", 89000.0, 10.0);
    assert!((buy_empty - 89000.0 * 1.001).abs() < 1e-9, "{buy_empty}");
    let sell_empty =
        crate::execution::aggressive_flatten_price(Some(&empty_book), "sell", 91000.0, 10.0);
    assert!((sell_empty - 91000.0 * 0.999).abs() < 1e-9, "{sell_empty}");
}

#[tokio::test]
async fn holding_orphan_persistent_flattens_and_disables() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);
    // Leg A holds +0.05 BTC while Leg B is flat (persistent naked leg).
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            make_live(
                "acc-a",
                "hyperliquid",
                Some(LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty: 0.05,
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
        m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
    }
    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        20,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
    assert!(handled, "persistent naked leg must be flattened");
    let placed_a = fake_a.placed.lock().unwrap().clone();
    assert_eq!(placed_a.len(), 1);
    assert_eq!(placed_a[0].symbol, "BTC");
    assert_eq!(placed_a[0].side, "sell");
    assert_eq!(placed_a[0].order_type, "ioc");
    assert!(placed_a[0].reduce_only);
    assert!((placed_a[0].quantity - 0.05).abs() < 1e-12);
    // Bid 90000 * (1 - 10 bps) = 89910.0 (tick=1.0).
    assert_eq!(placed_a[0].price, Some(89910.0));
    assert!(fake_b.placed.lock().unwrap().is_empty());
    let saved = crate::strategy::load_strategies(&deps.db).unwrap();
    assert!(saved[0].enabled, "strategy must remain enabled to keep monitoring after orphan flatten");
    assert_not_paused_no_error(&deps, &inst.id);
    assert!(deps.dust_exempt.lock().unwrap().is_empty());
    assert!(deps.dust_bump_tried.lock().unwrap().is_empty());
}

#[tokio::test]
async fn holding_orphan_transient_zero_recovers_without_flatten() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    // Initially Leg B flashes 0 while Leg A holds +0.05 BTC.
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            make_live(
                "acc-a",
                "hyperliquid",
                Some(LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty: 0.05,
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
        m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
    }
    // Recover Leg B's position during the confirmation delay.
    let live_map = deps.exec.sync.live_map();
    let (handled, _) = tokio::join!(
        check_holding_orphan_with_delay(
            &deps,
            &inst,
            &inst.leg_a,
            &inst.leg_b,
            80,
            RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
        ),
        async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let mut m = live_map.write().unwrap();
            m.insert(
                "acc-b".to_string(),
                make_live(
                    "acc-b",
                    "entropy",
                    Some(LivePosition {
                        symbol: "io:BTC".into(),
                        side: "short".into(),
                        qty: 0.05,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: None,
                        leverage: None,
                        cum_funding_usd: None,
                    }),
                    now,
                ),
            );
        }
    );
    assert!(!handled, "transient zero that recovers must not flatten");
    assert!(fake_a.placed.lock().unwrap().is_empty());
    assert!(fake_b.placed.lock().unwrap().is_empty());
    let saved = crate::strategy::load_strategies(&deps.db).unwrap();
    assert!(saved[0].enabled, "strategy must remain enabled");
    assert_not_paused_no_error(&deps, &inst.id);
    assert!(deps.dust_exempt.lock().unwrap().is_empty());
    assert!(deps.dust_bump_tried.lock().unwrap().is_empty());
}

#[tokio::test]
async fn rescue_orphan_escalates_4_step_slippage_ladder_on_misses() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    // Connected account, 0 fill fraction and IOC misses return Canceled so all 4 IOC ladder steps escalate.
    fake_a
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    deps.exec
        .sync
        .live_map()
        .write()
        .unwrap()
        .insert("acc-a".to_string(), make_live("acc-a", "hyperliquid", None, now));
    let err = rescue_orphan_with_base(&deps.exec, &inst.leg_a, "buy", 0.05, 90000.0, "strategy:test", 10.0)
        .await
        .unwrap_err();
    assert!(err.contains("4 档滑点"), "{err}");
    assert!(err.contains("0.05"), "{err}");
    let placed = fake_a.placed.lock().unwrap().clone();
    assert_eq!(placed.len(), 4, "must escalate through all 4 slippage steps");
    assert!(fake_b.placed.lock().unwrap().is_empty());
    // Exact 4-step sell ladder off 90000 bid: [10, 20, 30, 80] bps -> [89910, 89820, 89730, 89280].
    let expected_prices = [89910.0, 89820.0, 89730.0, 89280.0];
    for (i, (ord, &exp_px)) in placed.iter().zip(expected_prices.iter()).enumerate() {
        assert_eq!(ord.symbol, "BTC", "step {i}");
        assert_eq!(ord.side, "sell", "step {i}");
        assert_eq!(ord.order_type, "ioc", "step {i}");
        assert!(ord.reduce_only, "step {i}");
        assert!((ord.quantity - 0.05).abs() < 1e-12, "step {i} qty={}", ord.quantity);
        assert_eq!(ord.price, Some(exp_px), "step {i} exact ladder price");
    }
    for w in placed.windows(2) {
        assert!(
            w[1].price.unwrap() < w[0].price.unwrap(),
            "sell rescue price must widen downwards: {:?} vs {:?}",
            w[0].price,
            w[1].price
        );
    }
}

#[tokio::test]
async fn rescue_orphan_buy_to_close_escalates_4_step_slippage_ladder() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    fake_a
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    deps.exec
        .sync
        .live_map()
        .write()
        .unwrap()
        .insert("acc-a".to_string(), make_live("acc-a", "hyperliquid", None, now));
    // Closing an original "sell" (short) must place "buy" IOC orders crossing the 90010 ask.
    let err = rescue_orphan_with_base(&deps.exec, &inst.leg_a, "sell", 0.05, 90010.0, "strategy:test", 10.0)
        .await
        .unwrap_err();
    assert!(err.contains("4 档滑点"), "{err}");
    assert!(err.contains("0.05"), "{err}");
    let placed = fake_a.placed.lock().unwrap().clone();
    assert_eq!(placed.len(), 4, "must escalate through all 4 slippage steps");
    assert!(fake_b.placed.lock().unwrap().is_empty());
    // Exact 4-step buy ladder off 90010 ask: [10, 20, 30, 80] bps, ceil to tick 1.0.
    // 90010*1.001=90100.01->90101, *1.002=90190.02->90191, *1.003=90280.03->90281, *1.008=90730.08->90731.
    let expected_prices = [90101.0, 90191.0, 90281.0, 90731.0];
    for (i, (ord, &exp_px)) in placed.iter().zip(expected_prices.iter()).enumerate() {
        assert_eq!(ord.symbol, "BTC", "step {i}");
        assert_eq!(ord.side, "buy", "step {i}");
        assert_eq!(ord.order_type, "ioc", "step {i}");
        assert!(ord.reduce_only, "step {i}");
        assert!((ord.quantity - 0.05).abs() < 1e-12, "step {i} qty={}", ord.quantity);
        assert_eq!(ord.price, Some(exp_px), "step {i} exact ladder price");
    }
    for w in placed.windows(2) {
        assert!(
            w[1].price.unwrap() > w[0].price.unwrap(),
            "buy rescue price must widen upwards: {:?} vs {:?}",
            w[0].price,
            w[1].price
        );
    }
}

#[tokio::test]
async fn holding_orphan_detects_same_direction_double_exposure() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);
    fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            make_live(
                "acc-a",
                "hyperliquid",
                Some(LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty: 0.05,
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
        m.insert(
            "acc-b".to_string(),
            make_live(
                "acc-b",
                "entropy",
                Some(LivePosition {
                    symbol: "io:BTC".into(),
                    side: "long".into(),
                    qty: 0.05,
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
    }
    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        20,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
    assert!(handled, "same-direction exposure must be flattened");
    let pa = fake_a.placed.lock().unwrap().clone();
    let pb = fake_b.placed.lock().unwrap().clone();
    assert_eq!(pa.len(), 1);
    assert_eq!(pb.len(), 1);
    assert_eq!(pa[0].symbol, "BTC");
    assert_eq!(pa[0].side, "sell");
    assert_eq!(pa[0].order_type, "ioc");
    assert!(pa[0].reduce_only);
    assert!((pa[0].quantity - 0.05).abs() < 1e-12);
    assert_eq!(pa[0].price, Some(89910.0));
    assert_eq!(pb[0].symbol, "io:BTC");
    assert_eq!(pb[0].side, "sell");
    assert_eq!(pb[0].order_type, "ioc");
    assert!(pb[0].reduce_only);
    assert!((pb[0].quantity - 0.05).abs() < 1e-12);
    assert_eq!(pb[0].price, Some(89910.0));
    assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    assert_not_paused_no_error(&deps, &inst.id);
}

#[tokio::test]
async fn holding_orphan_aborts_when_rest_shows_hedged_despite_stale_ws_zero() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            make_live(
                "acc-a",
                "hyperliquid",
                Some(LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty: 4.46,
                    entry_price: 36.04,
                    mark_price: 36.04,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
        m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
    }
    *fake_a.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
        symbol: "BTC".into(),
        side: "long".into(),
        qty: 4.46,
        entry_price: 36.04,
        mark_price: 36.04,
        unrealized_pnl: 0.0,
        liquidation_price: None,
        margin_used: None,
        is_isolated: None,
        leverage: None,
        cum_funding_usd: None,
    }]));
    *fake_b.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
        symbol: "io:BTC".into(),
        side: "short".into(),
        qty: 4.46,
        entry_price: 36.10,
        mark_price: 36.04,
        unrealized_pnl: 0.26,
        liquidation_price: None,
        margin_used: None,
        is_isolated: None,
        leverage: None,
        cum_funding_usd: None,
    }]));

    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        10,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
    assert!(!handled, "REST-confirmed hedged position must NEVER be flattened");
    assert_eq!(fake_a.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(fake_b.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(fake_a.placed.lock().unwrap().is_empty());
    assert!(fake_b.placed.lock().unwrap().is_empty());
    assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    assert_not_paused_no_error(&deps, &inst.id);
}

#[tokio::test]
async fn holding_orphan_aborts_when_rest_confirm_fails() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            make_live(
                "acc-a",
                "hyperliquid",
                Some(LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty: 4.46,
                    entry_price: 36.04,
                    mark_price: 36.04,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
        m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
    }
    *fake_a.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
        symbol: "BTC".into(),
        side: "long".into(),
        qty: 4.46,
        entry_price: 36.04,
        mark_price: 36.04,
        unrealized_pnl: 0.0,
        liquidation_price: None,
        margin_used: None,
        is_isolated: None,
        leverage: None,
        cum_funding_usd: None,
    }]));
    *fake_b.rest_positions.lock().unwrap() = Some(Err("timeout".to_string()));

    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        10,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
    assert!(
        handled,
        "H11: REST error must block new opens while aborting blind flatten"
    );
    assert_eq!(fake_a.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert_eq!(fake_b.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert!(fake_a.placed.lock().unwrap().is_empty());
    assert!(fake_b.placed.lock().unwrap().is_empty());
    assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    assert_not_paused_no_error(&deps, &inst.id);
}

#[tokio::test]
async fn holding_orphan_failure_keeps_strategy_enabled_for_auto_retry() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    fake_a
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            make_live(
                "acc-a",
                "hyperliquid",
                Some(LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty: 0.05,
                    entry_price: 90000.0,
                    mark_price: 90000.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
        m.insert("acc-b".to_string(), make_live("acc-b", "entropy", None, now));
    }
    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        10,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
    assert!(handled, "failed flatten must still block new opens on this tick");
    let pa = fake_a.placed.lock().unwrap().clone();
    assert_eq!(pa.len(), 4, "must exhaust all 4 slippage ladder steps on leg A");
    let expected_prices = [89910.0, 89820.0, 89730.0, 89280.0];
    for (ord, &exp_px) in pa.iter().zip(expected_prices.iter()) {
        assert_eq!(ord.symbol, "BTC");
        assert_eq!(ord.side, "sell");
        assert_eq!(ord.order_type, "ioc");
        assert!(ord.reduce_only);
        assert!((ord.quantity - 0.05).abs() < 1e-12);
        assert_eq!(ord.price, Some(exp_px));
    }
    assert!(fake_b.placed.lock().unwrap().is_empty());
    assert!(
        crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled,
        "strategy must stay enabled on flatten failure so subsequent ticks keep retrying"
    );
    assert_not_paused_no_error(&deps, &inst.id);
}

#[test]
fn detect_anomaly_catches_imbalanced_opposite_legs() {
    // Real incident: Arcus +2.2 vs Lighter -187.0 (184.8 naked exposure)
    assert_eq!(
        detect_anomaly(2.2, 0.1, -187.0, 0.1),
        Some(ExposureAnomaly::Imbalanced { a_heavier: false })
    );
    assert_eq!(
        detect_anomaly(187.0, 0.1, -2.2, 0.1),
        Some(ExposureAnomaly::Imbalanced { a_heavier: true })
    );
    // Matched opposite legs stay clean
    assert_eq!(detect_anomaly(187.0, 0.1, -187.0, 0.1), None);
    // Sub-step rounding dust (< step) is ignored
    assert_eq!(detect_anomaly(10.0, 0.1, -10.05, 0.1), None);

    // Commit 2bd12cd regression: IEEE-754 f64 subtraction drift must NOT swallow
    // exact step-boundary imbalances (e.g. 0.99 - 0.93 = 0.05999999999999994 < 0.06,
    // and 0.3 - 0.2 = 0.09999999999999998 < 0.1 in f64).
    assert_eq!(exact_excess(0.99, -0.93), 0.06);
    assert_eq!(exact_excess(0.3, -0.2), 0.1);
    assert_eq!(
        detect_anomaly(0.99, 0.06, -0.93, 0.06),
        Some(ExposureAnomaly::Imbalanced { a_heavier: true })
    );
    assert_eq!(
        detect_anomaly(0.3, 0.1, -0.2, 0.1),
        Some(ExposureAnomaly::Imbalanced { a_heavier: true })
    );
    assert_eq!(
        detect_anomaly(-0.2, 0.1, 0.3, 0.1),
        Some(ExposureAnomaly::Imbalanced { a_heavier: false })
    );
    // Both flat (strictly < step via is_order_flat) -> None; one sub-step dust, one >= step -> naked single leg;
    // both >= step with diff < step -> balanced (None).
    assert_eq!(detect_anomaly(0.0004, 0.001, -0.0004, 0.001), None);
    assert_eq!(detect_anomaly(0.0005, 0.001, -0.0005, 0.001), None);
    assert_eq!(
        detect_anomaly(0.0004, 0.001, -0.001, 0.001),
        Some(ExposureAnomaly::AZeroBOpen)
    );
    assert_eq!(
        detect_anomaly(0.001, 0.001, -0.0004, 0.001),
        Some(ExposureAnomaly::BZeroAOpen)
    );
    assert_eq!(
        detect_anomaly(0.0005, 0.001, -0.001, 0.001),
        Some(ExposureAnomaly::AZeroBOpen)
    );
    assert_eq!(detect_anomaly(0.001, 0.001, -0.001, 0.001), None);
    // Same direction (both long or both short) -> SameDirection.
    assert_eq!(
        detect_anomaly(1.0, 0.1, 1.0, 0.1),
        Some(ExposureAnomaly::SameDirection)
    );
    assert_eq!(
        detect_anomaly(-1.0, 0.1, -0.5, 0.1),
        Some(ExposureAnomaly::SameDirection)
    );
}

#[test]
fn close_rescue_amounts_exact_asymmetric_unit_cases() {
    let d = |s: &str| s.parse::<Decimal>().unwrap();
    // Both zero fills -> (0, 0) regardless of asymmetric intended sizes.
    assert_eq!(
        close_rescue_amounts(d("1.5"), d("0.8"), d("0"), d("0")),
        (d("0"), d("0"))
    );
    // Symmetric intended close, only leg A filled -> leg B must close the full unfill diff.
    assert_eq!(
        close_rescue_amounts(d("1.0"), d("1.0"), d("1.0"), d("0")),
        (d("0"), d("1.0"))
    );
    // Asymmetric intended close (0.99 vs 0.93) with partial fills (0.50 vs 0.20):
    // unfill_a = 0.49, unfill_b = 0.73 -> rescue_b = 0.24 so remaining (0.49, 0.49) align.
    assert_eq!(
        close_rescue_amounts(d("0.99"), d("0.93"), d("0.50"), d("0.20")),
        (d("0"), d("0.24"))
    );
    // Asymmetric intended close where leg A fills less than leg B:
    // unfill_a = 0.70, unfill_b = 0.10 -> rescue_a = 0.60.
    assert_eq!(
        close_rescue_amounts(d("1.0"), d("0.5"), d("0.3"), d("0.4")),
        (d("0.6"), d("0"))
    );
    // Overfill clamps unfill at 0 without going negative.
    assert_eq!(
        close_rescue_amounts(d("0.5"), d("0.5"), d("0.6"), d("0.2")),
        (d("0"), d("0.3"))
    );
    // Already aligned remainders (unfill_a == unfill_b == 0.2) -> (0, 0).
    assert_eq!(
        close_rescue_amounts(d("0.99"), d("0.93"), d("0.79"), d("0.73")),
        (d("0"), d("0"))
    );
}

#[test]
fn min_notional_rejection_matches_all_venues_and_local() {
    for msg in [
        "Order must have minimum value of $10",
        "Filter failure: MIN_NOTIONAL",
        "code -4164: notional must be no smaller than 5",
        "min_quote_amount not met",
        "order value too low",
        "minOrderNotional violated",
        "below minimum size",
        "订单名义价值低于该标的最小值 $10",
    ] {
        assert!(execution::is_min_notional_rejection(msg), "should match: {msg}");
    }
    assert!(!execution::is_min_notional_rejection("request timed out"));
    assert!(!execution::is_min_notional_rejection("insufficient margin"));
}

#[tokio::test]
async fn dust_step_1_min_notional_falls_back_to_step_2_lighter_top_up() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    // Leg A has $10 min_notional; Leg B has $5 min_notional (e.g. Arcus).
    // Excess 0.06 @ $100 = $6 -> rejected on Leg A (< $10), succeeds on Leg B (>= $5).
    *fake_a.min_notional_usd.lock().unwrap() = Some(10.0);
    fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
    let mut row_b = deps
        .exec
        .catalog
        .get_exact("entropy", "io:BTC")
        .expect("io:BTC row");
    row_b.min_notional = Some(5.0);
    deps.exec.catalog.store(
        "entropy",
        vec![crate::core::market::MarketInfo::assemble(
            &row_b,
            &crate::core::market::Quote::default(),
        )],
    );
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            make_live(
                "acc-a",
                "hyperliquid",
                Some(LivePosition {
                    symbol: "BTC".into(),
                    side: "short".into(),
                    qty: 0.99,
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
        m.insert(
            "acc-b".to_string(),
            make_live(
                "acc-b",
                "entropy",
                Some(LivePosition {
                    symbol: "io:BTC".into(),
                    side: "long".into(),
                    qty: 0.93,
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
    }
    // Inject 100.0 books so IOC pricing is ~$100 (0.06 * 101 = $6.06).
    deps.exec.streams.inject_book(
        &("hyperliquid".into(), "BTC".into()),
        OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );
    deps.exec.streams.inject_book(
        &("entropy".into(), "io:BTC".into()),
        OrderBook {
            adapter_id: "entropy".into(),
            symbol: "io:BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );

    let handled = check_holding_orphan_with_delay(
        &deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        10,
        RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 },
    )
    .await;
    assert!(!handled, "Step 2 lighter-leg top-up succeeded, should unblock strategy");
    // Leg A stopped at step 1 (1 reduce_only buy attempt, NOT 4 ladder steps!).
    let pa = fake_a.placed.lock().unwrap().clone();
    assert_eq!(pa.len(), 1);
    assert_eq!(pa[0].symbol, "BTC");
    assert_eq!(pa[0].side, "buy");
    assert_eq!(pa[0].order_type, "ioc");
    assert!(pa[0].reduce_only);
    assert!((pa[0].quantity - 0.06).abs() < 1e-12);
    assert_eq!(pa[0].price, Some(101.0));
    // Leg B placed 1 same-direction buy (reduce_only = false) for exact Decimal excess 0.06.
    let pb = fake_b.placed.lock().unwrap().clone();
    assert_eq!(pb.len(), 1);
    assert_eq!(pb[0].symbol, "io:BTC");
    assert_eq!(pb[0].side, "buy");
    assert_eq!(pb[0].order_type, "ioc");
    assert!(!pb[0].reduce_only);
    assert!((pb[0].quantity - 0.06).abs() < 1e-12);
    assert_eq!(pb[0].price, Some(101.0));
    assert!(deps.dust_exempt.lock().unwrap().is_empty());
    assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    assert_not_paused_no_error(&deps, &inst.id);
}

#[tokio::test]
async fn dust_step_3_exempts_both_min_notional_and_retriggers_on_growth() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    *fake_a.min_notional_usd.lock().unwrap() = Some(10.0);
    *fake_b.min_notional_usd.lock().unwrap() = Some(10.0);
    deps.exec.streams.inject_book(
        &("hyperliquid".into(), "BTC".into()),
        OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );
    deps.exec.streams.inject_book(
        &("entropy".into(), "io:BTC".into()),
        OrderBook {
            adapter_id: "entropy".into(),
            symbol: "io:BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            make_live(
                "acc-a",
                "hyperliquid",
                Some(LivePosition {
                    symbol: "BTC".into(),
                    side: "short".into(),
                    qty: 0.99,
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
        m.insert(
            "acc-b".to_string(),
            make_live(
                "acc-b",
                "entropy",
                Some(LivePosition {
                    symbol: "io:BTC".into(),
                    side: "long".into(),
                    qty: 0.98,
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
    }
    let policy = RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 };

    // Round 1: Step 1 (leg A) fails min-notional -> Step 2 (leg B) fails min-notional -> Step 3 exempts & returns false.
    let h1 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(!h1, "Step 3 exemption must not block strategy");
    {
        let ex = deps.dust_exempt.lock().unwrap();
        let (sym, amt) = ex.get(&inst.id).expect("dust_exempt entry must be recorded");
        assert_eq!(sym, "BTC");
        assert!((*amt - 0.01).abs() < 1e-12, "exempt excess={amt}");
    }
    let pa1 = fake_a.placed.lock().unwrap().clone();
    let pb1 = fake_b.placed.lock().unwrap().clone();
    assert_eq!(pa1.len(), 1);
    assert_eq!(pa1[0].side, "buy");
    assert!(pa1[0].reduce_only);
    assert!((pa1[0].quantity - 0.01).abs() < 1e-12);
    assert_eq!(pa1[0].price, Some(101.0));
    // Non-reduce_only top-up ($1.01 < $10 catalog min_notional) is rejected locally before hitting venue B.
    assert!(pb1.is_empty(), "local min_notional guard must reject leg B top-up before venue submission");
    let rest_a_1 = fake_a.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst);
    let rest_b_1 = fake_b.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(rest_a_1, 1);
    assert_eq!(rest_b_1, 1);
    assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    assert_not_paused_no_error(&deps, &inst.id);

    // Round 2: Pre-REST fast path returns false with ZERO new REST calls and ZERO new orders!
    let h2 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(!h2);
    assert_eq!(
        fake_a.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst),
        rest_a_1,
        "exempted dust must bypass REST fetch on leg A"
    );
    assert_eq!(
        fake_b.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst),
        rest_b_1,
        "exempted dust must bypass REST fetch on leg B"
    );
    assert_eq!(fake_a.placed.lock().unwrap().len(), 1);
    assert!(fake_b.placed.lock().unwrap().is_empty());

    // Round 3: Excess grows from 0.01 to 0.05 -> must re-trigger Step 1 & Step 2 and update exemption to 0.05!
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.get_mut("acc-a").unwrap().positions[0].qty = 1.03;
    }
    let h3 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(!h3, "grown excess still < $10 re-exempts without blocking");
    let pa3 = fake_a.placed.lock().unwrap().clone();
    let pb3 = fake_b.placed.lock().unwrap().clone();
    assert_eq!(pa3.len(), 2, "grown excess must re-trigger Step 1 on leg A");
    assert_eq!(pa3[1].side, "buy");
    assert!(pa3[1].reduce_only);
    assert!((pa3[1].quantity - 0.05).abs() < 1e-12);
    assert_eq!(pa3[1].price, Some(101.0));
    assert!(pb3.is_empty(), "grown excess ($5.05 < $10) still blocked locally on leg B before venue submission");
    {
        let ex = deps.dust_exempt.lock().unwrap();
        let (sym, amt) = ex.get(&inst.id).expect("dust_exempt entry must be updated");
        assert_eq!(sym, "BTC");
        assert!((*amt - 0.05).abs() < 1e-12, "updated exempt excess={amt}");
    }
    assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    assert_not_paused_no_error(&deps, &inst.id);
}

#[tokio::test]
async fn dust_step_5_bump_and_flatten_runs_once_and_guards_zero_fill() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    *fake_b.min_notional_usd.lock().unwrap() = Some(10.0);
    // Simulate 0-fill IOC on bump -> must NOT send enlarged flatten order, must pause & record last_error, and must NOT loop!
    fake_b
        .ioc_miss_canceled
        .store(true, std::sync::atomic::Ordering::Relaxed);
    deps.exec.streams.inject_book(
        &("entropy".into(), "io:BTC".into()),
        OrderBook {
            adapter_id: "entropy".into(),
            symbol: "io:BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert("acc-a".to_string(), make_live("acc-a", "hyperliquid", None, now));
        m.insert(
            "acc-b".to_string(),
            make_live(
                "acc-b",
                "entropy",
                Some(LivePosition {
                    symbol: "io:BTC".into(),
                    side: "long".into(),
                    qty: 0.01,
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
    }
    let policy = RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 };
    let h1 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(h1, "Step 5 failure must block tick");
    // Placed: 1 reduce_only attempt (rejected min-notional) + 1 bump attempt (0 fill) = 2 orders, NO enlarged flatten!
    let pb = fake_b.placed.lock().unwrap().clone();
    assert_eq!(pb.len(), 2, "must place Step 4 reduce_only + Step 5 bump only: {pb:?}");
    assert_eq!(pb[0].side, "sell");
    assert_eq!(pb[0].order_type, "ioc");
    assert!(pb[0].reduce_only);
    assert!((pb[0].quantity - 0.01).abs() < 1e-12);
    assert_eq!(pb[0].price, Some(99.0));
    assert_eq!(pb[1].side, "buy");
    assert_eq!(pb[1].order_type, "ioc");
    assert!(!pb[1].reduce_only);
    // target_notional = 10.0 * 1.15 = 11.5; bump_px = 100.1 * 1.001 = 100.2001; align_up(11.5/100.2001, 0.001) = 0.115.
    assert!((pb[1].quantity - 0.115).abs() < 1e-12, "bump qty={}", pb[1].quantity);
    assert_eq!(pb[1].price, Some(101.0));
    assert!(
        deps.dust_bump_tried
            .lock()
            .unwrap()
            .contains_key(&(inst.id.clone(), inst.leg_b.account_id.clone(), "IO:BTC".to_string()))
    );
    {
        let stats = deps.stats.lock().unwrap();
        let st = stats.get(&inst.id).expect("stats entry must be created on Step 5 failure");
        assert_eq!(st.status_phase.as_deref(), Some("paused"));
        let err_msg = st.last_error.as_deref().expect("last_error must be populated");
        assert!(err_msg.contains("凑单全平失败"), "{err_msg}");
        assert!(err_msg.contains("凑单未成交"), "{err_msg}");
    }
    assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);

    let rest_b_after_1 = fake_b.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(rest_b_after_1, 1);

    // Second tick: already tried AND still below min_notional -> ZERO additional orders and ZERO new REST calls!
    let h2 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(h2, "exhausted Step 5 dust must keep blocking tick");
    assert_eq!(fake_b.placed.lock().unwrap().len(), 2);
    assert_eq!(
        fake_b.rest_position_calls.load(std::sync::atomic::Ordering::SeqCst),
        rest_b_after_1,
        "pre-REST fast path must skip REST when dust_bump_tried and still below min_notional"
    );
    assert!(fake_a.placed.lock().unwrap().is_empty());

    // P0-3 regression: if the naked position is now enlarged (>= min_notional, e.g.
    // after a filled Step-5 bump whose flatten failed transiently), `dust_bump_tried`
    // MUST NOT strand it — direct `reduce_only` flatten must still execute!
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-b".to_string(),
            make_live(
                "acc-b",
                "entropy",
                Some(LivePosition {
                    symbol: "io:BTC".into(),
                    side: "long".into(),
                    qty: 0.15, // 0.15 * $100 = $15 >= $10 min_notional
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
    }
    fake_b
        .ioc_miss_canceled
        .store(false, std::sync::atomic::Ordering::Relaxed);
    fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
    let h3 = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(h3, "enlarged flatten tick must return handled=true");
    let b_orders = fake_b.placed.lock().unwrap().clone();
    assert_eq!(
        b_orders.len(),
        3,
        "enlarged naked position (>= min_notional) must be flattened via reduce_only even when dust_bump_tried is set"
    );
    assert_eq!(b_orders[2].side, "sell");
    assert_eq!(b_orders[2].order_type, "ioc");
    assert!(b_orders[2].reduce_only);
    assert!((b_orders[2].quantity - 0.15).abs() < 1e-12);
    assert_eq!(b_orders[2].price, Some(99.0));
    assert!(
        deps.dust_bump_tried.lock().unwrap().is_empty(),
        "successful flatten must clear dust_bump_tried"
    );
    assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
}

#[tokio::test]
async fn dust_step_5_bump_and_flatten_succeeds_and_clears_dust_state() {
    let now = now_ms();
    let (deps, inst, fake_a, fake_b) = orphan_harness(now);
    *fake_b.min_notional_usd.lock().unwrap() = Some(10.0);
    fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
    deps.exec.streams.inject_book(
        &("entropy".into(), "io:BTC".into()),
        OrderBook {
            adapter_id: "entropy".into(),
            symbol: "io:BTC".into(),
            bids: vec![PriceLevel(99.9, 10.0)],
            asks: vec![PriceLevel(100.1, 10.0)],
            ts: now,
        },
    );
    {
        let map = deps.exec.sync.live_map();
        let mut m = map.write().unwrap();
        m.insert("acc-a".to_string(), make_live("acc-a", "hyperliquid", None, now));
        m.insert(
            "acc-b".to_string(),
            make_live(
                "acc-b",
                "entropy",
                Some(LivePosition {
                    symbol: "io:BTC".into(),
                    side: "long".into(),
                    qty: 0.01,
                    entry_price: 100.0,
                    mark_price: 100.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }),
                now,
            ),
        );
    }
    let policy = RescuePolicy { base_slippage_bps: 10.0, leverage_a: 1.0, leverage_b: 1.0 };
    let handled = check_holding_orphan_with_delay(&deps, &inst, &inst.leg_a, &inst.leg_b, 10, policy).await;
    assert!(handled, "Step 5 bump-and-flatten must report handled=true");
    assert!(fake_a.placed.lock().unwrap().is_empty());
    let pb = fake_b.placed.lock().unwrap().clone();
    assert_eq!(pb.len(), 3, "must place Step 4 reduce_only + Step 5 bump + enlarged flatten: {pb:?}");
    // [0] Direct reduce_only attempt rejected for min_notional ($0.99 < $10).
    assert_eq!(pb[0].side, "sell");
    assert_eq!(pb[0].order_type, "ioc");
    assert!(pb[0].reduce_only);
    assert!((pb[0].quantity - 0.01).abs() < 1e-12);
    assert_eq!(pb[0].price, Some(99.0));
    // [1] Same-direction IOC bump of 0.115 BTC @ 101.0 (notional $11.615 >= $10).
    assert_eq!(pb[1].side, "buy");
    assert_eq!(pb[1].order_type, "ioc");
    assert!(!pb[1].reduce_only);
    assert!((pb[1].quantity - 0.115).abs() < 1e-12);
    assert_eq!(pb[1].price, Some(101.0));
    // [2] Enlarged reduce_only flatten of 0.01 + 0.115 = 0.125 BTC @ 99.0 (notional $12.375 >= $10).
    assert_eq!(pb[2].side, "sell");
    assert_eq!(pb[2].order_type, "ioc");
    assert!(pb[2].reduce_only);
    assert!((pb[2].quantity - 0.125).abs() < 1e-12);
    assert_eq!(pb[2].price, Some(99.0));
    // Cleared dust state, strategy remains enabled and NOT paused with no error.
    assert!(deps.dust_bump_tried.lock().unwrap().is_empty());
    assert!(deps.dust_exempt.lock().unwrap().is_empty());
    assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    assert_not_paused_no_error(&deps, &inst.id);
}

#[test]
fn detect_anomaly_catches_asymmetric_step_99pct_naked_exposure() {
    // P0-4 counterexample: step_a=0.01, step_b=1.0, net_a=+0.01, net_b=-1.00
    assert_eq!(
        detect_anomaly(0.01, 0.01, -1.00, 1.0),
        Some(ExposureAnomaly::Imbalanced { a_heavier: false })
    );
}

mod prop_tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use proptest::prelude::*;
    use rust_decimal::prelude::ToPrimitive;
    use rust_decimal::Decimal;

    use crate::core::precision::{is_order_flat, to_decimal};
    use crate::core::types::{LivePosition, OrderBook, OrderInfo, PriceLevel};
    use crate::core::util::now_ms;
    use crate::strategy::rescue::{
        check_holding_orphan_with_delay, close_rescue_amounts, detect_anomaly,
        reconcile_pair_immediately, ExposureAnomaly, RescuePolicy,
    };
    use crate::strategy::runtime::RunnerDeps;
    use crate::strategy::testkit;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn prop_detect_anomaly_complete_classification(
            net_a in -500.0f64..500.0,
            net_b in -500.0f64..500.0,
            step_a in prop_oneof![Just(0.0f64), Just(0.001), Just(0.01), Just(0.1), Just(1.0)],
            step_b in prop_oneof![Just(0.0f64), Just(0.001), Just(0.01), Just(0.1), Just(1.0)],
        ) {
            let flat_a = is_order_flat(net_a, step_a);
            let flat_b = is_order_flat(net_b, step_b);
            let res = detect_anomaly(net_a, step_a, net_b, step_b);

            if flat_a && flat_b {
                prop_assert_eq!(res, None);
            } else if flat_a {
                prop_assert_eq!(res, Some(ExposureAnomaly::AZeroBOpen));
            } else if flat_b {
                prop_assert_eq!(res, Some(ExposureAnomaly::BZeroAOpen));
            } else if net_a * net_b > 0.0 {
                prop_assert_eq!(res, Some(ExposureAnomaly::SameDirection));
            } else {
                // Exact Decimal oracle matching 2bd12cd with zero dead-zone.
                let a_heavier = net_a.abs() > net_b.abs();
                let diff = (to_decimal(net_a.abs()) - to_decimal(net_b.abs()))
                    .abs()
                    .to_f64()
                    .unwrap_or_else(|| (net_a.abs() - net_b.abs()).abs());
                let eff_step = if step_a > 0.0 && step_b > 0.0 {
                    step_a.min(step_b)
                } else if a_heavier {
                    step_a
                } else {
                    step_b
                };
                let tol = eff_step.max(1e-9);
                if diff >= tol {
                    prop_assert_eq!(res, Some(ExposureAnomaly::Imbalanced { a_heavier }));
                } else {
                    prop_assert_eq!(res, None);
                }
            }
        }

        #[test]
        fn prop_detect_anomaly_exact_boundary_precision(
            base_k in 1i64..=500i64,
            delta_steps in -2i64..=2i64,
            a_is_long in any::<bool>(),
            step_scale in prop_oneof![Just(1i64), Just(10i64), Just(100i64), Just(1000i64)],
        ) {
            // Exact decimal step = 1 / step_scale, testing exact step boundaries without f64 drift.
            let step_dec = Decimal::new(1, step_scale.ilog10());
            let step = step_dec.to_f64().unwrap();
            let qty_a_dec = Decimal::from(base_k) * step_dec;
            let qty_b_dec = Decimal::from((base_k + delta_steps).max(1)) * step_dec;
            let net_a = if a_is_long { qty_a_dec.to_f64().unwrap() } else { -qty_a_dec.to_f64().unwrap() };
            let net_b = if a_is_long { -qty_b_dec.to_f64().unwrap() } else { qty_b_dec.to_f64().unwrap() };

            let res = detect_anomaly(net_a, step, net_b, step);
            let exact_diff = (qty_a_dec - qty_b_dec).abs();
            if exact_diff >= step_dec {
                prop_assert_eq!(
                    res,
                    Some(ExposureAnomaly::Imbalanced { a_heavier: qty_a_dec > qty_b_dec })
                );
            } else {
                prop_assert_eq!(res, None);
            }
        }

        #[test]
        fn prop_close_rescue_amounts_conservation(
            ia_units in 0i64..=5_000i64,
            ib_units in 0i64..=5_000i64,
            fa_units in 0i64..=5_500i64,
            fb_units in 0i64..=5_500i64,
            scale_a in 0u32..=4u32,
            scale_b in 0u32..=4u32,
        ) {
            let ia_q = Decimal::new(ia_units, scale_a);
            let ib_q = Decimal::new(ib_units, scale_b);
            let fa = Decimal::new(fa_units, scale_a);
            let fb = Decimal::new(fb_units, scale_b);

            let (ra, rb) = close_rescue_amounts(ia_q, ib_q, fa, fb);

            // Non-negativity & mutual exclusion (at most one leg needs rescue).
            prop_assert!(ra >= Decimal::ZERO && rb >= Decimal::ZERO);
            prop_assert!(!(ra > Decimal::ZERO && rb > Decimal::ZERO));

            if fa <= Decimal::ZERO && fb <= Decimal::ZERO {
                prop_assert_eq!((ra, rb), (Decimal::ZERO, Decimal::ZERO));
            } else {
                let unfill_a = (ia_q - fa).max(Decimal::ZERO);
                let unfill_b = (ib_q - fb).max(Decimal::ZERO);
                // Rescue never exceeds the unfilled remainder on either leg.
                prop_assert!(ra <= unfill_a);
                prop_assert!(rb <= unfill_b);
                // Exact conservation: post-rescue remainders are identically equal.
                prop_assert_eq!(unfill_a - ra, unfill_b - rb);
                // Exact magnitude: total rescue equals |unfill_a - unfill_b|.
                prop_assert_eq!(ra + rb, (unfill_a - unfill_b).abs());
            }

            // Symmetry under leg swap.
            let (ra_swapped, rb_swapped) = close_rescue_amounts(ib_q, ia_q, fb, fa);
            prop_assert_eq!((ra_swapped, rb_swapped), (rb, ra));
        }

        #[test]
        fn prop_rescue_price_directional_crossing_and_ladder_bounds(
            bid in 0.01f64..1_000_000.0,
            spread_bps in 0.0f64..500.0,
            fallback_px in 0.01f64..1_000_000.0,
            raw_base_bps in -50.0f64..200.0,
            has_book in any::<bool>(),
        ) {
            let ask = bid * (1.0 + spread_bps / 10_000.0);
            let book = OrderBook {
                adapter_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                bids: vec![PriceLevel(bid, 1.0)],
                asks: vec![PriceLevel(ask, 1.0)],
                ts: 1000,
            };
            let book_opt = has_book.then_some(&book);
            let base = if raw_base_bps > 0.0 && raw_base_bps.is_finite() {
                raw_base_bps.min(80.0)
            } else {
                10.0
            };
            let ladder = [
                base,
                (base + 10.0).min(80.0),
                (base + 20.0).min(80.0),
                80.0,
            ];

            let buy_ref = if has_book { ask } else { fallback_px };
            let sell_ref = if has_book { bid } else { fallback_px };

            let buy_prices: Vec<f64> = ladder
                .iter()
                .map(|&bps| crate::execution::aggressive_flatten_price(book_opt, "buy", fallback_px, bps))
                .collect();
            let sell_prices: Vec<f64> = ladder
                .iter()
                .map(|&bps| crate::execution::aggressive_flatten_price(book_opt, "sell", fallback_px, bps))
                .collect();

            for (i, &bps) in ladder.iter().enumerate() {
                let exp_buy = buy_ref * (1.0 + bps / 10_000.0);
                let exp_sell = sell_ref * (1.0 - bps / 10_000.0);
                prop_assert!((buy_prices[i] - exp_buy).abs() <= exp_buy.abs() * 1e-12 + 1e-12);
                prop_assert!((sell_prices[i] - exp_sell).abs() <= exp_sell.abs() * 1e-12 + 1e-12);
                // Directional crossing & 80 bps cap bounds.
                prop_assert!(buy_prices[i] >= buy_ref);
                prop_assert!(buy_prices[i] <= buy_ref * 1.008 + buy_ref * 1e-12);
                prop_assert!(sell_prices[i] <= sell_ref);
                prop_assert!(sell_prices[i] >= sell_ref * 0.992 - sell_ref * 1e-12);
                prop_assert!(sell_prices[i] > 0.0);
            }

            // Monotonicity across the 4-step slippage ladder.
            for i in 0..3 {
                prop_assert!(buy_prices[i + 1] >= buy_prices[i]);
                prop_assert!(sell_prices[i + 1] <= sell_prices[i]);
                if ladder[i + 1] > ladder[i] {
                    prop_assert!(buy_prices[i + 1] > buy_prices[i]);
                    prop_assert!(sell_prices[i + 1] < sell_prices[i]);
                }
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        #[test]
        fn prop_rescue_step5_failure_always_pauses(
            on_leg_a in prop::bool::ANY,
            is_long in prop::bool::ANY,
            via_reconcile in prop::bool::ANY,
            dust_qty in 0.001f64..=0.005f64,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let now = now_ms();
                let env = testkit::pair_env(now, testkit::input());
                let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));

                env.fake_a.min_notional_usd.lock().unwrap().replace(500_000.0);
                env.fake_b.min_notional_usd.lock().unwrap().replace(500_000.0);

                let naked_sym = if on_leg_a {
                    env.instance.leg_a.symbol.clone()
                } else {
                    env.instance.leg_b.symbol.clone()
                };
                let pos = LivePosition {
                    symbol: naked_sym.clone(),
                    side: if is_long { "long" } else { "short" }.into(),
                    qty: dust_qty,
                    entry_price: 90_000.0,
                    mark_price: 90_000.0,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                };
                let (pos_a, pos_b) = if on_leg_a {
                    (vec![pos], vec![])
                } else {
                    (vec![], vec![pos])
                };
                env.fake_a.rest_positions.lock().unwrap().replace(Ok(pos_a.clone()));
                env.fake_b.rest_positions.lock().unwrap().replace(Ok(pos_b.clone()));
                {
                    let map = deps.exec.sync.live_map();
                    let mut m = map.write().unwrap();
                    m.insert("acc-a".into(), testkit::live_account("acc-a", "hyperliquid", pos_a, now));
                    m.insert("acc-b".into(), testkit::live_account("acc-b", "entropy", pos_b, now));
                }

                let policy = RescuePolicy {
                    base_slippage_bps: 20.0,
                    leverage_a: 1.0,
                    leverage_b: 1.0,
                };
                if via_reconcile {
                    let dummy_res: Result<OrderInfo, String> = Err("dummy".into());
                    reconcile_pair_immediately(
                        &deps,
                        &env.instance,
                        &env.instance.leg_a,
                        &env.instance.leg_b,
                        &dummy_res,
                        &dummy_res,
                        policy,
                    )
                    .await;
                } else {
                    let handled = check_holding_orphan_with_delay(
                        &deps,
                        &env.instance,
                        &env.instance.leg_a,
                        &env.instance.leg_b,
                        0,
                        policy,
                    )
                    .await;
                    prop_assert!(handled, "Step 5 failure must block tick");
                }

                // Exact pause + last_error + enabled (I3) + single-shot bump state + order counts.
                let stats = deps.stats.lock().unwrap();
                let st = stats.get(&env.instance.id).expect("stats entry must exist");
                prop_assert_eq!(st.status_phase.as_deref(), Some("paused"));
                let err_msg = st.last_error.as_deref().unwrap_or("");
                prop_assert!(err_msg.contains("凑单全平失败"), "unexpected last_error: {err_msg}");
                drop(stats);

                let reloaded = crate::strategy::load_strategies(&deps.db)
                    .unwrap()
                    .into_iter()
                    .find(|s| s.id == env.instance.id)
                    .unwrap();
                prop_assert!(reloaded.enabled, "I3: Step 5 failure must pause status_phase, never disable strategy");
                let naked_acc = if on_leg_a {
                    env.instance.leg_a.account_id.clone()
                } else {
                    env.instance.leg_b.account_id.clone()
                };
                prop_assert!(
                    deps.dust_bump_tried
                        .lock()
                        .unwrap()
                        .contains_key(&(env.instance.id.clone(), naked_acc, naked_sym.to_ascii_uppercase()))
                );

                let (naked_placed, flat_placed) = if on_leg_a {
                    (
                        env.fake_a.placed.lock().unwrap().clone(),
                        env.fake_b.placed.lock().unwrap().clone(),
                    )
                } else {
                    (
                        env.fake_b.placed.lock().unwrap().clone(),
                        env.fake_a.placed.lock().unwrap().clone(),
                    )
                };
                prop_assert!(flat_placed.is_empty(), "flat leg must place 0 orders");
                prop_assert_eq!(naked_placed.len(), 2, "naked leg must attempt reduce_only + bump once");
                let expected_close_side = if is_long { "sell" } else { "buy" };
                let expected_bump_side = if is_long { "buy" } else { "sell" };
                prop_assert_eq!(naked_placed[0].side.as_str(), expected_close_side);
                prop_assert!(naked_placed[0].reduce_only);
                prop_assert_eq!(naked_placed[1].side.as_str(), expected_bump_side);
                prop_assert!(!naked_placed[1].reduce_only);
                Ok(())
            })?;
        }
    }

    #[tokio::test]
    async fn p7_12_naked_dust_bump_failure_sets_paused_and_last_error() {
        let now = now_ms();
        let env = testkit::pair_env(now, testkit::input());
        let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));

        env.fake_a.min_notional_usd.lock().unwrap().replace(100_000.0);
        {
            let map = deps.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".into(),
                testkit::live_account(
                    "acc-a",
                    "hyperliquid",
                    vec![LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.001,
                        entry_price: 90000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 0.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: None,
                        leverage: None,
                        cum_funding_usd: None,
                    }],
                    now,
                ),
            );
            m.insert("acc-b".into(), testkit::live_account("acc-b", "entropy", vec![], now));
        }

        let policy = RescuePolicy {
            base_slippage_bps: 20.0,
            leverage_a: 1.0,
            leverage_b: 1.0,
        };
        let handled = check_holding_orphan_with_delay(
            &deps,
            &env.instance,
            &env.instance.leg_a,
            &env.instance.leg_b,
            0,
            policy,
        )
        .await;
        assert!(handled, "Step 5 failure must block tick");

        let stats = deps.stats.lock().unwrap();
        let st = stats.get(&env.instance.id).expect("strategy stats created");
        assert_eq!(st.status_phase.as_deref(), Some("paused"));
        let err_msg = st.last_error.as_deref().expect("last_error must be populated");
        assert!(err_msg.contains("凑单全平失败"), "{err_msg}");
        drop(stats);

        let pa = env.fake_a.placed.lock().unwrap().clone();
        assert_eq!(pa.len(), 2);
        assert_eq!(pa[0].side, "sell");
        assert!(pa[0].reduce_only);
        assert!((pa[0].quantity - 0.001).abs() < 1e-12);
        assert_eq!(pa[0].price, Some(89820.0));
        assert_eq!(pa[1].side, "buy");
        assert!(!pa[1].reduce_only);
        assert_eq!(pa[1].price, Some(90191.0));
        assert!(env.fake_b.placed.lock().unwrap().is_empty());
        assert!(
            deps.dust_bump_tried
                .lock()
                .unwrap()
                .contains_key(&(env.instance.id.clone(), env.instance.leg_a.account_id.clone(), "BTC".to_string()))
        );
        assert!(crate::strategy::load_strategies(&deps.db).unwrap()[0].enabled);
    }

    // ── Stage 2 Step 3: Formal dual-leg settlement state-machine proptests (I2/I3/I4/NaN/I6) ──

    #[derive(Clone, Debug)]
    enum LegOutcome {
        OkTerminal { status: crate::core::types::OrderStatus, fill: f64 },
        OkNonTerminal { status: crate::core::types::OrderStatus, fill: f64 },
        Err(String),
    }

    fn arb_leg_outcome() -> impl Strategy<Value = LegOutcome> {
        use crate::core::types::OrderStatus;
        prop_oneof![
            3 => (0u32..=100u32).prop_map(|k| LegOutcome::OkTerminal {
                status: OrderStatus::Filled,
                fill: k as f64 * 0.01,
            }),
            2 => Just(LegOutcome::OkTerminal { status: OrderStatus::Canceled, fill: 0.0 }),
            1 => Just(LegOutcome::OkTerminal { status: OrderStatus::Rejected, fill: 0.0 }),
            2 => Just(LegOutcome::OkNonTerminal { status: OrderStatus::Open, fill: 0.0 }),
            1 => (1u32..=50u32).prop_map(|k| LegOutcome::OkNonTerminal {
                status: OrderStatus::PartiallyFilled,
                fill: k as f64 * 0.01,
            }),
            1 => Just(LegOutcome::OkNonTerminal { status: OrderStatus::Unresolved, fill: 0.0 }),
            1 => Just(LegOutcome::Err("Arcus 拒单: FILL_WILL_EXCEED_TRADING_BOUND".to_string())),
            1 => Just(LegOutcome::Err("HTTP 429 rate limit".to_string())),
        ]
    }

    fn outcome_to_result(o: &LegOutcome, oid: &str, sym: &str) -> Result<OrderInfo, String> {
        match o {
            LegOutcome::OkTerminal { status, fill } | LegOutcome::OkNonTerminal { status, fill } => Ok(OrderInfo {
                order_id: oid.to_string(),
                client_order_id: format!("cl-{oid}"),
                exchange_id: "fake".to_string(),
                account_id: "acc".to_string(),
                symbol: sym.to_string(),
                side: "buy".to_string(),
                order_type: "ioc".to_string(),
                quantity: 1.0,
                price: Some(100.0),
                status: *status,
                filled_quantity: *fill,
                remaining_quantity: (1.0 - *fill).max(0.0),
                average_fill_price: (*fill > 0.0).then_some(100.0),
                error: None,
                origin: "strategy:s1".to_string(),
                created_at: 0,
                updated_at: 0,
                trigger_px: None,
                tpsl: None,
                reduce_only: false,
                is_position_tpsl: false,
            }),
            LegOutcome::Err(e) => Err(e.clone()),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn prop_stage2_dual_leg_settlement_invariants_i2_i4_i6(
            oa in arb_leg_outcome(),
            ob in arb_leg_outcome(),
            is_closing in any::<bool>(),
            req_a_steps in 1u32..=100u32,
            req_b_steps in 1u32..=100u32,
        ) {
            use crate::strategy::rescue::{plan_pair_settlement, PairSettlementPlan};

            let req_a = req_a_steps as f64 * 0.01;
            let req_b = req_b_steps as f64 * 0.01;
            let ra = outcome_to_result(&oa, "oid-a", "BTC");
            let rb = outcome_to_result(&ob, "oid-b", "BTC");

            let non_term_a = ra.as_ref().is_ok_and(|i| !i.status.is_terminal());
            let non_term_b = rb.as_ref().is_ok_and(|i| !i.status.is_terminal());

            let plan = plan_pair_settlement(&ra, &rb, is_closing, req_a, req_b);

            // I4: Any non-terminal leg MUST produce CancelThenReconcile canceling
            // EVERY non-terminal leg and ZERO terminal legs.
            if non_term_a || non_term_b {
                prop_assert_eq!(
                    plan,
                    PairSettlementPlan::CancelThenReconcile {
                        cancel_a: non_term_a,
                        cancel_b: non_term_b,
                    }
                );
            } else {
                // I2: Both legs terminal -> NEVER CancelThenReconcile (zero extra cancel/query I/O).
                let fa = ra.as_ref().map(|i| i.filled_quantity.max(0.0)).unwrap_or(0.0);
                let fb = rb.as_ref().map(|i| i.filled_quantity.max(0.0)).unwrap_or(0.0);
                match plan {
                    PairSettlementPlan::CancelThenReconcile { .. } => {
                        prop_assert!(false, "I2 violated: terminal pair must never plan CancelThenReconcile");
                    }
                    PairSettlementPlan::Aligned => {
                        if !is_closing {
                            prop_assert!((fa - fb).abs() < 1e-9);
                        } else if fa > 0.0 || fb > 0.0 {
                            let unfill_a = (req_a - fa).max(0.0);
                            let unfill_b = (req_b - fb).max(0.0);
                            prop_assert!(
                                (unfill_a - unfill_b).abs() < 1e-9,
                                "Aligned closing pair must have equal unfilled remainders: unfill_a={unfill_a}, unfill_b={unfill_b}"
                            );
                        }
                    }
                    PairSettlementPlan::RescueTerminal { excess_a, excess_b } => {
                        // At most one leg needs rescue; both are non-negative.
                        prop_assert!(excess_a >= 0.0 && excess_b >= 0.0);
                        prop_assert!(!(excess_a > 0.0 && excess_b > 0.0));
                        prop_assert!(excess_a > 0.0 || excess_b > 0.0);
                        // I6: Applying the planned rescue converges net exposure to 0.
                        if !is_closing {
                            let post_a = fa - excess_a;
                            let post_b = fb - excess_b;
                            prop_assert!((post_a - post_b).abs() < 1e-9, "I6 open convergence failed: post_a={post_a}, post_b={post_b}");
                        } else if fa <= req_a + 1e-9 && fb <= req_b + 1e-9 {
                            let rem_a = (req_a - fa - excess_a).max(0.0);
                            let rem_b = (req_b - fb - excess_b).max(0.0);
                            prop_assert!((rem_a - rem_b).abs() < 1e-9, "I6 close convergence failed: rem_a={rem_a}, rem_b={rem_b}");
                        }
                    }
                }
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn prop_stage2_reconcile_nan_safe_and_never_disables_strategy(
            rest_a_ok in any::<bool>(),
            rest_b_ok in any::<bool>(),
            non_term_a in any::<bool>(),
            non_term_b in any::<bool>(),
            pos_a_qty in 0u32..=20u32,
        ) {
            use crate::core::types::OrderStatus;

            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let now = now_ms();
                let env = testkit::pair_env(now, testkit::input());
                let deps = RunnerDeps::new(env.exec.clone(), env.db.clone(), Arc::new(Mutex::new(HashMap::new())));
                let inst = env.instance.clone();
                env.fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);

                let qty_a = pos_a_qty as f64 * 0.01;
                *env.fake_a.rest_positions.lock().unwrap() = Some(if rest_a_ok {
                    Ok(if qty_a > 0.0 {
                        vec![LivePosition {
                            symbol: inst.leg_a.symbol.clone(),
                            side: "long".into(),
                            qty: qty_a,
                            entry_price: 90000.0,
                            mark_price: 90000.0,
                            unrealized_pnl: 0.0,
                            liquidation_price: None,
                            margin_used: None,
                            is_isolated: None,
                            leverage: None,
                            cum_funding_usd: None,
                        }]
                    } else {
                        vec![]
                    })
                } else {
                    Err("simulated REST timeout".into())
                });
                *env.fake_b.rest_positions.lock().unwrap() = Some(if rest_b_ok {
                    Ok(vec![])
                } else {
                    Err("simulated REST timeout".into())
                });

                let mk = |oid: &str, ex: &str, acc: &str, sym: &str, non_term: bool| {
                    Ok(OrderInfo {
                        order_id: oid.into(),
                        client_order_id: format!("cl-{oid}"),
                        exchange_id: ex.into(),
                        account_id: acc.into(),
                        symbol: sym.into(),
                        side: "buy".into(),
                        order_type: "ioc".into(),
                        quantity: 0.1,
                        price: Some(90000.0),
                        status: if non_term { OrderStatus::Open } else { OrderStatus::Filled },
                        filled_quantity: if non_term { 0.0 } else { 0.1 },
                        remaining_quantity: if non_term { 0.1 } else { 0.0 },
                        average_fill_price: (!non_term).then_some(90000.0),
                        error: None,
                        origin: format!("strategy:{}", inst.id),
                        created_at: now,
                        updated_at: now,
                        trigger_px: None,
                        tpsl: None,
                        reduce_only: false,
                        is_position_tpsl: false,
                    })
                };
                let ra = mk("oid-a", &inst.leg_a.exchange_id, &inst.leg_a.account_id, &inst.leg_a.symbol, non_term_a);
                let rb = mk("oid-b", &inst.leg_b.exchange_id, &inst.leg_b.account_id, &inst.leg_b.symbol, non_term_b);

                reconcile_pair_immediately(
                    &deps,
                    &inst,
                    &inst.leg_a,
                    &inst.leg_b,
                    &ra,
                    &rb,
                    RescuePolicy { base_slippage_bps: 20.0, leverage_a: 5.0, leverage_b: 5.0 },
                )
                .await;

                // I4: exact non-terminal cancellation check
                let cancels_a = env.fake_a.cancels.lock().unwrap().len();
                let cancels_b = env.fake_b.cancels.lock().unwrap().len();
                prop_assert_eq!(cancels_a > 0, non_term_a);
                prop_assert_eq!(cancels_b > 0, non_term_b);

                // NaN-safe + exact rescue verification on authoritative REST outcomes.
                let placed_a = env.fake_a.placed.lock().unwrap().clone();
                let placed_b = env.fake_b.placed.lock().unwrap().clone();
                if !rest_a_ok || !rest_b_ok {
                    prop_assert_eq!(placed_a.len() + placed_b.len(), 0, "NaN-safe violated: rescue placed when REST failed");
                } else if pos_a_qty == 0 {
                    prop_assert_eq!(placed_a.len() + placed_b.len(), 0, "both flat must place 0 rescue orders");
                } else {
                    prop_assert_eq!(placed_a.len(), 1, "naked leg A must be flattened in 1 filled IOC");
                    prop_assert_eq!(placed_b.len(), 0);
                    prop_assert_eq!(placed_a[0].side.as_str(), "sell");
                    prop_assert!(placed_a[0].reduce_only);
                    prop_assert!((placed_a[0].quantity - qty_a).abs() < 1e-12);
                    prop_assert_eq!(placed_a[0].price, Some(89820.0));
                }

                // I3: rescue/reconcile NEVER disables the strategy!
                let reloaded = crate::strategy::load_strategies(&env.db).unwrap().into_iter().find(|s| s.id == inst.id).unwrap();
                prop_assert!(reloaded.enabled, "I3 violated: reconcile_pair_immediately disabled strategy");
                Ok(())
            })?;
        }
    }

    #[test]
    fn audit13_same_dir_bump_success_merges_prior_partial_fill() {
        let base_info = crate::core::types::OrderInfo {
            order_id: "ord-1".to_string(),
            client_order_id: "cloid-1".to_string(),
            exchange_id: "lighter".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "ETH".to_string(),
            side: "sell".to_string(),
            order_type: "market".to_string(),
            quantity: 0.17,
            price: Some(3000.0),
            trigger_px: None,
            tpsl: None,
            status: crate::core::types::OrderStatus::Filled,
            filled_quantity: 0.17, // rem_qty(0.05) + bump_qty(0.12)
            remaining_quantity: 0.0,
            average_fill_price: Some(3000.0),
            error: None,
            origin: "rescue".to_string(),
            created_at: 1,
            updated_at: 1,
            reduce_only: true,
            is_position_tpsl: false,
        };
        // Full flatten after bump: original 1.0 = prior_filled(0.95) + rem_qty(0.05)
        let merged = crate::strategy::rescue::merge_same_dir_bump_success_info(0.95, 0.05, base_info.clone(), 0.01);
        assert!((merged.filled_quantity - 1.0).abs() < 1e-12);
        assert_eq!(merged.remaining_quantity, 0.0);

        // Partial flatten after bump (0.02 still left unflattened):
        let mut partial_info = base_info;
        partial_info.remaining_quantity = 0.02;
        let merged_partial = crate::strategy::rescue::merge_same_dir_bump_success_info(0.95, 0.05, partial_info, 0.01);
        assert!((merged_partial.filled_quantity - 0.98).abs() < 1e-12);
        assert!((merged_partial.remaining_quantity - 0.02).abs() < 1e-12);
    }
}
