use crate::strategy::round_tracker::record_round_close;
use super::*;

use crate::core::types::{LivePosition, OrderBook, OrderStatus};

use crate::data_engine::realtime::RealtimeEngine;


use crate::strategy::round_tracker::record_round_open;

use crate::strategy::spread;

use crate::strategy::testkit::{self, FakeStrategyAdapter};

pub(crate) fn book(
    exchange_id: &str,
    symbol: &str,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    ts: i64,
) -> OrderBook {
    testkit::order_book(exchange_id, symbol, bids, asks, ts)
}

/// Full runner harness: temp db with accounts + catalog rows,
/// fake adapters on both legs, live states, and injected books
/// with a wide (firing) spread. Returns the deps, the instance
/// id, and the two fakes (for assertions).
pub(crate) struct Harness {
    pub(crate) deps: RunnerDeps,
    pub(crate) inst_id: String,
    pub(crate) fake_a: std::sync::Arc<FakeStrategyAdapter>,
    pub(crate) fake_b: std::sync::Arc<FakeStrategyAdapter>,
    pub(crate) streams: Arc<RealtimeEngine>,
}

pub(crate) async fn harness(now: i64) -> Harness {
    let env = testkit::pair_env(now, testkit::input());
    // Wide books: A bid 91000 / B ask 90000 → fires.
    for b in [
        book("hyperliquid", "BTC", &[(91000.0, 1.0)], &[(91010.0, 1.0)], now),
        book("entropy", "io:BTC", &[(89990.0, 1.0)], &[(90000.0, 1.0)], now),
    ] {
        env.exec
            .streams
            .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
    }
    let streams = env.exec.streams.clone();
    let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));
    Harness {
        deps,
        inst_id: env.instance.id,
        fake_a: env.fake_a,
        fake_b: env.fake_b,
        streams,
    }
}

/// Flip every still-open strategy order of one instance to a
/// terminal status, as the exchange would after a fill / cancel.
pub(crate) fn set_strategy_orders_status(deps: &RunnerDeps, inst_id: &str, status: OrderStatus) {
    let origin = format!("strategy:{inst_id}");
    for mut o in deps.exec.orders.list() {
        if o.origin == origin && !o.status.is_terminal() {
            o.status = status;
            if status == OrderStatus::Unresolved {
                deps.exec.orders.test_overwrite_order(o);
            } else {
                deps.exec.orders.apply_query(&o);
            }
        }
    }
}

/// Flip non-terminal strategy orders to Unresolved and backdate
/// their update time by `age_ms` (D7: controls the gate's age cap).
pub(crate) fn set_strategy_orders_unresolved_aged(deps: &RunnerDeps, inst_id: &str, age_ms: i64) {
    let origin = format!("strategy:{inst_id}");
    for mut o in deps.exec.orders.list() {
        if o.origin == origin && !o.status.is_terminal() {
            o.status = OrderStatus::Unresolved;
            o.updated_at -= age_ms;
            deps.exec.orders.test_overwrite_order(o);
        }
    }
}

pub(crate) fn refresh_live_timestamps(deps: &RunnerDeps, ts: i64) {
    let live_map = deps.exec.sync.live_map();
    let mut map = live_map.write().unwrap_or_else(|e| e.into_inner());
    for v in map.values_mut() {
        v.ts = ts;
    }
    drop(map);
    for mut b in deps.exec.bus.snapshot_books() {
        b.ts = ts;
        deps.exec
            .streams
            .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
    }
}

pub(crate) fn placed_accounts(fake: &FakeStrategyAdapter) -> Vec<String> {
    fake.placed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|r| r.account_id.clone())
        .collect()
}

#[tokio::test]
async fn stale_book_skips_the_round_without_placing() {
    let now = now_ms();
    let h = harness(now).await;
    // Re-inject leg B's book older than STALE_MS (10s): stale.
    let old = book(
        "entropy",
        "io:BTC",
        &[(89990.0, 1.0)],
        &[(90000.0, 1.0)],
        now - spread::STALE_MS - 1_000,
    );
    h.streams
        .inject_book(&("entropy".to_string(), "io:BTC".to_string()), old);
    run_round(&h.deps, now).await;
    assert!(placed_accounts(&h.fake_a).is_empty());
    assert!(placed_accounts(&h.fake_b).is_empty());
    // A second identical skip logs nothing new (same reason);
    // the run is still a skip, not a placement.
    run_round(&h.deps, now).await;
    assert!(placed_accounts(&h.fake_a).is_empty());
}

#[tokio::test]
async fn inflight_order_blocks_the_next_fire() {
    let now = now_ms();
    let h = harness(now).await;
    // Keep order resting Open after I4's best-effort cancel so the in-flight/unresolved gate is exercised.
    *h.fake_a.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Open);
    *h.fake_b.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Open);
    // Orders rest Open (fraction 0): round 1 fires, round 2 must not.
    run_round(&h.deps, now).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1
    );
    run_round(&h.deps, now).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1,
        "a resting strategy order must block the next fire"
    );
    assert_eq!(
        h.fake_b
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1
    );
    // The skip is logged (deduped by skip()).
    let skip = h
        .deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&h.inst_id)
        .and_then(|s| s.last_skip.clone());
    assert!(skip.map(|s| s.contains("在途")).unwrap_or(false));
}

#[tokio::test]
async fn filled_or_canceled_order_unblocks_firing() {
    let now = now_ms() - 7_000;
    let h = harness(now).await;
    *h.fake_a.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Open);
    *h.fake_b.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Open);
    run_round(&h.deps, now).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        1
    );
    // Filled is terminal: after post-close settling cooldown, the gate must clear.
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Filled);
    let t2 = now + crate::strategy::arbiter::POST_CLOSE_SETTLE_DEBOUNCE_MS as i64 + 1;
    run_round(&h.deps, now).await;
    refresh_live_timestamps(&h.deps, t2);
    run_round(&h.deps, t2).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        2,
        "Filled must unblock the next fire"
    );
    // ... and Canceled too.
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Canceled);
    let t3 = t2 + crate::strategy::arbiter::POST_CLOSE_SETTLE_DEBOUNCE_MS as i64 + 1;
    run_round(&h.deps, t2).await;
    refresh_live_timestamps(&h.deps, t3);
    run_round(&h.deps, t3).await;
    assert_eq!(
        h.fake_a
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len(),
        3,
        "Canceled must unblock the next fire"
    );
}

pub(crate) fn fill_both(h: &Harness) {
    for (fake, acc) in [(&h.fake_a, "acc-a"), (&h.fake_b, "acc-b")] {
        fake.fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(acc.to_string(), 1.0);
    }
}

pub(crate) fn placed(fake: &FakeStrategyAdapter) -> Vec<crate::core::types::OrderRequest> {
    fake.placed
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

pub(crate) fn instance_enabled(deps: &RunnerDeps, inst_id: &str) -> bool {
    crate::strategy::load_strategies(&deps.db)
        .expect("load")
        .into_iter()
        .find(|i| i.id == inst_id)
        .expect("instance")
        .enabled
}

#[tokio::test]
async fn fresh_unresolved_blocks_the_next_fire() {
    let now = now_ms();
    let h = harness(now).await;
    // Keep order Unresolved after I4's best-effort cancel so the unresolved gate is exercised.
    *h.fake_a.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Unresolved);
    *h.fake_b.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Unresolved);
    run_round(&h.deps, now).await;
    assert_eq!(placed_accounts(&h.fake_a).len(), 1);
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Unresolved);
    run_round(&h.deps, now).await;
    assert_eq!(
        placed_accounts(&h.fake_a).len(),
        1,
        "a fresh Unresolved must block the next fire"
    );
    // The skip names the order and its age.
    let skip = h
        .deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&h.inst_id)
        .and_then(|s| s.last_skip.clone())
        .unwrap_or_default();
    assert!(skip.contains("等待未确认订单"), "skip was: {skip}");
    assert!(skip.contains("（已 0 秒）"), "skip was: {skip}");
    // A third blocked round adds no second log line (same content).
    run_round(&h.deps, now).await;
    let n = h
        .deps
        .exec
        .bus
        .snapshot_logs()
        .iter()
        .filter(|l| l.message.contains("等待未确认订单"))
        .count();
    assert_eq!(n, 1, "the same Unresolved block must log once");
}

#[tokio::test]
async fn aged_unresolved_does_not_block() {
    let now = now_ms();
    let h = harness(now).await;
    // Keep order Unresolved after I4's best-effort cancel so the unresolved gate is exercised.
    *h.fake_a.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Unresolved);
    *h.fake_b.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Unresolved);
    run_round(&h.deps, now).await;
    assert_eq!(placed_accounts(&h.fake_a).len(), 1);
    // 61s old: past the 60s cap, so the gate must let the round run.
    set_strategy_orders_unresolved_aged(&h.deps, &h.inst_id, 61_000);
    // A later `now` proves round 2 evaluated (last_eval_ms moves).
    run_round(&h.deps, now + 1_000).await;
    let entry = h
        .deps
        .stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&h.inst_id)
        .expect("stats entry")
        .clone();
    assert_eq!(entry.last_eval_ms, Some(now + 1_000));
    assert!(!entry
        .last_skip
        .unwrap_or_default()
        .contains("等待未确认订单"));
    // The identical order is still not resubmitted — that is the
    // execution duplicate guard holding the line, not the gate.
    assert_eq!(placed_accounts(&h.fake_a).len(), 1);
}

#[tokio::test]
async fn unresolved_reconciled_to_failed_unblocks_immediately() {
    let now = now_ms();
    let h = harness(now).await;
    // Keep order resting Open after I4's best-effort cancel so the in-flight/unresolved gate is exercised.
    *h.fake_a.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Open);
    *h.fake_b.cancel_status_override.lock().unwrap_or_else(|e| e.into_inner()) = Some(OrderStatus::Open);
    run_round(&h.deps, now).await;
    assert_eq!(placed_accounts(&h.fake_a).len(), 1);
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Unresolved);
    run_round(&h.deps, now).await;
    assert_eq!(
        placed_accounts(&h.fake_a).len(),
        1,
        "fresh Unresolved must block"
    );
    // Reconciliation flips it to Failed (terminal): after post-close settling cooldown,
    // the next round must fire again.
    set_strategy_orders_status(&h.deps, &h.inst_id, OrderStatus::Failed);
    let t_after = now + crate::strategy::arbiter::POST_CLOSE_SETTLE_DEBOUNCE_MS as i64 + 1;
    run_round(&h.deps, now).await;
    refresh_live_timestamps(&h.deps, t_after);
    run_round(&h.deps, t_after).await;
    assert_eq!(
        placed_accounts(&h.fake_a).len(),
        2,
        "Failed must unblock the next fire"
    );
}

#[tokio::test]
async fn interval_rounds_stay_within_tolerance() {
    let now = now_ms();
    let h = harness(now).await;
    // Orders fill immediately, so the in-flight gate clears every
    // round and evaluate runs again (round 2+ is then blocked
    // from *firing* by the position state machine — already
    // short A — but last_eval_ms still updates each round).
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
    let stats = h.deps.stats.clone();
    let live_map = h.deps.exec.sync.live_map();
    let shutdown = h.deps.shutdown.clone();
    tokio::spawn(crate::strategy::runtime::run(h.deps));
    // Observe rounds via last_eval_ms, which the runner updates
    // on every evaluation — even when the position state machine
    // blocks a re-fire after round 1 fills, so this measures the
    // loop period, not the firing rate. Feed fresh book frames
    // (advancing ts) as a live WS would so the C15 anti-stale-book
    // gate (`book.ts > last_trade_ts`) does not skip rounds 2..5.
    let mut seen: Vec<std::time::Instant> = Vec::new();
    let mut last_seen: Option<i64> = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while seen.len() < 5 && std::time::Instant::now() < deadline {
        let t = now_ms();
        for b in [
            book(
                "hyperliquid",
                "BTC",
                &[(91000.0, 1.0)],
                &[(91010.0, 1.0)],
                t,
            ),
            book(
                "entropy",
                "io:BTC",
                &[(89990.0, 1.0)],
                &[(90000.0, 1.0)],
                t,
            ),
        ] {
            h.streams
                .inject_book(&(b.adapter_id.clone(), b.symbol.clone()), b);
        }
        for v in crate::core::util::write_recover(&live_map).values_mut() {
            v.ts = t;
        }
        let cur = stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .next()
            .and_then(|s| s.last_eval_ms);
        if cur.is_some() && cur != last_seen {
            last_seen = cur;
            seen.push(std::time::Instant::now());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.request_stop();
    assert_eq!(seen.len(), 5, "only {} rounds in 3s", seen.len());
    // v4.0 event-driven Actor: book updates every 10ms wake the actor
    // immediately (<100ms) instead of waiting for a 200ms batch timer.
    for w in seen.windows(2) {
        let gap = w[1].duration_since(w[0]);
        assert!(
            gap <= Duration::from_millis(150),
            "event-driven round gap {gap:?} should be faster than legacy 200ms polling"
        );
    }
}

/// Flip one leg's degraded flag in the harness live map.
pub(crate) fn set_live_degraded(deps: &RunnerDeps, account_id: &str, degraded: bool) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    m.get_mut(account_id).unwrap().degraded = degraded;
}

/// Move one leg's live timestamp (freshness is `now - ts`).
pub(crate) fn set_live_ts(deps: &RunnerDeps, account_id: &str, ts: i64) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    m.get_mut(account_id).unwrap().ts = ts;
}

pub(crate) fn last_skip(deps: &RunnerDeps, inst_id: &str) -> String {
    deps.stats
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(inst_id)
        .and_then(|s| s.last_skip.clone())
        .unwrap_or_default()
}

/// A degraded leg blocks new fires — the snapshot
/// is REST fallback, not live — but the instance stays enabled,
/// and recovery lets the next round fire again.
#[tokio::test]
async fn degraded_leg_blocks_new_fire_but_keeps_instance_enabled() {
    let now = now_ms();
    let h = harness(now).await;
    set_live_degraded(&h.deps, "acc-a", true);
    run_round(&h.deps, now).await;
    assert!(placed(&h.fake_a).is_empty(), "degraded leg must not fire");
    assert!(placed(&h.fake_b).is_empty());
    assert!(instance_enabled(&h.deps, &h.inst_id));
    let skip = last_skip(&h.deps, &h.inst_id);
    assert!(skip.contains("数据降级"), "skip was: {skip}");
    // Recovery: the next round fires again.
    set_live_degraded(&h.deps, "acc-a", false);
    run_round(&h.deps, now).await;
    assert_eq!(placed(&h.fake_a).len(), 1);
}

/// Cold-start rule: before the first authoritative REST sync (`ts == 0`), strategy skips;
/// once synced (`ts > 0`) and connected/non-degraded, strategy fires even if `ts` is > 5s old.
#[tokio::test]
async fn position_snapshot_older_than_3s_skips() {
    let now = now_ms();
    let h = harness(now).await;
    set_live_ts(&h.deps, "acc-a", 0);
    set_live_ts(&h.deps, "acc-b", 0);
    run_round(&h.deps, now).await;
    assert!(
        placed(&h.fake_a).is_empty(),
        "cold-start snapshot (ts == 0) must not fire"
    );
    set_live_ts(&h.deps, "acc-a", now - 8_000);
    set_live_ts(&h.deps, "acc-b", now - 8_000);
    run_round(&h.deps, now).await;
    assert_eq!(placed(&h.fake_a).len(), 1, "synced non-degraded account must fire");
}

// ---- Instant spread (strategy group 3/3) ----

pub(crate) fn set_position(deps: &RunnerDeps, account_id: &str, symbol: &str, side: &str, qty: f64) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    if let Some(live) = m.get_mut(account_id) {
        live.positions = vec![LivePosition {
            symbol: symbol.to_string(),
            side: side.to_string(),
            qty,
            entry_price: 10000.0,
            mark_price: 10000.0,
            unrealized_pnl: 0.0,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
            cum_funding_usd: None,
        }];
    }
}

pub(crate) fn set_available(deps: &RunnerDeps, account_id: &str, available: f64) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    if let Some(live) = m.get_mut(account_id) {
        live.available_usd = Some(available);
    }
}

pub(crate) fn set_position_pnl(
    deps: &RunnerDeps,
    account_id: &str,
    symbol: &str,
    side: &str,
    qty: f64,
    entry_price: f64,
    unrealized_pnl: f64,
) {
    let live_map = deps.exec.sync.live_map();
    let mut map = live_map.write().unwrap();
    if let Some(live) = map.get_mut(account_id) {
        live.positions.retain(|p| p.symbol != symbol);
        live.positions.push(crate::core::types::LivePosition {
            symbol: symbol.to_string(),
            side: side.to_string(),
            qty,
            entry_price,
            mark_price: entry_price,
            unrealized_pnl,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
            cum_funding_usd: None,
        });
    }
}

pub(crate) fn set_margin_params(
    deps: &RunnerDeps,
    inst_id: &str,
    margin: f64,
    lev_a: f64,
    lev_b: f64,
) {
    let inst = load_strategies(&deps.db)
        .unwrap()
        .into_iter()
        .find(|i| i.id == inst_id)
        .unwrap();
    let mut input = crate::strategy::SaveStrategyInput {
        id: Some(inst.id),
            pair_id: None,
        kind: inst.kind,
        mode: inst.mode,
        enabled: inst.enabled,
        record_only: inst.record_only,
        leg_a: inst.leg_a,
        leg_b: inst.leg_b,
        params: inst.params,
    };
    input.params.margin_per_leg_usd = margin;
    input.params.leverage_a = lev_a;
    input.params.leverage_b = lev_b;
    crate::strategy::save_strategy(&deps.db, &deps.exec.sync, input)
        .unwrap();
}

pub(crate) fn set_available_none(deps: &RunnerDeps, account_id: &str) {
    let map = deps.exec.sync.live_map();
    let mut m = map.write().unwrap();
    if let Some(live) = m.get_mut(account_id) {
        live.available_usd = None;
    }
}

#[tokio::test]
async fn consecutive_failures_auto_disables_only_this_strategy() {
    let now = now_ms();
    let h = harness(now).await;
    h.fake_a
        .fail_accounts
        .lock()
        .unwrap()
        .insert("acc-a".to_string());
    h.fake_b
        .fail_accounts
        .lock()
        .unwrap()
        .insert("acc-b".to_string());
    // Default max_consecutive_failures = 3: first 2 keep enabled, 3rd disables.
    run_round(&h.deps, now).await;
    assert!(instance_enabled(&h.deps, &h.inst_id));
    run_round(&h.deps, now).await;
    assert!(instance_enabled(&h.deps, &h.inst_id));
    run_round(&h.deps, now).await;
    assert!(
        !instance_enabled(&h.deps, &h.inst_id),
        "3rd consecutive failure must auto-disable strategy"
    );
}

#[tokio::test]
async fn close_strategy_positions_flattens_both_legs_and_records_history() {
    let now = now_ms();
    let h = harness(now).await;
    fill_both(&h);
    set_position_pnl(&h.deps, "acc-a", "BTC", "long", 0.05, 91000.0, 12.5);
    set_position_pnl(&h.deps, "acc-b", "io:BTC", "short", 0.05, 90000.0, 7.5);
    *h.fake_a.rest_positions.lock().unwrap() = Some(Ok(
        h.deps.exec.sync.live_states().into_iter().find(|l| l.account_id == "acc-a").unwrap().positions
    ));
    *h.fake_b.rest_positions.lock().unwrap() = Some(Ok(
        h.deps.exec.sync.live_states().into_iter().find(|l| l.account_id == "acc-b").unwrap().positions
    ));

    let msg = close_strategy_positions_with_rounds(&h.deps.exec, &h.deps.db, &h.inst_id, None)
        .await
        .expect("manual close succeeds");
    assert!(msg.contains("2"), "summary mentions 2 legs: {msg}");

    let a = placed(&h.fake_a);
    let b = placed(&h.fake_b);
    assert_eq!(a.len(), 1, "leg A flattened");
    assert_eq!(a[0].side, "sell", "close long on A");
    assert!(a[0].reduce_only, "leg A reduce_only");
    assert_eq!(a[0].order_type, "ioc");
    assert_eq!(b.len(), 1, "leg B flattened");
    assert_eq!(b[0].side, "buy", "close short on B");
    assert!(b[0].reduce_only, "leg B reduce_only");
    assert_eq!(b[0].order_type, "ioc");

    let recs = h.deps.db.list_strategy_records(10).expect("list records");
    assert_eq!(recs.len(), 1, "one StrategyRecord persisted");
    assert_eq!(recs[0].strategy_id, h.inst_id);
    assert_eq!(recs[0].close_reason, "manual_strategy_close");
    assert!(recs[0].notional_usd > 0.0);
}

#[tokio::test]
async fn manual_close_after_partial_leg_a_close_books_only_open_leg_b_pnl_and_fee() {
    let now = now_ms();
    let h = harness(now).await;
    fill_both(&h);
    let inst = cached_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .find(|s| s.id == h.inst_id)
        .unwrap();
    // Simulate an OpenRound where Leg A was already closed (qty_a = Some(0.0)) and only Leg B (0.05 short @ 90_000) remains.
    // Set Leg A mark_px way off (99_000) so any phantom Leg A PnL would be huge (+450 USD).
    {
        let mut rounds = h.deps.open_rounds.lock().unwrap();
        rounds.insert(
            inst.id.clone(),
            crate::strategy::round_tracker::OpenRound {
                opened_at: now - 10_000,
                symbol: "BTC".to_string(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: 90_000.0,
                entry_px_b: 90_000.0,
                qty: 0.05,
                side_a: "buy".to_string(),
                notional_usd: 4_500.0,
                entry_fee_usd: 0.0,
                partial_closed: true,
                qty_a: Some(0.0),
                qty_b: Some(0.05),
                closed_tranche_notional_usd: 0.0,
                closed_tranche_fee_usd: 0.0,
                closed_tranche_pnl_usd: 0.0,
            },
        );
    }
    // Live positions: Leg A is flat, Leg B has 0.05 short.
    set_position_pnl(&h.deps, "acc-a", "BTC", "long", 0.0, 99_000.0, 0.0);
    set_position_pnl(&h.deps, "acc-b", "io:BTC", "short", 0.05, 90_000.0, 0.0);
    *h.fake_a.rest_positions.lock().unwrap() = Some(Ok(vec![]));
    *h.fake_b.rest_positions.lock().unwrap() = Some(Ok(
        h.deps.exec.sync.live_states().into_iter().find(|l| l.account_id == "acc-b").unwrap().positions
    ));

    let msg = close_strategy_positions_with_rounds(
        &h.deps.exec,
        &h.deps.db,
        &h.inst_id,
        Some(&h.deps.open_rounds),
    )
    .await
    .expect("manual close succeeds");
    assert!(msg.contains("1"), "only leg B closed: {msg}");

    let recs = h.deps.db.list_strategy_records(10).expect("list records");
    assert_eq!(recs.len(), 1, "one StrategyRecord persisted");
    // Leg B short entered @ 90_000 and exited near 90_000; if Leg A phantom PnL (+450 USD) were booked,
    // net_pnl_usd would be far from ~0.
    assert!(
        recs[0].net_pnl_usd.abs() < 50.0,
        "must not book phantom Leg A PnL when only Leg B was open, got net_pnl_usd={}",
        recs[0].net_pnl_usd
    );
}

#[tokio::test]
async fn manual_close_partial_failure_does_not_double_record_strategy_pnl() {
    let now = now_ms();
    let h = harness(now).await;
    fill_both(&h);
    let inst = cached_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .find(|s| s.id == h.inst_id)
        .unwrap();
    record_round_open(&h.deps, &inst, "buy", 0.05, 90000.0, 90100.0, now);
    set_position_pnl(&h.deps, "acc-a", "BTC", "long", 0.05, 91000.0, 50.0);
    set_position_pnl(&h.deps, "acc-b", "io:BTC", "short", 0.05, 90000.0, 5.0);
    *h.fake_a.rest_positions.lock().unwrap() = Some(Ok(
        h.deps.exec.sync.live_states().into_iter().find(|l| l.account_id == "acc-a").unwrap().positions
    ));
    *h.fake_b.rest_positions.lock().unwrap() = Some(Ok(
        h.deps.exec.sync.live_states().into_iter().find(|l| l.account_id == "acc-b").unwrap().positions
    ));

    // Leg A closes, Leg B fails -> must return Err, preserve open_rounds, write 0 records.
    h.fake_b
        .fail_accounts
        .lock()
        .unwrap()
        .insert("acc-b".to_string());

    let err = close_strategy_positions_with_rounds(
        &h.deps.exec,
        &h.deps.db,
        &h.inst_id,
        Some(&h.deps.open_rounds),
    )
    .await
    .unwrap_err();
    assert!(err.contains("B 腿"), "expected leg B error: {err}");
    assert_eq!(
        h.deps.db.list_strategy_records(10).unwrap().len(),
        0,
        "partial failure must not write a full-round StrategyRecord"
    );
    assert!(
        h.deps.open_rounds.lock().unwrap().contains_key(&h.inst_id),
        "open_rounds must stay intact for retry"
    );

    // Retry with only Leg B remaining -> succeeds and writes exactly 1 StrategyRecord.
    h.fake_b.fail_accounts.lock().unwrap().remove("acc-b");
    set_position_pnl(&h.deps, "acc-a", "BTC", "long", 0.0, 91000.0, 0.0);
    *h.fake_a.rest_positions.lock().unwrap() = Some(Ok(Vec::new()));
    close_strategy_positions_with_rounds(
        &h.deps.exec,
        &h.deps.db,
        &h.inst_id,
        Some(&h.deps.open_rounds),
    )
    .await
    .expect("retry succeeds");
    assert_eq!(
        h.deps.db.list_strategy_records(10).unwrap().len(),
        1,
        "exactly one StrategyRecord after retry completes"
    );
    assert!(!h.deps.open_rounds.lock().unwrap().contains_key(&h.inst_id));
}

#[tokio::test]
async fn record_round_close_handles_partial_close_and_restart_fallback() {
    let now = now_ms();
    let h = harness(now).await;
    let mut inst = cached_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .find(|s| s.id == h.inst_id)
        .unwrap();
    inst.active_symbol = Some("BTC".to_string());
    inst.params.fee_bps_a = 0.0;
    inst.params.fee_bps_b = 0.0;
    inst.params.fee_bps_a = 0.0;
    inst.params.fee_bps_b = 0.0;

    // Open 0.5, add 0.5 -> weighted avg entry 101 / 101, qty 1.0
    record_round_open(&h.deps, &inst, "sell", 0.5, 100.0, 100.0, now);
    record_round_open(&h.deps, &inst, "sell", 0.5, 102.0, 102.0, now + 1000);
    // Partial close 0.6 -> writes record AND keeps 0.4 remaining
    record_round_close(
        &h.deps,
        &inst,
        &crate::strategy::round_tracker::RoundCloseInput {
            closed_qty: Some(0.6),
            exit_px_a: 100.0,
            exit_px_b: 101.0,
            close_reason: "signal_close",
            now: now + 2000,
            pre_live_a: None,
            pre_live_b: None,
        },
    );
    assert_eq!(h.deps.db.list_strategy_records(10).unwrap().len(), 1);
    assert!(h.deps.open_rounds.lock().unwrap().contains_key(&inst.id));
    // Final close 0.4 -> writes 2nd record and clears open_rounds
    record_round_close(
        &h.deps,
        &inst,
        &crate::strategy::round_tracker::RoundCloseInput {
            closed_qty: Some(0.4),
            exit_px_a: 100.0,
            exit_px_b: 101.0,
            close_reason: "signal_close",
            now: now + 3000,
            pre_live_a: None,
            pre_live_b: None,
        },
    );
    assert_eq!(h.deps.db.list_strategy_records(10).unwrap().len(), 2);
    assert!(!h.deps.open_rounds.lock().unwrap().contains_key(&inst.id));

    // I1 restart full-close fallback: capture pre-order live snapshots, then
    // flatten live positions to 0 (simulating `place_order` completing before
    // `record_round_close`), and verify gross PnL uses pre-order entry prices.
    set_position_pnl(&h.deps, "acc-a", &inst.leg_a.symbol, "short", 1.0, 100.0, 0.0);
    set_position_pnl(&h.deps, "acc-b", &inst.leg_b.symbol, "long", 1.0, 99.0, 0.0);
    let pre_a = live_of(&h.deps.exec, "acc-a").unwrap();
    let pre_b = live_of(&h.deps.exec, "acc-b").unwrap();
    set_position(&h.deps, "acc-a", &inst.leg_a.symbol, "short", 0.0);
    set_position(&h.deps, "acc-b", &inst.leg_b.symbol, "long", 0.0);
    record_round_close(
        &h.deps,
        &inst,
        &crate::strategy::round_tracker::RoundCloseInput {
            closed_qty: Some(1.0),
            exit_px_a: 98.0,
            exit_px_b: 99.0,
            close_reason: "signal_close",
            now: now + 4000,
            pre_live_a: Some(&pre_a),
            pre_live_b: Some(&pre_b),
        },
    );
    let recs = h.deps.db.list_strategy_records(10).unwrap();
    assert_eq!(recs.len(), 3);
    // Short A @ 100 -> 98 (+2.0), Long B @ 99 -> 99 (0.0) => net +2.0 (not 0.0!)
    assert!((recs[0].net_pnl_usd - 2.0).abs() < 1e-6);
}

pub(crate) fn auto_test_row(
    exchange_id: &str,
    symbol: &str,
    _base_symbol: &str,
    bid: f64,
    ask: f64,
    min_notional: Option<f64>,
) -> crate::core::market::MarketInfo {
    let ins = crate::core::market::Instrument {
        exchange_id: exchange_id.to_string(),
        symbol: symbol.to_string(),
        tick_size: Some(0.01),
        step_size: Some(0.01),
        min_notional,
        max_leverage: Some(5.0),
        funding_interval_h: Some(1.0),
        settlement_currency: "USDC".to_string(),
        market_id: None,
        status: "trading".to_string(),
        updated_at: 1,
        maintenance_margin_fraction: None,
    };
    let q = crate::core::market::Quote {
        bid_px: Some(bid),
        ask_px: Some(ask),
        mid_px: Some((bid + ask) * 0.5),
        volume_24h_usd: Some(1_000_000.0),
        ..Default::default()
    };
    crate::core::market::MarketInfo::assemble(&ins, &q)
}


mod prop_tests {
    use std::collections::HashMap;
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use proptest::prelude::*;

    use crate::bus::EventBus;
    use crate::core::types::{AccountLive, LivePosition, OrderInfo, OrderStatus};
    use crate::core::util::now_ms;
    use crate::data_engine::realtime::RealtimeEngine;
    use crate::data_engine::DataEngine;
    use crate::market::catalog::MarketCatalog;
    use crate::market::sync::SyncManager;
    use crate::portable::PortablePaths;
    use crate::store::orders::OrderStore;
    use crate::strategy::round_tracker::{record_round_close, record_round_open, OpenRound};
    use crate::strategy::runtime::{
        close_strategy_positions_with_rounds, strategy_round_lock, RunnerDeps,
    };
    use crate::strategy::{spread, testkit, LegRef, StrategyInstance};

    fn mk_paths(root: PathBuf) -> PortablePaths {
        let data_dir = root.join("data");
        PortablePaths {
            root,
            log_dir: data_dir.join("logs"),
            db_path: data_dir.join("deun.db"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            data_dir,
        }
    }

    fn mk_deps(dir: PathBuf) -> (Arc<DataEngine>, RunnerDeps) {
        let db = Arc::new(DataEngine::open(mk_paths(dir)).unwrap());
        let bus = EventBus::new(64);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
        let orders = Arc::new(OrderStore::new());
        let exec = crate::execution::ExecDeps {
            orders,
            sync: Arc::new(SyncManager::new()),
            streams,
            catalog,
            bus,
        };
        let deps = RunnerDeps::new(exec, db.clone(), Default::default());
        (db, deps)
    }

    fn mk_inst(id: &str, sym_a: &str, sym_b: &str) -> StrategyInstance {
        StrategyInstance {
            id: id.to_string(),
            pair_id: None,
            kind: "spread".to_string(),
            mode: "manual".to_string(),
            active_symbol: None,
            leg_a: LegRef {
                account_id: "acc-a".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: sym_a.to_string(),
            },
            leg_b: LegRef {
                account_id: "acc-b".to_string(),
                exchange_id: "entropy".to_string(),
                symbol: sym_b.to_string(),
            },
            params: testkit::params(),
            rotation_params: None,
            enabled: true,
            record_only: false,
            created_at: 0,
        }
    }

    fn mk_live(acc_id: &str, sym: &str, side: &str, qty: f64, entry_px: f64) -> AccountLive {
        AccountLive {
            account_id: acc_id.to_string(),
            adapter_id: "hyperliquid".to_string(),
            wallet_key: None,
            status: "connected".to_string(),
            latency_ms: Some(10),
            equity_usd: 1000.0,
            available_usd: Some(1000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".to_string(),
            positions: vec![LivePosition {
                symbol: sym.to_string(),
                side: side.to_string(),
                qty,
                entry_price: entry_px,
                mark_price: entry_px,
                unrealized_pnl: 0.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
                cum_funding_usd: None,
            }],
            error: None,
            source: "ws".to_string(),
            degraded: false,
            ts: 1,
        }
    }

    fn sample_order(account_id: &str, cloid: &str, oid: &str, status: OrderStatus) -> OrderInfo {
        OrderInfo {
            order_id: oid.to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: account_id.to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(90000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            origin: "strategy:s1".to_string(),
            error: None,
            created_at: 1_700_000_000_000,
            updated_at: 1_700_000_000_000,
            reduce_only: false,
            is_position_tpsl: false,
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        #[test]
        fn p_i1_post_restart_full_close_pnl_exact(
            entry_a in 10.0f64..1000.0,
            entry_b in 10.0f64..1000.0,
            exit_a in 10.0f64..1000.0,
            exit_b in 10.0f64..1000.0,
            qty in 0.01f64..50.0,
            long_a in any::<bool>(),
        ) {
            let dir = std::env::temp_dir().join(format!("deun_p_i1_{}", uuid::Uuid::new_v4()));
            let (db, deps) = mk_deps(dir.clone());
            let inst = mk_inst("s-i1", "ETH", "io:ETH");

            let (side_a, side_b) = if long_a { ("long", "short") } else { ("short", "long") };
            let pre_a = mk_live("acc-a", "ETH", side_a, qty, entry_a);
            let pre_b = mk_live("acc-b", "io:ETH", side_b, qty, entry_b);

            record_round_close(
                &deps,
                &inst,
                &crate::strategy::round_tracker::RoundCloseInput {
                    closed_qty: Some(qty),
                    exit_px_a: exit_a,
                    exit_px_b: exit_b,
                    close_reason: "signal_close",
                    now: 10_000,
                    pre_live_a: Some(&pre_a),
                    pre_live_b: Some(&pre_b),
                },
            );

            let recs = db.list_strategy_records(5).unwrap();
            prop_assert_eq!(recs.len(), 1);
            let expected_a = if long_a { (exit_a - entry_a) * qty } else { (entry_a - exit_a) * qty };
            let expected_b = if long_a { (entry_b - exit_b) * qty } else { (exit_b - entry_b) * qty };
            let expected = expected_a + expected_b;
            prop_assert!((recs[0].net_pnl_usd - expected).abs() < 1e-5);
            drop(deps);
            drop(db);
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn p_i2_open_round_manual_clear_prevents_stale_leak(
            px_a1 in 10.0f64..500.0,
            px_b1 in 10.0f64..500.0,
            px_a2 in 10.0f64..500.0,
            px_b2 in 10.0f64..500.0,
            qty1 in 0.1f64..10.0,
            qty2 in 0.1f64..10.0,
        ) {
            let dir = std::env::temp_dir().join(format!("deun_p_i2_{}", uuid::Uuid::new_v4()));
            let (db, deps) = mk_deps(dir.clone());
            let inst = mk_inst("s-i2", "BTC", "io:BTC");

            record_round_open(&deps, &inst, "buy", qty1, px_a1, px_b1, 1000);
            prop_assert!(deps.open_rounds.lock().unwrap().contains_key(&inst.id));

            deps.open_rounds.lock().unwrap().remove(&inst.id);
            prop_assert!(!deps.open_rounds.lock().unwrap().contains_key(&inst.id));

            record_round_open(&deps, &inst, "sell", qty2, px_a2, px_b2, 2000);
            let r = deps.open_rounds.lock().unwrap().get(&inst.id).cloned().unwrap();
            prop_assert!((r.qty - qty2).abs() < 1e-9);
            prop_assert!((r.entry_px_a - px_a2).abs() < 1e-9);
            prop_assert!((r.entry_px_b - px_b2).abs() < 1e-9);
            prop_assert_eq!(r.side_a, "sell");
            drop(deps);
            drop(db);
            let _ = std::fs::remove_dir_all(&dir);
        }

        #[test]
        fn p7_13_auto_existing_position_filters_dust_but_locks_real_pos(
            is_dust in prop::bool::ANY,
            mult in 1.0f64..10.0f64,
        ) {
            let now = now_ms();
            let mut inp = testkit::input();
            inp.mode = "auto".into();
            inp.leg_a.symbol = String::new();
            inp.leg_b.symbol = String::new();
            let env = testkit::pair_env(now, inp);
            let deps = RunnerDeps::new(env.exec, env.db, Arc::new(Mutex::new(HashMap::new())));

            let step = deps
                .exec
                .catalog
                .get_exact("hyperliquid", "BTC")
                .and_then(|r| r.step_size)
                .unwrap_or(0.001);
            let qty = if is_dust { step * 0.25 } else { step * mult };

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
                            qty,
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
                m.insert(
                    "acc-b".into(),
                    testkit::live_account(
                        "acc-b",
                        "entropy",
                        vec![LivePosition {
                            symbol: "io:BTC".into(),
                            side: "short".into(),
                            qty,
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
            }

            let mut s_inst = env.instance.clone();
            s_inst.kind = "spread".into();
            s_inst.mode = "auto".into();
            s_inst.active_symbol = None;
            s_inst.leg_a.symbol.clear();
            s_inst.leg_b.symbol.clear();
            crate::strategy::round_tracker::mutate_and_persist_open_rounds(
                &deps.db,
                &deps.open_rounds,
                |map| {
                    map.insert(
                        s_inst.id.clone(),
                        crate::strategy::round_tracker::OpenRound {
                            opened_at: now - 60_000,
                            symbol: "BTC".into(),
                            exchange_a: s_inst.leg_a.exchange_id.clone(),
                            exchange_b: s_inst.leg_b.exchange_id.clone(),
                            entry_px_a: 90000.0,
                            entry_px_b: 90000.0,
                            qty,
                            side_a: "buy".into(),
                            notional_usd: qty * 90000.0,
                            entry_fee_usd: 0.0,
                            partial_closed: false,
                            qty_a: Some(qty),
                            qty_b: Some(qty),
                            closed_tranche_notional_usd: 0.0,
                            closed_tranche_fee_usd: 0.0,
                            closed_tranche_pnl_usd: 0.0,
                        },
                    );
                },
            );
            let s_res = spread::auto_pool::resolve_auto(&deps, &s_inst, now);
            if is_dust {
                prop_assert!(s_res.is_none());
            } else {
                let r = s_res.expect("real existing position must trigger spread auto lock");
                prop_assert_eq!(r.inst.active_symbol.as_deref(), Some("BTC"));
            }
        }

        #[test]
        fn prop_single_disable_cancels_active_strategy_orders(
            n_target in 1usize..=5,
            n_other_strat in 0usize..=4,
            n_manual in 0usize..=3,
            n_external in 0usize..=3,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let now = now_ms();
                let env = testkit::pair_env(now, testkit::input());
                let target_origin = format!("strategy:{}", env.instance.id);
                let mut expected_canceled = Vec::new();
                let mut seq = 1usize;

                let mut push_ord = |origin: &str, record_target: bool| {
                    let oid = format!("oid-{seq}");
                    let cloid = format!("cloid-{seq}");
                    seq += 1;
                    let mut o = sample_order("acc-a", &cloid, &oid, OrderStatus::Open);
                    o.origin = origin.to_string();
                    env.exec.orders.insert(o);
                    if record_target {
                        expected_canceled.push(cloid);
                    }
                };

                for _ in 0..n_target {
                    push_ord(&target_origin, true);
                }
                for _ in 0..n_other_strat {
                    push_ord("strategy:other-strat-99", false);
                }
                for _ in 0..n_manual {
                    push_ord("manual", false);
                }
                for _ in 0..n_external {
                    push_ord("external", false);
                }

                let canceled_count = crate::commands::strategy::cancel_open_orders_for_origin(
                    &env.exec,
                    Some(&target_origin),
                )
                .await;
                assert_eq!(canceled_count, n_target);

                let recorded: Vec<String> = env
                    .fake_a
                    .cancels
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(oid, _)| oid.clone())
                    .collect();
                assert_eq!(recorded.len(), expected_canceled.len());
                for oid in &expected_canceled {
                    assert!(recorded.contains(oid));
                }
                for id in &recorded {
                    assert!(expected_canceled.contains(id));
                }
            });
        }
    }

    #[tokio::test]
    async fn p7_14_round_lock_and_close_uses_persisted_open_round() {
        let now = now_ms();
        let env = testkit::pair_env(now, testkit::input());
        env.fake_a.fill_fraction.lock().unwrap().insert("acc-a".into(), 1.0);
        env.fake_b.fill_fraction.lock().unwrap().insert("acc-b".into(), 1.0);
        {
            let map = env.exec.sync.live_map();
            let mut m = map.write().unwrap();
            m.insert(
                "acc-a".into(),
                testkit::live_account(
                    "acc-a",
                    "hyperliquid",
                    vec![LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.1,
                        entry_price: 89000.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 100.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: None,
                        leverage: None,
                        cum_funding_usd: None,
                    }],
                    now,
                ),
            );
            m.insert(
                "acc-b".into(),
                testkit::live_account(
                    "acc-b",
                    "entropy",
                    vec![LivePosition {
                        symbol: "BTC".into(),
                        side: "short".into(),
                        qty: 0.1,
                        entry_price: 90500.0,
                        mark_price: 90000.0,
                        unrealized_pnl: 50.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: None,
                        leverage: None,
                        cum_funding_usd: None,
                    }],
                    now,
                ),
            );
        }

        let open_ts = now - 600_000;
        let open_rounds = Arc::new(Mutex::new(HashMap::new()));
        open_rounds.lock().unwrap().insert(
            env.instance.id.clone(),
            OpenRound {
                opened_at: open_ts,
                symbol: "BTC".into(),
                exchange_a: "hyperliquid".into(),
                exchange_b: "entropy".into(),
                entry_px_a: 89000.0,
                entry_px_b: 90500.0,
                qty: 0.1,
                side_a: "buy".into(),
                notional_usd: 8975.0,
                entry_fee_usd: 1.5,
                partial_closed: false,
                qty_a: None,
                qty_b: None,
                closed_tranche_notional_usd: 0.0,
                closed_tranche_fee_usd: 0.0,
                closed_tranche_pnl_usd: 0.0,
            },
        );

        let lock = strategy_round_lock(&env.instance.id);
        let guard = lock.lock_owned().await;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            drop(guard);
        });

        *env.fake_a.rest_positions.lock().unwrap() = Some(Ok(
            env.exec.sync.live_states().into_iter().find(|l| l.account_id == "acc-a").unwrap().positions
        ));
        *env.fake_b.rest_positions.lock().unwrap() = Some(Ok(
            env.exec.sync.live_states().into_iter().find(|l| l.account_id == "acc-b").unwrap().positions
        ));
        let t0 = std::time::Instant::now();
        let res = close_strategy_positions_with_rounds(
            &env.exec,
            &env.db,
            &env.instance.id,
            Some(&open_rounds),
        )
        .await;
        assert!(res.is_ok(), "manual close should succeed: {res:?}");
        assert!(t0.elapsed() >= Duration::from_millis(70));
        assert!(open_rounds.lock().unwrap().is_empty());

        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].opened_at, open_ts);
        assert_eq!(recs[0].close_reason, "manual_strategy_close");
    }
}

#[tokio::test]
async fn auto_flat_wakes_via_exchange_book_notify_under_20ms() {
    let now = now_ms();
    let mut input = testkit::input();
    input.mode = "auto".to_string();
    input.leg_a.symbol = String::new();
    input.leg_b.symbol = String::new();
    let env = testkit::pair_env(now, input);
    // Clear any pre-seeded books so initial tick cannot sample BTC yet.
    env.exec.bus.remove_book("hyperliquid", "BTC");
    env.exec.bus.remove_book("entropy", "io:BTC");
    invalidate_strategy_cache(&env.db);
    let deps = Arc::new(RunnerDeps::new(
        env.exec,
        env.db,
        Arc::new(Mutex::new(HashMap::new())),
    ));
    let inst = env.instance;
    let inst_id = inst.id.clone();
    let actor_gen = Arc::new(Mutex::new(HashMap::from([(inst_id.clone(), 1u64)])));
    let (cfg_tx, cfg_rx) = tokio::sync::watch::channel(Some(inst));
    let handle = tokio::spawn(run_strategy_actor(
        Arc::clone(&deps),
        inst_id.clone(),
        1,
        actor_gen,
        cfg_rx,
    ));
    // Wait until the initial actor tick has completed and parked in tokio::select!.
    let init_wait = std::time::Instant::now();
    while init_wait.elapsed() < Duration::from_secs(2) {
        if deps.stats.lock().unwrap().contains_key(&inst_id) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    // Wait 25ms past AUTO_MIN_EVAL_INTERVAL (8ms) inside the 200ms ROUND_MS fallback window.
    tokio::time::sleep(Duration::from_millis(25)).await;
    let before = deps
        .recorder
        .lock()
        .unwrap()
        .samples_for("hyperliquid|BTC|entropy|io:BTC");
    let inject_at = std::time::Instant::now();
    let ts_now = now_ms();
    let b_book = book("entropy", "io:BTC", &[(89990.0, 1.0)], &[(90000.0, 1.0)], ts_now);
    let a_book = book("hyperliquid", "BTC", &[(90000.0, 1.0)], &[(90010.0, 1.0)], ts_now);
    deps.exec
        .streams
        .inject_book(&("entropy".into(), "io:BTC".into()), b_book);
    deps.exec
        .streams
        .inject_book(&("hyperliquid".into(), "BTC".into()), a_book);
    let mut wakeup_ms = None;
    while inject_at.elapsed() < Duration::from_millis(400) {
        let sampled = deps
            .recorder
            .lock()
            .unwrap()
            .samples_for("hyperliquid|BTC|entropy|io:BTC")
            > before;
        if sampled {
            wakeup_ms = Some(inject_at.elapsed().as_millis());
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let _ = cfg_tx.send(None);
    let _ = handle.await;
    let st = deps.stats.lock().unwrap().get(&inst_id).cloned();
    let after = deps.recorder.lock().unwrap().samples_for("hyperliquid|BTC|entropy|io:BTC");
    let w = wakeup_ms.unwrap_or_else(|| panic!("auto eval missed: before={before} after={after} stats={st:?}"));
    assert!(w < 20, "expected <20ms event-driven wakeup, got {w}ms");
}

// ── Stage 2 Step 0: Empirical baseline reproduction tests for I2 / I3 / I4 ──

#[tokio::test]
async fn stage2_i3a_and_i2_zero_fill_ioc_unknown_oid_no_disable_and_zero_extra_io() {
    use std::sync::atomic::Ordering;

    let now = now_ms();
    let h = harness(now).await;
    // Leg A fills 100%, Leg B is 0-fill IOC (Canceled) and query_order_by_cloid returns unknownOid
    h.fake_a
        .fill_fraction
        .lock()
        .unwrap()
        .insert("acc-a".into(), 1.0);
    h.fake_b
        .fill_fraction
        .lock()
        .unwrap()
        .insert("acc-b".into(), 0.0);
    h.fake_b.ioc_miss_canceled.store(true, Ordering::Relaxed);
    h.fake_b
        .unknown_oid_on_zero_fill_query
        .store(true, Ordering::Relaxed);

    run_round(&h.deps, now).await;

    let inst = crate::strategy::load_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let open_calls = h.fake_a.open_order_calls.load(Ordering::Relaxed)
        + h.fake_b.open_order_calls.load(Ordering::Relaxed);
    let query_calls = h.fake_a.query_cloid_calls.load(Ordering::Relaxed)
        + h.fake_b.query_cloid_calls.load(Ordering::Relaxed);
    let cancel_calls = h.fake_a.cancels.lock().unwrap().len()
        + h.fake_b.cancels.lock().unwrap().len();
    eprintln!(
        "[BASELINE I3-A/I2] enabled_after={}, open_order_calls={}, query_cloid_calls={}, cancel_calls={}",
        inst.enabled, open_calls, query_calls, cancel_calls
    );
    assert!(
        inst.enabled,
        "I3-A violated: 0-fill IOC unknownOid disabled strategy"
    );
    assert_eq!(
        open_calls + query_calls + cancel_calls,
        0,
        "I2 violated: extra I/O before rescue (open={open_calls}, query={query_calls}, cancel={cancel_calls})"
    );
}

#[test]
fn stage2_i3b_arcus_trading_bound_is_symbol_limit() {
    let err = "Arcus 拒单: FILL_WILL_EXCEED_TRADING_BOUND";
    let matched = matches!(
        crate::core::error::classify_order_error(err),
        crate::core::error::OrderErrorKind::MinNotional
            | crate::core::error::OrderErrorKind::SymbolRestricted
    );
    eprintln!("[BASELINE I3-B] is_symbol_limit_error({err:?}) = {matched}");
    assert!(
        matched,
        "I3-B violated: FILL_WILL_EXCEED_TRADING_BOUND not classified as symbol limit"
    );
}

#[tokio::test]
async fn stage2_i4_non_terminal_leg_cancels_before_authoritative_reconcile() {
    use std::sync::atomic::Ordering;
    use crate::core::types::{LivePosition, OrderInfo, OrderStatus};
    use crate::strategy::rescue::{reconcile_pair_immediately, RescuePolicy};

    let now = now_ms();
    let h = harness(now).await;
    // Set authoritative REST positions: A has +0.1, B has 0.0.
    *h.fake_a.rest_positions.lock().unwrap() = Some(Ok(vec![LivePosition {
        symbol: "BTC".into(),
        side: "long".into(),
        qty: 0.1,
        entry_price: 90000.0,
        mark_price: 90000.0,
        unrealized_pnl: 0.0,
        liquidation_price: None,
        margin_used: None,
        is_isolated: None,
        leverage: None,
        cum_funding_usd: None,
    }]));
    *h.fake_b.rest_positions.lock().unwrap() = Some(Ok(vec![]));

    let inst = crate::strategy::load_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let ra: Result<OrderInfo, String> = Ok(OrderInfo {
        order_id: "oid-a".into(),
        client_order_id: "cloid-a".into(),
        exchange_id: "hyperliquid".into(),
        account_id: "acc-a".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        order_type: "ioc".into(),
        quantity: 0.1,
        price: Some(90000.0),
        status: OrderStatus::Filled,
        filled_quantity: 0.1,
        remaining_quantity: 0.0,
        average_fill_price: Some(90000.0),
        error: None,
        origin: "strategy".into(),
        created_at: now,
        updated_at: now,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
    });
    let rb: Result<OrderInfo, String> = Ok(OrderInfo {
        order_id: "oid-b".into(),
        client_order_id: "cloid-b".into(),
        exchange_id: "entropy".into(),
        account_id: "acc-b".into(),
        symbol: "io:BTC".into(),
        side: "sell".into(),
        order_type: "limit".into(),
        quantity: 0.1,
        price: Some(90200.0),
        status: OrderStatus::Open,
        filled_quantity: 0.0,
        remaining_quantity: 0.1,
        average_fill_price: None,
        error: None,
        origin: "strategy".into(),
        created_at: now,
        updated_at: now,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
    });

    reconcile_pair_immediately(
        &h.deps,
        &inst,
        &inst.leg_a,
        &inst.leg_b,
        &ra,
        &rb,
        RescuePolicy { base_slippage_bps: 20.0, leverage_a: 5.0, leverage_b: 5.0 },
    )
    .await;

    let cancels_a = h.fake_a.cancels.lock().unwrap().clone();
    let cancels_b = h.fake_b.cancels.lock().unwrap().clone();
    let rest_calls = h.fake_a.rest_position_calls.load(Ordering::Relaxed)
        + h.fake_b.rest_position_calls.load(Ordering::Relaxed);
    eprintln!(
        "[BASELINE I4] cancels_a={cancels_a:?}, cancels_b={cancels_b:?}, rest_position_calls={rest_calls}"
    );
    assert!(
        cancels_b.iter().any(|(oid, _)| oid == "oid-b"),
        "I4 violated: non-terminal leg B (oid-b) was NOT canceled before authoritative reconcile (cancels_b={cancels_b:?})"
    );
    assert!(
        cancels_a.is_empty(),
        "I4 violated: terminal leg A must NOT be canceled (cancels_a={cancels_a:?})"
    );
}

#[tokio::test]
async fn reconcile_disabled_lease_holders_fails_closed_for_deleted_config() {
    let now = now_ms();
    let h = harness(now).await;
    // Hydrate a lease belonging to a strategy id absent from `instances` (deleted config).
    let deleted_id = "deleted-strat-1";
    h.deps
        .pair_leases
        .hydrate_if_vacant("acc-a", "acc-b", deleted_id, "spread", "BTC");
    assert!(h.deps.pair_leases.get("acc-a", "acc-b").is_some());

    // Simulate an open position on leg A -> verify_confirmed_flat must FAIL and keep lease held.
    {
        let live_map = h.deps.exec.sync.live_map();
        let mut map = live_map.write().unwrap_or_else(|e| e.into_inner());
        if let Some(live_a) = map.get_mut("acc-a") {
            live_a.status = "connected".into();
            live_a.degraded = false;
            live_a.ts = now;
            live_a.positions = vec![LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty: 0.5,
                entry_price: 90_000.0,
                mark_price: 90_000.0,
                unrealized_pnl: 0.0,
                liquidation_price: None,
                margin_used: Some(100.0),
                is_isolated: Some(true),
                leverage: Some(5.0),
                cum_funding_usd: None,
            }];
        }
        if let Some(live_b) = map.get_mut("acc-b") {
            live_b.status = "connected".into();
            live_b.degraded = false;
            live_b.ts = now;
            live_b.positions.clear();
        }
    }

    reconcile_disabled_lease_holders(&h.deps, &[]);
    assert!(
        h.deps.pair_leases.get("acc-a", "acc-b").is_some(),
        "deleted config with open position MUST retain lease until confirmed flat"
    );

    // Now flatten leg A cleanly -> reconcile releases the lease.
    {
        let live_map = h.deps.exec.sync.live_map();
        let mut map = live_map.write().unwrap_or_else(|e| e.into_inner());
        if let Some(live_a) = map.get_mut("acc-a") {
            live_a.positions.clear();
            live_a.ts = now + 100;
        }
    }
    reconcile_disabled_lease_holders(&h.deps, &[]);
    assert!(
        h.deps.pair_leases.get("acc-a", "acc-b").is_none(),
        "deleted config must release lease once both healthy legs are confirmed flat"
    );
}

#[tokio::test]
async fn blocked_flat_auto_spread_still_samples_readonly_without_orders_or_leverage() {
    let now = now_ms();
    let h = harness(now).await;
    // Sibling holds the lease on (acc-a, acc-b).
    h.deps
        .pair_leases
        .hydrate_if_vacant("acc-a", "acc-b", "sibling-rot", "rotation", "SOL");

    // Seed an auto-pool cache entry for a flat auto spread instance (empty leg symbols).
    let mut flat_auto = crate::strategy::load_strategies(&h.deps.db)
        .unwrap()
        .into_iter()
        .find(|i| i.id == h.inst_id)
        .unwrap();
    flat_auto.mode = "auto".into();
    flat_auto.active_symbol = None;
    flat_auto.leg_a.symbol = String::new();
    flat_auto.leg_b.symbol = String::new();
    {
        let mut cache = h.deps.auto_pool_cache.lock().unwrap();
        cache.insert(
            flat_auto.id.clone(),
            crate::strategy::pool::AutoPoolCacheEntry {
                ts_ms: now,
                exchange_a: flat_auto.leg_a.exchange_id.clone(),
                exchange_b: flat_auto.leg_b.exchange_id.clone(),
                extra_pair: None,
                auto_pool_size: flat_auto.params.effective_auto_pool_size(),
                max_price_diff_bps_bits: flat_auto
                    .params
                    .effective_max_price_diff_bps()
                    .to_bits(),
                top5: vec![crate::market::catalog::CommonSymbolRank {
                    base_symbol: "BTC".into(),
                    symbol_a: "BTC".into(),
                    symbol_b: "io:BTC".into(),
                    spread_bps: 0.0,
                    max_leverage_a: Some(20),
                    max_leverage_b: Some(20),
                    max_leverage: Some(20),
                    price_a: Some(90_000.0),
                    price_b: Some(90_000.0),
                    volume_24h_usd: Some(1_000_000.0),
                }],
            },
        );
    }

    // Run one tick while blocked by sibling: must sample BTC|io:BTC read-only, zero orders.
    spread::run_tick(&h.deps, &flat_auto, now, true, true).await;
    assert!(placed_accounts(&h.fake_a).is_empty());
    assert!(placed_accounts(&h.fake_b).is_empty());
    let rec = h.deps.recorder.lock().unwrap();
    let pk = format!(
        "{}|{}|{}|{}",
        flat_auto.leg_a.exchange_id, "BTC", flat_auto.leg_b.exchange_id, "io:BTC"
    );
    assert!(
        rec.samples_for(&pk) > 0,
        "flat auto spread blocked by sibling must still record active auto-pool pair {pk}"
    );
}

