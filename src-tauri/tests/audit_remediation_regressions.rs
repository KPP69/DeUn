//! Directed regression test matrix for the v2 full-stack audit remediation (Waves 1–5).

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use deun_lib::bus::EventBus;
use deun_lib::core::error::{classify_order_error, OrderErrorKind};
use deun_lib::core::precision::{align_qty_pair, is_flat, is_order_flat};
use deun_lib::core::types::{OrderInfo, OrderStatus, TradeInfo};
use deun_lib::data_engine::realtime::is_fresh_timestamps;
use deun_lib::data_engine::DataEngine;
use deun_lib::portable::PortablePaths;
use deun_lib::store::orders::OrderStore;
use deun_lib::strategy::arbiter::{LeaseBidInput, PairAccess, PairLeaseManager};
use deun_lib::strategy::spread::premium::prune_old;
use deun_lib::venues::oid_namespace;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn temp_db(tag: &str) -> (Arc<DataEngine>, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!(
        "deun_audit_reg_{tag}_{}_{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::create_dir_all(dir.join("logs"));
    let paths = PortablePaths {
        root: dir.clone(),
        data_dir: dir.clone(),
        db_path: dir.join("deun.db"),
        log_dir: dir.join("logs"),
        vault_key_path: dir.join("vault.key"),
        vault_enc_path: dir.join("vault.enc"),
    };
    let db = DataEngine::open(paths).expect("open DataEngine");
    (Arc::new(db), dir)
}

#[allow(clippy::too_many_arguments)]
fn mk_order(
    cloid: &str,
    oid: &str,
    account_id: &str,
    exchange_id: &str,
    status: OrderStatus,
    qty: f64,
    filled: f64,
    avg_px: Option<f64>,
) -> OrderInfo {
    OrderInfo {
        order_id: oid.to_string(),
        client_order_id: cloid.to_string(),
        account_id: account_id.to_string(),
        exchange_id: exchange_id.to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        quantity: qty,
        filled_quantity: filled,
        remaining_quantity: (qty - filled).max(0.0),
        price: Some(50_000.0),
        average_fill_price: avg_px,
        status,
        reduce_only: false,
        tpsl: None,
        trigger_px: None,
        is_position_tpsl: false,
        origin: "strategy:s1".to_string(),
        created_at: now_ms(),
        updated_at: now_ms(),
        error: None,
    }
}

/// 1. Exact float remainder rounding avoids dust false-positives like `0.3 - 0.2 = 0.09999999999999998`.
#[test]
fn w1_1_float_remainder_does_not_drop_valid_step_unit() {
    let rem_a = 0.3_f64 - 0.2_f64;
    let rem_b = 1.0_f64 - 0.9_f64;
    assert!(!is_flat(rem_a, 0.1), "0.3 - 0.2 must NOT be misclassified as flat at step 0.1");
    assert!(!is_flat(rem_b, 0.1), "1.0 - 0.9 must NOT be misclassified as flat at step 0.1");
    assert!(!is_order_flat(rem_a, 0.1));
    assert!((align_qty_pair(rem_a, 0.1, 0.1) - 0.1).abs() < 1e-12);
}

/// 2. `align_qty_pair` preserves exact step alignment for binary float edge cases.
#[test]
fn w1_1_align_qty_pair_handles_decimal_step_lcm() {
    let aligned = align_qty_pair(1.0 - 0.7, 0.1, 0.05);
    assert!((aligned - 0.3).abs() < 1e-12, "expected 0.3, got {aligned}");
}

/// 3. Shared venue oid namespaces group HL+Entropy while keeping separate chains isolated.
#[test]
fn w2_1_oid_namespace_shares_families_and_isolates_unrelated_venues() {
    assert_eq!(oid_namespace("hyperliquid"), "hyperliquid");
    assert_eq!(oid_namespace("entropy"), "hyperliquid");
    assert_eq!(oid_namespace("lighter"), "lighter");
    assert_eq!(oid_namespace("lighter_robinhood"), "lighter_robinhood");
    assert_eq!(oid_namespace("arcus"), "arcus");
    assert_eq!(oid_namespace("arch"), "arch");
    assert_eq!(oid_namespace("popdex"), "popdex");
}

/// 4. OrderStore terminal orders stay terminal while allowing monotonic filled_quantity + VWAP updates.
#[test]
fn w2_1_order_store_terminal_monotonic_fill_and_cross_account_isolation() {
    let store = OrderStore::new();
    let initial = mk_order(
        "cl-1",
        "1001",
        "acc_a",
        "hyperliquid",
        OrderStatus::Canceled,
        1.0,
        0.2,
        None,
    );
    store.insert(initial);

    let updated = mk_order(
        "cl-1",
        "1001",
        "acc_a",
        "hyperliquid",
        OrderStatus::Canceled,
        1.0,
        0.5,
        Some(50_123.5),
    );
    let merged = store.apply_query(&updated);
    assert_eq!(merged.status, OrderStatus::Canceled);
    assert!((merged.filled_quantity - 0.5).abs() < 1e-12);
    assert_eq!(merged.average_fill_price, Some(50_123.5));

    let stale = mk_order(
        "cl-1",
        "1001",
        "acc_a",
        "hyperliquid",
        OrderStatus::Canceled,
        1.0,
        0.1,
        None,
    );
    let kept = store.apply_query(&stale);
    assert!((kept.filled_quantity - 0.5).abs() < 1e-12);

    let other = mk_order(
        "cl-other",
        "1001",
        "acc_b",
        "arcus",
        OrderStatus::Open,
        2.0,
        0.0,
        None,
    );
    store.insert(other);
    assert_eq!(store.get("cl-1").unwrap().account_id, "acc_a");
    assert_eq!(store.get("cl-other").unwrap().account_id, "acc_b");
}

/// 5. OrderStore migrates early WS fills keyed by oid into the bound cloid bucket
///    and purges superseded synthetic `local:*` fills so today's summary never double-counts.
#[test]
fn w2_1_early_ws_fill_migration_and_zero_double_count_today_summary() {
    let (db, dir) = temp_db("early_fill");
    let store = OrderStore::with_runtime(Arc::clone(&db), EventBus::new(64));
    let ts = now_ms();

    store.record_synthetic_fill(
        "cl-mig",
        TradeInfo {
            trade_id: "local:cl-mig".to_string(),
            order_id: "998877".to_string(),
            client_order_id: "cl-mig".to_string(),
            account_id: "acc_hl".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            quantity: 0.5,
            price: 60_000.0,
            fee: Some(1.0),
            fee_currency: Some("USDC".to_string()),
            timestamp: ts,
        },
    );

    store.record_fills(
        "998877",
        vec![TradeInfo {
            trade_id: "real-trade-1".to_string(),
            order_id: "998877".to_string(),
            client_order_id: "998877".to_string(),
            account_id: "acc_hl".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            quantity: 0.5,
            price: 60_010.0,
            fee: Some(1.2),
            fee_currency: Some("USDC".to_string()),
            timestamp: ts,
        }],
    );

    store.insert(mk_order(
        "cl-mig",
        "998877",
        "acc_hl",
        "hyperliquid",
        OrderStatus::Filled,
        0.5,
        0.5,
        Some(60_010.0),
    ));

    let fills: Vec<_> = store
        .list_fills()
        .into_iter()
        .filter(|f| f.order_id == "998877" || f.client_order_id == "cl-mig")
        .collect();
    assert_eq!(fills.len(), 1, "synthetic local:* fill must be replaced by real fill");
    assert_eq!(fills[0].trade_id, "real-trade-1");

    let summary = db
        .get_today_trading_summary(ts - 60_000)
        .expect("today summary");
    assert_eq!(summary.fill_count, 1, "today summary must never double-count local:* + real");
    let _ = std::fs::remove_dir_all(dir);
}

/// 6. Error classifier maps Chinese MinNotional & InsufficientMargin messages and ignores price literals.
#[test]
fn w2_3_and_w5_error_classification_min_notional_margin_and_price_token() {
    assert_eq!(
        classify_order_error("下单数量低于最小值"),
        OrderErrorKind::MinNotional
    );
    assert_eq!(
        classify_order_error("超过账户可用保证金"),
        OrderErrorKind::InsufficientMargin
    );
    assert_eq!(
        classify_order_error("可用保证金未知或不足"),
        OrderErrorKind::InsufficientMargin
    );
    assert_ne!(
        classify_order_error("limit price 429.50 rejected by book"),
        OrderErrorKind::RateLimited
    );
}

/// 7. PairLeaseManager: hydrated lease blocks competing sibling strategy.
#[test]
fn w1_4_pair_lease_blocks_competing_sibling_strategy() {
    let mgr = PairLeaseManager::new();
    mgr.hydrate_if_vacant("acc-a", "acc-b", "strat-a", "spread", "BTC");
    assert!(matches!(
        mgr.check_access("acc-a", "acc-b", "strat-b"),
        PairAccess::BlockedBySibling(_)
    ));
    assert!(matches!(
        mgr.check_access("acc-a", "acc-b", "strat-a"),
        PairAccess::OwnedBySelf(_)
    ));
}

/// 8. PairLeaseManager: release_by_strategy is idempotent and clears account lease tracking.
#[test]
fn w1_4_pair_lease_release_idempotent() {
    let mgr = PairLeaseManager::new();
    mgr.hydrate_if_vacant("acc-a", "acc-b", "s-1", "spread", "SOL");
    assert!(mgr.has_lease_for_account("acc-a"));
    assert!(mgr.has_lease_for_account("acc-b"));
    assert!(mgr.release_by_strategy("s-1"));
    assert!(!mgr.has_lease_for_account("acc-a"));
    assert!(!mgr.release_by_strategy("s-1"));
}

/// 9. PairLeaseManager: preempt cooldown enforces grace after `note_preempt_completed_at`.
#[test]
fn w1_6_arbiter_preempt_enforces_cooldown_after_completion() {
    let mgr = PairLeaseManager::new();
    let now = now_ms();
    mgr.hydrate_if_vacant("acc-a", "acc-b", "strat-rot", "rotation", "ETH");
    mgr.note_preempt_completed_at("acc-a", "acc-b", now);
    mgr.update_top_bid_at(
        "acc-a",
        "acc-b",
        LeaseBidInput {
            strategy_id: "strat-spr",
            kind: "spread",
            symbol: "BTC",
            score: 50.0,
            vol_usd_per_h: 5000.0,
            pair_margin_usd: 200.0,
            actionable_now: true,
        },
        now + 1_000,
    );
    let offer = mgr.check_preempt_offer_at("acc-a", "acc-b", "strat-rot", 1.0, now + 1_000);
    assert!(
        offer.is_none(),
        "arbiter must respect preempt cooldown window after completion"
    );
}

/// 10. PairLeaseManager: clearing a blocked strategy's bid prevents false preemption.
#[test]
fn w1_6_clearing_blocked_bid_prevents_false_preemption() {
    let mgr = PairLeaseManager::new();
    let now = now_ms();
    mgr.hydrate_if_vacant("acc-a", "acc-b", "strat-rot", "rotation", "ETH");
    mgr.update_top_bid_at(
        "acc-a",
        "acc-b",
        LeaseBidInput {
            strategy_id: "strat-spr",
            kind: "spread",
            symbol: "BTC",
            score: 50.0,
            vol_usd_per_h: 5000.0,
            pair_margin_usd: 200.0,
            actionable_now: true,
        },
        now,
    );
    mgr.clear_bid("acc-a", "acc-b", "strat-spr");
    let offer = mgr.check_preempt_offer_at("acc-a", "acc-b", "strat-rot", 1.0, now + 1_000);
    assert!(offer.is_none(), "cleared bid must never trigger preempt");
}

/// 11. `is_fresh_timestamps` rejects implausible future clock skew beyond 5 seconds.
#[test]
fn w5_realtime_is_fresh_timestamps_rejects_future_clock_skew() {
    let now = 1_700_000_000_000_i64;
    assert!(is_fresh_timestamps(now - 2_000, Some(now - 1_000), now));
    assert!(is_fresh_timestamps(now + 2_000, Some(now), now));
    assert!(!is_fresh_timestamps(now + 30_000, Some(now), now));
    assert!(!is_fresh_timestamps(now - 20_000, Some(now + 30_000), now));
}

/// 12. SQLite `premium_minutes` creates `idx_premium_minutes_ts` index and `prune_old` deletes
///     >10,000 old rows cleanly in batches while keeping fresh rows intact.
#[test]
fn w5_premium_minutes_index_and_batched_prune() {
    let (db, dir) = temp_db("premium_prune");

    let idx_count: i64 = db
        .transaction(|tx| {
            tx.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_premium_minutes_ts'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| e.to_string())
        })
        .expect("query sqlite_master");
    assert_eq!(idx_count, 1, "idx_premium_minutes_ts must exist");

    let old_ts_base = now_ms() - 100 * 86_400_000_i64;
    let fresh_ts_base = now_ms() - 60_000_i64;
    db.transaction(|tx| {
        let mut stmt = tx
            .prepare(
                "INSERT INTO premium_minutes(pair_key, minute_ts, bid_a, ask_a, bid_b, ask_b,
                 premium_open, premium_high, premium_low, premium_close, premium_mean,
                 premium_std_bps, sell_edge_max_bps, buy_edge_max_bps, samples)
                 VALUES (?1, ?2, 1, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 1)",
            )
            .map_err(|e| e.to_string())?;
        for i in 0..10_050_i64 {
            stmt.execute(rusqlite::params!["hl:lg:BTC", old_ts_base + i])
                .map_err(|e| e.to_string())?;
        }
        for i in 0..5_i64 {
            stmt.execute(rusqlite::params!["hl:lg:BTC", fresh_ts_base + i])
                .map_err(|e| e.to_string())?;
        }
        Ok(())
    })
    .expect("seed premium_minutes");

    prune_old(&db).expect("batched prune_old");

    let remaining: i64 = db
        .transaction(|tx| {
            tx.query_row("SELECT COUNT(*) FROM premium_minutes", [], |r| r.get(0))
                .map_err(|e| e.to_string())
        })
        .expect("count remaining");
    assert_eq!(remaining, 5, "batched prune_old must delete all 10,050 old rows and keep 5 fresh rows");
    let _ = std::fs::remove_dir_all(dir);
}

/// 13. WAL checkpoint runs cleanly without panicking on a fresh DB.
#[test]
fn w5_checkpoint_wal_runs_cleanly() {
    let (db, dir) = temp_db("wal_ckpt");
    db.checkpoint_wal();
    let _ = std::fs::remove_dir_all(dir);
}

/// 14. Strategy shutdown cancel broadcast runs cleanly without panicking.
#[test]
fn w2_4_signal_all_strategies_cancel_is_safe_and_idempotent() {
    deun_lib::strategy::runtime::signal_all_strategies_cancel();
    deun_lib::strategy::runtime::signal_all_strategies_cancel();
}

/// 15. OrderStore `has_active_for_account` guards credential rotation when any active order exists.
#[test]
fn w2_4_order_store_has_active_for_account_blocks_credential_rotation() {
    let store = OrderStore::new();
    assert!(!store.has_active_for_account("acc-rot"));
    store.insert(mk_order(
        "cl-open",
        "777",
        "acc-rot",
        "lighter",
        OrderStatus::Open,
        1.0,
        0.0,
        None,
    ));
    assert!(store.has_active_for_account("acc-rot"));
    store.insert(mk_order(
        "cl-open",
        "777",
        "acc-rot",
        "lighter",
        OrderStatus::Canceled,
        1.0,
        0.0,
        None,
    ));
    assert!(!store.has_active_for_account("acc-rot"));
}

/// 16. Cross-account order query with identical cloid/oid never overwrites another account's order.
#[test]
fn w2_1_apply_query_rejects_cross_account_mutation() {
    let store = OrderStore::new();
    store.insert(mk_order(
        "cl-shared",
        "5555",
        "acc-owner",
        "hyperliquid",
        OrderStatus::Open,
        1.0,
        0.0,
        None,
    ));
    let foreign = mk_order(
        "cl-shared",
        "5555",
        "acc-foreign",
        "hyperliquid",
        OrderStatus::Canceled,
        1.0,
        0.0,
        None,
    );
    let _ = store.apply_query(&foreign);
    let stored = store.get("cl-shared").expect("order still present");
    assert_eq!(stored.account_id, "acc-owner");
    assert_eq!(stored.status, OrderStatus::Open);
}

/// Post-audit A4-1: order_history upsert accepts older-ts terminal events over
/// non-terminal rows and blocks older non-terminal rows from overwriting newer rows.
#[test]
fn post_audit_a4_1_order_history_terminal_and_non_terminal_upsert_rules() {
    let (db, dir) = temp_db("a4_1_upsert");
    let mut open = mk_order(
        "cl-a4-1",
        "oid-a4-1",
        "acc-a",
        "hyperliquid",
        OrderStatus::Open,
        1.0,
        0.0,
        None,
    );
    open.updated_at = 2_000;
    db.save_order_history(&open);
    db.flush_order_history().expect("flush open");

    // Older-ts terminal event (clock skew) must still overwrite non-terminal row.
    let mut filled_older_ts = mk_order(
        "cl-a4-1",
        "oid-a4-1",
        "acc-a",
        "hyperliquid",
        OrderStatus::Filled,
        1.0,
        1.0,
        None,
    );
    filled_older_ts.updated_at = 1_500;
    db.save_order_history(&filled_older_ts);
    db.flush_order_history().expect("flush terminal");

    let rows = db.load_order_history_no_flush(20);
    let saved = rows
        .iter()
        .find(|o| o.client_order_id == "cl-a4-1")
        .expect("saved order");
    assert_eq!(saved.status, OrderStatus::Filled);
    assert!((saved.filled_quantity - 1.0).abs() < 1e-12);

    // Older non-terminal row with avg_fill_px must NOT overwrite newer non-terminal row.
    let mut newer_open = mk_order(
        "cl-a4-1b",
        "oid-a4-1b",
        "acc-a",
        "hyperliquid",
        OrderStatus::Open,
        1.0,
        0.2,
        None,
    );
    newer_open.updated_at = 3_000;
    db.save_order_history(&newer_open);
    db.flush_order_history().expect("flush newer_open");

    let mut older_partial = mk_order(
        "cl-a4-1b",
        "oid-a4-1b",
        "acc-a",
        "hyperliquid",
        OrderStatus::PartiallyFilled,
        1.0,
        0.2,
        Some(100.0),
    );
    older_partial.updated_at = 2_500;
    db.save_order_history(&older_partial);
    db.flush_order_history().expect("flush older_partial");

    let rows2 = db.load_order_history_no_flush(20);
    let saved2 = rows2
        .iter()
        .find(|o| o.client_order_id == "cl-a4-1b")
        .expect("saved2 order");
    assert_eq!(saved2.status, OrderStatus::Open);
    assert_eq!(saved2.average_fill_price, None);

    let _ = std::fs::remove_dir_all(dir);
}

/// Post-audit A1-6: terminal backfill in `apply_query_with_prev` bumps `updated_at`.
#[test]
fn post_audit_a1_6_terminal_backfill_bumps_updated_at() {
    let store = OrderStore::new();
    let mut initial = mk_order(
        "cl-a1-6",
        "",
        "acc-a",
        "hyperliquid",
        OrderStatus::Filled,
        1.0,
        1.0,
        None,
    );
    initial.updated_at = 1_000;
    store.insert(initial);

    let mut backfill = mk_order(
        "cl-a1-6",
        "oid-a1-6",
        "acc-a",
        "hyperliquid",
        OrderStatus::Filled,
        1.0,
        1.0,
        Some(99.5),
    );
    backfill.updated_at = 1_000;
    let (updated, _) = store.apply_query_with_prev(&backfill);
    assert_eq!(updated.order_id, "oid-a1-6");
    assert_eq!(updated.average_fill_price, Some(99.5));
    assert!(updated.updated_at > 1_000);
}

/// Post-audit A4-8: `classify_order_error` requires token boundary for `alo`.
#[test]
fn post_audit_a4_8_alo_word_boundary() {
    assert_ne!(
        classify_order_error("catalog rejected due to schema mismatch"),
        OrderErrorKind::PostOnlyCrossed
    );
    assert_eq!(
        classify_order_error("ALO order rejected: would cross book"),
        OrderErrorKind::PostOnlyCrossed
    );
}

/// Post-audit A4-9: `align_trigger_price` is case-insensitive and `fok` aligns as taker.
#[test]
fn post_audit_a4_9_precision_case_insensitive_trigger_and_fok() {
    use deun_lib::core::precision::{align_price_for_order_type, align_trigger_price};
    use rust_decimal::Decimal;

    let px = Decimal::new(1003, 1);
    let tick = Decimal::new(5, 1);
    let up = Decimal::new(1005, 1);
    let dn = Decimal::new(1000, 1);

    assert_eq!(align_trigger_price(px, tick, true, "TP"), up);
    assert_eq!(align_trigger_price(px, tick, false, "SL"), up);
    assert_eq!(align_price_for_order_type(px, tick, true, "fok"), up);
    assert_eq!(align_price_for_order_type(px, tick, false, "FOK"), dn);
}

/// Post-audit2 P2-A2: OrderStore clamps over-reported `filled_quantity` to `info.quantity`.
#[test]
fn post_audit2_p2_a2_order_store_clamps_overreported_filled_qty() {
    let store = OrderStore::new();
    let info = mk_order(
        "cl-p2-a2",
        "oid-p2-a2",
        "acc1",
        "hyperliquid",
        OrderStatus::Filled,
        1.0,
        1.5,
        Some(100.0),
    );
    store.insert(info);
    let stored = store.get("cl-p2-a2").expect("stored order");
    assert!(
        (stored.filled_quantity - 1.0).abs() < 1e-12,
        "filled_quantity must be clamped to quantity (1.0), got {}",
        stored.filled_quantity
    );
    assert!(stored.remaining_quantity.abs() < 1e-12);
}

/// Post-audit2 P2-B4: Arcus `to_quantums` returns clean Err instead of panicking on Decimal overflow.
#[test]
fn post_audit2_p2_b4_arcus_to_quantums_checked_div_no_panic() {
    let res = deun_lib::venues::arcus::order::to_quantums(1e20, 1e-12);
    assert!(res.is_err(), "extreme ratio must return Err instead of panicking");
}

/// Audit3 A1-2: OrderStore recomputes `remaining_quantity` when inconsistent or after clamping `filled_quantity`.
#[test]
fn audit3_a1_2_order_store_recomputes_inconsistent_remaining_quantity() {
    let store = OrderStore::new();
    let mut info = mk_order(
        "cl-a1-2",
        "oid-a1-2",
        "acc1",
        "hyperliquid",
        OrderStatus::PartiallyFilled,
        2.0,
        0.75,
        Some(100.0),
    );
    // Simulate a stale/inconsistent remaining_quantity from an upstream payload.
    info.remaining_quantity = 2.0;
    store.insert(info);
    let stored = store.get("cl-a1-2").expect("stored order");
    assert!(
        (stored.remaining_quantity - 1.25).abs() < 1e-12,
        "remaining_quantity must be recomputed to quantity - filled_quantity (1.25), got {}",
        stored.remaining_quantity
    );
}

/// Audit3 B1-1: Arcus `to_ticks_decimal` returns clean Err instead of panicking on Decimal overflow.
#[test]
fn audit3_b1_1_arcus_to_ticks_decimal_checked_div_no_panic() {
    let res = deun_lib::venues::arcus::order::to_ticks_decimal(rust_decimal::Decimal::MAX, 1e-12);
    assert!(res.is_err(), "extreme price/tick ratio must return Err instead of panicking");
}

/// Audit4 B-1: Arcus `map_order_error` preserves HTTP 418/429 status code on `VenueError::RateLimited`.
#[test]
fn audit4_b1_arcus_map_order_error_preserves_418_and_429_code() {
    let err_418 = deun_lib::venues::arcus::order::map_order_error(
        reqwest::StatusCode::from_u16(418).unwrap(),
        r#"{"error":"ip banned"}"#,
    );
    assert!(
        matches!(err_418, deun_lib::core::error::VenueError::RateLimited { code: Some(418), .. }),
        "expected RateLimited {{ code: Some(418) }}, got {err_418:?}"
    );
    let err_429 = deun_lib::venues::arcus::order::map_order_error(
        reqwest::StatusCode::TOO_MANY_REQUESTS,
        r#"{"error":"too many requests"}"#,
    );
    assert!(
        matches!(err_429, deun_lib::core::error::VenueError::RateLimited { code: Some(429), .. }),
        "expected RateLimited {{ code: Some(429) }}, got {err_429:?}"
    );
}

/// Audit4 D-2: `list_strategy_records(usize::MAX)` clamps safely without negative i64 SQLite wrap.
#[test]
fn audit4_d2_list_strategy_records_clamps_usize_max_without_wrap() {
    let dir = std::env::temp_dir().join(format!(
        "deun_audit4_d2_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    let paths = deun_lib::portable::PortablePaths {
        root: dir.clone(),
        data_dir: dir.clone(),
        db_path: dir.join("deun.db"),
        log_dir: dir.join("logs"),
        vault_key_path: dir.join("vault.key"),
        vault_enc_path: dir.join("vault.enc"),
    };
    let db = deun_lib::data_engine::DataEngine::open(paths).expect("open DataEngine");
    let rows = db.list_strategy_records(usize::MAX).expect("list_strategy_records(usize::MAX)");
    assert!(rows.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

/// Audit5 B-1: PopDEX receipt rate-limit detection catches JSON-RPC rate-limit errors wrapped as UnknownOutcome.
#[test]
fn audit5_b1_popdex_receipt_rate_limit_detects_wrapped_rpc_rate_limit() {
    let wrapped = deun_lib::core::error::VenueError::UnknownOutcome(
        "请求限流：quota exhausted".to_string(),
    );
    assert!(
        deun_lib::venues::popdex::order::is_receipt_rate_limit_error(&wrapped),
        "wrapped JSON-RPC rate-limit error must trigger receipt poll backoff"
    );
    let non_rl = deun_lib::core::error::VenueError::UnknownOutcome("timeout".to_string());
    assert!(!deun_lib::venues::popdex::order::is_receipt_rate_limit_error(&non_rl));
}

/// Audit5 B-2 & B-4: Lighter preserves 418/429 status code when JSON lacks `code`,
/// and both Lighter & Arcus classify HTTP 408 Request Timeout as UnknownOutcome (not Rejected).
#[test]
fn audit5_b2_b4_lighter_and_arcus_418_429_408_mapping() {
    let l418 = deun_lib::venues::lighter::order::map_order_error(
        reqwest::StatusCode::from_u16(418).unwrap(),
        "<html>ip ban</html>",
    );
    assert!(matches!(
        l418,
        deun_lib::core::error::VenueError::RateLimited { code: Some(418), .. }
    ));
    let l408 = deun_lib::venues::lighter::order::map_order_error(
        reqwest::StatusCode::REQUEST_TIMEOUT,
        "gateway timeout",
    );
    assert!(matches!(
        l408,
        deun_lib::core::error::VenueError::UnknownOutcome(_)
    ));
    let a408 = deun_lib::venues::arcus::order::map_order_error(
        reqwest::StatusCode::REQUEST_TIMEOUT,
        "request timeout",
    );
    assert!(matches!(
        a408,
        deun_lib::core::error::VenueError::UnknownOutcome(_)
    ));
}

fn sample_audit5_order_info() -> deun_lib::core::types::OrderInfo {
    deun_lib::core::types::OrderInfo {
        order_id: String::new(),
        client_order_id: "audit5-cloid".to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-1".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        status: deun_lib::core::types::OrderStatus::Filled,
        price: None,
        quantity: 1.0,
        filled_quantity: 1.0,
        remaining_quantity: 0.0,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
        error: None,
        origin: "manual".to_string(),
        created_at: 0,
        updated_at: 0,
    }
}

/// Audit5 A-1-ts: `conservative_fill_ts` anchors missing/zero `created_at` strictly in the past.
#[test]
fn audit5_a1_conservative_fill_ts_anchors_missing_created_at_in_past() {
    let mut info = sample_audit5_order_info();
    info.created_at = 0;
    let now = std::time::Instant::now();
    let ts = deun_lib::reconcile::conservative_fill_ts(&info, now, None);
    assert!(ts <= now, "conservative_fill_ts must never exceed query_at");
    if now.checked_sub(std::time::Duration::from_secs(1)).is_some() {
        assert!(
            ts < now,
            "missing created_at=0 must anchor strictly before query_at when monotonic clock allows"
        );
    }
}

/// Audit5 C-1 / F-2: `positive_fill_px` filters zero/NaN/negative `average_fill_price` before falling back to `price`.
#[test]
fn audit5_c1_positive_fill_px_filters_invalid_average_fill_price() {
    let mut info = sample_audit5_order_info();
    info.average_fill_price = Some(0.0);
    info.price = Some(102.5);
    assert_eq!(deun_lib::strategy::rescue::positive_fill_px(&info), Some(102.5));

    info.average_fill_price = Some(f64::NAN);
    assert_eq!(deun_lib::strategy::rescue::positive_fill_px(&info), Some(102.5));

    info.average_fill_price = Some(-5.0);
    info.price = Some(0.0);
    assert_eq!(deun_lib::strategy::rescue::positive_fill_px(&info), None);
}

/// Audit5 D-2 / F-2: Unix vault key open tightens loose 0644 permissions to 0600 and does not follow symlinks.
#[cfg(unix)]
#[test]
fn audit5_d2_d4_vault_key_tightens_0644_and_skips_symlink() {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!(
        "deun_audit5_vault_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    let data_dir = dir.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let key_path = data_dir.join("vault.key");
    let enc_path = data_dir.join("vault.enc");
    std::fs::write(&key_path, [7u8; 32]).unwrap();
    std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o644)).unwrap();

    let paths = deun_lib::portable::PortablePaths {
        root: dir.clone(),
        data_dir: data_dir.clone(),
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: key_path.clone(),
        vault_enc_path: enc_path.clone(),
    };
    let _vault = deun_lib::vault::VaultStore::open(&paths).expect("open vault");
    let mode = std::fs::symlink_metadata(&key_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600, "existing loose vault.key must be tightened to 0600");

    // Verify symlink target permissions are NOT altered when opening via symlink
    let target = data_dir.join("real_target.key");
    let link = data_dir.join("link_vault.key");
    std::fs::write(&target, [9u8; 32]).unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();
    let paths2 = deun_lib::portable::PortablePaths {
        root: dir.clone(),
        data_dir: data_dir.clone(),
        db_path: data_dir.join("deun2.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: link,
        vault_enc_path: data_dir.join("vault2.enc"),
    };
    assert!(deun_lib::vault::VaultStore::open(&paths2).is_err(), "symlink vault.key must be refused");
    let target_mode = std::fs::symlink_metadata(&target).unwrap().permissions().mode() & 0o777;
    assert_eq!(target_mode, 0o644, "symlink target permissions must not be modified");

    let _ = std::fs::remove_dir_all(&dir);
}

/// Audit6 B-P2-2: PopDEX JSON-RPC error mapper classifies numeric 418/429 and
/// "too many requests" as `RateLimited` instead of `Rejected`.
#[test]
fn audit6_popdex_rpc_error_maps_numeric_418_429_and_too_many_requests() {
    let e429 = deun_lib::venues::popdex::order::map_popdex_rpc_error(429, "Too many requests");
    assert!(
        matches!(e429, deun_lib::core::error::VenueError::RateLimited { code: Some(429), .. }),
        "numeric 429 must map to RateLimited, got {e429:?}"
    );
    let e418 = deun_lib::venues::popdex::order::map_popdex_rpc_error(418, "IP banned");
    assert!(
        matches!(e418, deun_lib::core::error::VenueError::RateLimited { code: Some(418), .. }),
        "numeric 418 must map to RateLimited, got {e418:?}"
    );
    let etmr = deun_lib::venues::popdex::order::map_popdex_rpc_error(-32099, "Too Many Requests");
    assert!(
        matches!(etmr, deun_lib::core::error::VenueError::RateLimited { .. }),
        "too many requests message must map to RateLimited, got {etmr:?}"
    );
}

/// Audit6 A-P2-1 / A-P2-2: `positive_finite_price` filters zero/NaN/negative
/// prices and `OrderInfo::apply_fill` ignores a corrupted non-positive prior average.
#[test]
fn audit6_positive_finite_price_and_apply_fill_filter_invalid_prices() {
    assert_eq!(deun_lib::execution::positive_finite_price(None), None);
    assert_eq!(deun_lib::execution::positive_finite_price(Some(0.0)), None);
    assert_eq!(deun_lib::execution::positive_finite_price(Some(-1.5)), None);
    assert_eq!(deun_lib::execution::positive_finite_price(Some(f64::NAN)), None);
    assert_eq!(deun_lib::execution::positive_finite_price(Some(f64::INFINITY)), None);
    assert_eq!(deun_lib::execution::positive_finite_price(Some(42.5)), Some(42.5));

    let mut info = sample_audit5_order_info();
    info.status = deun_lib::core::types::OrderStatus::Open;
    info.quantity = 2.0;
    info.filled_quantity = 0.0;
    info.remaining_quantity = 2.0;
    info.average_fill_price = Some(0.0);
    info.apply_fill(1.0, 100.0, 1_000).expect("apply fill");
    assert_eq!(info.average_fill_price, Some(100.0));
}



/// Audit9 P1-2: Cross-pair shared-account same-symbol exclusivity must prevent
/// two distinct pairs sharing an account from opening the same symbol concurrently.
#[test]
fn audit9_cross_pair_shared_account_blocks_duplicate_symbol() {
    use deun_lib::strategy::arbiter::{LeaseAcquireRequest, PairLeaseManager};
    let mgr = PairLeaseManager::new();
    let mut g1 = mgr
        .try_acquire_pending_at(
            LeaseAcquireRequest {
                acc_a: "acc_shared",
                acc_b: "acc_b",
                strategy_id: "strat_1",
                kind: "rotation",
                symbol: "BTC",
                master_enabled: true,
                record_only: false,
            },
            1_000,
        )
        .expect("first pair lease on BTC must succeed");
    g1.commit();

    // Same symbol on another pair sharing acc_shared must be blocked.
    let err = mgr
        .try_acquire_pending_at(
            LeaseAcquireRequest {
                acc_a: "acc_shared",
                acc_b: "acc_c",
                strategy_id: "strat_2",
                kind: "spread",
                symbol: "btc",
                master_enabled: true,
                record_only: false,
            },
            1_100,
        )
        .unwrap_err();
    assert!(
        err.contains("同账号同币种互斥"),
        "expected cross-pair shared-account rejection, got: {err}"
    );

    // Different symbol on the overlapping pair is still allowed.
    let mut g2 = mgr
        .try_acquire_pending_at(
            LeaseAcquireRequest {
                acc_a: "acc_shared",
                acc_b: "acc_c",
                strategy_id: "strat_2",
                kind: "spread",
                symbol: "ETH",
                master_enabled: true,
                record_only: false,
            },
            1_200,
        )
        .expect("different symbol on overlapping pair should succeed");
    g2.commit();
}

/// Audit9 P2-1: URL redaction must strip credentials even when an unencoded
/// password contains `?`, `#`, or `/`, while leaving `@` inside query strings safe.
#[test]
fn audit9_redact_url_handles_special_chars_in_password() {
    assert_eq!(
        deun_lib::net::redact_url_for_log("http://user:p?ass@proxy.local:8080/path?q=1"),
        "http://proxy.local:8080/path"
    );
    assert_eq!(
        deun_lib::net::redact_url_for_log("http://user:p#ass@proxy.local:8080/path"),
        "http://proxy.local:8080/path"
    );
    assert_eq!(
        deun_lib::net::redact_url_for_log("http://user:p/ass@proxy.local:8080/path"),
        "http://proxy.local:8080/path"
    );
    assert_eq!(
        deun_lib::net::redact_url_for_log("https://api.example.com/v1/users?email=a@b.com"),
        "https://api.example.com/v1/users"
    );
}

/// Audit9 P2-10: Rotation entry timing fails closed on NaN timeout and cold-start NaN basis.
#[test]
fn audit9_timing_nan_timeout_and_cold_nan_basis_fail_closed() {
    use deun_lib::strategy::rotation::timing::{BasisMidlineRing, TimingDecision};
    let cold = BasisMidlineRing::new(4.0);
    let d1 = cold.evaluate_entry(10_000, 10_000, f64::NAN, true, 2.0, 30.0);
    assert!(
        matches!(d1, TimingDecision::Wait { .. }),
        "cold ring with NaN basis must Wait, got {d1:?}"
    );
    let d2 = cold.evaluate_entry(10_000, 10_000, f64::NAN, true, 2.0, f64::NAN);
    assert!(
        matches!(d2, TimingDecision::Wait { .. }),
        "NaN timing_timeout_min must not coerce to 0.0 immediate TimeoutExecute, got {d2:?}"
    );
}

/// Audit9 P1-1: Windows CI workflow must build frontend `dist/` before `cargo clippy`.
#[test]
fn audit9_windows_ci_builds_frontend_before_clippy() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let wf = std::fs::read_to_string(manifest_dir.join("../.github/workflows/build.yml"))
        .expect("read build.yml");
    let win_section = wf
        .split("check-linux:")
        .next()
        .expect("build-windows section");
    let build_pos = win_section
        .find("npm run build")
        .expect("build-windows must run npm run build");
    let clippy_pos = win_section
        .find("cargo clippy")
        .expect("build-windows must run cargo clippy");
    assert!(
        build_pos < clippy_pos,
        "npm run build ({build_pos}) must precede cargo clippy ({clippy_pos}) in build-windows"
    );
}

/// Audit10 P1 (A1-01): Cross-pair shared-account exclusivity must normalize base symbols
/// so venue-native suffixes/prefixes (`BTC-USD`, `io:BTC`, `BTC-PERP`) collide with `BTC`.
#[test]
fn audit10_cross_pair_shared_account_normalizes_base_symbol() {
    use deun_lib::strategy::arbiter::{LeaseAcquireRequest, PairLeaseManager};
    let mgr = PairLeaseManager::new();
    let mut g1 = mgr
        .try_acquire_pending_at(
            LeaseAcquireRequest {
                acc_a: "acc_shared",
                acc_b: "acc_b",
                strategy_id: "strat_spread",
                kind: "spread",
                symbol: "BTC-USD",
                master_enabled: true,
                record_only: false,
            },
            1_000,
        )
        .expect("first pair lease should succeed");
    g1.commit();

    for variant in ["BTC", "io:BTC", "BTC-PERP", "btc/usdc"] {
        let err = mgr
            .try_acquire_pending_at(
                LeaseAcquireRequest {
                    acc_a: "acc_shared",
                    acc_b: "acc_c",
                    strategy_id: "strat_rot",
                    kind: "rotation",
                    symbol: variant,
                    master_enabled: true,
                    record_only: false,
                },
                1_100,
            )
            .expect_err("shared account with same base symbol variant must be rejected");
        assert!(
            err.contains("同账号同币种互斥"),
            "unexpected error for {variant}: {err}"
        );
    }
}

/// Audit10 A4-03: URL redaction must strip credentials even when an unencoded password
/// starts with digits followed by `/`.
#[test]
fn audit10_redact_url_handles_numeric_prefix_slash_password() {
    assert_eq!(
        deun_lib::net::redact_url_for_log("http://user:1234/pass@127.0.0.1:7897/v1?k=1"),
        "http://127.0.0.1:7897/v1"
    );
}

/// Audit11 A4-01: URL redaction preserves `host:port/@handle` paths, redacts
/// unencoded-slash userinfo, and never searches for `@` past `?` or `#`.
#[test]
fn audit11_redact_url_edge_cases() {
    use deun_lib::net::redact_url_for_log;
    assert_eq!(
        redact_url_for_log("https://example.com:443/@username/feed"),
        "https://example.com:443/@username/feed"
    );
    assert_eq!(
        redact_url_for_log("http://my/secret/token@127.0.0.1:7897"),
        "http://127.0.0.1:7897"
    );
    assert_eq!(
        redact_url_for_log("http://alice:p/ss@127.0.0.1:7897/path?email=u@evil.com"),
        "http://127.0.0.1:7897/path"
    );
    assert_eq!(
        redact_url_for_log("https://example.com/path?email=u@evil.com"),
        "https://example.com/path"
    );
}

/// Audit11 A4-02: NO_PROXY bypass matching handles wildcard, exact hosts,
/// domain suffixes, ports, and IPv6 literals.
#[test]
fn audit11_no_proxy_bypass_matching() {
    use deun_lib::net::proxy::host_matches_no_proxy;
    assert!(host_matches_no_proxy("api.example.com", Some(443), "*"));
    assert!(host_matches_no_proxy("localhost", Some(8080), "localhost,127.0.0.1"));
    assert!(host_matches_no_proxy("sub.internal.local", Some(443), ".internal.local"));
    assert!(host_matches_no_proxy("internal.local", Some(443), ".internal.local"));
    assert!(host_matches_no_proxy("ws.exchange.io", Some(443), "exchange.io:443"));
    assert!(!host_matches_no_proxy("ws.exchange.io", Some(8443), "exchange.io:443"));
    assert!(host_matches_no_proxy("::1", Some(8080), "[::1]:8080"));
    assert!(!host_matches_no_proxy("::1", Some(443), "[::1]:8080"));
    assert!(!host_matches_no_proxy("evil-internal.local", Some(443), ".internal.local"));
    assert!(!host_matches_no_proxy("api.hyperliquid.xyz", Some(443), "localhost,127.0.0.1,.corp.local"));
}

/// Audit11 A3-07: Arcus HTTP 409/425 map to UnknownOutcome and 4xx Rejected preserves HTTP code.
#[test]
fn audit11_arcus_error_mapping_409_425_unknown_and_4xx_code() {
    use deun_lib::core::error::VenueError;
    use deun_lib::venues::arcus::order::map_order_error;

    let e409 = map_order_error(reqwest::StatusCode::CONFLICT, r#"{"message":"conflict"}"#);
    assert!(
        matches!(e409, VenueError::UnknownOutcome(_)),
        "HTTP 409 must map to UnknownOutcome, got {e409:?}"
    );
    let e425 = map_order_error(reqwest::StatusCode::TOO_EARLY, r#"{"message":"too early"}"#);
    assert!(
        matches!(e425, VenueError::UnknownOutcome(_)),
        "HTTP 425 must map to UnknownOutcome, got {e425:?}"
    );
    let e400 = map_order_error(reqwest::StatusCode::BAD_REQUEST, r#"{"message":"bad qty"}"#);
    assert!(
        matches!(e400, VenueError::Rejected { code: Some(400), .. }),
        "HTTP 400 must preserve code=Some(400), got {e400:?}"
    );
}

/// Audit11 A2-03: Non-finite maker/taker fee inputs fail closed (return None)
/// instead of silently coercing to zero fee.
#[test]
fn audit11_funding_non_finite_fee_fails_closed() {
    use deun_lib::strategy::funding::{evaluate_funding, FundingLegInput, MakerFeeRole};
    let good = FundingLegInput {
        rate_raw: Some(0.0005),
        next_rate_raw: None,
        interval_hours: Some(1.0),
        taker_fee: 0.0005,
        maker_fee: 0.0002,
    };
    let nan_fee = FundingLegInput {
        rate_raw: Some(-0.0005),
        next_rate_raw: None,
        interval_hours: Some(1.0),
        taker_fee: f64::NAN,
        maker_fee: f64::NAN,
    };
    assert!(
        evaluate_funding(&good, &nan_fee, MakerFeeRole::None, 240.0).is_none(),
        "NaN fee must fail closed (None), never coerce to zero fee"
    );
}

/// Audit11 A1-04 & A2-01: Static guards ensuring cancel_order Rejected does not
/// swallow live PartiallyFilled orders and runtime actor_gen is globally monotonic.
#[test]
fn audit11_cancel_rejected_and_monotonic_actor_gen_guards() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let exec_src = std::fs::read_to_string(manifest_dir.join("src/execution/mod.rs"))
        .expect("execution/mod.rs");
    assert!(
        !exec_src.contains("updated.status.is_terminal() || updated.filled_quantity > 0.0"),
        "cancel_order Rejected branch must not treat live PartiallyFilled as Ok"
    );
    let rt_src = std::fs::read_to_string(manifest_dir.join("src/strategy/runtime/mod.rs"))
        .expect("runtime/mod.rs");
    assert!(
        rt_src.contains("static NEXT_ACTOR_GEN:") && rt_src.contains("NEXT_ACTOR_GEN.fetch_add"),
        "runtime must use globally monotonic NEXT_ACTOR_GEN via fetch_add"
    );
}

/// Audit12 A4-2: URL redaction must preserve benign `@domain` segments in the path
/// when the authority is already a valid FQDN/IP.
#[test]
fn audit12_redact_url_preserves_email_in_path() {
    use deun_lib::net::redact_url_for_log;
    assert_eq!(
        redact_url_for_log("https://api.example.com/users/alice@example.org/profile"),
        "https://api.example.com/users/alice@example.org/profile"
    );
    assert_eq!(
        redact_url_for_log("https://api.example.com:8443/users/alice@example.org/profile?k=1"),
        "https://api.example.com:8443/users/alice@example.org/profile"
    );
}

/// Audit12 A4-1 & A4-5: Windows ProxyOverride parsing and port-qualified NO_PROXY matching.
#[test]
fn audit12_windows_proxy_override_and_port_no_proxy() {
    use deun_lib::net::proxy::{host_matches_no_proxy, parse_windows_proxy_override};
    let parsed = parse_windows_proxy_override("<local>;127.*;*.corp.local;api.internal:8080")
        .expect("non-empty override");
    assert!(host_matches_no_proxy("intranet", Some(443), &parsed));
    assert!(host_matches_no_proxy("127.0.0.5", Some(7897), &parsed));
    assert!(host_matches_no_proxy("svc.corp.local", Some(443), &parsed));
    assert!(host_matches_no_proxy("api.internal", Some(8080), &parsed));
    assert!(!host_matches_no_proxy("api.internal", Some(443), &parsed));
    assert!(!host_matches_no_proxy("api.hyperliquid.xyz", Some(443), &parsed));
}

/// Audit12 A1-2: PairLeaseManager::active_symbols_by_account must emit normalized base symbols.
#[test]
fn audit12_arbiter_active_symbols_normalizes_venue_suffix() {
    use deun_lib::strategy::arbiter::{LeaseAcquireRequest, PairLeaseManager};
    let mgr = PairLeaseManager::new();
    let _guard = mgr
        .try_acquire_pending(LeaseAcquireRequest {
            acc_a: "acc-a",
            acc_b: "acc-b",
            strategy_id: "strat-1",
            kind: "rotation",
            symbol: "BTC-PERP",
            master_enabled: true,
            record_only: false,
        })
        .expect("lease should be acquired");
    let by_acc = mgr.active_symbols_by_account();
    assert_eq!(by_acc.get("acc-a").map(|v| v.as_slice()), Some(&["BTC".to_string()][..]));
    assert_eq!(by_acc.get("acc-b").map(|v| v.as_slice()), Some(&["BTC".to_string()][..]));
}

/// Audit13 B4-4 / B6-3: Vault must refuse to read `vault.enc` through a Unix symlink
/// (complementing `audit5_d2_d4` which covers symlinked `vault.key`).
#[cfg(unix)]
#[test]
fn audit13_vault_refuses_symlink_enc_file() {
    use deun_lib::portable::PortablePaths;
    use deun_lib::vault::VaultStore;
    let root = std::env::temp_dir().join(format!(
        "deun-audit13-vault-enc-symlink-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("data");
    std::fs::create_dir_all(&data_dir).expect("create temp data dir");
    let key_path = data_dir.join("vault.key");
    std::fs::write(&key_path, [0x42u8; 32]).expect("write regular key");
    let real_enc = data_dir.join("real.enc");
    std::fs::write(&real_enc, b"not-real-ciphertext").expect("write real enc");
    let link_enc = data_dir.join("vault.enc");
    std::os::unix::fs::symlink(&real_enc, &link_enc).expect("create enc symlink");
    let paths = PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: key_path,
        vault_enc_path: link_enc,
        root: root.clone(),
        data_dir,
    };
    let err = match VaultStore::open(&paths) {
        Ok(_) => panic!("VaultStore::open must refuse symlinked vault.enc"),
        Err(e) => e,
    };
    let _ = std::fs::remove_dir_all(&root);
    assert!(
        err.to_string().contains("symlink"),
        "expected symlink rejection error, got: {err}"
    );
}

/// Audit13 B4-1 & B4-3: Windows IPv4 prefix wildcards normalize to CIDR, WS matcher
/// supports IPv4/IPv6 CIDR, and malformed port suffixes never fail-open to all ports.
#[test]
fn audit13_no_proxy_cidr_windows_wildcards_and_malformed_port() {
    use deun_lib::net::proxy::{host_matches_no_proxy, parse_windows_proxy_override};
    let parsed = parse_windows_proxy_override("127.*;10.*;192.168.*;<local>")
        .expect("parse windows override");
    assert!(parsed.contains("127.0.0.0/8"), "got {parsed}");
    assert!(parsed.contains("10.0.0.0/8"), "got {parsed}");
    assert!(parsed.contains("192.168.0.0/16"), "got {parsed}");
    assert!(host_matches_no_proxy("10.20.30.40", Some(443), &parsed));
    assert!(host_matches_no_proxy("192.168.5.9", Some(443), &parsed));
    assert!(!host_matches_no_proxy("192.169.5.9", Some(443), &parsed));
    assert!(host_matches_no_proxy("fd12::1", Some(443), "fd00::/8"));
    assert!(!host_matches_no_proxy("fe80::1", Some(443), "fd00::/8"));

    // Malformed / zero ports must be skipped rather than matching all ports.
    assert!(!host_matches_no_proxy("example.com", Some(443), "example.com:abc"));
    assert!(!host_matches_no_proxy("example.com", Some(443), "example.com:"));
    assert!(!host_matches_no_proxy("example.com", Some(443), "example.com:0"));
    assert!(!host_matches_no_proxy("::1", Some(443), "[::1]:abc"));
    assert!(!host_matches_no_proxy("::1", Some(443), "[::1]:"));
    assert!(host_matches_no_proxy("::1", Some(8080), "[::1]:8080"));
}

/// Audit13 B4-5: Best-effort log flush must be safe and non-blocking even when
/// `logging::init` was never called.
#[test]
fn audit13_logging_flush_best_effort_noop_when_uninitialized() {
    deun_lib::logging::flush_best_effort(std::time::Duration::from_millis(50));
}

/// Audit14 C4-1 & C4-5: ProxyOverride changes share the 10s flap debounce,
/// direct-mode override changes never trigger spurious reconnects, and
/// bracketed IPv6 CIDRs like `[::1]/128` match cleanly.
#[test]
fn audit14_proxy_override_debounce_and_bracketed_ipv6_cidr() {
    use deun_lib::net::proxy::{host_matches_no_proxy, OsProxyWatcherState};
    let mut w = OsProxyWatcherState::new_with_override(
        Some("http://127.0.0.1:7890".to_string()),
        Some("localhost".to_string()),
    );
    // First override change fires immediately while proxy is active.
    let c1 = w
        .observe_with_override(
            Some("http://127.0.0.1:7890".to_string()),
            Some("localhost,10.0.0.0/8".to_string()),
            1_000,
        )
        .expect("initial override change should commit");
    assert!(!c1.proxy_changed && c1.override_changed);

    // Rapid override-only change within 10s flap window must be debounced on 1st sample
    // while keeping the active proxy unchanged, then commit on the 2nd identical sample.
    assert!(w
        .observe_with_override(
            Some("http://127.0.0.1:7890".to_string()),
            Some("localhost,192.168.0.0/16".to_string()),
            3_000,
        )
        .is_none());
    let c_ovr = w
        .observe_with_override(
            Some("http://127.0.0.1:7890".to_string()),
            Some("localhost,192.168.0.0/16".to_string()),
            6_000,
        )
        .expect("second identical override-only sample should commit");
    assert!(!c_ovr.proxy_changed && c_ovr.override_changed);

    // Rapid toggle to direct mode within 10s flap window must be debounced on 1st sample.
    assert!(w
        .observe_with_override(None, None, 9_000)
        .is_none());
    // 2nd consecutive identical sample commits the switch.
    let c2 = w
        .observe_with_override(None, None, 12_000)
        .expect("second identical sample should commit");
    assert!(c2.proxy_changed && c2.proxy.is_none());

    // Direct mode: override-only changes must never trigger a reconnect.
    assert!(w
        .observe_with_override(None, Some("127.0.0.0/8".to_string()), 30_000)
        .is_none());

    // Bracketed IPv6 CIDR matches IPv6 host.
    assert!(host_matches_no_proxy("::1", Some(443), "[::1]/128"));
    assert!(host_matches_no_proxy("fd12::1", Some(443), "[fd00::]/8"));
    assert!(!host_matches_no_proxy("fe80::1", Some(443), "[fd00::]/8"));
}

#[test]
fn post_53c2a2c_fee_window_ignores_prior_round_orders_within_2s_and_accepts_skewed_fills() {
    use deun_lib::core::types::{OrderInfo, OrderStatus, TradeInfo};
    use deun_lib::store::orders::OrderStore;

    let store = OrderStore::new();
    // Prior round order created 1.5s before current round `since_ms = 10_000`.
    store.insert(OrderInfo {
        order_id: "oid-prev".into(),
        client_order_id: "cloid-prev".into(),
        account_id: "acc-a".into(),
        exchange_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        order_type: "ioc".into(),
        price: Some(100_000.0),
        quantity: 0.1,
        filled_quantity: 0.1,
        remaining_quantity: 0.0,
        average_fill_price: Some(100_000.0),
        status: OrderStatus::Filled,
        reduce_only: false,
        origin: "strategy:s-b2b".into(),
        created_at: 8_500,
        updated_at: 8_600,
        error: None,
        trigger_px: None,
        tpsl: None,
        is_position_tpsl: false,
    });
    store.record_fills("cloid-prev", vec![TradeInfo {
        trade_id: "t-prev".into(),
        order_id: "oid-prev".into(),
        client_order_id: "cloid-prev".into(),
        account_id: "acc-a".into(),
        exchange_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        price: 100_000.0,
        quantity: 0.1,
        fee: Some(5.0),
        fee_currency: Some("USDC".into()),
        timestamp: 8_550,
    }]);

    // Current round order created at 10_000 with exchange fill timestamp skewed -500ms (9_500).
    store.insert(OrderInfo {
        order_id: "oid-cur".into(),
        client_order_id: "cloid-cur".into(),
        account_id: "acc-a".into(),
        exchange_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        side: "sell".into(),
        order_type: "ioc".into(),
        price: Some(100_000.0),
        quantity: 0.1,
        filled_quantity: 0.1,
        remaining_quantity: 0.0,
        average_fill_price: Some(100_000.0),
        status: OrderStatus::Filled,
        reduce_only: false,
        origin: "strategy:s-b2b".into(),
        created_at: 10_000,
        updated_at: 10_100,
        error: None,
        trigger_px: None,
        tpsl: None,
        is_position_tpsl: false,
    });
    store.record_fills("cloid-cur", vec![TradeInfo {
        trade_id: "t-cur".into(),
        order_id: "oid-cur".into(),
        client_order_id: "cloid-cur".into(),
        account_id: "acc-a".into(),
        exchange_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        side: "sell".into(),
        price: 100_000.0,
        quantity: 0.1,
        fee: Some(1.25),
        fee_currency: Some("USDC".into()),
        timestamp: 9_500,
    }]);

    let fee = store
        .sum_real_fill_fees_usd_for_orders("strategy:s-b2b", &[], &[], 10_000, 12_000, 1)
        .expect("must not fail coverage due to prior-round order or -500ms fill clock skew");
    assert!((fee - 1.25).abs() < 1e-12, "expected only current round fee 1.25, got {fee}");
}

#[test]
fn post_53c2a2c_migrate_early_fills_backfills_terminal_average_fill_price() {
    use deun_lib::core::types::{OrderInfo, OrderStatus, TradeInfo};
    use deun_lib::store::orders::OrderStore;

    let store = OrderStore::new();
    // Early fill arrives under order_id before cloid binding.
    store.record_fills("oid-early-1", vec![TradeInfo {
        trade_id: "t-early-1".into(),
        order_id: "oid-early-1".into(),
        client_order_id: "oid-early-1".into(),
        account_id: "acc-a".into(),
        exchange_id: "hyperliquid".into(),
        symbol: "ETH".into(),
        side: "buy".into(),
        price: 2_500.0,
        quantity: 2.0,
        fee: Some(1.0),
        fee_currency: Some("USDC".into()),
        timestamp: 5_000,
    }]);

    // Terminal order arrives with `average_fill_price: None` and binds cloid -> order_id.
    store.insert(OrderInfo {
        order_id: "oid-early-1".into(),
        client_order_id: "cloid-early-1".into(),
        account_id: "acc-a".into(),
        exchange_id: "hyperliquid".into(),
        symbol: "ETH".into(),
        side: "buy".into(),
        order_type: "ioc".into(),
        price: Some(2_505.0),
        quantity: 2.0,
        filled_quantity: 2.0,
        remaining_quantity: 0.0,
        average_fill_price: None,
        status: OrderStatus::Filled,
        reduce_only: false,
        origin: "manual".into(),
        created_at: 4_900,
        updated_at: 5_050,
        error: None,
        trigger_px: None,
        tpsl: None,
        is_position_tpsl: false,
    });

    let stored = store.get("cloid-early-1").expect("order stored");
    assert_eq!(stored.average_fill_price, Some(2_500.0));
}

#[test]
fn post_53c2a2c_validation_rejects_negative_min_apr_and_extreme_spread_bounds() {
    use deun_lib::strategy::rotation::params::RotationParams;
    use deun_lib::strategy::{validate_params, SpreadParams};

    let mut rp = RotationParams { min_apr_pct: -1.0, ..Default::default() };
    assert!(rp.validate().is_err(), "negative min_apr_pct must be rejected");
    rp.min_apr_pct = 0.0;
    assert!(rp.validate().is_ok(), "zero min_apr_pct must be accepted");

    let mut sp = SpreadParams { leg_slippage_bps: 5_000.0, ..Default::default() };
    assert!(validate_params(&sp, "spread", "manual").is_err());
    sp.leg_slippage_bps = 20.0;
    sp.max_price_diff_bps = 20_000.0;
    assert!(validate_params(&sp, "spread", "manual").is_err());
    sp.max_price_diff_bps = 500.0;
    sp.cooldown_sec = 7_200.0;
    assert!(validate_params(&sp, "spread", "manual").is_err());
}

#[test]
fn regression_post_436a895_manual_spread_zero_leverage_and_lease_release_and_tpsl_lock() {
    let runtime_src = include_str!("../src/strategy/runtime/mod.rs");
    assert!(
        runtime_src.contains(r#"base.mode != "auto""#)
            && runtime_src.contains("base.params.leverage_a == 0.0")
            && runtime_src.contains("auto_leverage_for_pair(deps, &base)"),
        "manual spread 0/0 auto-max leverage must be resolved in runtime::run_one_instance"
    );

    let engine_src = include_str!("../src/strategy/spread/engine.rs");
    assert!(
        engine_src.contains("(!is_closing && triggered_rescue && matched == 0.0 && !rescue_failed)"),
        "opening-round clean orphan flatten must immediately trigger flat-verified lease release"
    );

    let exec_src = include_str!("../src/execution/mod.rs");
    assert!(
        exec_src.contains("try_insert_pair_if_no_unresolved_duplicate_deferred"),
        "place_position_tpsl_pair must guard adapter pointer & insert under strategy_cfg_lock"
    );

    let rot_src = concat!(
        include_str!("../src/strategy/rotation/exec/mod.rs"),
        include_str!("../src/strategy/rotation/exec/open.rs"),
        include_str!("../src/strategy/rotation/exec/holding.rs"),
        include_str!("../src/strategy/rotation/exec/close.rs"),
        include_str!("../src/strategy/rotation/exec/protect_sync.rs"),
    );
    assert!(
        rot_src.contains("sz.is_finite() && sz > 0.0"),
        "BBO-only executable close PnL must reject non-positive/NaN top-of-book size while allowing placeholder BBO qty"
    );
    assert!(
        engine_src.contains("let close_now = crate::core::util::now_ms().max(now);"),
        "spread close must advance round close timestamp past order execution"
    );

    let accts_src = include_str!("../src/commands/accounts.rs");
    assert!(
        accts_src.contains("let zeroize_and_err ="),
        "update_account_checked_sync must zeroize plaintext credentials on all pre-flight rejections"
    );

    let orders_src = include_str!("../src/store/orders.rs");
    assert!(
        orders_src.contains("if moved > 0 && remove_key"),
        "migrate_early_fills must only purge old_key in SQLite when no other account's fills remain"
    );
}

#[test]
fn aud1_resolve_lease_symbols_and_steps_handles_suffix_venues() {
    use deun_lib::bus::EventBus;
    use deun_lib::core::market::Instrument;
    use deun_lib::core::types::AccountLive;
    use deun_lib::market::catalog::MarketCatalog;
    use deun_lib::strategy::common::resolve_lease_symbols_and_steps_by_accounts;

    let catalog = MarketCatalog::new(EventBus::new(16));
    catalog.replace_rows_for_bench(
        "arcus",
        &[Instrument {
            exchange_id: "arcus".into(),
            symbol: "BTC-USD".into(),
            tick_size: Some(0.1),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            max_leverage: Some(50.0),
            maintenance_margin_fraction: None,
            funding_interval_h: Some(1.0),
            settlement_currency: "USDC".into(),
            market_id: None,
            status: "active".into(),
            updated_at: 1_000,
        }],
    );
    catalog.replace_rows_for_bench(
        "arch",
        &[Instrument {
            exchange_id: "arch".into(),
            symbol: "BTC-PERP".into(),
            tick_size: Some(0.1),
            step_size: Some(0.005),
            min_notional: Some(10.0),
            max_leverage: Some(50.0),
            maintenance_margin_fraction: None,
            funding_interval_h: Some(1.0),
            settlement_currency: "USDC".into(),
            market_id: None,
            status: "active".into(),
            updated_at: 1_000,
        }],
    );

    let live_a = AccountLive {
        account_id: "acc-arcus".into(),
        adapter_id: "arcus".into(),
        wallet_key: None,
        status: "connected".into(),
        latency_ms: Some(10),
        equity_usd: 1000.0,
        available_usd: Some(1000.0),
        pnl_usd: Some(0.0),
        currency: "USDC".into(),
        positions: Vec::new(),
        error: None,
        source: "ws".into(),
        degraded: false,
        ts: 1_000,
    };
    let live_b = AccountLive {
        account_id: "acc-arch".into(),
        adapter_id: "arch".into(),
        ..live_a.clone()
    };
    let (sym_a, sym_b, step_a, step_b) =
        resolve_lease_symbols_and_steps_by_accounts(&catalog, Some(&live_a), Some(&live_b), "BTC");
    assert_eq!(sym_a, "BTC-USD");
    assert_eq!(sym_b, "BTC-PERP");
    assert!((step_a - 0.001).abs() < 1e-12);
    assert!((step_b - 0.005).abs() < 1e-12);
}

#[test]
fn ex_f1_delete_local_trade_fills_removes_only_migrated_account_rows() {
    use deun_lib::core::types::TradeInfo;

    let (db, dir) = temp_db("ex_f1");
    let fill_a = TradeInfo {
        trade_id: "local:accA:1".into(),
        order_id: "oid-shared".into(),
        client_order_id: "oid-shared".into(),
        account_id: "accA".into(),
        exchange_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        price: 100.0,
        quantity: 1.0,
        fee: Some(0.0),
        fee_currency: Some("USDC".into()),
        timestamp: 1_000,
    };
    let fill_b = TradeInfo {
        trade_id: "local:accB:1".into(),
        account_id: "accB".into(),
        ..fill_a.clone()
    };
    db.save_trade_fills("oid-shared", false, &[fill_a.clone(), fill_b.clone()]);
    db.delete_local_trade_fills("accA", "oid-shared", &["local:accA:1".to_string()]);
    db.flush_order_history().expect("flush");

    let loaded = db.load_trade_fills(100);
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].trade_id, "local:accB:1");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn round12_audit_remediation_invariants_hold() {
    let maker_src = include_str!("../src/strategy/rotation/maker.rs");
    assert!(
        maker_src.contains("pub leg_account_id: String,"),
        "R1-ROT-4: OrphanRollbackInfo must propagate leg_account_id"
    );
    assert!(
        maker_src.contains("filled_a,\n            avg_a: avg_px_a,\n            filled_b,\n            avg_b: avg_px_b,"),
        "R1-ROT-1: reduce_only resolve_asymmetric_fill must preserve filled_a/filled_b and averages"
    );

    let rot_exec_src = concat!(
        include_str!("../src/strategy/rotation/exec/mod.rs"),
        include_str!("../src/strategy/rotation/exec/open.rs"),
        include_str!("../src/strategy/rotation/exec/holding.rs"),
        include_str!("../src/strategy/rotation/exec/close.rs"),
        include_str!("../src/strategy/rotation/exec/protect_sync.rs"),
    );
    assert!(
        rot_exec_src.contains("leg_account_id: (!rb.leg_account_id.is_empty()).then_some(rb.leg_account_id.as_str()),"),
        "R1-ROT-4: maybe_record_orphan_rollback must forward leg_account_id"
    );
    assert!(
        rot_exec_src.contains("(Some(a), Some(b)) => a.max(b),"),
        "ROT-1: reconcile_real_funding_payments_inner must advance cursor_ts to max(a, b) when accounted_to_now is false"
    );
    let imb_idx = rot_exec_src
        .find("CloseHedgedDecision::ImbalanceDetected =>")
        .expect("ImbalanceDetected arm");
    let imb_slice = &rot_exec_src[imb_idx..imb_idx + 1800];
    assert!(
        imb_slice.contains("record_closed_tranche_with_funding"),
        "R1-ROT-2: ImbalanceDetected must record cleanly-filled hedged tranche before Reconciling"
    );

    let arch_ws_src = include_str!("../src/venues/arch/account_ws.rs");
    assert!(
        arch_ws_src.contains(r#""rejected" | "insufficient_margin""#),
        "V-01: Arch WS order_closed must classify rejected as Rejected"
    );
    assert!(
        arch_ws_src.contains("_ => OrderStatus::Unresolved"),
        "V-01: Arch WS unknown order_closed reason must map to Unresolved, not Canceled"
    );
    assert!(
        arch_ws_src.contains(".try_sign_digest(&digest)"),
        "V-02: build_account_subscribe_frame must use fallible try_sign_digest"
    );

    let arch_rest_src = include_str!("../src/venues/arch/rest.rs");
    assert!(
        arch_rest_src.contains(r#"let Some(ts_ms) = parse_i64_value(&item["at_ms"]) else {"#),
        "V-04: Arch funding parser must skip rows missing at_ms instead of defaulting to 0"
    );

    let popdex_rest_src = include_str!("../src/venues/popdex/rest.rs");
    assert!(
        popdex_rest_src.contains("percent_encode_query_component"),
        "V-03: PopDEX REST must percent-encode symbol and nextCursor"
    );

    let strat_cmd_src = include_str!("../src/commands/strategy.rs");
    let lock_pos = strat_cmd_src.find("lock_recover(&state.background_tasks)").unwrap();
    let stop_pos = strat_cmd_src[lock_pos..].find("state.runner_shutdown.is_stopping()").unwrap();
    assert!(stop_pos < 200, "INF-F1: background_tasks lock must be acquired before checking runner_shutdown");

    let rt_src = include_str!("../src/data_engine/realtime.rs");
    let clear_idx = rt_src.find("pub fn clear_stream_state").unwrap();
    let clear_slice = &rt_src[clear_idx..clear_idx + 220];
    assert!(
        clear_slice.find("self.bus.remove_book").unwrap() < clear_slice.find("self.last_update").unwrap(),
        "INF-F3: clear_stream_state must remove book before clearing last_update"
    );

    let arbiter_src = include_str!("../src/strategy/arbiter.rs");
    assert_eq!(
        arbiter_src.matches("live_hold.filter(|_| !is_pending_entry)").count(),
        2,
        "AUD-3: arbiter proof_items must suppress 实时持仓账本 while is_pending_entry is true"
    );

    let vault_src = include_str!("../src/vault/mod.rs");
    let portable_src = include_str!("../src/portable.rs");
    assert!(vault_src.contains("O_NOFOLLOW"), "INF-F4: vault open must use O_NOFOLLOW on unix");
    assert!(portable_src.contains("O_NOFOLLOW"), "INF-F4: portable log open must use O_NOFOLLOW on unix");
}

#[test]
fn sqlite_order_history_upsert_blocks_partially_filled_to_open_downgrade() {
    let dir = std::env::temp_dir().join(format!(
        "deun-inf3-upsert-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let paths = deun_lib::portable::PortablePaths {
        db_path: dir.join("inf3.db"),
        log_dir: dir.join("logs"),
        vault_key_path: dir.join("vault.key"),
        vault_enc_path: dir.join("vault.enc"),
        data_dir: dir.clone(),
        root: dir.clone(),
    };
    let db = deun_lib::data_engine::DataEngine::open(paths).expect("open db");

    let mut partial = deun_lib::core::types::OrderInfo {
        order_id: "oid-inf3".into(),
        client_order_id: "cloid-inf3".into(),
        account_id: "acc-1".into(),
        exchange_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        order_type: "limit".into(),
        quantity: 1.0,
        filled_quantity: 0.4,
        remaining_quantity: 0.6,
        price: Some(60_000.0),
        average_fill_price: Some(60_000.0),
        status: deun_lib::core::types::OrderStatus::PartiallyFilled,
        reduce_only: false,
        is_position_tpsl: false,
        origin: "manual".into(),
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_000_500,
        error: None,
        trigger_px: None,
        tpsl: None,
    };
    db.save_order_history(&partial);
    db.flush_order_history().expect("flush partial");

    partial.status = deun_lib::core::types::OrderStatus::Open;
    partial.updated_at = 1_700_000_000_900;
    db.save_order_history(&partial);
    db.flush_order_history().expect("flush stale open");

    let loaded = db.load_order_history(10);
    let row = loaded
        .into_iter()
        .find(|o| o.client_order_id == "cloid-inf3")
        .expect("order row present");
    assert_eq!(
        row.status,
        deun_lib::core::types::OrderStatus::PartiallyFilled,
        "[INF-3] order_history upsert must not downgrade partially_filled back to open"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn audit_v02_order_store_get_for_account_isolates_colliding_cloids() {
    let store = deun_lib::store::orders::OrderStore::new();
    let order = deun_lib::core::types::OrderInfo {
        order_id: "oid-9001".into(),
        client_order_id: "shared-ext-cloid".into(),
        exchange_id: "arcus".into(),
        account_id: "acc-alpha".into(),
        symbol: "BTC-USD".into(),
        side: "buy".into(),
        order_type: "limit".into(),
        quantity: 1.0,
        filled_quantity: 0.0,
        remaining_quantity: 1.0,
        price: Some(60_000.0),
        average_fill_price: None,
        status: deun_lib::core::types::OrderStatus::Open,
        reduce_only: false,
        is_position_tpsl: false,
        origin: "manual".into(),
        created_at: 1_700_000_000_000,
        updated_at: 1_700_000_000_000,
        error: None,
        trigger_px: None,
        tpsl: None,
    };
    store.insert(order);
    assert!(store.get_for_account("acc-alpha", "shared-ext-cloid").is_some());
    assert!(
        store.get_for_account("acc-beta", "shared-ext-cloid").is_none(),
        "[V-02] get_for_account must not leak another account's order"
    );
}

#[test]
fn audit_exe1_migrate_early_fills_collapses_duplicate_local_synthetic_fills() {
    let dir = std::env::temp_dir().join(format!(
        "deun_audit_exe1_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let paths = deun_lib::portable::PortablePaths {
        db_path: dir.join("exe1.db"),
        log_dir: dir.join("logs"),
        vault_key_path: dir.join("vault.key"),
        vault_enc_path: dir.join("vault.enc"),
        data_dir: dir.clone(),
        root: dir.clone(),
    };
    let db = std::sync::Arc::new(deun_lib::data_engine::DataEngine::open(paths).expect("open db"));
    let store = deun_lib::store::orders::OrderStore::with_runtime(db.clone(), deun_lib::bus::EventBus::new(64));
    let cloid = "cloid-exe1-dedup";
    let oid = "oid-exe1-dedup";
    let make_local = |tid: &str, qty: f64, px: f64, ts: i64| deun_lib::core::types::TradeInfo {
        trade_id: tid.into(),
        order_id: oid.into(),
        client_order_id: cloid.into(),
        exchange_id: "hyperliquid".into(),
        account_id: "acc-1".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        price: px,
        quantity: qty,
        fee: None,
        fee_currency: None,
        timestamp: ts,
    };
    store.append_fills(cloid, vec![make_local("local:older", 0.4, 60_000.0, 1_000)]);
    store.append_fills(oid, vec![make_local("local:newer", 0.8, 60_100.0, 2_000)]);
    store.insert(deun_lib::core::types::OrderInfo {
        order_id: oid.into(),
        client_order_id: cloid.into(),
        exchange_id: "hyperliquid".into(),
        account_id: "acc-1".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        order_type: "limit".into(),
        quantity: 1.0,
        filled_quantity: 0.8,
        remaining_quantity: 0.2,
        price: Some(60_100.0),
        average_fill_price: Some(60_100.0),
        status: deun_lib::core::types::OrderStatus::PartiallyFilled,
        reduce_only: false,
        is_position_tpsl: false,
        origin: "manual".into(),
        created_at: 1_000,
        updated_at: 2_000,
        error: None,
        trigger_px: None,
        tpsl: None,
    });
    let ram_fills: Vec<_> = store
        .list_fills()
        .into_iter()
        .filter(|f| f.client_order_id == cloid)
        .collect();
    assert_eq!(
        ram_fills.len(),
        1,
        "[EXE-AUDIT-1] RAM must hold at most 1 synthetic local:* fill after migration"
    );
    assert_eq!(ram_fills[0].trade_id, "local:newer");
    db.flush_order_history().expect("flush");
    let persisted: Vec<_> = db
        .load_trade_fills(50)
        .into_iter()
        .filter(|f| f.client_order_id == cloid)
        .collect();
    assert_eq!(
        persisted.len(),
        1,
        "[EXE-AUDIT-1] SQLite must hold at most 1 synthetic local:* fill after migration"
    );
    assert_eq!(persisted[0].trade_id, "local:newer");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn audit_exe5_record_fills_rejects_non_finite_or_non_positive_fills() {
    let store = deun_lib::store::orders::OrderStore::new();
    let bad_nan = deun_lib::core::types::TradeInfo {
        trade_id: "real-nan".into(),
        order_id: "oid-nan".into(),
        client_order_id: "cloid-nan".into(),
        exchange_id: "hyperliquid".into(),
        account_id: "acc-1".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        price: f64::NAN,
        quantity: 1.0,
        fee: Some(0.5),
        fee_currency: None,
        timestamp: 1_000,
    };
    let bad_zero = deun_lib::core::types::TradeInfo {
        trade_id: "real-zero".into(),
        price: 60_000.0,
        quantity: 0.0,
        ..bad_nan.clone()
    };
    store.record_fills("cloid-nan", vec![bad_nan, bad_zero]);
    let stored: Vec<_> = store
        .list_fills()
        .into_iter()
        .filter(|f| f.client_order_id == "cloid-nan")
        .collect();
    assert!(
        stored.is_empty(),
        "[EXE-AUDIT-5] non-finite or zero-qty fills must not be persisted"
    );
}

#[test]
fn audit_spr_rt1_clear_strategy_cancel_if_epoch_respects_cancel_waiters() {
    let sid = "strat-spr-rt1-waiter-guard";
    let flag = deun_lib::strategy::runtime::get_or_create_cancel_flag(sid);
    let epoch = deun_lib::strategy::runtime::signal_strategy_cancel_with_epoch(sid);
    assert!(flag.load(std::sync::atomic::Ordering::Acquire));
    assert!(deun_lib::strategy::runtime::clear_strategy_cancel_if_epoch(sid, epoch));
    assert!(
        flag.load(std::sync::atomic::Ordering::Acquire),
        "[SPR-RT-1] cancel flag must remain true while cancel_waiters > 0"
    );
    deun_lib::strategy::runtime::release_strategy_cancel_waiter(sid, true);
    assert!(!flag.load(std::sync::atomic::Ordering::Acquire));
    deun_lib::strategy::runtime::clear_strategy_control_and_cancel(sid);
}

#[test]
fn audit_r12_a3_1_a3_2_order_store_cross_account_cloid_isolation() {
    let store = deun_lib::store::orders::OrderStore::new();
    let acc1_order = deun_lib::core::types::OrderInfo {
        order_id: "1001".into(),
        client_order_id: "shared-cloid-r12".into(),
        exchange_id: "lighter".into(),
        account_id: "acc-1".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        order_type: "limit".into(),
        status: deun_lib::core::types::OrderStatus::Open,
        price: Some(60_000.0),
        quantity: 0.5,
        filled_quantity: 0.0,
        remaining_quantity: 0.5,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        error: None,
        origin: "strategy:s1".into(),
        created_at: 1_000,
        updated_at: 1_000,
        reduce_only: false,
        is_position_tpsl: false,
    };
    store.insert(acc1_order.clone());

    let mut acc2_order = acc1_order.clone();
    acc2_order.account_id = "acc-2".into();
    acc2_order.order_id = "2002".into();
    acc2_order.quantity = 2.0;
    store.insert(acc2_order.clone());

    // A3-1: insert must not overwrite acc-1's order with acc-2's order.
    let stored = store
        .get_for_account("acc-1", "shared-cloid-r12")
        .expect("acc-1 order must survive cross-account insert");
    assert_eq!(stored.order_id, "1001");
    assert_eq!(stored.account_id, "acc-1");
    assert!(store.get_for_account("acc-2", "shared-cloid-r12").is_none());

    // A3-2: apply_query_with_prev must return acc-2's queried order rather than leaking acc-1's order.
    let (returned, prev) = store.apply_query_with_prev(&acc2_order);
    assert!(prev.is_none());
    assert_eq!(returned.account_id, "acc-2");
    assert_eq!(returned.order_id, "2002");
}

#[test]
fn audit_r12_a3_4_record_fills_isolates_same_trade_id_across_accounts() {
    let store = deun_lib::store::orders::OrderStore::new();
    let f1 = deun_lib::core::types::TradeInfo {
        trade_id: "t-shared-1".into(),
        order_id: "o1".into(),
        client_order_id: "c-shared-fill".into(),
        exchange_id: "lighter".into(),
        account_id: "acc-1".into(),
        symbol: "ETH".into(),
        side: "buy".into(),
        price: 3_000.0,
        quantity: 1.0,
        fee: Some(0.3),
        fee_currency: None,
        timestamp: 2_000,
    };
    let f2 = deun_lib::core::types::TradeInfo {
        account_id: "acc-2".into(),
        order_id: "o2".into(),
        ..f1.clone()
    };
    store.record_fills("c-shared-fill", vec![f1, f2]);
    let fills: Vec<_> = store
        .list_fills()
        .into_iter()
        .filter(|f| f.client_order_id == "c-shared-fill")
        .collect();
    assert_eq!(
        fills.len(),
        2,
        "[A3-4] identical (trade_id, side) from distinct accounts must not be deduplicated away"
    );
}

#[test]
fn audit_r12_a3_6_aggressive_flatten_price_ignores_non_finite_or_zero_book_top() {
    let bad_book = deun_lib::core::types::OrderBook {
        adapter_id: "lighter".into(),
        symbol: "BTC".into(),
        bids: vec![deun_lib::core::types::PriceLevel(0.0, 1.0)],
        asks: vec![deun_lib::core::types::PriceLevel(f64::NAN, 1.0)],
        ts: 1_000,
    };
    let buy_px = deun_lib::execution::aggressive_flatten_price(Some(&bad_book), "buy", 50_000.0, 10.0);
    let sell_px = deun_lib::execution::aggressive_flatten_price(Some(&bad_book), "sell", 50_000.0, 10.0);
    assert!((buy_px - 50_050.0).abs() < 1e-6, "got {buy_px}");
    assert!((sell_px - 49_950.0).abs() < 1e-6, "got {sell_px}");
}

#[test]
fn audit_r12_a1_2_settle_manual_close_prorates_entry_fee_after_partial_tranche() {
    let st = deun_lib::strategy::rotation::state_machine::RotationState {
        opened_at_ms: Some(1_000),
        active_symbol: Some("BTC".into()),
        entry_fee_usd: Some(10.0),
        closed_tranche_notional_usd: 500.0,
        closed_tranche_fee_usd: 10.0, // e.g., 5.0 prorated entry + 5.0 exit from half close
        ..Default::default()
    };
    let settled = deun_lib::strategy::rotation::state_machine::RotationState::settle_manual_close(
        Some(&st),
        500.0, // remaining half manual close
        5.0,   // remaining exit fee
        20.0,
        1_000,
        "BTC",
        5_000,
    );
    // Remaining entry fee share = 10.0 * (500 / 1000) = 5.0 -> total fee = 10.0 + 5.0 + 5.0 = 20.0 (not 25.0).
    assert!(
        (settled.fee_usd - 20.0).abs() < 1e-9,
        "expected prorated total fee 20.0, got {}",
        settled.fee_usd
    );
}

#[test]
fn audit_r12_a1_3_funding_spread_ring_rejects_future_skewed_sample() {
    let mut ring = deun_lib::strategy::rotation::timing::FundingSpreadRing::default();
    for i in 0..12 {
        ring.push(100_000 + i * 6_000, 1.0);
    }
    // last_ts = 166_000, elapsed = 66_000 >= 60_000
    assert!(ring.is_warm_at(170_000));
    // Clock jumped backwards by > 30s relative to last_ts (166_000): must not report warm.
    assert!(
        !ring.is_warm_at(120_000),
        "[A1-3] future-skewed last_ts > 30s ahead of now_ms must fail is_warm_at"
    );
}

#[test]
fn audit_r12_a2_5_clear_strategy_cancel_respects_active_waiters() {
    let sid = "strat-r12-a2-5-waiter-guard";
    let flag = deun_lib::strategy::runtime::get_or_create_cancel_flag(sid);
    let _epoch = deun_lib::strategy::runtime::signal_strategy_cancel_with_epoch(sid);
    assert!(flag.load(std::sync::atomic::Ordering::Acquire));

    deun_lib::strategy::runtime::clear_strategy_cancel(sid);
    assert!(
        flag.load(std::sync::atomic::Ordering::Acquire),
        "[A2-5] clear_strategy_cancel must not clear flag while cancel_waiters > 0"
    );

    deun_lib::strategy::runtime::clear_strategy_control_and_cancel(sid);
    assert!(
        flag.load(std::sync::atomic::Ordering::Acquire),
        "[A2-5] clear_strategy_control_and_cancel must not detach cancel flag while cancel_waiters > 0"
    );

    deun_lib::strategy::runtime::release_strategy_cancel_waiter(sid, true);
    assert!(!flag.load(std::sync::atomic::Ordering::Acquire));
    deun_lib::strategy::runtime::clear_strategy_control_and_cancel(sid);
}

#[test]
fn audit_r13_p2_1_rotation_partial_manual_close_conserves_entry_fee() {
    // Case A: no prior partial close; leg 1 succeeds, leg 2 fails, then retry closes leg 2.
    let mut st = deun_lib::strategy::rotation::state_machine::RotationState {
        active_symbol: Some("ETH".to_string()),
        opened_at_ms: Some(1_000),
        entry_fee_usd: Some(10.0),
        ..Default::default()
    };
    deun_lib::strategy::runtime::record_partial_rotation_manual_close_leg(&mut st, 1_000.0, 3.0, 5.0);
    assert!((st.closed_tranche_notional_usd - 500.0).abs() < 1e-9);
    assert!((st.closed_tranche_fee_usd - 8.0).abs() < 1e-9);
    let settled = deun_lib::strategy::rotation::state_machine::RotationState::settle_manual_close(
        Some(&st),
        500.0,
        3.0,
        7.0,
        500,
        "ETH",
        2_000,
    );
    assert!(
        (settled.fee_usd - 16.0).abs() < 1e-9,
        "[R13-P2-1] expected full entry(10) + exit1(3) + exit2(3) = 16.0, got {}",
        settled.fee_usd
    );

    // Case B: 60% prior partial close already booked (6.0 entry + 2.0 exit = 8.0),
    // then manual close leg 1 closes remaining 40% (notional=400, exit=1.0), leg 2 fails, then retry.
    let mut st2 = deun_lib::strategy::rotation::state_machine::RotationState {
        active_symbol: Some("BTC".to_string()),
        opened_at_ms: Some(1_000),
        entry_fee_usd: Some(10.0),
        closed_tranche_notional_usd: 600.0,
        closed_tranche_fee_usd: 8.0,
        ..Default::default()
    };
    deun_lib::strategy::runtime::record_partial_rotation_manual_close_leg(&mut st2, 400.0, 1.0, 2.0);
    assert!((st2.closed_tranche_notional_usd - 800.0).abs() < 1e-9);
    assert!((st2.closed_tranche_fee_usd - 11.0).abs() < 1e-9);
    let settled2 = deun_lib::strategy::rotation::state_machine::RotationState::settle_manual_close(
        Some(&st2),
        200.0,
        1.0,
        3.0,
        500,
        "BTC",
        2_000,
    );
    assert!(
        (settled2.fee_usd - 14.0).abs() < 1e-9,
        "[R13-P2-1] expected full entry(10) + exit0(2) + exit1(1) + exit2(1) = 14.0, got {}",
        settled2.fee_usd
    );
}

#[test]
fn audit_r13_p2_2_order_store_hydration_isolates_cross_account_fills() {
    let (db, _dir) = temp_db("r13_p2_2_cross_acct_fills");
    let fill_a = TradeInfo {
        trade_id: "t-shared-1".to_string(),
        order_id: "oid-shared-1".to_string(),
        client_order_id: String::new(),
        exchange_id: "lighter".to_string(),
        account_id: "acct-a".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 50_000.0,
        quantity: 0.1,
        fee: Some(0.5),
        fee_currency: Some("USD".to_string()),
        timestamp: 1_000,
    };
    let mut fill_b = fill_a.clone();
    fill_b.account_id = "acct-b".to_string();
    fill_b.quantity = 0.2;
    db.save_trade_fills("acct-a:oid:oid-shared-1", false, &[fill_a]);
    db.save_trade_fills("acct-b:oid:oid-shared-1", false, &[fill_b]);
    db.flush_order_history().expect("flush cross-account fills");

    let store = OrderStore::with_runtime(Arc::clone(&db), EventBus::new(64));
    let fills = store.list_fills();
    assert_eq!(fills.len(), 2, "[R13-P2-2] both accounts' fills must hydrate without cross-account collision");
    assert!(fills.iter().any(|f| f.account_id == "acct-a" && (f.quantity - 0.1).abs() < 1e-9));
    assert!(fills.iter().any(|f| f.account_id == "acct-b" && (f.quantity - 0.2).abs() < 1e-9));
}

#[test]
fn audit_r13_p2_6_resolve_subscribed_err_sym_ignores_non_symbol_id() {
    let mut subscribed = std::collections::HashSet::new();
    subscribed.insert("BTC".to_string());
    subscribed.insert("ETH".to_string());

    let mut arch_map = std::collections::HashMap::new();
    arch_map.insert(7u16, ("BTC".to_string(), 0.1));

    let mut lighter_map = std::collections::HashMap::new();
    lighter_map.insert(42u64, "ETH".to_string());

    // Non-symbol request id must NOT short-circuit Arch `market` fallback.
    let arch_err = serde_json::json!({
        "id": "req-99",
        "market": 7,
        "error": "rate limited"
    });
    assert_eq!(
        deun_lib::data_engine::realtime::resolve_subscribed_err_sym(
            &arch_err,
            &subscribed,
            &arch_map,
            &lighter_map,
        ),
        Some("BTC".to_string())
    );

    // Non-symbol request id must NOT short-circuit Lighter `channel` fallback.
    let lighter_err = serde_json::json!({
        "id": "req-100",
        "channel": "order_book/42",
        "error": "temporarily unavailable"
    });
    assert_eq!(
        deun_lib::data_engine::realtime::resolve_subscribed_err_sym(
            &lighter_err,
            &subscribed,
            &arch_map,
            &lighter_map,
        ),
        Some("ETH".to_string())
    );
}



#[test]
fn trade_fills_v2_migration_dedupes_legacy_pk_and_prevents_double_count() {
    use deun_lib::core::types::TradeInfo;
    use deun_lib::data_engine::DataEngine;

    let dir = std::env::temp_dir().join(format!(
        "deun-v2-mig-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).expect("mkdir");
    let mk_paths = || PortablePaths {
        root: dir.clone(),
        data_dir: dir.clone(),
        db_path: dir.join("deun.db"),
        log_dir: dir.join("logs"),
        vault_key_path: dir.join("vault.key"),
        vault_enc_path: dir.join("vault.enc"),
    };
    let db_path = dir.join("deun.db");

    {
        let _engine = DataEngine::open(mk_paths()).expect("bootstrap");
    }
    let now_ms = chrono::Utc::now().timestamp_millis();
    let legacy_fill = TradeInfo {
        trade_id: "fill-9001".to_string(),
        exchange_id: "hyperliquid".to_string(),
        order_id: "oid-9001".to_string(),
        client_order_id: "cloid-9001".to_string(),
        account_id: "acc-1".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 50_000.0,
        quantity: 0.1,
        fee: Some(2.5),
        fee_currency: Some("USDC".to_string()),
        timestamp: now_ms - 10_000,
    };
    let legacy_json = serde_json::to_string(&legacy_fill).unwrap();
    let mut newer_fill = legacy_fill.clone();
    newer_fill.timestamp = now_ms - 5_000;
    let newer_json = serde_json::to_string(&newer_fill).unwrap();
    {
        let conn = rusqlite::Connection::open(&db_path).expect("raw sqlite");
        conn.execute(
            "INSERT INTO trade_fills(trade_id, client_order_id, exchange_id, timestamp, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                "hyperliquid:fill-9001",
                "cloid-9001",
                "hyperliquid",
                legacy_fill.timestamp,
                legacy_json
            ],
        )
        .expect("insert legacy row");
        conn.execute(
            "INSERT INTO trade_fills(trade_id, client_order_id, exchange_id, timestamp, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            rusqlite::params![
                "hyperliquid:acc-1:fill-9001",
                "cloid-9001",
                "hyperliquid",
                newer_fill.timestamp,
                newer_json
            ],
        )
        .expect("insert new row");
        conn.execute_batch("PRAGMA user_version = 1;").expect("set v1");
    }

    let engine = DataEngine::open(mk_paths()).expect("reopen with v2 migration");
    let fills = engine.load_trade_fills(100);
    assert_eq!(fills.len(), 1, "expected 1 deduped fill after v2 migration, got {}", fills.len());

    let mut replayed = legacy_fill.clone();
    replayed.trade_id = "hyperliquid:fill-9001".to_string();
    replayed.timestamp = now_ms - 1_000;
    engine.save_trade_fills("cloid-9001", false, &[replayed]);
    engine.flush_order_history().expect("flush");

    let fills_after = engine.load_trade_fills(100);
    assert_eq!(fills_after.len(), 1, "replayed legacy-prefixed fill must upsert, not duplicate");

    let summary = engine
        .get_today_trading_summary(now_ms - 60_000)
        .expect("summary");
    assert_eq!(summary.fill_count, 1, "fill_count must not double-count");
    assert!((summary.volume_usd - 5_000.0).abs() < 1e-6);
    assert!((summary.total_fee_usd - 2.5).abs() < 1e-6);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn merge_open_orders_does_not_leak_cross_account_order_on_cloid_collision() {
    use deun_lib::core::types::{Order, OrderInfo, OrderStatus};
    use deun_lib::store::orders::OrderStore;

    let store = OrderStore::new();
    let acc_a_order = OrderInfo {
        client_order_id: "shared-cloid-1".to_string(),
        order_id: "oid-a".to_string(),
        account_id: "acc-a".to_string(),
        exchange_id: "hyperliquid".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        price: Some(50_000.0),
        quantity: 1.0,
        status: OrderStatus::Open,
        filled_quantity: 0.0,
        remaining_quantity: 1.0,
        average_fill_price: None,
        error: None,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
        origin: "manual".to_string(),
        created_at: 1_000,
        updated_at: 1_000,
    };
    store.insert(acc_a_order);

    let ext_b = Order {
        order_id: "oid-b".to_string(),
        client_order_id: "shared-cloid-1".to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-b".to_string(),
        symbol: "ETH".to_string(),
        side: "sell".to_string(),
        order_type: "limit".to_string(),
        status: OrderStatus::Open,
        price: Some(3_000.0),
        quantity: 2.0,
        filled_quantity: 0.0,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
        ts: 2_000,
    };
    let (live_b, _) = store.merge_open_orders("acc-b", &[ext_b]);
    assert_eq!(live_b.len(), 1);
    assert_eq!(
        live_b[0].account_id, "acc-b",
        "merge_open_orders must never leak Account A's OrderInfo into Account B's live list"
    );
    assert_eq!(live_b[0].symbol, "ETH");
}

#[test]
fn a3_1_malformed_real_fill_does_not_wipe_valid_local_fills_in_ram_or_sqlite() {
    use deun_lib::core::types::TradeInfo;
    use deun_lib::data_engine::DataEngine;
    use deun_lib::portable::PortablePaths;
    use deun_lib::store::orders::OrderStore;

    let dir = std::env::temp_dir().join(format!(
        "deun_a3_1_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = DataEngine::open(PortablePaths {
        root: dir.clone(),
        data_dir: dir.clone(),
        db_path: dir.join("deun.db"),
        log_dir: dir.join("logs"),
        vault_key_path: dir.join("vault.key"),
        vault_enc_path: dir.join("vault.enc"),
    })
    .expect("open db");
    let db = std::sync::Arc::new(db);
    let store = OrderStore::with_runtime(std::sync::Arc::clone(&db), deun_lib::bus::EventBus::new(64));
    let cloid = "cloid-a3-1";

    let valid_local = TradeInfo {
        trade_id: "local:a3-1".to_string(),
        exchange_id: "hyperliquid".to_string(),
        order_id: "oid-a3-1".to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acc-1".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 60_000.0,
        quantity: 0.25,
        fee: Some(1.5),
        fee_currency: Some("USDC".to_string()),
        timestamp: 10_000,
    };
    store.append_fills(cloid, vec![valid_local]);
    db.flush_order_history().expect("flush local");

    let malformed_real = TradeInfo {
        trade_id: "real-bad-1".to_string(),
        exchange_id: "hyperliquid".to_string(),
        order_id: "oid-a3-1".to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acc-1".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 0.0,
        quantity: f64::NAN,
        fee: None,
        fee_currency: None,
        timestamp: 20_000,
    };
    store.record_fills(cloid, vec![malformed_real]);
    db.flush_order_history().expect("flush malformed");

    let ram: Vec<_> = store.list_fills().into_iter().filter(|f| f.client_order_id == cloid).collect();
    assert_eq!(ram.len(), 1, "malformed non-local fill must not wipe valid local:* fill in RAM");
    assert_eq!(ram[0].trade_id, "local:a3-1");

    let persisted = db.load_trade_fills(100);
    assert_eq!(persisted.len(), 1, "malformed non-local fill must not wipe valid local:* fill in SQLite");
    assert_eq!(persisted[0].trade_id, "local:a3-1");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a1_6_load_rotation_state_null_snapshot_with_locked_symbol_recovers_to_reconciling() {
    use deun_lib::data_engine::DataEngine;
    use deun_lib::portable::PortablePaths;
    use deun_lib::strategy::rotation::state_machine::RotationPhase;
    use deun_lib::strategy::rotation::store::load_rotation_state;

    let dir = std::env::temp_dir().join(format!(
        "deun_a1_6_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("deun.db");
    let db = DataEngine::open(PortablePaths {
        root: dir.clone(),
        data_dir: dir.clone(),
        db_path: db_path.clone(),
        log_dir: dir.join("logs"),
        vault_key_path: dir.join("vault.key"),
        vault_enc_path: dir.join("vault.enc"),
    })
    .expect("open db");

    db.transaction(|conn| {
        conn.execute(
            "INSERT INTO rotation_state (strategy_id, phase, locked_symbol, target_qty, entry_px_a, opened_at_ms, midline_snapshot_json, updated_at_ms)
             VALUES (?1, 'holding', 'BTC', 0.5, 65000.0, 1700000000000, NULL, 1700000000000)",
            rusqlite::params!["rot-null-snap"],
        )
        .map_err(|e| e.to_string())?;
        Ok(())
    })
    .expect("insert null snapshot row");

    let state = load_rotation_state(&db, "rot-null-snap");
    assert_eq!(
        state.phase,
        RotationPhase::Reconciling,
        "NULL midline_snapshot_json with non-empty locked_symbol must fail-safe to Reconciling, not Idle"
    );
    assert_eq!(state.active_symbol.as_deref(), Some("BTC"));
    assert_eq!(state.target_qty, Some(0.5));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a3_3_merge_open_orders_persists_namespaced_order_on_cross_account_cloid_collision() {
    use deun_lib::core::types::{Order, OrderInfo, OrderStatus};
    use deun_lib::store::orders::OrderStore;

    let store = OrderStore::new();
    store.insert(OrderInfo {
        client_order_id: "shared-ext-cloid".to_string(),
        order_id: "oid-a".to_string(),
        account_id: "acc-a".to_string(),
        exchange_id: "hyperliquid".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        price: Some(50_000.0),
        quantity: 1.0,
        status: OrderStatus::Open,
        filled_quantity: 0.0,
        remaining_quantity: 1.0,
        average_fill_price: None,
        error: None,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
        origin: "manual".to_string(),
        created_at: 1_000,
        updated_at: 1_000,
    });

    let ext_b = Order {
        order_id: "oid-b".to_string(),
        client_order_id: "shared-ext-cloid".to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-b".to_string(),
        symbol: "ETH".to_string(),
        side: "sell".to_string(),
        order_type: "limit".to_string(),
        status: OrderStatus::Open,
        price: Some(3_000.0),
        quantity: 2.0,
        filled_quantity: 0.0,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
        ts: 2_000,
    };
    let (live_b, _) = store.merge_open_orders("acc-b", &[ext_b]);
    assert_eq!(live_b.len(), 1);
    assert_eq!(live_b[0].client_order_id, "acc-b:oid:oid-b");
    assert!(
        store.get_for_account("acc-b", "acc-b:oid:oid-b").is_some(),
        "Account B's colliding order must be stored under namespaced cloid instead of becoming a ghost"
    );
    assert_eq!(store.get_for_account("acc-a", "shared-ext-cloid").unwrap().symbol, "BTC");
}

#[test]
fn a3_6_classify_order_error_ignores_underscore_embedded_codes() {
    use deun_lib::core::error::{classify_order_error, OrderErrorKind};

    assert_ne!(classify_order_error("err_429"), OrderErrorKind::RateLimited);
    assert_ne!(classify_order_error("order_418_failed"), OrderErrorKind::RateLimited);
    assert_eq!(classify_order_error("HTTP 429 too many requests"), OrderErrorKind::RateLimited);
}

#[test]
fn a7_1_effective_margin_key_normalizes_case_and_whitespace() {
    use deun_lib::core::types::AccountLive;
    use deun_lib::strategy::pool::effective_margin_key;

    let mut live = AccountLive {
        account_id: "acc-1".to_string(),
        adapter_id: "hyperliquid".to_string(),
        status: "connected".to_string(),
        error: None,
        equity_usd: 100.0,
        available_usd: Some(50.0),
        pnl_usd: Some(0.0),
        currency: "USDC".to_string(),
        positions: vec![],
        latency_ms: Some(10),
        source: "rest".to_string(),
        ts: 1,
        degraded: false,
        wallet_key: Some("  0xAbCdEf  ".to_string()),
    };
    assert_eq!(effective_margin_key(&live), "0xabcdef");
    live.wallet_key = Some("   ".to_string());
    assert_eq!(effective_margin_key(&live), "acc-1");
}


#[test]
fn v2_audit_a7_3_decode_agent_secret_accepts_whitespace_and_uppercase_0x() {
    use deun_lib::venues::hyperliquid::signing::decode_agent_secret;
    let raw = format!("  0X{}  ", "11".repeat(32));
    let decoded = decode_agent_secret(&raw).expect("should accept trimmed uppercase 0X prefix");
    assert_eq!(&decoded[..], &[0x11u8; 32]);
}

#[test]
fn v2_audit_a8_1_lighter_map_order_error_sanitizes_and_classifies_23000() {
    use deun_lib::core::error::VenueError;
    use deun_lib::venues::lighter::order::map_order_error;

    let rl = map_order_error(
        reqwest::StatusCode::BAD_REQUEST,
        r#"{"code":23000,"message":"too many requests"}"#,
    );
    assert!(
        matches!(rl, VenueError::RateLimited { code: Some(23000), .. }),
        "expected RateLimited(23000), got {rl:?}"
    );

    let html_err = map_order_error(
        reqwest::StatusCode::BAD_REQUEST,
        r#"{"code":400,"message":"<html><body><script>alert(1)</script>bad order</body></html>"}"#,
    );
    match html_err {
        VenueError::Rejected { msg, .. } => {
            assert!(!msg.contains("<script>"), "HTML should be sanitized: {msg}");
            assert!(!msg.contains("<html>"), "HTML should be sanitized: {msg}");
        }
        other => panic!("expected Rejected, got {other:?}"),
    }
}

#[test]
fn v2_audit_a3_2_a3_3_a4_1_order_store_account_scoping_and_oid_unindex() {
    use deun_lib::core::types::{OrderInfo, OrderStatus, TradeInfo};
    use deun_lib::data_engine::DataEngine;
    use deun_lib::store::orders::OrderStore;

    let dir = std::env::temp_dir().join(format!(
        "deun_v2_audit_store_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let _ = std::fs::create_dir_all(dir.join("logs"));
    let paths = PortablePaths {
        root: dir.clone(),
        data_dir: dir.clone(),
        db_path: dir.join("deun.db"),
        log_dir: dir.join("logs"),
        vault_key_path: dir.join("vault.key"),
        vault_enc_path: dir.join("vault.enc"),
    };
    let db = std::sync::Arc::new(DataEngine::open(paths).expect("open db"));
    let store = OrderStore::with_runtime(std::sync::Arc::clone(&db), deun_lib::bus::EventBus::new(16));

    let mk_fill = |acct: &str, tid: &str, px: f64| TradeInfo {
        trade_id: tid.to_string(),
        exchange_id: "hyperliquid".to_string(),
        order_id: "oid-1".to_string(),
        client_order_id: "shared-cloid".to_string(),
        account_id: acct.to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: px,
        quantity: 1.0,
        fee: None,
        fee_currency: None,
        timestamp: 1_700_000_000_000,
    };

    // A3-2 & A4-1: synthetic fill on acct-b must NOT wipe acct-a's local fill in RAM or SQLite.
    store.record_synthetic_fill("shared-cloid", mk_fill("acct-a", "local:a1", 50_000.0));
    store.record_synthetic_fill("shared-cloid", mk_fill("acct-b", "local:b1", 51_000.0));
    db.flush_order_history().expect("flush");
    let ram_fills: Vec<_> = store
        .list_fills()
        .into_iter()
        .filter(|f| f.client_order_id == "shared-cloid")
        .collect();
    assert_eq!(ram_fills.len(), 2, "both accounts' synthetic fills must survive in RAM");

    let db_fills: Vec<_> = db
        .load_trade_fills(100)
        .into_iter()
        .filter(|f| f.client_order_id == "shared-cloid")
        .collect();
    assert_eq!(db_fills.len(), 2, "both accounts' synthetic fills must survive in SQLite");

    // A4-1: account-scoped empty purge for acct-a must preserve acct-b's local row in SQLite.
    db.save_trade_fills_for_accounts("shared-cloid", true, &["acct-a".to_string()], &[]);
    db.flush_order_history().expect("flush scoped purge");
    let db_after: Vec<_> = db
        .load_trade_fills(100)
        .into_iter()
        .filter(|f| f.client_order_id == "shared-cloid")
        .collect();
    assert_eq!(db_after.len(), 1);
    assert_eq!(db_after[0].account_id, "acct-b");

    // A3-3: apply_query_with_prev unindexes old order_id when order_id changes.
    let mut initial = OrderInfo {
        order_id: "oid-old".to_string(),
        client_order_id: "cloid-oid-change".to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acct-a".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        price: Some(50_000.0),
        quantity: 1.0,
        filled_quantity: 0.0,
        remaining_quantity: 1.0,
        average_fill_price: None,
        status: OrderStatus::Open,
        origin: "manual".to_string(),
        error: None,
        reduce_only: false,
        trigger_px: None,
        tpsl: None,
        is_position_tpsl: false,
        created_at: 1_000,
        updated_at: 1_000,
    };
    store.insert(initial.clone());
    assert!(store.get_by_account_oid("acct-a", "oid-old").is_some());
    initial.order_id = "oid-new".to_string();
    initial.updated_at = 2_000;
    let _ = store.apply_query_with_prev(&initial);
    assert!(
        store.get_by_account_oid("acct-a", "oid-old").is_none(),
        "stale oid-old should be unindexed"
    );
    assert!(store.get_by_account_oid("acct-a", "oid-new").is_some());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn f4_f5_a3_3_account_scoped_covered_vwap_and_backfill_guards() {
    use deun_lib::core::types::{OrderInfo, OrderStatus, TradeInfo};
    use deun_lib::store::orders::OrderStore;

    let store = OrderStore::new();
    let cloid = "shared-cloid-vwap";
    let base_order = |acc: &str, avg_px: Option<f64>| OrderInfo {
        order_id: format!("oid-{acc}"),
        client_order_id: cloid.to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: acc.to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        price: Some(100.0),
        quantity: 1.0,
        filled_quantity: 1.0,
        remaining_quantity: 0.0,
        average_fill_price: avg_px,
        status: OrderStatus::Filled,
        origin: "strategy:s1".to_string(),
        error: None,
        reduce_only: false,
        trigger_px: None,
        tpsl: None,
        is_position_tpsl: false,
        created_at: 1_000,
        updated_at: 2_000,
    };
    store.insert(base_order("acct-a", Some(105.0)));
    let mut order_b_none = base_order("acct-b", None);
    order_b_none.client_order_id = "cloid-vwap-none".to_string();
    store.insert(order_b_none);

    // Only 0.4 of 1.0 filled arrives for acct-a at price 100.0; full 1.0 arrives for acct-b at 200.0.
    let fill_a1 = TradeInfo {
        trade_id: "t-a1".to_string(),
        order_id: "oid-acct-a".to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acct-a".to_string(),
        exchange_id: "hyperliquid".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 100.0,
        quantity: 0.4,
        fee: Some(0.04),
        fee_currency: Some("USDC".to_string()),
        timestamp: 1_500,
    };
    let fill_b1 = TradeInfo {
        trade_id: "t-b1".to_string(),
        order_id: "oid-acct-b".to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acct-b".to_string(),
        exchange_id: "hyperliquid".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 200.0,
        quantity: 1.0,
        fee: Some(0.1),
        fee_currency: Some("USDC".to_string()),
        timestamp: 1_500,
    };
    store.record_fills(cloid, vec![fill_a1, fill_b1]);

    // F5: non-positive or NaN expected_qty must return None.
    assert_eq!(store.real_fill_vwap_if_covered_for_account("acct-a", cloid, 0.0), None);
    assert_eq!(store.real_fill_vwap_if_covered_for_account("acct-a", cloid, -1.0), None);
    assert_eq!(store.real_fill_vwap_if_covered_for_account("acct-a", cloid, f64::NAN), None);

    // F4: acct-a is only 0.4/1.0 covered -> covered VWAP is None; acct-b is 1.0/1.0 covered -> 200.0.
    assert_eq!(store.real_fill_vwap_if_covered_for_account("acct-a", cloid, 1.0), None);
    assert_eq!(store.real_fill_vwap_for_account("acct-a", cloid), Some(100.0));
    assert_eq!(store.real_fill_vwap_if_covered_for_account("acct-b", cloid, 1.0), Some(200.0));

    // A3-3: acct-a already had authoritative avg_px=105.0 and partial fill coverage (0.4 < 1.0),
    // so record_fills -> backfill_vwap_and_notify must NOT overwrite 105.0 with 100.0.
    assert_eq!(
        store.get_for_account("acct-a", cloid).unwrap().average_fill_price,
        Some(105.0)
    );
    // Meanwhile an order with avg_px=None MUST be backfilled even on partial fill coverage.
    let fill_b_none = TradeInfo {
        trade_id: "t-b-none".to_string(),
        order_id: "oid-acct-b".to_string(),
        client_order_id: "cloid-vwap-none".to_string(),
        account_id: "acct-b".to_string(),
        exchange_id: "hyperliquid".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 200.0,
        quantity: 0.4,
        fee: Some(0.04),
        fee_currency: Some("USDC".to_string()),
        timestamp: 1_500,
    };
    store.record_fills("cloid-vwap-none", vec![fill_b_none]);
    assert_eq!(
        store.get_for_account("acct-b", "cloid-vwap-none").unwrap().average_fill_price,
        Some(200.0)
    );

    // Once the remaining 0.6 arrives at 110.0, acct-a is fully covered -> VWAP = (0.4*100 + 0.6*110) = 106.0.
    let fill_a2 = TradeInfo {
        trade_id: "t-a2".to_string(),
        order_id: "oid-acct-a".to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acct-a".to_string(),
        exchange_id: "hyperliquid".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 110.0,
        quantity: 0.6,
        fee: Some(0.06),
        fee_currency: Some("USDC".to_string()),
        timestamp: 1_600,
    };
    store.record_fills(cloid, vec![fill_a2]);
    let vwap = store
        .real_fill_vwap_if_covered_for_account("acct-a", cloid, 1.0)
        .expect("fully covered VWAP");
    assert!((vwap - 106.0).abs() < 1e-9);
    let final_px = store
        .get_for_account("acct-a", cloid)
        .unwrap()
        .average_fill_price
        .unwrap();
    assert!((final_px - 106.0).abs() < 1e-9);
}

#[test]
fn a7_4_hyperliquid_validate_credentials_rejects_malformed_agent_key() {
    use serde_json::json;

    let venue = deun_lib::venues::by_id("hyperliquid").expect("hyperliquid venue");
    let bad = json!({
        "wallet_address": "0x1111111111111111111111111111111111111111",
        "agent_private_key": "not-a-valid-hex-key",
    });
    assert!(
        venue.validate_credentials(bad.as_object().unwrap()).is_err(),
        "malformed agent_private_key must be rejected at credential validation time"
    );

    let good = json!({
        "wallet_address": "0x1111111111111111111111111111111111111111",
        "agent_private_key": "0x0000000000000000000000000000000000000000000000000000000000000001",
    });
    assert!(venue.validate_credentials(good.as_object().unwrap()).is_ok());
}

#[test]
fn a2_1_account_scoped_real_fill_fee_sum_prevents_same_direction_double_count() {
    use deun_lib::core::types::{OrderInfo, OrderStatus, TradeInfo};
    use deun_lib::store::orders::OrderStore;

    let store = OrderStore::new();
    let mk_order = |cloid: &str, oid: &str, acc: &str, ts: i64| OrderInfo {
        order_id: oid.to_string(),
        client_order_id: cloid.to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: acc.to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "market".to_string(),
        status: OrderStatus::Filled,
        price: Some(60_000.0),
        quantity: 1.0,
        filled_quantity: 1.0,
        remaining_quantity: 0.0,
        average_fill_price: Some(60_000.0),
        created_at: ts,
        updated_at: ts,
        origin: "strategy:s1".to_string(),
        error: None,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
    };
    let mk_fill = |tid: &str, cloid: &str, oid: &str, acc: &str, fee: f64, ts: i64| TradeInfo {
        trade_id: tid.to_string(),
        exchange_id: "hyperliquid".to_string(),
        order_id: oid.to_string(),
        client_order_id: cloid.to_string(),
        account_id: acc.to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        price: 60_000.0,
        quantity: 1.0,
        fee: Some(fee),
        fee_currency: Some("USDC".to_string()),
        timestamp: ts,
    };

    for (cloid, oid, acc, fee, ts) in [
        ("a-open", "oa-1", "acc-a", 0.5, 1_000),
        ("a-close", "oa-2", "acc-a", 0.7, 2_000),
        ("b-open", "ob-1", "acc-b", 1.1, 1_000),
        ("b-close", "ob-2", "acc-b", 1.4, 2_000),
    ] {
        store.insert(mk_order(cloid, oid, acc, ts));
        store.record_fills(cloid, vec![mk_fill(&format!("t-{cloid}"), cloid, oid, acc, fee, ts)]);
    }

    let fee_a = store
        .sum_real_fill_fees_usd_for_account_orders(
            "strategy:s1",
            Some("acc-a"),
            &[],
            &[":orphan", ":reconcile"],
            (1_000, 2_000),
            2,
        )
        .expect("acc-a real fee");
    let fee_b = store
        .sum_real_fill_fees_usd_for_account_orders(
            "strategy:s1",
            Some("acc-b"),
            &[],
            &[":orphan", ":reconcile"],
            (1_000, 2_000),
            2,
        )
        .expect("acc-b real fee");

    assert!((fee_a - 1.2).abs() < 1e-9, "acc-a fee must be 1.2, got {fee_a}");
    assert!((fee_b - 2.5).abs() < 1e-9, "acc-b fee must be 2.5, got {fee_b}");
}

#[test]
fn a3_1_try_insert_rejects_cross_account_cloid_collision() {
    use deun_lib::core::types::{OrderInfo, OrderStatus};
    use deun_lib::store::orders::OrderStore;

    let store = OrderStore::new();
    let mk = |cloid: &str, acc: &str, sym: &str| OrderInfo {
        order_id: String::new(),
        client_order_id: cloid.to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: acc.to_string(),
        symbol: sym.to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        status: OrderStatus::Open,
        price: Some(60_000.0),
        quantity: 1.0,
        filled_quantity: 0.0,
        remaining_quantity: 1.0,
        average_fill_price: None,
        created_at: 1_000,
        updated_at: 1_000,
        origin: "manual".to_string(),
        error: None,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
    };

    store.insert(mk("shared-cloid-a3", "acc-a", "BTC"));
    let single_res = store.try_insert_if_no_unresolved_duplicate(
        mk("shared-cloid-a3", "acc-b", "ETH"),
        3_000.0,
    );
    assert!(
        single_res.is_err(),
        "cross-account client_order_id collision must fail closed with Err"
    );

    let pair_res = store.try_insert_pair_if_no_unresolved_duplicate(
        mk("fresh-sl-a3", "acc-b", "ETH"),
        2_800.0,
        mk("shared-cloid-a3", "acc-b", "ETH"),
        3_200.0,
    );
    assert!(
        pair_res.is_err(),
        "pair insert must fail closed atomically on cross-account cloid collision"
    );
    assert!(
        store.get_for_account("acc-b", "fresh-sl-a3").is_none(),
        "failed atomic pair insert must not leave orphaned first leg"
    );
    assert_eq!(store.get("shared-cloid-a3").unwrap().account_id, "acc-a");
}

#[test]
fn de_1_order_history_batch_coalescer_preserves_higher_status_rank() {
    use deun_lib::core::types::{OrderInfo, OrderStatus};
    use deun_lib::data_engine::DataEngine;
    use deun_lib::portable::PortablePaths;

    let dir = std::env::temp_dir().join(format!(
        "deun_de1_rank_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = DataEngine::open(PortablePaths {
        root: dir.clone(),
        data_dir: dir.clone(),
        db_path: dir.join("deun.db"),
        log_dir: dir.join("logs"),
        vault_key_path: dir.join("vault.key"),
        vault_enc_path: dir.join("vault.enc"),
    })
    .expect("open db");

    let mk = |status: OrderStatus| OrderInfo {
        order_id: "oid-de1".to_string(),
        client_order_id: "cloid-de1".to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-1".to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        status,
        price: Some(60_000.0),
        quantity: 1.0,
        filled_quantity: 0.5,
        remaining_quantity: 0.5,
        average_fill_price: Some(60_000.0),
        created_at: 1_000,
        updated_at: 2_000,
        origin: "manual".to_string(),
        error: None,
        trigger_px: None,
        tpsl: None,
        reduce_only: false,
        is_position_tpsl: false,
    };

    db.save_order_history(&mk(OrderStatus::PartiallyFilled));
    db.save_order_history(&mk(OrderStatus::Open));
    db.flush_order_history().expect("flush");

    let rows = db.load_order_history(10);
    let row = rows
        .iter()
        .find(|r| r.client_order_id == "cloid-de1")
        .expect("saved row");
    assert_eq!(
        row.status,
        OrderStatus::PartiallyFilled,
        "batch coalescer must not drop higher-rank PartiallyFilled in favor of equal-ts Open"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
