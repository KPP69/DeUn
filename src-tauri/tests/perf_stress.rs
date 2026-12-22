//! Fast (< 2s) deterministic bounded stress/soak tests for hot-path memory caps
//! and async SQLite batch persistence integrity.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use deun_lib::core::types::{OrderInfo, OrderStatus};
use deun_lib::data_engine::DataEngine;
use deun_lib::portable::PortablePaths;
use deun_lib::store::orders::OrderStore;

struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn temp_paths(tag: &str) -> (PortablePaths, TempDirGuard) {
    let root = std::env::temp_dir().join(format!(
        "deun-perf-stress-{}-{}-{}",
        std::process::id(),
        tag,
        uuid::Uuid::new_v4()
    ));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("data");
    let paths = PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    (paths, TempDirGuard(root))
}

fn terminal_order(idx: usize) -> OrderInfo {
    let ts = 1_700_000_000_000 + idx as i64;
    OrderInfo {
        order_id: format!("stress-oid-{idx}"),
        client_order_id: format!("stress-cloid-{idx}"),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-stress".to_string(),
        symbol: "BTC".to_string(),
        side: if idx.is_multiple_of(2) { "buy" } else { "sell" }.to_string(),
        order_type: "ioc".to_string(),
        status: OrderStatus::Filled,
        price: Some(90_000.0 + (idx % 10) as f64),
        quantity: 0.05,
        filled_quantity: 0.05,
        remaining_quantity: 0.0,
        average_fill_price: Some(90_000.0 + (idx % 10) as f64),
        trigger_px: None,
        tpsl: None,
        error: None,
        origin: "strategy:stress".to_string(),
        created_at: ts,
        updated_at: ts,
        reduce_only: false,
        is_position_tpsl: false,
    }
}

#[test]
fn order_store_caps_terminal_orders_under_3000_churn() {
    const TOTAL_ORDERS: usize = 3_000;
    const MAX_TERMINAL_CAP: usize = 500;
    const LATENCY_CEILING: Duration = Duration::from_secs(5);

    let store = OrderStore::new();
    let started = Instant::now();
    for i in 0..TOTAL_ORDERS {
        store.insert(terminal_order(i));
    }
    let elapsed = started.elapsed();

    let all = store.list();
    let terminal_count = all.iter().filter(|o| o.status.is_terminal()).count();
    assert!(
        terminal_count <= MAX_TERMINAL_CAP,
        "OrderStore terminal count must stay <= {MAX_TERMINAL_CAP}, got {terminal_count}"
    );
    assert_eq!(
        terminal_count, MAX_TERMINAL_CAP,
        "OrderStore should retain the newest {MAX_TERMINAL_CAP} terminal orders"
    );
    assert!(
        store.get("stress-cloid-2999").is_some(),
        "newest terminal order must be retained"
    );
    assert!(
        store.get("stress-cloid-0").is_none(),
        "oldest terminal order must be evicted"
    );
    assert!(
        elapsed < LATENCY_CEILING,
        "3,000 terminal OrderStore inserts took {:?}, exceeding CI-safe ceiling {:?}",
        elapsed,
        LATENCY_CEILING
    );
}

#[test]
fn data_engine_batch_order_history_flush_zero_drops_and_sqlite_integrity() {
    const TOTAL_WRITES: usize = 500;
    const LATENCY_CEILING: Duration = Duration::from_secs(5);

    let (paths, _guard) = temp_paths("order-history-batch");
    paths.ensure_dirs().expect("create temp dirs");
    let db = DataEngine::open(paths).expect("open DataEngine");

    let started = Instant::now();
    for i in 0..TOTAL_WRITES {
        let order = terminal_order(i);
        db.save_order_history(&order);
    }
    db.flush_order_history()
        .expect("flush_order_history must succeed cleanly");
    let elapsed = started.elapsed();

    assert!(
        elapsed < LATENCY_CEILING,
        "500 order_history writes + flush took {:?}, exceeding CI-safe ceiling {:?}",
        elapsed,
        LATENCY_CEILING
    );

    let loaded = db.load_order_history(TOTAL_WRITES + 50);
    assert_eq!(
        loaded.len(),
        TOTAL_WRITES,
        "expected 0 dropped order_history rows"
    );

    let (row_count, integrity) = db
        .transaction(|tx| {
            let count: i64 = tx
                .query_row("SELECT COUNT(*) FROM order_history", [], |r| r.get(0))
                .map_err(|e| format!("count failed: {e}"))?;
            let check: String = tx
                .query_row("PRAGMA integrity_check", [], |r| r.get(0))
                .map_err(|e| format!("integrity_check failed: {e}"))?;
            Ok((count, check))
        })
        .expect("SQLite count and integrity check");

    assert_eq!(
        row_count as usize, TOTAL_WRITES,
        "SQLite order_history row count must equal {TOTAL_WRITES}"
    );
    assert_eq!(
        integrity, "ok",
        "SQLite PRAGMA integrity_check must return ok, got {integrity}"
    );
}
