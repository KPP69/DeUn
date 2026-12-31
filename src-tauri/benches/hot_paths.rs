//! Zero-dependency hot-path microbenchmarks for DeUn's core trading loop:
//! 1. L2 `BookState` incremental delta apply + top-of-book extraction
//! 2. `OrderStore` high-churn insert + bounded terminal eviction (<= 500)
//! 3. `spread::signal` multi-level depth-walk + Decimal alignment evaluation
//!
//! Run via: `cargo bench --locked --manifest-path src-tauri/Cargo.toml --bench hot_paths`

use std::hint::black_box;
use std::time::Instant;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use deun_lib::core::book::BookState;
use deun_lib::core::types::{OrderInfo, OrderStatus};
use deun_lib::store::orders::OrderStore;
use deun_lib::strategy::spread::signal::{
    evaluate_detailed, BookSnapshot, LegMarket, MarketSpec, SpreadState,
};
use deun_lib::strategy::SpreadParams;

fn report(name: &str, samples_ns: &mut [u128], total_ns: u128) {
    samples_ns.sort_unstable();
    let n = samples_ns.len();
    let p50 = samples_ns[n / 2];
    let p99 = samples_ns[(n * 99) / 100];
    let total_secs = (total_ns as f64) / 1e9;
    let ops_per_sec = if total_secs > 0.0 {
        (n as f64) / total_secs
    } else {
        0.0
    };
    println!(
        "[bench] {:<38} iters={:<6} total={:>7.2}ms  throughput={:>10.0} ops/s  p50={:>6}ns  p99={:>7}ns",
        name,
        n,
        (total_ns as f64) / 1e6,
        ops_per_sec,
        p50,
        p99,
    );
}

fn bench_order_book(iters: usize) {
    let mut book = BookState::new();
    let init_bids: Vec<(f64, f64)> = (0..40)
        .map(|k| (90_000.0 - (k as f64) * 0.5, 1.0 + (k as f64) * 0.1))
        .collect();
    let init_asks: Vec<(f64, f64)> = (0..40)
        .map(|k| (90_001.0 + (k as f64) * 0.5, 1.0 + (k as f64) * 0.1))
        .collect();
    book.apply_snapshot_with_nonce(Some(0), &init_bids, &init_asks).expect("bench init snapshot");

    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let prev = i as u64;
        let next = prev + 1;
        let offset = (i % 5) as f64;
        let bid_px = 90_000.0 - offset * 0.5;
        let ask_px = 90_001.0 + offset * 0.5;
        let qty = 1.0 + ((i % 7) as f64) * 0.25;

        let t0 = Instant::now();
        book.apply_delta(&[(bid_px, qty)], &[(ask_px, qty)], Some(prev), Some(next))
            .expect("contiguous non-crossed delta");
        let snap = book.to_book("hyperliquid", "BTC", 5, i as i64);
        black_box((
            snap.bids.first().map(|l| l.0),
            snap.asks.first().map(|l| l.0),
        ));
        samples.push(t0.elapsed().as_nanos());
    }
    let total_ns = suite_start.elapsed().as_nanos();
    let final_snap = book.to_book("hyperliquid", "BTC", 5, iters as i64);
    assert!(
        final_snap.bids[0].0 < final_snap.asks[0].0,
        "order book must remain uncrossed"
    );
    report("order_book_delta_and_bbo", &mut samples, total_ns);
}

fn make_terminal_order(i: usize) -> OrderInfo {
    let ts = 1_700_000_000_000 + i as i64;
    OrderInfo {
        order_id: format!("oid-{i}"),
        client_order_id: format!("cloid-{i}"),
        exchange_id: "hyperliquid".to_string(),
        account_id: "acc-bench".to_string(),
        symbol: "BTC".to_string(),
        side: if i.is_multiple_of(2) { "buy" } else { "sell" }.to_string(),
        order_type: "ioc".to_string(),
        status: OrderStatus::Filled,
        price: Some(90_000.0),
        quantity: 0.05,
        filled_quantity: 0.05,
        remaining_quantity: 0.0,
        average_fill_price: Some(90_000.0),
        trigger_px: None,
        tpsl: None,
        error: None,
        origin: "strategy:bench".to_string(),
        created_at: ts,
        updated_at: ts,
        reduce_only: false,
        is_position_tpsl: false,
    }
}

fn bench_order_store(iters: usize) {
    let store = OrderStore::new();
    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let info = make_terminal_order(i);
        let t0 = Instant::now();
        store.insert(info);
        samples.push(t0.elapsed().as_nanos());
    }
    let total_ns = suite_start.elapsed().as_nanos();

    let terminal_count = store
        .list()
        .into_iter()
        .filter(|o| o.status.is_terminal())
        .count();
    assert!(
        terminal_count <= 500,
        "OrderStore terminal count must remain <= 500 after churn, got {terminal_count}"
    );
    report("order_store_churn_and_eviction", &mut samples, total_ns);
}

fn bench_spread_signal(iters: usize) {
    let now_ms = 1_700_000_000_000i64;
    let book_a = BookSnapshot {
        bids: vec![
            (91_000.0, 0.02),
            (90_995.0, 0.05),
            (90_990.0, 0.25),
            (90_980.0, 0.50),
            (90_950.0, 1.00),
        ],
        asks: vec![
            (91_010.0, 0.05),
            (91_015.0, 0.10),
            (91_020.0, 0.25),
            (91_030.0, 0.50),
            (91_050.0, 1.00),
        ],
        last_update_ms: now_ms,
    };
    let book_b = BookSnapshot {
        bids: vec![
            (89_990.0, 0.05),
            (89_985.0, 0.10),
            (89_980.0, 0.25),
            (89_970.0, 0.50),
            (89_950.0, 1.00),
        ],
        asks: vec![
            (90_000.0, 0.03),
            (90_005.0, 0.05),
            (90_010.0, 0.25),
            (90_020.0, 0.50),
            (90_050.0, 1.00),
        ],
        last_update_ms: now_ms,
    };
    let spec_a = MarketSpec {
        tick_size: 0.5,
        step_size: 0.001,
        min_notional: Some(10.0),
    };
    let spec_b = MarketSpec {
        tick_size: 0.5,
        step_size: 0.001,
        min_notional: Some(10.0),
    };
    let params = SpreadParams {
        midline_bps: 0.0,
        upper_bps: 10.0,
        lower_bps: 10.0,
        persist_sec: 0.0,
        take_fraction: 0.5,
        fee_bps_a: 2.0,
        fee_bps_b: 2.0,
        margin_per_leg_usd: 1_000.0,
        leverage_a: 5.0,
        leverage_b: 5.0,
        order_slice_frac: 0.5,
        max_consecutive_failures: 3,
        inventory_scale_bps: 5.0,
        inventory_floor_frac: 0.0,
        leg_slippage_bps: 20.0,
        hedge_slippage_bps: 20.0,
        cooldown_sec: 10.0,
        max_price_diff_bps: 500.0,
        auto_pool_size: 200,
        auto_min_upper_bps: 4.0,
        auto_min_lower_bps: 4.0,
        close_only: false,
        midline_unready: false,
    };

    let mut state = SpreadState::default();
    let mut samples = Vec::with_capacity(iters);
    let mut fired = 0usize;
    let suite_start = Instant::now();
    for _ in 0..iters {
        let t0 = Instant::now();
        let res = evaluate_detailed(
            LegMarket { book: black_box(&book_a), spec: &spec_a },
            LegMarket { book: black_box(&book_b), spec: &spec_b },
            &params,
            &mut state,
            0.0,
            now_ms,
        );
        if res.is_some() {
            fired += 1;
        }
        black_box(res);
        samples.push(t0.elapsed().as_nanos());
    }
    let total_ns = suite_start.elapsed().as_nanos();
    assert_eq!(
        fired, iters,
        "expected every spread signal evaluation to fire"
    );
    report("spread_signal_evaluate_detailed", &mut samples, total_ns);
}

fn bench_catalog_hot_lookups(iters: usize) {
    let root = std::env::temp_dir().join(format!("deun-bench-cat-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("data");
    let paths = deun_lib::portable::PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    let db = std::sync::Arc::new(deun_lib::data_engine::DataEngine::open(paths).expect("bench db"));
    let bus = deun_lib::bus::EventBus::new(16);
    let catalog = deun_lib::market::catalog::MarketCatalog::with_db(bus, db);
    let venues = ["hyperliquid", "lighter", "lighter_robinhood", "entropy", "arcus"];
    let mut rows = Vec::with_capacity(venues.len() * 200);
    for (vi, ex) in venues.iter().enumerate() {
        for si in 0..200usize {
            let sym = format!("SYM{si}");
            rows.push(deun_lib::core::market::Instrument {
                exchange_id: (*ex).to_string(),
                symbol: sym,
                market_id: Some((vi * 1000 + si) as u64),
                tick_size: Some(0.01),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                status: "trading".to_string(),
                updated_at: 1_700_000_000_000,
                maintenance_margin_fraction: Some(0.025),
            });
        }
    }
    catalog
        .replace_rows_for_bench("hyperliquid", &rows[0..200]);
    for vi in 1..venues.len() {
        catalog.replace_rows_for_bench(venues[vi], &rows[vi * 200..(vi + 1) * 200]);
    }

    // Legacy baseline: clone + sort full exchange bucket just to find one symbol / check existence.
    let mut legacy_samples = Vec::with_capacity(2_000);
    let t_leg = Instant::now();
    for i in 0..2_000usize {
        let sym = format!("SYM{}", i % 200);
        let t0 = Instant::now();
        let list = catalog.list_exchange("hyperliquid");
        black_box(list.iter().any(|r| r.symbol == sym));
        legacy_samples.push(t0.elapsed().as_nanos());
    }
    report("catalog_legacy_list_exchange_scan", &mut legacy_samples, t_leg.elapsed().as_nanos());

    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let ex = venues[i % venues.len()];
        let sym = format!("SYM{}", i % 200);
        let t0 = Instant::now();
        let ok = catalog.has_rows_for(ex);
        let ins = catalog.get_exact(ex, &sym);
        let mid = catalog.market_id(ex, &sym);
        black_box((ok, ins.is_some(), mid));
        samples.push(t0.elapsed().as_nanos());
    }
    report("catalog_2level_hot_lookups", &mut samples, suite_start.elapsed().as_nanos());
    let _ = std::fs::remove_dir_all(&root);
}

fn bench_order_book_with_deletes(iters: usize) {
    let mut book = BookState::new();
    let init_bids: Vec<(f64, f64)> = (0..40)
        .map(|k| (90_000.0 - (k as f64) * 0.5, 1.0 + (k as f64) * 0.1))
        .collect();
    let init_asks: Vec<(f64, f64)> = (0..40)
        .map(|k| (90_001.0 + (k as f64) * 0.5, 1.0 + (k as f64) * 0.1))
        .collect();
    book.apply_snapshot_with_nonce(Some(0), &init_bids, &init_asks)
        .expect("bench init snapshot");

    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let prev = i as u64;
        let next = prev + 1;
        let offset = (i % 5) as f64;
        let bid_px = 90_000.0 - offset * 0.5;
        let ask_px = 90_001.0 + offset * 0.5;
        let qty = if i.is_multiple_of(2) { 0.0 } else { 1.5 };

        let t0 = Instant::now();
        book.apply_delta(&[(bid_px, qty)], &[(ask_px, qty)], Some(prev), Some(next))
            .expect("contiguous non-crossed delta with deletes");
        let snap = book.to_book("hyperliquid", "BTC", 5, i as i64);
        black_box((
            snap.bids.first().map(|l| l.0),
            snap.asks.first().map(|l| l.0),
        ));
        samples.push(t0.elapsed().as_nanos());
    }
    report(
        "order_book_delta_with_deletes",
        &mut samples,
        suite_start.elapsed().as_nanos(),
    );
}

fn bench_event_bus_publish_5_venues(iters: usize) {
    use deun_lib::bus::EventBus;
    use deun_lib::core::types::{OrderBook, PriceLevel};
    use std::sync::{Arc, Barrier};

    const VENUES: [&str; 5] = [
        "hyperliquid",
        "lighter",
        "lighter_robinhood",
        "entropy",
        "arcus",
    ];
    let per_venue = (iters / VENUES.len()).max(1);
    let bus = Arc::new(EventBus::new(256));
    let gate = Arc::new(Barrier::new(VENUES.len()));

    let suite_start = Instant::now();
    let mut handles = Vec::with_capacity(VENUES.len());
    for (vi, &venue) in VENUES.iter().enumerate() {
        let b = Arc::clone(&bus);
        let g = Arc::clone(&gate);
        handles.push(std::thread::spawn(move || {
            let slots: Vec<_> = (0..20)
                .map(|s| b.get_or_register_slot(venue, &format!("SYM{s}")))
                .collect();
            let mut local = Vec::with_capacity(per_venue);
            g.wait();
            for i in 0..per_venue {
                let slot = &slots[i % slots.len()];
                let book = Arc::new(OrderBook {
                    adapter_id: venue.to_string(),
                    symbol: slot.symbol.to_string(),
                    bids: vec![PriceLevel(90_000.0 - vi as f64, 1.0)],
                    asks: vec![PriceLevel(90_001.0 + vi as f64, 1.0)],
                    ts: 1_700_000_000_000 + i as i64,
                });
                let t0 = Instant::now();
                b.publish_slot(slot, book);
                local.push(t0.elapsed().as_nanos());
            }
            local
        }));
    }
    let mut samples = Vec::with_capacity(per_venue * VENUES.len());
    for h in handles {
        samples.extend(h.join().expect("venue publisher join"));
    }
    report(
        "event_bus_publish_6_venues",
        &mut samples,
        suite_start.elapsed().as_nanos(),
    );
}

fn bench_order_store_foreign_owner(iters: usize) {
    let store = OrderStore::new();
    for i in 0..500usize {
        let mut o = make_terminal_order(i);
        o.account_id = if i.is_multiple_of(2) {
            "acc-a".to_string()
        } else {
            "acc-b".to_string()
        };
        store.insert(o);
    }
    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let idx = i % 500;
        let cloid = format!("cloid-{idx}");
        let oid = format!("oid-{idx}");
        let t0 = Instant::now();
        for _ in 0..10 {
            black_box(store.is_owned_by_other_account("hyperliquid", "acc-a", &cloid, &oid));
        }
        samples.push(t0.elapsed().as_nanos());
    }
    report(
        "order_store_foreign_owner_500x10",
        &mut samples,
        suite_start.elapsed().as_nanos(),
    );
}

fn bench_catalog_market_id_lookup(iters: usize) {
    let root = std::env::temp_dir().join(format!("deun-bench-mid-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("data");
    let paths = deun_lib::portable::PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    let db =
        std::sync::Arc::new(deun_lib::data_engine::DataEngine::open(paths).expect("bench db"));
    let bus = deun_lib::bus::EventBus::new(16);
    let catalog = deun_lib::market::catalog::MarketCatalog::with_db(bus, db);
    let rows: Vec<_> = (0..200usize)
        .map(|si| deun_lib::core::market::Instrument {
            exchange_id: "lighter".to_string(),
            symbol: format!("SYM{si}"),
            market_id: Some(si as u64),
            tick_size: Some(0.01),
            step_size: Some(0.01),
            min_notional: Some(10.0),
            max_leverage: Some(20.0),
            funding_interval_h: Some(1.0),
            settlement_currency: "USDC".to_string(),
            status: "trading".to_string(),
            updated_at: 1_700_000_000_000,
            maintenance_margin_fraction: Some(0.025),
        })
        .collect();
    catalog.replace_rows_for_bench("lighter", &rows);

    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let mid = (i % 200) as u64;
        let t0 = Instant::now();
        let sym = catalog.symbol_for_market_id("lighter", mid);
        black_box(sym);
        samples.push(t0.elapsed().as_nanos());
    }
    report(
        "catalog_market_id_o1_lookup",
        &mut samples,
        suite_start.elapsed().as_nanos(),
    );
    let _ = std::fs::remove_dir_all(&root);
}

fn bench_hl_sign_l1_action(iters: usize) {
    use deun_lib::venues::hyperliquid::signing::{sign_l1_action, Mp};

    let secret = [0x11u8; 32];
    let action = Mp::Map(vec![
        ("type", Mp::Str("order")),
        (
            "orders",
            Mp::Array(vec![Mp::Map(vec![
                ("a", Mp::UInt(0)),
                ("b", Mp::Bool(true)),
                ("p", Mp::Str("90000")),
                ("s", Mp::Str("0.01")),
                ("r", Mp::Bool(false)),
                (
                    "t",
                    Mp::Map(vec![("limit", Mp::Map(vec![("tif", Mp::Str("Gtc"))]))]),
                ),
                ("c", Mp::Str("0x1234567890abcdef1234567890abcdef")),
            ])]),
        ),
        ("grouping", Mp::Str("na")),
    ]);
    // Warm OnceLock EIP-712 caches.
    black_box(sign_l1_action(&secret, &action, 1_700_000_000_000).expect("warmup sign"));

    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let nonce = 1_700_000_000_000 + i as u64;
        let t0 = Instant::now();
        let sig = sign_l1_action(&secret, &action, nonce).expect("bench sign");
        black_box(sig);
        samples.push(t0.elapsed().as_nanos());
    }
    report(
        "hl_sign_l1_action_cached",
        &mut samples,
        suite_start.elapsed().as_nanos(),
    );
}


fn bench_sqlite_trade_fills_at_50k_rows(iters: usize) {
    use deun_lib::core::types::TradeInfo;
    use deun_lib::data_engine::DataEngine;
    use deun_lib::portable::PortablePaths;

    let root = std::env::temp_dir().join(format!("deun-bench-sql50k-{}", std::process::id()));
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
    let db = DataEngine::open(paths).expect("open DataEngine");
    // Seed 50,000 trade_fills rows so idx_trade_fills_cloid is exercised at scale.
    {
        let mut conn = db.conn.lock().unwrap_or_else(|e| e.into_inner());
        let tx = conn.transaction().expect("begin tx");
        {
            let mut stmt = tx
                .prepare_cached(
                    "INSERT INTO trade_fills (trade_id, client_order_id, exchange_id, timestamp, payload_json) VALUES (?1, ?2, ?3, ?4, ?5)",
                )
                .expect("prepare");
            for i in 0..50_000usize {
                let tid = format!("tid-{i:06}");
                let cloid = format!("cloid-{i:06}");
                let _ = stmt.execute(rusqlite::params![
                    tid,
                    cloid,
                    "hyperliquid",
                    1_700_000_000_000i64 + i as i64,
                    "{}"
                ]);
            }
        }
        tx.commit().expect("commit 50k");
    }

    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for i in 0..iters {
        let cloid = format!("cloid-{:06}", i % 50_000);
        let fill = TradeInfo {
            trade_id: format!("t-bench-{i}"),
            order_id: format!("oid-bench-{i}"),
            client_order_id: cloid.clone(),
            account_id: "acc-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            price: 90000.0,
            quantity: 0.01,
            fee: Some(0.05),
            fee_currency: Some("USD".to_string()),
            timestamp: 1_700_000_100_000 + i as i64,
        };
        let t0 = Instant::now();
        db.save_trade_fills(&cloid, true, &[fill]);
        black_box(db.load_trade_fills(20));
        samples.push(t0.elapsed().as_nanos());
    }
    let _ = db.flush_order_history();
    report(
        "sqlite_trade_fills_write_at_50k_rows",
        &mut samples,
        suite_start.elapsed().as_nanos(),
    );
    let _ = std::fs::remove_dir_all(&root);
}

fn bench_spread_auto_pool_200sym_eval_tick(iters: usize) {
    let root = std::env::temp_dir().join(format!("deun-bench-pool200-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("data");
    let paths = deun_lib::portable::PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    let db = std::sync::Arc::new(deun_lib::data_engine::DataEngine::open(paths).expect("bench db"));
    let bus = deun_lib::bus::EventBus::new(16);
    let catalog = deun_lib::market::catalog::MarketCatalog::with_db(bus, db);
    let mk_rows = |ex: &str| -> Vec<deun_lib::core::market::Instrument> {
        (0..200usize)
            .map(|si| deun_lib::core::market::Instrument {
                exchange_id: ex.to_string(),
                symbol: format!("SYM{si:03}"),
                market_id: Some(si as u64),
                tick_size: Some(0.01),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                status: "trading".to_string(),
                updated_at: 1_700_000_000_000,
                maintenance_margin_fraction: Some(0.025),
            })
            .collect()
    };
    catalog.replace_rows_for_bench("hyperliquid", &mk_rows("hyperliquid"));
    catalog.replace_rows_for_bench("lighter", &mk_rows("lighter"));
    black_box(catalog.rank_common_symbols_arc("hyperliquid", "lighter", "volume", 1.0));

    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    for _ in 0..iters {
        let t0 = Instant::now();
        let ranked = catalog.rank_common_symbols_arc("hyperliquid", "lighter", "volume", 1.0);
        black_box(ranked.len());
        samples.push(t0.elapsed().as_nanos());
    }
    report(
        "spread_auto_pool_200sym_eval_tick",
        &mut samples,
        suite_start.elapsed().as_nanos(),
    );
    let _ = std::fs::remove_dir_all(&root);
}

fn bench_ipc_market_books_bbo_serialize(iters: usize) {
    use deun_lib::core::types::{OrderBook, PriceLevel};

    let full_books: Vec<OrderBook> = (0..50usize)
        .map(|i| OrderBook {
            adapter_id: "hyperliquid".to_string(),
            symbol: format!("SYM{i:03}"),
            bids: (0..20)
                .map(|l| PriceLevel(100.0 - l as f64 * 0.1, 1.5 + l as f64))
                .collect(),
            asks: (0..20)
                .map(|l| PriceLevel(100.1 + l as f64 * 0.1, 1.5 + l as f64))
                .collect(),
            ts: 1_700_000_000_000,
        })
        .collect();
    let full_bytes = serde_json::to_vec(&full_books).expect("serialize full").len();

    let mut samples = Vec::with_capacity(iters);
    let mut bbo_bytes = 0usize;
    let suite_start = Instant::now();
    for _ in 0..iters {
        let t0 = Instant::now();
        let bbo: Vec<OrderBook> = full_books
            .iter()
            .map(|b| OrderBook {
                adapter_id: b.adapter_id.clone(),
                symbol: b.symbol.clone(),
                bids: b.bids.iter().take(1).cloned().collect(),
                asks: b.asks.iter().take(1).cloned().collect(),
                ts: b.ts,
            })
            .collect();
        let encoded = serde_json::to_vec(&bbo).expect("serialize bbo");
        bbo_bytes = encoded.len();
        black_box(encoded);
        samples.push(t0.elapsed().as_nanos());
    }
    println!(
        "  [ipc_market_books_payload] 50-sym 20-lvl={} B vs 1-lvl BBO={} B ({:.1}x smaller per flush)",
        full_bytes,
        bbo_bytes,
        full_bytes as f64 / bbo_bytes.max(1) as f64
    );
    report(
        "ipc_market_books_bytes_per_sec",
        &mut samples,
        suite_start.elapsed().as_nanos(),
    );
}


fn bench_rotation_maker_fill_wakeup(iters: usize) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("bench rt");
    let store = std::sync::Arc::new(OrderStore::new());
    let mut samples = Vec::with_capacity(iters);
    let suite_start = Instant::now();
    rt.block_on(async {
        for i in 0..iters {
            let cloid = format!("maker-wake-{i}");
            let mut info = make_terminal_order(i);
            info.client_order_id = cloid.clone();
            info.status = OrderStatus::Open;
            info.filled_quantity = 0.0;
            info.remaining_quantity = 0.05;
            store.insert(info.clone());

            let notify = store.notifier_for(&cloid);
            let mut fut = Box::pin(notify.notified());
            fut.as_mut().enable();

            let store_tx = std::sync::Arc::clone(&store);
            let t0 = Instant::now();
            tokio::spawn(async move {
                let mut filled = info;
                filled.status = OrderStatus::Filled;
                filled.filled_quantity = 0.05;
                filled.remaining_quantity = 0.0;
                store_tx.insert(filled);
            });
            fut.await;
            samples.push(t0.elapsed().as_nanos());
        }
    });
    report(
        "rotation_maker_fill_to_hedge_wakeup",
        &mut samples,
        suite_start.elapsed().as_nanos(),
    );
}

fn bench_rotation_close_single_sym_vs_full_scan(iters: usize) {
    use deun_lib::core::market::{Instrument, QuoteUpdate};
    use deun_lib::strategy::rotation::signal::{
        analyze_rotation_signals_with_pin, evaluate_single_rotation_symbol_from_catalog,
        RotationSignalCtx,
    };
    use deun_lib::strategy::rotation::RotationParams;

    let root = std::env::temp_dir().join(format!("deun-bench-rot-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("data");
    let paths = deun_lib::portable::PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    let db = std::sync::Arc::new(deun_lib::data_engine::DataEngine::open(paths).expect("bench db"));
    let bus = deun_lib::bus::EventBus::new(16);
    let catalog = deun_lib::market::catalog::MarketCatalog::with_db(bus.clone(), db);
    let now_ms = 1_700_000_000_000i64;
    for (ex, rate) in [("hyperliquid", 0.00012), ("lighter", -0.00008)] {
        let mut rows = Vec::with_capacity(200);
        let mut quotes = Vec::with_capacity(200);
        for si in 0..200usize {
            let sym = format!("SYM{si}");
            rows.push(Instrument {
                exchange_id: ex.to_string(),
                symbol: sym.clone(),
                market_id: Some(si as u64 + 1),
                tick_size: Some(0.01),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".to_string(),
                status: "trading".to_string(),
                updated_at: now_ms,
                maintenance_margin_fraction: Some(0.025),
            });
            quotes.push(QuoteUpdate {
                symbol: sym,
                mark_px: Some(100.0 + si as f64),
                index_px: Some(100.0 + si as f64),
                funding_rate_raw: Some(rate),
                next_funding_rate: Some(rate),
                funding_1h: Some(rate),
                funding_apr: Some(rate * 8760.0 * 100.0),
                next_funding_time: Some(now_ms + 1_800_000),
                volume_24h_usd: Some(5_000_000.0 + si as f64 * 10_000.0),
                open_interest_usd: Some(2_000_000.0),
                change_24h: Some(0.01),
            });
        }
        catalog.replace_rows_for_bench(ex, &rows);
        catalog.apply_quotes_for_bench(ex, quotes, now_ms);
    }

    let params = RotationParams::default();
    let ctx = RotationSignalCtx {
        catalog: &catalog,
        bus: &bus,
        streams: None,
        exchange_a: "hyperliquid",
        exchange_b: "lighter",
        params: &params,
        fees_a: Some((1.0, 3.5)),
        fees_b: Some((0.0, 0.0)),
        now_ms,
        pin_symbol: Some("SYM123"),
    };

    let full_iters = (iters / 10).max(100);
    let mut full_samples = Vec::with_capacity(full_iters);
    let full_start = Instant::now();
    for _ in 0..full_iters {
        let t0 = Instant::now();
        let rep = analyze_rotation_signals_with_pin(&ctx);
        black_box(rep.rows.len());
        full_samples.push(t0.elapsed().as_nanos());
    }
    let full_total = full_start.elapsed().as_nanos();
    report("rotation_close_full_200sym_scan", &mut full_samples, full_total);

    let mut single_samples = Vec::with_capacity(iters);
    let single_start = Instant::now();
    for _ in 0..iters {
        let t0 = Instant::now();
        let row = evaluate_single_rotation_symbol_from_catalog(&ctx, "SYM123");
        assert!(row.is_some());
        black_box(row);
        single_samples.push(t0.elapsed().as_nanos());
    }
    let single_total = single_start.elapsed().as_nanos();
    report("rotation_close_single_sym_lookup", &mut single_samples, single_total);
    let _ = std::fs::remove_dir_all(&root);
}

fn main() {
    bench_order_book(10_000);
    bench_order_book_with_deletes(10_000);
    bench_order_store(5_000);
    bench_order_store_foreign_owner(5_000);
    bench_spread_signal(10_000);
    bench_catalog_hot_lookups(10_000);
    bench_catalog_market_id_lookup(10_000);
    bench_event_bus_publish_5_venues(6_000);
    bench_hl_sign_l1_action(500);
    bench_sqlite_trade_fills_at_50k_rows(500);
    bench_spread_auto_pool_200sym_eval_tick(5_000);
    bench_ipc_market_books_bbo_serialize(1_000);
    bench_rotation_maker_fill_wakeup(2_000);
    bench_rotation_close_single_sym_vs_full_scan(2_000);
}

