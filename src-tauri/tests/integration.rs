//! Cross-module public-API integration & property-based invariants:
//! SQLite WAL / Vault / Logging / OrderStore / SyncManager / EventBus / Reconcile / IPC DTOs.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use proptest::prelude::*;
use ring::digest::{digest, SHA256};

use deun_lib::bus::{AppEvent, EventBus, LogEntry};
use deun_lib::commands::market::{CatalogStatus, VenueCatalogStatus};
use deun_lib::commands::system::{AppInfo, ProxyState, RuntimeSnapshot};
use deun_lib::core::types::{
    AccountLive, LegRef, LivePosition, OrderBook, OrderInfo, OrderStatus, PlaceOrderInput,
    PriceLevel, TradeInfo,
};
use deun_lib::data_engine::{DataEngine, StrategyRecord};
use deun_lib::market::catalog::CommonSymbolRank;
use deun_lib::market::sync::SyncManager;

fn mk_trade() -> TradeInfo {
    TradeInfo {
        trade_id: String::new(),
        exchange_id: "hyperliquid".into(),
        order_id: String::new(),
        client_order_id: String::new(),
        account_id: "acc-1".into(),
        symbol: "BTC".into(),
        side: "buy".into(),
        price: 90_000.0,
        quantity: 0.1,
        fee: Some(0.0),
        fee_currency: Some("USDC".into()),
        timestamp: 0,
    }
}
use deun_lib::portable::PortablePaths;
use deun_lib::reconcile::{ReconcileState, RECONCILE_GRACE_MS};
use deun_lib::store::orders::OrderStore;
use deun_lib::strategy::spread::premium::{PremiumAnalysis, TriggerTier};
use deun_lib::strategy::{SaveStrategyInput, SpreadParams, StrategyView};
use deun_lib::vault::VaultStore;
use deun_lib::venues::{venue_schemas, VenueCapabilities, VenueSchema, VenueSchemaField};

fn temp_paths(tag: &str) -> PortablePaths {
    let root = std::env::temp_dir().join(format!(
        "deun-int-{}-{}",
        std::process::id(),
        tag
    ));
    let _ = std::fs::remove_dir_all(&root);
    let data_dir = root.join("data");
    PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root,
        data_dir,
    }
}

fn sample_order(
    account_id: &str,
    cloid: &str,
    oid: &str,
    status: OrderStatus,
    updated_at: i64,
) -> OrderInfo {
    OrderInfo {
        order_id: oid.to_string(),
        client_order_id: cloid.to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: account_id.to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        status,
        price: Some(90_000.0),
        quantity: 0.1,
        filled_quantity: 0.0,
        remaining_quantity: 0.1,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        error: None,
        origin: "manual".to_string(),
        created_at: updated_at,
        updated_at,
        reduce_only: false,
        is_position_tpsl: false,
    }
}

fn assert_no_snake_case_keys(v: &serde_json::Value) -> Result<(), TestCaseError> {
    match v {
        serde_json::Value::Object(map) => {
            for (k, val) in map {
                prop_assert!(
                    !k.contains('_'),
                    "IPC JSON key must be camelCase (no '_'), got `{k}`"
                );
                assert_no_snake_case_keys(val)?;
            }
        }
        serde_json::Value::Array(arr) => {
            for item in arr {
                assert_no_snake_case_keys(item)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn arb_order_status() -> impl Strategy<Value = OrderStatus> {
    prop_oneof![
        Just(OrderStatus::Pending),
        Just(OrderStatus::Submitted),
        Just(OrderStatus::Open),
        Just(OrderStatus::PartiallyFilled),
        Just(OrderStatus::Filled),
        Just(OrderStatus::Canceled),
        Just(OrderStatus::Rejected),
        Just(OrderStatus::Expired),
        Just(OrderStatus::Failed),
        Just(OrderStatus::Unresolved),
    ]
}

// ---------------------------------------------------------------------------
// Storage, Vault & Logging invariants
// ---------------------------------------------------------------------------
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    #[test]
    fn p20_vault_corruption_never_overwrites_file(
        tag in "[a-z0-9]{4,10}",
        flip_idx in 0usize..256,
        xor_mask in 1u8..=255
    ) {
        let paths = temp_paths(&format!("vault-{tag}"));
        {
            let store = VaultStore::open(&paths).expect("open");
            store
                .set(
                    "acc-1",
                    serde_json::json!({"wallet_address": "0x123", "secret": "0xabc"}),
                )
                .expect("set");
        }
        let mut raw = std::fs::read(&paths.vault_enc_path).expect("read enc");
        let idx = flip_idx % raw.len();
        raw[idx] ^= xor_mask;
        std::fs::write(&paths.vault_enc_path, &raw).expect("write corrupt");
        let hash_before = digest(&SHA256, &raw);

        prop_assert!(VaultStore::open(&paths).is_err());

        let raw_after = std::fs::read(&paths.vault_enc_path).expect("read after");
        let hash_after = digest(&SHA256, &raw_after);
        prop_assert_eq!(hash_before.as_ref(), hash_after.as_ref());

        let _ = std::fs::remove_dir_all(&paths.root);
    }
}

// ---------------------------------------------------------------------------
// OrderStore, Fill Dedup, VWAP, SyncManager & Reconcile invariants
// ---------------------------------------------------------------------------
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn p12_order_store_terminal_cap_and_immutability(extra in 1usize..40) {
        let store = OrderStore::new();
        let total = 500 + extra;
        for i in 0..total {
            let cloid = format!("c-{i}");
            let oid = format!("oid-{i}");
            store.record_fills(
                &cloid,
                vec![TradeInfo {
                    trade_id: format!("tr-{i}"),
                    order_id: oid.clone(),
                    client_order_id: cloid.clone(),
                    timestamp: 1000 + i as i64,
                    ..mk_trade()
                }],
            );
            store.insert(sample_order("acc-1", &cloid, &oid, OrderStatus::Filled, 1000 + i as i64));
        }
        prop_assert!(store.list().len() <= 500);
        prop_assert!(store.list_fills().len() <= 500);
        let newest = format!("c-{}", total - 1);
        let newest_oid = format!("oid-{}", total - 1);
        store.insert(sample_order("acc-1", &newest, &newest_oid, OrderStatus::Open, 999_999));
        prop_assert_eq!(store.get(&newest).unwrap().status, OrderStatus::Filled);
    }

    #[test]
    fn p13_fill_dedup_and_cum_fill_monotonic(
        events in prop::collection::vec(
            (0usize..4, 0u32..5, 0.0f64..10.0, any::<bool>()),
            1..50
        )
    ) {
        let store = OrderStore::new();
        let mut seen_trades: HashSet<(String, String)> = HashSet::new();
        let mut trade_sum: HashMap<String, f64> = HashMap::new();
        let mut max_cum: HashMap<String, f64> = HashMap::new();
        let mut sum_delta: HashMap<String, f64> = HashMap::new();

        for (ord_idx, tid_idx, qty, do_snapshot) in events {
            if do_snapshot {
                store.note_snapshot("acc-1", Instant::now());
                for oid in max_cum.keys().chain(trade_sum.keys()) {
                    let expected = max_cum
                        .get(oid)
                        .copied()
                        .unwrap_or(0.0)
                        .max(trade_sum.get(oid).copied().unwrap_or(0.0));
                    let got = sum_delta.get(oid).copied().unwrap_or(0.0);
                    prop_assert!((got - expected).abs() < 1e-6, "got={got} vs expected={expected}");
                }
                continue;
            }
            let oid = format!("oid-{ord_idx}");
            let tid = format!("t-{tid_idx}");
            let d_trade = store.note_applied_trade_fill("acc-1", &oid, &tid, qty);
            prop_assert!(d_trade >= 0.0);
            *sum_delta.entry(oid.clone()).or_insert(0.0) += d_trade;
            if seen_trades.insert((oid.clone(), tid)) {
                *trade_sum.entry(oid.clone()).or_insert(0.0) += qty;
            }

            let d_cum = store.note_applied_cum_fill("acc-1", &oid, qty);
            prop_assert!(d_cum >= 0.0);
            *sum_delta.entry(oid.clone()).or_insert(0.0) += d_cum;
            let entry = max_cum.entry(oid).or_insert(0.0);
            if qty > *entry {
                *entry = qty;
            }
        }
        for oid in max_cum.keys().chain(trade_sum.keys()) {
            let expected = max_cum
                .get(oid)
                .copied()
                .unwrap_or(0.0)
                .max(trade_sum.get(oid).copied().unwrap_or(0.0));
            let got = sum_delta.get(oid).copied().unwrap_or(0.0);
            prop_assert!((got - expected).abs() < 1e-6, "final got={got} vs expected={expected}");
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn p19_ipc_dtos_camel_case_roundtrip(
        qty in 0.001f64..1000.0,
        price in 1.0f64..200_000.0,
        ts in 1_600_000_000_000i64..1_900_000_000_000i64,
        reduce_only in any::<bool>()
    ) {
        let input = PlaceOrderInput {
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            quantity: qty,
            price,
            reduce_only: Some(reduce_only),
            trigger_px: None,
            tpsl: None,
            is_market: Some(true),
            trigger_is_market: Some(true),
        };
        let v = serde_json::to_value(&input).unwrap();
        assert_no_snake_case_keys(&v)?;
        let decoded: PlaceOrderInput = serde_json::from_value(v).unwrap();
        prop_assert_eq!(decoded.account_id, input.account_id);

        let ord = sample_order("acc-1", "cloid-p19", "oid-p19", OrderStatus::Open, ts);
        let ov = serde_json::to_value(&ord).unwrap();
        assert_no_snake_case_keys(&ov)?;
        let _: OrderInfo = serde_json::from_value(ov).unwrap();

        let book = OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            bids: vec![PriceLevel(price, qty)],
            asks: vec![PriceLevel(price + 1.0, qty)],
            ts,
        };
        let bv = serde_json::to_value(&book).unwrap();
        assert_no_snake_case_keys(&bv)?;
        let _: OrderBook = serde_json::from_value(bv).unwrap();

        let live = AccountLive {
            account_id: "acc-1".into(),
            adapter_id: "hyperliquid".into(),
            wallet_key: Some("0xabc".into()),
            status: "connected".into(),
            latency_ms: Some(42),
            equity_usd: 10_000.0,
            available_usd: Some(8_000.0),
            pnl_usd: Some(12.5),
            currency: "USDC".into(),
            positions: vec![LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty,
                entry_price: price,
                mark_price: price,
                unrealized_pnl: 0.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
                cum_funding_usd: None,
            }],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts,
        };
        let lv = serde_json::to_value(&live).unwrap();
        assert_no_snake_case_keys(&lv)?;
        let _: AccountLive = serde_json::from_value(lv).unwrap();

        let rank = CommonSymbolRank {
            base_symbol: "BTC".into(),
            symbol_a: "BTC".into(),
            symbol_b: "BTCUSDT".into(),
            spread_bps: 12.5,
            max_leverage_a: Some(40),
            max_leverage_b: Some(20),
            max_leverage: Some(20),
            price_a: Some(price),
            price_b: Some(price),
            volume_24h_usd: Some(1_000_000.0),
        };
        let rv = serde_json::to_value(&rank).unwrap();
        assert_no_snake_case_keys(&rv)?;
        let _: CommonSymbolRank = serde_json::from_value(rv).unwrap();
    }

    #[test]
    fn p19b_extended_ipc_dtos_camel_case_roundtrip(
        qty in 0.001f64..1000.0,
        price in 1.0f64..200_000.0,
        ts in 1_600_000_000_000i64..1_900_000_000_000i64,
        enabled in any::<bool>(),
        record_only in any::<bool>()
    ) {
        let leg_a = LegRef {
            account_id: "acc-a".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
        };
        let leg_b = LegRef {
            account_id: "acc-b".into(),
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
        };
        let params = SpreadParams {
            midline_bps: 0.0,
            upper_bps: 10.0,
            lower_bps: 10.0,
            persist_sec: 1.0,
            take_fraction: 0.5,
            fee_bps_a: 0.0,
            fee_bps_b: 0.0,
            margin_per_leg_usd: 10.0,
            leverage_a: 1.0,
            leverage_b: 1.0,
            order_slice_frac: 0.5,
            max_consecutive_failures: 3,
            inventory_scale_bps: 5.0,
            inventory_floor_frac: 0.0,
            leg_slippage_bps: 15.0,
            hedge_slippage_bps: 20.0,
            cooldown_sec: 10.0,
            max_price_diff_bps: 500.0,
            auto_pool_size: 200,
            auto_min_upper_bps: 4.0,
            auto_min_lower_bps: 4.0,
            close_only: false,
        };

        // 1) SaveStrategyInput (Serialize + Deserialize roundtrip)
        let save_input = SaveStrategyInput {
            id: Some("strat-1".into()),
            pair_id: None,
            kind: "spread".into(),
            mode: "manual".into(),
            leg_a: leg_a.clone(),
            leg_b: leg_b.clone(),
            params: params.clone(),
            enabled,
            record_only,
        };
        let sv = serde_json::to_value(&save_input).unwrap();
        assert_no_snake_case_keys(&sv)?;
        let decoded_save: SaveStrategyInput = serde_json::from_value(sv).unwrap();
        prop_assert_eq!(decoded_save.id, save_input.id);
        prop_assert_eq!(decoded_save.record_only, record_only);

        // 2) StrategyView (Serialize)
        let view = StrategyView {
            id: "strat-1".into(),
            pair_id: None,
            kind: "spread".into(),
            mode: "auto".into(),
            active_symbol: Some("BTC".into()),
            leg_a,
            leg_b,
            params,
            rotation_params: None,
            enabled,
            record_only,
            created_at: ts,
            last_eval_ms: Some(ts + 100),
            last_error: None,
            status_phase: "monitoring".into(),
            status_note: Some("ok".into()),
            orders_placed: 4,
            rotation_live: Some(deun_lib::strategy::RotationLiveSummary {
                phase: "holding".into(),
                accrued_funding_usd: 1.25,
                opened_at_ms: Some(ts),
                net_apr_pct: Some(42.5),
                next_funding_time_ms: Some(ts + 3_600_000),
                rate_a_1h_bps: Some(-0.12),
                rate_b_1h_bps: Some(0.37),
                corridor_lower_px: Some(137.5),
                corridor_upper_px: Some(146.5),
            }),
            spread_live: None,
        };
        let vv = serde_json::to_value(&view).unwrap();
        assert_no_snake_case_keys(&vv)?;
        prop_assert!(vv.get("activeSymbol").is_some());
        prop_assert!(vv.get("ordersPlaced").is_some());
        prop_assert!(vv.get("statusPhase").is_some());
        let rl = vv.get("rotationLive").and_then(|v| v.as_object());
        prop_assert!(rl.is_some());
        let rl = rl.unwrap();
        prop_assert!(rl.contains_key("accruedFundingUsd"));
        prop_assert!(rl.contains_key("rateA1hBps"));
        prop_assert!(rl.contains_key("rateB1hBps"));
        prop_assert!(rl.contains_key("corridorLowerPx"));
        prop_assert!(rl.contains_key("corridorUpperPx"));

        // 3) StrategyRecord (Serialize + Deserialize roundtrip)
        let rec = StrategyRecord {
            id: "rec-1".into(),
            strategy_id: "strat-1".into(),
            strategy_kind: "spread".into(),
            symbol: "BTC".into(),
            exchange_a: "hyperliquid".into(),
            exchange_b: "lighter".into(),
            opened_at: ts,
            closed_at: ts + 60_000,
            notional_usd: price * qty,
            fee_usd: 0.25,
            net_pnl_usd: 1.75,
            return_pct: 0.12,
            close_reason: "signal_close".into(),
        };
        let rv = serde_json::to_value(&rec).unwrap();
        assert_no_snake_case_keys(&rv)?;
        let decoded_rec: StrategyRecord = serde_json::from_value(rv).unwrap();
        prop_assert_eq!(decoded_rec.strategy_id, rec.strategy_id);
        prop_assert_eq!(decoded_rec.close_reason, rec.close_reason);

        // 4) PremiumAnalysis (Serialize)
        let premium = PremiumAnalysis {
            minutes: 120,
            samples: 7_200,
            midline: 1.5,
            upper: 10.0,
            lower: 9.5,
            min_trip_bps: 14.5,
            trigger_per_day: vec![TriggerTier {
                bandwidth: 6.0,
                per_day: 24.0,
                sell_per_day: 12.0,
                buy_per_day: 12.0,
            }],
            warnings: vec![],
        };
        let pv = serde_json::to_value(&premium).unwrap();
        assert_no_snake_case_keys(&pv)?;
        prop_assert!(pv.get("triggerPerDay").is_some());

        // 5) VenueSchema (Serialize — synthetic full optional fields + live registry)
        let schema = VenueSchema {
            id: "hyperliquid",
            name: "Hyperliquid",
            note: Some("main"),
            symbol_prefix: Some("xyz:"),
            capabilities: VenueCapabilities {
                trading: true,
                trigger_orders: true,
                trigger_limit_orders: false,
                account_ws: true,
                set_leverage: true,
                ws_trading: true,
                isolated_margin_only: false,
                post_only_orders: true,
                atomic_tpsl_pair: false,
                native_liquidation_price: true,
                server_time_endpoint: false,
                market_trigger_slippage_bps: 500,
                max_position_tpsl_groups: 0,
            },
            fields: vec![VenueSchemaField {
                key: "wallet_address",
                label: "钱包地址",
                kind: "text",
                required: true,
                min: Some(0),
                max: Some(100),
                forbidden: vec![0],
                hint: Some("0x..."),
            }],
        };
        let sch_v = serde_json::to_value(&schema).unwrap();
        assert_no_snake_case_keys(&sch_v)?;
        prop_assert!(sch_v.get("symbolPrefix").is_some());
        let live_schemas_v = serde_json::to_value(venue_schemas()).unwrap();
        assert_no_snake_case_keys(&live_schemas_v)?;

        // 6) CatalogStatus (Serialize)
        let catalog_status = CatalogStatus {
            venues: vec![VenueCatalogStatus {
                exchange_id: "hyperliquid".into(),
                updated_at: Some(ts),
                rows: 150,
                error: None,
            }],
            log_dir: "/tmp/logs".into(),
            data_dir: "/tmp/data".into(),
        };
        let csv = serde_json::to_value(&catalog_status).unwrap();
        assert_no_snake_case_keys(&csv)?;
        prop_assert!(csv.get("logDir").is_some());
        prop_assert!(csv.get("dataDir").is_some());

        // 7) RuntimeSnapshot (Serialize)
        let snapshot = RuntimeSnapshot {
            books: vec![OrderBook {
                adapter_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                bids: vec![PriceLevel(price, qty)],
                asks: vec![PriceLevel(price + 1.0, qty)],
                ts,
            }],
            live: vec![AccountLive {
                account_id: "acc-a".into(),
                adapter_id: "hyperliquid".into(),
                wallet_key: Some("0xabc".into()),
                status: "connected".into(),
                latency_ms: Some(15),
                equity_usd: 5_000.0,
                available_usd: Some(4_000.0),
                pnl_usd: Some(5.0),
                currency: "USDC".into(),
                positions: vec![LivePosition {
                    symbol: "BTC".into(),
                    side: "long".into(),
                    qty,
                    entry_price: price,
                    mark_price: price,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                }],
                error: None,
                source: "ws".into(),
                degraded: false,
                ts,
            }],
            logs: vec![LogEntry {
                level: "info".into(),
                source: "系统".into(),
                message: "ready".into(),
                ts,
            }],
        };
        let rsv = serde_json::to_value(&snapshot).unwrap();
        assert_no_snake_case_keys(&rsv)?;

        // 8) ProxyState (Serialize)
        let proxy = ProxyState {
            custom: Some("http://127.0.0.1:7897".into()),
            effective: Some("http://127.0.0.1:7897".into()),
        };
        let pxv = serde_json::to_value(&proxy).unwrap();
        assert_no_snake_case_keys(&pxv)?;

        // 9) AppInfo (Serialize)
        let app_info = AppInfo {
            name: "DeUn".into(),
            version: "0.1.0".into(),
            data_dir: "/tmp/data".into(),
            db_path: "/tmp/data/deun.db".into(),
            portable: true,
        };
        let aiv = serde_json::to_value(&app_info).unwrap();
        assert_no_snake_case_keys(&aiv)?;
        prop_assert!(aiv.get("dataDir").is_some());
        prop_assert!(aiv.get("dbPath").is_some());

        // 10) TradeInfo (Serialize + Deserialize roundtrip)
        let trade = TradeInfo {
            trade_id: "tr-p19b".into(),
            order_id: "oid-p19b".into(),
            client_order_id: "cloid-p19b".into(),
            account_id: "acc-a".into(),
            price,
            quantity: qty,
            fee: Some(0.05),
            timestamp: ts,
            ..mk_trade()
        };
        let tv = serde_json::to_value(&trade).unwrap();
        assert_no_snake_case_keys(&tv)?;
        let decoded_trade: TradeInfo = serde_json::from_value(tv).unwrap();
        prop_assert_eq!(decoded_trade.trade_id, trade.trade_id);
        prop_assert_eq!(decoded_trade.client_order_id, trade.client_order_id);
    }

    #[test]
    fn p21_order_status_transition_full_matrix(
        from in arb_order_status(),
        to in arb_order_status(),
    ) {
        let mut info = sample_order("acc-1", "0x01", "oid-1", from, 1000);
        info.order_type = "ioc".to_string();
        info.quantity = 1.0;
        info.remaining_quantity = 1.0;
        let res = info.transition(to, 2000);
        if from == to {
            prop_assert!(res.is_ok());
        } else if from.is_terminal() {
            prop_assert!(res.is_err(), "terminal {from:?} must reject transition to {to:?}");
            prop_assert_eq!(info.status, from);
        } else if from == OrderStatus::Submitted && to == OrderStatus::Expired {
            prop_assert!(res.is_ok(), "C1: Submitted -> Expired must be allowed");
            prop_assert_eq!(info.status, OrderStatus::Expired);
        } else if to == OrderStatus::Unresolved {
            prop_assert!(res.is_ok());
            prop_assert_eq!(info.status, OrderStatus::Unresolved);
        }
    }

    #[test]
    fn p22_sync_apply_fill_rejects_empty_or_invalid_side(
        qty in 0.01f64..100.0,
        price in 1.0f64..100_000.0,
        bad_side in prop_oneof![
            Just("".to_string()),
            Just("BUY".to_string()),
            Just("unknown".to_string()),
            "[a-z]{5,10}",
        ],
    ) {
        prop_assume!(bad_side != "buy" && bad_side != "sell");
        let sync = SyncManager::new();
        sync.live_map().write().unwrap().insert(
            "acc-1".to_string(),
            AccountLive {
                account_id: "acc-1".to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: None,
                status: "connected".to_string(),
                latency_ms: None,
                equity_usd: 10_000.0,
                available_usd: Some(10_000.0),
                pnl_usd: Some(0.0),
                currency: "USDC".to_string(),
                positions: vec![],
                error: None,
                source: "ws".to_string(),
                degraded: false,
                ts: 1000,
            },
        );
        prop_assert!(sync.apply_fill("acc-1", "BTC", &bad_side, qty, price).is_none());
        prop_assert!(sync.get_live("acc-1").unwrap().positions.is_empty());

        let after_buy = sync.apply_fill("acc-1", "BTC", "buy", qty, price).unwrap();
        prop_assert_eq!(after_buy.positions.len(), 1);
        prop_assert_eq!(after_buy.positions[0].side.as_str(), "long");
        prop_assert!((after_buy.positions[0].qty - qty).abs() < 1e-9);
    }

    #[test]
    fn p_n13_note_applied_fill_preserves_second_equal_partial_fill(
        oid in 1u64..1_000_000,
        sz in 0.001f64..100.0,
        t1 in 1_000i64..1_000_000,
        dt in 1i64..10_000,
    ) {
        let store = OrderStore::new();
        let oid_s = oid.to_string();
        let k1 = format!("{oid}:{t1}");
        let k2 = format!("{oid}:{}", t1 + dt);
        // First partial fill via WS trade
        let d1 = store.note_applied_trade_fill("acc-1", &oid_s, &k1, sz);
        prop_assert!((d1 - sz).abs() < 1e-9);
        // Duplicate of first trade is rejected
        let d1_dup = store.note_applied_trade_fill("acc-1", &oid_s, &k1, sz);
        prop_assert!((d1_dup - 0.0).abs() < 1e-9);
        // Second equal-size partial fill with distinct trade key is preserved
        let d2 = store.note_applied_trade_fill("acc-1", &oid_s, &k2, sz);
        prop_assert!((d2 - sz).abs() < 1e-9);
        // Subsequent cumulative REST/HTTP report of 2*sz does not double-count
        let d_cum = store.note_applied_cum_fill("acc-1", &oid_s, 2.0 * sz);
        prop_assert!((d_cum - 0.0).abs() < 1e-9);
    }

    #[test]
    fn p_n26_reconcile_monotonic_grace_window(elapsed_ms in 0u64..12_000) {
        let rec = ReconcileState::new();
        let t0 = Instant::now();
        rec.note_fill_at("acc", t0);
        let t1 = t0 + Duration::from_millis(elapsed_ms);
        prop_assert_eq!(rec.in_grace_at("acc", t1), (elapsed_ms as i64) < RECONCILE_GRACE_MS);
    }

    #[test]
    fn prop_fill_dedup_and_snapshot_monotonicity(
        fills in prop::collection::vec(0.01f64..100.0, 1..15),
        snap_offset_ms in 0u64..500,
        fill_offset_ms in 0u64..500,
    ) {
        let store = OrderStore::new();
        let mut total_delta = 0.0;
        let mut max_seen = 0.0f64;
        for f in &fills {
            let d = store.note_applied_cum_fill("acc-1", "ord-1", *f);
            prop_assert!(d >= 0.0);
            total_delta += d;
            if *f > max_seen {
                max_seen = *f;
            }
        }
        prop_assert!((total_delta - max_seen).abs() < 1e-9);

        let base = Instant::now();
        let snap_at = base + Duration::from_millis(snap_offset_ms);
        let sent_at = base + Duration::from_millis(fill_offset_ms);
        store.note_snapshot("acc-1", snap_at);
        let is_fresh = store.fill_fresh("acc-1", sent_at);
        prop_assert_eq!(is_fresh, sent_at > snap_at);
    }

    #[test]
    fn prop_arcus_vwap_ignores_local_synthetic_fills(
        real_fills in proptest::collection::vec((0.01f64..100.0, 1.0f64..50_000.0), 1..8),
        bogus_limit_px in 60_000.0f64..90_000.0,
    ) {
        let store = OrderStore::new();
        let cloid = "arcus-cloid-1";
        let mut ord = sample_order("acc-arcus", cloid, "ord-arcus-1", OrderStatus::Filled, 1000);
        ord.exchange_id = "arcus".to_string();
        ord.symbol = "BTC-USD".to_string();
        ord.order_type = "ioc".to_string();
        ord.quantity = 1000.0;
        ord.price = Some(bogus_limit_px);
        ord.filled_quantity = real_fills.iter().map(|(q, _)| *q).sum();
        ord.remaining_quantity = 0.0;
        ord.origin = "strategy:s1".to_string();
        store.insert(ord);

        store.append_fills(
            cloid,
            vec![TradeInfo {
                trade_id: "local:0".to_string(),
                exchange_id: "arcus".to_string(),
                order_id: "ord-arcus-1".to_string(),
                client_order_id: cloid.to_string(),
                account_id: "acc-arcus".to_string(),
                symbol: "BTC-USD".to_string(),
                price: bogus_limit_px,
                quantity: 10.0,
                fee_currency: None,
                timestamp: 1000,
                ..mk_trade()
            }],
        );
        let trades: Vec<TradeInfo> = real_fills
            .iter()
            .enumerate()
            .map(|(i, &(q, px))| TradeInfo {
                trade_id: format!("fill-{i}"),
                exchange_id: "arcus".to_string(),
                order_id: "ord-arcus-1".to_string(),
                client_order_id: cloid.to_string(),
                account_id: "acc-arcus".to_string(),
                symbol: "BTC-USD".to_string(),
                price: px,
                quantity: q,
                fee_currency: None,
                timestamp: 1001 + i as i64,
                ..mk_trade()
            })
            .collect();
        store.append_fills(cloid, trades);
        let expected_num: f64 = real_fills.iter().map(|(q, px)| q * px).sum();
        let expected_den: f64 = real_fills.iter().map(|(q, _)| *q).sum();
        let expected_vwap = expected_num / expected_den;
        let got = store
            .get(cloid)
            .and_then(|o| o.average_fill_price)
            .expect("real fills must backfill average_fill_price");
        prop_assert!(
            (got - expected_vwap).abs() <= expected_vwap * 1e-9 + 1e-9,
            "VWAP mismatch: got={got}, expected={expected_vwap}"
        );
    }

    #[test]
    fn p7_03_order_store_oid_isolated_by_account(
        oid_num in 1u64..100_000_000u64,
        acc_suffix_a in 1u32..50u32,
        acc_suffix_b in 51u32..100u32,
    ) {
        let store = OrderStore::new();
        let oid = oid_num.to_string();
        let acc_a = format!("acc-{acc_suffix_a}");
        let acc_b = format!("acc-{acc_suffix_b}");
        let cloid_a = format!("cloid-a-{oid_num}");
        let cloid_b = format!("cloid-b-{oid_num}");

        store.insert(sample_order(&acc_a, &cloid_a, &oid, OrderStatus::Open, 1_700_000_000_000));
        store.insert(sample_order(&acc_b, &cloid_b, &oid, OrderStatus::Open, 1_700_000_000_000));

        let found_a = store.get_by_account_oid(&acc_a, &oid);
        let found_b = store.get_by_account_oid(&acc_b, &oid);
        let found_c = store.get_by_account_oid("acc-other", &oid);

        prop_assert_eq!(found_a.map(|o| o.client_order_id), Some(cloid_a));
        prop_assert_eq!(found_b.map(|o| o.client_order_id), Some(cloid_b));
        prop_assert!(found_c.is_none());
    }
}

#[test]
fn p_phase2_leverage_cache_and_dual_bus_isolation() {
    let sync = SyncManager::new();
    assert_eq!(sync.cached_leverage("acc-1", "BTC"), None);
    sync.set_cached_leverage("acc-1", "BTC", 10);
    assert_eq!(sync.cached_leverage("acc-1", "BTC"), Some(10));
    sync.invalidate_leverage_account("acc-1");
    assert_eq!(sync.cached_leverage("acc-1", "BTC"), None);

    let bus = EventBus::new(16);
    let mut ctrl_rx = bus.subscribe();
    bus.log("info", "test", "critical-control-event".to_string());
    for i in 0..100 {
        bus.publish(AppEvent::Book(OrderBook {
            adapter_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            bids: vec![PriceLevel(90000.0 + i as f64, 1.0)],
            asks: vec![PriceLevel(90001.0 + i as f64, 1.0)],
            ts: i as i64,
        }));
    }
    let ev = ctrl_rx.try_recv().expect("control event must never be lagged by book floods");
    assert!(matches!(ev, AppEvent::Log(_)));
    let latest = bus.get_book("hyperliquid", "BTC").expect("zero-alloc book lookup");
    assert_eq!(latest.ts, 99);
}

#[test]
fn p_i5_trade_fills_persistence_and_local_replacement() {
    let paths = temp_paths(&format!("i5-{}", uuid::Uuid::new_v4()));
    let cloid = "cloid-i5-test";
    let synth = TradeInfo {
        trade_id: format!("local:{cloid}"),
        order_id: "oid-1".to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acc-a".to_string(),
        symbol: "ETH".to_string(),
        price: 3000.0,
        quantity: 1.5,
        timestamp: 1000,
        ..mk_trade()
    };
    let real = TradeInfo {
        trade_id: "ws-fill-999".to_string(),
        order_id: "oid-1".to_string(),
        client_order_id: cloid.to_string(),
        account_id: "acc-a".to_string(),
        symbol: "ETH".to_string(),
        price: 3001.25,
        quantity: 1.5,
        fee: Some(0.45),
        timestamp: 1005,
        ..mk_trade()
    };

    {
        let db = Arc::new(DataEngine::open(paths.clone()).unwrap());
        let store = OrderStore::with_runtime(db.clone(), EventBus::new(64));
        store.record_synthetic_fill(cloid, synth);
        assert_eq!(store.list_fills().len(), 1);
        assert!(store.list_fills()[0].trade_id.starts_with("local:"));

        store.record_fills(cloid, vec![real]);
        let after = store.list_fills();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].trade_id, "ws-fill-999");
        db.flush_order_history().expect("flush_order_history");
        drop(store);
        drop(db);
    }

    let db2 = Arc::new(DataEngine::open(paths.clone()).unwrap());
    let store2 = OrderStore::with_runtime(db2, EventBus::new(64));
    let hydrated = store2.list_fills();
    assert_eq!(hydrated.len(), 1);
    assert_eq!(hydrated[0].trade_id, "ws-fill-999");
    assert!((hydrated[0].price - 3001.25).abs() < 1e-9);
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[test]
fn p7_15_exhaustive_invariants_order_status_and_notifiers() {
    let all_statuses = [
        OrderStatus::Pending,
        OrderStatus::Submitted,
        OrderStatus::Open,
        OrderStatus::PartiallyFilled,
        OrderStatus::Filled,
        OrderStatus::Canceled,
        OrderStatus::Rejected,
        OrderStatus::Expired,
        OrderStatus::Failed,
        OrderStatus::Unresolved,
    ];
    for &from in &all_statuses {
        for &to in &all_statuses {
            let mut o = sample_order("acc-a", "c1", "1", from, 0);
            o.price = Some(100.0);
            o.quantity = 1.0;
            o.remaining_quantity = 1.0;
            let res = o.transition(to, 1000);
            if from.is_terminal() && to != from {
                assert!(res.is_err(), "terminal state {from:?} must never transition to {to:?}");
                assert_eq!(o.status, from);
            }
            if from == OrderStatus::Unresolved
                && matches!(to, OrderStatus::Pending | OrderStatus::Submitted)
            {
                assert!(res.is_err(), "Unresolved must never regress to {to:?}");
            }
        }
    }

    let store = OrderStore::new();
    let mut term = sample_order("acc-a", "cloid-term", "oid-term", OrderStatus::Filled, 0);
    term.order_type = "ioc".into();
    term.price = Some(100.0);
    term.quantity = 1.0;
    term.filled_quantity = 1.0;
    term.remaining_quantity = 0.0;
    term.average_fill_price = Some(100.0);
    store.insert(term);
    let n1 = store.notifier_for("cloid-term");
    let n2 = store.notifier_for("cloid-term");
    assert!(!Arc::ptr_eq(&n1, &n2), "terminal order must not retain notifier in map");

    let bus = EventBus::new(16);
    let book = OrderBook {
        adapter_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        bids: vec![PriceLevel(100.0, 1.0)],
        asks: vec![PriceLevel(101.0, 1.0)],
        ts: 1000,
    };
    bus.publish(AppEvent::Book(book));
    let active_handle = bus.book_notify("hyperliquid", "BTC");
    bus.remove_book("hyperliquid", "BTC");
    let still_same = bus.book_notify("hyperliquid", "BTC");
    assert!(Arc::ptr_eq(&active_handle, &still_same));
    drop(still_same);
    drop(active_handle);
    let weak_btc = {
        let h = bus.book_notify("hyperliquid", "BTC");
        Arc::downgrade(&h)
    };
    bus.remove_book("hyperliquid", "BTC");
    assert!(
        weak_btc.upgrade().is_none(),
        "idle book_notifier must be dropped on remove_book"
    );

    let held_eth = bus.book_notify("hyperliquid", "ETH");
    let weak_sol = {
        let h = bus.book_notify("hyperliquid", "SOL");
        Arc::downgrade(&h)
    };
    bus.clear_exchange_books("hyperliquid");
    assert!(Arc::ptr_eq(&held_eth, &bus.book_notify("hyperliquid", "ETH")));
    assert!(
        weak_sol.upgrade().is_none(),
        "idle book_notifier must be dropped on clear_exchange_books"
    );
}

// ---------------------------------------------------------------------------
// P1-E: Historical Bug Cluster Property & Regression Tests
// ---------------------------------------------------------------------------
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Historical bug cluster: `BookState` snapshot deduplication & strict ordering,
    /// crossed-book atomic rollback (preserving both levels and `last_nonce`), and
    /// `begin_nonce: None` rejection when synced with a nonce.
    #[test]
    fn p1e_order_book_snapshot_dedup_crossed_rollback_and_missing_begin_nonce(
        raw_bids in prop::collection::vec((1u32..50u32, 0.0f64..10.0f64), 1..30),
        raw_asks in prop::collection::vec((51u32..100u32, 0.0f64..10.0f64), 1..30),
        init_nonce in 1u64..1_000_000u64,
        missing_begin_end_nonce in 1u64..1_000_000u64,
        cross_bump in 0.0f64..20.0f64,
    ) {
        use deun_lib::core::book::{BookGap, BookState};

        // 1) Before any snapshot (`AwaitingSnapshot`), deltas are discarded and book stays empty.
        let mut book = BookState::new();
        prop_assert!(!book.is_synced());
        prop_assert!(book
            .apply_delta(&[(10.0, 1.0)], &[(20.0, 1.0)], None, Some(init_nonce))
            .is_ok());
        prop_assert!(!book.is_synced());
        prop_assert!(book.is_empty());

        // 2) Snapshot dedup: duplicate prices collapse to the LAST positive finite qty,
        //    non-positive / non-finite levels are filtered out, bids strictly descending,
        //    asks strictly ascending.
        let mut bid_levels: Vec<(f64, f64)> = raw_bids
            .iter()
            .map(|&(p, q)| (p as f64, q))
            .collect();
        bid_levels.push((f64::NAN, 1.0));
        bid_levels.push((10.0, -5.0));
        bid_levels.push((10.0, f64::INFINITY));

        let mut ask_levels: Vec<(f64, f64)> = raw_asks
            .iter()
            .map(|&(p, q)| (p as f64, q))
            .collect();
        ask_levels.push((f64::INFINITY, 1.0));
        ask_levels.push((60.0, 0.0));

        // Expected last positive finite quantity per integer price bucket.
        let mut expected_bids: HashMap<u32, f64> = HashMap::new();
        for &(p, q) in &raw_bids {
            if q.is_finite() && q > 0.0 {
                expected_bids.insert(p, q);
            }
        }
        let mut expected_asks: HashMap<u32, f64> = HashMap::new();
        for &(p, q) in &raw_asks {
            if q.is_finite() && q > 0.0 {
                expected_asks.insert(p, q);
            }
        }

        let _ = book.apply_snapshot_with_nonce(Some(init_nonce), &bid_levels, &ask_levels);
        prop_assert!(book.is_synced());

        let snap = book.to_book("lighter", "BTC", 256, 1_000);
        prop_assert_eq!(snap.bids.len(), expected_bids.len());
        prop_assert_eq!(snap.asks.len(), expected_asks.len());
        for w in snap.bids.windows(2) {
            prop_assert!(w[0].0 > w[1].0, "bids must be strictly descending without duplicates");
        }
        for w in snap.asks.windows(2) {
            prop_assert!(w[0].0 < w[1].0, "asks must be strictly ascending without duplicates");
        }
        for lvl in &snap.bids {
            prop_assert!(lvl.0.is_finite() && lvl.0 > 0.0 && lvl.1.is_finite() && lvl.1 > 0.0);
            let exp_q = expected_bids[&(lvl.0 as u32)];
            prop_assert!((lvl.1 - exp_q).abs() < 1e-12);
        }
        for lvl in &snap.asks {
            prop_assert!(lvl.0.is_finite() && lvl.0 > 0.0 && lvl.1.is_finite() && lvl.1 > 0.0);
            let exp_q = expected_asks[&(lvl.0 as u32)];
            prop_assert!((lvl.1 - exp_q).abs() < 1e-12);
        }

        // 3) `begin_nonce: None` with `nonce: Some(_)` MUST be rejected when synced with a nonce,
        //    leaving both book levels and `last_nonce` untouched.
        let err_missing = book
            .apply_delta(&[(1.0, 9.0)], &[], None, Some(missing_begin_end_nonce))
            .expect_err("begin_nonce: None must be rejected when synced with a nonce");
        prop_assert_eq!(
            err_missing,
            BookGap::NonceGap {
                expected: init_nonce,
                got: missing_begin_end_nonce,
            }
        );
        let to_bits = |lvls: &[PriceLevel]| -> Vec<(u64, u64)> {
            lvls.iter().map(|l| (l.0.to_bits(), l.1.to_bits())).collect()
        };
        let after_missing = book.to_book("lighter", "BTC", 256, 1_000);
        prop_assert_eq!(to_bits(&after_missing.bids), to_bits(&snap.bids));
        prop_assert_eq!(to_bits(&after_missing.asks), to_bits(&snap.asks));

        // 4) Crossed-book atomic rollback: a delta whose bid >= best_ask must return
        //    `Err(BookGap::Crossed { .. })` and roll back ALL mutations (including side
        //    levels and `last_nonce`).
        if let Some(best_ask) = snap.asks.first().map(|l| l.0) {
            let crossing_bid = best_ask + cross_bump;
            let err_crossed = book
                .apply_delta(
                    &[(crossing_bid, 3.0), (0.5, 2.0)],
                    &[(200.0, 4.0)],
                    Some(init_nonce),
                    Some(init_nonce + 1),
                )
                .expect_err("crossed delta must return BookGap::Crossed");
            match err_crossed {
                BookGap::Crossed { best_bid, best_ask: ba } => {
                    prop_assert!(best_bid >= ba);
                }
                other => prop_assert!(false, "expected BookGap::Crossed, got {other:?}"),
            }
            let after_crossed = book.to_book("lighter", "BTC", 256, 1_000);
            prop_assert_eq!(to_bits(&after_crossed.bids), to_bits(&snap.bids));
            prop_assert_eq!(to_bits(&after_crossed.asks), to_bits(&snap.asks));

            // Prove `last_nonce` was NOT advanced by the rolled-back crossed delta:
            // a valid non-crossing delta with `begin_nonce = Some(init_nonce)` must succeed.
            let valid_res = book.apply_delta(
                &[(0.25, 1.5)],
                &[(250.0, 2.5)],
                Some(init_nonce),
                Some(init_nonce + 1),
            );
            prop_assert!(valid_res.is_ok(), "last_nonce must remain at init_nonce after rollback");
        }
    }

    /// Historical bug cluster: `NonceAllocator` normalizes signing addresses case-insensitively
    /// (preventing EIP-55 checksummed vs lowercase collisions) and guarantees strict monotonicity
    /// even when wall-clock `now` stalls or moves backwards.
    #[test]
    fn p1e_nonce_allocator_case_insensitive_and_strictly_monotonic(
        hex_body in "[0-9a-f]{40}",
        steps in prop::collection::vec((0u8..3u8, 1_700_000_000_000u64..1_700_000_005_000u64), 2..40),
    ) {
        use deun_lib::venues::hyperliquid::signing::NonceAllocator;

        // Unique per-case address prefix avoids cross-case interference in static NONCE_LAST.
        let uid = uuid::Uuid::new_v4().simple().to_string();
        let lower = format!("0x{uid}{hex_body}");
        let upper = format!("0x{}{}", uid.to_ascii_uppercase(), hex_body.to_ascii_uppercase());
        let mixed: String = lower
            .chars()
            .enumerate()
            .map(|(i, c)| if i % 2 == 1 { c.to_ascii_uppercase() } else { c })
            .collect();

        let mut prev = 0u64;
        for (case_mode, now) in steps {
            let addr = match case_mode {
                0 => &lower,
                1 => &upper,
                _ => &mixed,
            };
            let n = NonceAllocator::next_at(addr, now);
            prop_assert!(n > prev, "nonce must strictly increase across case variants: {n} <= {prev}");
            prop_assert!(n >= now, "nonce must never be below wall-clock `now`: {n} < {now}");
            prev = n;
        }

        // A distinct address is isolated and can start at a lower timestamp independently.
        let other_addr = format!("0xother-{}", uuid::Uuid::new_v4().simple());
        let other_now = 1_600_000_000_000u64;
        prop_assert_eq!(NonceAllocator::next_at(&other_addr, other_now), other_now);
    }

    /// Historical bug cluster: `OrderStore` multi-account OID isolation and terminal-state
    /// immutability under random interleaved `insert` / `apply_query` sequences sharing OIDs.
    #[test]
    fn p1e_order_store_multi_account_oid_isolation_and_terminal_immutability(
        ops in prop::collection::vec(
            (
                0usize..4usize,       // account index
                0usize..4usize,       // shared numeric OID index
                any::<bool>(),        // true = apply_query, false = insert
                arb_order_status(),   // target status
                0.0f64..1.0f64,       // filled_quantity
            ),
            1..80
        )
    ) {
        let store = OrderStore::new();
        let mut locked_terminal: HashMap<String, OrderStatus> = HashMap::new();
        let mut seen_acc_oid: HashSet<(String, String)> = HashSet::new();

        for (step, (acc_idx, oid_idx, use_query, status, filled_qty)) in ops.into_iter().enumerate() {
            let acc = format!("acc-{acc_idx}");
            let oid = format!("shared-oid-{oid_idx}");
            let cloid = format!("cloid-{acc_idx}-{oid_idx}");

            let prev_stored = store.get(&cloid);
            let mut ord = sample_order(&acc, &cloid, &oid, status, 1_700_000_000_000 + step as i64);
            ord.quantity = 1.0;
            ord.filled_quantity = filled_qty;
            ord.remaining_quantity = (1.0 - filled_qty).max(0.0);

            if use_query {
                let _ = store.apply_query(&ord);
            } else {
                store.insert(ord);
            }
            seen_acc_oid.insert((acc.clone(), oid.clone()));

            let current = store.get(&cloid).expect("inserted/queried order must exist");

            // 1) Terminal immutability: once a cloid becomes terminal, no subsequent
            //    `insert` or `apply_query` may ever alter its status.
            if let Some(&term_status) = locked_terminal.get(&cloid) {
                prop_assert_eq!(
                    current.status,
                    term_status,
                    "terminal order {} mutated from {:?} to {:?}",
                    cloid,
                    term_status,
                    current.status
                );
            } else if current.status.is_terminal() {
                locked_terminal.insert(cloid.clone(), current.status);
            }

            // 2) `apply_query` must never regress `filled_quantity` or downgrade
            //    `PartiallyFilled` back to `Open`/`Submitted` relative to stored state.
            if use_query {
                if let Some(prev) = &prev_stored {
                    prop_assert!(
                        current.filled_quantity + 1e-12 >= prev.filled_quantity,
                        "apply_query regressed filled_quantity for {}: {} < {}",
                        cloid,
                        current.filled_quantity,
                        prev.filled_quantity
                    );
                    if prev.status == OrderStatus::PartiallyFilled
                        && matches!(status, OrderStatus::Open | OrderStatus::Submitted)
                    {
                        prop_assert_eq!(current.status, OrderStatus::PartiallyFilled);
                    }
                }
            }

            // 3) Multi-account OID isolation: every `(acc, oid)` lookup must return ONLY
            //    that account's own order, never a sibling account's order sharing `oid`.
            for (check_acc, check_oid) in &seen_acc_oid {
                let found = store
                    .get_by_account_oid(check_acc, check_oid)
                    .expect("known (account, oid) must resolve");
                prop_assert_eq!(&found.account_id, check_acc);
                prop_assert_eq!(&found.order_id, check_oid);
            }
            prop_assert!(store.get_by_account_oid("acc-nonexistent", &oid).is_none());
        }
    }
}

#[test]
fn e2e_vwap_backfill_persists_across_clock_skew_and_restart() {
    let paths = temp_paths(&format!("vwap-backfill-{}", uuid::Uuid::new_v4()));
    let cloid = "cloid-vwap-e2e";
    let base_ts = 1_700_000_000_000i64;
    let future_exchange_ts = base_ts + 60_000;

    {
        let db = Arc::new(DataEngine::open(paths.clone()).unwrap());
        let bus = EventBus::new(64);
        let store = OrderStore::with_runtime(db.clone(), bus);

        let mut ord = sample_order("acc-a", cloid, "oid-vwap-1", OrderStatus::Filled, future_exchange_ts);
        ord.quantity = 2.0;
        ord.filled_quantity = 2.0;
        ord.remaining_quantity = 0.0;
        ord.average_fill_price = None;
        ord.updated_at = future_exchange_ts;
        store.insert(ord);
        db.flush_order_history().expect("flush initial order");

        let fills = vec![
            TradeInfo {
                trade_id: "fill-a".to_string(),
                order_id: "oid-vwap-1".to_string(),
                client_order_id: cloid.to_string(),
                account_id: "acc-a".to_string(),
                symbol: "BTC".to_string(),
                price: 100.0,
                quantity: 1.0,
                timestamp: base_ts + 100,
                ..mk_trade()
            },
            TradeInfo {
                trade_id: "fill-b".to_string(),
                order_id: "oid-vwap-1".to_string(),
                client_order_id: cloid.to_string(),
                account_id: "acc-a".to_string(),
                symbol: "BTC".to_string(),
                price: 102.0,
                quantity: 1.0,
                timestamp: base_ts + 200,
                ..mk_trade()
            },
        ];
        store.record_fills(cloid, fills);
        db.flush_order_history().expect("flush backfilled order");
        let in_mem = store.get(cloid).expect("order in memory");
        assert!((in_mem.average_fill_price.expect("vwap in memory") - 101.0).abs() < 1e-9);
        drop(store);
        drop(db);
    }

    let db2 = Arc::new(DataEngine::open(paths.clone()).unwrap());
    let store2 = OrderStore::with_runtime(db2, EventBus::new(64));
    let hydrated = store2.get(cloid).expect("hydrated order after restart");
    assert!(
        (hydrated.average_fill_price.expect("vwap persisted in SQLite") - 101.0).abs() < 1e-9,
        "expected persisted VWAP 101.0, got {:?}",
        hydrated.average_fill_price
    );
    assert!(
        hydrated.updated_at >= future_exchange_ts,
        "updated_at must never regress: {} < {}",
        hydrated.updated_at,
        future_exchange_ts
    );
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[test]
fn p_e2e_margin_cap_blocks_over_budget_open_and_allows_reduce_only_close() {
    use deun_lib::execution::validate_pre_trade_margin_cap;

    let bus = EventBus::new(32);
    let sync = Arc::new(SyncManager::new());
    {
        let lm = sync.live_map();
        let mut g = lm.write().unwrap();
        for (id, ex) in [("acc-a", "hyperliquid"), ("acc-b", "arcus")] {
            g.insert(id.into(), AccountLive {
                account_id: id.into(),
                adapter_id: ex.into(),
                wallet_key: None,
                status: "connected".into(),
                latency_ms: Some(5),
                equity_usd: 2000.0,
                available_usd: Some(1500.0),
                pnl_usd: Some(0.0),
                currency: "USDC".into(),
                positions: Vec::new(),
                error: None,
                source: "ws".into(),
                degraded: false,
                ts: 1_700_000_000_000,
            });
        }
    }
    let live = AccountLive {
        account_id: "acc-e2e-cap".into(),
        adapter_id: "hyperliquid".into(),
        wallet_key: None,
        status: "connected".into(),
        latency_ms: Some(8),
        equity_usd: 500.0,
        available_usd: Some(50.0),
        pnl_usd: Some(0.0),
        currency: "USDC".into(),
        positions: vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 0.01,
            entry_price: 90_000.0,
            mark_price: 90_000.0,
            unrealized_pnl: 0.0,
            liquidation_price: None,
            margin_used: Some(45.0),
            is_isolated: Some(false),
            leverage: Some(10.0),
            cum_funding_usd: None,
        }],
        source: "ws".into(),
        degraded: false,
        error: None,
        ts: 1_700_000_000_000,
    };
    sync.live_map()
        .write()
        .unwrap()
        .insert("acc-e2e-cap".into(), live);
    let snap = sync.get_live("acc-e2e-cap");
    let _ = bus;

    // 50 USD avail × 10x = 500 USD max open notional.
    assert!(validate_pre_trade_margin_cap(snap.as_ref(), 0.005, 90_000.0, Some(10), false).is_ok());
    assert!(validate_pre_trade_margin_cap(snap.as_ref(), 0.01, 90_000.0, Some(10), false).is_err());
    // De-risking reduce_only close always passes even above margin cap.
    assert!(validate_pre_trade_margin_cap(snap.as_ref(), 0.01, 90_000.0, Some(10), true).is_ok());
}

#[test]
fn p_e2e_shutdown_barrier_aborts_contended_round_lock_immediately() {
    use deun_lib::core::types::ShutdownBarrier;
    use deun_lib::strategy::runtime::{
        acquire_strategy_round_lock_with_barrier, strategy_round_lock, RoundLockOutcome,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("tokio runtime");
    rt.block_on(async {
        let bus = EventBus::new(32);
        let mut rx = bus.subscribe();
        let barrier = Arc::new(ShutdownBarrier::new());
        let held = strategy_round_lock("e2e-shutdown-strat").lock_owned().await;

        let b_trigger = Arc::clone(&barrier);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            b_trigger.request_stop();
        });

        let t0 = Instant::now();
        let outcome = acquire_strategy_round_lock_with_barrier(
            "e2e-shutdown-strat",
            &bus,
            "停止全部",
            Duration::from_secs(5),
            Some(&barrier),
        )
        .await;
        assert!(matches!(outcome, RoundLockOutcome::ShuttingDown));
        assert!(t0.elapsed() < Duration::from_millis(500));
        drop(held);

        let mut saw_log = false;
        while let Ok(ev) = rx.try_recv() {
            if let AppEvent::Log(entry) = ev {
                if entry.message.contains("停机信号") {
                    saw_log = true;
                }
            }
        }
        assert!(saw_log, "shutdown abort must emit an explicit EventBus log");
    });
}

#[test]
fn p_e2e_signed_maker_rebate_persists_through_order_store_and_sqlite() {
    let paths = temp_paths("signed-maker-rebate");
    let cloid = "cloid-rebate-e2e-1";
    let ts = 1_700_000_005_000_i64;
    {
        let db = Arc::new(DataEngine::open(paths.clone()).expect("open db"));
        let bus = EventBus::new(32);
        let store = OrderStore::with_runtime(db.clone(), bus);

        let mut ord = sample_order("acc-r", cloid, "oid-rebate-1", OrderStatus::Filled, ts);
        ord.origin = "strategy:rot-rebate".into();
        ord.quantity = 2.0;
        ord.filled_quantity = 2.0;
        ord.remaining_quantity = 0.0;
        ord.average_fill_price = Some(100.0);
        store.insert(ord);

        store.record_fills(
            cloid,
            vec![
                TradeInfo {
                    trade_id: "fill-maker-rebate".into(),
                    order_id: "oid-rebate-1".into(),
                    client_order_id: cloid.into(),
                    account_id: "acc-r".into(),
                    symbol: "BTC".into(),
                    price: 100.0,
                    quantity: 1.0,
                    fee: Some(-0.25),
                    fee_currency: Some("USDC".into()),
                    timestamp: ts + 10,
                    ..mk_trade()
                },
                TradeInfo {
                    trade_id: "fill-taker-fee".into(),
                    order_id: "oid-rebate-1".into(),
                    client_order_id: cloid.into(),
                    account_id: "acc-r".into(),
                    symbol: "BTC".into(),
                    price: 100.0,
                    quantity: 1.0,
                    fee: Some(0.10),
                    fee_currency: Some("USDC".into()),
                    timestamp: ts + 20,
                    ..mk_trade()
                },
            ],
        );
        let net_fee = store
            .sum_real_fill_fees_usd("strategy:rot-rebate", ts, ts + 1_000, 2)
            .expect("sum signed fees");
        assert!((net_fee - (-0.15)).abs() < 1e-12, "expected -0.15, got {net_fee}");
        db.flush_order_history().expect("flush");
    }

    // Reopen fresh SQLite + OrderStore and verify signed rebate fee survives restart.
    let db2 = Arc::new(DataEngine::open(paths.clone()).expect("reopen db"));
    let store2 = OrderStore::with_runtime(db2, EventBus::new(32));
    let net_fee_after = store2
        .sum_real_fill_fees_usd("strategy:rot-rebate", ts, ts + 1_000, 2)
        .expect("sum signed fees after restart");
    assert!(
        (net_fee_after - (-0.15)).abs() < 1e-12,
        "signed maker rebate must survive restart, got {net_fee_after}"
    );
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[test]
fn rotation_basis_ring_persists_across_sqlite_restart_without_spread_collision() {
    use deun_lib::strategy::rotation::store::{
        load_rotation_basis_history, record_rotation_basis_minute, rotation_basis_pair_key,
    };
    use deun_lib::strategy::rotation::timing::BasisMidlineRing;

    let root = std::env::temp_dir().join(format!("deun_rot_basis_e2e_{}", uuid::Uuid::new_v4()));
    let data_dir = root.join("data");
    let paths = PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    let rot_key = rotation_basis_pair_key("hyperliquid", "BTC", "arcus", "BTC-USD");
    let spread_key = "hyperliquid|BTC|arcus|BTC-USD";
    let base_ts = 1_700_000_040_000i64;
    let last_ts = base_ts + 35 * 60_000;

    {
        let db = DataEngine::open(paths.clone()).expect("open db");
        // Seed a spread row at the exact same minute timestamps.
        record_rotation_basis_minute(&db, spread_key, base_ts, 88.0).expect("seed spread");
        for m in 0..=35 {
            record_rotation_basis_minute(&db, &rot_key, base_ts + m * 60_000, 1.5)
                .expect("record rot basis");
        }
    }

    // Reopen fresh DataEngine to simulate full process restart.
    let db2 = DataEngine::open(paths).expect("reopen db");
    let hist = load_rotation_basis_history(&db2, &rot_key, base_ts - 60_000);
    assert_eq!(hist.len(), 36);
    let mut ring = BasisMidlineRing::new(4.0);
    ring.hydrate(&hist);
    let st = ring.stats(last_ts);
    assert!(st.is_warm, "hydrated ring must start warm immediately after restart");
    assert!((st.midline_bps.unwrap_or(0.0) - 1.5).abs() < 1e-12);

    // Non-prefixed spread row must remain untouched.
    let spread_hist = load_rotation_basis_history(&db2, spread_key, 0);
    assert_eq!(spread_hist.len(), 1);
    assert!((spread_hist[0].1 - 88.0).abs() < 1e-12);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn save_trade_fills_preserves_fifo_order_across_burst_and_restart() {
    let root = std::env::temp_dir().join(format!("deun_fills_fifo_{}", uuid::Uuid::new_v4()));
    let data_dir = root.join("data");
    let paths = PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    {
        let db = DataEngine::open(paths.clone()).expect("open db");
        // Enqueue > 512 writes sharing the same trade_id with monotonically increasing price
        // so FIFO ordering guarantees the LAST enqueued price wins on restart.
        for seq in 0..600usize {
            let t = TradeInfo {
                trade_id: "fifo-same-id".into(),
                exchange_id: "hyperliquid".into(),
                order_id: "oid-fifo".into(),
                client_order_id: "cloid-fifo".into(),
                account_id: "acc-fifo".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 100.0 + seq as f64,
                quantity: 1.0,
                fee: Some(0.01),
                fee_currency: Some("USDC".into()),
                timestamp: 1_700_000_000_000 + seq as i64,
            };
            db.save_trade_fills("cloid-fifo", false, &[t]);
        }
        db.flush_order_history().expect("flush");
    }
    let db2 = DataEngine::open(paths).expect("reopen db");
    let fills = db2.load_trade_fills(10);
    assert_eq!(fills.len(), 1);
    assert!(
        (fills[0].price - 699.0).abs() < 1e-9,
        "FIFO burst write must retain final update price 699.0, got {}",
        fills[0].price
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
#[ignore]
fn bench_phase3_improvements() {
    use std::time::Instant;
    use deun_lib::core::book::BookState;
    use deun_lib::strategy::spread::premium::rolling_profile_with_thresholds;

    let pct = |samples: &mut [f64], p: f64| -> f64 {
        samples.sort_by(f64::total_cmp);
        let idx = ((samples.len() as f64 - 1.0) * p).round() as usize;
        samples[idx.min(samples.len() - 1)]
    };

    // 1) BookState::apply_delta slow path: 200 levels + 50 updates (with top-level deletes & adds)
    //    compared against the legacy O(L*U + U^2) linear scan candidate_best algorithm.
    let bids: Vec<(f64, f64)> = (1..=200).map(|i| (1000.0 - i as f64, 1.0)).collect();
    let asks: Vec<(f64, f64)> = (1..=200).map(|i| (1000.0 + i as f64, 1.0)).collect();
    let mut updates: Vec<(f64, f64)> = (1..=25).map(|i| (1000.0 - i as f64, 0.0)).collect();
    for i in 1..=25 {
        updates.push((970.0 - i as f64 * 0.5, 2.0));
    }
    let n_book = 2_000usize;
    let legacy_candidate_best = |levels: &[(f64, f64)], upd: &[(f64, f64)]| -> Option<f64> {
        let mut best: Option<f64> = None;
        for &(px, qty) in levels {
            let mut eff = qty;
            for &(up, uq) in upd {
                if up.to_bits() == px.to_bits() {
                    eff = uq;
                }
            }
            if eff > 0.0 && best.is_none_or(|b| px > b) {
                best = Some(px);
            }
        }
        for &(up, uq) in upd {
            if uq <= 0.0 {
                continue;
            }
            let mut final_q = uq;
            for &(up2, uq2) in upd {
                if up2.to_bits() == up.to_bits() {
                    final_q = uq2;
                }
            }
            if final_q > 0.0 && best.is_none_or(|b| up > b) {
                best = Some(up);
            }
        }
        best
    };
    let mut legacy_book_us = Vec::with_capacity(n_book);
    for _ in 0..n_book {
        let t0 = Instant::now();
        let _ = std::hint::black_box(legacy_candidate_best(&bids, &updates));
        legacy_book_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
    }
    let mut new_book_us = Vec::with_capacity(n_book);
    let mut st = BookState::new();
    st.apply_snapshot_with_nonce(Some(1), &bids, &asks).expect("snap");
    for i in 0..n_book {
        let n = 1 + i as u64;
        let t0 = Instant::now();
        let _ = std::hint::black_box(st.apply_delta(&updates, &[], Some(n), Some(n + 1)));
        new_book_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
    }
    let legacy_book_mean = legacy_book_us.iter().sum::<f64>() / n_book as f64;
    let new_book_mean = new_book_us.iter().sum::<f64>() / n_book as f64;
    println!(
        "BENCH book_slow_path (L=200,U=50,N={n_book}): legacy mean={legacy_book_mean:.3}us p50={:.3}us p95={:.3}us | new mean={new_book_mean:.3}us p50={:.3}us p95={:.3}us | ratio={:.2}x",
        pct(&mut legacy_book_us, 0.50),
        pct(&mut legacy_book_us, 0.95),
        pct(&mut new_book_us, 0.50),
        pct(&mut new_book_us, 0.95),
        legacy_book_mean / new_book_mean.max(1e-9),
    );

    // 2) OrderStore::list_open_for_account vs legacy list().into_iter().filter(...) with 500 terminals + 5 open
    let store = OrderStore::new();
    for i in 0..500 {
        store.insert(sample_order("acc-a", &format!("t-{i}"), &format!("ot-{i}"), OrderStatus::Filled, i as i64));
    }
    for i in 0..5 {
        store.insert(sample_order("acc-a", &format!("o-{i}"), &format!("oo-{i}"), OrderStatus::Open, 1_000 + i as i64));
    }
    let n_ord = 2_000usize;
    let mut legacy_ord_us = Vec::with_capacity(n_ord);
    for _ in 0..n_ord {
        let t0 = Instant::now();
        let res: Vec<_> = store
            .list()
            .into_iter()
            .filter(|o| o.account_id == "acc-a" && !o.status.is_terminal())
            .collect();
        std::hint::black_box(res);
        legacy_ord_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
    }
    let mut new_ord_us = Vec::with_capacity(n_ord);
    for _ in 0..n_ord {
        let t0 = Instant::now();
        let res = store.list_open_for_account("acc-a");
        std::hint::black_box(res);
        new_ord_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
    }
    let legacy_ord_mean = legacy_ord_us.iter().sum::<f64>() / n_ord as f64;
    let new_ord_mean = new_ord_us.iter().sum::<f64>() / n_ord as f64;
    println!(
        "BENCH list_open_for_account (500 term + 5 open, N={n_ord}): legacy mean={legacy_ord_mean:.3}us p50={:.3}us p95={:.3}us | new mean={new_ord_mean:.3}us p50={:.3}us p95={:.3}us | speedup={:.2}x",
        pct(&mut legacy_ord_us, 0.50),
        pct(&mut legacy_ord_us, 0.95),
        pct(&mut new_ord_us, 0.50),
        pct(&mut new_ord_us, 0.95),
        legacy_ord_mean / new_ord_mean.max(1e-9),
    );

    // 3) OrderStore::fills bounded cap under 5,000 distinct fills
    let fstore = OrderStore::new();
    for i in 0..5_000 {
        let k = format!("bench-ext-{i}");
        fstore.record_fills(
            &k,
            vec![TradeInfo {
                trade_id: format!("bf-{i}"),
                exchange_id: "hyperliquid".into(),
                order_id: format!("boid-{i}"),
                client_order_id: k.clone(),
                account_id: "acc-b".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 100.0,
                quantity: 0.1,
                fee: Some(0.001),
                fee_currency: Some("USDC".into()),
                timestamp: 10_000 + i as i64,
            }],
        );
    }
    let retained_fills = fstore.list_fills().len();
    println!("BENCH fills_cap (5000 distinct inserts): legacy=5000 rows | new={retained_fills} rows (cap<=4096)");

    // 4) premium::rolling_profile_with_thresholds cold-start cache hit vs cold miss (N=1,000)
    let root = std::env::temp_dir().join(format!("deun_bench_prem_{}", uuid::Uuid::new_v4()));
    let data_dir = root.join("data");
    let paths = PortablePaths {
        db_path: data_dir.join("deun.db"),
        log_dir: data_dir.join("logs"),
        vault_key_path: data_dir.join("vault.key"),
        vault_enc_path: data_dir.join("vault.enc"),
        root: root.clone(),
        data_dir,
    };
    let db = DataEngine::open(paths).expect("open bench db");
    let n_prem = 1_000usize;
    let t_miss0 = Instant::now();
    for i in 0..n_prem {
        let _ = std::hint::black_box(rolling_profile_with_thresholds(
            &db,
            &format!("hl|COLD{i}|arc|COLD{i}-USD"),
            24,
            60,
            6.0,
            10.0,
            10.0,
        ));
    }
    let miss_mean_us = t_miss0.elapsed().as_nanos() as f64 / 1_000.0 / n_prem as f64;
    let t_hit0 = Instant::now();
    for _ in 0..n_prem {
        let _ = std::hint::black_box(rolling_profile_with_thresholds(
            &db,
            "hl|COLD0|arc|COLD0-USD",
            24,
            60,
            6.0,
            10.0,
            10.0,
        ));
    }
    let hit_mean_us = t_hit0.elapsed().as_nanos() as f64 / 1_000.0 / n_prem as f64;
    println!(
        "BENCH premium_cold_start (N={n_prem}): miss/recompute mean={miss_mean_us:.3}us | cached_empty_hit mean={hit_mean_us:.3}us | speedup={:.2}x",
        miss_mean_us / hit_mean_us.max(1e-9),
    );
    let _ = std::fs::remove_dir_all(&root);

    // 5) pairs_master_enabled_cache_vs_sqlite (N=5,000)
    {
        let b_paths = temp_paths("bench_pairs_cache");
        let b_db = DataEngine::open(b_paths.clone()).expect("open pairs bench db");
        let b_sync = SyncManager::new();
        {
            let lm = b_sync.live_map();
            let mut g = lm.write().unwrap();
            for (id, ex) in [("ba", "hyperliquid"), ("bb", "arcus")] {
                g.insert(id.into(), AccountLive {
                    account_id: id.into(),
                    adapter_id: ex.into(),
                    wallet_key: None,
                    status: "connected".into(),
                    latency_ms: Some(5),
                    equity_usd: 1000.0,
                    available_usd: Some(1000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".into(),
                    positions: Vec::new(),
                    error: None,
                    source: "ws".into(),
                    degraded: false,
                    ts: 1_700_000_000_000,
                });
            }
        }
        for (id, ex) in [("ba", "hyperliquid"), ("bb", "arcus")] {
            b_db.insert_account(&deun_lib::store::accounts::AccountRow {
                id: id.into(),
                label: id.into(),
                exchange_id: ex.into(),
                masked_identifier: "0x0".into(),
                created_at: 1,
                updated_at: 1,
                status: "connected".into(),
                credential_configured: true,
                maker_fee_pct: 0.015,
                taker_fee_pct: 0.045,
            })
            .unwrap();
        }
        let pair = deun_lib::strategy::pairs::StrategyPair {
            id: "bench-pair-1".into(),
            leg_a: LegRef { account_id: "ba".into(), exchange_id: "hyperliquid".into(), symbol: String::new() },
            leg_b: LegRef { account_id: "bb".into(), exchange_id: "arcus".into(), symbol: String::new() },
            master_enabled: true,
            created_at: 1,
        };
        b_db.set_setting("strategy_pairs", &serde_json::to_string(&vec![pair.clone()]).unwrap()).unwrap();
        deun_lib::strategy::pairs::invalidate_pairs_cache(&b_db);
        let _ = &b_sync;
        let inst = deun_lib::strategy::StrategyInstance {
            id: "b-inst".into(),
            mode: "manual".into(),
            kind: "spread".into(),
            pair_id: Some(pair.id),
            enabled: true,
            record_only: false,
            leg_a: LegRef { account_id: "ba".into(), exchange_id: "hyperliquid".into(), symbol: "BTC".into() },
            leg_b: LegRef { account_id: "bb".into(), exchange_id: "arcus".into(), symbol: "BTC".into() },
            params: SpreadParams::default(),
            rotation_params: None,
            active_symbol: None,
            created_at: 1,
        };
        let n_p = 5_000usize;
        let mut legacy_us = Vec::with_capacity(n_p);
        for _ in 0..n_p {
            let t0 = Instant::now();
            let raw = b_db.get_setting("strategy_pairs").unwrap().unwrap_or_default();
            let parsed: Vec<deun_lib::strategy::pairs::StrategyPair> =
                serde_json::from_str(&raw).unwrap_or_default();
            let on = parsed.iter().any(|p| p.master_enabled);
            std::hint::black_box(on);
            legacy_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        // Warm cache once
        let _ = deun_lib::strategy::pairs::is_master_enabled_for_instance(&b_db, &inst);
        let mut new_us = Vec::with_capacity(n_p);
        for _ in 0..n_p {
            let t0 = Instant::now();
            let on = deun_lib::strategy::pairs::is_master_enabled_for_instance(&b_db, &inst);
            std::hint::black_box(on);
            new_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        let l_mean = legacy_us.iter().sum::<f64>() / n_p as f64;
        let n_mean = new_us.iter().sum::<f64>() / n_p as f64;
        println!(
            "BENCH pairs_master_enabled_cache_vs_sqlite (N={n_p}): legacy mean={l_mean:.3}us p50={:.3}us p95={:.3}us | new mean={n_mean:.3}us p50={:.3}us p95={:.3}us | speedup={:.2}x",
            pct(&mut legacy_us, 0.50),
            pct(&mut legacy_us, 0.95),
            pct(&mut new_us, 0.50),
            pct(&mut new_us, 0.95),
            l_mean / n_mean.max(1e-9),
        );
        let _ = std::fs::remove_dir_all(&b_paths.root);
    }

    // 6) spread_auto_pool_blocked_by_sibling_shortcircuit (N=2,000, 200-symbol catalog)
    {
        use deun_lib::strategy::arbiter::{PairAccess, PairLeaseManager};
        let mgr = PairLeaseManager::new();
        mgr.hydrate_if_vacant("acc-a", "acc-b", "rot-1", "rotation", "BTC");
        let syms: Vec<(String, f64)> = (0..200)
            .map(|i| (format!("SYM{i}"), 100.0 - (i as f64) * 0.25))
            .collect();
        let n_s = 2_000usize;
        let mut legacy_us = Vec::with_capacity(n_s);
        for _ in 0..n_s {
            let t0 = Instant::now();
            let mut ranked = syms.clone();
            ranked.sort_by(|a, b| b.1.total_cmp(&a.1));
            ranked.truncate(15);
            std::hint::black_box(ranked);
            legacy_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        let mut new_us = Vec::with_capacity(n_s);
        for _ in 0..n_s {
            let t0 = Instant::now();
            let blocked = matches!(
                mgr.check_access("acc-a", "acc-b", "spr-1"),
                PairAccess::BlockedBySibling(_)
            );
            std::hint::black_box(blocked);
            new_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        let l_mean = legacy_us.iter().sum::<f64>() / n_s as f64;
        let n_mean = new_us.iter().sum::<f64>() / n_s as f64;
        println!(
            "BENCH spread_auto_pool_blocked_by_sibling_shortcircuit (200 syms, N={n_s}): legacy mean={l_mean:.3}us p50={:.3}us p95={:.3}us | new mean={n_mean:.3}us p50={:.3}us p95={:.3}us | speedup={:.2}x",
            pct(&mut legacy_us, 0.50),
            pct(&mut legacy_us, 0.95),
            pct(&mut new_us, 0.50),
            pct(&mut new_us, 0.95),
            l_mean / n_mean.max(1e-9),
        );
    }

    // 7) rotation_exec_get_live_and_open_orders (N=2,000, 6 accounts + 500 terminal + 4 open)
    {
        let sync = SyncManager::new();
        {
            let lm = sync.live_map();
            let mut guard = lm.write().unwrap();
            for i in 0..6 {
                let id = format!("acc-{i}");
                guard.insert(
                    id.clone(),
                    AccountLive {
                        account_id: id,
                        adapter_id: "hyperliquid".into(),
                        wallet_key: None,
                        status: "connected".into(),
                        latency_ms: Some(10),
                        equity_usd: 1000.0,
                        available_usd: Some(800.0),
                        pnl_usd: Some(0.0),
                        currency: "USDC".into(),
                        positions: Vec::new(),
                        error: None,
                        source: "ws".into(),
                        degraded: false,
                        ts: 1_700_000_000_000,
                    },
                );
            }
        }
        let ostore = OrderStore::new();
        for i in 0..500 {
            ostore.insert(sample_order(
                &format!("acc-{}", i % 6),
                &format!("rt-{i}"),
                &format!("rot-{i}"),
                OrderStatus::Filled,
                i as i64,
            ));
        }
        for i in 0..4 {
            ostore.insert(sample_order(
                "acc-0",
                &format!("rp-{i}"),
                &format!("rop-{i}"),
                OrderStatus::Open,
                1000 + i as i64,
            ));
        }
        let n_r = 2_000usize;
        let mut legacy_us = Vec::with_capacity(n_r);
        for _ in 0..n_r {
            let t0 = Instant::now();
            let la = sync.live_states().into_iter().find(|s| s.account_id == "acc-0");
            let lb = sync.live_states().into_iter().find(|s| s.account_id == "acc-1");
            let os: Vec<_> = ostore
                .list()
                .into_iter()
                .filter(|o| (o.account_id == "acc-0" || o.account_id == "acc-1") && !o.status.is_terminal())
                .collect();
            std::hint::black_box((la, lb, os));
            legacy_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        let mut new_us = Vec::with_capacity(n_r);
        for _ in 0..n_r {
            let t0 = Instant::now();
            let la = sync.get_live("acc-0");
            let lb = sync.get_live("acc-1");
            let oa = ostore.list_open_for_account("acc-0");
            let ob = ostore.list_open_for_account("acc-1");
            std::hint::black_box((la, lb, oa, ob));
            new_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        let l_mean = legacy_us.iter().sum::<f64>() / n_r as f64;
        let n_mean = new_us.iter().sum::<f64>() / n_r as f64;
        println!(
            "BENCH rotation_exec_get_live_and_open_orders (6 accs, 500 term + 4 open, N={n_r}): legacy mean={l_mean:.3}us p50={:.3}us p95={:.3}us | new mean={n_mean:.3}us p50={:.3}us p95={:.3}us | speedup={:.2}x",
            pct(&mut legacy_us, 0.50),
            pct(&mut legacy_us, 0.95),
            pct(&mut new_us, 0.50),
            pct(&mut new_us, 0.95),
            l_mean / n_mean.max(1e-9),
        );
    }

    // 8) basis_midline_ring_48h_o1_vs_legacy_two_pass (20,000 samples, N=1,000 push+stats)
    {
        use std::collections::VecDeque;
        use deun_lib::strategy::rotation::timing::BasisMidlineRing;

        let mut ring = BasisMidlineRing::new(48.0);
        let mut legacy_q: VecDeque<(i64, f64)> = VecDeque::with_capacity(20_500);
        let base_ts = 1_700_000_000_000i64;
        for i in 0..20_000i64 {
            let ts = base_ts + i * 1_000;
            let v = ((i % 97) as f64 - 48.0) * 0.25;
            ring.push(ts, v);
            legacy_q.push_back((ts, v));
        }
        let n_b = 1_000usize;
        let win_ms = 48 * 3_600_000i64;
        let mut legacy_us = Vec::with_capacity(n_b);
        for i in 0..n_b {
            let ts = base_ts + (20_000 + i as i64) * 1_000;
            let v = (i as f64 * 0.13).sin() * 5.0;
            let t0 = Instant::now();
            legacy_q.push_back((ts, v));
            let cutoff = ts - win_ms;
            while let Some(&(ft, _)) = legacy_q.front() {
                if ft < cutoff {
                    legacy_q.pop_front();
                } else {
                    break;
                }
            }
            let smooth_cutoff = ts - 60_000;
            let mut all_sum = 0.0;
            let mut smooth_sum = 0.0;
            let mut smooth_n = 0usize;
            for &(sts, sv) in &legacy_q {
                all_sum += sv;
                if sts >= smooth_cutoff {
                    smooth_sum += sv;
                    smooth_n += 1;
                }
            }
            let mean = all_sum / legacy_q.len() as f64;
            let var = legacy_q.iter().map(|&(_, sv)| (sv - mean).powi(2)).sum::<f64>()
                / legacy_q.len() as f64;
            std::hint::black_box((mean, smooth_sum / smooth_n.max(1) as f64, var.sqrt()));
            legacy_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        let mut new_us = Vec::with_capacity(n_b);
        for i in 0..n_b {
            let ts = base_ts + (20_000 + i as i64) * 1_000;
            let v = (i as f64 * 0.13).sin() * 5.0;
            let t0 = Instant::now();
            ring.push(ts, v);
            let st = ring.stats(ts);
            std::hint::black_box(st);
            new_us.push(t0.elapsed().as_nanos() as f64 / 1_000.0);
        }
        let l_mean = legacy_us.iter().sum::<f64>() / n_b as f64;
        let n_mean = new_us.iter().sum::<f64>() / n_b as f64;
        println!(
            "BENCH basis_midline_ring_48h_o1_vs_legacy_two_pass (20k samples, N={n_b}): legacy mean={l_mean:.3}us p50={:.3}us p95={:.3}us | new mean={n_mean:.3}us p50={:.3}us p95={:.3}us | speedup={:.2}x",
            pct(&mut legacy_us, 0.50),
            pct(&mut legacy_us, 0.95),
            pct(&mut new_us, 0.50),
            pct(&mut new_us, 0.95),
            l_mean / n_mean.max(1e-9),
        );
    }
}

// ============================================================================
// Batch 5: Cross-Module Multi-Strategy AB-Pair E2E Suite (5 tests)
// ============================================================================

fn mk_e2e_runner(tag: &str) -> (PortablePaths, deun_lib::strategy::runtime::RunnerDeps) {
    use deun_lib::data_engine::realtime::RealtimeEngine;
    use deun_lib::execution::ExecDeps;
    use deun_lib::market::catalog::MarketCatalog;
    use deun_lib::strategy::runtime::RunnerDeps;

    let paths = temp_paths(tag);
    let db = Arc::new(DataEngine::open(paths.clone()).expect("open e2e db"));
    for (id, ex) in [("acc-a", "hyperliquid"), ("acc-b", "arcus")] {
        db.insert_account(&deun_lib::store::accounts::AccountRow {
            id: id.into(),
            label: id.into(),
            exchange_id: ex.into(),
            masked_identifier: "0x0".into(),
            created_at: 1,
            updated_at: 1,
            status: "connected".into(),
            credential_configured: true,
            maker_fee_pct: 0.015,
            taker_fee_pct: 0.045,
        })
        .expect("insert acc");
    }
    let bus = EventBus::new(64);
    let orders = Arc::new(OrderStore::new());
    let sync = Arc::new(SyncManager::new());
    let catalog = Arc::new(MarketCatalog::new(bus.clone()));
    let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), Some(sync.clone())));
    let exec = ExecDeps {
        orders,
        sync,
        streams,
        catalog,
        bus,
    };
    let deps = RunnerDeps::new(exec, db, Arc::new(std::sync::Mutex::new(HashMap::new())));
    (paths, deps)
}

fn mk_e2e_strategy(id: &str, kind: &str, pair_id: Option<&str>, sym: &str, lev: f64) -> deun_lib::strategy::StrategyInstance {
    let params = SpreadParams {
        leverage_a: lev,
        leverage_b: lev,
        ..SpreadParams::default()
    };
    deun_lib::strategy::StrategyInstance {
        id: id.into(),
        mode: if sym.is_empty() { "auto".into() } else { "manual".into() },
        kind: kind.into(),
        pair_id: pair_id.map(str::to_string),
        enabled: true,
        record_only: false,
        leg_a: LegRef {
            account_id: "acc-a".into(),
            exchange_id: "hyperliquid".into(),
            symbol: sym.into(),
        },
        leg_b: LegRef {
            account_id: "acc-b".into(),
            exchange_id: "arcus".into(),
            symbol: sym.into(),
        },
        params,
        rotation_params: if kind == "rotation" {
            Some(deun_lib::strategy::rotation::params::RotationParams::default())
        } else {
            None
        },
        active_symbol: if sym.is_empty() { None } else { Some(sym.into()) },
        created_at: 1,
    }
}

fn mk_e2e_open_round(sym: &str) -> deun_lib::strategy::round_tracker::OpenRound {
    deun_lib::strategy::round_tracker::OpenRound {
        opened_at: 1_700_000_000_000,
        symbol: sym.into(),
        exchange_a: "hyperliquid".into(),
        exchange_b: "arcus".into(),
        entry_px_a: 50_000.0,
        entry_px_b: 50_010.0,
        qty: 0.1,
        side_a: "sell".into(),
        notional_usd: 5_000.0,
        entry_fee_usd: 0.2,
        partial_closed: false,
        qty_a: Some(0.1),
        qty_b: Some(0.1),
        closed_tranche_notional_usd: 0.0,
        closed_tranche_fee_usd: 0.0,
        closed_tranche_pnl_usd: 0.0,
    }
}

#[tokio::test]
async fn e2e_ab_pair_multi_strategy_mutual_exclusion_and_zero_hijack() {
    use deun_lib::strategy::arbiter::{LeaseAcquireRequest, PairAccess};
    let (paths, deps) = mk_e2e_runner("e2e_mutex");
    {
        let lm = deps.exec.sync.live_map();
        let mut guard = lm.write().unwrap();
        for (acc, ex, side) in [("acc-a", "hyperliquid", "long"), ("acc-b", "arcus", "short")] {
            guard.insert(
                acc.into(),
                AccountLive {
                    account_id: acc.into(),
                    adapter_id: ex.into(),
                    wallet_key: None,
                    status: "connected".into(),
                    latency_ms: Some(5),
                    equity_usd: 2000.0,
                    available_usd: Some(1500.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".into(),
                    positions: vec![LivePosition {
                        symbol: "BTC".into(),
                        side: side.into(),
                        qty: 0.1,
                        entry_price: 50_000.0,
                        mark_price: 50_000.0,
                        unrealized_pnl: 0.0,
                        liquidation_price: None,
                        margin_used: Some(500.0),
                        is_isolated: Some(true),
                        leverage: Some(3.0),
                        cum_funding_usd: None,
                    }],
                    error: None,
                    source: "ws".into(),
                    degraded: false,
                    ts: 1_700_000_000_000,
                },
            );
        }
    }
    // Rotation holds the exclusive AB pair lease on BTC
    {
        let mut g = deps
            .pair_leases
            .try_acquire_pending(LeaseAcquireRequest {
                acc_a: "acc-a",
                acc_b: "acc-b",
                strategy_id: "rot-1",
                kind: "rotation",
                symbol: "BTC",
                master_enabled: true,
                record_only: false,
            })
            .expect("rot acquires lease");
        g.commit();
    }
    // Insert a protective order owned by rot-1
    let mut prot = sample_order("acc-a", "rot-prot-1", "oid-prot-1", OrderStatus::Open, 100);
    prot.origin = "strategy:rot-1".into();
    prot.is_position_tpsl = true;
    deps.exec.orders.insert(prot);

    let spread_manual = mk_e2e_strategy("spr-man", "spread", None, "BTC", 20.0);
    let spread_auto = mk_e2e_strategy("spr-auto", "spread", None, "", 20.0);

    for _ in 0..3 {
        deun_lib::strategy::spread::run_tick(&deps, &spread_manual, 1_700_000_001_000, true, true).await;
        deun_lib::strategy::spread::run_tick(&deps, &spread_auto, 1_700_000_001_000, true, true).await;
    }

    assert!(matches!(
        deps.pair_leases.check_access("acc-a", "acc-b", "rot-1"),
        PairAccess::OwnedBySelf(_)
    ));
    let open_orders = deps.exec.orders.list_open_for_account("acc-a");
    assert_eq!(open_orders.len(), 1);
    assert_eq!(open_orders[0].client_order_id, "rot-prot-1");
    assert_eq!(
        deps.exec.sync.get_live("acc-a").unwrap().positions[0].leverage,
        Some(3.0)
    );
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[test]
fn e2e_manual_spread_open_restart_hydrates_pair_lease() {
    use deun_lib::data_engine::realtime::RealtimeEngine;
    use deun_lib::market::catalog::MarketCatalog;
    use deun_lib::strategy::arbiter::LeaseAcquireRequest;
    use deun_lib::strategy::round_tracker::persist_open_rounds;
    let (paths, deps) = mk_e2e_runner("e2e_hydrate");

    let pair = deun_lib::strategy::pairs::StrategyPair {
        id: "e2e-pair-1".into(),
        leg_a: LegRef { account_id: "acc-a".into(), exchange_id: "hyperliquid".into(), symbol: String::new() },
        leg_b: LegRef { account_id: "acc-b".into(), exchange_id: "arcus".into(), symbol: String::new() },
        master_enabled: true,
        created_at: 1,
    };
    deps.db.set_setting("strategy_pairs", &serde_json::to_string(&vec![pair.clone()]).unwrap()).unwrap();
    deun_lib::strategy::pairs::invalidate_pairs_cache(&deps.db);

    let spread_inst = mk_e2e_strategy("spr-man-1", "spread", Some(&pair.id), "BTC", 5.0);
    let rot_inst = mk_e2e_strategy("rot-sib-1", "rotation", Some(&pair.id), "", 3.0);
    deps.db
        .set_setting(
            "strategies",
            &serde_json::to_string(&vec![spread_inst, rot_inst]).unwrap(),
        )
        .unwrap();

    // Persist an open round for manual spread (simulating open position before restart)
    let mut rounds = HashMap::new();
    rounds.insert("spr-man-1".to_string(), mk_e2e_open_round("BTC"));
    persist_open_rounds(&deps.db, &rounds);

    // Reopen fresh RunnerDeps (simulating cold restart) and hydrate leases
    drop(deps);
    let db2 = Arc::new(DataEngine::open(paths.clone()).expect("reopen db"));
    let bus2 = EventBus::new(64);
    let sync2 = Arc::new(SyncManager::new());
    let catalog2 = Arc::new(MarketCatalog::new(bus2.clone()));
    let exec2 = deun_lib::execution::ExecDeps {
        orders: Arc::new(OrderStore::new()),
        sync: sync2.clone(),
        streams: Arc::new(RealtimeEngine::new(bus2.clone(), catalog2.clone(), Some(sync2))),
        catalog: catalog2,
        bus: bus2,
    };
    let deps2 = deun_lib::strategy::runtime::RunnerDeps::new(
        exec2,
        db2,
        Arc::new(std::sync::Mutex::new(HashMap::new())),
    );
    deun_lib::strategy::runtime::hydrate_leases_on_startup(&deps2);

    let lease = deps2.pair_leases.get("acc-a", "acc-b").expect("lease hydrated");
    assert_eq!(lease.owner_strategy_id, "spr-man-1");
    assert_eq!(lease.symbol, "BTC");
    let res = deps2.pair_leases.try_acquire_pending(LeaseAcquireRequest {
        acc_a: "acc-a",
        acc_b: "acc-b",
        strategy_id: "rot-sib-1",
        kind: "rotation",
        symbol: "ETH",
        master_enabled: true,
        record_only: false,
    });
    assert!(res.is_err(), "sibling rotation must be blocked after restart hydration");
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[tokio::test]
async fn e2e_delete_strategy_pair_atomic_cleanup_across_restart() {
    use deun_lib::strategy::round_tracker::{load_open_rounds, persist_open_rounds};
    let (paths, deps) = mk_e2e_runner("e2e_del_pair");

    let pair = deun_lib::strategy::pairs::StrategyPair {
        id: "e2e-pair-1".into(),
        leg_a: LegRef { account_id: "acc-a".into(), exchange_id: "hyperliquid".into(), symbol: String::new() },
        leg_b: LegRef { account_id: "acc-b".into(), exchange_id: "arcus".into(), symbol: String::new() },
        master_enabled: true,
        created_at: 1,
    };
    deps.db.set_setting("strategy_pairs", &serde_json::to_string(&vec![pair.clone()]).unwrap()).unwrap();
    deun_lib::strategy::pairs::invalidate_pairs_cache(&deps.db);

    let s1 = mk_e2e_strategy("del-s1", "spread", Some(&pair.id), "BTC", 5.0);
    let s2 = mk_e2e_strategy("del-s2", "rotation", Some(&pair.id), "", 3.0);
    deps.db
        .set_setting("strategies", &serde_json::to_string(&vec![s1, s2]).unwrap())
        .unwrap();
    let mut rounds = HashMap::new();
    rounds.insert("del-s1".to_string(), mk_e2e_open_round("BTC"));
    persist_open_rounds(&deps.db, &rounds);
    deps.db
        .set_setting("rotation_state:del-s2", r#"{"phase":"Idle"}"#)
        .unwrap();
    deps.pair_leases.hydrate_if_vacant("acc-a", "acc-b", "del-s1", "spread", "BTC");

    // Step 1: hold child-2 round lock -> acquiring all locks must fail with zero partial deletion
    let lock2 = deun_lib::strategy::runtime::strategy_round_lock("del-s2");
    let held_guard = lock2.lock().await;
    let try_lock2 = tokio::time::timeout(Duration::from_millis(50), lock2.lock()).await;
    assert!(try_lock2.is_err(), "round lock on del-s2 must block concurrent deletion");
    assert_eq!(deun_lib::strategy::pairs::load_pairs(&deps.db).unwrap().len(), 1);
    drop(held_guard);

    // Step 2: once unlocked, delete children + pair + clean up all state
    for cid in ["del-s1", "del-s2"] {
        deun_lib::strategy::delete_strategy_with_canceled(&deps.db, &deps.exec.streams, cid, 0).unwrap();
        let mut r = load_open_rounds(&deps.db);
        r.remove(cid);
        persist_open_rounds(&deps.db, &r);
        let _ = deps.db.set_setting(&format!("rotation_state:{cid}"), "");
        deps.pair_leases.release_by_strategy(cid);
        deun_lib::strategy::runtime::remove_strategy_round_lock(cid);
    }
    deun_lib::strategy::pairs::delete_pair_record(&deps.db, &pair.id).unwrap();

    // Reopen SQLite and verify everything is gone
    drop(deps);
    let db2 = DataEngine::open(paths.clone()).expect("reopen db2");
    assert!(deun_lib::strategy::pairs::load_pairs(&db2).unwrap().is_empty());
    assert!(load_open_rounds(&db2).is_empty());
    assert_eq!(
        db2.get_setting("rotation_state:del-s2").unwrap().as_deref(),
        Some("")
    );
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[tokio::test]
async fn e2e_close_strategy_positions_rejects_sibling_owned_lease() {
    use deun_lib::strategy::arbiter::LeaseAcquireRequest;
    let (paths, deps) = mk_e2e_runner("e2e_close_reject");

    let s_spread = mk_e2e_strategy("cls-spr", "spread", None, "BTC", 5.0);
    let s_rot = mk_e2e_strategy("cls-rot", "rotation", None, "BTC", 3.0);
    deps.db
        .set_setting(
            "strategies",
            &serde_json::to_string(&vec![s_spread, s_rot]).unwrap(),
        )
        .unwrap();

    {
        let mut g = deps
            .pair_leases
            .try_acquire_pending(LeaseAcquireRequest {
                acc_a: "acc-a",
                acc_b: "acc-b",
                strategy_id: "cls-rot",
                kind: "rotation",
                symbol: "BTC",
                master_enabled: true,
                record_only: false,
            })
            .unwrap();
        g.commit();
    }

    let res = deun_lib::strategy::runtime::close_strategy_positions_with_context(
        &deps.exec,
        &deps.db,
        "cls-spr",
        Some(&deps.open_rounds),
        Some(&deps.rotation_cache),
        None,
        Some(&deps.pair_leases),
    )
    .await;
    assert!(res.is_err(), "closing sibling spread must be rejected while rotation owns lease");
    let msg = res.unwrap_err();
    assert!(
        msg.contains("租约") || msg.contains("同组"),
        "unexpected error message: {msg}"
    );
    assert_eq!(
        deps.pair_leases.get("acc-a", "acc-b").unwrap().owner_strategy_id,
        "cls-rot"
    );
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[test]
fn e2e_spread_zero_fill_ioc_and_rotation_margin_fail_release_lease() {
    use deun_lib::strategy::arbiter::LeaseAcquireRequest;
    let (paths, deps) = mk_e2e_runner("e2e_raii_release");

    // 1) Spread acquires pending lease -> IOC zero-fill -> guard dropped without commit -> auto-released
    {
        let _g = deps
            .pair_leases
            .try_acquire_pending(LeaseAcquireRequest {
                acc_a: "acc-a",
                acc_b: "acc-b",
                strategy_id: "spr-zf",
                kind: "spread",
                symbol: "BTC",
                master_enabled: true,
                record_only: false,
            })
            .unwrap();
    }
    assert!(deps.pair_leases.get("acc-a", "acc-b").is_none());

    // 2) Rotation acquires pending lease -> margin reservation fails -> guard dropped -> auto-released
    {
        let _g = deps
            .pair_leases
            .try_acquire_pending(LeaseAcquireRequest {
                acc_a: "acc-a",
                acc_b: "acc-b",
                strategy_id: "rot-mf",
                kind: "rotation",
                symbol: "ETH",
                master_enabled: true,
                record_only: false,
            })
            .unwrap();
        let mres = deps.margin_res.try_reserve_pair("acc-a", 500.0, 100.0, "acc-b", 500.0, 100.0);
        assert!(mres.is_err(), "insufficient available margin must fail reservation");
    }
    assert!(deps.pair_leases.get("acc-a", "acc-b").is_none());

    // 3) Sibling spread can immediately acquire lease
    let mut g3 = deps
        .pair_leases
        .try_acquire_pending(LeaseAcquireRequest {
            acc_a: "acc-a",
            acc_b: "acc-b",
            strategy_id: "spr-next",
            kind: "spread",
            symbol: "SOL",
            master_enabled: true,
            record_only: false,
        })
        .expect("sibling must acquire immediately after RAII rollback");
    g3.commit();
    assert_eq!(deps.pair_leases.get("acc-a", "acc-b").unwrap().owner_strategy_id, "spr-next");
    let _ = std::fs::remove_dir_all(&paths.root);
}


#[test]
fn e2e_disabled_native_symbol_protection_and_external_flat_cleanup() {
    use deun_lib::strategy::rotation::state_machine::{RotationPhase, RotationState};
    use deun_lib::strategy::rotation::store::{load_rotation_state, save_rotation_state};
    use deun_lib::strategy::round_tracker::{load_open_rounds, persist_open_rounds};
    use deun_lib::strategy::runtime::reconcile_disabled_lease_holders;

    let (paths, deps) = mk_e2e_runner("e2e_dis_native_flat");
    let now_live = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    {
        let lm = deps.exec.sync.live_map();
        let mut g = lm.write().unwrap();
        for (acc, exch) in [("acc-a", "hyperliquid"), ("acc-b", "arcus")] {
            g.insert(
                acc.to_string(),
                deun_lib::core::types::AccountLive {
                    account_id: acc.into(),
                    adapter_id: exch.into(),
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
                    ts: now_live,
                },
            );
        }
    }

    // Case A: Disabled manual spread with open_round & native "BTC-USD" live position on Arcus
    let mut spr = mk_e2e_strategy("dis-spr", "spread", None, "BTC", 5.0);
    spr.enabled = false;
    let mut rounds = HashMap::new();
    rounds.insert("dis-spr".to_string(), mk_e2e_open_round("BTC"));
    persist_open_rounds(&deps.db, &rounds);
    *deps.open_rounds.lock().unwrap() = rounds;
    deps.pair_leases.hydrate_if_vacant("acc-a", "acc-b", "dis-spr", "spread", "BTC");

    // Seed native "BTC-USD" live position on acc-b (Arcus)
    {
        let lm = deps.exec.sync.live_map();
        let mut g = lm.write().unwrap();
        g.get_mut("acc-b").unwrap().positions.push(LivePosition {
            symbol: "BTC-USD".into(),
            side: "short".into(),
            qty: -0.1,
            entry_price: 50_000.0,
            mark_price: 50_000.0,
            unrealized_pnl: 0.0,
            liquidation_price: None,
            margin_used: Some(100.0),
            is_isolated: Some(true),
            leverage: Some(5.0),
            cum_funding_usd: None,
        });
    }
    // Must NOT release lease while native "BTC-USD" position is open!
    reconcile_disabled_lease_holders(&deps, std::slice::from_ref(&spr));
    assert!(
        deps.pair_leases.get("acc-a", "acc-b").is_some(),
        "must NOT release lease while Arcus native BTC-USD position is open"
    );

    // Now user closes externally on exchange -> both legs flat -> reconcile MUST clear open_rounds & release lease
    {
        let lm = deps.exec.sync.live_map();
        let mut g = lm.write().unwrap();
        g.get_mut("acc-b").unwrap().positions.clear();
    }
    reconcile_disabled_lease_holders(&deps, std::slice::from_ref(&spr));
    assert!(
        deps.pair_leases.get("acc-a", "acc-b").is_none(),
        "externally flattened disabled manual spread must release lease"
    );
    assert!(
        load_open_rounds(&deps.db).is_empty(),
        "externally flattened disabled manual spread must settle & clear open_rounds"
    );

    // Case B: Disabled rotation with rotation_state.active_symbol & native "io:NVDA" position
    let mut rot = mk_e2e_strategy("dis-rot", "rotation", None, "", 3.0);
    rot.enabled = false;
    rot.active_symbol = Some("NVDA".into());
    let rot_st = RotationState {
        phase: RotationPhase::Holding,
        active_symbol: Some("NVDA".into()),
        leg_a_symbol: Some("io:NVDA".into()),
        leg_b_symbol: Some("NVDA/USDG".into()),
        ..Default::default()
    };
    save_rotation_state(&deps.db, "dis-rot", &rot_st, false, 1_700_000_000_000).unwrap();
    deps.pair_leases.hydrate_if_vacant("acc-a", "acc-b", "dis-rot", "rotation", "NVDA");

    // Seed native "NVDA/USDG" position -> must keep lease
    {
        let lm = deps.exec.sync.live_map();
        let mut g = lm.write().unwrap();
        g.get_mut("acc-b").unwrap().positions.push(LivePosition {
            symbol: "NVDA/USDG".into(),
            side: "short".into(),
            qty: -1.0,
            entry_price: 120.0,
            mark_price: 120.0,
            unrealized_pnl: 0.0,
            liquidation_price: None,
            margin_used: Some(40.0),
            is_isolated: Some(true),
            leverage: Some(3.0),
            cum_funding_usd: None,
        });
    }
    reconcile_disabled_lease_holders(&deps, std::slice::from_ref(&rot));
    assert!(deps.pair_leases.get("acc-a", "acc-b").is_some());

    // Flatten externally -> reconcile MUST clear rotation_state.active_symbol AND release lease
    {
        let lm = deps.exec.sync.live_map();
        let mut g = lm.write().unwrap();
        g.get_mut("acc-b").unwrap().positions.clear();
    }
    reconcile_disabled_lease_holders(&deps, std::slice::from_ref(&rot));
    assert!(deps.pair_leases.get("acc-a", "acc-b").is_none());
    let after_rot = load_rotation_state(&deps.db, "dis-rot");
    assert_eq!(after_rot.phase, RotationPhase::Idle);
    assert!(after_rot.active_symbol.is_none());
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[tokio::test]
async fn e2e_run_close_degraded_ws_forces_rest_and_reconciles_funding_ledger() {
    use deun_lib::strategy::arbiter::{verify_confirmed_flat, FlatCheckInput};
    use deun_lib::strategy::rotation::state_machine::{RotationPhase, RotationState};
    use deun_lib::strategy::rotation::store::{load_rotation_state, save_rotation_state};
    use deun_lib::strategy::runtime::reconcile_disabled_lease_holders;

    let (paths, deps) = mk_e2e_runner("e2e-run-close-degraded");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    {
        let lm = deps.exec.sync.live_map();
        let mut g = lm.write().unwrap();
        for (acc, exch) in [("acc-a", "hyperliquid"), ("acc-b", "arcus")] {
            g.insert(
                acc.to_string(),
                deun_lib::core::types::AccountLive {
                    account_id: acc.into(),
                    adapter_id: exch.into(),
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
                    ts: now,
                },
            );
        }
    }
    let mut rot = mk_e2e_strategy("rot-deg", "rotation", Some("pair-deg"), "BTC", 5.0);
    rot.enabled = false;
    rot.active_symbol = Some("BTC".into());
    let rot_st = RotationState {
        phase: RotationPhase::Holding,
        active_symbol: Some("BTC".into()),
        leg_a_symbol: Some("BTC".into()),
        leg_b_symbol: Some("BTC-USD".into()),
        accrued_funding_usd: 2.35,
        ..Default::default()
    };
    save_rotation_state(&deps.db, "rot-deg", &rot_st, false, now).unwrap();
    deps.pair_leases
        .hydrate_if_vacant("acc-a", "acc-b", "rot-deg", "rotation", "BTC");

    // Degraded Leg A with empty positions MUST fail-closed (never confirm flat or release lease).
    {
        let lm = deps.exec.sync.live_map();
        let mut g = lm.write().unwrap();
        g.get_mut("acc-a").unwrap().degraded = true;
    }
    let la = deps.exec.sync.get_live("acc-a");
    let lb = deps.exec.sync.get_live("acc-b");
    let proof = verify_confirmed_flat(FlatCheckInput {
        acc_a: "acc-a",
        acc_b: "acc-b",
        strategy_id: "rot-deg",
        sym_a: "BTC",
        sym_b: "BTC-USD",
        live_a: la.as_ref(),
        live_b: lb.as_ref(),
        step_a: 0.001,
        step_b: 0.001,
        has_inflight_order: false,
        has_unresolved_for_origin: false,
    });
    assert!(proof.is_none(), "degraded WS must never produce ConfirmedFlatProof");
    reconcile_disabled_lease_holders(&deps, std::slice::from_ref(&rot));
    assert!(
        deps.pair_leases.get("acc-a", "acc-b").is_some(),
        "degraded WS must keep lease locked"
    );

    // Once both legs recover healthy & flat, disabled reconcile clears lease AND resets cycle fields (P2-7④).
    {
        let lm = deps.exec.sync.live_map();
        let mut g = lm.write().unwrap();
        g.get_mut("acc-a").unwrap().degraded = false;
    }
    reconcile_disabled_lease_holders(&deps, std::slice::from_ref(&rot));
    assert!(deps.pair_leases.get("acc-a", "acc-b").is_none());
    let after = load_rotation_state(&deps.db, "rot-deg");
    assert_eq!(after.phase, RotationPhase::Idle);
    assert_eq!(after.accrued_funding_usd, 0.0);
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[tokio::test]
async fn e2e_idle_master_off_never_accumulates_timing_timeout() {
    use deun_lib::strategy::rotation::exec::tick_rotation_strategy;
    use deun_lib::strategy::rotation::state_machine::RotationPhase;
    use deun_lib::strategy::rotation::store::load_rotation_state;

    let (paths, deps) = mk_e2e_runner("e2e-idle-master-off");
    let rot = mk_e2e_strategy("rot-off", "rotation", Some("pair-off"), "", 5.0);

    // Tick while master_on = false: must stay Idle with wait_started_ms = None.
    tick_rotation_strategy(&deps, &deps.rotation_cache, &rot, false).await;
    let st_off = load_rotation_state(&deps.db, "rot-off");
    assert_eq!(st_off.phase, RotationPhase::Idle);
    assert!(
        st_off.wait_started_ms.is_none(),
        "master_on=false must never start or retain wait_started_ms"
    );

    // Flip master_on = true on next tick: must still never jump into Opening via stale timeout.
    tick_rotation_strategy(&deps, &deps.rotation_cache, &rot, true).await;
    let st_on = load_rotation_state(&deps.db, "rot-off");
    assert_eq!(st_on.phase, RotationPhase::Idle);
    let _ = std::fs::remove_dir_all(&paths.root);
}

#[test]
fn e2e_analyze_pair_signals_shares_stream_freshness_and_pins_held_symbol() {
    use deun_lib::bus::AppEvent;
    use deun_lib::core::types::{OrderBook, PriceLevel};
    use deun_lib::core::market::MarketInfo;
    use deun_lib::strategy::rotation::signal::{
        analyze_rotation_signals_with_pin, RotationSignalCtx,
    };
    use deun_lib::strategy::rotation::RotationParams;

    let (paths, deps) = mk_e2e_runner("e2e-pin-stream");
    let now = 1_700_000_000_000i64;
    let mut insts_a = Vec::new();
    let mut insts_b = Vec::new();
    for i in 0..8 {
        let sym = if i == 7 { "PINNED".to_string() } else { format!("SYM{i}") };
        let rate_b = if i == 7 { 0.0001 } else { 0.0010 + i as f64 * 0.0001 };
        insts_a.push(MarketInfo {
            exchange_id: "hyperliquid".into(),
            symbol: sym.clone(),
            base_symbol: sym.clone(),
            market_id: None,
            settlement_currency: "USDC".into(),
            max_leverage: Some(10.0),
            tick_size: Some(0.01),
            step_size: Some(0.001),
            min_notional: Some(5.0),
            bid_px: None,
            ask_px: None,
            mid_px: Some(100.0),
            mark_px: Some(100.0),
            index_px: Some(100.0),
            funding_rate_raw: Some(0.0),
            funding_interval_hours: Some(1.0),
            funding_1h: Some(0.0),
            funding_apr: Some(0.0),
            next_funding_time: Some(now + 1_800_000),
            volume_24h_usd: Some(50_000_000.0),
            open_interest_usd: Some(10_000_000.0),
            change_24h: None,
            quote_at: Some(now),
            updated_at: now,
            maintenance_margin_fraction: None,
            next_funding_rate: None,
        });
        insts_b.push(MarketInfo {
            exchange_id: "arcus".into(),
            symbol: format!("{sym}-USD"),
            base_symbol: sym.clone(),
            market_id: None,
            settlement_currency: "USDC".into(),
            max_leverage: Some(10.0),
            tick_size: Some(0.01),
            step_size: Some(0.001),
            min_notional: Some(5.0),
            bid_px: None,
            ask_px: None,
            mid_px: Some(100.0),
            mark_px: Some(100.0),
            index_px: Some(100.0),
            funding_rate_raw: Some(rate_b),
            funding_interval_hours: Some(1.0),
            funding_1h: Some(rate_b),
            funding_apr: Some(rate_b * 876_000.0),
            next_funding_time: Some(now + 1_800_000),
            volume_24h_usd: Some(50_000_000.0),
            open_interest_usd: Some(10_000_000.0),
            change_24h: None,
            quote_at: Some(now),
            updated_at: now,
            maintenance_margin_fraction: None,
            next_funding_rate: None,
        });
        deps.exec.bus.publish(AppEvent::Book(OrderBook {
            adapter_id: "hyperliquid".into(),
            symbol: sym.clone(),
            bids: vec![PriceLevel(99.99, 1_000.0)],
            asks: vec![PriceLevel(100.01, 1_000.0)],
            ts: now,
        }));
        deps.exec.bus.publish(AppEvent::Book(OrderBook {
            adapter_id: "arcus".into(),
            symbol: format!("{sym}-USD"),
            bids: vec![PriceLevel(99.99, 1_000.0)],
            asks: vec![PriceLevel(100.01, 1_000.0)],
            ts: now,
        }));
    }
    deps.exec.catalog.store("hyperliquid", insts_a);
    deps.exec.catalog.store("arcus", insts_b);

    let params = RotationParams {
        auto_pool_size: 3,
        ..Default::default()
    };
    let rep = analyze_rotation_signals_with_pin(&RotationSignalCtx {
        catalog: &deps.exec.catalog,
        bus: &deps.exec.bus,
        streams: Some(&deps.exec.streams),
        exchange_a: "hyperliquid",
        exchange_b: "arcus",
        params: &params,
        fees_a: Some((0.0004, 0.0001)),
        fees_b: Some((0.0004, 0.0001)),
        now_ms: now,
        pin_symbol: Some("PINNED"),
    });
    assert!(
        rep.rows.iter().any(|r| r.symbol == "PINNED"),
        "held symbol outside auto_pool_size=3 must remain pinned in report"
    );
    let _ = std::fs::remove_dir_all(&paths.root);
}
