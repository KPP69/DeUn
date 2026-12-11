//! Property-based tests for `deun-execution` invariants (I8–I11):
//! - I8: Cross-account `(account_id, order_id)` composite key isolation in `OrderStore`.
//! - I9: Terminal state irreversibility, `Unresolved` non-regression & duplicate-order guard.
//! - I10: Circuit breaker blocks new opens when tripped, but NEVER blocks `reduce_only` orders.
//! - I11: Cancel errors / unknown outcomes never silently mark orders `Canceled` (escalated to `Unresolved`).

use async_trait::async_trait;
use deun_core::error::{VenueError, VenueResult};
use deun_core::market::Instrument;
use deun_core::order::{Order, OrderInfo, OrderStatus};
use deun_core::request::OrderRequest;
use deun_core::venue::PrivateVenue;
use deun_execution::{
    AccountManager, ExecutionEngine, ExecutionError, OrderStore, ReconcileEngine,
};
use deun_market_data::MarketCatalog;
use proptest::prelude::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::broadcast;

const ALL_STATUSES: [OrderStatus; 10] = [
    OrderStatus::Pending,
    OrderStatus::Submitted,
    OrderStatus::Open,
    OrderStatus::PartiallyFilled,
    OrderStatus::Filled,
    OrderStatus::Rejected,
    OrderStatus::Canceled,
    OrderStatus::Expired,
    OrderStatus::Failed,
    OrderStatus::Unresolved,
];

fn any_status() -> impl Strategy<Value = OrderStatus> {
    (0usize..ALL_STATUSES.len()).prop_map(|i| ALL_STATUSES[i])
}

fn make_order(account_id: &str, cloid: &str, oid: &str, status: OrderStatus) -> OrderInfo {
    OrderInfo {
        order_id: oid.to_string(),
        client_order_id: cloid.to_string(),
        exchange_id: "hyperliquid".to_string(),
        account_id: account_id.to_string(),
        symbol: "BTC".to_string(),
        side: "buy".to_string(),
        order_type: "limit".to_string(),
        status,
        price: Some(50_000.0),
        quantity: 1.0,
        filled_quantity: 0.0,
        remaining_quantity: 1.0,
        average_fill_price: None,
        trigger_px: None,
        tpsl: None,
        error: None,
        origin: "manual".to_string(),
        created_at: 1_000,
        updated_at: 1_000,
    }
}

struct MockVenue {
    fail_place: AtomicBool,
    fail_cancel: AtomicBool,
}

impl MockVenue {
    fn new(fail_place: bool, fail_cancel: bool) -> Arc<Self> {
        Arc::new(Self {
            fail_place: AtomicBool::new(fail_place),
            fail_cancel: AtomicBool::new(fail_cancel),
        })
    }
}

#[async_trait]
impl PrivateVenue for MockVenue {
    fn id(&self) -> &str {
        "hyperliquid"
    }

    fn name(&self) -> &str {
        "Hyperliquid"
    }

    async fn connect(&self) -> VenueResult<()> {
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        Ok(())
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        Ok(vec![])
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        if self.fail_place.load(Ordering::SeqCst) {
            return Err(VenueError::rejected("simulated pre-send rejection"));
        }
        let cloid = req.client_order_id.unwrap_or_else(|| "cloid".to_string());
        Ok(Order {
            order_id: format!("oid-{cloid}"),
            client_order_id: cloid,
            exchange_id: "hyperliquid".into(),
            account_id: req.account_id,
            symbol: req.symbol,
            side: req.side,
            order_type: req.order_type,
            quantity: req.quantity,
            price: req.price,
            status: OrderStatus::Filled,
            ts: 1_000,
            trigger_px: None,
            tpsl: None,
            filled_quantity: req.quantity,
            average_fill_price: req.price,
        })
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        _order_id: &str,
        _symbol: &str,
    ) -> VenueResult<()> {
        if self.fail_cancel.load(Ordering::SeqCst) {
            return Err(VenueError::UnknownOutcome("simulated cancel timeout".into()));
        }
        Ok(())
    }

    async fn query_order_by_cloid(
        &self,
        _account_id: &str,
        _cloid: &str,
    ) -> VenueResult<OrderInfo> {
        Err(VenueError::UnknownOutcome(
            "query unavailable during timeout".into(),
        ))
    }
}

fn seed_btc_catalog() -> Arc<MarketCatalog> {
    let catalog = Arc::new(MarketCatalog::new());
    catalog.seed_instruments(vec![Instrument {
        exchange_id: "hyperliquid".into(),
        symbol: "BTC".into(),
        tick_size: Some(0.1),
        step_size: Some(0.001),
        min_notional: Some(5.0),
        max_leverage: Some(50.0),
        funding_interval_h: Some(1.0),
        settlement_currency: "USD".into(),
        market_id: None,
        status: "active".into(),
        updated_at: 1_000,
    }]);
    catalog
}

async fn setup_engine(
    account_id: &str,
    venue: Arc<MockVenue>,
    threshold: u32,
) -> ExecutionEngine {
    let (tx, _rx) = broadcast::channel(64);
    let orders = Arc::new(OrderStore::new());
    let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), tx.clone()));
    accounts
        .register_venue(account_id.to_string(), "hyperliquid".to_string(), venue, false)
        .await
        .unwrap();
    let catalog = seed_btc_catalog();
    let reconcile = Arc::new(ReconcileEngine::new(
        Arc::clone(&accounts),
        Arc::clone(&orders),
        tx.clone(),
    ));
    ExecutionEngine::with_circuit_breaker_threshold(
        accounts, orders, catalog, reconcile, tx, threshold,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// I8: Two distinct accounts reusing the exact same venue `order_id` NEVER collide or overwrite
    /// each other in `OrderStore`.
    #[test]
    fn prop_i8_order_store_oid_isolated_by_account(
        shared_oid in "[a-zA-Z0-9]{4,16}",
        qty_a in 0.1f64..=100.0f64,
        qty_b in 0.1f64..=100.0f64,
    ) {
        let store = OrderStore::new();
        let mut ord_a = make_order("acc-A", "cloid-A", "", OrderStatus::Pending);
        ord_a.quantity = qty_a;
        ord_a.remaining_quantity = qty_a;
        let mut ord_b = make_order("acc-B", "cloid-B", "", OrderStatus::Pending);
        ord_b.quantity = qty_b;
        ord_b.remaining_quantity = qty_b;

        store.insert_pending(ord_a).unwrap();
        store.insert_pending(ord_b).unwrap();

        store.transition("cloid-A", OrderStatus::Submitted, None, 1_500).unwrap();
        store.transition("cloid-B", OrderStatus::Submitted, None, 1_500).unwrap();
        let wire_a = Order {
            order_id: shared_oid.clone(),
            client_order_id: "cloid-A".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-A".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: qty_a,
            price: Some(50_000.0),
            status: OrderStatus::Open,
            ts: 2_000,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.0,
            average_fill_price: None,
        };
        let wire_b = Order {
            order_id: shared_oid.clone(),
            client_order_id: "cloid-B".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-B".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: qty_b,
            price: Some(50_000.0),
            status: OrderStatus::Open,
            ts: 2_000,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.0,
            average_fill_price: None,
        };
        store.upsert_from_venue_order(&wire_a);
        store.upsert_from_venue_order(&wire_b);

        let got_a = store.get_by_oid("acc-A", &shared_oid).expect("acc-A must resolve");
        let got_b = store.get_by_oid("acc-B", &shared_oid).expect("acc-B must resolve");

        prop_assert_eq!(got_a.account_id, "acc-A");
        prop_assert_eq!(got_a.client_order_id, "cloid-A");
        prop_assert_eq!(got_b.account_id, "acc-B");
        prop_assert_eq!(got_b.client_order_id, "cloid-B");
    }

    /// I9: Under arbitrary sequences of status transitions, once an order reaches a terminal state
    /// it NEVER leaves that state, and `Unresolved` is tracked by `has_unresolved_for`.
    #[test]
    fn prop_i9_order_store_terminal_irreversible(
        seq in prop::collection::vec(any_status(), 1..=16),
    ) {
        let store = OrderStore::new();
        store
            .insert_pending(make_order("acc-1", "cloid-seq", "", OrderStatus::Pending))
            .unwrap();

        let mut locked_terminal: Option<OrderStatus> = None;
        for (i, next_status) in seq.into_iter().enumerate() {
            let ts = 2_000 + i as i64;
            let _ = store.transition("cloid-seq", next_status, Some("oid-seq".to_string()), ts);
            let cur = store.get_by_cloid("cloid-seq").unwrap().status;

            if let Some(term) = locked_terminal {
                prop_assert_eq!(cur, term, "terminal state {:?} mutated to {:?}", term, cur);
            } else if cur.is_terminal() {
                locked_terminal = Some(cur);
            }

            if cur == OrderStatus::Unresolved {
                prop_assert!(store.has_unresolved_for("acc-1", "BTC"));
            }
        }
    }

    /// I10: Once the circuit breaker trips after `threshold` consecutive failures, normal opens
    /// are rejected with `CircuitBreakerOpen`, whereas `reduce_only: true` orders STILL execute.
    #[test]
    fn prop_i10_circuit_breaker_never_blocks_reduce_only(
        threshold in 1u32..=5u32,
        reduce_qty in 0.01f64..=5.0f64,
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let venue = MockVenue::new(true, false);
            let engine = setup_engine("acc-cb", venue.clone(), threshold).await;

            for i in 0..threshold {
                let req = OrderRequest {
                    account_id: "acc-cb".into(),
                    exchange_id: "hyperliquid".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    order_type: "ioc".into(),
                    quantity: 0.1,
                    price: Some(50_000.0),
                    reduce_only: false,
                    client_order_id: Some(format!("trip-{i}")),
                    is_market: Some(false),
                    trigger_px: None,
                    tpsl: None,
                    trigger_is_market: Some(false),
                };
                let _ = engine.place_order(req, "manual").await;
            }
            assert!(engine.circuit_breaker_status().tripped);

            venue.fail_place.store(false, Ordering::SeqCst);

            let open_req = OrderRequest {
                account_id: "acc-cb".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                order_type: "ioc".into(),
                quantity: 0.1,
                price: Some(50_000.0),
                reduce_only: false,
                client_order_id: Some("blocked-open".into()),
                is_market: Some(false),
                trigger_px: None,
                tpsl: None,
                trigger_is_market: Some(false),
            };
            assert!(matches!(
                engine.place_order(open_req, "manual").await,
                Err(ExecutionError::CircuitBreakerOpen { .. })
            ));

            let close_req = OrderRequest {
                account_id: "acc-cb".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                side: "sell".into(),
                order_type: "ioc".into(),
                quantity: reduce_qty,
                price: Some(50_000.0),
                reduce_only: true,
                client_order_id: Some("rescue-close".into()),
                is_market: Some(false),
                trigger_px: None,
                tpsl: None,
                trigger_is_market: Some(false),
            };
            let res = engine.place_order(close_req, "rescue").await;
            assert!(res.is_ok(), "reduce_only must bypass tripped breaker: {:?}", res);
        });
    }
}

/// I11: When cancel returns an unknown outcome and post-cancel query cannot confirm cancellation,
/// the order MUST NOT silently become `Canceled` — it escalates to `Unresolved`.
#[tokio::test]
async fn prop_i11_cancel_unknown_outcome_escalates_to_unresolved() {
    let venue = MockVenue::new(false, true);
    let engine = setup_engine("acc-cancel", venue, 5).await;

    let open = make_order("acc-cancel", "cloid-open", "oid-open", OrderStatus::Pending);
    engine.orders().insert_pending(open).unwrap();
    engine
        .orders()
        .transition("cloid-open", OrderStatus::Submitted, None, 1_500)
        .unwrap();
    engine
        .orders()
        .transition(
            "cloid-open",
            OrderStatus::Open,
            Some("oid-open".to_string()),
            2_000,
        )
        .unwrap();

    let res = engine.cancel_order("acc-cancel", "cloid-open", "BTC").await;
    let final_status = engine.orders().get_by_cloid("cloid-open").unwrap().status;
    assert_ne!(
        final_status,
        OrderStatus::Canceled,
        "unknown cancel outcome must never silently succeed as Canceled (res={res:?})"
    );
    assert_eq!(final_status, OrderStatus::Unresolved);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// I9: Repeated fills with duplicate `trade_id` are strictly deduplicated, cumulative
    /// `filled_quantity` is monotonically non-decreasing, and `history_orders` respects limits.
    #[test]
    fn prop_i9_fill_dedup_monotonic_and_history_cap(
        fill_qtys in prop::collection::vec(0.01f64..=0.2f64, 1..=8),
        extra_terminal in 1usize..=20usize,
    ) {
        use deun_core::order::TradeInfo;

        let store = OrderStore::new();
        let mut ord = make_order("acc-fill", "cloid-fill", "", OrderStatus::Pending);
        ord.quantity = 10.0;
        ord.remaining_quantity = 10.0;
        store.insert_pending(ord).unwrap();
        store.transition("cloid-fill", OrderStatus::Submitted, None, 1_100).unwrap();
        store.transition("cloid-fill", OrderStatus::Open, None, 1_200).unwrap();

        let mut prev_filled = 0.0f64;
        for (i, q) in fill_qtys.iter().enumerate() {
            let trade = TradeInfo {
                trade_id: format!("tr-{i}"),
                exchange_id: "hyperliquid".into(),
                order_id: "oid-fill".into(),
                client_order_id: "cloid-fill".into(),
                account_id: "acc-fill".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 50_000.0,
                quantity: *q,
                fee: Some(0.01),
                fee_currency: Some("USD".into()),
                timestamp: 2_000 + i as i64,
            };
            // First application must be accepted.
            let first = store.apply_trade_fill(trade.clone());
            prop_assert!(first.is_some());
            // Duplicate trade_id must be ignored.
            let dup = store.apply_trade_fill(trade);
            prop_assert!(dup.is_none());

            let cur_filled = store.get_by_cloid("cloid-fill").unwrap().filled_quantity;
            prop_assert!(cur_filled + 1e-9 >= prev_filled);
            prev_filled = cur_filled;
        }

        // Archive multiple terminal orders and verify limit parameter is honored.
        for i in 0..extra_terminal {
            let cid = format!("cloid-hist-{i}");
            store.insert_pending(make_order("acc-fill", &cid, "", OrderStatus::Pending)).unwrap();
            store.transition(&cid, OrderStatus::Rejected, Some("test".into()), 3_000 + i as i64).unwrap();
        }
        let limited = store.history_orders(Some("acc-fill"), 5);
        prop_assert!(limited.len() <= 5);
    }
}
