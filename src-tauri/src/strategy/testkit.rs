//! Shared test doubles and environment builders for `strategy` unit tests.
//! Compiled only under `#[cfg(test)]`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use super::{LegRef, SaveStrategyInput, SpreadParams, StrategyInstance};
use crate::bus::EventBus;
use crate::core::error::{VenueError, VenueResult};
use crate::core::market::Instrument;
use crate::core::types::{
    AccountLive, LivePosition, Order, OrderBook, OrderInfo, OrderRequest, OrderStatus, PriceLevel,
};
use crate::data_engine::realtime::RealtimeEngine;
use crate::data_engine::DataEngine;
use crate::execution::ExecDeps;
use crate::market::catalog::MarketCatalog;
use crate::market::sync::SyncManager;
use crate::store::orders::OrderStore;
use crate::venues::ExchangeAdapter;

/// One configurable fake adapter shared by the strategy tests:
/// it records placements / cancels, answers open-orders and
/// cloid queries from what was placed, and can be told to fail a
/// leg, report a wrong coin, or fill a fraction of each order.
/// No network, no real exchange.
pub struct FakeStrategyAdapter {
    pub id: String,
    pub placed: Mutex<Vec<OrderRequest>>,
    pub cancels: Mutex<Vec<(String, String)>>,
    pub fail_accounts: Mutex<HashSet<String>>,
    pub wrong_coin_accounts: Mutex<HashSet<String>>,
    /// account_id -> fraction of the placed quantity that fills
    /// (0 = resting Open, 1 = fully Filled, between = partial).
    pub fill_fraction: Mutex<HashMap<String, f64>>,
    /// When true, an IOC order with fill_fraction == 0 returns Canceled
    /// (matching real exchange IOC miss behavior) instead of resting Open.
    pub ioc_miss_canceled: std::sync::atomic::AtomicBool,
    /// Next exchange order id. D10: the execution ledger dedups
    /// fills by oid, so a double that hands every order the same
    /// oid would make a close look like a replay of the entry.
    /// Real oids are unique per order; the fake is too.
    next_oid: Mutex<u64>,
    pub rest_positions: Mutex<Option<Result<Vec<LivePosition>, String>>>,
    /// Optional simulated exchange min-notional rejection threshold (USD).
    pub min_notional_usd: Mutex<Option<f64>>,
    /// Counter of authoritative `fetch_positions_rest` invocations (for zero-REST assertions).
    pub rest_position_calls: std::sync::atomic::AtomicUsize,
    /// Optional override status returned after `cancel_order` (simulates non-terminal
    /// cancel responses such as `Open` / `PartiallyFilled` / `Unresolved`).
    pub cancel_status_override: Mutex<Option<OrderStatus>>,
    /// Test-only counters for empirical I/O assertions.
    pub open_order_calls: std::sync::atomic::AtomicUsize,
    pub query_cloid_calls: std::sync::atomic::AtomicUsize,
    /// When true, `query_order_by_cloid` returns `unknownOid` for 0-fill IOC orders
    /// (reproducing Hyperliquid/Lighter behavior on canceled zero-fill IOCs).
    pub unknown_oid_on_zero_fill_query: std::sync::atomic::AtomicBool,
}

impl FakeStrategyAdapter {
    pub fn new(id: &str) -> Self {
        Self {
            id: id.to_string(),
            placed: Mutex::new(Vec::new()),
            cancels: Mutex::new(Vec::new()),
            fail_accounts: Mutex::new(HashSet::new()),
            wrong_coin_accounts: Mutex::new(HashSet::new()),
            fill_fraction: Mutex::new(HashMap::new()),
            ioc_miss_canceled: std::sync::atomic::AtomicBool::new(false),
            next_oid: Mutex::new(1001),
            rest_positions: Mutex::new(None),
            min_notional_usd: Mutex::new(None),
            rest_position_calls: std::sync::atomic::AtomicUsize::new(0),
            cancel_status_override: Mutex::new(None),
            open_order_calls: std::sync::atomic::AtomicUsize::new(0),
            query_cloid_calls: std::sync::atomic::AtomicUsize::new(0),
            unknown_oid_on_zero_fill_query: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn fraction(&self, account_id: &str) -> f64 {
        self.fill_fraction
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(account_id)
            .copied()
            .unwrap_or(0.0)
    }

    fn placed_req(&self, cloid: &str) -> Option<OrderRequest> {
        self.placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .find(|r| r.client_order_id.as_deref() == Some(cloid))
            .cloned()
    }
}

#[async_trait]
impl ExchangeAdapter for FakeStrategyAdapter {
    fn id(&self) -> &str {
        &self.id
    }
    fn name(&self) -> &str {
        "Fake Strategy Venue"
    }
    async fn connect(&self) -> VenueResult<()> {
        Ok(())
    }
    async fn disconnect(&self) -> VenueResult<()> {
        Ok(())
    }
    async fn get_open_orders(&self, account_id: &str) -> VenueResult<Vec<Order>> {
        self.open_order_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let wrong = self
            .wrong_coin_accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(account_id);
        Ok(self
            .placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|r| {
                if r.account_id != account_id {
                    return false;
                }
                // Canceled zero-fill IOC orders do not rest in open_orders on real venues.
                if r.order_type.eq_ignore_ascii_case("ioc")
                    && self
                        .ioc_miss_canceled
                        .load(std::sync::atomic::Ordering::Relaxed)
                    && self.fraction(&r.account_id) == 0.0
                {
                    return false;
                }
                true
            })
            .map(|r| Order {
                order_id: "1001".to_string(),
                client_order_id: r.client_order_id.clone().unwrap_or_default(),
                exchange_id: r.exchange_id.clone(),
                account_id: r.account_id.clone(),
                symbol: if wrong {
                    "ETH".to_string()
                } else {
                    r.symbol.clone()
                },
                side: r.side.clone(),
                order_type: r.order_type.clone(),
                quantity: r.quantity,
                price: r.price,
                status: OrderStatus::Open,
                ts: 0,
                trigger_px: r.trigger_px,
                tpsl: r.tpsl.clone(),
                filled_quantity: 0.0,
                average_fill_price: None,
                reduce_only: false,
                is_position_tpsl: false,
            })
            .collect())
    }
    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        // Record the attempt before the outcome: tests assert
        // that a rejected leg was still attempted.
        self.placed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(req.clone());
        if self
            .fail_accounts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&req.account_id)
        {
            return Err(VenueError::rejected("模拟拒单".to_string()));
        }
        if let Some(min_usd) = *self.min_notional_usd.lock().unwrap_or_else(|e| e.into_inner()) {
            let notional = req.quantity * req.price.unwrap_or(0.0);
            if notional < min_usd {
                return Err(VenueError::rejected(format!(
                    "Order must have minimum value of ${min_usd}"
                )));
            }
        }
        let fraction = self.fraction(&req.account_id);
        // A fill is reported by the return itself (D10): the
        // Filled order carries the filled size in quantity, so
        // the engine applies it without a query. A resting order
        // stays Open. A trigger order always rests on placement
        // — it never fills at once, whatever the fraction says
        // (filling one would also corrupt the live position
        // snapshot via the reconcile path).
        let has_cancel_override = self
            .cancel_status_override
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        let status = if req.trigger_px.is_some() {
            OrderStatus::Open
        } else if has_cancel_override && fraction > 0.0 && fraction < 1.0 {
            OrderStatus::PartiallyFilled
        } else if fraction > 0.0 {
            OrderStatus::Filled
        } else if req.order_type.eq_ignore_ascii_case("ioc")
            && self
                .ioc_miss_canceled
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            OrderStatus::Canceled
        } else {
            OrderStatus::Open
        };
        // D10: a Filled return carries the FILL in quantity
        // (filled size, not the request) — a partial fill
        // reports only what filled. A resting order keeps the
        // requested qty.
        let quantity = if status == OrderStatus::Filled {
            req.quantity * fraction
        } else {
            req.quantity
        };
        let oid = {
            let mut n = self.next_oid.lock().unwrap_or_else(|e| e.into_inner());
            let oid = *n;
            *n += 1;
            oid
        };
        Ok(Order {
            order_id: oid.to_string(),
            client_order_id: req.client_order_id.clone().unwrap_or_default(),
            exchange_id: req.exchange_id.clone(),
            account_id: req.account_id.clone(),
            symbol: req.symbol.clone(),
            side: req.side.clone(),
            order_type: req.order_type.clone(),
            quantity,
            price: req.price,
            status,
            ts: 0,
            trigger_px: req.trigger_px,
            tpsl: req.tpsl.clone(),
            filled_quantity: if status == OrderStatus::Filled {
                quantity
            } else if status == OrderStatus::PartiallyFilled {
                req.quantity * fraction
            } else {
                0.0
            },
            average_fill_price: if matches!(status, OrderStatus::Filled | OrderStatus::PartiallyFilled) {
                req.price
            } else {
                None
            },
            reduce_only: false,
            is_position_tpsl: false,
        })
    }
    async fn cancel_order(
        &self,
        account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        self.cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((order_id.to_string(), symbol.to_string()));
        let _ = account_id;
        Ok(())
    }
    async fn query_order_by_cloid(
        &self,
        account_id: &str,
        cloid: &str,
    ) -> VenueResult<OrderInfo> {
        self.query_cloid_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Some(req) = self.placed_req(cloid) else {
            let was_canceled = self
                .cancels
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .find(|(id, _)| id == cloid)
                .cloned();
            if let Some((_, sym)) = was_canceled {
                return Ok(OrderInfo {
                    order_id: cloid.to_string(),
                    client_order_id: cloid.to_string(),
                    exchange_id: self.id.to_string(),
                    account_id: account_id.to_string(),
                    symbol: sym,
                    side: "buy".to_string(),
                    order_type: "limit".to_string(),
                    status: OrderStatus::Canceled,
                    price: None,
                    quantity: 0.0,
                    filled_quantity: 0.0,
                    remaining_quantity: 0.0,
                    average_fill_price: None,
                    error: None,
                    origin: "manual".to_string(),
                    created_at: 0,
                    updated_at: crate::core::util::now_ms(),
                    trigger_px: None,
                    tpsl: None,
                    reduce_only: false,
                    is_position_tpsl: false,
                });
            }
            return Err(VenueError::rejected(
                crate::core::error::UNKNOWN_OID.to_string(),
            ));
        };
        let fraction = self.fraction(account_id);
        if fraction == 0.0
            && req.order_type.eq_ignore_ascii_case("ioc")
            && self
                .unknown_oid_on_zero_fill_query
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(VenueError::rejected(
                crate::core::error::UNKNOWN_OID.to_string(),
            ));
        }
        let filled = if req.trigger_px.is_some() {
            0.0
        } else {
            req.quantity * fraction
        };
        let was_canceled = self
            .cancels
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|(id, _)| id == cloid || id.parse::<u64>().is_ok());
        let cancel_override = *self
            .cancel_status_override
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let status = if req.trigger_px.is_some() {
            if was_canceled {
                OrderStatus::Canceled
            } else {
                OrderStatus::Open
            }
        } else if fraction >= 1.0 {
            OrderStatus::Filled
        } else if was_canceled {
            cancel_override.unwrap_or(OrderStatus::Canceled)
        } else if fraction > 0.0 {
            OrderStatus::PartiallyFilled
        } else {
            OrderStatus::Open
        };
        Ok(OrderInfo {
            order_id: "1001".to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: req.exchange_id.clone(),
            account_id: req.account_id.clone(),
            symbol: req.symbol.clone(),
            side: req.side.clone(),
            order_type: req.order_type.clone(),
            status,
            price: req.price,
            quantity: req.quantity,
            filled_quantity: filled,
            remaining_quantity: req.quantity - filled,
            average_fill_price: req.price,
            error: None,
            trigger_px: req.trigger_px,
            tpsl: req.tpsl.clone(),
            origin: "manual".to_string(),
            created_at: 0,
            updated_at: crate::core::util::now_ms(),
            reduce_only: false,
            is_position_tpsl: false,
        })
    }
    async fn query_order_by_oid(&self, _account_id: &str, _oid: u64) -> VenueResult<OrderInfo> {
        Err(VenueError::rejected(
            crate::core::error::UNKNOWN_OID.to_string(),
        ))
    }
    async fn fetch_positions_rest(&self) -> Result<Option<Vec<LivePosition>>, String> {
        self.rest_position_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        match self.rest_positions.lock().unwrap_or_else(|e| e.into_inner()).clone() {
            Some(Ok(pos)) => Ok(Some(pos)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        }
    }

}

/// RAII temporary directory guard that automatically removes its SQLite WAL
/// directory when dropped (prevents ~240 leaked temp dirs per `cargo test`).
pub struct TempDirGuard(PathBuf);

impl std::ops::Deref for TempDirGuard {
    type Target = std::path::Path;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<std::path::Path> for TempDirGuard {
    fn as_ref(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A temp SQLite db for the strategy store tests; its temp directory is
/// automatically cleaned up when the returned [`TempDirGuard`] drops.
pub fn temp_db() -> (Arc<DataEngine>, TempDirGuard) {
    let root = std::env::temp_dir().join(format!("deun-strategy-test-{}", uuid::Uuid::new_v4()));
    let data = root.join("data");
    let paths = crate::portable::PortablePaths {
        root: root.clone(),
        data_dir: data.clone(),
        db_path: data.join("deun.db"),
        log_dir: data.join("logs"),
        vault_key_path: data.join("vault.key"),
        vault_enc_path: data.join("vault.enc"),
    };
    let db = Arc::new(DataEngine::open(paths).expect("open temp db"));
    (db, TempDirGuard(root))
}

pub fn account_row(id: &str, exchange_id: &str) -> crate::store::accounts::AccountRow {
    crate::store::accounts::AccountRow {
        id: id.to_string(),
        label: id.to_string(),
        exchange_id: exchange_id.to_string(),
        masked_identifier: "0x…".to_string(),
        created_at: 0,
        updated_at: 0,
        status: "connected".to_string(),
        credential_configured: true,
        maker_fee_pct: 0.0,
        taker_fee_pct: 0.0,
    }
}

pub fn params() -> SpreadParams {
    SpreadParams {
        midline_bps: 0.0,
        upper_bps: 10.0,
        lower_bps: 10.0,
        persist_sec: 0.0,
        take_fraction: 1.0,
        fee_bps_a: 0.0,
        fee_bps_b: 0.0,

        margin_per_leg_usd: 5000.0,
        leverage_a: 1.0,
        leverage_b: 1.0,
        order_slice_frac: 1.0,

        max_consecutive_failures: 3,
        inventory_scale_bps: 10.0,
        inventory_floor_frac: 0.0,
        leg_slippage_bps: 2.0,
        hedge_slippage_bps: 20.0,
        cooldown_sec: 0.0,
        max_price_diff_bps: crate::market::catalog::MarketCatalog::DEFAULT_MAX_PRICE_DIFF_BPS,
        auto_pool_size: 20,
        auto_min_upper_bps: super::spread::premium::AUTO_MIN_UPPER_BPS,
        auto_min_lower_bps: super::spread::premium::AUTO_MIN_LOWER_BPS,
        close_only: false,
        midline_unready: false,
    }
}

pub fn input() -> SaveStrategyInput {
    SaveStrategyInput {
        id: None,
            pair_id: None,
        kind: "spread".to_string(),
        mode: "manual".to_string(),
        leg_a: LegRef {
            account_id: "acc-a".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
        },
        leg_b: LegRef {
            account_id: "acc-b".to_string(),
            exchange_id: "entropy".to_string(),
            symbol: "io:BTC".to_string(),
        },
        params: params(),
        enabled: true,
        record_only: false,
    }
}

/// Build a connected, fresh `AccountLive` snapshot for unit tests.
pub fn live_account(
    account_id: &str,
    exchange_id: &str,
    positions: Vec<LivePosition>,
    ts: i64,
) -> AccountLive {
    AccountLive {
        account_id: account_id.to_string(),
        adapter_id: exchange_id.to_string(),
        wallet_key: None,
        status: "connected".to_string(),
        latency_ms: Some(20),
        equity_usd: 10_000.0,
        available_usd: Some(10_000.0),
        pnl_usd: Some(0.0),
        currency: "USDC".to_string(),
        positions,
        source: "ws".to_string(),
        degraded: false,
        error: None,
        ts,
    }
}

/// Build a simple `OrderBook` from `(price, size)` slices.
pub fn order_book(
    exchange_id: &str,
    symbol: &str,
    bids: &[(f64, f64)],
    asks: &[(f64, f64)],
    ts: i64,
) -> OrderBook {
    OrderBook {
        adapter_id: exchange_id.to_string(),
        symbol: symbol.to_string(),
        bids: bids.iter().map(|&(p, q)| PriceLevel(p, q)).collect(),
        asks: asks.iter().map(|&(p, q)| PriceLevel(p, q)).collect(),
        ts,
    }
}

/// Seed one standard test instrument (`tick=1.0`, `step=0.001`, `min=10.0`, `max_lev=40.0`).
pub fn seed_instrument(db: &DataEngine, exchange: &str, symbol: &str, now: i64) {
    db.replace_instruments(
        exchange,
        &[Instrument {
            exchange_id: exchange.to_string(),
            symbol: symbol.to_string(),
            tick_size: Some(1.0),
            step_size: Some(0.001),
            min_notional: Some(10.0),
            max_leverage: Some(40.0),
            funding_interval_h: Some(1.0),
            settlement_currency: "USDC".to_string(),
            market_id: None,
            status: "trading".to_string(),
            updated_at: now,
            maintenance_margin_fraction: None,
        }],
    )
    .expect("seed catalog");
}

/// Ready-to-use two-leg (`hyperliquid/BTC` + `entropy/io:BTC`) strategy test environment.
pub struct PairTestEnv {
    pub db: Arc<DataEngine>,
    pub _dir: TempDirGuard,
    pub exec: ExecDeps,
    pub instance: StrategyInstance,
    pub fake_a: Arc<FakeStrategyAdapter>,
    pub fake_b: Arc<FakeStrategyAdapter>,
}

/// Build a full two-leg test environment with temp DB, fake adapters, seeded
/// instruments, connected flat live snapshots, and default `(90000, 90010)` books.
pub fn pair_env(now: i64, save_input: SaveStrategyInput) -> PairTestEnv {
    let (db, _dir) = temp_db();
    let sync = Arc::new(SyncManager::new());
    let fake_a = Arc::new(FakeStrategyAdapter::new("hyperliquid"));
    let fake_b = Arc::new(FakeStrategyAdapter::new("entropy"));
    for (id, ex, sym, fake) in [
        ("acc-a", "hyperliquid", "BTC", fake_a.clone()),
        ("acc-b", "entropy", "io:BTC", fake_b.clone()),
    ] {
        db.insert_account(&account_row(id, ex))
            .expect("insert account");
        sync.insert(id.to_string(), fake);
        seed_instrument(&db, ex, sym, now);
    }
    let saved = super::save_strategy(&db, &sync, save_input).expect("save instance");
    let bus = EventBus::new(16);
    let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
    let streams = Arc::new(RealtimeEngine::new(bus.clone(), catalog.clone(), None));
    {
        let map = sync.live_map();
        let mut m = map.write().unwrap();
        m.insert(
            "acc-a".to_string(),
            live_account("acc-a", "hyperliquid", vec![], now),
        );
        m.insert(
            "acc-b".to_string(),
            live_account("acc-b", "entropy", vec![], now),
        );
    }
    for (ex, sym) in [("hyperliquid", "BTC"), ("entropy", "io:BTC")] {
        streams.inject_book(
            &(ex.to_string(), sym.to_string()),
            order_book(ex, sym, &[(90000.0, 1.0)], &[(90010.0, 1.0)], now),
        );
    }
    let exec = ExecDeps {
        orders: Arc::new(OrderStore::new()),
        sync,
        streams,
        catalog,
        bus,
    };
    PairTestEnv {
        db,
        _dir,
        exec,
        instance: saved.instance,
        fake_a,
        fake_b,
    }
}
