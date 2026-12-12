//! Generic strategy runtime and multi-instance lifecycle manager (`StrategyManager`).
//!
//! Fixes P0-1 & P0-6:
//! - **P0-1 (Zero startup panic)**: [`StrategyManager::hydrate_instances`] ONLY loads
//!   persisted strategy configs into memory and NEVER calls `tokio::spawn`. Call
//!   [`StrategyManager::start_enabled_strategies`] once the Tokio runtime is live.
//! - **P0-6 (Per-strategy round exclusive lock & cooperative shutdown)**: maintains a
//!   per-strategy `tokio::sync::Mutex<()>` (`strategy_round_lock` /
//!   `remove_strategy_round_lock`). Stopping, deleting, emergency-stopping, and
//!   one-click position closing signal cancellation via `AtomicBool` + `Notify` and
//!   wait for the active round lock to release (with a 3s cap on shutdown), NEVER
//!   calling `JoinHandle::abort()` on in-flight order or rescue tasks.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use deun_execution::{AccountManager, ExecutionEngine, OrderStore};
use deun_market_data::{MarketCatalog, RealtimeEngine};
use deun_venues::common::now_ms;
use tokio::sync::{Mutex as AsyncMutex, Notify, broadcast};
use tokio::task::JoinHandle;

use crate::guard::check_strategy_account_conflict;
use crate::rescue::{DEFAULT_RESCUE_GRACE_MS, RescueEngine};
use crate::round_tracker::RoundTracker;
use crate::spread::config::{
    SaveStrategyInput, SaveStrategyResult, StrategyInstance, StrategyRecord, StrategyView,
    prune_legacy_strategies, validate_spread_params,
};
use crate::spread::pool::AutoPool;
use crate::spread::rate_guard::{RateGuard, SpreadCooldownGuard};
use crate::spread::runner::{SpreadLoopCtx, run_spread_loop};
use crate::store::{PremiumStore, RoundStore};
use crate::{StrategyEvent, StrategyEventTx};

const DEFAULT_EVAL_INTERVAL_MS: u64 = 100;

/// Live runtime counters for one strategy instance.
#[derive(Clone, Debug, Default)]
pub struct StrategyRuntimeState {
    pub last_eval_ms: Option<i64>,
    pub last_error: Option<String>,
    pub status_phase: String,
    pub status_note: Option<String>,
    pub orders_placed: u64,
    pub consecutive_failures: u32,
}

pub(crate) struct StrategySlot {
    pub(crate) instance: StrategyInstance,
    pub(crate) runtime: StrategyRuntimeState,
    pub(crate) cancel_flag: Option<Arc<AtomicBool>>,
    pub(crate) cancel_notify: Option<Arc<Notify>>,
    pub(crate) task: Option<JoinHandle<()>>,
}

/// Manages all strategy instances, their cooperative background tasks, per-strategy
/// round locks, and shared engines.
pub struct StrategyManager {
    slots: Arc<RwLock<HashMap<String, StrategySlot>>>,
    round_locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
    execution: Arc<ExecutionEngine>,
    accounts: Arc<AccountManager>,
    orders: Arc<OrderStore>,
    catalog: Arc<MarketCatalog>,
    realtime: Arc<RealtimeEngine>,
    auto_pool: Arc<AutoPool>,
    rescue: Arc<RescueEngine>,
    rounds: Arc<RoundTracker>,
    rate_guard: Arc<RateGuard>,
    cooldown_guard: Arc<SpreadCooldownGuard>,
    events_tx: StrategyEventTx,
    id_seq: AtomicU64,
    eval_interval_ms: u64,
    rescue_grace_ms: i64,
}

/// Preserve `active_symbol` across a strategy edit ONLY when both previous and next
/// configs are `"auto"` mode and neither leg's `(account_id, exchange_id)` changed.
pub(crate) fn resolve_edited_active_symbol(
    prev: Option<&StrategyInstance>,
    next_mode: &str,
    next_leg_a: &deun_core::LegRef,
    next_leg_b: &deun_core::LegRef,
) -> Option<String> {
    let prev = prev?;
    if prev.mode == "auto"
        && next_mode == "auto"
        && prev.leg_a.account_id == next_leg_a.account_id
        && prev.leg_a.exchange_id == next_leg_a.exchange_id
        && prev.leg_b.account_id == next_leg_b.account_id
        && prev.leg_b.exchange_id == next_leg_b.exchange_id
    {
        prev.active_symbol.clone()
    } else {
        None
    }
}

impl StrategyManager {
    pub fn new(
        execution: Arc<ExecutionEngine>,
        catalog: Arc<MarketCatalog>,
        realtime: Arc<RealtimeEngine>,
        events_tx: StrategyEventTx,
    ) -> Self {
        let accounts = execution.accounts();
        let orders = execution.orders();
        let auto_pool = Arc::new(AutoPool::new(Arc::clone(&catalog), Arc::clone(&realtime)));
        let rescue = Arc::new(RescueEngine::new(Arc::clone(&execution)));
        Self {
            slots: Arc::new(RwLock::new(HashMap::new())),
            round_locks: Mutex::new(HashMap::new()),
            execution,
            accounts,
            orders,
            catalog,
            realtime,
            auto_pool,
            rescue,
            rounds: Arc::new(RoundTracker::new()),
            rate_guard: Arc::new(RateGuard::default()),
            cooldown_guard: Arc::new(SpreadCooldownGuard::new()),
            events_tx,
            id_seq: AtomicU64::new(1),
            eval_interval_ms: DEFAULT_EVAL_INTERVAL_MS,
            rescue_grace_ms: DEFAULT_RESCUE_GRACE_MS,
        }
    }

    pub fn with_eval_interval_ms(mut self, ms: u64) -> Self {
        self.eval_interval_ms = ms.max(10);
        self
    }

    pub fn with_rescue_grace_ms(mut self, ms: i64) -> Self {
        self.rescue_grace_ms = ms.max(0);
        self
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StrategyEvent> {
        self.events_tx.subscribe()
    }

    pub fn auto_pool(&self) -> Arc<AutoPool> {
        Arc::clone(&self.auto_pool)
    }

    pub fn rounds(&self) -> Arc<RoundTracker> {
        Arc::clone(&self.rounds)
    }

    pub fn cooldown_guard(&self) -> Arc<SpreadCooldownGuard> {
        Arc::clone(&self.cooldown_guard)
    }

    /// Inject an optional persistence backend for 24h 1-minute premium buckets.
    pub fn set_premium_store(&self, store: Arc<dyn PremiumStore>) {
        self.auto_pool.set_store(store);
    }

    /// Hydrate recent 24h minute buckets from the injected [`PremiumStore`].
    pub fn hydrate_premium_from_store(&self) -> usize {
        self.auto_pool.hydrate_from_store(now_ms())
    }

    /// Inject an optional persistence backend for in-flight `open_rounds`.
    pub fn set_round_store(&self, store: Arc<dyn RoundStore>) {
        self.rounds.set_store(store);
    }

    /// Hydrate persisted in-flight `open_rounds` from the injected [`RoundStore`].
    pub fn hydrate_open_rounds(&self) -> usize {
        self.rounds.hydrate_open_rounds()
    }

    /// Obtain (or lazily create) the per-strategy round exclusive lock (P0-6).
    pub fn strategy_round_lock(&self, strategy_id: &str) -> Arc<AsyncMutex<()>> {
        let mut g = self.round_locks.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            g.entry(strategy_id.to_string())
                .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
        )
    }

    /// Remove the per-strategy round lock entry when a strategy is deleted.
    pub fn remove_strategy_round_lock(&self, strategy_id: &str) {
        self.round_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(strategy_id);
    }

    /// Hydrate persisted strategies on startup, pruning any unsupported strategy types.
    ///
    /// **P0-1 invariant**: ONLY loads strategy configs into memory and NEVER calls
    /// `tokio::spawn`, so it is safe to call on a non-Tokio main thread during app init.
    /// Call [`StrategyManager::start_enabled_strategies`] once the async runtime is ready.
    pub fn hydrate_instances(&self, items: Vec<StrategyInstance>) -> usize {
        let (kept, pruned) = prune_legacy_strategies(items);
        let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
        for inst in kept {
            let enabled = inst.enabled;
            let id = inst.id.clone();
            g.insert(
                id,
                StrategySlot {
                    instance: inst,
                    runtime: StrategyRuntimeState {
                        status_phase: if enabled {
                            "starting".to_string()
                        } else {
                            "stopped".to_string()
                        },
                        ..StrategyRuntimeState::default()
                    },
                    cancel_flag: None,
                    cancel_notify: None,
                    task: None,
                },
            );
        }
        pruned
    }

    /// Start background loops for all currently enabled strategies that do not yet
    /// have an active task. Must be called inside a live Tokio runtime.
    pub fn start_enabled_strategies(&self) -> usize {
        let to_start: Vec<String> = {
            let g = self.slots.read().unwrap_or_else(|e| e.into_inner());
            g.iter()
                .filter(|(_, s)| s.instance.enabled && s.task.is_none())
                .map(|(id, _)| id.clone())
                .collect()
        };
        let mut started = 0usize;
        for id in to_start {
            self.spawn_task(&id);
            started += 1;
        }
        started
    }

    /// Export all strategy configurations for upper-layer persistence.
    pub fn export_instances(&self) -> Vec<StrategyInstance> {
        let g = self.slots.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<StrategyInstance> = g.values().map(|s| s.instance.clone()).collect();
        out.sort_by_key(|s| s.created_at);
        out
    }

    /// Create or update a `"spread"` strategy, enforcing validation and
    /// 1-account-1-strategy exclusivity.
    pub fn save_strategy(&self, input: SaveStrategyInput) -> Result<SaveStrategyResult, String> {
        if input.kind != "spread" {
            return Err(format!("不支持的策略类型：{}（仅支持 spread）", input.kind));
        }
        let mode = if input.mode.is_empty() {
            "manual".to_string()
        } else {
            input.mode.clone()
        };
        let mut params = input.params;
        if mode == "auto" {
            params.leverage_a = 0.0;
            params.leverage_b = 0.0;
        }
        validate_spread_params(&params, &mode)?;

        if mode == "manual"
            && (input.leg_a.symbol.trim().is_empty() || input.leg_b.symbol.trim().is_empty())
        {
            return Err("手动模式必须选择双腿标的".to_string());
        }

        let id = match input.id {
            Some(ref s) if !s.trim().is_empty() => s.trim().to_string(),
            _ => {
                let seq = self.id_seq.fetch_add(1, Ordering::Relaxed);
                format!("strat-{}-{seq}", now_ms())
            }
        };

        let existing = self.export_instances();
        let created_at = existing
            .iter()
            .find(|s| s.id == id)
            .map(|s| s.created_at)
            .unwrap_or_else(now_ms);
        let prev_inst = existing.iter().find(|s| s.id == id);
        let active_symbol =
            resolve_edited_active_symbol(prev_inst, &mode, &input.leg_a, &input.leg_b);

        let instance = StrategyInstance {
            id: id.clone(),
            kind: "spread".to_string(),
            mode,
            active_symbol,
            leg_a: input.leg_a,
            leg_b: input.leg_b,
            params,
            enabled: input.enabled,
            record_only: input.record_only,
            created_at,
        };

        check_strategy_account_conflict(&existing, &instance)?;

        // Signal any previous task for this id to exit cooperatively (never abort).
        self.signal_cancel_task(&id);

        let warning = if instance.enabled
            && (self.accounts.get_venue(&instance.leg_a.account_id).is_none()
                || self.accounts.get_venue(&instance.leg_b.account_id).is_none())
        {
            Some("策略已保存，但存在未连接的账户，连接后将自动开始评估".to_string())
        } else {
            None
        };

        {
            let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
            g.insert(
                id.clone(),
                StrategySlot {
                    instance: instance.clone(),
                    runtime: StrategyRuntimeState {
                        status_phase: if instance.enabled {
                            "watching".to_string()
                        } else {
                            "stopped".to_string()
                        },
                        ..StrategyRuntimeState::default()
                    },
                    cancel_flag: None,
                    cancel_notify: None,
                    task: None,
                },
            );
        }

        if instance.enabled {
            self.spawn_task(&id);
        }

        if let Some(view) = self.get_view(&id) {
            let _ = self
                .events_tx
                .send(StrategyEvent::ViewUpdated(Box::new(view)));
        }

        Ok(SaveStrategyResult { instance, warning })
    }

    /// Enable or disable an existing strategy cooperatively.
    pub fn set_enabled(&self, id: &str, enabled: bool) -> Result<StrategyView, String> {
        self.signal_cancel_task(id);
        {
            let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
            let slot = g
                .get_mut(id)
                .ok_or_else(|| format!("未找到策略：{id}"))?;
            slot.instance.enabled = enabled;
            slot.runtime.consecutive_failures = 0;
            slot.runtime.last_error = None;
            slot.runtime.status_phase = if enabled {
                "watching".to_string()
            } else {
                "stopped".to_string()
            };
            slot.runtime.status_note = None;
        }
        if enabled {
            self.spawn_task(id);
        }
        let view = self
            .get_view(id)
            .ok_or_else(|| format!("未找到策略：{id}"))?;
        let _ = self
            .events_tx
            .send(StrategyEvent::ViewUpdated(Box::new(view.clone())));
        Ok(view)
    }

    /// Cooperatively stop a single strategy and wait for its active round lock
    /// (and task exit) up to `timeout` (never calls `JoinHandle::abort()`).
    pub async fn stop_strategy_graceful(&self, id: &str, timeout: Duration) {
        let task_handle = self.signal_cancel_task_and_take_handle(id);
        {
            let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = g.get_mut(id) {
                slot.instance.enabled = false;
                slot.runtime.status_phase = "stopped".to_string();
                slot.runtime.status_note = Some("已安全停止".to_string());
            }
        }
        let round_lock = self.strategy_round_lock(id);
        let _ = tokio::time::timeout(timeout, async {
            let _guard = round_lock.lock().await;
            if let Some(h) = task_handle {
                let _ = h.await;
            }
        })
        .await;
    }

    /// Cooperatively stop all running strategies and wait for in-flight rounds to
    /// finish up to `timeout` (e.g. 3 seconds on app exit or emergency stop).
    /// NEVER cancels exchange orders or closes positions.
    pub async fn shutdown_all_graceful(&self, timeout: Duration) {
        let ids: Vec<String> = {
            let g = self.slots.read().unwrap_or_else(|e| e.into_inner());
            g.keys().cloned().collect()
        };
        let mut handles = Vec::new();
        for id in &ids {
            if let Some(h) = self.signal_cancel_task_and_take_handle(id) {
                handles.push((id.clone(), h));
            }
        }
        {
            let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
            for slot in g.values_mut() {
                slot.instance.enabled = false;
                slot.runtime.status_phase = "stopped".to_string();
            }
        }

        let locks: Vec<Arc<AsyncMutex<()>>> = ids
            .iter()
            .map(|id| self.strategy_round_lock(id))
            .collect();

        let _ = tokio::time::timeout(timeout, async move {
            for lock in locks {
                let _g = lock.lock().await;
            }
            for (_, h) in handles {
                let _ = h.await;
            }
        })
        .await;
    }

    /// Stop and remove a strategy cooperatively.
    pub fn delete_strategy(&self, id: &str) -> Result<(), String> {
        self.signal_cancel_task(id);
        let removed = {
            let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
            g.remove(id)
        };
        self.rounds.clear_active(id);
        self.remove_strategy_round_lock(id);
        removed
            .map(|_| ())
            .ok_or_else(|| format!("未找到策略：{id}"))
    }

    pub fn get_view(&self, id: &str) -> Option<StrategyView> {
        let g = self.slots.read().unwrap_or_else(|e| e.into_inner());
        g.get(id).map(slot_to_view)
    }

    pub fn list_views(&self) -> Vec<StrategyView> {
        let g = self.slots.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<StrategyView> = g.values().map(slot_to_view).collect();
        out.sort_by_key(|v| v.instance.created_at);
        out
    }

    pub fn list_records(&self, strategy_id: Option<&str>, limit: usize) -> Vec<StrategyRecord> {
        self.rounds.list_records(strategy_id, limit)
    }

    fn signal_cancel_task(&self, id: &str) {
        let _ = self.signal_cancel_task_and_take_handle(id);
    }

    fn signal_cancel_task_and_take_handle(&self, id: &str) -> Option<JoinHandle<()>> {
        let owner = format!("strategy:{id}");
        self.auto_pool.clear_pinned(&owner);
        let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = g.get_mut(id) {
            if let Some(flag) = slot.cancel_flag.take() {
                flag.store(true, Ordering::Release);
            }
            if let Some(notify) = slot.cancel_notify.take() {
                notify.notify_waiters();
            }
            return slot.task.take();
        }
        None
    }

    fn spawn_task(&self, id: &str) {
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let cancel_notify = Arc::new(Notify::new());
        let round_lock = self.strategy_round_lock(id);

        let ctx = SpreadLoopCtx {
            id: id.to_string(),
            slots: Arc::clone(&self.slots),
            execution: Arc::clone(&self.execution),
            accounts: Arc::clone(&self.accounts),
            orders: Arc::clone(&self.orders),
            catalog: Arc::clone(&self.catalog),
            realtime: Arc::clone(&self.realtime),
            auto_pool: Arc::clone(&self.auto_pool),
            rescue: Arc::clone(&self.rescue),
            rounds: Arc::clone(&self.rounds),
            rate_guard: Arc::clone(&self.rate_guard),
            cooldown_guard: Arc::clone(&self.cooldown_guard),
            round_lock,
            cancel_flag: Arc::clone(&cancel_flag),
            cancel_notify: Arc::clone(&cancel_notify),
            events_tx: self.events_tx.clone(),
            eval_interval_ms: self.eval_interval_ms,
            rescue_grace_ms: self.rescue_grace_ms,
        };
        let handle = tokio::spawn(async move {
            run_spread_loop(ctx).await;
        });

        let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = g.get_mut(id) {
            slot.cancel_flag = Some(cancel_flag);
            slot.cancel_notify = Some(cancel_notify);
            slot.task = Some(handle);
        } else {
            cancel_flag.store(true, Ordering::Release);
            cancel_notify.notify_waiters();
        }
    }
}

impl Drop for StrategyManager {
    fn drop(&mut self) {
        if let Ok(mut g) = self.slots.write() {
            for (_, slot) in g.drain() {
                if let Some(flag) = slot.cancel_flag {
                    flag.store(true, Ordering::Release);
                }
                if let Some(notify) = slot.cancel_notify {
                    notify.notify_waiters();
                }
            }
        }
    }
}

pub(crate) fn slot_to_view(slot: &StrategySlot) -> StrategyView {
    StrategyView {
        instance: slot.instance.clone(),
        last_eval_ms: slot.runtime.last_eval_ms,
        last_error: slot.runtime.last_error.clone(),
        status_phase: slot.runtime.status_phase.clone(),
        status_note: slot.runtime.status_note.clone(),
        orders_placed: slot.runtime.orders_placed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use deun_core::{
        Instrument, LegRef, LivePosition, Order, OrderBook, OrderInfo, OrderRequest, OrderStatus,
        PriceLevel, TradeInfo, VenueError, VenueResult,
    };
    use deun_core::PrivateVenue;
    use deun_execution::{ExecutionEvent, ReconcileEngine};
    use tokio::sync::broadcast;

    use crate::spread::config::SpreadParams;

    struct MockVenue {
        id: String,
        status: OrderStatus,
        filled_qty: f64,
        pos_qty: Mutex<f64>,
        orders: Mutex<Vec<OrderRequest>>,
    }

    impl MockVenue {
        fn new(id: &str, status: OrderStatus, filled_qty: f64) -> Self {
            Self {
                id: id.into(),
                status,
                filled_qty,
                pos_qty: Mutex::new(0.0),
                orders: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl PrivateVenue for MockVenue {
        fn id(&self) -> &str {
            &self.id
        }
        fn name(&self) -> &str {
            &self.id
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
            self.orders.lock().unwrap().push(req.clone());
            if req.reduce_only {
                *self.pos_qty.lock().unwrap() = 0.0;
                return Ok(Order {
                    order_id: "rescue-1".into(),
                    client_order_id: req.client_order_id.unwrap_or_default(),
                    exchange_id: req.exchange_id,
                    account_id: req.account_id,
                    symbol: req.symbol,
                    side: req.side,
                    order_type: req.order_type,
                    price: req.price,
                    quantity: req.quantity,
                    filled_quantity: req.quantity,
                    average_fill_price: req.price,
                    status: OrderStatus::Filled,
                    trigger_px: None,
                    tpsl: None,
                    ts: now_ms(),
                });
            }
            if self.filled_qty > 0.0 {
                let signed = if req.side == "buy" {
                    self.filled_qty
                } else {
                    -self.filled_qty
                };
                *self.pos_qty.lock().unwrap() += signed;
            }
            Ok(Order {
                order_id: "ord-1".into(),
                client_order_id: req.client_order_id.unwrap_or_default(),
                exchange_id: req.exchange_id,
                account_id: req.account_id,
                symbol: req.symbol,
                side: req.side,
                order_type: req.order_type,
                price: req.price,
                quantity: req.quantity,
                filled_quantity: self.filled_qty,
                average_fill_price: if self.filled_qty > 0.0 {
                    req.price
                } else {
                    None
                },
                status: self.status,
                trigger_px: None,
                tpsl: None,
                ts: now_ms(),
            })
        }
        async fn cancel_order(
            &self,
            _account_id: &str,
            _order_id: &str,
            _symbol: &str,
        ) -> VenueResult<()> {
            Ok(())
        }
        async fn query_order_by_cloid(
            &self,
            _account_id: &str,
            _cloid: &str,
        ) -> VenueResult<OrderInfo> {
            Err(VenueError::rejected("not found"))
        }
        async fn query_fills(
            &self,
            _account_id: &str,
            _cloid: &str,
        ) -> VenueResult<Vec<TradeInfo>> {
            Ok(vec![])
        }
        async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
            let q = *self.pos_qty.lock().unwrap();
            if q.abs() < 1e-12 {
                return Ok(Some(vec![]));
            }
            Ok(Some(vec![LivePosition {
                symbol: "BTC".into(),
                side: if q > 0.0 { "long" } else { "short" }.into(),
                qty: q.abs(),
                entry_price: 100.0,
                mark_price: 100.0,
                unrealized_pnl: 0.0,
            }]))
        }
    }

    fn make_enabled_instance(id: &str) -> StrategyInstance {
        StrategyInstance {
            id: id.into(),
            kind: "spread".into(),
            mode: "manual".into(),
            active_symbol: None,
            leg_a: LegRef {
                account_id: "acc-a".into(),
                exchange_id: "ex-a".into(),
                symbol: "BTC".into(),
            },
            leg_b: LegRef {
                account_id: "acc-b".into(),
                exchange_id: "ex-b".into(),
                symbol: "BTC".into(),
            },
            params: SpreadParams {
                midline_bps: 0.0,
                upper_bps: 10.0,
                lower_bps: 10.0,
                persist_sec: 0.0,
                cooldown_sec: 0.0,
                max_notional_usd: 500.0,
                margin_per_leg_usd: 100.0,
                leverage_a: 2.0,
                leverage_b: 2.0,
                ..SpreadParams::default()
            },
            enabled: true,
            record_only: false,
            created_at: 1,
        }
    }

    fn make_test_catalog() -> Arc<MarketCatalog> {
        let catalog = Arc::new(MarketCatalog::new());
        catalog.seed_instruments(vec![
            Instrument {
                exchange_id: "ex-a".into(),
                symbol: "BTC".into(),
                tick_size: Some(0.01),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: now_ms(),
            },
            Instrument {
                exchange_id: "ex-b".into(),
                symbol: "BTC".into(),
                tick_size: Some(0.01),
                step_size: Some(0.01),
                min_notional: Some(10.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: now_ms(),
            },
        ]);
        catalog
    }

    /// Test 1 (P0-1): Calling `hydrate_instances` outside a Tokio runtime MUST NOT panic,
    /// and calling `start_enabled_strategies` inside Tokio starts enabled strategies cleanly.
    #[test]
    fn hydrate_instances_does_not_panic_outside_tokio_runtime() {
        let catalog = make_test_catalog();
        let rt_engine = RealtimeEngine::new(Arc::clone(&catalog));
        let (exec_tx, _) = broadcast::channel::<ExecutionEvent>(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), exec_tx.clone()));
        let reconcile = Arc::new(ReconcileEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            exec_tx.clone(),
        ));
        let exec = Arc::new(ExecutionEngine::new(
            accounts,
            orders,
            Arc::clone(&catalog),
            reconcile,
            exec_tx,
        ));
        let (tx, _) = broadcast::channel(16);
        let mgr = StrategyManager::new(exec, catalog, rt_engine, tx);

        // No Tokio runtime active on this thread!
        let pruned = mgr.hydrate_instances(vec![make_enabled_instance("s-boot")]);
        assert_eq!(pruned, 0);
        assert_eq!(mgr.list_views().len(), 1);
        assert_eq!(mgr.list_views()[0].status_phase, "starting");

        // Now start inside a Tokio runtime and shut down gracefully.
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let started = mgr.start_enabled_strategies();
            assert_eq!(started, 1);
            mgr.shutdown_all_graceful(Duration::from_secs(1)).await;
        });
    }

    /// Test 2 (P0-2): One leg Filled + one leg Canceled(filled=0) triggers RescueEngine;
    /// dual Canceled(filled=0) NEVER writes to RoundTracker.
    #[tokio::test]
    async fn p0_2_no_fake_ioc_fills_and_one_leg_triggers_rescue() {
        let catalog = make_test_catalog();
        let rt_engine = RealtimeEngine::new(Arc::clone(&catalog));
        let now = now_ms();
        rt_engine.inject_book(
            &("ex-a".into(), "BTC".into()),
            OrderBook {
                adapter_id: "ex-a".into(),
                symbol: "BTC".into(),
                bids: vec![PriceLevel(100.30, 50.0)],
                asks: vec![PriceLevel(100.35, 50.0)],
                ts: now,
            },
        );
        rt_engine.inject_book(
            &("ex-b".into(), "BTC".into()),
            OrderBook {
                adapter_id: "ex-b".into(),
                symbol: "BTC".into(),
                bids: vec![PriceLevel(99.95, 50.0)],
                asks: vec![PriceLevel(100.00, 50.0)],
                ts: now,
            },
        );

        // Case A: Dual Canceled(filled=0) -> RoundTracker MUST remain empty.
        let (exec_tx, _) = broadcast::channel::<ExecutionEvent>(32);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), exec_tx.clone()));
        let va0: Arc<dyn PrivateVenue> = Arc::new(MockVenue::new("ex-a", OrderStatus::Canceled, 0.0));
        let vb0: Arc<dyn PrivateVenue> = Arc::new(MockVenue::new("ex-b", OrderStatus::Canceled, 0.0));
        accounts
            .register_venue("acc-a".into(), "ex-a".into(), va0, false)
            .await
            .unwrap();
        accounts
            .register_venue("acc-b".into(), "ex-b".into(), vb0, false)
            .await
            .unwrap();
        for (aid, ex) in [("acc-a", "ex-a"), ("acc-b", "ex-b")] {
            let _ = accounts.private_event_tx().send(deun_core::PrivateEvent::AccountUpdated(
                deun_core::AccountLive {
                    account_id: aid.into(),
                    adapter_id: ex.into(),
                    wallet_key: None,
                    status: "connected".into(),
                    latency_ms: Some(10),
                    equity_usd: 10_000.0,
                    available_usd: Some(10_000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".into(),
                    positions: vec![],
                    error: None,
                    source: "ws".into(),
                    degraded: false,
                    ts: now,
                },
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        let reconcile = Arc::new(ReconcileEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            exec_tx.clone(),
        ));
        let exec = Arc::new(ExecutionEngine::new(
            accounts,
            orders,
            Arc::clone(&catalog),
            reconcile,
            exec_tx,
        ));

        let (tx, _) = broadcast::channel(32);
        let mgr = StrategyManager::new(
            exec,
            Arc::clone(&catalog),
            Arc::clone(&rt_engine),
            tx,
        )
        .with_eval_interval_ms(20)
        .with_rescue_grace_ms(0);
        // Seed 30 minutes of samples so manual mode passes 30m warmup calibration.
        let pk = AutoPool::pair_key("ex-a", "BTC", "ex-b", "BTC");
        for m in 0..32i64 {
            mgr.auto_pool().record_sample(
                &pk,
                crate::spread::premium::PremiumSample {
                    ts_ms: now - (32 - m) * 60_000,
                    mid_premium_bps: 0.0,
                    sell_a_buy_b_bps: 10.0,
                    buy_a_sell_b_bps: 10.0,
                },
            );
        }
        mgr.hydrate_instances(vec![make_enabled_instance("s-zero")]);
        mgr.start_enabled_strategies();
        tokio::time::sleep(Duration::from_millis(80)).await;
        mgr.shutdown_all_graceful(Duration::from_secs(1)).await;

        assert!(
            mgr.rounds().active_round("s-zero").is_none(),
            "Dual 0-fill IOC Canceled MUST NOT create a fake RoundTracker entry"
        );
        assert_eq!(mgr.get_view("s-zero").unwrap().orders_placed, 0);

        // Case B: Leg A Filled(1.0), Leg B Canceled(0.0) -> RescueEngine MUST flatten Leg A.
        let rt_engine2 = RealtimeEngine::new(Arc::clone(&catalog));
        let now2 = now_ms();
        rt_engine2.inject_book(
            &("ex-a".into(), "BTC".into()),
            OrderBook {
                adapter_id: "ex-a".into(),
                symbol: "BTC".into(),
                bids: vec![PriceLevel(100.30, 50.0)],
                asks: vec![PriceLevel(100.35, 50.0)],
                ts: now2,
            },
        );
        rt_engine2.inject_book(
            &("ex-b".into(), "BTC".into()),
            OrderBook {
                adapter_id: "ex-b".into(),
                symbol: "BTC".into(),
                bids: vec![PriceLevel(99.95, 50.0)],
                asks: vec![PriceLevel(100.00, 50.0)],
                ts: now2,
            },
        );
        let (exec_tx2, _) = broadcast::channel::<ExecutionEvent>(32);
        let orders2 = Arc::new(OrderStore::new());
        let accounts2 = Arc::new(AccountManager::new(Arc::clone(&orders2), exec_tx2.clone()));
        let va1_concrete = Arc::new(MockVenue::new("ex-a", OrderStatus::Filled, 1.0));
        let va1: Arc<dyn PrivateVenue> = va1_concrete.clone();
        let vb1: Arc<dyn PrivateVenue> = Arc::new(MockVenue::new("ex-b", OrderStatus::Canceled, 0.0));
        accounts2
            .register_venue("acc-a".into(), "ex-a".into(), va1, false)
            .await
            .unwrap();
        accounts2
            .register_venue("acc-b".into(), "ex-b".into(), vb1, false)
            .await
            .unwrap();
        for (aid, ex) in [("acc-a", "ex-a"), ("acc-b", "ex-b")] {
            let _ = accounts2.private_event_tx().send(deun_core::PrivateEvent::AccountUpdated(
                deun_core::AccountLive {
                    account_id: aid.into(),
                    adapter_id: ex.into(),
                    wallet_key: None,
                    status: "connected".into(),
                    latency_ms: Some(10),
                    equity_usd: 10_000.0,
                    available_usd: Some(10_000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".into(),
                    positions: vec![],
                    error: None,
                    source: "ws".into(),
                    degraded: false,
                    ts: now2,
                },
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        let reconcile2 = Arc::new(ReconcileEngine::new(
            Arc::clone(&accounts2),
            Arc::clone(&orders2),
            exec_tx2.clone(),
        ).with_stable_check_interval_ms(10));
        let exec2 = Arc::new(ExecutionEngine::new(
            accounts2,
            orders2,
            Arc::clone(&catalog),
            reconcile2,
            exec_tx2,
        ));

        let (tx2, mut rx2) = broadcast::channel(128);
        let mgr2 = StrategyManager::new(exec2, catalog, rt_engine2, tx2)
            .with_eval_interval_ms(20)
            .with_rescue_grace_ms(0);
        let pk2 = AutoPool::pair_key("ex-a", "BTC", "ex-b", "BTC");
        for m in 0..32i64 {
            mgr2.auto_pool().record_sample(
                &pk2,
                crate::spread::premium::PremiumSample {
                    ts_ms: now2 - (32 - m) * 60_000,
                    mid_premium_bps: 0.0,
                    sell_a_buy_b_bps: 10.0,
                    buy_a_sell_b_bps: 10.0,
                },
            );
        }
        mgr2.hydrate_instances(vec![make_enabled_instance("s-one-leg")]);
        mgr2.start_enabled_strategies();
        tokio::time::sleep(Duration::from_millis(120)).await;
        mgr2.shutdown_all_graceful(Duration::from_secs(1)).await;

        let had_rescue_order = va1_concrete.orders.lock().unwrap().iter().any(|o| o.reduce_only);
        assert!(
            had_rescue_order,
            "One-leg Filled + one-leg Canceled(0) MUST trigger RescueEngine reduce_only flatten"
        );
        let mut saw_alert = false;
        loop {
            match rx2.try_recv() {
                Ok(StrategyEvent::Alert { .. }) => saw_alert = true,
                Ok(_) => {}
                Err(broadcast::error::TryRecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }
        assert!(saw_alert, "Rescue MUST emit StrategyEvent::Alert");
    }

    #[test]
    fn resolve_edited_active_symbol_clears_on_mode_or_leg_change() {
        let leg_a = LegRef {
            exchange_id: "hyperliquid".into(),
            account_id: "acc-a".into(),
            symbol: String::new(),
        };
        let leg_b = LegRef {
            exchange_id: "lighter".into(),
            account_id: "acc-b".into(),
            symbol: String::new(),
        };
        let prev = StrategyInstance {
            id: "s1".into(),
            kind: "spread".into(),
            mode: "auto".into(),
            active_symbol: Some("BTC".into()),
            leg_a: leg_a.clone(),
            leg_b: leg_b.clone(),
            params: SpreadParams::default(),
            enabled: true,
            record_only: false,
            created_at: 1,
        };

        assert_eq!(
            resolve_edited_active_symbol(Some(&prev), "auto", &leg_a, &leg_b),
            Some("BTC".to_string())
        );
        assert_eq!(
            resolve_edited_active_symbol(Some(&prev), "manual", &leg_a, &leg_b),
            None
        );
        let mut leg_a_ex = leg_a.clone();
        leg_a_ex.exchange_id = "arcus".into();
        assert_eq!(
            resolve_edited_active_symbol(Some(&prev), "auto", &leg_a_ex, &leg_b),
            None
        );
        let mut leg_b_acc = leg_b.clone();
        leg_b_acc.account_id = "acc-b2".into();
        assert_eq!(
            resolve_edited_active_symbol(Some(&prev), "auto", &leg_a, &leg_b_acc),
            None
        );
    }
}
