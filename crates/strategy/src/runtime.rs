//! Strategy runtime and multi-instance lifecycle manager (`StrategyManager`).
//!
//! Coordinates per-strategy async evaluation loops, enforces 1-account-1-strategy
//! isolation, dispatches all orders through [`ExecutionEngine`], invokes
//! [`RescueEngine`] on one-legged failures, and tracks realized rounds via
//! [`RoundTracker`].

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use deun_core::{LegRef, OrderRequest};
use deun_execution::{AccountManager, ExecutionEngine, OrderStore};
use deun_market_data::{MarketCatalog, RealtimeEngine};
use deun_venues::common::now_ms;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

use crate::config::{
    SaveStrategyInput, SaveStrategyResult, StrategyInstance, StrategyRecord, StrategyView,
    prune_legacy_strategies, validate_spread_params,
};
use crate::guard::{RateGuard, check_account_health, check_strategy_account_conflict};
use crate::pool::{AutoPool, PremiumSample};
use crate::rescue::{RescueAction, RescueEngine};
use crate::round_tracker::RoundTracker;
use crate::signal::{SpreadDirection, SpreadQuote, SpreadSignalEngine};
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

struct StrategySlot {
    instance: StrategyInstance,
    runtime: StrategyRuntimeState,
    task: Option<JoinHandle<()>>,
}

/// Manages all strategy instances, their background tasks, and shared engines.
pub struct StrategyManager {
    slots: Arc<RwLock<HashMap<String, StrategySlot>>>,
    execution: Arc<ExecutionEngine>,
    accounts: Arc<AccountManager>,
    orders: Arc<OrderStore>,
    catalog: Arc<MarketCatalog>,
    realtime: Arc<RealtimeEngine>,
    auto_pool: Arc<AutoPool>,
    rescue: Arc<RescueEngine>,
    rounds: Arc<RoundTracker>,
    rate_guard: Arc<RateGuard>,
    events_tx: StrategyEventTx,
    id_seq: AtomicU64,
    eval_interval_ms: u64,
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
            execution,
            accounts,
            orders,
            catalog,
            realtime,
            auto_pool,
            rescue,
            rounds: Arc::new(RoundTracker::new()),
            rate_guard: Arc::new(RateGuard::default()),
            events_tx,
            id_seq: AtomicU64::new(1),
            eval_interval_ms: DEFAULT_EVAL_INTERVAL_MS,
        }
    }

    pub fn with_eval_interval_ms(mut self, ms: u64) -> Self {
        self.eval_interval_ms = ms.max(10);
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

    /// Hydrate persisted strategies on startup, pruning any legacy `"spread_instant"` records.
    /// Returns the number of pruned legacy strategies.
    pub fn hydrate_instances(&self, items: Vec<StrategyInstance>) -> usize {
        let (kept, pruned) = prune_legacy_strategies(items);
        for inst in kept {
            let enabled = inst.enabled;
            let id = inst.id.clone();
            {
                let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
                g.insert(
                    id.clone(),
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
                        task: None,
                    },
                );
            }
            if enabled {
                self.spawn_task(&id);
            }
        }
        pruned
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
        let active_symbol = existing
            .iter()
            .find(|s| s.id == id)
            .and_then(|s| s.active_symbol.clone());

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

        // Stop any previous task for this id.
        self.stop_task(&id);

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

    /// Enable or disable an existing strategy.
    pub fn set_enabled(&self, id: &str, enabled: bool) -> Result<StrategyView, String> {
        self.stop_task(id);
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

    /// Stop and remove a strategy.
    pub fn delete_strategy(&self, id: &str) -> Result<(), String> {
        self.stop_task(id);
        let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
        g.remove(id)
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

    fn stop_task(&self, id: &str) {
        let owner = format!("strategy:{id}");
        self.auto_pool.clear_pinned(&owner);
        let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = g.get_mut(id)
            && let Some(h) = slot.task.take()
        {
            h.abort();
        }
    }

    fn spawn_task(&self, id: &str) {
        let ctx = LoopCtx {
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
            events_tx: self.events_tx.clone(),
            eval_interval_ms: self.eval_interval_ms,
        };
        let handle = tokio::spawn(async move {
            run_strategy_loop(ctx).await;
        });
        let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = g.get_mut(id) {
            slot.task = Some(handle);
        } else {
            handle.abort();
        }
    }
}

impl Drop for StrategyManager {
    fn drop(&mut self) {
        if let Ok(mut g) = self.slots.write() {
            for (_, slot) in g.drain() {
                if let Some(h) = slot.task {
                    h.abort();
                }
            }
        }
    }
}

fn slot_to_view(slot: &StrategySlot) -> StrategyView {
    StrategyView {
        instance: slot.instance.clone(),
        last_eval_ms: slot.runtime.last_eval_ms,
        last_error: slot.runtime.last_error.clone(),
        status_phase: slot.runtime.status_phase.clone(),
        status_note: slot.runtime.status_note.clone(),
        orders_placed: slot.runtime.orders_placed,
    }
}

struct LoopCtx {
    id: String,
    slots: Arc<RwLock<HashMap<String, StrategySlot>>>,
    execution: Arc<ExecutionEngine>,
    accounts: Arc<AccountManager>,
    orders: Arc<OrderStore>,
    catalog: Arc<MarketCatalog>,
    realtime: Arc<RealtimeEngine>,
    auto_pool: Arc<AutoPool>,
    rescue: Arc<RescueEngine>,
    rounds: Arc<RoundTracker>,
    rate_guard: Arc<RateGuard>,
    events_tx: StrategyEventTx,
    eval_interval_ms: u64,
}

async fn run_strategy_loop(ctx: LoopCtx) {
    let owner = format!("strategy:{}", ctx.id);
    let mut signal_engine = SpreadSignalEngine::new();
    let mut ticker = tokio::time::interval(Duration::from_millis(ctx.eval_interval_ms));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        ticker.tick().await;

        let Some(inst) = ({
            let g = ctx.slots.read().unwrap_or_else(|e| e.into_inner());
            g.get(&ctx.id).map(|s| s.instance.clone())
        }) else {
            ctx.auto_pool.clear_pinned(&owner);
            return;
        };

        if !inst.enabled {
            ctx.auto_pool.clear_pinned(&owner);
            return;
        }

        let now = now_ms();

        // Pin symbols in RealtimeEngine so order books stay live.
        let (leg_a, leg_b) = if inst.mode == "auto" {
            let candidates = ctx.auto_pool.sync_pinned_pool(
                &owner,
                &inst.leg_a.exchange_id,
                &inst.leg_b.exchange_id,
                inst.params.max_price_diff_bps,
                inst.params.auto_pool_size,
            );
            // Sample all monitored books in the pool.
            for c in &candidates {
                if let (Some(ba), Some(bb)) = (
                    ctx.realtime.get_book(&(inst.leg_a.exchange_id.clone(), c.symbol_a.clone())),
                    ctx.realtime.get_book(&(inst.leg_b.exchange_id.clone(), c.symbol_b.clone())),
                ) && let Some(q) = SpreadQuote::from_books(&ba, &bb)
                {
                    let pk = AutoPool::pair_key(
                        &inst.leg_a.exchange_id,
                        &c.symbol_a,
                        &inst.leg_b.exchange_id,
                        &c.symbol_b,
                    );
                    ctx.auto_pool.record_sample(
                        &pk,
                        PremiumSample {
                            ts_ms: now,
                            mid_premium_bps: q.mid_premium_bps,
                            sell_a_buy_b_bps: q.sell_a_buy_b_bps,
                            buy_a_sell_b_bps: q.buy_a_sell_b_bps,
                        },
                    );
                }
            }
            let analysis = ctx.auto_pool.analyze_pool(
                &inst.leg_a.exchange_id,
                &inst.leg_b.exchange_id,
                &candidates,
                inst.params.fee_bps_a + inst.params.fee_bps_b,
                inst.params.auto_min_upper_bps,
                inst.params.auto_min_lower_bps,
            );
            let Some(top) = analysis.entries.iter().find(|e| e.is_top_hit) else {
                update_runtime_phase(
                    &ctx,
                    now,
                    "warmup",
                    Some(format!(
                        "Auto 预热中（监控 {} 币种，就绪 {}，达标 0）",
                        analysis.total_pool, analysis.ready_count
                    )),
                    None,
                );
                continue;
            };
            let Some(cand) = candidates.iter().find(|c| c.base_symbol == top.symbol) else {
                continue;
            };
            {
                let mut g = ctx.slots.write().unwrap_or_else(|e| e.into_inner());
                if let Some(slot) = g.get_mut(&ctx.id) {
                    slot.instance.active_symbol = Some(cand.base_symbol.clone());
                }
            }
            (
                LegRef {
                    account_id: inst.leg_a.account_id.clone(),
                    exchange_id: inst.leg_a.exchange_id.clone(),
                    symbol: cand.symbol_a.clone(),
                },
                LegRef {
                    account_id: inst.leg_b.account_id.clone(),
                    exchange_id: inst.leg_b.exchange_id.clone(),
                    symbol: cand.symbol_b.clone(),
                },
            )
        } else {
            ctx.realtime.replace_wanted_for(
                &owner,
                vec![
                    (inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone()),
                    (inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone()),
                ],
            );
            (inst.leg_a.clone(), inst.leg_b.clone())
        };

        let Some(book_a) = ctx.realtime.get_book(&(leg_a.exchange_id.clone(), leg_a.symbol.clone())) else {
            update_runtime_phase(&ctx, now, "waiting_book", Some("等待 A 腿盘口".into()), None);
            continue;
        };
        let Some(book_b) = ctx.realtime.get_book(&(leg_b.exchange_id.clone(), leg_b.symbol.clone())) else {
            update_runtime_phase(&ctx, now, "waiting_book", Some("等待 B 腿盘口".into()), None);
            continue;
        };
        let Some(quote) = SpreadQuote::from_books(&book_a, &book_b) else {
            update_runtime_phase(&ctx, now, "waiting_book", Some("盘口无效或交叉".into()), None);
            continue;
        };

        // Always record manual pair samples for calibration.
        if inst.mode == "manual" {
            let pk = AutoPool::pair_key(
                &leg_a.exchange_id,
                &leg_a.symbol,
                &leg_b.exchange_id,
                &leg_b.symbol,
            );
            ctx.auto_pool.record_sample(
                &pk,
                PremiumSample {
                    ts_ms: now,
                    mid_premium_bps: quote.mid_premium_bps,
                    sell_a_buy_b_bps: quote.sell_a_buy_b_bps,
                    buy_a_sell_b_bps: quote.buy_a_sell_b_bps,
                },
            );
        }

        if inst.record_only {
            update_runtime_phase(
                &ctx,
                now,
                "recording",
                Some(format!("仅记录模式（当前中线溢价 {:.2} bps）", quote.mid_premium_bps)),
                None,
            );
            continue;
        }

        let ins_a = ctx.catalog.get_exact(&leg_a.exchange_id, &leg_a.symbol);
        let ins_b = ctx.catalog.get_exact(&leg_b.exchange_id, &leg_b.symbol);
        let step_a = ins_a.as_ref().and_then(|i| i.step_size).unwrap_or(0.0);
        let step_b = ins_b.as_ref().and_then(|i| i.step_size).unwrap_or(0.0);
        let max_lev_a = ins_a.as_ref().and_then(|i| i.max_leverage);
        let max_lev_b = ins_b.as_ref().and_then(|i| i.max_leverage);

        let signed_pos_a = ctx
            .rounds
            .active_round(&ctx.id)
            .map(|r| r.signed_qty_a)
            .unwrap_or_else(|| ctx.accounts.position_qty(&leg_a.account_id, &leg_a.symbol));

        let Some(sig) = signal_engine.evaluate(
            &quote,
            &inst.params,
            signed_pos_a,
            step_a,
            step_b,
            max_lev_a,
            max_lev_b,
            now,
        ) else {
            update_runtime_phase(
                &ctx,
                now,
                "watching",
                Some(format!(
                    "监控中（卖A买B {:.1} / 买A卖B {:.1} bps）",
                    quote.sell_a_buy_b_bps, quote.buy_a_sell_b_bps
                )),
                None,
            );
            continue;
        };

        // Pre-trade health & rate guard checks.
        if let Err(reason) =
            check_account_health(&ctx.accounts, &ctx.orders, &leg_a, &leg_b, true)
        {
            update_runtime_phase(&ctx, now, "paused_guard", Some(reason.clone()), Some(reason));
            continue;
        }
        if !sig.is_close {
            let max_rpm_a = deun_venues::find_public_venue(&leg_a.exchange_id)
                .and_then(|v| v.capabilities().max_orders_per_min);
            let max_rpm_b = deun_venues::find_public_venue(&leg_b.exchange_id)
                .and_then(|v| v.capabilities().max_orders_per_min);
            if let Err(reason) = ctx
                .rate_guard
                .allow_open(&leg_a.account_id, max_rpm_a, 1, now)
                .and_then(|_| ctx.rate_guard.allow_open(&leg_b.account_id, max_rpm_b, 1, now))
            {
                update_runtime_phase(&ctx, now, "rate_limited", Some(reason), None);
                continue;
            }
        }

        // Dispatch both legs concurrently through ExecutionEngine.
        let (side_a, side_b) = match sig.direction {
            SpreadDirection::LongAShortB => ("buy", "sell"),
            SpreadDirection::ShortALongB => ("sell", "buy"),
        };
        let origin = format!("strategy:{}", ctx.id);
        let req_a = OrderRequest {
            exchange_id: leg_a.exchange_id.clone(),
            account_id: leg_a.account_id.clone(),
            symbol: leg_a.symbol.clone(),
            side: side_a.to_string(),
            order_type: "ioc".to_string(),
            quantity: sig.qty,
            price: Some(sig.limit_px_a),
            client_order_id: None,
            reduce_only: sig.is_close,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
        };
        let req_b = OrderRequest {
            exchange_id: leg_b.exchange_id.clone(),
            account_id: leg_b.account_id.clone(),
            symbol: leg_b.symbol.clone(),
            side: side_b.to_string(),
            order_type: "ioc".to_string(),
            quantity: sig.qty,
            price: Some(sig.limit_px_b),
            client_order_id: None,
            reduce_only: sig.is_close,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
        };

        let (res_a, res_b) = tokio::join!(
            ctx.execution.place_order(req_a, &origin),
            ctx.execution.place_order(req_b, &origin)
        );

        match (res_a, res_b) {
            (Ok(ord_a), Ok(ord_b)) => {
                let fill_a = if ord_a.filled_quantity > 0.0 {
                    ord_a.filled_quantity
                } else {
                    ord_a.quantity
                };
                let fill_b = if ord_b.filled_quantity > 0.0 {
                    ord_b.filled_quantity
                } else {
                    ord_b.quantity
                };
                let tol = (step_a.max(step_b) * 0.5).max(1e-9);
                if (fill_a - fill_b).abs() > tol {
                    // Partial/imbalanced fill -> run REST-verified rescue.
                    let rescue_res = ctx
                        .rescue
                        .rescue_if_imbalanced(
                            &ctx.id,
                            &leg_a,
                            &leg_b,
                            sig.ref_px_a,
                            sig.ref_px_b,
                            inst.params.hedge_slippage_bps,
                            tol,
                        )
                        .await;
                    let _ = ctx.events_tx.send(StrategyEvent::Alert {
                        strategy_id: ctx.id.clone(),
                        level: "warn".to_string(),
                        message: rescue_res.detail.clone(),
                        ts: now_ms(),
                    });
                }

                let matched_qty = fill_a.min(fill_b);
                let px_a = ord_a.average_fill_price.unwrap_or(sig.ref_px_a);
                let px_b = ord_b.average_fill_price.unwrap_or(sig.ref_px_b);
                if sig.is_close {
                    if let Some(rec) = ctx.rounds.record_close(
                        &ctx.id,
                        matched_qty,
                        px_a,
                        px_b,
                        inst.params.fee_bps_a,
                        inst.params.fee_bps_b,
                        "reverted",
                        now_ms(),
                    ) {
                        let _ = ctx
                            .events_tx
                            .send(StrategyEvent::RoundCompleted(Box::new(rec)));
                    }
                } else {
                    ctx.rounds.record_open(
                        &ctx.id,
                        &inst.kind,
                        &leg_a.symbol,
                        &leg_a.exchange_id,
                        &leg_b.exchange_id,
                        sig.direction == SpreadDirection::LongAShortB,
                        matched_qty,
                        px_a,
                        px_b,
                        inst.params.fee_bps_a,
                        inst.params.fee_bps_b,
                        now_ms(),
                    );
                }
                record_execution_success(&ctx, now, 2);
            }
            (res_a, res_b) => {
                // One or both legs failed/unresolved: run REST-verified rescue!
                let err_msg = format!(
                    "双腿执行异常（A: {:?}, B: {:?}）",
                    res_a.as_ref().err().map(|e| e.to_string()),
                    res_b.as_ref().err().map(|e| e.to_string())
                );
                let tol = (step_a.max(step_b) * 0.5).max(1e-9);
                let rescue_res = ctx
                    .rescue
                    .rescue_if_imbalanced(
                        &ctx.id,
                        &leg_a,
                        &leg_b,
                        sig.ref_px_a,
                        sig.ref_px_b,
                        inst.params.hedge_slippage_bps,
                        tol,
                    )
                    .await;
                let level = if rescue_res.action == RescueAction::Failed {
                    "error"
                } else {
                    "warn"
                };
                let _ = ctx.events_tx.send(StrategyEvent::Alert {
                    strategy_id: ctx.id.clone(),
                    level: level.to_string(),
                    message: format!("{err_msg}；{}", rescue_res.detail),
                    ts: now_ms(),
                });
                record_execution_failure(&ctx, now, err_msg, inst.params.max_consecutive_failures);
            }
        }
    }
}

fn update_runtime_phase(
    ctx: &LoopCtx,
    now: i64,
    phase: &str,
    note: Option<String>,
    err: Option<String>,
) {
    let mut g = ctx.slots.write().unwrap_or_else(|e| e.into_inner());
    if let Some(slot) = g.get_mut(&ctx.id) {
        slot.runtime.last_eval_ms = Some(now);
        slot.runtime.status_phase = phase.to_string();
        slot.runtime.status_note = note;
        if let Some(e) = err {
            slot.runtime.last_error = Some(e);
        }
    }
}

fn record_execution_success(ctx: &LoopCtx, now: i64, count: u64) {
    let view = {
        let mut g = ctx.slots.write().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = g.get_mut(&ctx.id) else {
            return;
        };
        slot.runtime.last_eval_ms = Some(now);
        slot.runtime.last_error = None;
        slot.runtime.consecutive_failures = 0;
        slot.runtime.orders_placed += count;
        slot.runtime.status_phase = "watching".to_string();
        slot.runtime.status_note = Some("双腿成交已完成".to_string());
        slot_to_view(slot)
    };
    let _ = ctx
        .events_tx
        .send(StrategyEvent::ViewUpdated(Box::new(view)));
}

fn record_execution_failure(ctx: &LoopCtx, now: i64, err: String, max_failures: u32) {
    let view = {
        let mut g = ctx.slots.write().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = g.get_mut(&ctx.id) else {
            return;
        };
        slot.runtime.last_eval_ms = Some(now);
        slot.runtime.last_error = Some(err.clone());
        slot.runtime.consecutive_failures = slot.runtime.consecutive_failures.saturating_add(1);
        if max_failures > 0 && slot.runtime.consecutive_failures >= max_failures {
            slot.instance.enabled = false;
            slot.runtime.status_phase = "auto_disabled".to_string();
            slot.runtime.status_note = Some(format!(
                "连续失败 {} 次已自动暂停：{err}",
                slot.runtime.consecutive_failures
            ));
        } else {
            slot.runtime.status_phase = "error".to_string();
            slot.runtime.status_note = Some(err);
        }
        slot_to_view(slot)
    };
    let _ = ctx
        .events_tx
        .send(StrategyEvent::ViewUpdated(Box::new(view)));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SpreadParams;
    use async_trait::async_trait;
    use deun_core::{Instrument, LivePosition, Order, OrderBook, OrderStatus, PriceLevel, PrivateVenue, VenueError, VenueResult};
    use deun_execution::{ExecutionEvent, ReconcileEngine};
    use tokio::sync::Mutex as AsyncMutex;

    struct MockVenue {
        id: String,
        fail_non_reduce_only: AsyncMutex<bool>,
        positions: AsyncMutex<Vec<LivePosition>>,
        placed: AsyncMutex<Vec<OrderRequest>>,
    }

    impl MockVenue {
        fn new(id: &str, fail: bool) -> Self {
            Self {
                id: id.to_string(),
                fail_non_reduce_only: AsyncMutex::new(fail),
                positions: AsyncMutex::new(vec![]),
                placed: AsyncMutex::new(vec![]),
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
            self.placed.lock().await.push(req.clone());
            if *self.fail_non_reduce_only.lock().await && !req.reduce_only {
                return Err(VenueError::rejected("simulated leg B failure"));
            }
            let signed = if req.side == "buy" {
                req.quantity
            } else {
                -req.quantity
            };
            {
                let mut pos = self.positions.lock().await;
                let mut net = pos
                    .iter()
                    .filter(|p| p.symbol == req.symbol)
                    .map(|p| if p.side == "buy" { p.qty } else { -p.qty })
                    .sum::<f64>();
                net += signed;
                pos.retain(|p| p.symbol != req.symbol);
                if net.abs() > 1e-9 {
                    pos.push(LivePosition {
                        symbol: req.symbol.clone(),
                        side: if net > 0.0 { "buy".into() } else { "sell".into() },
                        qty: net.abs(),
                        entry_price: req.price.unwrap_or(100.0),
                        mark_price: req.price.unwrap_or(100.0),
                        unrealized_pnl: 0.0,
                    });
                }
            }
            Ok(Order {
                order_id: format!("oid-{}", now_ms()),
                client_order_id: req.client_order_id.unwrap_or_default(),
                exchange_id: req.exchange_id,
                account_id: req.account_id,
                symbol: req.symbol,
                side: req.side,
                order_type: req.order_type,
                quantity: req.quantity,
                price: req.price,
                status: OrderStatus::Filled,
                ts: now_ms(),
                trigger_px: None,
                tpsl: None,
                filled_quantity: req.quantity,
                average_fill_price: req.price,
            })
        }
        async fn cancel_order(&self, _: &str, _: &str, _: &str) -> VenueResult<()> {
            Ok(())
        }
        async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
            Ok(Some(self.positions.lock().await.clone()))
        }
    }

    fn make_book(ex: &str, sym: &str, bid: f64, ask: f64, qty: f64) -> OrderBook {
        OrderBook {
            adapter_id: ex.to_string(),
            symbol: sym.to_string(),
            bids: vec![PriceLevel(bid, qty)],
            asks: vec![PriceLevel(ask, qty)],
            ts: 1,
        }
    }

    async fn setup_manager(
        venue_a: Arc<MockVenue>,
        venue_b: Arc<MockVenue>,
    ) -> (StrategyManager, Arc<RealtimeEngine>) {
        let (exec_tx, _) = broadcast::channel::<ExecutionEvent>(64);
        let orders = Arc::new(OrderStore::new());
        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), exec_tx.clone()));
        accounts
            .register_venue(
                "acc-a".into(),
                "hyperliquid".into(),
                venue_a as Arc<dyn PrivateVenue>,
                false,
            )
            .await
            .unwrap();
        accounts
            .register_venue(
                "acc-b".into(),
                "lighter".into(),
                venue_b as Arc<dyn PrivateVenue>,
                false,
            )
            .await
            .unwrap();

        let catalog = Arc::new(MarketCatalog::new());
        catalog.seed_instruments(vec![
            Instrument {
                exchange_id: "hyperliquid".into(),
                symbol: "SOL".into(),
                tick_size: Some(0.01),
                step_size: Some(0.05),
                min_notional: Some(5.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: None,
                status: "active".into(),
                updated_at: 1,
            },
            Instrument {
                exchange_id: "lighter".into(),
                symbol: "SOL".into(),
                tick_size: Some(0.01),
                step_size: Some(0.05),
                min_notional: Some(5.0),
                max_leverage: Some(20.0),
                funding_interval_h: Some(1.0),
                settlement_currency: "USDC".into(),
                market_id: Some(1),
                status: "active".into(),
                updated_at: 1,
            },
        ]);
        let realtime = RealtimeEngine::new(Arc::clone(&catalog));
        let reconcile = Arc::new(
            ReconcileEngine::new(Arc::clone(&accounts), Arc::clone(&orders), exec_tx.clone())
                .with_poll_steps(vec![0]),
        );
        let execution = Arc::new(ExecutionEngine::new(
            accounts,
            orders,
            Arc::clone(&catalog),
            reconcile,
            exec_tx,
        ));
        let (strat_tx, _) = broadcast::channel(64);
        let mgr = StrategyManager::new(execution, catalog, Arc::clone(&realtime), strat_tx)
            .with_eval_interval_ms(15);
        (mgr, realtime)
    }

    #[tokio::test]
    async fn end_to_end_spread_open_and_mean_reversion_close() {
        let va = Arc::new(MockVenue::new("hyperliquid", false));
        let vb = Arc::new(MockVenue::new("lighter", false));
        let (mgr, realtime) = setup_manager(Arc::clone(&va), Arc::clone(&vb)).await;

        // A rich vs B -> ShortALongB open
        realtime.inject_book(&("hyperliquid".into(), "SOL".into()), make_book("hyperliquid", "SOL", 100.30, 100.32, 20.0));
        realtime.inject_book(&("lighter".into(), "SOL".into()), make_book("lighter", "SOL", 99.98, 100.00, 20.0));

        let saved = mgr
            .save_strategy(SaveStrategyInput {
                id: Some("s-e2e".into()),
                kind: "spread".into(),
                mode: "manual".into(),
                leg_a: LegRef {
                    account_id: "acc-a".into(),
                    exchange_id: "hyperliquid".into(),
                    symbol: "SOL".into(),
                },
                leg_b: LegRef {
                    account_id: "acc-b".into(),
                    exchange_id: "lighter".into(),
                    symbol: "SOL".into(),
                },
                params: SpreadParams {
                    midline_bps: 0.0,
                    upper_bps: 10.0,
                    lower_bps: 10.0,
                    persist_sec: 0.0,
                    take_fraction: 0.5,
                    margin_per_leg_usd: 50.0,
                    leverage_a: 2.0,
                    leverage_b: 2.0,
                    order_slice_frac: 1.0,
                    cooldown_sec: 0.0,
                    leg_slippage_bps: 0.0,
                    ..SpreadParams::default()
                },
                enabled: true,
                record_only: false,
            })
            .expect("save strategy");
        assert_eq!(saved.instance.id, "s-e2e");

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(mgr.rounds().active_round("s-e2e").is_some());

        // Revert books so Buy A / Sell B closes the ShortALongB round profitably.
        realtime.inject_book(&("hyperliquid".into(), "SOL".into()), make_book("hyperliquid", "SOL", 100.00, 100.02, 20.0));
        realtime.inject_book(&("lighter".into(), "SOL".into()), make_book("lighter", "SOL", 100.10, 100.12, 20.0));

        tokio::time::sleep(Duration::from_millis(80)).await;
        let records = mgr.list_records(Some("s-e2e"), 10);
        assert!(!records.is_empty(), "expected finalized round record");
        assert!(records[0].net_pnl_usd > 0.0);
    }

    #[tokio::test]
    async fn one_legged_failure_triggers_rest_verified_rescue() {
        let va = Arc::new(MockVenue::new("hyperliquid", false));
        let vb = Arc::new(MockVenue::new("lighter", true)); // leg B rejects open!
        let (mgr, realtime) = setup_manager(Arc::clone(&va), Arc::clone(&vb)).await;

        realtime.inject_book(&("hyperliquid".into(), "SOL".into()), make_book("hyperliquid", "SOL", 100.30, 100.32, 20.0));
        realtime.inject_book(&("lighter".into(), "SOL".into()), make_book("lighter", "SOL", 99.98, 100.00, 20.0));

        mgr.save_strategy(SaveStrategyInput {
            id: Some("s-rescue".into()),
            kind: "spread".into(),
            mode: "manual".into(),
            leg_a: LegRef {
                account_id: "acc-a".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "SOL".into(),
            },
            leg_b: LegRef {
                account_id: "acc-b".into(),
                exchange_id: "lighter".into(),
                symbol: "SOL".into(),
            },
            params: SpreadParams {
                midline_bps: 0.0,
                upper_bps: 10.0,
                lower_bps: 10.0,
                persist_sec: 0.0,
                take_fraction: 0.5,
                margin_per_leg_usd: 50.0,
                leverage_a: 2.0,
                leverage_b: 2.0,
                order_slice_frac: 1.0,
                cooldown_sec: 5.0,
                max_consecutive_failures: 1,
                ..SpreadParams::default()
            },
            enabled: true,
            record_only: false,
        })
        .unwrap();

        tokio::time::sleep(Duration::from_millis(120)).await;

        // Leg A should have received 1 open order + 1 reduce_only rescue order, ending flat!
        let placed_a = va.placed.lock().await;
        assert!(placed_a.iter().any(|r| r.reduce_only), "expected reduce_only rescue order on leg A");
        let rest_pos_a = va.positions.lock().await;
        assert!(rest_pos_a.is_empty(), "leg A should be flattened after rescue");

        // Auto-disabled after hitting max_consecutive_failures = 1.
        let view = mgr.get_view("s-rescue").unwrap();
        assert!(!view.instance.enabled);
        assert_eq!(view.status_phase, "auto_disabled");
    }
}
