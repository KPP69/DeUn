//! Mean-reversion spread execution loop (`spread/runner.rs`).
//!
//! Architecture:
//! - **Decoupled 1s BBO sampler**: A dedicated lightweight background task samples
//!   `realtime.get_book_arc` (zero-copy `Arc<OrderBook>`) every 1 second into
//!   `AutoPool`'s 1-minute raw pre-fee buckets, never blocking the main signal loop.
//! - **Event-driven main loop**: Wakes immediately on `MarketEvent::OrderBookUpdated`
//!   for watched legs plus precise timers for `persist_sec`, `cooldown_sec`, and 20s
//!   Auto pool sync/ranking, while keeping `(strategy_id, pair_key)` book-snapshot dedup.
//! - **Unified 30m warmup & auto-calibration**: Both Manual and Auto modes require
//!   `WARMUP_MIN_MINUTES = 30` valid 1-minute buckets before opening, backfill calibrated
//!   net-of-fee `(midline, upper, lower)` into runtime + `slot.instance.params`, and
//!   emit `StrategyEvent::ViewUpdated`.
//! - **Authoritative dual-leg position & iron symbol lock**: Reads true `(pos_a, pos_b)`
//!   from `AccountManager` + active/unresolved orders from `OrderStore`; auto-clears stale
//!   `RoundTracker` entries when truly flat; strictly locks `active_symbol` whenever
//!   `|pos_a| > 1e-12 || |pos_b| > 1e-12` (even `0.01` dust) or any active order exists.
//! - **Async dual-leg settlement & 2-branch rescue**: Concurrently settles any non-terminal
//!   order via `ReconcileEngine::wait_order_settled` (5s) before reading real fills, then
//!   routes any unresolved or imbalanced outcome to the 2-branch `RescueEngine`.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use deun_core::{LegRef, OrderInfo, OrderRequest, RejectReason};
use deun_execution::{AccountManager, ExecutionEngine, ExecutionError, OrderStore};
use deun_market_data::{CommonSymbolRank, MarketCatalog, MarketEvent, RealtimeEngine};
use deun_venues::common::now_ms;
use tokio::sync::{Mutex as AsyncMutex, Notify, broadcast};

use crate::guard::{check_account_health, check_book_freshness};
use crate::rescue::{RescueAction, RescueContext, RescueEngine};
use crate::round_tracker::RoundTracker;
use crate::runtime::{StrategySlot, slot_to_view};
use crate::spread::config::SpreadParams;
use crate::spread::pool::{AutoPool, POOL_SYNC_INTERVAL_MS, select_active_symbol};
use crate::spread::premium::{PremiumSample, WARMUP_MIN_MINUTES};
use crate::spread::rate_guard::{RateGuard, RejectionKind, SpreadCooldownGuard};
use crate::spread::signal::{SpreadDirection, SpreadQuote, SpreadSignalEngine};
use crate::{StrategyEvent, StrategyEventTx};

/// Strict zero threshold for position / dust detection.
const POS_EPS: f64 = 1e-12;

/// Timeout for settling each leg's IOC order via `ReconcileEngine::wait_order_settled`.
const ORDER_SETTLE_TIMEOUT: Duration = Duration::from_secs(5);

/// Cooldown after passive holding patrol confirms `AlreadyMatched` via REST.
const PATROL_ALREADY_MATCHED_COOLDOWN_MS: i64 = 5_000;

type MonitoredPair = (String, String, String, String);
type MonitoredPairs = Arc<RwLock<Vec<MonitoredPair>>>;

/// Context passed to a running spread strategy loop.
pub(crate) struct SpreadLoopCtx {
    pub id: String,
    pub slots: Arc<RwLock<std::collections::HashMap<String, StrategySlot>>>,
    pub execution: Arc<ExecutionEngine>,
    pub accounts: Arc<AccountManager>,
    pub orders: Arc<OrderStore>,
    pub catalog: Arc<MarketCatalog>,
    pub realtime: Arc<RealtimeEngine>,
    pub auto_pool: Arc<AutoPool>,
    pub rescue: Arc<RescueEngine>,
    pub rounds: Arc<RoundTracker>,
    pub rate_guard: Arc<RateGuard>,
    pub cooldown_guard: Arc<SpreadCooldownGuard>,
    pub round_lock: Arc<AsyncMutex<()>>,
    pub cancel_flag: Arc<AtomicBool>,
    pub cancel_notify: Arc<Notify>,
    pub events_tx: StrategyEventTx,
    pub eval_interval_ms: u64,
    pub rescue_grace_ms: i64,
}

/// Pure helper: extract authoritative real filled quantity from an order snapshot.
///
/// NEVER falls back to `order.quantity` when `filled_quantity == 0.0` (e.g. IOC
/// `Canceled` or `Rejected` orders MUST yield `0.0`).
pub fn real_filled_qty(ord: &OrderInfo) -> f64 {
    if ord.filled_quantity.is_finite() && ord.filled_quantity > 0.0 {
        ord.filled_quantity
    } else {
        0.0
    }
}

/// Returns `true` if the execution error occurred strictly before reaching the venue.
pub fn is_pre_send_error(err: &ExecutionError) -> bool {
    match err {
        ExecutionError::Validation(_)
        | ExecutionError::DuplicateClientOrderId(_)
        | ExecutionError::AccountNotConnected(_) => true,
        ExecutionError::Venue(v) => v.pre_send(),
        ExecutionError::Unresolved { .. } => false,
    }
}

/// Returns `true` if the settled leg outcome is still ambiguous and requires rescue/REST verify.
pub fn leg_needs_rest_verify(res: &Result<OrderInfo, ExecutionError>) -> bool {
    match res {
        Ok(ord) => !ord.status.is_terminal(),
        Err(err) => !is_pre_send_error(err),
    }
}

/// Returns `true` if either leg has any non-terminal/unresolved order for its symbol.
fn has_active_orders_for_pair(
    orders: &OrderStore,
    acc_a: &str,
    sym_a: &str,
    acc_b: &str,
    sym_b: &str,
) -> bool {
    let active_a = orders
        .active_orders(Some(acc_a))
        .into_iter()
        .any(|o| o.symbol == sym_a && !o.status.is_terminal());
    if active_a {
        return true;
    }
    orders
        .active_orders(Some(acc_b))
        .into_iter()
        .any(|o| o.symbol == sym_b && !o.status.is_terminal())
}

/// Effective target leverage for leg A / B given params and instrument max leverage.
fn resolve_leg_leverages(
    params: &SpreadParams,
    mode: &str,
    max_lev_a: Option<f64>,
    max_lev_b: Option<f64>,
) -> (f64, f64) {
    if mode == "auto" {
        let common = match (max_lev_a, max_lev_b) {
            (Some(a), Some(b)) if a > 0.0 && b > 0.0 => a.min(b),
            (Some(a), _) if a > 0.0 => a,
            (_, Some(b)) if b > 0.0 => b,
            _ => 1.0,
        };
        let capped = common.clamp(1.0, 20.0);
        (capped, capped)
    } else {
        let la = if params.leverage_a > 0.0 {
            params.leverage_a
        } else {
            1.0
        };
        let lb = if params.leverage_b > 0.0 {
            params.leverage_b
        } else {
            1.0
        };
        (la, lb)
    }
}

/// Returns `true` when Auto-mode pool ranking should be recomputed (throttled to
/// `POOL_SYNC_INTERVAL_MS`, or immediately if no symbol is active or the active
/// symbol just entered cooldown).
pub fn should_recompute_auto_rank(
    last_rank_ms: i64,
    now_ms: i64,
    current_active: Option<&str>,
    active_in_cooldown: bool,
) -> bool {
    last_rank_ms == 0
        || now_ms.saturating_sub(last_rank_ms) >= POOL_SYNC_INTERVAL_MS
        || current_active.is_none_or(|s| s.trim().is_empty())
        || active_in_cooldown
}

/// Attribute leverage alignment failures strictly to the failing leg (`leg_a` or `leg_b`).
///
/// Returns `Some((any_tiered_cooldown, error_summary))` when at least one leg failed.
#[allow(clippy::too_many_arguments)]
pub fn handle_leverage_errors(
    cooldown_guard: &SpreadCooldownGuard,
    strategy_id: &str,
    leg_a: &LegRef,
    leg_b: &LegRef,
    base_symbol: &str,
    err_a: Option<(Option<RejectReason>, &str)>,
    err_b: Option<(Option<RejectReason>, &str)>,
    is_auto: bool,
    now_ms: i64,
) -> Option<(bool, String)> {
    let mut parts = Vec::new();
    let mut any_tiered = false;

    if let Some((reason_a, msg_a)) = err_a {
        let kind = cooldown_guard.handle_rejection(
            strategy_id,
            &leg_a.exchange_id,
            &leg_a.account_id,
            base_symbol,
            reason_a,
            is_auto,
            now_ms,
        );
        if kind != RejectionKind::Fatal {
            any_tiered = true;
        }
        parts.push(format!("A 腿({}): {msg_a}", leg_a.exchange_id));
    }
    if let Some((reason_b, msg_b)) = err_b {
        let kind = cooldown_guard.handle_rejection(
            strategy_id,
            &leg_b.exchange_id,
            &leg_b.account_id,
            base_symbol,
            reason_b,
            is_auto,
            now_ms,
        );
        if kind != RejectionKind::Fatal {
            any_tiered = true;
        }
        parts.push(format!("B 腿({}): {msg_b}", leg_b.exchange_id));
    }

    if parts.is_empty() {
        None
    } else {
        Some((any_tiered, parts.join("；")))
    }
}

/// Spawn a lightweight 1-second BBO sampler task using zero-copy `get_book_arc`.
/// Stops cooperatively when `cancel_flag` / `cancel_notify` fires.
fn spawn_bbo_sampler_task(
    monitored_pairs: MonitoredPairs,
    realtime: Arc<RealtimeEngine>,
    auto_pool: Arc<AutoPool>,
    cancel_flag: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if cancel_flag.load(Ordering::Acquire) {
                return;
            }
            tokio::select! {
                biased;
                _ = cancel_notify.notified() => return,
                _ = interval.tick() => {}
            }
            if cancel_flag.load(Ordering::Acquire) {
                return;
            }
            let pairs = {
                monitored_pairs
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone()
            };
            let ts = now_ms();
            for (ex_a, sym_a, ex_b, sym_b) in pairs {
                if let (Some(ba), Some(bb)) = (
                    realtime.get_book_arc(&(ex_a.clone(), sym_a.clone())),
                    realtime.get_book_arc(&(ex_b.clone(), sym_b.clone())),
                ) && let Some(q) = SpreadQuote::from_books(&ba, &bb)
                {
                    let pk = AutoPool::pair_key(&ex_a, &sym_a, &ex_b, &sym_b);
                    auto_pool.record_sample(
                        &pk,
                        PremiumSample {
                            ts_ms: ts,
                            mid_premium_bps: q.mid_premium_bps,
                            sell_a_buy_b_bps: q.sell_a_buy_b_bps,
                            buy_a_sell_b_bps: q.buy_a_sell_b_bps,
                        },
                    );
                }
            }
        }
    })
}

/// Settle a placed order asynchronously if it is still non-terminal.
async fn settle_if_needed(
    ctx: &SpreadLoopCtx,
    account_id: &str,
    res: Result<OrderInfo, ExecutionError>,
) -> Result<OrderInfo, ExecutionError> {
    match res {
        Ok(ord) if !ord.status.is_terminal() => {
            let cloid = ord.client_order_id.clone();
            let settled = ctx
                .execution
                .reconcile()
                .wait_order_settled(account_id, &cloid, ord, ORDER_SETTLE_TIMEOUT)
                .await;
            Ok(settled)
        }
        other => other,
    }
}

/// Wait until a relevant `OrderBookUpdated` arrives, `next_wake` expires, or cancel fires.
async fn wait_for_next_event(
    cancel_notify: &Notify,
    market_rx: &mut broadcast::Receiver<MarketEvent>,
    watched_a: Option<&(String, String)>,
    watched_b: Option<&(String, String)>,
    next_wake: Duration,
) -> bool {
    let sleep = tokio::time::sleep(next_wake);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            biased;
            _ = cancel_notify.notified() => return false,
            _ = &mut sleep => return true,
            ev = market_rx.recv() => {
                match ev {
                    Ok(MarketEvent::OrderBookUpdated { exchange_id, symbol, .. }) => {
                        let matches_a = watched_a.is_some_and(|(ex, s)| ex == &exchange_id && s == &symbol);
                        let matches_b = watched_b.is_some_and(|(ex, s)| ex == &exchange_id && s == &symbol);
                        if matches_a || matches_b {
                            return true;
                        }
                    }
                    Ok(MarketEvent::StreamReconnected { .. })
                    | Err(broadcast::error::RecvError::Lagged(_)) => return true,
                    Ok(MarketEvent::CatalogRefreshed { .. }) => {}
                    Err(broadcast::error::RecvError::Closed) => return true,
                }
            }
        }
    }
}

/// Outcome of evaluating the 30m warmup + net-of-fee threshold gate for one tick.
#[derive(Debug, PartialEq)]
pub(crate) struct CalibrationGateOutcome {
    pub allow_new_open: bool,
    pub skip_tick: bool,
    pub phase: Option<&'static str>,
    pub note: Option<String>,
    pub backfill: Option<(f64, f64, f64)>,
}

fn apply_holding_threshold_fallback(live_params: &mut SpreadParams, base_params: &SpreadParams) {
    if !live_params.midline_bps.is_finite() {
        live_params.midline_bps = 0.0;
    }
    if !live_params.upper_bps.is_finite() || live_params.upper_bps <= 0.0 {
        live_params.upper_bps = base_params.auto_min_upper_bps.max(1.0);
    }
    if !live_params.lower_bps.is_finite() || live_params.lower_bps <= 0.0 {
        live_params.lower_bps = base_params.auto_min_lower_bps.max(1.0);
    }
}

/// Evaluate warmup & net-threshold gating while exempting active positions from
/// being blocked from closing (`allow_new_open = false`, `skip_tick = false`).
pub(crate) fn resolve_live_calibration_gate(
    is_auto: bool,
    is_truly_flat: bool,
    manual_pa: Option<&crate::spread::config::PremiumAnalysis>,
    calibrated_override: Option<(f64, f64, f64)>,
    base_params: &SpreadParams,
    live_params: &mut SpreadParams,
) -> CalibrationGateOutcome {
    let min_up = base_params.auto_min_upper_bps.max(0.0);
    let min_lo = base_params.auto_min_lower_bps.max(0.0);

    if !is_auto {
        let Some(pa) = manual_pa else {
            return CalibrationGateOutcome {
                allow_new_open: false,
                skip_tick: is_truly_flat,
                phase: if is_truly_flat { Some("warmup") } else { None },
                note: None,
                backfill: None,
            };
        };
        if pa.minutes < WARMUP_MIN_MINUTES as f64 {
            if is_truly_flat {
                return CalibrationGateOutcome {
                    allow_new_open: false,
                    skip_tick: true,
                    phase: Some("warmup"),
                    note: Some(format!("预热 {:.0}/{}m", pa.minutes, WARMUP_MIN_MINUTES)),
                    backfill: None,
                };
            }
            apply_holding_threshold_fallback(live_params, base_params);
            return CalibrationGateOutcome {
                allow_new_open: false,
                skip_tick: false,
                phase: None,
                note: None,
                backfill: None,
            };
        }

        live_params.midline_bps = pa.midline;
        live_params.upper_bps = pa.upper;
        live_params.lower_bps = pa.lower;
        let backfill = Some((pa.midline, pa.upper, pa.lower));

        if pa.upper < min_up || pa.lower < min_lo {
            if is_truly_flat {
                return CalibrationGateOutcome {
                    allow_new_open: false,
                    skip_tick: true,
                    phase: Some("watching"),
                    note: Some(format!(
                        "扣费净空间不足（上轨 {:.1} / 下轨 {:.1} bps，门槛 {:.1} / {:.1}）",
                        pa.upper, pa.lower, min_up, min_lo
                    )),
                    backfill,
                };
            }
            apply_holding_threshold_fallback(live_params, base_params);
            return CalibrationGateOutcome {
                allow_new_open: false,
                skip_tick: false,
                phase: None,
                note: None,
                backfill,
            };
        }

        CalibrationGateOutcome {
            allow_new_open: true,
            skip_tick: false,
            phase: None,
            note: None,
            backfill,
        }
    } else if let Some((m, u, l)) = calibrated_override {
        live_params.midline_bps = m;
        live_params.upper_bps = u;
        live_params.lower_bps = l;
        if !is_truly_flat && (u < min_up || l < min_lo) {
            apply_holding_threshold_fallback(live_params, base_params);
            return CalibrationGateOutcome {
                allow_new_open: false,
                skip_tick: false,
                phase: None,
                note: None,
                backfill: None,
            };
        }
        CalibrationGateOutcome {
            allow_new_open: true,
            skip_tick: false,
            phase: None,
            note: None,
            backfill: None,
        }
    } else if !is_truly_flat {
        apply_holding_threshold_fallback(live_params, base_params);
        CalibrationGateOutcome {
            allow_new_open: false,
            skip_tick: false,
            phase: None,
            note: None,
            backfill: None,
        }
    } else {
        CalibrationGateOutcome {
            allow_new_open: false,
            skip_tick: true,
            phase: Some("warmup"),
            note: Some("预热未满，等待标定完成".to_string()),
            backfill: None,
        }
    }
}

/// Main event-driven async loop for a `"spread"` strategy instance.
pub(crate) async fn run_spread_loop(ctx: SpreadLoopCtx) {
    let owner = format!("strategy:{}", ctx.id);
    let mut signal_engine = SpreadSignalEngine::new();
    let mut market_rx = ctx.realtime.subscribe_events();

    // Shared monitored pair list for the decoupled 1s BBO sampler task.
    let monitored_pairs: MonitoredPairs =
        Arc::new(RwLock::new(Vec::new()));
    let sampler_handle = spawn_bbo_sampler_task(
        Arc::clone(&monitored_pairs),
        Arc::clone(&ctx.realtime),
        Arc::clone(&ctx.auto_pool),
        Arc::clone(&ctx.cancel_flag),
        Arc::clone(&ctx.cancel_notify),
    );

    // Low-frequency Auto pool cache (refreshed every POOL_SYNC_INTERVAL_MS).
    let mut cached_candidates: Vec<CommonSymbolRank> = Vec::new();
    let mut last_pool_sync_ms: i64 = 0;
    let mut last_rank_ms: i64 = 0;
    let mut last_patrol_matched_ms: i64 = 0;
    let mut last_selected_base: Option<String> = None;
    let mut prewarmed_pairs: HashSet<(String, String)> = HashSet::new();
    let mut watched_a: Option<(String, String)> = None;
    let mut watched_b: Option<(String, String)> = None;
    let mut first_tick = true;
    let mut next_wake = Duration::from_millis(ctx.eval_interval_ms.clamp(20, 500));

    loop {
        if ctx.cancel_flag.load(Ordering::Acquire) {
            break;
        }

        if first_tick {
            first_tick = false;
        } else {
            let keep_running = wait_for_next_event(
                &ctx.cancel_notify,
                &mut market_rx,
                watched_a.as_ref(),
                watched_b.as_ref(),
                next_wake,
            )
            .await;
            if !keep_running || ctx.cancel_flag.load(Ordering::Acquire) {
                break;
            }
        }

        // Default fallback wake interval for the next iteration.
        next_wake = Duration::from_millis(ctx.eval_interval_ms.clamp(20, 500));

        let Some(inst) = ({
            let g = ctx.slots.read().unwrap_or_else(|e| e.into_inner());
            g.get(&ctx.id).map(|s| s.instance.clone())
        }) else {
            break;
        };

        if !inst.enabled {
            break;
        }

        let now = now_ms();
        let is_auto = inst.mode == "auto";
        let live_fee_a = ctx
            .accounts
            .lookup_account_taker_fee_bps(&inst.leg_a.account_id)
            .unwrap_or(inst.params.fee_bps_a);
        let live_fee_b = ctx
            .accounts
            .lookup_account_taker_fee_bps(&inst.leg_b.account_id)
            .unwrap_or(inst.params.fee_bps_b);
        let fee_total = live_fee_a + live_fee_b;

        // Resolve active legs + unified 30m warmup & calibration backfill.
        let mut calibrated_override: Option<(f64, f64, f64)> = None;

        let (leg_a, leg_b, base_symbol) = if is_auto {
            // Refresh pinned candidate pool on 20s cadence or on first tick.
            if cached_candidates.is_empty() || now - last_pool_sync_ms >= POOL_SYNC_INTERVAL_MS {
                cached_candidates = ctx.auto_pool.sync_pinned_pool(
                    &owner,
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                    inst.params.max_price_diff_bps,
                    inst.params.auto_pool_size,
                );
                last_pool_sync_ms = now;
                let pairs: Vec<(String, String, String, String)> = cached_candidates
                    .iter()
                    .map(|c| {
                        (
                            inst.leg_a.exchange_id.clone(),
                            c.symbol_a.clone(),
                            inst.leg_b.exchange_id.clone(),
                            c.symbol_b.clone(),
                        )
                    })
                    .collect();
                *monitored_pairs.write().unwrap_or_else(|e| e.into_inner()) = pairs;
            }

            let current_active = inst
                .active_symbol
                .clone()
                .or_else(|| last_selected_base.clone());

            // Authoritative dual-leg position & unresolved order check (IRON LOCK).
            let has_pos_or_pending = if let Some(ref active_base) = current_active {
                if let Some(cand) = cached_candidates
                    .iter()
                    .find(|c| c.base_symbol == *active_base)
                {
                    let qa = ctx
                        .accounts
                        .position_qty(&inst.leg_a.account_id, &cand.symbol_a);
                    let qb = ctx
                        .accounts
                        .position_qty(&inst.leg_b.account_id, &cand.symbol_b);
                    let has_active_ord = has_active_orders_for_pair(
                        &ctx.orders,
                        &inst.leg_a.account_id,
                        &cand.symbol_a,
                        &inst.leg_b.account_id,
                        &cand.symbol_b,
                    );
                    if qa.abs() <= POS_EPS && qb.abs() <= POS_EPS && !has_active_ord {
                        // Auto-clear stale active_round when real dual-leg positions are flat.
                        ctx.rounds.clear_active(&ctx.id);
                        false
                    } else {
                        true
                    }
                } else {
                    ctx.rounds.active_round(&ctx.id).is_some()
                }
            } else {
                false
            };

            let active_in_cooldown = current_active
                .as_deref()
                .is_some_and(|sym| ctx.cooldown_guard.is_symbol_cooled_down(&ctx.id, sym, now));

            let chosen_base = if has_pos_or_pending
                || !should_recompute_auto_rank(
                    last_rank_ms,
                    now,
                    current_active.as_deref(),
                    active_in_cooldown,
                )
            {
                current_active.clone()
            } else {
                let analysis = ctx.auto_pool.analyze_pool(
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                    &cached_candidates,
                    fee_total,
                    inst.params.auto_min_upper_bps,
                    inst.params.auto_min_lower_bps,
                );
                last_rank_ms = now;
                let picked = select_active_symbol(
                    current_active.as_deref(),
                    false,
                    &analysis,
                    |sym| ctx.cooldown_guard.is_symbol_cooled_down(&ctx.id, sym, now),
                );
                if let Some(ref sym) = picked
                    && let Some(entry) = analysis.entries.iter().find(|e| e.symbol == *sym)
                    && let (Some(m), Some(u), Some(l)) = (entry.midline_bps, entry.upper_bps, entry.lower_bps)
                {
                    calibrated_override = Some((m, u, l));
                }
                if picked.is_none() {
                    let max_mins = analysis
                        .entries
                        .iter()
                        .map(|e| e.minutes)
                        .fold(0.0f64, f64::max);
                    update_runtime_phase(
                        &ctx,
                        now,
                        "warmup",
                        Some(format!(
                            "预热 {:.0}/{}m（监控 {} 币种，就绪 {}，达标 {}）",
                            max_mins.min(WARMUP_MIN_MINUTES as f64),
                            WARMUP_MIN_MINUTES,
                            analysis.total_pool,
                            analysis.ready_count,
                            analysis.qualified_count
                        )),
                        None,
                    );
                    continue;
                }
                picked
            };

            let Some(base) = chosen_base else {
                continue;
            };
            let Some(cand) = cached_candidates.iter().find(|c| c.base_symbol == base) else {
                continue;
            };

            let pair_key = AutoPool::pair_key(
                &inst.leg_a.exchange_id,
                &cand.symbol_a,
                &inst.leg_b.exchange_id,
                &cand.symbol_b,
            );
            if calibrated_override.is_none() {
                let pa = ctx.auto_pool.analyze_pair(&pair_key, fee_total);
                if pa.minutes >= WARMUP_MIN_MINUTES as f64 {
                    calibrated_override = Some((pa.midline, pa.upper, pa.lower));
                }
            }

            let symbol_changed = last_selected_base.as_deref() != Some(base.as_str());
            if symbol_changed {
                last_selected_base = Some(base.clone());
                signal_engine.reset_arm();
            }
            backfill_slot_calibration(&ctx, Some(base.clone()), calibrated_override, symbol_changed);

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
                base,
            )
        } else {
            ctx.realtime.replace_wanted_for(
                &owner,
                vec![
                    (inst.leg_a.exchange_id.clone(), inst.leg_a.symbol.clone()),
                    (inst.leg_b.exchange_id.clone(), inst.leg_b.symbol.clone()),
                ],
            );
            let manual_pair = vec![(
                inst.leg_a.exchange_id.clone(),
                inst.leg_a.symbol.clone(),
                inst.leg_b.exchange_id.clone(),
                inst.leg_b.symbol.clone(),
            )];
            {
                let mut g = monitored_pairs.write().unwrap_or_else(|e| e.into_inner());
                if *g != manual_pair {
                    *g = manual_pair;
                }
            }
            (
                inst.leg_a.clone(),
                inst.leg_b.clone(),
                inst.leg_a.symbol.clone(),
            )
        };

        watched_a = Some((leg_a.exchange_id.clone(), leg_a.symbol.clone()));
        watched_b = Some((leg_b.exchange_id.clone(), leg_b.symbol.clone()));

        // Authoritative dual-leg positions from AccountManager (never stale RoundTracker).
        let signed_pos_a = ctx.accounts.position_qty(&leg_a.account_id, &leg_a.symbol);
        let signed_pos_b = ctx.accounts.position_qty(&leg_b.account_id, &leg_b.symbol);
        let has_active_ord = has_active_orders_for_pair(
            &ctx.orders,
            &leg_a.account_id,
            &leg_a.symbol,
            &leg_b.account_id,
            &leg_b.symbol,
        );
        let is_truly_flat =
            signed_pos_a.abs() <= POS_EPS && signed_pos_b.abs() <= POS_EPS && !has_active_ord;
        if is_truly_flat {
            ctx.rounds.clear_active(&ctx.id);
        }

        // Non-blocking leverage prewarm once per (symbol_a, symbol_b) lock.
        let ins_a = ctx.catalog.get_exact(&leg_a.exchange_id, &leg_a.symbol);
        let ins_b = ctx.catalog.get_exact(&leg_b.exchange_id, &leg_b.symbol);
        let step_a = ins_a.as_ref().and_then(|i| i.step_size).unwrap_or(0.0);
        let step_b = ins_b.as_ref().and_then(|i| i.step_size).unwrap_or(0.0);
        let min_ntl_a = ins_a.as_ref().and_then(|i| i.min_notional).unwrap_or(0.0);
        let min_ntl_b = ins_b.as_ref().and_then(|i| i.min_notional).unwrap_or(0.0);
        let max_lev_a = ins_a.as_ref().and_then(|i| i.max_leverage);
        let max_lev_b = ins_b.as_ref().and_then(|i| i.max_leverage);
        let (target_lev_a, target_lev_b) =
            resolve_leg_leverages(&inst.params, &inst.mode, max_lev_a, max_lev_b);

        let prewarm_key = (leg_a.symbol.clone(), leg_b.symbol.clone());
        if !inst.record_only && prewarmed_pairs.insert(prewarm_key) {
            let exec = Arc::clone(&ctx.execution);
            let acc_a = leg_a.account_id.clone();
            let sym_a = leg_a.symbol.clone();
            let acc_b = leg_b.account_id.clone();
            let sym_b = leg_b.symbol.clone();
            tokio::spawn(async move {
                let _ = exec
                    .ensure_leverage(&acc_a, &sym_a, target_lev_a.round().max(1.0) as u32)
                    .await;
                let _ = exec
                    .ensure_leverage(&acc_b, &sym_b, target_lev_b.round().max(1.0) as u32)
                    .await;
            });
        }

        // Zero-copy order-book lookup via get_book_arc.
        let Some(book_a) = ctx
            .realtime
            .get_book_arc(&(leg_a.exchange_id.clone(), leg_a.symbol.clone()))
        else {
            update_runtime_phase(&ctx, now, "waiting_book", Some("等待 A 腿盘口".into()), None);
            continue;
        };
        let Some(book_b) = ctx
            .realtime
            .get_book_arc(&(leg_b.exchange_id.clone(), leg_b.symbol.clone()))
        else {
            update_runtime_phase(&ctx, now, "waiting_book", Some("等待 B 腿盘口".into()), None);
            continue;
        };
        let Some(quote) = SpreadQuote::from_books(&book_a, &book_b) else {
            update_runtime_phase(&ctx, now, "waiting_book", Some("盘口无效或交叉".into()), None);
            continue;
        };

        let pair_key = AutoPool::pair_key(
            &leg_a.exchange_id,
            &leg_a.symbol,
            &leg_b.exchange_id,
            &leg_b.symbol,
        );

        if inst.record_only {
            let pa = ctx.auto_pool.analyze_pair(&pair_key, fee_total);
            update_runtime_phase(
                &ctx,
                now,
                "recording",
                Some(format!(
                    "仅记录模式（预热 {:.0}/{}m · 中线溢价 {:.2} bps）",
                    pa.minutes.min(WARMUP_MIN_MINUTES as f64),
                    WARMUP_MIN_MINUTES,
                    quote.mid_premium_bps
                )),
                None,
            );
            continue;
        }

        // Unified 30m warmup + net-of-fee calibration backfill + position-safe threshold gate.
        let mut live_params = inst.params.clone();
        live_params.fee_bps_a = live_fee_a;
        live_params.fee_bps_b = live_fee_b;

        let manual_pa = if !is_auto {
            Some(ctx.auto_pool.analyze_pair(&pair_key, fee_total))
        } else {
            None
        };
        let gate = resolve_live_calibration_gate(
            is_auto,
            is_truly_flat,
            manual_pa.as_ref(),
            calibrated_override,
            &inst.params,
            &mut live_params,
        );
        if let Some(cal) = gate.backfill {
            backfill_slot_calibration(&ctx, None, Some(cal), false);
        }
        if gate.skip_tick {
            if let Some(phase) = gate.phase {
                update_runtime_phase(&ctx, now, phase, gate.note, None);
            }
            continue;
        }
        let allow_new_open = gate.allow_new_open;

        if let Err(stale_reason) = check_book_freshness(&ctx.realtime, &leg_a, &leg_b, now) {
            update_runtime_phase(&ctx, now, "stale_book", Some(stale_reason), None);
            continue;
        }

        // Snapshot dedup: never send twice on the exact same (book_a.ts, book_b.ts).
        if ctx
            .cooldown_guard
            .is_duplicate_book_snapshot(&ctx.id, &pair_key, book_a.ts, book_b.ts)
        {
            continue;
        }

        // Passive holding imbalance / orphan patrol: catches liquidation, ADL, external
        // manual closes, or restarted single-leg / same-direction exposure before signaling.
        if !inst.record_only
            && !has_active_ord
            && should_run_holding_patrol(now, last_patrol_matched_ms)
            && !ctx.orders.has_unresolved_for(&leg_a.account_id, &leg_a.symbol)
            && !ctx.orders.has_unresolved_for(&leg_b.account_id, &leg_b.symbol)
        {
            let mid_a = book_a
                .bids
                .first()
                .zip(book_a.asks.first())
                .map(|(b, a)| 0.5 * (b.0 + a.0))
                .unwrap_or(0.0);
            let mid_b = book_b
                .bids
                .first()
                .zip(book_b.asks.first())
                .map(|(b, a)| 0.5 * (b.0 + a.0))
                .unwrap_or(0.0);
            if let Some(imbalance_kind) = detect_holding_imbalance(
                signed_pos_a,
                signed_pos_b,
                step_a,
                step_b,
                min_ntl_a,
                min_ntl_b,
                mid_a,
                mid_b,
            ) {
                let _round_guard = ctx.round_lock.lock().await;
                if ctx.cancel_flag.load(Ordering::Acquire) {
                    break;
                }
                update_runtime_phase(
                    &ctx,
                    now_ms(),
                    "rescuing",
                    Some(format!("持仓巡检发现异常敞口（{imbalance_kind}），正在核验与救援")),
                    None,
                );
                let rescue_tol = step_a.max(step_b).max(1e-6);
                let rescue_res = ctx
                    .rescue
                    .rescue_full(
                        &ctx.id,
                        &leg_a,
                        &leg_b,
                        mid_a,
                        mid_b,
                        inst.params.hedge_slippage_bps,
                        rescue_tol,
                        RescueContext {
                            step_a,
                            step_b,
                            min_notional_a: min_ntl_a,
                            min_notional_b: min_ntl_b,
                            leverage_a: target_lev_a,
                            leverage_b: target_lev_b,
                            last_trade_ts_ms: 0,
                            grace_ms: 0,
                            is_open_trade: false,
                            fee_bps_a: live_fee_a,
                            fee_bps_b: live_fee_b,
                            book_a: Some((*book_a).clone()),
                            book_b: Some((*book_b).clone()),
                        },
                    )
                    .await;
                match rescue_res.action {
                    RescueAction::AlreadyMatched => {
                        // REST two-shot confirmed hedged (e.g. transient WS flash-0); cool down
                        // passive patrol for 5s without blocking normal closes or post-trade rescue.
                        last_patrol_matched_ms = now_ms();
                    }
                    RescueAction::Failed => {
                        pause_strategy_for_rescue_failure(&ctx, now_ms(), rescue_res.detail);
                        break;
                    }
                    _ => {
                        let _ = ctx.events_tx.send(StrategyEvent::Alert {
                            strategy_id: ctx.id.clone(),
                            level: "warn".to_string(),
                            message: format!(
                                "持仓巡检救援完成（{imbalance_kind}）：{}",
                                rescue_res.detail
                            ),
                            ts: now_ms(),
                        });
                        update_runtime_phase(
                            &ctx,
                            now_ms(),
                            "watching",
                            Some(rescue_res.detail),
                            None,
                        );
                        continue;
                    }
                }
            }
        }

        // Full multi-level marginal-profit depth-walking signal evaluation.
        let sig_opt = signal_engine.evaluate_with_books(
            &book_a,
            &book_b,
            &live_params,
            signed_pos_a,
            signed_pos_b,
            step_a,
            step_b,
            min_ntl_a,
            min_ntl_b,
            max_lev_a,
            max_lev_b,
            now,
        );

        // Refine next wake timer from pending persist / cooldown timers.
        if let Some(p_ms) = signal_engine.pending_persist_ms(&live_params, now) {
            next_wake = next_wake.min(Duration::from_millis(p_ms.max(10)));
        }
        if let Some(c_ms) = signal_engine.pending_cooldown_ms(&live_params, now) {
            next_wake = next_wake.min(Duration::from_millis(c_ms.max(10)));
        }

        let Some(sig) = sig_opt else {
            update_runtime_phase(
                &ctx,
                now,
                "watching",
                Some(format!(
                    "监控中（中线 {:.1} · 上轨 {:.1} / 下轨 {:.1} · 卖A买B {:.1} / 买A卖B {:.1} bps）",
                    live_params.midline_bps,
                    live_params.upper_bps,
                    live_params.lower_bps,
                    quote.sell_a_buy_b_bps,
                    quote.buy_a_sell_b_bps
                )),
                None,
            );
            continue;
        };

        // Position safety exemption: when warmup is incomplete or net space is below threshold,
        // strictly block new opens/adds while allowing reduce_only closes to execute normally.
        if !allow_new_open && !sig.is_close {
            update_runtime_phase(
                &ctx,
                now,
                "watching",
                Some("持仓中（预热未满或净空间不足，仅允许平仓）".to_string()),
                None,
            );
            continue;
        }

        // Check tiered cooldown pauses before opening (reduce_only closes bypass margin/strategy pause).
        if !sig.is_close
            && let Some(pause_reason) = ctx.cooldown_guard.active_pause_reason(
                &ctx.id,
                &leg_a.exchange_id,
                &leg_b.exchange_id,
                &leg_a.account_id,
                &leg_b.account_id,
                now,
            )
        {
            update_runtime_phase(&ctx, now, "cooldown", Some(pause_reason), None);
            continue;
        }

        // Pre-trade account & 账户 WS health check (strict for opens/adds; closes bypass WS/snapshot gate).
        if let Err(reason) =
            check_account_health(&ctx.accounts, &ctx.orders, &leg_a, &leg_b, !sig.is_close)
        {
            update_runtime_phase(
                &ctx,
                now,
                "paused_guard",
                Some(reason.clone()),
                Some(reason),
            );
            continue;
        }

        // Pre-open dual-leg available margin sufficiency check (closes strictly bypass).
        if !sig.is_close {
            let avail_a = ctx
                .accounts
                .get_live(&leg_a.account_id)
                .and_then(|l| l.available_usd);
            let avail_b = ctx
                .accounts
                .get_live(&leg_b.account_id)
                .and_then(|l| l.available_usd);
            if let Err(reason) = check_open_margin_sufficiency(
                avail_a,
                avail_b,
                sig.qty_a.max(sig.qty_b),
                sig.ref_px_a,
                sig.ref_px_b,
                target_lev_a,
                target_lev_b,
            ) {
                update_runtime_phase(&ctx, now, "paused_guard", Some(reason), None);
                continue;
            }
        }

        // 60s opening rate guard (reserves 15% for reduce_only & rescue).
        if !sig.is_close {
            let max_rpm_a = deun_venues::find_public_venue(&leg_a.exchange_id)
                .and_then(|v| v.capabilities().max_orders_per_min);
            let max_rpm_b = deun_venues::find_public_venue(&leg_b.exchange_id)
                .and_then(|v| v.capabilities().max_orders_per_min);
            if let Err(reason) = ctx
                .rate_guard
                .allow_open(&leg_a.account_id, max_rpm_a, 1, now)
                .and_then(|_| {
                    ctx.rate_guard
                        .allow_open(&leg_b.account_id, max_rpm_b, 1, now)
                })
            {
                update_runtime_phase(&ctx, now, "rate_limited", Some(reason), None);
                continue;
            }
        }

        // Acquire per-strategy round exclusive lock before dispatching orders.
        let _round_guard = ctx.round_lock.lock().await;
        if ctx.cancel_flag.load(Ordering::Acquire) {
            break;
        }

        // Align leverage on both legs before opening (0ms on cache hit).
        if !sig.is_close {
            let (lev_res_a, lev_res_b) = tokio::join!(
                ctx.execution.ensure_leverage(
                    &leg_a.account_id,
                    &leg_a.symbol,
                    target_lev_a.round().max(1.0) as u32
                ),
                ctx.execution.ensure_leverage(
                    &leg_b.account_id,
                    &leg_b.symbol,
                    target_lev_b.round().max(1.0) as u32
                )
            );
            let err_a = lev_res_a.err().map(|e| (e.reject_reason(), e.to_string()));
            let err_b = lev_res_b.err().map(|e| (e.reject_reason(), e.to_string()));
            if let Some((any_tiered, err_summary)) = handle_leverage_errors(
                &ctx.cooldown_guard,
                &ctx.id,
                &leg_a,
                &leg_b,
                &base_symbol,
                err_a.as_ref().map(|(r, m)| (*r, m.as_str())),
                err_b.as_ref().map(|(r, m)| (*r, m.as_str())),
                is_auto,
                now_ms(),
            ) {
                if any_tiered {
                    update_runtime_phase(&ctx, now_ms(), "cooldown", Some(err_summary), None);
                } else {
                    update_runtime_phase(
                        &ctx,
                        now_ms(),
                        "watching",
                        Some(format!("杠杆对齐失败（已跳过本轮）：{err_summary}")),
                        Some(err_summary),
                    );
                }
                continue;
            }
        }

        // Mark this book snapshot as sent to prevent duplicate triggers on the same tick.
        ctx.cooldown_guard
            .mark_book_snapshot_sent(&ctx.id, &pair_key, book_a.ts, book_b.ts);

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
            quantity: sig.qty_a,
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
            quantity: sig.qty_b,
            price: Some(sig.limit_px_b),
            client_order_id: None,
            reduce_only: sig.is_close,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
        };

        let (raw_a, raw_b) = tokio::join!(
            ctx.execution.place_order(req_a, &origin),
            ctx.execution.place_order(req_b, &origin)
        );

        // Concurrently settle any non-terminal orders (Lighter / RH Lighter / Arcus / Ondo Perps).
        let (res_a, res_b) = tokio::join!(
            settle_if_needed(&ctx, &leg_a.account_id, raw_a),
            settle_if_needed(&ctx, &leg_b.account_id, raw_b)
        );
        let last_trade_ts_ms = now_ms();

        let tol = (step_a.max(step_b) * 0.5).max(1e-9);
        let rescue_ctx = RescueContext {
            step_a,
            step_b,
            min_notional_a: min_ntl_a,
            min_notional_b: min_ntl_b,
            leverage_a: target_lev_a,
            leverage_b: target_lev_b,
            last_trade_ts_ms,
            grace_ms: ctx.rescue_grace_ms,
            is_open_trade: !sig.is_close,
            fee_bps_a: live_fee_a,
            fee_bps_b: live_fee_b,
            book_a: Some((*book_a).clone()),
            book_b: Some((*book_b).clone()),
        };

        let needs_verify = leg_needs_rest_verify(&res_a) || leg_needs_rest_verify(&res_b);

        match (&res_a, &res_b) {
            (Ok(ord_a), Ok(ord_b)) if !needs_verify => {
                // STRICTLY use real filled_quantity (NEVER fall back to ord.quantity).
                let fill_a = real_filled_qty(ord_a);
                let fill_b = real_filled_qty(ord_b);

                // Case 1: Both legs 0 real fill (e.g. dual IOC Canceled).
                if fill_a <= tol && fill_b <= tol {
                    let triggered_cd = ctx.cooldown_guard.record_ioc_zero_fill(
                        &ctx.id,
                        inst.params.cooldown_sec,
                        now_ms(),
                    );
                    let note = if triggered_cd {
                        format!(
                            "连续 3 次 IOC 零成交，进入 {:.0}s 冷却",
                            inst.params.cooldown_sec.max(1.0)
                        )
                    } else {
                        "双腿 IOC 零成交（未计入轮次）".to_string()
                    };
                    update_runtime_phase(
                        &ctx,
                        now_ms(),
                        if triggered_cd { "cooldown" } else { "watching" },
                        Some(note),
                        None,
                    );
                    continue;
                }

                // Case 2: Imbalanced fills (or full close where either leg left residual).
                let imbalanced = if sig.is_full_close {
                    (sig.qty_a - fill_a).abs() > tol || (sig.qty_b - fill_b).abs() > tol
                } else {
                    (fill_a - fill_b).abs() > tol
                };

                if imbalanced {
                    let rescue_res = ctx
                        .rescue
                        .rescue_full(
                            &ctx.id,
                            &leg_a,
                            &leg_b,
                            sig.ref_px_a,
                            sig.ref_px_b,
                            inst.params.hedge_slippage_bps,
                            tol,
                            rescue_ctx,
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
                        message: format!(
                            "单腿/不对称成交（A={fill_a:.6}, B={fill_b:.6}）：{}",
                            rescue_res.detail
                        ),
                        ts: now_ms(),
                    });
                    if rescue_res.action == RescueAction::Failed {
                        pause_strategy_for_rescue_failure(&ctx, now_ms(), rescue_res.detail);
                        break;
                    }
                    if rescue_res.action != RescueAction::CarryMicroImbalance {
                        ctx.cooldown_guard.trigger_rescue_cooldown(
                            &ctx.id,
                            inst.params.cooldown_sec,
                            now_ms(),
                        );
                    }
                }

                // Record only the real matched quantity into RoundTracker.
                let matched_qty = fill_a.min(fill_b);
                ctx.cooldown_guard.reset_ioc_zero_streak(&ctx.id);
                if matched_qty > tol {
                    let px_a = ord_a.average_fill_price.unwrap_or(sig.ref_px_a);
                    let px_b = ord_b.average_fill_price.unwrap_or(sig.ref_px_b);
                    if sig.is_close {
                        if let Some(rec) = ctx.rounds.record_close(
                            &ctx.id,
                            matched_qty,
                            px_a,
                            px_b,
                            live_fee_a,
                            live_fee_b,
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
                            live_fee_a,
                            live_fee_b,
                            now_ms(),
                        );
                        // For isolated-margin-only venues (e.g. Entropy), top up isolated margin
                        // from free collateral while preserving margin needed for remaining add-ons.
                        let eff_lev_a = target_lev_a.max(1.0);
                        let total_cap_usd = if inst.params.margin_per_leg_usd > 0.0 {
                            inst.params.margin_per_leg_usd * eff_lev_a
                        } else {
                            inst.params.max_notional_usd.max(0.0)
                        };
                        let after_notional_a =
                            ctx.accounts.position_qty(&leg_a.account_id, &leg_a.symbol).abs()
                                * px_a;
                        let remaining_open_frac = if total_cap_usd > 0.0 {
                            (1.0 - after_notional_a / total_cap_usd).clamp(0.0, 1.0)
                        } else {
                            0.0
                        };
                        let legs_meta = [
                            (
                                &leg_a,
                                sig.direction == SpreadDirection::LongAShortB,
                                target_lev_a,
                            ),
                            (
                                &leg_b,
                                sig.direction == SpreadDirection::ShortALongB,
                                target_lev_b,
                            ),
                        ];
                        for (leg, is_buy, lev) in legs_meta {
                            let is_iso_only = deun_venues::find_public_venue(&leg.exchange_id)
                                .is_some_and(|v| v.capabilities().isolated_margin_only);
                            if !is_iso_only {
                                continue;
                            }
                            if let Some(avail) = ctx
                                .accounts
                                .get_live(&leg.account_id)
                                .and_then(|l| l.available_usd)
                            {
                                let top_up = isolated_margin_top_up_usd(
                                    avail,
                                    remaining_open_frac,
                                    total_cap_usd,
                                    lev,
                                    2.0,
                                );
                                if top_up >= 1.0 {
                                    match ctx
                                        .execution
                                        .update_isolated_margin(
                                            &leg.account_id,
                                            &leg.symbol,
                                            is_buy,
                                            top_up,
                                        )
                                        .await
                                    {
                                        Ok(()) => {
                                            tracing::info!(
                                                strategy_id = %ctx.id,
                                                account_id = %leg.account_id,
                                                symbol = %leg.symbol,
                                                top_up_usd = top_up,
                                                "auto topped up isolated margin for isolated_margin_only venue"
                                            );
                                        }
                                        Err(e) => {
                                            tracing::warn!(
                                                strategy_id = %ctx.id,
                                                account_id = %leg.account_id,
                                                symbol = %leg.symbol,
                                                top_up_usd = top_up,
                                                error = %e,
                                                "auto isolated margin top-up failed (non-blocking)"
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }
                    let filled_legs = u64::from(fill_a > tol) + u64::from(fill_b > tol);
                    record_execution_success(&ctx, now_ms(), filled_legs);
                } else {
                    update_runtime_phase(
                        &ctx,
                        now_ms(),
                        "cooldown",
                        Some("单腿成交已触发救援闭环，进入策略冷却".to_string()),
                        None,
                    );
                }
            }
            _ => {
                // One or both legs failed, or remained Unresolved after wait_order_settled.
                let err_a = res_a.as_ref().err().map(|e| e.to_string());
                let err_b = res_b.as_ref().err().map(|e| e.to_string());

                let mut tiered_non_fatal = false;
                if let Err(ref ea) = res_a {
                    let k = ctx.cooldown_guard.handle_rejection(
                        &ctx.id,
                        &leg_a.exchange_id,
                        &leg_a.account_id,
                        &base_symbol,
                        ea.reject_reason(),
                        is_auto,
                        now_ms(),
                    );
                    if k != RejectionKind::Fatal {
                        tiered_non_fatal = true;
                    }
                }
                if let Err(ref eb) = res_b {
                    let k = ctx.cooldown_guard.handle_rejection(
                        &ctx.id,
                        &leg_b.exchange_id,
                        &leg_b.account_id,
                        &base_symbol,
                        eb.reject_reason(),
                        is_auto,
                        now_ms(),
                    );
                    if k != RejectionKind::Fatal {
                        tiered_non_fatal = true;
                    }
                }

                let both_pre_send_err = matches!(
                    (&res_a, &res_b),
                    (Err(ea), Err(eb)) if is_pre_send_error(ea) && is_pre_send_error(eb)
                );

                let err_msg = format!("双腿执行异常（A: {:?}, B: {:?}）", err_a, err_b);

                if !both_pre_send_err {
                    let rescue_res = ctx
                        .rescue
                        .rescue_full(
                            &ctx.id,
                            &leg_a,
                            &leg_b,
                            sig.ref_px_a,
                            sig.ref_px_b,
                            inst.params.hedge_slippage_bps,
                            tol,
                            rescue_ctx,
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
                    if rescue_res.action == RescueAction::Failed {
                        pause_strategy_for_rescue_failure(&ctx, now_ms(), rescue_res.detail);
                        break;
                    }
                    ctx.cooldown_guard.trigger_rescue_cooldown(
                        &ctx.id,
                        inst.params.cooldown_sec,
                        now_ms(),
                    );
                }

                // Tiered non-fatal rejections NEVER increment consecutive_failures.
                if tiered_non_fatal {
                    update_runtime_phase(
                        &ctx,
                        now_ms(),
                        "cooldown",
                        Some(format!("分级冷却中：{err_msg}")),
                        None,
                    );
                } else {
                    record_execution_failure(
                        &ctx,
                        now_ms(),
                        err_msg,
                        inst.params.max_consecutive_failures,
                    );
                }
            }
        }
    }

    ctx.auto_pool.clear_pinned(&owner);
    ctx.cancel_flag.store(true, Ordering::Release);
    ctx.cancel_notify.notify_waiters();
    let _ = sampler_handle.await;
}

/// Write calibrated `(midline, upper, lower)` and optional `active_symbol` back into
/// `slot.instance`, emitting `StrategyEvent::ViewUpdated` whenever any value changed.
fn backfill_slot_calibration(
    ctx: &SpreadLoopCtx,
    active_symbol: Option<String>,
    calibrated: Option<(f64, f64, f64)>,
    force_emit: bool,
) {
    let maybe_view = {
        let mut g = ctx.slots.write().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = g.get_mut(&ctx.id) else {
            return;
        };
        let mut changed = force_emit;
        if let Some(sym) = active_symbol
            && slot.instance.active_symbol.as_deref() != Some(sym.as_str())
        {
            slot.instance.active_symbol = Some(sym);
            changed = true;
        }
        if let Some((mid, up, lo)) = calibrated
            && ((slot.instance.params.midline_bps - mid).abs() > 1e-9
                || (slot.instance.params.upper_bps - up).abs() > 1e-9
                || (slot.instance.params.lower_bps - lo).abs() > 1e-9)
        {
            slot.instance.params.midline_bps = mid;
            slot.instance.params.upper_bps = up;
            slot.instance.params.lower_bps = lo;
            changed = true;
        }
        if changed {
            Some(slot_to_view(slot))
        } else {
            None
        }
    };
    if let Some(view) = maybe_view {
        let _ = ctx
            .events_tx
            .send(StrategyEvent::ViewUpdated(Box::new(view)));
    }
}

fn pause_strategy_for_rescue_failure(ctx: &SpreadLoopCtx, now: i64, detail: String) {
    let view = {
        let mut g = ctx.slots.write().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = g.get_mut(&ctx.id) else {
            return;
        };
        slot.instance.enabled = false;
        slot.runtime.last_eval_ms = Some(now);
        slot.runtime.last_error = Some(detail.clone());
        slot.runtime.status_phase = "paused_rescue".to_string();
        slot.runtime.status_note = Some(format!("救援失败已暂停策略：{detail}"));
        slot_to_view(slot)
    };
    let _ = ctx
        .events_tx
        .send(StrategyEvent::ViewUpdated(Box::new(view)));
}

fn is_alertable_guard_phase(phase: &str) -> bool {
    matches!(
        phase,
        "cooldown" | "paused_guard" | "stale_book" | "rate_limited"
    )
}

fn update_runtime_phase(
    ctx: &SpreadLoopCtx,
    now: i64,
    phase: &str,
    note: Option<String>,
    err: Option<String>,
) {
    let (maybe_view, maybe_alert) = {
        let mut g = ctx.slots.write().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = g.get_mut(&ctx.id) else {
            return;
        };
        let err_changed = err.is_some() && slot.runtime.last_error != err;
        let phase_changed =
            slot.runtime.status_phase != phase || slot.runtime.status_note != note;
        let alert_msg = if is_alertable_guard_phase(phase) && (phase_changed || err_changed) {
            let reason = err
                .clone()
                .or_else(|| note.clone())
                .unwrap_or_else(|| match phase {
                    "cooldown" => "策略进入冷却阶段".to_string(),
                    "paused_guard" => "策略触发账户保护暂停".to_string(),
                    "stale_book" => "盘口数据超时停更".to_string(),
                    "rate_limited" => "触发交易所限频保护".to_string(),
                    _ => phase.to_string(),
                });
            Some(reason)
        } else {
            None
        };
        slot.runtime.last_eval_ms = Some(now);
        slot.runtime.status_phase = phase.to_string();
        slot.runtime.status_note = note;
        if let Some(e) = err {
            slot.runtime.last_error = Some(e);
        }
        let view = if phase_changed || err_changed {
            Some(slot_to_view(slot))
        } else {
            None
        };
        (view, alert_msg)
    };
    if let Some(message) = maybe_alert {
        let _ = ctx.events_tx.send(StrategyEvent::Alert {
            strategy_id: ctx.id.clone(),
            level: "warn".to_string(),
            message,
            ts: now,
        });
    }
    if let Some(view) = maybe_view {
        let _ = ctx
            .events_tx
            .send(StrategyEvent::ViewUpdated(Box::new(view)));
    }
}

/// Pure cooldown gate for passive holding patrol after a REST-confirmed `AlreadyMatched`
/// (e.g. transient WS flash-0). Avoids hammering REST on every orderbook tick while never
/// blocking normal closes or post-trade rescue.
pub(crate) fn should_run_holding_patrol(now_ms: i64, last_matched_ms: i64) -> bool {
    last_matched_ms <= 0
        || now_ms.saturating_sub(last_matched_ms) >= PATROL_ALREADY_MATCHED_COOLDOWN_MS
}

/// Pure passive imbalance detector executed while holding positions before signal evaluation.
///
/// Returns:
/// - `Some("single_leg_naked")` when only one leg holds a position (`> POS_EPS`);
/// - `Some("same_direction_double")` when both legs hold positions in the same direction;
/// - `Some("imbalanced_exposure")` when opposite-direction legs have net excess `> max(step_a, step_b, 1e-6)`
///   AND excess notional on the heavy leg is `>= heavy_min_ntl` (avoids fighting `CarryMicroImbalance`);
/// - `None` when both flat, balanced, or intentionally carrying sub-min-notional micro-imbalance.
#[allow(clippy::too_many_arguments)]
pub(crate) fn detect_holding_imbalance(
    pos_a: f64,
    pos_b: f64,
    step_a: f64,
    step_b: f64,
    min_ntl_a: f64,
    min_ntl_b: f64,
    ref_px_a: f64,
    ref_px_b: f64,
) -> Option<&'static str> {
    let a_nz = pos_a.abs() > POS_EPS;
    let b_nz = pos_b.abs() > POS_EPS;
    if !a_nz && !b_nz {
        return None;
    }
    if a_nz != b_nz {
        return Some("single_leg_naked");
    }
    if pos_a * pos_b > 0.0 {
        return Some("same_direction_double");
    }
    let tol = step_a.max(step_b).max(1e-6);
    let excess = (pos_a + pos_b).abs();
    if excess <= tol {
        return None;
    }
    let (heavy_px, heavy_min_ntl) = if pos_a.abs() >= pos_b.abs() {
        (ref_px_a, min_ntl_a)
    } else {
        (ref_px_b, min_ntl_b)
    };
    if heavy_min_ntl > 0.0 && excess * heavy_px.max(0.0) + 1e-9 < heavy_min_ntl {
        return None;
    }
    Some("imbalanced_exposure")
}

/// Pre-open dual-leg available margin sufficiency check with 5% fee/slippage safety headroom.
/// Must ONLY be called when `!sig.is_close`; closing orders strictly bypass this check.
pub(crate) fn check_open_margin_sufficiency(
    avail_a: Option<f64>,
    avail_b: Option<f64>,
    qty: f64,
    price_a: f64,
    price_b: f64,
    lev_a: f64,
    lev_b: f64,
) -> Result<(), String> {
    let req_a = (qty.max(0.0) * price_a.max(0.0)) / lev_a.max(1.0) * 1.05;
    let req_b = (qty.max(0.0) * price_b.max(0.0)) / lev_b.max(1.0) * 1.05;
    let Some(a) = avail_a.filter(|v| v.is_finite()) else {
        return Err("A 腿可用保证金未知，暂不开仓".to_string());
    };
    if a + 1e-9 < req_a {
        return Err(format!(
            "A 腿可用保证金不足（可用 {:.2} USD < 需 {:.2} USD），暂不开仓",
            a, req_a
        ));
    }
    let Some(b) = avail_b.filter(|v| v.is_finite()) else {
        return Err("B 腿可用保证金未知，暂不开仓".to_string());
    };
    if b + 1e-9 < req_b {
        return Err(format!(
            "B 腿可用保证金不足（可用 {:.2} USD < 需 {:.2} USD），暂不开仓",
            b, req_b
        ));
    }
    Ok(())
}

/// Compute safe isolated-margin top-up (USD) for `isolated_margin_only` venues (e.g. Entropy)
/// after an open/add fill, keeping enough free balance reserved for remaining add-ons plus
/// a minimum safety buffer (`reserve_usd`). Returns `0.0` if `< 1.0` or non-finite.
pub(crate) fn isolated_margin_top_up_usd(
    available_usd: f64,
    remaining_open_frac: f64,
    total_cap_usd: f64,
    leverage: f64,
    reserve_usd: f64,
) -> f64 {
    if !available_usd.is_finite()
        || available_usd <= 0.0
        || !remaining_open_frac.is_finite()
        || !total_cap_usd.is_finite()
        || !leverage.is_finite()
        || !reserve_usd.is_finite()
    {
        return 0.0;
    }
    let frac = remaining_open_frac.clamp(0.0, 1.0);
    let lev = leverage.max(1.0);
    let future_margin_need = (total_cap_usd.max(0.0) * frac) / lev;
    let top_up = available_usd - future_margin_need - reserve_usd.max(0.0);
    if !top_up.is_finite() || top_up < 1.0 {
        0.0
    } else {
        (top_up * 100.0).floor() / 100.0
    }
}

fn record_execution_success(ctx: &SpreadLoopCtx, now: i64, count: u64) {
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

fn record_execution_failure(ctx: &SpreadLoopCtx, now: i64, err: String, max_failures: u32) {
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
            slot.runtime.status_note = Some(format!(
                "执行失败（第 {} 次）：{err}",
                slot.runtime.consecutive_failures
            ));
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

    #[test]
    fn auto_rank_throttle_skips_recompute_within_interval_and_triggers_on_cooldown() {
        let t0 = 1_000_000;
        assert!(should_recompute_auto_rank(0, t0, None, false));
        assert!(!should_recompute_auto_rank(
            t0,
            t0 + POOL_SYNC_INTERVAL_MS - 100,
            Some("BTC"),
            false
        ));
        assert!(should_recompute_auto_rank(
            t0,
            t0 + 100,
            Some("BTC"),
            true
        ));
        assert!(should_recompute_auto_rank(t0, t0 + 100, None, false));
        assert!(should_recompute_auto_rank(
            t0,
            t0 + POOL_SYNC_INTERVAL_MS,
            Some("BTC"),
            false
        ));
    }

    #[test]
    fn leverage_error_attribution_cools_down_only_failing_leg() {
        let guard = SpreadCooldownGuard::new();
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
        let now = 5_000_000;

        let out = handle_leverage_errors(
            &guard,
            "s-1",
            &leg_a,
            &leg_b,
            "BTC",
            None,
            Some((Some(RejectReason::RateLimited), "HTTP 429 Too Many Requests")),
            false,
            now,
        );
        let (tiered, msg) = out.expect("error summary");
        assert!(tiered);
        assert!(msg.contains("lighter"));
        assert!(guard
            .active_pause_reason("s-other", "hyperliquid", "arcus", "acc-a", "acc-c", now + 1000)
            .is_none());
        assert!(guard
            .active_pause_reason("s-other", "lighter", "arcus", "acc-c", "acc-d", now + 1000)
            .is_some());

        let guard2 = SpreadCooldownGuard::new();
        let out2 = handle_leverage_errors(
            &guard2,
            "s-2",
            &leg_a,
            &leg_b,
            "BTC",
            None,
            Some((Some(RejectReason::InsufficientMargin), "PerpMargin: insufficient margin")),
            false,
            now,
        );
        assert!(out2.expect("margin error").0);
        assert!(guard2
            .active_pause_reason("s-other", "hyperliquid", "arcus", "acc-a", "acc-c", now + 1000)
            .is_none());
        assert!(guard2
            .active_pause_reason("s-other", "hyperliquid", "arcus", "acc-b", "acc-c", now + 1000)
            .is_some());
    }

    #[test]
    fn holding_position_exempts_warmup_and_threshold_gates_for_close_only() {
        use crate::spread::config::PremiumAnalysis;
        let base = SpreadParams {
            midline_bps: 2.0,
            upper_bps: 0.0,
            lower_bps: 0.0,
            auto_min_upper_bps: 8.0,
            auto_min_lower_bps: 6.0,
            ..SpreadParams::default()
        };

        // 1) Manual + flat + <30m warmup -> skip_tick with warmup phase
        let pa_warmup = PremiumAnalysis {
            samples: 10,
            minutes: 5.0,
            midline: 0.0,
            upper: 0.0,
            lower: 0.0,
            trigger_per_day: vec![],
            warnings: vec![],
        };
        let mut live = base.clone();
        let g = resolve_live_calibration_gate(false, true, Some(&pa_warmup), None, &base, &mut live);
        assert!(g.skip_tick);
        assert!(!g.allow_new_open);
        assert_eq!(g.phase, Some("warmup"));

        // 2) Manual + holding + <30m warmup -> NOT skipped, allow_new_open=false, fallback upper/lower > 0
        let mut live = base.clone();
        let g = resolve_live_calibration_gate(false, false, Some(&pa_warmup), None, &base, &mut live);
        assert!(!g.skip_tick);
        assert!(!g.allow_new_open);
        assert!((live.midline_bps - 2.0).abs() < 1e-9);
        assert!((live.upper_bps - 8.0).abs() < 1e-9);
        assert!((live.lower_bps - 6.0).abs() < 1e-9);

        // 3) Manual + holding + >=30m but net space below threshold -> NOT skipped, allow_new_open=false
        let pa_low = PremiumAnalysis {
            samples: 40,
            minutes: 35.0,
            midline: 1.5,
            upper: -2.0,
            lower: 4.0,
            trigger_per_day: vec![],
            warnings: vec![],
        };
        let mut live = base.clone();
        let g = resolve_live_calibration_gate(false, false, Some(&pa_low), None, &base, &mut live);
        assert!(!g.skip_tick);
        assert!(!g.allow_new_open);
        assert!((live.midline_bps - 1.5).abs() < 1e-9);
        assert!((live.upper_bps - 8.0).abs() < 1e-9); // <=0 fallback
        assert!((live.lower_bps - 4.0).abs() < 1e-9); // positive kept

        // 4) Auto + holding + no calibrated_override -> NOT skipped, allow_new_open=false, fallback applied
        let mut live = base.clone();
        let g = resolve_live_calibration_gate(true, false, None, None, &base, &mut live);
        assert!(!g.skip_tick);
        assert!(!g.allow_new_open);
        assert!((live.upper_bps - 8.0).abs() < 1e-9);
        assert!((live.lower_bps - 6.0).abs() < 1e-9);

        // 5) Auto + holding + calibrated_override below threshold -> NOT skipped, allow_new_open=false
        let mut live = base.clone();
        let g = resolve_live_calibration_gate(true, false, None, Some((1.0, 3.0, 0.0)), &base, &mut live);
        assert!(!g.skip_tick);
        assert!(!g.allow_new_open);
        assert!((live.upper_bps - 3.0).abs() < 1e-9);
        assert!((live.lower_bps - 6.0).abs() < 1e-9);

        // 6) Auto + holding + calibrated_override passes threshold -> allow_new_open=true
        let mut live = base.clone();
        let g = resolve_live_calibration_gate(true, false, None, Some((1.0, 12.0, 10.0)), &base, &mut live);
        assert!(!g.skip_tick);
        assert!(g.allow_new_open);
    }

    #[test]
    fn isolated_margin_top_up_respects_future_reserve_and_bounds() {
        // Full position (remaining_open_frac = 0): top up available - reserve.
        assert!((isolated_margin_top_up_usd(100.0, 0.0, 500.0, 5.0, 2.0) - 98.0).abs() < 1e-9);
        // Half remaining on 500 USD cap at 5x => reserve 50 USD + 2 USD buffer => 100 - 52 = 48.
        assert!((isolated_margin_top_up_usd(100.0, 0.5, 500.0, 5.0, 2.0) - 48.0).abs() < 1e-9);
        // Insufficient available => 0.0.
        assert_eq!(isolated_margin_top_up_usd(40.0, 0.5, 500.0, 5.0, 2.0), 0.0);
        // Below 1.0 USD threshold => 0.0.
        assert_eq!(isolated_margin_top_up_usd(2.5, 0.0, 500.0, 5.0, 2.0), 0.0);
        // Non-finite inputs => 0.0.
        assert_eq!(isolated_margin_top_up_usd(f64::NAN, 0.0, 500.0, 5.0, 2.0), 0.0);
        assert_eq!(isolated_margin_top_up_usd(100.0, f64::INFINITY, 500.0, 5.0, 2.0), 0.0);
    }

    #[test]
    fn detect_holding_imbalance_covers_all_exposure_states() {
        // Both flat -> None
        assert_eq!(detect_holding_imbalance(0.0, 0.0, 0.001, 0.001, 10.0, 10.0, 100.0, 100.0), None);
        // Balanced hedge -> None
        assert_eq!(detect_holding_imbalance(1.0, -1.0, 0.001, 0.001, 10.0, 10.0, 100.0, 100.0), None);
        // Micro-imbalance below heavy min_notional (0.05 * 100 = 5 < 10) -> None (don't fight CarryMicroImbalance)
        assert_eq!(detect_holding_imbalance(1.05, -1.0, 0.001, 0.001, 10.0, 10.0, 100.0, 100.0), None);
        // Single-leg naked -> single_leg_naked
        assert_eq!(detect_holding_imbalance(0.5, 0.0, 0.001, 0.001, 10.0, 10.0, 100.0, 100.0), Some("single_leg_naked"));
        assert_eq!(detect_holding_imbalance(0.0, -0.01, 0.001, 0.001, 10.0, 10.0, 100.0, 100.0), Some("single_leg_naked"));
        // Same-direction double exposure -> same_direction_double
        assert_eq!(detect_holding_imbalance(0.5, 0.5, 0.001, 0.001, 10.0, 10.0, 100.0, 100.0), Some("same_direction_double"));
        assert_eq!(detect_holding_imbalance(-0.5, -0.2, 0.001, 0.001, 10.0, 10.0, 100.0, 100.0), Some("same_direction_double"));
        // Opposite-direction excess >= min_notional (0.2 * 100 = 20 >= 10) -> imbalanced_exposure
        assert_eq!(detect_holding_imbalance(1.2, -1.0, 0.001, 0.001, 10.0, 10.0, 100.0, 100.0), Some("imbalanced_exposure"));
    }

    #[test]
    fn check_open_margin_sufficiency_enforces_both_legs_with_headroom() {
        // Required per leg: (1.0 * 1000) / 10 * 1.05 = 105.0
        assert!(check_open_margin_sufficiency(Some(110.0), Some(110.0), 1.0, 1000.0, 1000.0, 10.0, 10.0).is_ok());
        // Leg A insufficient
        let e1 = check_open_margin_sufficiency(Some(100.0), Some(200.0), 1.0, 1000.0, 1000.0, 10.0, 10.0).unwrap_err();
        assert!(e1.contains("A 腿可用保证金不足"));
        // Leg B unknown (None)
        let e2 = check_open_margin_sufficiency(Some(200.0), None, 1.0, 1000.0, 1000.0, 10.0, 10.0).unwrap_err();
        assert!(e2.contains("B 腿可用保证金未知"));
    }

    #[test]
    fn should_run_holding_patrol_enforces_5s_cooldown() {
        // Initial state (last_matched_ms == 0) always runs.
        assert!(should_run_holding_patrol(1_000, 0));
        // Within 5s cooldown window -> skipped.
        assert!(!should_run_holding_patrol(10_000, 10_000));
        assert!(!should_run_holding_patrol(14_999, 10_000));
        // At/after 5s cooldown boundary -> resumes.
        assert!(should_run_holding_patrol(15_000, 10_000));
        assert!(should_run_holding_patrol(20_000, 10_000));
    }

    #[test]
    fn resolve_leg_leverages_aligns_auto_and_manual_with_isolated_margin_top_up() {
        let params = SpreadParams {
            leverage_a: 10.0,
            leverage_b: 7.0,
            margin_per_leg_usd: 100.0,
            ..Default::default()
        };

        // Auto mode uses min(max_lev_a, max_lev_b) clamped to [1, 20], NOT inst.params.leverage_a/b.
        let (auto_a, auto_b) = resolve_leg_leverages(&params, "auto", Some(50.0), Some(3.0));
        assert!((auto_a - 3.0).abs() < 1e-9);
        assert!((auto_b - 3.0).abs() < 1e-9);
        let (auto_cap_a, auto_cap_b) =
            resolve_leg_leverages(&params, "auto", Some(50.0), Some(40.0));
        assert!((auto_cap_a - 20.0).abs() < 1e-9);
        assert!((auto_cap_b - 20.0).abs() < 1e-9);

        // Manual mode uses params.leverage_a / params.leverage_b directly.
        let (man_a, man_b) = resolve_leg_leverages(&params, "manual", Some(50.0), Some(3.0));
        assert!((man_a - 10.0).abs() < 1e-9);
        assert!((man_b - 7.0).abs() < 1e-9);

        // Isolated margin top-up using Auto effective leverage (3x -> cap 300 USD, half remaining ->
        // reserve 50 USD + 2 USD buffer => 100 - 52 = 48 USD) stays consistent with Auto leverage.
        let cap_auto = params.margin_per_leg_usd * auto_a.max(1.0);
        let top_up_auto = isolated_margin_top_up_usd(100.0, 0.5, cap_auto, auto_a, 2.0);
        assert!((top_up_auto - 48.0).abs() < 1e-9);
    }
}
