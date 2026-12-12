//! Mean-reversion spread execution loop (`spread/runner.rs`).
//!
//! Fixes P0-2, P0-3, P0-5, P0-6, P0-7, P1-1, P1-2:
//! - Cooperative cancellation via `cancel_flag` + `cancel_notify` (zero `abort()`).
//! - Low-frequency (20s) Auto pool sync & analysis decoupled from the 100ms tick.
//! - Strict position-holding symbol lock in Auto mode (`select_active_symbol`).
//! - 10s order-book freshness check (`check_book_freshness`) and
//!   `(strategy_id, pair_key)` `last_send_book_ts` snapshot deduplication.
//! - Non-blocking leverage prewarm on start / symbol lock and `ensure_leverage`
//!   before opening orders.
//! - Per-strategy round exclusive lock (`tokio::sync::Mutex<()>`) held across
//!   dual-leg execution, REST verification, and 5-step rescue.
//! - **Zero fake IOC fills (P0-2)**: NEVER falls back to `order.quantity` when
//!   `filled_quantity == 0.0`. Both-leg 0-fill IOC orders record IOC zero-fill
//!   cooldown ONLY (never written to `RoundTracker` or `orders_placed`).
//! - 4-category tiered rejection cooldowns never increment fatal
//!   `consecutive_failures` or trigger `auto_disabled`.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use deun_core::precision::is_flat;
use deun_core::{RejectReason, LegRef, OrderInfo, OrderRequest, OrderStatus};
use deun_execution::{AccountManager, ExecutionEngine, ExecutionError, OrderStore};
use deun_market_data::{CommonSymbolRank, MarketCatalog, RealtimeEngine};
use deun_venues::common::now_ms;
use tokio::sync::{Mutex as AsyncMutex, Notify};

use crate::guard::{check_account_health, check_book_freshness};
use crate::rescue::{RescueAction, RescueContext, RescueEngine};
use crate::round_tracker::RoundTracker;
use crate::runtime::{StrategySlot, slot_to_view};
use crate::spread::config::SpreadParams;
use crate::spread::pool::{AutoPool, POOL_SYNC_INTERVAL_MS, select_active_symbol};
use crate::spread::premium::PremiumSample;
use crate::spread::rate_guard::{RateGuard, RejectionKind, SpreadCooldownGuard};
use crate::spread::signal::{SpreadDirection, SpreadQuote, SpreadSignalEngine};
use crate::{StrategyEvent, StrategyEventTx};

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
}

/// Pure helper (P0-2): extract authoritative real filled quantity from an order snapshot.
///
/// NEVER falls back to `order.quantity` when `filled_quantity == 0.0` (e.g. IOC
/// `Cancelled` or `Rejected` orders MUST yield `0.0`).
pub fn real_filled_qty(ord: &OrderInfo) -> f64 {
    if ord.filled_quantity.is_finite() && ord.filled_quantity > 0.0 {
        ord.filled_quantity
    } else {
        0.0
    }
}

/// Returns `true` if the leg execution outcome is ambiguous and requires REST
/// position verification before assuming zero fill.
pub fn is_pre_send_error(err: &ExecutionError) -> bool {
    match err {
        ExecutionError::Validation(_)
        | ExecutionError::DuplicateClientOrderId(_)
        | ExecutionError::AccountNotConnected(_) => true,
        ExecutionError::Venue(v) => v.pre_send(),
        ExecutionError::Unresolved { .. } => false,
    }
}

pub fn leg_needs_rest_verify(res: &Result<OrderInfo, ExecutionError>) -> bool {
    match res {
        Ok(ord) => matches!(ord.status, OrderStatus::Submitted | OrderStatus::Unresolved),
        Err(err) => !is_pre_send_error(err),
    }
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

/// Main async loop for a `"spread"` strategy instance.
pub(crate) async fn run_spread_loop(ctx: SpreadLoopCtx) {
    let owner = format!("strategy:{}", ctx.id);
    let mut signal_engine = SpreadSignalEngine::new();
    let mut ticker = tokio::time::interval(Duration::from_millis(ctx.eval_interval_ms));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    // Low-frequency Auto pool cache (refreshed every POOL_SYNC_INTERVAL_MS).
    let mut cached_candidates: Vec<CommonSymbolRank> = Vec::new();
    let mut last_pool_sync_ms: i64 = 0;
    let mut last_rank_ms: i64 = 0;
    let mut last_selected_base: Option<String> = None;
    let mut prewarmed_pairs: HashSet<(String, String)> = HashSet::new();

    loop {
        if ctx.cancel_flag.load(Ordering::Acquire) {
            ctx.auto_pool.clear_pinned(&owner);
            return;
        }

        tokio::select! {
            biased;
            _ = ctx.cancel_notify.notified() => {
                ctx.auto_pool.clear_pinned(&owner);
                return;
            }
            _ = ticker.tick() => {}
        }

        if ctx.cancel_flag.load(Ordering::Acquire) {
            ctx.auto_pool.clear_pinned(&owner);
            return;
        }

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
        let is_auto = inst.mode == "auto";

        // Resolve active legs (low-frequency Auto pool sync + strict position-holding symbol lock).
        let (leg_a, leg_b, base_symbol) = if is_auto {
            // Refresh pinned candidate pool on low-frequency cadence (20s) or on first tick.
            if cached_candidates.is_empty() || now - last_pool_sync_ms >= POOL_SYNC_INTERVAL_MS {
                cached_candidates = ctx.auto_pool.sync_pinned_pool(
                    &owner,
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                    inst.params.max_price_diff_bps,
                    inst.params.auto_pool_size,
                );
                last_pool_sync_ms = now;
            }

            // Record 1-minute bucket samples for all monitored pool symbols (O(1) per tick).
            for c in &cached_candidates {
                if let (Some(ba), Some(bb)) = (
                    ctx.realtime
                        .get_book(&(inst.leg_a.exchange_id.clone(), c.symbol_a.clone())),
                    ctx.realtime
                        .get_book(&(inst.leg_b.exchange_id.clone(), c.symbol_b.clone())),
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

            // Determine if current active_symbol has an open position or active round (P0-3).
            let current_active = inst
                .active_symbol
                .clone()
                .or_else(|| last_selected_base.clone());
            let has_open_pos_or_round = if let Some(ref active_base) = current_active {
                let has_round = ctx.rounds.active_round(&ctx.id).is_some();
                let has_live_pos = cached_candidates
                    .iter()
                    .find(|c| c.base_symbol == *active_base)
                    .is_some_and(|cand| {
                        let qa = ctx
                            .accounts
                            .position_qty(&inst.leg_a.account_id, &cand.symbol_a);
                        let qb = ctx
                            .accounts
                            .position_qty(&inst.leg_b.account_id, &cand.symbol_b);
                        let step_a = ctx
                            .catalog
                            .get_exact(&inst.leg_a.exchange_id, &cand.symbol_a)
                            .and_then(|i| i.step_size)
                            .unwrap_or(1e-6);
                        let step_b = ctx
                            .catalog
                            .get_exact(&inst.leg_b.exchange_id, &cand.symbol_b)
                            .and_then(|i| i.step_size)
                            .unwrap_or(1e-6);
                        !is_flat(qa, step_a) || !is_flat(qb, step_b)
                    });
                has_round || has_live_pos
            } else {
                false
            };

            // Only recompute ranking on the low-frequency cadence (20s), when no active
            // symbol exists yet, or when the current active symbol just entered cooldown.
            let active_in_cooldown = current_active
                .as_deref()
                .is_some_and(|sym| ctx.cooldown_guard.is_symbol_cooled_down(&ctx.id, sym, now));
            let chosen_base = if has_open_pos_or_round
                || !should_recompute_auto_rank(
                    last_rank_ms,
                    now,
                    current_active.as_deref(),
                    active_in_cooldown,
                )
            {
                current_active.clone()
            } else {
                let live_fee_a = ctx
                    .accounts
                    .lookup_account_taker_fee_bps(&inst.leg_a.account_id)
                    .unwrap_or(inst.params.fee_bps_a);
                let live_fee_b = ctx
                    .accounts
                    .lookup_account_taker_fee_bps(&inst.leg_b.account_id)
                    .unwrap_or(inst.params.fee_bps_b);
                let analysis = ctx.auto_pool.analyze_pool(
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                    &cached_candidates,
                    live_fee_a + live_fee_b,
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
                if picked.is_none() {
                    update_runtime_phase(
                        &ctx,
                        now,
                        "warmup",
                        Some(format!(
                            "Auto 预热中（监控 {} 币种，就绪 {}，达标 {}）",
                            analysis.total_pool, analysis.ready_count, analysis.qualified_count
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

            if last_selected_base.as_deref() != Some(base.as_str()) {
                last_selected_base = Some(base.clone());
                let mut g = ctx.slots.write().unwrap_or_else(|e| e.into_inner());
                if let Some(slot) = g.get_mut(&ctx.id) {
                    slot.instance.active_symbol = Some(base.clone());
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
            (
                inst.leg_a.clone(),
                inst.leg_b.clone(),
                inst.leg_a.symbol.clone(),
            )
        };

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
                let _ = exec.ensure_leverage(&acc_a, &sym_a, target_lev_a.round().max(1.0) as u32).await;
                let _ = exec.ensure_leverage(&acc_b, &sym_b, target_lev_b.round().max(1.0) as u32).await;
            });
        }

        // Order-book availability & 10-second freshness check (P0-5 / guard).
        let Some(book_a) = ctx
            .realtime
            .get_book(&(leg_a.exchange_id.clone(), leg_a.symbol.clone()))
        else {
            update_runtime_phase(&ctx, now, "waiting_book", Some("等待 A 腿盘口".into()), None);
            continue;
        };
        let Some(book_b) = ctx
            .realtime
            .get_book(&(leg_b.exchange_id.clone(), leg_b.symbol.clone()))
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

        // Always record manual pair samples into 1-minute buckets.
        if !is_auto {
            ctx.auto_pool.record_sample(
                &pair_key,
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
                Some(format!(
                    "仅记录模式（当前中线溢价 {:.2} bps）",
                    quote.mid_premium_bps
                )),
                None,
            );
            continue;
        }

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

        let signed_pos_a = ctx
            .rounds
            .active_round(&ctx.id)
            .map(|r| r.signed_qty_a)
            .unwrap_or_else(|| ctx.accounts.position_qty(&leg_a.account_id, &leg_a.symbol));

        let live_fee_a = ctx
            .accounts
            .lookup_account_taker_fee_bps(&leg_a.account_id)
            .unwrap_or(inst.params.fee_bps_a);
        let live_fee_b = ctx
            .accounts
            .lookup_account_taker_fee_bps(&leg_b.account_id)
            .unwrap_or(inst.params.fee_bps_b);
        let mut live_params = inst.params.clone();
        live_params.fee_bps_a = live_fee_a;
        live_params.fee_bps_b = live_fee_b;

        // Full multi-level depth-walking signal evaluation + min_notional + anti-dust close.
        let Some(sig) = signal_engine.evaluate_with_books(
            &book_a,
            &book_b,
            &live_params,
            signed_pos_a,
            step_a,
            step_b,
            min_ntl_a,
            min_ntl_b,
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

        // Pre-trade account & 账户 WS health check.
        if let Err(reason) =
            check_account_health(&ctx.accounts, &ctx.orders, &leg_a, &leg_b, true)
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

        // Acquire per-strategy round exclusive lock before dispatching orders (P0-6).
        let _round_guard = ctx.round_lock.lock().await;
        if ctx.cancel_flag.load(Ordering::Acquire) {
            ctx.auto_pool.clear_pinned(&owner);
            return;
        }

        // Align leverage on both legs before opening (0ms on cache hit).
        if !sig.is_close {
            let (lev_res_a, lev_res_b) = tokio::join!(
                ctx.execution
                    .ensure_leverage(&leg_a.account_id, &leg_a.symbol, target_lev_a.round().max(1.0) as u32),
                ctx.execution
                    .ensure_leverage(&leg_b.account_id, &leg_b.symbol, target_lev_b.round().max(1.0) as u32)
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

        let tol = (step_a.max(step_b) * 0.5).max(1e-9);
        let rescue_ctx = RescueContext {
            step_a,
            step_b,
            min_notional_a: min_ntl_a,
            min_notional_b: min_ntl_b,
            leverage_a: target_lev_a,
            leverage_b: target_lev_b,
            dust_notional_usd: 1.0,
        };

        let needs_verify = leg_needs_rest_verify(&res_a) || leg_needs_rest_verify(&res_b);

        match (&res_a, &res_b) {
            (Ok(ord_a), Ok(ord_b)) if !needs_verify => {
                // P0-2: STRICTLY use real filled_quantity (NEVER fall back to ord.quantity!).
                let fill_a = real_filled_qty(ord_a);
                let fill_b = real_filled_qty(ord_b);

                // Case 1: Both legs 0 real fill (e.g. dual IOC Cancelled).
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

                // Case 2: Imbalanced fills (including 1 leg Filled + 1 leg IOC Cancelled 0-fill).
                if (fill_a - fill_b).abs() > tol {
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
                    ctx.cooldown_guard.trigger_rescue_cooldown(
                        &ctx.id,
                        inst.params.cooldown_sec,
                        now_ms(),
                    );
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
                // One or both legs failed, or returned Submitted/Unresolved.
                let err_a = res_a.as_ref().err().map(|e| e.to_string());
                let err_b = res_b.as_ref().err().map(|e| e.to_string());

                // Classify any rejection errors for tiered cooldowns via strongly-typed RejectReason.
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

                // If both legs failed pre-send, no order reached either exchange: skip REST rescue.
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
                    ctx.cooldown_guard.trigger_rescue_cooldown(
                        &ctx.id,
                        inst.params.cooldown_sec,
                        now_ms(),
                    );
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
                }

                // P1-2: Tiered non-fatal rejections NEVER increment consecutive_failures.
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
}

fn update_runtime_phase(
    ctx: &SpreadLoopCtx,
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
        // First tick (last_rank_ms == 0) always computes.
        assert!(should_recompute_auto_rank(0, t0, None, false));
        // Within POOL_SYNC_INTERVAL_MS with an active healthy symbol -> reuse cached selection.
        assert!(!should_recompute_auto_rank(
            t0,
            t0 + POOL_SYNC_INTERVAL_MS - 100,
            Some("BTC"),
            false
        ));
        // Active symbol just entered cooldown -> recompute immediately.
        assert!(should_recompute_auto_rank(
            t0,
            t0 + 100,
            Some("BTC"),
            true
        ));
        // No active symbol yet -> recompute immediately.
        assert!(should_recompute_auto_rank(t0, t0 + 100, None, false));
        // Interval elapsed -> recompute.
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

        // Only B leg hits 429 -> lighter paused, hyperliquid NOT paused.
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

        // Only B leg hits insufficient margin -> acc-b paused, acc-a NOT paused.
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
}
