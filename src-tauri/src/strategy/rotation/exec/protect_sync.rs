//! Rotation TP/SL protective order sync & verification (split from `rotation/exec.rs`).

use super::*;

pub(super) fn is_confirmed_live_protect_order(status: crate::core::types::OrderStatus) -> bool {
    matches!(
        status,
        crate::core::types::OrderStatus::Open | crate::core::types::OrderStatus::PartiallyFilled
    )
}

pub(super) const PROTECT_FAIL_ESCALATE_THRESHOLD: u8 = 3;

pub(super) fn is_deterministic_protect_rejection(err: &str) -> bool {
    matches!(
        crate::core::error::classify_order_error(err),
        crate::core::error::OrderErrorKind::InsufficientMargin
            | crate::core::error::OrderErrorKind::MinNotional
            | crate::core::error::OrderErrorKind::SymbolRestricted
    )
}

pub(super) fn has_live_tpsl_pair_on_exchange(orders: &[crate::core::types::Order], sym: &str) -> bool {
    let mut has_sl = false;
    let mut has_tp = false;
    let mut unlabeled_triggers = 0usize;
    for o in orders {
        if !o.symbol.eq_ignore_ascii_case(sym)
            || o.status.is_terminal()
            || o.status == crate::core::types::OrderStatus::Unresolved
        {
            continue;
        }
        match o.tpsl.as_deref() {
            Some("sl") => has_sl = true,
            Some("tp") => has_tp = true,
            None if o.trigger_px.is_some() => unlabeled_triggers += 1,
            _ => {}
        }
    }
    (has_sl && has_tp) || (usize::from(has_sl) + usize::from(has_tp) + unlabeled_triggers >= 2)
}

pub(super) fn reset_protect_fail_streak(cache: &RotationRuntimeCache, strategy_id: &str) {
    cache.with_slot_mut(strategy_id, |slot| {
        slot.protect_fail_streak = 0;
        slot.protect_fail_symbol = None;
    });
}

pub(super) async fn record_protect_failure_and_maybe_escalate(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    msg: &str,
) {
    let now = now_ms();
    let streak = cache.with_slot_mut(&inst.id, |slot| {
        slot.protect_fail_streak = slot.protect_fail_streak.saturating_add(1);
        slot.protect_fail_streak
    });
    state.last_reason = Some(msg.to_string());
    if streak >= PROTECT_FAIL_ESCALATE_THRESHOLD && state.phase != RotationPhase::Closing {
        let esc_msg = format!(
            "[保护单熔断] 策略 {} 连续 {streak} 次挂单保护失败，强制进入紧急平仓: {msg}",
            inst.display_tag()
        );
        tracing::error!("[rotation] {esc_msg}");
        deps.exec.bus.log("error", "策略", esc_msg.clone());
        state.phase = RotationPhase::Closing;
        state.close_urgent = true;
        state.wait_started_ms = Some(now);
        state.close_reason = Some("protect_failed".to_string());
        state.last_reason = Some(esc_msg);
    }
    persist_and_cache(deps, cache, inst, state, now).await;
    update_stats_note(deps, &inst.id, msg, now);
    let mut stats = lock_recover(&deps.stats);
    let entry = stats.entry(inst.id.clone()).or_default();
    entry.last_error = Some(msg.to_string());
}

pub(super) async fn sync_protect_orders(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    params: &RotationParams,
) {
    if !params.protect_orders || inst.record_only {
        return;
    }
    let Some(base_sym) = state.active_symbol.as_deref() else {
        reset_protect_fail_streak(cache, &inst.id);
        return;
    };
    cache.with_slot_mut(&inst.id, |slot| {
        if slot.protect_fail_symbol.as_deref() != Some(base_sym) {
            slot.protect_fail_streak = 0;
            slot.protect_fail_symbol = Some(base_sym.to_string());
        }
    });
    let mut resolved_state = state.clone();
    let (sym_a, sym_b) = match resolve_and_backfill_leg_symbols(
        &deps.exec.catalog,
        &mut resolved_state,
        inst,
        base_sym,
    ) {
        Ok(pair) => pair,
        Err(reason) => {
            tracing::warn!("[rotation] sync_protect_orders 策略 {} {reason}", inst.id);
            return;
        }
    };
    let Some(corridor) =
        build_corridor_for_holding(deps, inst, &resolved_state, &sym_a, &sym_b, params)
    else {
        return;
    };
    let legs = observe_legs(deps, inst, &sym_a, &sym_b, 0.0, None, 0.0);
    let expected_qty = state
        .target_qty
        .filter(|q| q.is_finite() && *q > 0.0)
        .unwrap_or(0.0);
    let is_anomalous = |qa: f64, qb: f64| -> bool {
        let aa = qa.abs();
        let ab = qb.abs();
        let over_exp = expected_qty > 0.0 && (aa > 1.05 * expected_qty || ab > 1.05 * expected_qty);
        let imb = aa > 0.0 && ab > 0.0 && (aa > 1.05 * ab || ab > 1.05 * aa);
        over_exp || imb
    };
    let mut eff_qty_a = legs.qty_a;
    let mut eff_qty_b = legs.qty_b;
    if eff_qty_a.abs() <= 0.0 && eff_qty_b.abs() <= 0.0 {
        reset_protect_fail_streak(cache, &inst.id);
        return;
    }
    if is_anomalous(eff_qty_a, eff_qty_b) {
        let mut msg = format!(
            "仓位异常放大或双腿失衡 (A={:.6}, B={:.6}, expected={:.6})，暂缓挂双倍保护单",
            eff_qty_a, eff_qty_b, expected_qty
        );
        let mut resolved_healthy = false;
        if let (Some(adapter_a), Some(adapter_b)) = (
            deps.exec.sync.adapter(&inst.leg_a.account_id),
            deps.exec.sync.adapter(&inst.leg_b.account_id),
        ) {
            adapter_a.wake_sync();
            adapter_b.wake_sync();
            if let Some((pos_a, pos_b, _)) =
                crate::reconcile::fetch_pair_positions_authoritative(&adapter_a, &adapter_b).await
            {
                let (auth_a, _, _) = sum_leg_positions(&pos_a, &sym_a);
                let (auth_b, _, _) = sum_leg_positions(&pos_b, &sym_b);
                tracing::info!(
                    "[rotation] sync_protect_orders 策略 {} 权威 REST 核查结果: A={:.6}, B={:.6}（已唤醒同步刷新）",
                    inst.id, auth_a, auth_b
                );
                if auth_a.abs() <= 0.0 && auth_b.abs() <= 0.0 {
                    reset_protect_fail_streak(cache, &inst.id);
                    return;
                }
                if !is_anomalous(auth_a, auth_b) {
                    eff_qty_a = auth_a;
                    eff_qty_b = auth_b;
                    resolved_healthy = true;
                } else {
                    msg = format!(
                        "权威 REST 复核仍确认仓位异常或双腿失衡 (A={:.6}, B={:.6}, expected={:.6})，暂缓挂双倍保护单",
                        auth_a, auth_b, expected_qty
                    );
                }
            }
        }
        if !resolved_healthy {
            tracing::warn!(
                "[rotation] sync_protect_orders 策略 {} {}，计入保护失败计数",
                inst.id, msg
            );
            record_protect_failure_and_maybe_escalate(deps, cache, inst, state, &msg).await;
            return;
        }
    }
    let (mark_a, mark_b) = resolve_leg_mark_prices(deps, inst, &sym_a, &sym_b, legs.mark_px);
    let leg_a_in = SyncProtectLegArgs {
        leg_ref: &inst.leg_a,
        sym: sym_a.as_str(),
        qty: eff_qty_a,
        leg_mark_px: mark_a,
    };
    let leg_b_in = SyncProtectLegArgs {
        leg_ref: &inst.leg_b,
        sym: sym_b.as_str(),
        qty: eff_qty_b,
        leg_mark_px: mark_b,
    };
    let (res_a, res_b) = if can_parallelize_protect_legs(&inst.leg_a, &inst.leg_b) {
        tokio::join!(
            sync_single_protect_leg(deps, inst, leg_a_in, &corridor, params),
            sync_single_protect_leg(deps, inst, leg_b_in, &corridor, params),
        )
    } else {
        let a = sync_single_protect_leg(deps, inst, leg_a_in, &corridor, params).await;
        let b = sync_single_protect_leg(deps, inst, leg_b_in, &corridor, params).await;
        (a, b)
    };
    let any_leg_failed = res_a.0 || res_b.0;
    let tick_escalate_msg = res_a.1.or(res_b.1);
    if let Some(msg) = tick_escalate_msg {
        record_protect_failure_and_maybe_escalate(deps, cache, inst, state, &msg).await;
    } else if !any_leg_failed {
        reset_protect_fail_streak(cache, &inst.id);
    }
}

/// Safe cross-venue parallelism predicate for `sync_protect_orders`.
/// Parallelizes `leg_a` and `leg_b` via `tokio::join!` ONLY when both the
/// account and exchange differ, preventing same-account nonce interleaving
/// and same-venue REST rate-limit bursts.
#[inline]
pub(super) fn can_parallelize_protect_legs(
    leg_a: &crate::strategy::LegRef,
    leg_b: &crate::strategy::LegRef,
) -> bool {
    leg_a.account_id != leg_b.account_id && leg_a.exchange_id != leg_b.exchange_id
}

/// Synchronize TP/SL protection orders for a single leg within the strategy turn.
/// Strictly preserves per-leg ordering: for `ReplaceAtomicPair`, all old cancels
/// must reach a terminal state before replacement TP/SL orders are placed.
pub(super) struct SyncProtectLegArgs<'a> {
    leg_ref: &'a crate::strategy::LegRef,
    sym: &'a str,
    qty: f64,
    leg_mark_px: f64,
}

pub(super) async fn sync_single_protect_leg(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    input: SyncProtectLegArgs<'_>,
    corridor: &CorridorPlan,
    params: &RotationParams,
) -> (bool, Option<String>) {
    let SyncProtectLegArgs {
        leg_ref,
        sym,
        qty,
        leg_mark_px,
    } = input;
    let mut leg_failed = false;
    let mut escalate_msg: Option<String> = None;

    if qty.abs() <= 0.0 {
        return (false, None);
    }
    let Some(venue) = crate::venues::by_id(&leg_ref.exchange_id) else {
        return (false, None);
    };
        let caps = venue.capabilities();
        let tick_size = deps
            .exec
            .catalog
            .get_exact(&leg_ref.exchange_id, sym)
            .and_then(|i| i.tick_size)
            .unwrap_or(0.0);
        let native_liq = deps
            .exec
            .sync
            .get_live(&leg_ref.account_id)
            .and_then(|a| {
                a.positions
                    .into_iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .and_then(|p| p.liquidation_price)
            });

        let existing = collect_confirmed_protect_orders(
            deps.exec.orders.list_open_for_account(&leg_ref.account_id),
            &leg_ref.account_id,
            sym,
            qty > 0.0,
            leg_mark_px,
            Some(corridor.lower_liq_px),
            Some(corridor.upper_liq_px),
        );

        let input = ProtectLegInput {
            is_long: qty > 0.0,
            quantity: qty.abs(),
            mark_px: leg_mark_px,
            tick_size,
            corridor_upper_px: corridor.upper_liq_px,
            corridor_lower_px: corridor.lower_liq_px,
            native_liq_px: native_liq,
            liq_buffer_pct: params.protect_liq_buffer_pct,
            caps,
        };
        let Some(action) = plan_protect_sync(&input, &existing) else {
            return (false, None);
        };

        let origin = format!("protect:{}", inst.id);
        match action {
            ProtectAction::NoOp => {}
            ProtectAction::ReplaceAtomicPair {
                cancel_order_ids,
                targets,
            } => {
                let mut all_cancels_settled = true;
                for oid in cancel_order_ids {
                    if oid.is_empty() {
                        continue;
                    }
                    match execution::cancel_order(&deps.exec, &leg_ref.account_id, &oid, sym).await
                    {
                        Ok(info) if info.status.is_terminal() => {}
                        Ok(info) => {
                            all_cancels_settled = false;
                            tracing::warn!(
                                "[rotation] sync_protect_orders cancel not terminal for {} ({}/{} {}): {:?}",
                                inst.id,
                                leg_ref.exchange_id,
                                sym,
                                oid,
                                info.status
                            );
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[保护单] 策略 {} 撤销旧保护单尚未终态 ({}/{} {} 状态 {:?})，延后下一轮补挂新组",
                                    inst.display_tag(),
                                    leg_ref.exchange_id,
                                    sym,
                                    oid,
                                    info.status
                                ),
                            );
                        }
                        Err(err) => {
                            all_cancels_settled = false;
                            tracing::warn!(
                                "[rotation] sync_protect_orders cancel failed for {} ({}/{} {}): {err}",
                                inst.id,
                                leg_ref.exchange_id,
                                sym,
                                oid
                            );
                            deps.exec.bus.log(
                                "warn",
                                "策略",
                                format!(
                                    "[保护单] 策略 {} 撤销旧保护单失败 ({}/{} {}): {err}，延后下一轮重试",
                                    inst.display_tag(),
                                    leg_ref.exchange_id,
                                    sym,
                                    oid
                                ),
                            );
                        }
                    }
                }
                if !all_cancels_settled {
                    leg_failed = true;
                    if escalate_msg.is_none() {
                        escalate_msg = Some(format!(
                            "{} 撤销旧保护单未完成，无法重建保护单",
                            leg_ref.exchange_id
                        ));
                    }
                    return (leg_failed, escalate_msg);
                }
                let sl_intent = PlaceIntent {
                    account_id: leg_ref.account_id.clone(),
                    symbol: sym.to_string(),
                    side: targets.close_side.to_string(),
                    order_type: "market".to_string(),
                    quantity: targets.quantity,
                    price: targets.sl_trigger_px,
                    reduce_only: true,
                    trigger_px: Some(targets.sl_trigger_px),
                    tpsl: Some("sl".to_string()),
                    is_market: Some(true),
                    trigger_is_market: Some(true),
                    origin: origin.clone(),
                    client_order_id: None,
                    trigger_slippage_bps: Some(PROTECT_TRIGGER_SLIPPAGE_BPS as i64),
                };
                let tp_intent = PlaceIntent {
                    account_id: leg_ref.account_id.clone(),
                    symbol: sym.to_string(),
                    side: targets.close_side.to_string(),
                    order_type: "market".to_string(),
                    quantity: targets.quantity,
                    price: targets.tp_trigger_px,
                    reduce_only: true,
                    trigger_px: Some(targets.tp_trigger_px),
                    tpsl: Some("tp".to_string()),
                    is_market: Some(true),
                    trigger_is_market: Some(true),
                    origin: origin.clone(),
                    client_order_id: None,
                    trigger_slippage_bps: Some(PROTECT_TRIGGER_SLIPPAGE_BPS as i64),
                };
                if let Err(err) = execution::place_position_tpsl_pair(
                    &deps.exec,
                    sl_intent.clone(),
                    tp_intent.clone(),
                )
                .await
                {
                    let mut final_err = err;
                    let mut recovered = false;
                    if !is_deterministic_protect_rejection(&final_err) {
                        if let Some(adapter) = deps.exec.sync.adapter(&leg_ref.account_id) {
                            if let Ok(open_orders) =
                                adapter.get_open_orders(&leg_ref.account_id).await
                            {
                                if has_live_tpsl_pair_on_exchange(&open_orders, sym) {
                                    tracing::info!(
                                        "[rotation] sync_protect_orders REST check confirmed live TP/SL for {} ({}/{}); skipping retry",
                                        inst.id,
                                        leg_ref.exchange_id,
                                        sym
                                    );
                                    recovered = true;
                                }
                            }
                        }
                        if !recovered {
                            match execution::place_position_tpsl_pair(
                                &deps.exec,
                                sl_intent,
                                tp_intent,
                            )
                            .await
                            {
                                Ok(_) => {
                                    recovered = true;
                                }
                                Err(retry_err) => {
                                    final_err = retry_err;
                                }
                            }
                        }
                    }
                    if !recovered {
                        leg_failed = true;
                        let msg = format!(
                            "[保护单缺失] 策略 {} 撤销旧保护单后下达原子止盈止损失败 ({}/{}): {final_err}，当前持仓暂未受保护",
                            inst.display_tag(),
                            leg_ref.exchange_id,
                            sym
                        );
                        tracing::error!(
                            "[rotation] sync_protect_orders atomic tpsl pair failed (UNPROTECTED) for {} ({}/{}): {final_err}",
                            inst.id,
                            leg_ref.exchange_id,
                            sym
                        );
                        deps.exec.bus.log("error", "策略", msg.clone());
                        if escalate_msg.is_none() {
                            escalate_msg = Some(msg);
                        }
                    }
                }
            }
            ProtectAction::SyncIndividual {
                cancel_order_ids,
                place_sl,
                place_tp,
                close_side,
                quantity,
            } => {
                // Place replacement triggers BEFORE canceling stale triggers so the position
                // is never left naked if replacement placement fails.
                let had_existing_sl = existing
                    .iter()
                    .any(|o| o.tpsl.eq_ignore_ascii_case("sl"));
                let had_existing_tp = existing
                    .iter()
                    .any(|o| o.tpsl.eq_ignore_ascii_case("tp"));
                let mut placement_err: Option<String> = None;
                let mut sl_ok = place_sl.is_none();
                let mut tp_ok = place_tp.is_none();
                for (tpsl, maybe_px) in [("sl", place_sl), ("tp", place_tp)] {
                    if let Some(trig) = maybe_px {
                        match execution::place_order(
                            &deps.exec,
                            PlaceIntent {
                                account_id: leg_ref.account_id.clone(),
                                symbol: sym.to_string(),
                                side: close_side.to_string(),
                                order_type: "market".to_string(),
                                quantity,
                                price: trig,
                                reduce_only: true,
                                trigger_px: Some(trig),
                                tpsl: Some(tpsl.to_string()),
                                is_market: Some(true),
                                trigger_is_market: Some(true),
                                origin: origin.clone(),
                                client_order_id: None,
                                trigger_slippage_bps: Some(PROTECT_TRIGGER_SLIPPAGE_BPS as i64),
                            },
                        )
                        .await
                        {
                            Ok(info) => {
                                if is_confirmed_live_protect_order(info.status) {
                                    if tpsl == "sl" {
                                        sl_ok = true;
                                    } else {
                                        tp_ok = true;
                                    }
                                } else {
                                    if placement_err.is_none() {
                                        placement_err = Some(format!(
                                            "{tpsl} 未确认存活 (status={:?})",
                                            info.status
                                        ));
                                    }
                                    tracing::warn!(
                                        "[rotation] sync_protect_orders place {tpsl} not confirmed live for {} ({}/{}): status={:?}",
                                        inst.id,
                                        leg_ref.exchange_id,
                                        sym,
                                        info.status
                                    );
                                    deps.exec.bus.log(
                                        "warn",
                                        "策略",
                                        format!(
                                            "[保护单] 策略 {} 下达 {tpsl} 保护单未确认存活 ({}/{}): status={:?}，保留旧保护单",
                                            inst.display_tag(),
                                            leg_ref.exchange_id,
                                            sym,
                                            info.status
                                        ),
                                    );
                                }
                            }
                            Err(err) => {
                                if placement_err.is_none() {
                                    placement_err = Some(format!("{tpsl}: {err}"));
                                }
                                tracing::warn!(
                                    "[rotation] sync_protect_orders place {tpsl} failed for {} ({}/{}): {err}",
                                    inst.id,
                                    leg_ref.exchange_id,
                                    sym
                                );
                                deps.exec.bus.log(
                                    "warn",
                                    "策略",
                                    format!(
                                        "[保护单] 策略 {} 下达 {tpsl} 保护单失败 ({}/{}): {err}",
                                        inst.display_tag(),
                                        leg_ref.exchange_id,
                                        sym
                                    ),
                                );
                            }
                        }
                    }
                }
                if !(sl_ok && tp_ok) {
                    leg_failed = true;
                    let sl_unprotected = !sl_ok && !had_existing_sl;
                    let tp_only_unprotected = !tp_ok && !had_existing_tp && !had_existing_sl;
                    if sl_unprotected || tp_only_unprotected {
                        let detail = placement_err.unwrap_or_else(|| "未知错误".to_string());
                        let msg = format!(
                            "[保护单缺失] 策略 {} 止损/保护单缺失 ({}/{}): {detail}，当前持仓暂未受保护",
                            inst.display_tag(),
                            leg_ref.exchange_id,
                            sym
                        );
                        if escalate_msg.is_none() {
                            escalate_msg = Some(msg);
                        }
                    }
                }
                for oid in cancel_order_ids {
                    if oid.is_empty() {
                        continue;
                    }
                    let leg_tpsl = existing
                        .iter()
                        .find(|o| o.order_id == oid)
                        .map(|o| o.tpsl.as_str());
                    let allow_cancel = match leg_tpsl {
                        Some("sl") => sl_ok,
                        Some("tp") => tp_ok,
                        _ => sl_ok && tp_ok,
                    };
                    if !allow_cancel {
                        continue;
                    }
                    if let Err(err) =
                        execution::cancel_order(&deps.exec, &leg_ref.account_id, &oid, sym).await
                    {
                        tracing::warn!(
                            "[rotation] sync_protect_orders cancel failed for {} ({}/{} {}): {err}",
                            inst.id,
                            leg_ref.exchange_id,
                            sym,
                            oid
                        );
                        deps.exec.bus.log(
                            "warn",
                            "策略",
                            format!(
                                "[保护单] 策略 {} 撤销旧保护单失败 ({}/{} {}): {err}",
                                inst.display_tag(),
                                leg_ref.exchange_id,
                                sym,
                                oid
                            ),
                        );
                    }
                }
            }
        }
    (leg_failed, escalate_msg)
}


/// Filter live orders for `sync_protect_orders`:
/// - Exclude terminal orders and `OrderStatus::Unresolved` (never treat unconfirmed orders as live protection).
/// - When `o.tpsl` is `None` but `o.reduce_only || o.is_position_tpsl` and `o.trigger_px` is present,
///   infer `"sl"` vs `"tp"` from `is_long` and `trigger_px` vs `mark_px` so Hyperliquid
///   `"Trigger Market"` orders aren't duplicated on cold restart.
/// - Fall back to `client_order_id` whenever `order_id` is empty so cancel calls always carry an identifier.
pub(super) fn collect_confirmed_protect_orders(
    orders: Vec<crate::core::types::OrderInfo>,
    account_id: &str,
    sym: &str,
    is_long: bool,
    mark_px: f64,
    corridor_lower_px: Option<f64>,
    corridor_upper_px: Option<f64>,
) -> Vec<ExistingProtectOrder> {
    let valid_bounds = corridor_lower_px
        .zip(corridor_upper_px)
        .filter(|&(lo, hi)| lo.is_finite() && hi.is_finite() && lo > 0.0 && lo < hi);
    orders
        .into_iter()
        .filter(|o| {
            o.account_id == account_id
                && o.symbol.eq_ignore_ascii_case(sym)
                && !o.status.is_terminal()
                && o.status != crate::core::types::OrderStatus::Unresolved
                && (o.tpsl.is_some()
                    || ((o.reduce_only || o.is_position_tpsl) && o.trigger_px.is_some()))
        })
        .filter_map(|o| {
            let trig = o.trigger_px?;
            let tpsl = match o.tpsl {
                Some(t) => t,
                None if (o.reduce_only || o.is_position_tpsl) && trig.is_finite() && trig > 0.0 => {
                    if let Some((lo, hi)) = valid_bounds {
                        let is_near_lower = (trig - lo).abs() <= (hi - trig).abs();
                        if is_long == is_near_lower {
                            "sl".to_string()
                        } else {
                            "tp".to_string()
                        }
                    } else if mark_px.is_finite() && mark_px > 0.0 && (trig - mark_px).abs() > 0.0 {
                        if (is_long && trig < mark_px) || (!is_long && trig > mark_px) {
                            "sl".to_string()
                        } else {
                            "tp".to_string()
                        }
                    } else {
                        return None;
                    }
                }
                None => return None,
            };
            let cancel_id = if o.order_id.is_empty() {
                o.client_order_id
            } else {
                o.order_id
            };
            Some(ExistingProtectOrder {
                order_id: cancel_id,
                tpsl,
                trigger_px: trig,
                quantity: o.quantity,
                is_position_tpsl: o.is_position_tpsl,
            })
        })
        .collect()
}

