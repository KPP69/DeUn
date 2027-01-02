//! Rotation closing, reconciliation, and flat-cycle decision helpers (split from `rotation/exec.rs`).

use super::*;

pub(super) async fn tick_closing(ctx: TickCtx<'_>) {
    let TickCtx {
        deps,
        cache,
        inst,
        params,
        ts,
        taker_a,
        maker_a,
        taker_b,
        maker_b,
        mut state,
        ..
    } = ctx;
    if let Some(base_sym) = state.active_symbol.clone() {
        let Some((sym_a, sym_b)) =
            resolve_leg_symbols_or_pause(deps, cache, inst, &mut state, &base_sym, ts).await
        else {
            return;
        };
        replace_pair_streams(deps, inst, &sym_a, &sym_b);
        let mut reason = state
            .close_reason
            .clone()
            .unwrap_or_else(|| "signal_close".into());
        let detail_reason = state
            .last_reason
            .clone()
            .unwrap_or_else(|| "继续执行平仓".into());
        let mut urgent = state.close_urgent;
        if !urgent {
            let (step_a, step_b) = leg_step_sizes(deps, inst, &sym_a, &sym_b);
            let caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
            let rt_fee_bps = cache
                .with_slot(&inst.id, |slot| {
                    slot.and_then(|s| s.last_cur_row.as_ref())
                        .map(|r| r.round_trip_fee_bps)
                })
                .unwrap_or_else(|| {
                    fallback_round_trip_fee_bps_with_caps(
                        (taker_a, maker_a),
                        (taker_b, maker_b),
                        caps,
                    )
                });
            let legs = observe_legs(
                deps,
                inst,
                &sym_a,
                &sym_b,
                rt_fee_bps,
                None,
                state.accrued_funding_usd,
            );
            if legs.both_flat(step_a, step_b) || !legs.is_hedged(step_a, step_b) {
                if any_leg_in_grace(deps, inst) {
                    return;
                }
                let Some(auth_legs) =
                    fetch_authoritative_observed_legs(deps, inst, &sym_a, &sym_b, &legs)
                        .await
                else {
                    return;
                };
                match decide_pre_close_legs(auth_legs, step_a, step_b) {
                    PreCloseLegsDecision::ProceedTwoLegClose => {}
                    PreCloseLegsDecision::CompleteClose => {
                        cache.with_slot_mut(&inst.id, reset_close_maker_state);
                        let prev_direction = state.direction;
                        let prev_opened_at = state.opened_at_ms;
                        let now = now_ms();
                        complete_rotation_close(
                            deps,
                            cache,
                            inst,
                            &mut state,
                            &RotationCloseCtx {
                                params,
                                fees_a: (taker_a, maker_a),
                                fees_b: (taker_b, maker_b),
                                base_sym: &base_sym,
                                sym_a: &sym_a,
                                sym_b: &sym_b,
                                prev_direction,
                                prev_opened_at,
                                mark_px: auth_legs.mark_px,
                                fallback_cached_pnl: None,
                                reason: &reason,
                                urgent,
                                now,
                                cancel_open_orders: true,
                            },
                        )
                        .await;
                        step_and_persist(
                            deps,
                            cache,
                            inst,
                            &mut state,
                            RotationEvent::CloseCompleted {
                                now_ms: now,
                                reason: reason.clone(),
                            },
                            params,
                            now,
                        )
                        .await;
                        return;
                    }
                    PreCloseLegsDecision::ImbalanceDetected => {
                        cache.with_slot_mut(&inst.id, reset_close_maker_state);
                        let now = now_ms();
                        let imb_reason = format!(
                            "平仓等待期检测到双腿不对称/单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
                            auth_legs.qty_a, auth_legs.qty_b
                        );
                        step_and_persist(
                            deps,
                            cache,
                            inst,
                            &mut state,
                            RotationEvent::ImbalanceDetected {
                                now_ms: now,
                                reason: imb_reason,
                            },
                            params,
                            now,
                        )
                        .await;
                        return;
                    }
                }
            }

            // P1-2(c): Keep funding accrued and last_non_flat_pnl fresh during the wait window
            // so external/TP-SL closes never settle against stale 30m-old values.
            let cur_row_owned = evaluate_single_rotation_symbol_from_catalog(
                &RotationSignalCtx {
                    catalog: &deps.exec.catalog,
                    bus: &deps.exec.bus,
                    streams: Some(&deps.exec.streams),
                    exchange_a: &inst.leg_a.exchange_id,
                    exchange_b: &inst.leg_b.exchange_id,
                    params,
                    fees_a: Some((taker_a, maker_a)),
                    fees_b: Some((taker_b, maker_b)),
                    now_ms: ts,
                    pin_symbol: Some(&base_sym),
                },
                &base_sym,
            );
            let cur_row = cur_row_owned.as_ref();
            let notional_usd = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
            if !legs.both_flat(step_a, step_b) {
                let interval_ms = resolve_state_funding_interval_ms(
                    &deps.exec.catalog,
                    inst,
                    &state,
                    Some(&sym_a),
                    Some(&sym_b),
                );
                accrue_hourly_funding_with_interval(
                    &mut state,
                    ts,
                    notional_usd,
                    legs.mark_px,
                    cur_row,
                    interval_ms,
                );
                cache.with_slot_mut(&inst.id, |slot| {
                    slot.last_non_flat_pnl =
                        Some((legs.unrealized_pnl_usd, legs.est_round_trip_cost_usd));
                });
            }
            let current_gross_apr_pct = cur_row.map(|r| {
                if direction_matches(state.direction, &r.direction) {
                    r.gross_apr_pct
                } else {
                    -r.gross_apr_pct
                }
            });
            let corridor =
                build_corridor_for_holding(deps, inst, &state, &sym_a, &sym_b, params);
            let esc_corridor =
                should_escalate_closing_to_urgent(urgent, legs.mark_px, corridor.as_ref());
            let esc_funding =
                should_escalate_closing_funding_to_urgent(urgent, current_gross_apr_pct);
            if esc_corridor || esc_funding {
                urgent = true;
                state.close_urgent = true;
                let esc_detail = if esc_corridor {
                    reason = "corridor_breach".into();
                    format!("平仓等待期触及平仓走廊，升级紧急平仓: {detail_reason}")
                } else {
                    reason = "negative_funding".into();
                    let apr_val = current_gross_apr_pct.unwrap_or(0.0);
                    format!(
                        "平仓等待期出现严重负费率 (APR {apr_val:.1}% < -20%)，升级紧急平仓: {detail_reason}"
                    )
                };
                state.close_reason = Some(reason.clone());
                state.last_reason = Some(esc_detail.clone());
                deps.exec.bus.log(
                    "warn",
                    "策略",
                    format!(
                        "[紧急平仓] {}/{} {}：{}",
                        inst.leg_a.exchange_id,
                        inst.leg_b.exchange_id,
                        base_sym,
                        esc_detail
                    ),
                );
                persist_and_cache(deps, cache, inst, &state, ts).await;
            }
        }
        if !urgent {
            let long_a = state.direction == Some(DirectionChoice::LongAShortB);
            let ring_key = format!("{}:{}", inst.id, base_sym);
            let pair_key = rotation_basis_pair_key(
                &inst.leg_a.exchange_id,
                &sym_a,
                &inst.leg_b.exchange_id,
                &sym_b,
            );
            let live_basis = {
                let book_a = deps.exec.bus.get_book(&inst.leg_a.exchange_id, &sym_a);
                let book_b = deps.exec.bus.get_book(&inst.leg_b.exchange_id, &sym_b);
                let close_bbo = match (book_a.as_deref(), book_b.as_deref()) {
                    (Some(ba), Some(bb)) => {
                        let pa = if long_a {
                            ba.bids.first().map(|l| l.0)
                        } else {
                            ba.asks.first().map(|l| l.0)
                        };
                        let pb = if long_a {
                            bb.asks.first().map(|l| l.0)
                        } else {
                            bb.bids.first().map(|l| l.0)
                        };
                        match (pa, pb) {
                            (Some(a), Some(b)) if a > 0.0 && b > 0.0 => basis_bps(a, b),
                            _ => None,
                        }
                    }
                    _ => None,
                };
                close_bbo.or_else(|| {
                    match (
                        deps.exec
                            .catalog
                            .get_quote_px(&inst.leg_a.exchange_id, &sym_a),
                        deps.exec
                            .catalog
                            .get_quote_px(&inst.leg_b.exchange_id, &sym_b),
                    ) {
                        (Some(pa), Some(pb)) if pa > 0.0 && pb > 0.0 => basis_bps(pa, pb),
                        _ => None,
                    }
                })
            };
            // P1-2(b): Hydrate empty BasisMidlineRing from SQLite after restart before
            // evaluating the exit basis timing gate.
            if let Some(b) = live_basis {
                hydrate_and_record_basis(
                    deps,
                    cache,
                    &BasisPersistCtx {
                        strategy_id: &inst.id,
                        ring_key: &ring_key,
                        pair_key: &pair_key,
                        window_hours: params.basis_window_hours,
                        ts_ms: ts,
                        basis_bps: b,
                    },
                )
                .await;
            } else if !cache
                .with_slot(&inst.id, |slot| {
                    slot.is_some_and(|s| s.rings.contains_key(&ring_key))
                })
            {
                let db = Arc::clone(&deps.db);
                let pk = pair_key.clone();
                let lookback_ms =
                    (params.basis_window_hours.clamp(0.5, 48.0) * 3_600_000.0) as i64;
                let since_ms = ts.saturating_sub(lookback_ms);
                let hist = tokio::task::spawn_blocking(move || {
                    load_rotation_basis_history(&db, &pk, since_ms)
                })
                .await
                .unwrap_or_default();
                cache.with_slot_mut(&inst.id, |slot| {
                    slot.rings.entry(ring_key.clone()).or_insert_with(|| {
                        let mut r = BasisMidlineRing::new(params.basis_window_hours);
                        r.hydrate(&hist);
                        r
                    });
                });
            }
            let wait_started = ensure_closing_wait_started(&mut state, ts);
            let eff_timing_timeout_min = params.timing_timeout_min;
            let exit_dec = cache.with_slot(&inst.id, |slot| {
                slot.and_then(|s| s.rings.get(&ring_key)).map(|ring| {
                    ring.evaluate_exit(
                        ts,
                        wait_started,
                        long_a,
                        params.exit_edge_bps,
                        eff_timing_timeout_min,
                    )
                })
            });
            if let Some(TimingDecision::Wait {
                edge_bps,
                needed_bps,
            }) = exit_dec
            {
                sync_protect_orders(deps, cache, inst, &mut state, params).await;
                update_stats_note(
                    deps,
                    &inst.id,
                    &format!(
                        "等待平仓基差 ({:.2}/{:.2} bps): {detail_reason}",
                        edge_bps, needed_bps
                    ),
                    ts,
                );
                persist_and_cache(deps, cache, inst, &state, ts).await;
                return;
            }
            // Before executing a non-urgent voluntary close (including after TimeoutExecute),
            // re-evaluate live executable L2 close PnL; revert to Holding if criteria no longer hold.
            let is_voluntary_close = matches!(
                reason.as_str(),
                "take_profit" | "migration_switch" | "arbiter_preempt" | "stale_yield_escape"
            );
            if is_voluntary_close {
                let mut recheck_legs = observe_legs(
                    deps,
                    inst,
                    &sym_a,
                    &sym_b,
                    0.0,
                    None,
                    state.accrued_funding_usd,
                );
                let caps =
                    venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
                let (cached_row, cached_eff_tp) = cache.with_slot(&inst.id, |slot| {
                    let row = slot.and_then(|s| s.last_cur_row.clone()).filter(|r| {
                        r.symbol.eq_ignore_ascii_case(&sym_a)
                            || r.symbol.eq_ignore_ascii_case(state.active_symbol.as_deref().unwrap_or(""))
                    });
                    let eff_tp = if row.is_some() {
                        slot.and_then(|s| s.last_effective_elastic_tp_bps)
                    } else {
                        None
                    };
                    (row, eff_tp)
                });
                let cur_row: Option<&crate::strategy::rotation::signal::RotationSignalRow> = cached_row.as_ref();
                let rt_fee_bps = cur_row.map(|r| r.round_trip_fee_bps).unwrap_or_else(|| {
                    fallback_round_trip_fee_bps_with_caps(
                        (taker_a, maker_a),
                        (taker_b, maker_b),
                        caps,
                    )
                });
                let entry_fee_usd = state
                    .entry_fee_usd
                    .filter(|v| v.is_finite())
                    .unwrap_or_else(|| {
                        position_notional_usd(
                            recheck_legs.qty_a,
                            recheck_legs.qty_b,
                            recheck_legs.mark_px,
                        ) * (0.5 * rt_fee_bps / 10_000.0)
                    });
                attach_executable_close_pnl(
                    &AttachClosePnlCtx {
                        deps,
                        inst,
                        sym_a: &sym_a,
                        sym_b: &sym_b,
                        taker_fee_a: taker_a,
                        taker_fee_b: taker_b,
                        entry_fee_usd,
                        now_ms: ts,
                    },
                    &mut recheck_legs,
                );
                let recheck_notional = if recheck_legs.qty_a.abs() > 0.0
                    && recheck_legs.mark_px.is_finite()
                    && recheck_legs.mark_px > 0.0
                {
                    recheck_legs.qty_a.abs() * recheck_legs.mark_px
                } else {
                    position_notional_usd(
                        recheck_legs.qty_a,
                        recheck_legs.qty_b,
                        recheck_legs.mark_px,
                    )
                };
                let exit_funding_usd = compute_effective_settled_funding_usd(
                    &SettledFundingCtx {
                        state: &state,
                        inst,
                        catalog: &deps.exec.catalog,
                        sym_a: &sym_a,
                        sym_b: &sym_b,
                        cur_row,
                        notional_usd: recheck_notional,
                        ts,
                    },
                )
                .filter(|v| v.is_finite())
                .unwrap_or(0.0);
                let buffer_usd = recheck_notional * (params.tp_buffer_bps / 10_000.0);
                let preempt_offer_still_valid = if reason == "arbiter_preempt" {
                    let holder_hourly_usd = cur_row
                        .map(|r| {
                            if direction_matches(state.direction, &r.direction) {
                                r.gross_apr_pct
                            } else {
                                -r.gross_apr_pct
                            }
                        })
                        .filter(|v| v.is_finite())
                        .map(|g| recheck_notional * (g / 100.0) / 8_760.0)
                        .unwrap_or(0.0);
                    deps.pair_leases
                        .check_preempt_offer_at(
                            &inst.leg_a.account_id,
                            &inst.leg_b.account_id,
                            &inst.id,
                            holder_hourly_usd,
                            ts,
                        )
                        .is_some()
                } else {
                    true
                };
                let still_valid = preempt_offer_still_valid
                    && match (
                        recheck_legs.has_executable_close_pnl,
                        recheck_legs.executable_close_pnl_usd,
                    ) {
                        (true, Some(exec_pnl)) if exec_pnl.is_finite() => {
                            let net_after_costs = exec_pnl + exit_funding_usd;
                            let real_net = net_after_costs - buffer_usd;
                            if reason == "take_profit" {
                                if params.take_profit_min_usd > 0.0 {
                                    real_net >= params.take_profit_min_usd
                                } else {
                                    let net_gain_bps = if recheck_notional > 0.0 {
                                        net_after_costs / recheck_notional * 10_000.0
                                    } else {
                                        0.0
                                    };
                                    let effective_tp_bps = cached_eff_tp
                                        .or_else(|| cur_row.map(|r| r.elastic_tp_bps));
                                    real_net >= 0.0
                                        && effective_tp_bps.is_some_and(|tp| {
                                            tp.is_finite()
                                                && tp > 0.0
                                                && net_gain_bps >= tp
                                        })
                                }
                            } else {
                                real_net >= 0.0
                            }
                        }
                        _ => false,
                    };
                if !still_valid {
                    let revert_reason = format!(
                        "平仓前 L2 复核 ({reason}) 未再满足盈利/保本门槛，撤回平仓恢复持仓"
                    );
                    cache.with_slot_mut(&inst.id, |slot| {
                        slot.last_revert_ms = Some(ts);
                        reset_close_maker_state(slot);
                    });
                    let (s_rev, rev_cmds) = step(
                        &state,
                        RotationEvent::RevertClosingToHolding {
                            now_ms: ts,
                            reason: revert_reason.clone(),
                        },
                        params,
                    );
                    state = s_rev;
                    persist_and_cache(deps, cache, inst, &state, ts).await;
                    for rc in rev_cmds {
                        match rc {
                            RotationCommand::Log(msg) => {
                                deps.exec.bus.log("info", "策略", msg);
                            }
                            RotationCommand::SyncProtect => {
                                sync_protect_orders(deps, cache, inst, &mut state, params)
                                    .await;
                            }
                            _ => {}
                        }
                    }
                    return;
                }
            }
        }
        run_close(
            deps,
            cache,
            inst,
            &mut state,
            &RunCloseCtx {
                params,
                base_sym: &base_sym,
                sym_a: &sym_a,
                sym_b: &sym_b,
                fees_a: (taker_a, maker_a),
                fees_b: (taker_b, maker_b),
                reason: &reason,
                urgent,
            },
        )
        .await;
    } else {
        reset_to_idle_and_persist(deps, cache, inst, &mut state, ts).await;
    }
}

pub(super) async fn tick_reconciling(ctx: TickCtx<'_>) {
    let TickCtx {
        deps,
        cache,
        inst,
        params,
        ts,
        mut state,
        ..
    } = ctx;
    if let Some(base_sym) = state.active_symbol.clone() {
        let Some((sym_a, sym_b)) =
            resolve_leg_symbols_or_pause(deps, cache, inst, &mut state, &base_sym, ts).await
        else {
            return;
        };
        replace_pair_streams(deps, inst, &sym_a, &sym_b);
        let reason = state
            .last_reason
            .clone()
            .unwrap_or_else(|| "单腿修复".into());
        run_reconcile(
            deps,
            cache,
            inst,
            &mut state,
            &RunReconcileCtx {
                params,
                sym_a: &sym_a,
                sym_b: &sym_b,
                reason: &reason,
            },
        )
        .await;
    } else {
        tracing::error!(
            "[rotation] 策略 {} 处于 Reconciling 但 active_symbol 为空，fail-closed 暂停保护",
            inst.id
        );
        fail_closed_reconciling_without_symbol(&mut state);
        persist_and_cache(deps, cache, inst, &state, ts).await;
    }
}

pub(super) async fn run_close(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: &RunCloseCtx<'_>,
) {
    let RunCloseCtx {
        params,
        base_sym,
        sym_a,
        sym_b,
        fees_a,
        fees_b,
        reason,
        urgent,
    } = *ctx;
    let mut legs = observe_legs(
        deps,
        inst,
        sym_a,
        sym_b,
        0.0,
        None,
        state.accrued_funding_usd,
    );
    let (step_a, step_b) = leg_step_sizes(deps, inst, sym_a, sym_b);
    let mut close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
    if close_qty <= 0.0 || !legs.is_hedged(step_a, step_b) {
        // Gate Closing -> Cooldown / Reconciling transitions on grace window & authoritative REST.
        if any_leg_in_grace(deps, inst) {
            return;
        }
        let Some(auth_legs) =
            fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &legs).await
        else {
            return;
        };
        legs = auth_legs;
        close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
        match decide_pre_close_legs(legs, step_a, step_b) {
            PreCloseLegsDecision::ProceedTwoLegClose => {}
            PreCloseLegsDecision::CompleteClose => {
                cache.with_slot_mut(&inst.id, reset_close_maker_state);
                cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, true).await;
                let prev_direction = state.direction;
                let prev_opened_at = state.opened_at_ms;
                let now = now_ms();
                complete_rotation_close(
                    deps,
                    cache,
                    inst,
                    state,
                    &RotationCloseCtx {
                        params,
                        fees_a,
                        fees_b,
                        base_sym,
                        sym_a,
                        sym_b,
                        prev_direction,
                        prev_opened_at,
                        mark_px: legs.mark_px,
                        fallback_cached_pnl: None,
                        reason,
                        urgent,
                        now,
                        cancel_open_orders: false,
                    },
                )
                .await;
                step_and_persist(
                    deps,
                    cache,
                    inst,
                    state,
                    RotationEvent::CloseCompleted {
                        now_ms: now,
                        reason: reason.to_string(),
                    },
                    params,
                    now,
                )
                .await;
                return;
            }
            PreCloseLegsDecision::ImbalanceDetected => {
                cache.with_slot_mut(&inst.id, reset_close_maker_state);
                cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, false).await;
                let now = now_ms();
                step_and_persist(
                    deps,
                    cache,
                    inst,
                    state,
                    RotationEvent::ImbalanceDetected {
                        now_ms: now,
                        reason: format!(
                            "平仓前检测到双腿不对称/单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
                            legs.qty_a, legs.qty_b
                        ),
                    },
                    params,
                    now,
                )
                .await;
                return;
            }
        }
    }

    let side_a = if legs.qty_a > 0.0 { "sell" } else { "buy" };
    let side_b = if legs.qty_b > 0.0 { "sell" } else { "buy" };
    let close_caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
    let close_maker_timeout_sec = {
        let leg_a_in = FundingLegInput {
            rate_raw: None,
            next_rate_raw: None,
            interval_hours: None,
            taker_fee: fees_a.0,
            maker_fee: fees_a.1,
        };
        let leg_b_in = FundingLegInput {
            rate_raw: None,
            next_rate_raw: None,
            interval_hours: None,
            taker_fee: fees_b.0,
            maker_fee: fees_b.1,
        };
        let resolved_role = resolve_maker_role_with_caps(
            MakerFeeRole::AutoLowFee,
            &leg_a_in,
            &leg_b_in,
            close_caps.0,
            close_caps.1,
        );
        let raw_timeout =
            crate::strategy::funding::compute_maker_timeout_sec(resolved_role, fees_a, fees_b);
        if reason == "migration_switch" {
            raw_timeout.min(15.0)
        } else {
            raw_timeout
        }
    };
    // Both legs confirmed hedged; cancel resting non-protect orders before arming
    // maker close timer or submitting close orders.
    cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, false).await;

    let now_close = now_ms();
    let escalate_ioc = if urgent {
        true
    } else {
        cache.with_slot_mut(&inst.id, |slot| {
            let started = *slot.close_maker_started_ms.get_or_insert(now_close);
            should_escalate_close_to_ioc(
                started,
                now_close,
                close_maker_timeout_sec,
                slot.close_maker_adverse_count,
            )
        })
    };
    let urgent = urgent || escalate_ioc;

    let origin = format!("strategy:{}:close", inst.id);

    let (mark_px_a, mark_px_b) = resolve_leg_mark_prices(deps, inst, sym_a, sym_b, legs.mark_px);
    let leg_a = LegExecSpec {
        account_id: inst.leg_a.account_id.clone(),
        exchange_id: inst.leg_a.exchange_id.clone(),
        symbol: sym_a.to_string(),
        side: side_a.to_string(),
        mark_px: mark_px_a,
        reduce_only: true,
        taker_fee: fees_a.0,
        maker_fee: fees_a.1,
    };
    let leg_b = LegExecSpec {
        account_id: inst.leg_b.account_id.clone(),
        exchange_id: inst.leg_b.exchange_id.clone(),
        symbol: sym_b.to_string(),
        side: side_b.to_string(),
        mark_px: mark_px_b,
        reduce_only: true,
        taker_fee: fees_b.0,
        maker_fee: fees_b.1,
    };

    let is_emergency_risk_close = urgent
        && matches!(
            reason,
            "corridor_breach"
                | "adverse_basis_stop"
                | "negative_funding"
                | "protect_failed"
                | "orphan_flatten"
        );
    let slip = if is_emergency_risk_close {
        params.order_slippage_bps.max(25.0)
    } else {
        params.order_slippage_bps
    };
    let (entry_px_a, entry_px_b) = observe_leg_entry_prices(deps, inst, sym_a, sym_b);
    let cancel_flag = deps.get_or_create_cancel_flag(&inst.id);
    let pre_close_cloids = deps.exec.orders.present_cloids();
    let outcome = execute_two_leg_with_cancel(
        &deps.exec,
        &TwoLegExecCtx {
            leg_a: &leg_a,
            leg_b: &leg_b,
            quantity: close_qty,
            maker_timeout_sec: if urgent {
                0.0
            } else {
                close_maker_timeout_sec
            },
            order_slippage_bps: slip,
            origin: &origin,
            cancel_flag: Some(&cancel_flag),
            action_label: "轮换平仓",
        },
    )
    .await;
    collect_new_cloids_for_origin(
        &deps.exec.orders,
        &pre_close_cloids,
        &origin,
        &mut state.close_cloids,
    );

    match outcome {
        TwoLegOutcome::Hedged {
            filled_qty,
            avg_px_a,
            avg_px_b,
            ref orphan_rollback,
            ..
        } => {
            maybe_record_orphan_rollback(deps, inst, base_sym, orphan_rollback.as_ref());
            cache.with_slot_mut(&inst.id, reset_close_maker_state);
            let (mut post_legs, both_live_healthy) =
                observe_legs_with_health(deps, inst, sym_a, sym_b, 0.0, None, 0.0);
            let mut post_flat = legs_both_flat(post_legs, step_a, step_b);
            let mut auth_confirmed =
                both_live_healthy && post_flat && filled_qty >= close_qty * CLOSE_COMPLETE_FILL_RATIO;
            if !auth_confirmed {
                if let Some(auth_legs) =
                    fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &post_legs).await
                {
                    post_legs = auth_legs;
                    post_flat = post_legs.both_flat(step_a, step_b);
                    auth_confirmed = true;
                }
            }
            let now = now_ms();
            let decision = decide_close_hedged_after_fill(
                post_legs,
                step_a,
                step_b,
                post_flat,
                auth_confirmed,
            );
            match decision {
                CloseHedgedDecision::CompleteClose => {
                    cache.with_slot_mut(&inst.id, |s| { s.last_non_flat_pnl = None; });
                    let prev_direction = state.direction;
                    let prev_opened_at = state.opened_at_ms;
                    let close_notional =
                        position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                    let est_fee = compute_est_round_trip_cost_usd(
                        legs.qty_a,
                        legs.qty_b,
                        legs.mark_px,
                        fallback_round_trip_fee_bps_with_caps(
                            fees_a,
                            fees_b,
                            venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id),
                        ),
                        None,
                    );
                    let cur_row_owned = evaluate_single_rotation_symbol_from_catalog(
                        &RotationSignalCtx {
                            catalog: &deps.exec.catalog,
                            bus: &deps.exec.bus,
                            streams: Some(&deps.exec.streams),
                            exchange_a: &inst.leg_a.exchange_id,
                            exchange_b: &inst.leg_b.exchange_id,
                            params,
                            fees_a: Some(fees_a),
                            fees_b: Some(fees_b),
                            now_ms: now,
                            pin_symbol: Some(base_sym),
                        },
                        base_sym,
                    );
                    let cur_row = cur_row_owned.as_ref();
                    let interval_ms = resolve_state_funding_interval_ms(
                        &deps.exec.catalog,
                        inst,
                        state,
                        cur_row.map(|r| r.leg_a_symbol.as_str()),
                        cur_row.map(|r| r.leg_b_symbol.as_str()),
                    );
                    accrue_final_funding_on_close_with_interval(
                        state,
                        now,
                        close_notional,
                        legs.mark_px,
                        cur_row,
                        interval_ms,
                    );
                    let total_notional = state.closed_tranche_notional_usd + close_notional;
                    let est_total_fee = state.closed_tranche_fee_usd + est_fee;
                    let recorded_entry_fee = state.entry_fee_usd.filter(|v| v.is_finite());
                    let origin = format!("strategy:{}", inst.id);
                    let total_fee = resolve_rotation_close_total_fee(RotationCloseFeeInput {
                        orders: &deps.exec.orders,
                        origin: &origin,
                        close_cloids: &state.close_cloids,
                        recorded_entry_fee,
                        prev_opened_at,
                        now,
                        est_total_fee,
                        has_orphan_rollback: orphan_rollback.is_some(),
                        has_closed_tranches: has_closed_tranches(state)
                            || (state.closed_tranche_fee_usd.is_finite()
                                && state.closed_tranche_fee_usd != 0.0),
                    });
                    let close_price_pnl = compute_leg_realized_price_pnl(
                        legs.qty_a, entry_px_a, avg_px_a, legs.qty_b, entry_px_b, avg_px_b,
                    )
                    .unwrap_or(legs.unrealized_pnl_usd);
                    let total_pnl = state.closed_tranche_pnl_usd + close_price_pnl;
                    finalize_rotation_cycle_accounting(
                        deps,
                        cache,
                        inst,
                        state,
                        FinalizeCycleAccountingCtx {
                            base_sym,
                            sym_a,
                            sym_b,
                            prev_direction,
                            prev_opened_at,
                            reason,
                            urgent,
                            notional_usd: total_notional,
                            fee_usd: total_fee,
                            realized_price_pnl_usd: total_pnl,
                            now_ms: now,
                            cancel_open_orders: true,
                        },
                    )
                    .await;
                    let net_close_pnl = total_pnl + state.accrued_funding_usd - total_fee;
                    state.last_close_loss_exit = !net_close_pnl.is_finite() || net_close_pnl < 0.0;
                    let (s_next, _) = step(
                        state,
                        RotationEvent::CloseCompleted {
                            now_ms: now,
                            reason: reason.to_string(),
                        },
                        params,
                    );
                    *state = s_next;
                }
                CloseHedgedDecision::ContinueClosing => {
                    if auth_confirmed && filled_qty > 0.0 {
                        let tranche_ratio = if close_qty > 0.0 && close_qty.is_finite() {
                            (filled_qty / close_qty).clamp(0.0, 1.0)
                        } else {
                            0.0
                        };
                        let tranche_notional =
                            position_notional_usd(filled_qty, filled_qty, legs.mark_px);
                        let tranche_fee = compute_est_round_trip_cost_usd(
                            filled_qty,
                            filled_qty,
                            legs.mark_px,
                            fallback_round_trip_fee_bps_with_caps(
                                fees_a,
                                fees_b,
                                venue_post_only_caps(
                                    &inst.leg_a.exchange_id,
                                    &inst.leg_b.exchange_id,
                                ),
                            ),
                            None,
                        );
                        let pre_close_notional =
                            position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                        let tranche_pnl = compute_leg_realized_price_pnl(
                            legs.qty_a.signum() * filled_qty,
                            entry_px_a,
                            avg_px_a,
                            legs.qty_b.signum() * filled_qty,
                            entry_px_b,
                            avg_px_b,
                        )
                        .unwrap_or(legs.unrealized_pnl_usd * tranche_ratio);
                        record_closed_tranche_with_funding(
                            deps,
                            inst,
                            state,
                            &ClosedTrancheFundingCtx {
                                params,
                                fees_a,
                                fees_b,
                                base_sym,
                                pre_close_notional_usd: pre_close_notional,
                                tranche_notional_usd: tranche_notional,
                                tranche_fee_usd: tranche_fee,
                                tranche_pnl_usd: tranche_pnl,
                                mark_px: legs.mark_px,
                                now,
                            },
                        );
                    }
                    let note = format!(
                        "平仓部分成交或未确认归零 ({:.6}/{:.6})，保持平仓状态等待下一轮继续平仓",
                        filled_qty, close_qty
                    );
                    state.phase = RotationPhase::Closing;
                    state.last_reason = Some(note.clone());
                    deps.exec.bus.log("info", "策略", note.clone());
                    update_stats_note(deps, &inst.id, &note, now);
                    sync_protect_orders(deps, cache, inst, state, params).await;
                }
                CloseHedgedDecision::ImbalanceDetected => {
                    if auth_confirmed && filled_qty > 0.0 {
                        let tranche_ratio = if close_qty > 0.0 && close_qty.is_finite() {
                            (filled_qty / close_qty).clamp(0.0, 1.0)
                        } else {
                            0.0
                        };
                        let tranche_notional =
                            position_notional_usd(filled_qty, filled_qty, legs.mark_px);
                        let tranche_fee = compute_est_round_trip_cost_usd(
                            filled_qty,
                            filled_qty,
                            legs.mark_px,
                            fallback_round_trip_fee_bps_with_caps(
                                fees_a,
                                fees_b,
                                venue_post_only_caps(
                                    &inst.leg_a.exchange_id,
                                    &inst.leg_b.exchange_id,
                                ),
                            ),
                            None,
                        );
                        let pre_close_notional =
                            position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
                        let tranche_pnl = compute_leg_realized_price_pnl(
                            legs.qty_a.signum() * filled_qty,
                            entry_px_a,
                            avg_px_a,
                            legs.qty_b.signum() * filled_qty,
                            entry_px_b,
                            avg_px_b,
                        )
                        .unwrap_or(legs.unrealized_pnl_usd * tranche_ratio);
                        record_closed_tranche_with_funding(
                            deps,
                            inst,
                            state,
                            &ClosedTrancheFundingCtx {
                                params,
                                fees_a,
                                fees_b,
                                base_sym,
                                pre_close_notional_usd: pre_close_notional,
                                tranche_notional_usd: tranche_notional,
                                tranche_fee_usd: tranche_fee,
                                tranche_pnl_usd: tranche_pnl,
                                mark_px: legs.mark_px,
                                now,
                            },
                        );
                    }
                    let imb_reason = format!(
                        "平仓后检测到单腿残留持仓 (A={:.6}, B={:.6})，进入单腿修复",
                        post_legs.qty_a, post_legs.qty_b
                    );
                    let (s_next, _) = step(
                        state,
                        RotationEvent::ImbalanceDetected {
                            now_ms: now,
                            reason: imb_reason,
                        },
                        params,
                    );
                    *state = s_next;
                }
            }
        }
        TwoLegOutcome::TradingBound { reason } => {
            cache.with_slot_mut(&inst.id, reset_close_maker_state);
            sync_protect_orders(deps, cache, inst, state, params).await;
            let (s_next, _) = step(
                state,
                RotationEvent::TradingBoundHit {
                    now_ms: now_ms(),
                    reason,
                },
                params,
            );
            *state = s_next;
        }
        TwoLegOutcome::Imbalanced {
            reason,
            filled_a,
            avg_a,
            filled_b,
            avg_b,
        } => {
            // W4: Preserve realized PnL & 1-leg equivalent notional/fee of any leg that already closed before Reconciling.
            let (ea_opt, eb_opt) = observe_leg_entry_prices(deps, inst, sym_a, sym_b);
            let mut notional_a = 0.0_f64;
            let mut notional_b = 0.0_f64;
            let mut partial_pnl = 0.0_f64;
            let long_a_opt = match state.direction {
                Some(DirectionChoice::LongAShortB) => Some(true),
                Some(DirectionChoice::ShortALongB) => Some(false),
                None => {
                    if legs.qty_a > 0.0 || legs.qty_b < 0.0 {
                        Some(true)
                    } else if legs.qty_a < 0.0 || legs.qty_b > 0.0 {
                        Some(false)
                    } else {
                        None
                    }
                }
            };
            let (mark_a, mark_b) = resolve_leg_mark_prices(deps, inst, sym_a, sym_b, legs.mark_px);
            if filled_a.is_finite() && filled_a > 0.0 {
                if let Some(px_a) = avg_a
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .or_else(|| (mark_a.is_finite() && mark_a > 0.0).then_some(mark_a))
                {
                    notional_a = filled_a * px_a;
                    if let (Some(long_a), Some(entry_a)) =
                        (long_a_opt, ea_opt.filter(|p| p.is_finite() && *p > 0.0))
                    {
                        partial_pnl += if long_a {
                            (px_a - entry_a) * filled_a
                        } else {
                            (entry_a - px_a) * filled_a
                        };
                    }
                }
            }
            if filled_b.is_finite() && filled_b > 0.0 {
                if let Some(px_b) = avg_b
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .or_else(|| (mark_b.is_finite() && mark_b > 0.0).then_some(mark_b))
                {
                    notional_b = filled_b * px_b;
                    if let (Some(long_a), Some(entry_b)) =
                        (long_a_opt, eb_opt.filter(|p| p.is_finite() && *p > 0.0))
                    {
                        partial_pnl += if long_a {
                            (entry_b - px_b) * filled_b
                        } else {
                            (px_b - entry_b) * filled_b
                        };
                    }
                }
            }
            let partial_notional = 0.5 * (notional_a + notional_b);
            let caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
            let (entry_fee_a, entry_fee_b) = entry_leg_fee_rates_with_caps(fees_a, fees_b, caps);
            let fin_pos = |v: f64| if v.is_finite() && v > 0.0 { v } else { 0.0 };
            let raw_partial_fee = notional_a * (fin_pos(entry_fee_a) + fin_pos(fees_a.0))
                + notional_b * (fin_pos(entry_fee_b) + fin_pos(fees_b.0));
            let partial_fee = if raw_partial_fee.is_finite() && raw_partial_fee > 0.0 {
                raw_partial_fee
            } else {
                0.0
            };
            let pre_close_notional = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
            let now = now_ms();
            if partial_notional > 0.0 || partial_pnl != 0.0 {
                record_closed_tranche_with_funding(
                    deps,
                    inst,
                    state,
                    &ClosedTrancheFundingCtx {
                        params,
                        fees_a,
                        fees_b,
                        base_sym,
                        pre_close_notional_usd: pre_close_notional,
                        tranche_notional_usd: partial_notional,
                        tranche_fee_usd: partial_fee,
                        tranche_pnl_usd: partial_pnl,
                        mark_px: legs.mark_px,
                        now,
                    },
                );
            }
            cache.with_slot_mut(&inst.id, reset_close_maker_state);
            let (s_next, _) = step(
                state,
                RotationEvent::ImbalanceDetected {
                    now_ms: now,
                    reason,
                },
                params,
            );
            *state = s_next;
        }
        TwoLegOutcome::NoFill { stop_reason, .. } => {
            if reason == "migration_switch" {
                cache.with_slot_mut(&inst.id, reset_close_maker_state);
                let (s_next, _) = step(
                    state,
                    RotationEvent::RevertClosingToHolding {
                        now_ms: now_ms(),
                        reason: format!(
                            "迁移轮换单次挂单未成交 ({})，恢复持仓监控",
                            maker_stop_reason_label(stop_reason)
                        ),
                    },
                    params,
                );
                *state = s_next;
            } else if matches!(
                stop_reason,
                Some(MakerStopReason::AdverseDrift | MakerStopReason::ToxicObi)
            ) {
                cache.with_slot_mut(&inst.id, |slot| {
                    slot.close_maker_adverse_count =
                        slot.close_maker_adverse_count.saturating_add(1);
                });
            }
            sync_protect_orders(deps, cache, inst, state, params).await;
        }
        TwoLegOutcome::RolledBack {
            ref orphan_rollback,
            ..
        } => {
            maybe_record_orphan_rollback(deps, inst, base_sym, orphan_rollback.as_ref());
            sync_protect_orders(deps, cache, inst, state, params).await;
        }
    }
    persist_and_cache(deps, cache, inst, state, now_ms()).await;
}

pub(super) fn promote_reconciled_to_holding(state: &mut RotationState, legs: &ObservedLegs, now_ms: i64) {
    state.phase = RotationPhase::Holding;
    state.resume_at_ms = None;
    state.close_urgent = false;
    state.wait_started_ms = None;
    state.last_reason = None;
    if state.opened_at_ms.is_none() {
        state.reset_cycle_fields();
        state.opened_at_ms = Some(now_ms);
    }
    if !state.anchor_px.is_some_and(|v| v.is_finite() && v > 0.0)
        && legs.mark_px.is_finite()
        && legs.mark_px > 0.0
    {
        state.anchor_px = Some(legs.mark_px);
    }
    if !state.target_qty.is_some_and(|v| v.is_finite() && v > 0.0) {
        let matched = legs.qty_a.abs().min(legs.qty_b.abs());
        if matched.is_finite() && matched > 0.0 {
            state.target_qty = Some(matched);
        }
    }
    if legs.qty_a.is_finite() && legs.qty_a != 0.0 {
        let observed_dir = if legs.qty_a > 0.0 {
            DirectionChoice::LongAShortB
        } else {
            DirectionChoice::ShortALongB
        };
        if state.direction != Some(observed_dir) {
            state.direction = Some(observed_dir);
        }
    }
}

pub(super) fn complete_unopened_flat_reconcile(
    state: &mut RotationState,
    params: &RotationParams,
    now_ms: i64,
    reason: &str,
) {
    // Clear active fields before ReconcileCompleted so `had_active` is false
    // and `cycle_count` is not incremented for a cycle that never opened.
    state.active_symbol = None;
    state.leg_a_symbol = None;
    state.leg_b_symbol = None;
    state.target_qty = None;
    state.anchor_px = None;
    state.direction = None;
    state.wait_started_ms = None;
    let (s_next, _) = step(
        state,
        RotationEvent::ReconcileCompleted {
            now_ms,
            reason: reason.to_string(),
        },
        params,
    );
    *state = s_next;
}

pub(super) async fn run_reconcile(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: &RunReconcileCtx<'_>,
) {
    let RunReconcileCtx {
        params,
        sym_a,
        sym_b,
        reason,
    } = *ctx;
    // P0-3: Do NOT defer reconciliation for the 5s grace window; `run_reconcile`
    // queries authoritative dual-leg REST positions immediately below.
    let (step_a, step_b) = leg_step_sizes(deps, inst, sym_a, sym_b);
    let base_legs = observe_legs(deps, inst, sym_a, sym_b, 0.0, None, 0.0);
    let Some((legs, upnl_a, upnl_b)) =
        fetch_authoritative_observed_legs_detailed(deps, inst, sym_a, sym_b, &base_legs).await
    else {
        return;
    };
    if legs.is_hedged(step_a, step_b) {
        let now = now_ms();
        promote_reconciled_to_holding(state, &legs, now);
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[轮动对账] 策略 {} 权威查仓确认双腿仍保持对冲（A={:.6}, B={:.6}），恢复持仓监控而非单腿强平",
                inst.display_tag(),
                legs.qty_a,
                legs.qty_b
            ),
        );
        persist_and_cache(deps, cache, inst, state, now).await;
        sync_protect_orders(deps, cache, inst, state, params).await;
        return;
    }
    if legs.both_flat(step_a, step_b) && state.opened_at_ms.is_none() {
        let now = now_ms();
        cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, true).await;
        cache.with_slot_mut(&inst.id, |s| { s.last_non_flat_pnl = None; });
        clear_active_symbol_and_invalidate(deps, inst);
        complete_unopened_flat_reconcile(state, params, now, reason);
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[轮动对账] 策略 {} 权威查仓确认双腿空仓且未曾建仓完成，跳过计次与费用记账并进入冷却",
                inst.display_tag()
            ),
        );
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }
    cancel_both_legs_open_orders(deps, inst, sym_a, sym_b, false).await;

    let (mark_px_a, mark_px_b) = resolve_leg_mark_prices(deps, inst, sym_a, sym_b, legs.mark_px);
    let origin = format!("strategy:{}:reconcile", inst.id);
    let eps_a = step_a.max(1e-9);
    let eps_b = step_b.max(1e-9);

    let res_a = if legs.qty_a.abs() >= eps_a {
        let orig_side = if legs.qty_a > 0.0 { "buy" } else { "sell" };
        execution::flatten_leg_with_steps_detailed(
            &deps.exec,
            &execution::FlattenLegParams {
                account_id: &inst.leg_a.account_id,
                exchange_id: &inst.leg_a.exchange_id,
                symbol: sym_a,
                original_side: orig_side,
                excess: legs.qty_a.abs(),
                fallback_px: mark_px_a,
                origin: &origin,
                base_slippage_bps: 0.0,
            },
            ORPHAN_SLIPPAGE_STEPS,
        )
        .await
        .map(Some)
    } else {
        Ok(None)
    };

    let res_b = if legs.qty_b.abs() >= eps_b {
        let orig_side = if legs.qty_b > 0.0 { "buy" } else { "sell" };
        execution::flatten_leg_with_steps_detailed(
            &deps.exec,
            &execution::FlattenLegParams {
                account_id: &inst.leg_b.account_id,
                exchange_id: &inst.leg_b.exchange_id,
                symbol: sym_b,
                original_side: orig_side,
                excess: legs.qty_b.abs(),
                fallback_px: mark_px_b,
                origin: &origin,
                base_slippage_bps: 0.0,
            },
            ORPHAN_SLIPPAGE_STEPS,
        )
        .await
        .map(Some)
    } else {
        Ok(None)
    };

    let fees_a = account_fees_fraction(&deps.db, &inst.leg_a.account_id).unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_a.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });
    let fees_b = account_fees_fraction(&deps.db, &inst.leg_b.account_id).unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_b.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });
    let record_partial_reconcile_fills = |st: &mut RotationState,
                                          ra: &Result<Option<crate::core::types::OrderInfo>, execution::FlattenAttemptErr>,
                                          rb: &Result<Option<crate::core::types::OrderInfo>, execution::FlattenAttemptErr>,
                                          now_ts: i64|
     -> f64 {
        let extract_filled = |r: &Result<Option<crate::core::types::OrderInfo>, execution::FlattenAttemptErr>, cap: f64| -> f64 {
            let raw = match r {
                Ok(Some(o)) => o.filled_quantity,
                Ok(None) => 0.0,
                Err(e) => e.filled_qty,
            };
            if raw.is_finite() && raw > 0.0 {
                raw.min(cap)
            } else {
                0.0
            }
        };
        let filled_a = extract_filled(ra, legs.qty_a.abs());
        let filled_b = extract_filled(rb, legs.qty_b.abs());
        if filled_a <= 1e-12 && filled_b <= 1e-12 {
            return 0.0;
        }
        let extract_avg_px = |r: &Result<Option<crate::core::types::OrderInfo>, execution::FlattenAttemptErr>, fallback: f64| -> f64 {
            let raw = match r {
                Ok(Some(o)) => o.average_fill_price,
                Ok(None) => None,
                Err(e) => e.average_fill_price,
            };
            raw.filter(|p| p.is_finite() && *p > 0.0).unwrap_or(fallback)
        };
        let px_a = extract_avg_px(ra, mark_px_a);
        let px_b = extract_avg_px(rb, mark_px_b);
        let (part_notional, part_fee, part_upnl) =
            compute_reconcile_fill_tranche(&ReconcileFillTrancheInput {
                filled_a,
                filled_b,
                pre_qa: legs.qty_a,
                pre_qb: legs.qty_b,
                px_a,
                px_b,
                upnl_a,
                upnl_b,
                fees_a,
                fees_b,
                caps: venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id),
            });
        let pre_close_notional = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
        let funding_sym = st
            .active_symbol
            .clone()
            .unwrap_or_else(|| sym_a.to_string());
        record_closed_tranche_with_funding(
            deps,
            inst,
            st,
            &ClosedTrancheFundingCtx {
                params,
                fees_a,
                fees_b,
                base_sym: &funding_sym,
                pre_close_notional_usd: pre_close_notional,
                tranche_notional_usd: part_notional,
                tranche_fee_usd: part_fee,
                tranche_pnl_usd: part_upnl,
                mark_px: legs.mark_px,
                now: now_ts,
            },
        );
        part_notional
    };

    let now = now_ms();
    if let Some(bound_err) = [res_a.as_ref().err(), res_b.as_ref().err()]
        .into_iter()
        .flatten()
        .find(|e| crate::core::error::is_trading_bound_error(&e.message))
        .map(|e| e.message.clone())
    {
        record_partial_reconcile_fills(state, &res_a, &res_b, now);
        let (s_next, _) = step(
            state,
            RotationEvent::TradingBoundHit {
                now_ms: now,
                reason: bound_err,
            },
            params,
        );
        *state = s_next;
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }
    if res_a.is_err() || res_b.is_err() {
        record_partial_reconcile_fills(state, &res_a, &res_b, now);
        let err = res_a
            .as_ref()
            .err()
            .or_else(|| res_b.as_ref().err())
            .map(|e| e.message.clone())
            .unwrap_or_default();
        let note = format!("单腿修复平仓失败，保持修复状态重试: {err}");
        state.phase = RotationPhase::Reconciling;
        state.last_reason = Some(note.clone());
        update_stats_note(deps, &inst.id, &note, now);
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }

    // Event-driven post-flatten wake: give WS position push up to 600ms to confirm
    // zero before hitting REST so read-your-writes lag does not trigger duplicate flattens.
    {
        let reconcile = deps.exec.sync.reconcile_state();
        let notify_a = reconcile.position_notifier(&inst.leg_a.account_id);
        let notify_b = reconcile.position_notifier(&inst.leg_b.account_id);
        let _ = tokio::time::timeout(std::time::Duration::from_millis(600), async {
            tokio::select! {
                _ = notify_a.notified() => {}
                _ = notify_b.notified() => {}
            }
        })
        .await;
    }
    // Verify post-flatten authoritative REST positions are flat on both legs before completing.
    let post_flat = fetch_authoritative_observed_legs(deps, inst, sym_a, sym_b, &legs)
        .await
        .is_some_and(|post| post.both_flat(step_a, step_b));
    if !post_flat {
        record_partial_reconcile_fills(state, &res_a, &res_b, now);
        let note = "单腿修复后 REST 核验尚未归零或查仓失败，保持修复状态等待重试".to_string();
        state.phase = RotationPhase::Reconciling;
        state.last_reason = Some(note.clone());
        update_stats_note(deps, &inst.id, &note, now);
        persist_and_cache(deps, cache, inst, state, now).await;
        return;
    }

    let prev_direction = state.direction;
    let prev_opened_at = state.opened_at_ms;
    let prev_base_sym = state
        .active_symbol
        .clone()
        .unwrap_or_else(|| sym_a.to_string());
    let _ = record_partial_reconcile_fills(state, &res_a, &res_b, now);
    let canonical_reason = match reason {
        "orphan_flatten" | "imbalance_reconcile" => reason,
        _ => "imbalance_reconcile",
    };
    complete_rotation_close(
        deps,
        cache,
        inst,
        state,
        &RotationCloseCtx {
            params,
            fees_a,
            fees_b,
            base_sym: &prev_base_sym,
            sym_a,
            sym_b,
            prev_direction,
            prev_opened_at,
            mark_px: legs.mark_px,
            fallback_cached_pnl: Some((legs.unrealized_pnl_usd, None)),
            reason: canonical_reason,
            urgent: true,
            now,
            cancel_open_orders: true,
        },
    )
    .await;
    let (s_next, _) = step(
        state,
        RotationEvent::ReconcileCompleted {
            now_ms: now,
            reason: canonical_reason.to_string(),
        },
        params,
    );
    *state = s_next;
    persist_and_cache(deps, cache, inst, state, now).await;
}


/// True when a non-urgent `Closing` wait must immediately escalate to urgent close
/// because the live mark price has breached the soft close corridor.
pub(super) fn should_escalate_closing_to_urgent(
    urgent: bool,
    mark_px: f64,
    corridor: Option<&crate::strategy::rotation::corridor::CorridorPlan>,
) -> bool {
    !urgent && corridor.is_some_and(|plan| is_close_corridor_breached(mark_px, plan))
}

/// P1-2(a): Escalate a non-urgent `Closing` wait immediately to forced close
/// when funding flips severely negative (`APR < -20%`).
pub(super) fn should_escalate_closing_funding_to_urgent(
    urgent: bool,
    current_gross_apr_pct: Option<f64>,
) -> bool {
    !urgent
        && current_gross_apr_pct.is_some_and(|apr| apr.is_finite() && apr < -20.0)
}

/// Resolve distinct per-leg mark prices (`live position mark_price` -> `catalog` -> `fallback_px`).
pub(super) fn resolve_leg_mark_prices(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    fallback_px: f64,
) -> (f64, f64) {
    let find_mark = |acc_id: &str, ex_id: &str, sym: &str| -> f64 {
        deps.exec
            .sync
            .get_live(acc_id)
            .and_then(|a| {
                a.positions
                    .iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .map(|p| p.mark_price)
            })
            .filter(|p| p.is_finite() && *p > 0.0)
            .or_else(|| {
                deps.exec
                    .catalog
                    .get_quote_px(ex_id, sym)
                    .filter(|p| p.is_finite() && *p > 0.0)
            })
            .unwrap_or(fallback_px)
    };
    (
        find_mark(&inst.leg_a.account_id, &inst.leg_a.exchange_id, sym_a),
        find_mark(&inst.leg_b.account_id, &inst.leg_b.exchange_id, sym_b),
    )
}

/// Cancel open orders on both legs and return `true` iff every cancel succeeded.
pub(super) async fn cancel_both_legs_open_orders_checked(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    include_protect: bool,
) -> bool {
    let ((_, ok_a), (_, ok_b)) = tokio::join!(
        execution::cancel_open_orders_for_leg_with_status(
            &deps.exec,
            &inst.leg_a.account_id,
            sym_a,
            include_protect,
        ),
        execution::cancel_open_orders_for_leg_with_status(
            &deps.exec,
            &inst.leg_b.account_id,
            sym_b,
            include_protect,
        ),
    );
    ok_a && ok_b
}

/// Best-effort cancel open orders (and optionally protective TP/SL orders) on both legs.
pub(super) async fn cancel_both_legs_open_orders(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    include_protect: bool,
) {
    let _ = cancel_both_legs_open_orders_checked(deps, inst, sym_a, sym_b, include_protect).await;
}

/// Minimum filled fraction of `close_qty` required to consider a close complete
/// without keeping `RotationPhase::Closing` for the next tick.
pub(super) const CLOSE_COMPLETE_FILL_RATIO: f64 = 0.98;

#[derive(Debug, PartialEq)]
pub(super) enum OpeningRecoveryDecision {
    Wait,
    OpenCompleted { anchor_px: f64, filled_qty: f64 },
    OpenAborted,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum ZeroCloseQtyDecision {
    CompleteClose,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum PreCloseLegsDecision {
    ProceedTwoLegClose,
    CompleteClose,
    ImbalanceDetected,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum CloseHedgedDecision {
    CompleteClose,
    ContinueClosing,
    ImbalanceDetected,
}

/// Decide how `RotationPhase::Opening` crash-recovery should proceed after gating on
/// startup grace window and authoritative REST positions.
pub(super) fn decide_opening_recovery(
    in_grace: bool,
    auth_legs: Option<ObservedLegs>,
    all_cancels_ok: bool,
    step_a: f64,
    step_b: f64,
) -> OpeningRecoveryDecision {
    if in_grace {
        return OpeningRecoveryDecision::Wait;
    }
    let Some(legs) = auth_legs else {
        return OpeningRecoveryDecision::Wait;
    };
    if legs.is_hedged(step_a, step_b) {
        OpeningRecoveryDecision::OpenCompleted {
            anchor_px: legs.mark_px,
            filled_qty: legs.qty_a.abs().min(legs.qty_b.abs()),
        }
    } else if legs.both_flat(step_a, step_b) {
        if all_cancels_ok {
            OpeningRecoveryDecision::OpenAborted
        } else {
            OpeningRecoveryDecision::Wait
        }
    } else {
        OpeningRecoveryDecision::ImbalanceDetected
    }
}

/// True when both legs are flat relative to their respective venue step sizes.
pub(super) fn legs_both_flat(legs: ObservedLegs, step_a: f64, step_b: f64) -> bool {
    legs.both_flat(step_a, step_b)
}

/// Decide how `run_close` should proceed when `close_qty <= 0.0`.
pub(super) fn decide_zero_close_qty(legs: ObservedLegs, step_a: f64, step_b: f64) -> ZeroCloseQtyDecision {
    if legs_both_flat(legs, step_a, step_b) {
        ZeroCloseQtyDecision::CompleteClose
    } else {
        ZeroCloseQtyDecision::ImbalanceDetected
    }
}

/// Decide how `run_close` should proceed after authoritative REST confirmation when
/// `close_qty <= 0.0` or `!legs.is_hedged(step_a, step_b)`.
pub(super) fn decide_pre_close_legs(legs: ObservedLegs, step_a: f64, step_b: f64) -> PreCloseLegsDecision {
    let close_qty = legs.qty_a.abs().min(legs.qty_b.abs());
    if close_qty <= 0.0 {
        return match decide_zero_close_qty(legs, step_a, step_b) {
            ZeroCloseQtyDecision::CompleteClose => PreCloseLegsDecision::CompleteClose,
            ZeroCloseQtyDecision::ImbalanceDetected => PreCloseLegsDecision::ImbalanceDetected,
        };
    }
    if legs.both_flat(step_a, step_b) {
        PreCloseLegsDecision::CompleteClose
    } else if !legs.is_hedged(step_a, step_b) {
        PreCloseLegsDecision::ImbalanceDetected
    } else {
        PreCloseLegsDecision::ProceedTwoLegClose
    }
}

/// Decide whether a hedged close fill completed the close, must keep `Closing`,
/// or left residual single-leg exposure that must route to `Reconciling`.
pub(super) fn decide_close_hedged(
    post_legs: ObservedLegs,
    step_a: f64,
    step_b: f64,
    post_legs_both_flat: bool,
) -> CloseHedgedDecision {
    if post_legs_both_flat {
        return CloseHedgedDecision::CompleteClose;
    }
    if post_legs.both_flat(step_a, step_b) {
        return CloseHedgedDecision::ContinueClosing;
    }
    let residual_asymmetry = (post_legs.qty_a.abs() - post_legs.qty_b.abs()).abs();
    let step_tol = step_a.max(step_b).max(1e-9);
    if residual_asymmetry > step_tol || !post_legs.is_hedged(step_a, step_b) {
        CloseHedgedDecision::ImbalanceDetected
    } else {
        CloseHedgedDecision::ContinueClosing
    }
}

/// P1-1: Never mask an asymmetric partial close inside `ContinueClosing`.
/// Only `CompleteClose` requires `auth_confirmed == true`; an observed imbalance
/// routes immediately to `ImbalanceDetected` (`Reconciling`).
pub(super) fn decide_close_hedged_after_fill(
    post_legs: ObservedLegs,
    step_a: f64,
    step_b: f64,
    post_legs_both_flat: bool,
    auth_confirmed: bool,
) -> CloseHedgedDecision {
    if !auth_confirmed {
        if !post_legs.both_flat(step_a, step_b)
            && matches!(
                decide_close_hedged(post_legs, step_a, step_b, post_legs_both_flat),
                CloseHedgedDecision::ImbalanceDetected
            )
        {
            return CloseHedgedDecision::ImbalanceDetected;
        }
        return CloseHedgedDecision::ContinueClosing;
    }
    decide_close_hedged(post_legs, step_a, step_b, post_legs_both_flat)
}

