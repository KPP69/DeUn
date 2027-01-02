//! Rotation holding phase, funding accrual, and corridor evaluation (split from `rotation/exec.rs`).

use super::*;

pub(super) async fn tick_holding(ctx: TickCtx<'_>) {
    let TickCtx {
        deps,
        cache,
        inst,
        master_on: _,
        params,
        ts,
        fees_a,
        fees_b,
        taker_a,
        maker_a,
        taker_b,
        maker_b,
        mut state,
    } = ctx;
    let Some(base_sym) = state.active_symbol.clone() else {
        reset_to_idle_and_persist(deps, cache, inst, &mut state, ts).await;
        return;
    };
    let Some((sym_a, sym_b)) =
        resolve_leg_symbols_or_pause(deps, cache, inst, &mut state, &base_sym, ts).await
    else {
        return;
    };
    // Live signal refresh for current APR, migration payback detection, and basis ring feed.
    // Pin the active held symbol so pool_limit truncation never drops it.
    let report = analyze_rotation_signals_with_pin(&RotationSignalCtx {
        catalog: &deps.exec.catalog,
        bus: &deps.exec.bus,
        streams: Some(&deps.exec.streams),
        exchange_a: &inst.leg_a.exchange_id,
        exchange_b: &inst.leg_b.exchange_id,
        params,
        fees_a,
        fees_b,
        now_ms: ts,
        pin_symbol: state.active_symbol.as_deref(),
    });
    // Keep competing pool symbols subscribed alongside the active pair so
    // `migration_switch` / `has_better_candidate` retain live L2 depth during Holding.
    let owner = format!("strategy:{}", inst.id);
    let mut wanted_keys = idle_wanted_stream_keys(
        &report.rows,
        &inst.leg_a.exchange_id,
        &inst.leg_b.exchange_id,
    );
    let active_a = (inst.leg_a.exchange_id.clone(), sym_a.clone());
    if !wanted_keys.contains(&active_a) {
        wanted_keys.push(active_a);
    }
    let active_b = (inst.leg_b.exchange_id.clone(), sym_b.clone());
    if !wanted_keys.contains(&active_b) {
        wanted_keys.push(active_b);
    }
    deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
    let (step_a, step_b) = leg_step_sizes(deps, inst, &sym_a, &sym_b);
    let cur_row = report
        .rows
        .iter()
        .find(|r| r.symbol.eq_ignore_ascii_case(&base_sym));
    if let Some(cr) = cur_row {
        cache.with_slot_mut(&inst.id, |slot| {
            if slot
                .last_cur_row
                .as_ref()
                .is_none_or(|prev| !prev.symbol.eq_ignore_ascii_case(&cr.symbol))
            {
                slot.last_effective_elastic_tp_bps = None;
            }
            slot.last_cur_row = Some(cr.clone());
        });
    }
    let caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
    let rt_fee_bps = cur_row.map(|r| r.round_trip_fee_bps).unwrap_or_else(|| {
        fallback_round_trip_fee_bps_with_caps(
            (taker_a, maker_a),
            (taker_b, maker_b),
            caps,
        )
    });
    let depth_cost_bps = cur_row.and_then(|r| r.depth_cost_bps);
    let mut legs = observe_legs(
        deps,
        inst,
        &sym_a,
        &sym_b,
        rt_fee_bps,
        depth_cost_bps,
        state.accrued_funding_usd,
    );
    // Exchange `unrealized_pnl_usd` excludes entry fees; include realized entry fee
    // (or configured one-way fee fallback) so `real_net_pnl` never double-counts
    // entry slippage yet never omits entry fee.
    let entry_fee_usd = state
        .entry_fee_usd
        .filter(|v| v.is_finite())
        .unwrap_or_else(|| {
            position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px)
                * (0.5 * rt_fee_bps / 10_000.0)
        });
    legs.est_round_trip_cost_usd += entry_fee_usd;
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
        &mut legs,
    );
    let in_revert_cooldown = cache.with_slot(&inst.id, |slot| {
        slot.and_then(|sl| sl.last_revert_ms)
            .is_some_and(|t| ts.saturating_sub(t) < 15_000)
    });
    if in_revert_cooldown {
        legs.has_executable_close_pnl = false;
    }
    let mut report = report;
    report.active_symbol = Some(base_sym.clone());
    report.active_phase = Some(canonical_status_phase(state.phase).to_string());
    let held_notional = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
    let held_qty = legs.qty_a.abs().max(legs.qty_b.abs());
    let eff_lev = if params.margin_per_leg_usd > 0.0 {
        held_notional / params.margin_per_leg_usd
    } else {
        0.0
    };
    if let Some(row) = report
        .rows
        .iter_mut()
        .find(|r| r.symbol.eq_ignore_ascii_case(&base_sym))
    {
        row.is_active_holding = true;
        row.active_holding_notional_usd = Some(held_notional);
        row.active_holding_qty = Some(held_qty);
        row.active_effective_leverage = Some(eff_lev);
    }
    let cur_row = report
        .rows
        .iter()
        .find(|r| r.symbol.eq_ignore_ascii_case(&base_sym));

    let current_gross_apr_pct = cur_row.map(|r| {
        if direction_matches(state.direction, &r.direction) {
            r.gross_apr_pct
        } else {
            -r.gross_apr_pct
        }
    });
    let current_net_apr_pct = cur_row.and_then(|r| {
        if !r.has_fresh_book || r.depth_cost_bps.is_none() {
            return None;
        }
        let base_net = if direction_matches(state.direction, &r.direction) {
            r.net_apr_pct
        } else {
            opposite_direction_net_apr_pct(r)
        };
        // Entry cost is already sunk while holding: add back 0.5 * effective_cost_bps
        // annualized over the reference hold horizon so live holding net APR matches Tier P.
        let eff_cost = if r.effective_cost_bps.is_finite() {
            r.effective_cost_bps.max(0.0)
        } else {
            0.0
        };
        let hold_h = if r.auto_hold_max.is_finite() && r.auto_hold_max > 0.0 {
            (r.auto_hold_max / 60.0).max(1.0)
        } else {
            (DEFAULT_AUTO_HOLD_MAX / 60.0).max(1.0)
        };
        let sunk_entry_apr = (0.5 * eff_cost / 100.0) * (8_760.0 / hold_h);
        Some(base_net + sunk_entry_apr)
    });
    let mut next_funding_time_ms = cur_row.and_then(|r| r.next_funding_time_ms);
    let auto_hold_max = cur_row
        .map(|r| r.auto_hold_max)
        .unwrap_or(DEFAULT_AUTO_HOLD_MAX);
    let switch_migration_justified = is_switch_migration_justified(
        &base_sym,
        state.direction,
        cur_row,
        &report.rows,
        auto_hold_max,
    );

    // Feed basis midline ring (hydrated from SQLite) while holding so exit timing gate is warm.
    if let Some(b) = cur_row.and_then(|r| r.raw_basis_bps) {
        let ring_key = format!("{}:{}", inst.id, base_sym);
        let pair_key = rotation_basis_pair_key(
            &inst.leg_a.exchange_id,
            &sym_a,
            &inst.leg_b.exchange_id,
            &sym_b,
        );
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
    }

    // Gate Holding -> Reconciling / Cooldown transitions on grace window & authoritative REST.
    if legs.both_flat(step_a, step_b) || !legs.is_hedged(step_a, step_b) {
        let adl_suspected = is_suspected_adl_or_external_reduction(
            &deps.exec,
            &inst.id,
            (&inst.leg_a.account_id, &inst.leg_b.account_id),
            &state,
            &legs,
            (step_a, step_b),
            ts,
        );
        if adl_suspected {
            let in_backoff = cache.with_slot(&inst.id, |slot| {
                slot.and_then(|sl| sl.adl_probe_backoff_until_ms)
                    .is_some_and(|until| ts < until)
            });
            if in_backoff {
                return;
            }
            let should_log = cache.with_slot_mut(&inst.id, |sl| {
                if sl
                    .last_adl_warn_log_ms
                    .is_none_or(|last| ts.saturating_sub(last) >= 15_000)
                {
                    sl.last_adl_warn_log_ms = Some(ts);
                    true
                } else {
                    false
                }
            });
            if should_log {
                deps.exec.bus.log(
                    "warn",
                    "策略",
                    format!(
                        "[ADL/外部减仓快速感知] {}/{} {} 持仓失衡 (A={:.6}, B={:.6}) 且无在途/未决单，跳过宽限期立即核查",
                        inst.leg_a.exchange_id, inst.leg_b.exchange_id, base_sym, legs.qty_a, legs.qty_b
                    ),
                );
            }
        } else if any_leg_in_grace(deps, inst) {
            return;
        }
        let Some(auth_legs) =
            fetch_authoritative_observed_legs(deps, inst, &sym_a, &sym_b, &legs).await
        else {
            if adl_suspected {
                cache.with_slot_mut(&inst.id, |sl| {
                    sl.adl_probe_fail_streak = sl.adl_probe_fail_streak.saturating_add(1);
                    let backoff_ms = adl_probe_backoff_ms(sl.adl_probe_fail_streak);
                    sl.adl_probe_backoff_until_ms = Some(ts.saturating_add(backoff_ms));
                });
            }
            return;
        };
        cache.with_slot_mut(&inst.id, |sl| {
            sl.adl_probe_fail_streak = 0;
            sl.adl_probe_backoff_until_ms = None;
        });
        legs = auth_legs;
    }

    // Safe Rebase check: ONLY after confirming both legs are actively hedged,
    // re-center corridor anchor if price drifted >= 1% and both legs' native
    // liquidation prices remain safely outside `min_corridor_pct`.
    if !legs.both_flat(step_a, step_b) && legs.is_hedged(step_a, step_b) {
        if let Some(anchor) = state.anchor_px {
            let (liq_a, liq_b) = observe_liq_prices(deps, inst, &sym_a, &sym_b);
            if can_safely_rebase(
                anchor,
                legs.mark_px,
                liq_a,
                liq_b,
                params.min_corridor_pct,
            ) {
                state.anchor_px = Some(legs.mark_px);
            }
        }
    }

    let corridor = build_corridor_for_holding(deps, inst, &state, &sym_a, &sym_b, params);

    // Accrue funding ONLY after confirming the position is still open (authoritative when flat).
    if !legs.both_flat(step_a, step_b) {
        let reconcile_interval_ms = funding_interval_ms(Some(
            resolve_pair_funding_interval_hours(
                &deps.exec.catalog,
                &inst.leg_a.exchange_id,
                &sym_a,
                &inst.leg_b.exchange_id,
                &sym_b,
            ),
        ));
        let notional_usd = position_notional_usd(legs.qty_a, legs.qty_b, legs.mark_px);
        accrue_hourly_funding_with_interval(
            &mut state,
            ts,
            notional_usd,
            legs.mark_px,
            cur_row,
            reconcile_interval_ms,
        );
        // Reconcile accrued funding against exchange funding ledger after each crossed
        // settlement boundary (1h/4h/8h real interval; waiting 30s post-boundary for
        // settlement posting, retrying every 60s until confirmed).
        let reconcile_bucket = cache.with_slot(&inst.id, |slot| {
            should_attempt_funding_reconcile_for_interval(
                state.opened_at_ms,
                ts,
                slot.and_then(|s| s.last_funding_reconcile_bucket),
                slot.and_then(|s| s.last_funding_reconcile_attempt_ms),
                reconcile_interval_ms,
            )
        });
        if let Some(cur_bucket) = reconcile_bucket {
            cache.with_slot_mut(&inst.id, |slot| {
                slot.last_funding_reconcile_attempt_ms = Some(ts);
            });
            if reconcile_real_funding_payments_inner(
                &deps.exec.sync,
                inst,
                &mut state,
                &sym_a,
                &sym_b,
                Some(&MixedIntervalReconcileCtx {
                    catalog: &deps.exec.catalog,
                    cur_row,
                    notional_usd,
                    ts_ms: ts,
                }),
            )
            .await
            {
                cache.with_slot_mut(&inst.id, |slot| {
                    slot.last_funding_reconcile_bucket = Some(cur_bucket);
                });
            }
        }
        legs.accrued_funding_usd = state.accrued_funding_usd;
        legs.settled_funding_usd = Some(
            compute_effective_settled_funding_usd(&SettledFundingCtx {
                state: &state,
                inst,
                catalog: &deps.exec.catalog,
                sym_a: &sym_a,
                sym_b: &sym_b,
                cur_row,
                notional_usd,
                ts,
            })
            .filter(|v| v.is_finite())
            .unwrap_or(0.0),
        );
        let has_better_candidate = cur_row.is_some_and(|cur| {
            report.rows.iter().any(|r| {
                r.tradable
                    && !r.symbol.eq_ignore_ascii_case(&base_sym)
                    && (!cur.tradable || r.rank_score > cur.rank_score)
            })
        });
        legs.elastic_tp_bps = cur_row.map(|r| {
            if has_better_candidate {
                r.elastic_tp_bps
            } else {
                r.elastic_tp_bps * 1.5
            }
        });
        cache.with_slot_mut(&inst.id, |slot| {
            slot.last_effective_elastic_tp_bps = legs.elastic_tp_bps;
        });
        legs.auto_hold_min = cur_row.map(|r| r.auto_hold_min);
        legs.auto_hold_max = cur_row.map(|r| r.auto_hold_max);
        // Compute cross-leg adverse basis divergence (%) relative to entry prices.
        legs.adverse_basis_pct = {
            let (ea, eb) = observe_leg_entry_prices(deps, inst, &sym_a, &sym_b);
            let (ma, mb) = resolve_leg_mark_prices(deps, inst, &sym_a, &sym_b, legs.mark_px);
            match (ea, eb, state.direction) {
                (Some(ea), Some(eb), Some(dir))
                    if ea.is_finite() && eb.is_finite() && ea > 0.0 && eb > 0.0
                        && ma.is_finite() && mb.is_finite() && ma > 0.0 && mb > 0.0 =>
                {
                    let mid_e = 0.5 * (ea + eb);
                    let mid_m = 0.5 * (ma + mb);
                    let entry_b = (eb - ea) / mid_e;
                    let now_b = (mb - ma) / mid_m;
                    let adv = match dir {
                        DirectionChoice::LongAShortB => (now_b - entry_b) * 100.0,
                        DirectionChoice::ShortALongB => (entry_b - now_b) * 100.0,
                    };
                    (adv.is_finite() && adv > 0.0).then_some(adv)
                }
                _ => None,
            }
        };
        // Compute pay/receive settlement clocks strictly from HELD `state.direction`
        // (never `cur_row.direction`, which flips when funding reverses!).
        let (held_recv_ms, held_pay_ms) = if let Some(r) = cur_row {
            if direction_matches(state.direction, &r.direction) {
                (r.recv_next_funding_ms, r.pay_next_funding_ms)
            } else {
                (r.pay_next_funding_ms, r.recv_next_funding_ms)
            }
        } else {
            (None, None)
        };
        legs.pay_next_funding_ms = held_pay_ms;
        let holder_hourly_usd = current_gross_apr_pct
            .filter(|v| v.is_finite())
            .map(|g| (legs.qty_a.abs() * legs.mark_px) * (g / 100.0) / 8_760.0)
            .unwrap_or(0.0);
        legs.arbiter_preempt_justified = deps
            .pair_leases
            .check_preempt_offer_at(
                &inst.leg_a.account_id,
                &inst.leg_b.account_id,
                &inst.id,
                holder_hourly_usd,
                ts,
            )
            .is_some();
        legs.next_settlement_carry_bps = cur_row.and_then(|r| {
            compute_next_settlement_carry_bps(
                &deps.exec.catalog,
                inst,
                &sym_a,
                &sym_b,
                state.direction,
                r,
            )
        });
        let eff_recv_ms = held_recv_ms.or(next_funding_time_ms);
        cache.with_slot_mut(&inst.id, |slot| {
            slot.last_non_flat_pnl =
                Some((legs.unrealized_pnl_usd, legs.est_round_trip_cost_usd));
        });
        update_stats_rotation_live(
            deps,
            &inst.id,
            crate::strategy::RotationLiveSummary {
                phase: canonical_status_phase(state.phase).to_string(),
                accrued_funding_usd: state.accrued_funding_usd,
                opened_at_ms: state.opened_at_ms,
                net_apr_pct: current_net_apr_pct,
                next_funding_time_ms: eff_recv_ms,
                rate_a_1h_bps: cur_row.map(|r| r.rate_a_1h_bps),
                rate_b_1h_bps: cur_row.map(|r| r.rate_b_1h_bps),
                corridor_lower_px: corridor.map(|c| c.lower_close_px),
                corridor_upper_px: corridor.map(|c| c.upper_close_px),
            },
        );
        next_funding_time_ms = eff_recv_ms;
    }

    let prev_direction = state.direction;
    let prev_opened_at = state.opened_at_ms;
    let mut pre_step_state = state.clone();
    let (s_next, cmds) = step(
        &state,
        RotationEvent::HoldingTick {
            now_ms: ts,
            legs,
            step_a,
            step_b,
            corridor,
            current_gross_apr_pct,
            current_net_apr_pct,
            next_funding_time_ms,
            switch_migration_justified,
        },
        params,
    );
    state = s_next;
    persist_and_cache(deps, cache, inst, &state, ts).await;

    for cmd in cmds {
        match cmd {
            RotationCommand::SyncProtect => {
                sync_protect_orders(deps, cache, inst, &mut state, params).await;
            }
            RotationCommand::StartClose { reason, urgent } => {
                let detail = state.last_reason.as_deref().unwrap_or(&reason);
                deps.exec.bus.log(
                    "info",
                    "策略",
                    format!(
                        "[触发平仓] {}/{} {}：{}",
                        inst.leg_a.exchange_id, inst.leg_b.exchange_id, base_sym, detail
                    ),
                );
                if !urgent {
                    let long_a = state.direction == Some(DirectionChoice::LongAShortB);
                    let ring_key = format!("{}:{}", inst.id, base_sym);
                    let exit_dec = cache.with_slot(&inst.id, |slot| {
                        slot.and_then(|s| s.rings.get(&ring_key)).map(|ring| {
                            ring.evaluate_exit(
                                ts,
                                state.wait_started_ms.unwrap_or(ts),
                                long_a,
                                params.exit_edge_bps,
                                params.timing_timeout_min,
                            )
                        })
                    });
                    if let Some(TimingDecision::Wait {
                        edge_bps,
                        needed_bps,
                    }) = exit_dec
                    {
                        let detail = state.last_reason.as_deref().unwrap_or(&reason);
                        update_stats_note(
                            deps,
                            &inst.id,
                            &format!(
                                "等待平仓基差 ({:.2}/{:.2} bps): {detail}",
                                edge_bps, needed_bps
                            ),
                            ts,
                        );
                        persist_and_cache(deps, cache, inst, &state, ts).await;
                        return;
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
            }
            RotationCommand::ReconcileOrphan { reason } => {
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
            }
            RotationCommand::RecordCycle { reason } => {
                let now = now_ms();
                complete_rotation_close(
                    deps,
                    cache,
                    inst,
                    &mut pre_step_state,
                    &RotationCloseCtx {
                        params,
                        fees_a: (taker_a, maker_a),
                        fees_b: (taker_b, maker_b),
                        base_sym: &base_sym,
                        sym_a: &sym_a,
                        sym_b: &sym_b,
                        prev_direction,
                        prev_opened_at,
                        mark_px: legs.mark_px,
                        fallback_cached_pnl: None,
                        reason: &reason,
                        urgent: false,
                        now,
                        cancel_open_orders: true,
                    },
                )
                .await;
                state.unreconciled_pnl = pre_step_state.unreconciled_pnl;
                state.fee_drift_warning = pre_step_state.fee_drift_warning.clone();
                if pre_step_state.last_close_loss_exit {
                    let key = base_sym.to_uppercase();
                    let entry = state.symbol_cooldowns.entry(key).or_default();
                    entry.consecutive_stops = entry.consecutive_stops.saturating_add(1);
                    let shift = entry.consecutive_stops.saturating_sub(1).min(3);
                    let backoff_ms = crate::strategy::rotation::state_machine::SYMBOL_BACKOFF_BASE_MS
                        .saturating_mul(1i64 << shift);
                    entry.blocked_until_ms = now.saturating_add(backoff_ms);
                    state.last_close_loss_exit = true;
                }
                if pre_step_state.last_close_loss_exit
                    || state.unreconciled_pnl
                    || state.fee_drift_warning.is_some()
                {
                    let _ = persist_state_if_dirty(
                        &deps.db,
                        cache,
                        &inst.id,
                        inst.record_only,
                        &state,
                        now,
                    )
                    .await;
                }
            }
            _ => {}
        }
    }
}

pub(super) fn position_notional_usd(qty_a: f64, qty_b: f64, mark_px: f64) -> f64 {
    if !mark_px.is_finite() || mark_px <= 0.0 {
        return 0.0;
    }
    let qa = qty_a.abs();
    let qb = qty_b.abs();
    let qty = if qa > 0.0 && qb > 0.0 {
        qa.min(qb)
    } else {
        qa.max(qb)
    };
    qty * mark_px
}

pub(super) fn fallback_round_trip_fee_bps_with_caps(
    fees_a: (f64, f64),
    fees_b: (f64, f64),
    caps: (bool, bool),
) -> f64 {
    let (one_a, one_b) = entry_leg_fee_rates_with_caps(fees_a, fees_b, caps);
    2.0 * (one_a + one_b) * 10_000.0
}

pub(super) fn compute_est_round_trip_cost_usd(
    qty_a: f64,
    qty_b: f64,
    mark_px: f64,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
) -> f64 {
    let notional = position_notional_usd(qty_a, qty_b, mark_px);
    let safe_depth_bps = depth_cost_bps
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(0.0);
    let total_bps = round_trip_fee_bps + safe_depth_bps;
    notional * (total_bps / 10_000.0)
}

/// Remaining one-way exit cost (half of round-trip fees + depth) used in `HoldingTick`
/// because entry slippage is already baked into live `unrealized_pnl_usd`.
pub(super) fn compute_est_exit_cost_usd(
    qty_a: f64,
    qty_b: f64,
    mark_px: f64,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
) -> f64 {
    0.5 * compute_est_round_trip_cost_usd(qty_a, qty_b, mark_px, round_trip_fee_bps, depth_cost_bps)
}

pub(super) fn direction_matches(state_dir: Option<DirectionChoice>, row_dir: &str) -> bool {
    match state_dir {
        Some(DirectionChoice::LongAShortB) => row_dir == "longAShortB",
        Some(DirectionChoice::ShortALongB) => row_dir == "shortALongB",
        None => true,
    }
}

/// Annualized net APR (%) for holding the opposite direction of `r`.
/// Uses `r.diffusion_horizon_hours.max(1.0)` via `funding::annualized_net_apr_pct`
/// so a tiny `optimal_hold_hours` cannot blow up the cost amortization term.
pub(crate) fn opposite_direction_net_apr_pct(r: &RotationSignalRow) -> f64 {
    let eff_cost = if r.effective_cost_bps.is_finite() && r.effective_cost_bps > 0.0 {
        r.effective_cost_bps
    } else {
        r.round_trip_fee_bps
    };
    let horizon_h = r.diffusion_horizon_hours.max(1.0);
    let opp_expected_net_bps = -r.gross_apr_pct / 87.60 * horizon_h - eff_cost;
    crate::strategy::funding::annualized_net_apr_pct(opp_expected_net_bps, horizon_h)
}

#[inline]
pub(super) fn funding_bucket_for_interval(ts_ms: i64, interval_ms: i64) -> i64 {
    let iv = if interval_ms > 0 {
        interval_ms
    } else {
        DEFAULT_FUNDING_INTERVAL_MS
    };
    ts_ms.div_euclid(iv)
}

pub(super) fn resolve_state_funding_interval_ms(
    catalog: &crate::market::catalog::MarketCatalog,
    inst: &StrategyInstance,
    state: &RotationState,
    sym_a: Option<&str>,
    sym_b: Option<&str>,
) -> i64 {
    match (
        sym_a.or(state.leg_a_symbol.as_deref()),
        sym_b.or(state.leg_b_symbol.as_deref()),
    ) {
        (Some(a), Some(b)) => funding_interval_ms(Some(resolve_pair_funding_interval_hours(
            catalog,
            &inst.leg_a.exchange_id,
            a,
            &inst.leg_b.exchange_id,
            b,
        ))),
        _ => DEFAULT_FUNDING_INTERVAL_MS,
    }
}

#[cfg(test)]
pub(super) fn accrue_hourly_funding(
    state: &mut RotationState,
    ts: i64,
    notional_usd: f64,
    mark_px: f64,
    cur_row: Option<&RotationSignalRow>,
) {
    accrue_hourly_funding_with_interval(
        state,
        ts,
        notional_usd,
        mark_px,
        cur_row,
        DEFAULT_FUNDING_INTERVAL_MS,
    );
}

pub(super) fn accrue_hourly_funding_with_interval(
    state: &mut RotationState,
    ts: i64,
    notional_usd: f64,
    mark_px: f64,
    cur_row: Option<&RotationSignalRow>,
    interval_ms: i64,
) {
    let cur_bucket = funding_bucket_for_interval(ts, interval_ms);
    let Some(last_ts) = state.last_funding_ts_ms else {
        state.last_funding_bucket = Some(cur_bucket);
        state.last_funding_ts_ms = Some(ts);
        return;
    };
    // Strictly monotonic continuous tick-delta accrual: tracks real-time continuously
    // changing funding rates on every tick without waiting for an integer UTC hour bucket.
    if ts <= last_ts {
        return;
    }
    if let Some(row) = cur_row {
        if mark_px.is_finite() && mark_px > 0.0 && notional_usd.is_finite() && notional_usd > 0.0 {
            let hours = ((ts - last_ts) as f64 / 3_600_000.0).clamp(0.0, 24.0);
            let sign = if direction_matches(state.direction, &row.direction) {
                1.0
            } else {
                -1.0
            };
            let delta = notional_usd * (row.gross_spread_1h_bps / 10_000.0) * hours * sign;
            if delta.is_finite() {
                state.accrued_funding_usd += delta;
            }
            state.last_funding_bucket = Some(cur_bucket);
            state.last_funding_ts_ms = Some(ts);
        }
    }
}

pub(super) fn ensure_closing_wait_started(state: &mut RotationState, ts: i64) -> i64 {
    if state.wait_started_ms.is_none() {
        state.wait_started_ms = Some(ts);
    }
    state.wait_started_ms.unwrap_or(ts)
}

pub(super) fn has_closed_tranches(state: &RotationState) -> bool {
    state.closed_tranche_notional_usd > 0.0
        || state.closed_tranche_fee_usd != 0.0
        || state.closed_tranche_pnl_usd != 0.0
}

pub(super) fn accumulate_closed_tranche(
    state: &mut RotationState,
    tranche_notional_usd: f64,
    tranche_fee_usd: f64,
    tranche_pnl_usd: f64,
) {
    if tranche_notional_usd.is_finite() && tranche_notional_usd > 0.0 {
        state.closed_tranche_notional_usd += tranche_notional_usd;
    }
    if tranche_fee_usd.is_finite() {
        state.closed_tranche_fee_usd += tranche_fee_usd;
    }
    if tranche_pnl_usd.is_finite() {
        state.closed_tranche_pnl_usd += tranche_pnl_usd;
    }
}

/// Single canonical entry point for recording any partially closed rotation tranche:
/// accumulates tranche notional/fee/PnL AND accrues funding over `[last_funding_ts_ms, now]`
/// against the FULL `pre_close_notional_usd` (closed tranche + remaining open position)
/// before advancing `last_funding_ts_ms`, so remaining open notional never loses funding.
pub(super) fn record_closed_tranche_with_funding(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: &ClosedTrancheFundingCtx<'_>,
) {
    let ClosedTrancheFundingCtx {
        params,
        fees_a,
        fees_b,
        base_sym,
        pre_close_notional_usd,
        tranche_notional_usd,
        tranche_fee_usd,
        tranche_pnl_usd,
        mark_px,
        now,
    } = *ctx;
    accumulate_closed_tranche(
        state,
        tranche_notional_usd,
        tranche_fee_usd,
        tranche_pnl_usd,
    );
    let funding_notional = if pre_close_notional_usd.is_finite() && pre_close_notional_usd > 0.0 {
        pre_close_notional_usd.max(if tranche_notional_usd.is_finite() {
            tranche_notional_usd.max(0.0)
        } else {
            0.0
        })
    } else if tranche_notional_usd.is_finite() && tranche_notional_usd > 0.0 {
        tranche_notional_usd
    } else {
        0.0
    };
    if funding_notional > 0.0 {
        accrue_final_funding_on_close_live(
            deps,
            inst,
            state,
            &FinalFundingCtx {
                params,
                fees_a,
                fees_b,
                base_sym,
                notional_usd: funding_notional,
                mark_px,
                now,
            },
        );
    }
}

#[cfg(test)]
pub(super) fn accrue_final_funding_on_close(
    state: &mut RotationState,
    now_ms: i64,
    notional_usd: f64,
    mark_px: f64,
    cur_row: Option<&RotationSignalRow>,
) {
    accrue_final_funding_on_close_with_interval(
        state,
        now_ms,
        notional_usd,
        mark_px,
        cur_row,
        DEFAULT_FUNDING_INTERVAL_MS,
    );
}

pub(super) fn accrue_final_funding_on_close_with_interval(
    state: &mut RotationState,
    now_ms: i64,
    notional_usd: f64,
    mark_px: f64,
    cur_row: Option<&RotationSignalRow>,
    interval_ms: i64,
) {
    let Some(last_ts) = state.last_funding_ts_ms else {
        return;
    };
    if now_ms <= last_ts {
        return;
    }
    if let Some(row) = cur_row {
        if mark_px.is_finite() && mark_px > 0.0 && notional_usd.is_finite() && notional_usd > 0.0 {
            let hours = ((now_ms - last_ts) as f64 / 3_600_000.0).clamp(0.0, 24.0);
            let sign = if direction_matches(state.direction, &row.direction) {
                1.0
            } else {
                -1.0
            };
            let delta = notional_usd * (row.gross_spread_1h_bps / 10_000.0) * hours * sign;
            if delta.is_finite() {
                state.accrued_funding_usd += delta;
            }
            state.last_funding_ts_ms = Some(now_ms);
            state.last_funding_bucket = Some(funding_bucket_for_interval(now_ms, interval_ms));
        }
    }
}

pub(super) fn is_switch_migration_justified(
    base_sym: &str,
    state_dir: Option<DirectionChoice>,
    cur_row: Option<&RotationSignalRow>,
    rows: &[RotationSignalRow],
    hold_minutes_max: f64,
) -> bool {
    let Some(cur) = cur_row else {
        return false;
    };
    let Some(best) = rows
        .iter()
        .find(|r| r.tradable && !r.symbol.eq_ignore_ascii_case(base_sym))
    else {
        return false;
    };
    let cur_spread_1h_bps = if direction_matches(state_dir, &cur.direction) {
        cur.gross_spread_1h_bps
    } else {
        -cur.gross_spread_1h_bps
    };
    let eff_cost = |r: &RotationSignalRow| {
        if r.effective_cost_bps.is_finite() && r.effective_cost_bps > 0.0 {
            r.effective_cost_bps
        } else {
            r.round_trip_fee_bps + r.depth_cost_bps.unwrap_or(0.0).max(0.0)
        }
    };
    let (cur_eff_cost, best_eff_cost) = (eff_cost(cur), eff_cost(best));
    let h_next = if best.optimal_hold_hours.is_finite() && best.optimal_hold_hours > 0.0 {
        best.optimal_hold_hours.clamp(0.5, 8.0)
    } else {
        (hold_minutes_max / 60.0).clamp(0.5, 8.0)
    };
    let gain_1h_bps = best.gross_spread_1h_bps - cur_spread_1h_bps;
    if gain_1h_bps <= 0.0 {
        return false;
    }
    // Exponential carry decay (lambda = 0.08/h) prevents long-horizon linear extrapolation churn.
    const MIGRATION_DECAY_LAMBDA: f64 = 0.08;
    let decayed_gain_bps =
        gain_1h_bps * (1.0 - (-MIGRATION_DECAY_LAMBDA * h_next).exp()) / MIGRATION_DECAY_LAMBDA;
    decayed_gain_bps >= 1.2 * (0.5 * cur_eff_cost + best_eff_cost)
}

pub(super) fn sum_leg_positions(
    positions: &[crate::core::types::LivePosition],
    sym: &str,
) -> (f64, f64, Option<f64>) {
    let mut net_qty = 0.0;
    let mut upnl = 0.0;
    let mut mark_px: Option<f64> = None;
    for p in positions
        .iter()
        .filter(|p| p.symbol.eq_ignore_ascii_case(sym))
    {
        if p.qty.is_finite() {
            net_qty += if p.side == "short" {
                -p.qty.abs()
            } else {
                p.qty.abs()
            };
        }
        if p.unrealized_pnl.is_finite() {
            upnl += p.unrealized_pnl;
        }
        if mark_px.is_none() && p.mark_price.is_finite() && p.mark_price > 0.0 {
            mark_px = Some(p.mark_price);
        }
    }
    (net_qty, upnl, mark_px)
}

/// Resolve `(notional_usd, fee_usd, pnl_usd)` for a flat-position cycle close without
/// double-counting `cached_pnl` when partial closes are already accumulated in
/// `state.closed_tranche_*`.
pub(super) struct RotationCloseFeeInput<'a> {
    pub(super) orders: &'a crate::store::orders::OrderStore,
    pub(super) origin: &'a str,
    pub(super) close_cloids: &'a [String],
    pub(super) recorded_entry_fee: Option<f64>,
    pub(super) prev_opened_at: Option<i64>,
    pub(super) now: i64,
    pub(super) est_total_fee: f64,
    pub(super) has_orphan_rollback: bool,
    pub(super) has_closed_tranches: bool,
}

pub(super) fn resolve_rotation_close_total_fee(input: RotationCloseFeeInput<'_>) -> f64 {
    // Mirror the entry-path guard: when an asymmetric close triggered an orphan
    // rollback, or prior partial/reconcile tranches already booked their exit
    // fees into `closed_tranche_fee_usd` (which are excluded from `close_cloids`),
    // keep `est_total_fee` so prior tranche fees are never discarded or double-counted.
    if input.has_orphan_rollback || input.has_closed_tranches {
        return input.est_total_fee;
    }
    let has_close_cloids = !input.close_cloids.is_empty();
    input
        .prev_opened_at
        .and_then(|opened| {
            if has_close_cloids {
                input
                    .orders
                    .sum_real_fill_fees_usd_for_orders(
                        input.origin,
                        input.close_cloids,
                        &[":orphan", ":reconcile"],
                        opened,
                        input.now,
                        2,
                    )
                    .map(|real_exit_fee| match input.recorded_entry_fee {
                        Some(ef) => ef + real_exit_fee,
                        None => 0.5 * input.est_total_fee + real_exit_fee,
                    })
            } else {
                // Full-roundtrip window `[opened, now]` includes opening fills (at least 2);
                // require >= 4 fills (2 open + 2 close) before trusting it over `est_total_fee`.
                input.orders.sum_real_fill_fees_usd_for_orders(
                    input.origin,
                    &[],
                    &[":orphan", ":reconcile"],
                    opened,
                    input.now,
                    4,
                )
            }
        })
        .unwrap_or(input.est_total_fee)
}

pub(super) fn compute_flat_close_totals(
    state: &RotationState,
    cached_pnl: Option<(f64, Option<f64>)>,
    mark_px: f64,
    fallback_fee_bps: f64,
) -> (f64, f64, f64) {
    if has_closed_tranches(state) {
        return (
            state.closed_tranche_notional_usd,
            state.closed_tranche_fee_usd,
            state.closed_tranche_pnl_usd,
        );
    }
    let prev_notional = position_notional_usd(
        state.target_qty.unwrap_or(0.0),
        state.target_qty.unwrap_or(0.0),
        state.anchor_px.unwrap_or(mark_px),
    );
    let prev_upnl = cached_pnl
        .map(|(u, _)| u)
        .filter(|u| u.is_finite())
        .unwrap_or(0.0);
    let fallback_fee = prev_notional * (fallback_fee_bps / 10_000.0);
    let prev_fee = cached_pnl
        .and_then(|(_, f)| f)
        .filter(|f| f.is_finite())
        .unwrap_or(if fallback_fee.is_finite() { fallback_fee } else { 0.0 });
    (prev_notional, prev_fee, prev_upnl)
}

pub(super) fn accrue_final_funding_on_close_live(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &mut RotationState,
    ctx: &FinalFundingCtx<'_>,
) {
    let FinalFundingCtx {
        params,
        fees_a,
        fees_b,
        base_sym,
        notional_usd,
        mark_px,
        now,
    } = *ctx;
    if state.last_funding_ts_ms.is_none_or(|ts| now <= ts) {
        return;
    }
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
        notional_usd,
        mark_px,
        cur_row,
        interval_ms,
    );
}

use crate::strategy::common::is_live_snapshot_healthy;

pub(super) fn observe_legs_with_health(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
    accrued_funding_usd: f64,
) -> (ObservedLegs, bool) {
    let live_a = deps.exec.sync.get_live(&inst.leg_a.account_id);
    let live_b = deps.exec.sync.get_live(&inst.leg_b.account_id);
    let both_healthy =
        is_live_snapshot_healthy(live_a.as_ref()) && is_live_snapshot_healthy(live_b.as_ref());
    let (qty_a, upnl_a, mark_a) = live_a
        .as_ref()
        .map(|a| sum_leg_positions(&a.positions, sym_a))
        .unwrap_or((0.0, 0.0, None));
    let (qty_b, upnl_b, mark_b) = live_b
        .as_ref()
        .map(|a| sum_leg_positions(&a.positions, sym_b))
        .unwrap_or((0.0, 0.0, None));
    let upnl = upnl_a + upnl_b;
    let mark_px = mark_a
        .or(mark_b)
        .or_else(|| {
            deps.exec
                .catalog
                .get_quote_px(&inst.leg_a.exchange_id, sym_a)
        })
        .unwrap_or(0.0);

    let est_round_trip_cost_usd =
        compute_est_exit_cost_usd(qty_a, qty_b, mark_px, round_trip_fee_bps, depth_cost_bps);
    (
        ObservedLegs {
            qty_a,
            qty_b,
            unrealized_pnl_usd: upnl,
            mark_px,
            est_round_trip_cost_usd,
            accrued_funding_usd,
            settled_funding_usd: None,
            elastic_tp_bps: None,
            arbiter_preempt_justified: false,
            pay_next_funding_ms: None,
            next_settlement_carry_bps: None,
            auto_hold_min: None,
            auto_hold_max: None,
            has_executable_close_pnl: false,
            close_pnl_source: ClosePnlSource::MarkPriceFallback,
            executable_close_pnl_usd: None,
            executable_close_gross_pnl_usd: None,
            adverse_basis_pct: None,
        },
        both_healthy,
    )
}

/// Compute real executable close PnL (USD) across both legs using live L2 orderbook VWAP:
/// - Long leg (`qty > 0.0`) closes into `bids`.
/// - Short leg (`qty < 0.0`) closes into `asks`.
///   Deducts exact taker exit fees on both legs plus realized `entry_fee_usd`
///   (does NOT double-count entry-side `depth_cost_bps`).
///
/// Returns `None` if any non-flat leg lacks a valid entry price or sufficient L2 depth.
pub(super) fn is_bbo_only_venue(exchange_id: &str) -> bool {
    crate::venues::is_bbo_only_book(exchange_id)
}

pub(super) struct LegCloseValuation<'a> {
    pub(super) qty: f64,
    pub(super) entry_px: Option<f64>,
    pub(super) bids: &'a [(f64, f64)],
    pub(super) asks: &'a [(f64, f64)],
    pub(super) taker_fee: f64,
    pub(super) bbo_only: bool,
}

pub(super) struct AttachClosePnlCtx<'a> {
    pub(super) deps: &'a RunnerDeps,
    pub(super) inst: &'a StrategyInstance,
    pub(super) sym_a: &'a str,
    pub(super) sym_b: &'a str,
    pub(super) taker_fee_a: f64,
    pub(super) taker_fee_b: f64,
    pub(super) entry_fee_usd: f64,
    pub(super) now_ms: i64,
}

/// Returns `(net_close_pnl_usd, gross_close_price_pnl_usd)` from live L2 VWAP.
pub(super) fn compute_executable_close_pnl_breakdown(
    leg_a: &LegCloseValuation<'_>,
    leg_b: &LegCloseValuation<'_>,
    entry_fee_usd: f64,
) -> Option<(f64, f64)> {
    let vwap_for_close = |levels: &[(f64, f64)], qty: f64, bbo_only: bool| -> Option<f64> {
        if bbo_only {
            levels
                .first()
                .filter(|&&(px, sz)| px.is_finite() && px > 0.0 && sz.is_finite() && sz > 0.0)
                .map(|&(px, _)| px)
        } else {
            crate::core::book::strict_vwap_for_qty(levels, qty)
        }
    };
    let leg_close_net = |leg: &LegCloseValuation<'_>| -> Option<(f64, f64)> {
        let abs_q = leg.qty.abs();
        if !abs_q.is_finite() || abs_q <= 1e-12 {
            return Some((0.0, 0.0));
        }
        let entry_px = leg.entry_px.filter(|p| p.is_finite() && *p > 0.0)?;
        let (vwap, price_pnl) = if leg.qty > 0.0 {
            let vwap = vwap_for_close(leg.bids, abs_q, leg.bbo_only)?;
            (vwap, (vwap - entry_px) * abs_q)
        } else {
            let vwap = vwap_for_close(leg.asks, abs_q, leg.bbo_only)?;
            (vwap, (entry_px - vwap) * abs_q)
        };
        if !leg.taker_fee.is_finite() {
            return None;
        }
        let exit_fee = vwap * abs_q * leg.taker_fee.max(0.0);
        if price_pnl.is_finite() && exit_fee.is_finite() {
            Some((price_pnl, exit_fee))
        } else {
            None
        }
    };

    if !entry_fee_usd.is_finite() {
        return None;
    }
    let (pnl_a, exit_fee_a) = leg_close_net(leg_a)?;
    let (pnl_b, exit_fee_b) = leg_close_net(leg_b)?;
    let entry_fee = entry_fee_usd;
    let gross = pnl_a + pnl_b;
    let net = gross - (exit_fee_a + exit_fee_b) - entry_fee;
    (net.is_finite() && gross.is_finite()).then_some((net, gross))
}

#[cfg(test)]
pub(super) fn compute_executable_close_pnl_usd(
    leg_a: &LegCloseValuation<'_>,
    leg_b: &LegCloseValuation<'_>,
    entry_fee_usd: f64,
) -> Option<f64> {
    compute_executable_close_pnl_breakdown(leg_a, leg_b, entry_fee_usd).map(|(net, _)| net)
}

/// Evaluate fresh executable L2 close PnL from `bus` orderbooks and attach it to `legs`.
/// Fails closed to `ClosePnlSource::MarkPriceFallback` when either leg's book is stale,
/// crossed, missing depth for the held quantity, or lacks a valid entry price.
pub(super) fn attach_executable_close_pnl(ctx: &AttachClosePnlCtx<'_>, legs: &mut ObservedLegs) {
    let book_fresh = |ex: &str, sym: &str| {
        ctx.deps.exec.bus.get_book(ex, sym).filter(|b| {
            let (Some(bid), Some(ask)) = (b.bids.first(), b.asks.first()) else {
                return false;
            };
            bid.0.is_finite()
                && ask.0.is_finite()
                && bid.0 > 0.0
                && bid.0 < ask.0
                && ctx
                    .deps
                    .exec
                    .streams
                    .is_fresh_at(&(ex.to_string(), sym.to_string()), Some(b.ts), ctx.now_ms)
        })
    };
    let (Some(book_a), Some(book_b)) = (
        book_fresh(&ctx.inst.leg_a.exchange_id, ctx.sym_a),
        book_fresh(&ctx.inst.leg_b.exchange_id, ctx.sym_b),
    ) else {
        legs.has_executable_close_pnl = false;
        legs.close_pnl_source = ClosePnlSource::MarkPriceFallback;
        legs.executable_close_pnl_usd = None;
        legs.executable_close_gross_pnl_usd = None;
        return;
    };
    let (entry_a, entry_b) = observe_leg_entry_prices(ctx.deps, ctx.inst, ctx.sym_a, ctx.sym_b);
    let bids_a: Vec<(f64, f64)> = book_a.bids.iter().map(|l| (l.0, l.1)).collect();
    let asks_a: Vec<(f64, f64)> = book_a.asks.iter().map(|l| (l.0, l.1)).collect();
    let bids_b: Vec<(f64, f64)> = book_b.bids.iter().map(|l| (l.0, l.1)).collect();
    let asks_b: Vec<(f64, f64)> = book_b.asks.iter().map(|l| (l.0, l.1)).collect();

    if let Some((exec_pnl, exec_gross_pnl)) = compute_executable_close_pnl_breakdown(
        &LegCloseValuation {
            qty: legs.qty_a,
            entry_px: entry_a,
            bids: &bids_a,
            asks: &asks_a,
            taker_fee: ctx.taker_fee_a,
            bbo_only: is_bbo_only_venue(&ctx.inst.leg_a.exchange_id),
        },
        &LegCloseValuation {
            qty: legs.qty_b,
            entry_px: entry_b,
            bids: &bids_b,
            asks: &asks_b,
            taker_fee: ctx.taker_fee_b,
            bbo_only: is_bbo_only_venue(&ctx.inst.leg_b.exchange_id),
        },
        ctx.entry_fee_usd,
    ) {
        legs.has_executable_close_pnl = true;
        legs.close_pnl_source = ClosePnlSource::ExecutableL2;
        legs.executable_close_pnl_usd = Some(exec_pnl);
        legs.executable_close_gross_pnl_usd = Some(exec_gross_pnl);
    } else {
        legs.has_executable_close_pnl = false;
        legs.close_pnl_source = ClosePnlSource::MarkPriceFallback;
        legs.executable_close_pnl_usd = None;
        legs.executable_close_gross_pnl_usd = None;
    }
}

pub(super) fn observe_legs(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    round_trip_fee_bps: f64,
    depth_cost_bps: Option<f64>,
    accrued_funding_usd: f64,
) -> ObservedLegs {
    observe_legs_with_health(
        deps,
        inst,
        sym_a,
        sym_b,
        round_trip_fee_bps,
        depth_cost_bps,
        accrued_funding_usd,
    )
    .0
}

/// Read weighted average entry prices for Leg A and Leg B from live account snapshots.
pub(super) fn observe_leg_entry_prices(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
) -> (Option<f64>, Option<f64>) {
    let entry_of = |acc_id: &str, sym: &str| -> Option<f64> {
        let acct = deps.exec.sync.get_live(acc_id)?;
        let mut total_qty = 0.0_f64;
        let mut weighted_px = 0.0_f64;
        for p in &acct.positions {
            if !p.symbol.eq_ignore_ascii_case(sym) {
                continue;
            }
            let q = p.qty.abs();
            if q.is_finite() && q > 0.0 && p.entry_price.is_finite() && p.entry_price > 0.0 {
                total_qty += q;
                weighted_px += q * p.entry_price;
            }
        }
        if total_qty > 0.0 {
            Some(weighted_px / total_qty)
        } else {
            None
        }
    };
    (
        entry_of(&inst.leg_a.account_id, sym_a),
        entry_of(&inst.leg_b.account_id, sym_b),
    )
}

/// Compute realized price PnL (USD) from signed leg quantities, pre-close entry prices,
/// and actual execution average fill prices. Returns `None` if either leg lacks valid
/// entry or fill prices so callers can fall back to pre-close mark-price uPnL.
pub(super) fn compute_leg_realized_price_pnl(
    qty_a: f64,
    entry_px_a: Option<f64>,
    exit_px_a: Option<f64>,
    qty_b: f64,
    entry_px_b: Option<f64>,
    exit_px_b: Option<f64>,
) -> Option<f64> {
    let (ea, xa, eb, xb) = (entry_px_a?, exit_px_a?, entry_px_b?, exit_px_b?);
    if !(ea.is_finite()
        && ea > 0.0
        && xa.is_finite()
        && xa > 0.0
        && eb.is_finite()
        && eb > 0.0
        && xb.is_finite()
        && xb > 0.0
        && qty_a.is_finite()
        && qty_b.is_finite())
    {
        return None;
    }
    let pnl = qty_a * (xa - ea) + qty_b * (xb - eb);
    pnl.is_finite().then_some(pnl)
}

pub(super) fn observe_liq_prices(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
) -> (Option<f64>, Option<f64>) {
    let find_liq = |acc_id: &str, sym: &str| {
        deps.exec
            .sync
            .get_live(acc_id)
            .and_then(|a| {
                a.positions
                    .iter()
                    .find(|p| p.symbol.eq_ignore_ascii_case(sym))
                    .and_then(|p| p.liquidation_price)
            })
    };
    (
        find_liq(&inst.leg_a.account_id, sym_a),
        find_liq(&inst.leg_b.account_id, sym_b),
    )
}

pub(super) fn build_corridor_for_holding(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &RotationState,
    sym_a: &str,
    sym_b: &str,
    params: &RotationParams,
) -> Option<CorridorPlan> {
    let anchor = state.anchor_px?;
    let inst_a = deps
        .exec
        .catalog
        .get_exact(&inst.leg_a.exchange_id, sym_a)?;
    let inst_b = deps
        .exec
        .catalog
        .get_exact(&inst.leg_b.exchange_id, sym_b)?;
    let long_a = state.direction == Some(DirectionChoice::LongAShortB);
    let spec_a = LegMarginSpec {
        max_leverage: inst_a.max_leverage.unwrap_or(10.0),
        maintenance_margin_fraction: inst_a.maintenance_margin_fraction,
        is_long: long_a,
    };
    let spec_b = LegMarginSpec {
        max_leverage: inst_b.max_leverage.unwrap_or(10.0),
        maintenance_margin_fraction: inst_b.maintenance_margin_fraction,
        is_long: !long_a,
    };
    let fee_a = account_fees_fraction(&deps.db, &inst.leg_a.account_id).unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_a.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });
    let fee_b = account_fees_fraction(&deps.db, &inst.leg_b.account_id).unwrap_or_else(|| {
        crate::venues::by_id(&inst.leg_b.exchange_id)
            .map(|v| v.default_fees())
            .unwrap_or((0.00050, 0.00020))
    });
    let caps = venue_post_only_caps(&inst.leg_a.exchange_id, &inst.leg_b.exchange_id);
    let rt_fee_bps = fallback_round_trip_fee_bps_with_caps(fee_a, fee_b, caps);
    let plan = build_corridor_with_locked_leverage_and_buffer(
        anchor,
        state.safe_leverage,
        spec_a,
        spec_b,
        params,
        crate::strategy::rotation::corridor::dynamic_corridor_buffer_fraction(None, rt_fee_bps),
    )?;
    let (liq_a, liq_b) = observe_liq_prices(deps, inst, sym_a, sym_b);
    Some(tighten_corridor_with_native_liq(
        plan,
        anchor,
        liq_a,
        liq_b,
        AUTO_MONITOR_CLOSE_FRACTION,
    ))
}

#[cfg(test)]
pub(super) fn build_corridor_with_locked_leverage(
    anchor: f64,
    locked_safe_leverage: Option<f64>,
    spec_a: LegMarginSpec,
    spec_b: LegMarginSpec,
    params: &RotationParams,
) -> Option<CorridorPlan> {
    build_corridor_with_locked_leverage_and_buffer(
        anchor,
        locked_safe_leverage,
        spec_a,
        spec_b,
        params,
        crate::strategy::rotation::corridor::OPEN_FEE_SLIPPAGE_BUFFER,
    )
}

pub(super) fn build_corridor_with_locked_leverage_and_buffer(
    anchor: f64,
    locked_safe_leverage: Option<f64>,
    spec_a: LegMarginSpec,
    spec_b: LegMarginSpec,
    params: &RotationParams,
    buffer_fraction: f64,
) -> Option<CorridorPlan> {
    if !anchor.is_finite() || anchor <= 0.0 {
        return None;
    }
    if let Some(locked_lev) = locked_safe_leverage.filter(|l| l.is_finite() && *l >= 1.0) {
        let corridor_fraction =
            cross_corridor_fraction_with_buffer(locked_lev, spec_a, spec_b, buffer_fraction);
        let corridor_pct = corridor_fraction * 100.0;
        let close_trigger_fraction = (corridor_fraction * AUTO_MONITOR_CLOSE_FRACTION)
            .max(0.001)
            .min(corridor_fraction.max(0.001));
        return Some(CorridorPlan {
            safe_leverage: locked_lev,
            corridor_fraction,
            corridor_pct,
            close_trigger_fraction,
            upper_liq_px: anchor * (1.0 + corridor_fraction),
            lower_liq_px: (anchor * (1.0 - corridor_fraction)).max(f64::EPSILON),
            upper_close_px: anchor * (1.0 + close_trigger_fraction),
            lower_close_px: (anchor * (1.0 - close_trigger_fraction)).max(f64::EPSILON),
            meets_min_corridor: corridor_pct + 1e-9 >= params.min_corridor_pct,
        });
    }
    compute_corridor_plan_with_config(
        anchor,
        spec_a,
        spec_b,
        CorridorConfig::auto_for(params.min_corridor_pct, buffer_fraction),
    )
}


pub(super) struct BasisPersistCtx<'a> {
    pub(super) strategy_id: &'a str,
    pub(super) ring_key: &'a str,
    pub(super) pair_key: &'a str,
    pub(super) window_hours: f64,
    pub(super) ts_ms: i64,
    pub(super) basis_bps: f64,
}

pub(super) async fn hydrate_and_record_basis(
    deps: &RunnerDeps,
    cache: &RotationRuntimeCache,
    ctx: &BasisPersistCtx<'_>,
) {
    let missing = !cache.with_slot(ctx.strategy_id, |slot| {
        slot.is_some_and(|s| s.rings.contains_key(ctx.ring_key))
    });
    let minute_bucket = ctx.ts_ms.div_euclid(60_000);
    let persist_key = format!("{}:{}", ctx.strategy_id, ctx.pair_key);
    let should_persist = if missing {
        let db = Arc::clone(&deps.db);
        let pair_key = ctx.pair_key.to_string();
        let lookback_ms = (ctx.window_hours.clamp(0.5, 48.0) * 3_600_000.0) as i64;
        let since_ms = ctx.ts_ms.saturating_sub(lookback_ms);
        let hist = tokio::task::spawn_blocking(move || {
            load_rotation_basis_history(&db, &pair_key, since_ms)
        })
        .await
        .unwrap_or_default();
        cache.with_slot_mut(ctx.strategy_id, |slot| {
            let ring = slot
                .rings
                .entry(ctx.ring_key.to_string())
                .or_insert_with(|| {
                    let mut r = BasisMidlineRing::new(ctx.window_hours);
                    r.hydrate(&hist);
                    r
                });
            ring.push(ctx.ts_ms, ctx.basis_bps);
            if slot.last_basis_persist_min.get(&persist_key).copied() != Some(minute_bucket) {
                slot.last_basis_persist_min.insert(persist_key, minute_bucket);
                true
            } else {
                false
            }
        })
    } else {
        cache.with_slot_mut(ctx.strategy_id, |slot| {
            if let Some(ring) = slot.rings.get_mut(ctx.ring_key) {
                ring.push(ctx.ts_ms, ctx.basis_bps);
            }
            if slot.last_basis_persist_min.get(&persist_key).copied() != Some(minute_bucket) {
                slot.last_basis_persist_min.insert(persist_key, minute_bucket);
                true
            } else {
                false
            }
        })
    };
    if should_persist && ctx.basis_bps.is_finite() {
        let db = Arc::clone(&deps.db);
        let pair_key = ctx.pair_key.to_string();
        let ts_ms = ctx.ts_ms;
        let basis_bps = ctx.basis_bps;
        match tokio::task::spawn_blocking(move || {
            record_rotation_basis_minute(&db, &pair_key, ts_ms, basis_bps)
        })
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::warn!("[rotation] record_rotation_basis_minute failed: {e}");
            }
            Err(e) => {
                tracing::warn!("[rotation] record_rotation_basis_minute join error: {e}");
            }
        }
    }
}

pub(super) fn is_suspected_adl_or_external_reduction(
    exec: &crate::execution::ExecDeps,
    inst_id: &str,
    accounts: (&str, &str),
    state: &RotationState,
    legs: &ObservedLegs,
    steps: (f64, f64),
    now: i64,
) -> bool {
    let (acc_a, acc_b) = accounts;
    let (step_a, step_b) = steps;
    let reconcile = exec.sync.reconcile_state();
    let ws_confirmed_post_fill = reconcile.has_ws_position_after_last_fill(acc_a)
        && reconcile.has_ws_position_after_last_fill(acc_b);
    let outside_grace = !reconcile.in_grace(acc_a) && !reconcile.in_grace(acc_b);
    !legs.both_flat(step_a, step_b)
        && !legs.is_hedged(step_a, step_b)
        && state.target_qty.is_some()
        && (outside_grace || ws_confirmed_post_fill)
        && !has_inflight_order(exec, inst_id)
        && fresh_unresolved(exec, inst_id, now).is_none()
        && !exec
            .orders
            .has_any_unresolved_for_origin(&format!("strategy:{inst_id}"))
}

pub(super) fn compute_next_settlement_carry_bps(
    catalog: &crate::market::catalog::MarketCatalog,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    state_dir: Option<DirectionChoice>,
    cur_row: &RotationSignalRow,
) -> Option<f64> {
    let long_a = match state_dir {
        Some(DirectionChoice::LongAShortB) => true,
        Some(DirectionChoice::ShortALongB) => false,
        None => return None,
    };
    let a_cf_1h_bps = if long_a {
        -cur_row.rate_a_1h_bps
    } else {
        cur_row.rate_a_1h_bps
    };
    let b_cf_1h_bps = if long_a {
        cur_row.rate_b_1h_bps
    } else {
        -cur_row.rate_b_1h_bps
    };
    let interval_a = catalog
        .get_exact(&inst.leg_a.exchange_id, sym_a)
        .and_then(|m| m.funding_interval_h)
        .filter(|h| h.is_finite() && *h > 0.0)
        .unwrap_or(1.0)
        .clamp(1.0, 8.0);
    let interval_b = catalog
        .get_exact(&inst.leg_b.exchange_id, sym_b)
        .and_then(|m| m.funding_interval_h)
        .filter(|h| h.is_finite() && *h > 0.0)
        .unwrap_or(1.0)
        .clamp(1.0, 8.0);
    let net_cf_1h = a_cf_1h_bps + b_cf_1h_bps;
    if !net_cf_1h.is_finite() {
        return None;
    }
    if net_cf_1h < 0.0 {
        let pay_iv = match (a_cf_1h_bps < 0.0, b_cf_1h_bps < 0.0) {
            (true, true) => interval_a.max(interval_b),
            (true, false) => interval_a,
            (false, true) => interval_b,
            (false, false) => interval_a.max(interval_b),
        };
        Some(net_cf_1h * pay_iv)
    } else {
        let recv_iv = match (a_cf_1h_bps > 0.0, b_cf_1h_bps > 0.0) {
            (true, true) => interval_a.min(interval_b),
            (true, false) => interval_a,
            (false, true) => interval_b,
            (false, false) => 1.0,
        };
        Some(net_cf_1h * recv_iv)
    }
}

/// Compute conservative settled funding cash for voluntary exit gating:
/// - Subtracts unpaid accrued liability (`<= 0.0`) on any paying leg whose settlement interval
///   exceeds 1h (e.g. 8h venues) so a 1h receiving leg cannot mask an unsettled 8h paying leg.
/// - Before the first settlement window elapses, returns `Some(unpaid_pay_liability)` (`<= 0.0`)
///   so phantom linear positive accrual never triggers premature TP.
/// - Once REST reconciliation succeeds (`state.ledger_funding_usd == Some(v)`), uses
///   `Some(v + unpaid_pay_liability)`.
/// - If a settlement boundary was crossed and REST reconciliation failed/rate-limited
///   (`ledger_funding_usd == None`), returns `None` so `HoldingTick` falls back gracefully to
///   `accrued_funding_usd` instead of permanently blinding voluntary exits.
pub(super) struct SettledFundingCtx<'a> {
    pub(super) state: &'a RotationState,
    pub(super) inst: &'a StrategyInstance,
    pub(super) catalog: &'a crate::market::catalog::MarketCatalog,
    pub(super) sym_a: &'a str,
    pub(super) sym_b: &'a str,
    pub(super) cur_row: Option<&'a RotationSignalRow>,
    pub(super) notional_usd: f64,
    pub(super) ts: i64,
}

pub(super) fn compute_effective_settled_funding_usd(ctx: &SettledFundingCtx<'_>) -> Option<f64> {
    let SettledFundingCtx {
        state,
        inst,
        catalog,
        sym_a,
        sym_b,
        cur_row,
        notional_usd,
        ts,
    } = *ctx;
    let mut unpaid_pay_liability = 0.0_f64;
    if let Some(row) = cur_row {
        if notional_usd.is_finite() && notional_usd > 0.0 {
            let long_a = state.direction == Some(DirectionChoice::LongAShortB);
            let interval_a = catalog
                .get_exact(&inst.leg_a.exchange_id, sym_a)
                .and_then(|m| m.funding_interval_h)
                .unwrap_or(1.0);
            let interval_b = catalog
                .get_exact(&inst.leg_b.exchange_id, sym_b)
                .and_then(|m| m.funding_interval_h)
                .unwrap_or(1.0);
            // Leg A cashflow sign: Long pays positive rate, Short pays negative rate.
            let a_cf_1h_bps = if long_a {
                -row.rate_a_1h_bps
            } else {
                row.rate_a_1h_bps
            };
            let b_cf_1h_bps = if long_a {
                row.rate_b_1h_bps
            } else {
                -row.rate_b_1h_bps
            };
            if interval_a > 1.0 && a_cf_1h_bps < 0.0 {
                if let Some(since_a) = state.last_settled_ms_a.or(state.opened_at_ms) {
                    let hours_a = ((ts - since_a).max(0) as f64 / 3_600_000.0).min(interval_a);
                    unpaid_pay_liability += notional_usd * (a_cf_1h_bps / 10_000.0) * hours_a;
                }
            }
            if interval_b > 1.0 && b_cf_1h_bps < 0.0 {
                if let Some(since_b) = state.last_settled_ms_b.or(state.opened_at_ms) {
                    let hours_b = ((ts - since_b).max(0) as f64 / 3_600_000.0).min(interval_b);
                    unpaid_pay_liability += notional_usd * (b_cf_1h_bps / 10_000.0) * hours_b;
                }
            }
        }
    }
    let partial_single_leg =
        state.ledger_funding_a_usd.is_some() != state.ledger_funding_b_usd.is_some();
    if !partial_single_leg {
        if let Some(ledger) = state.ledger_funding_usd.filter(|v| v.is_finite()) {
            return Some(ledger + unpaid_pay_liability);
        }
    }
    // Once a real funding settlement boundary (1h/4h/8h) + post-boundary delay has elapsed while
    // REST ledger reconciliation is still absent/unsupported, fall back gracefully to
    // `accrued_funding_usd` (which already includes the paying leg's negative carry over
    // `[opened_at_ms, ts]`) rather than double-subtracting `unpaid_pay_liability` or blinding
    // exits forever.
    // W4: Only allow estimated fallback after the RECEIVING leg's real settlement boundary
    // has elapsed (never min(interval_a, interval_b) which would credit an unsettled 8h leg at 1h).
    let recv_interval_h = {
        let ia = catalog
            .get_exact(&inst.leg_a.exchange_id, sym_a)
            .and_then(|m| m.funding_interval_h)
            .filter(|h| h.is_finite() && *h > 0.0)
            .unwrap_or(1.0);
        let ib = catalog
            .get_exact(&inst.leg_b.exchange_id, sym_b)
            .and_then(|m| m.funding_interval_h)
            .filter(|h| h.is_finite() && *h > 0.0)
            .unwrap_or(1.0);
        if let Some(row) = cur_row {
            let long_a = state.direction == Some(DirectionChoice::LongAShortB);
            let a_cf = if long_a { -row.rate_a_1h_bps } else { row.rate_a_1h_bps };
            let b_cf = if long_a { row.rate_b_1h_bps } else { -row.rate_b_1h_bps };
            match (a_cf > 0.0, b_cf > 0.0) {
                (true, false) => ia,
                (false, true) => ib,
                _ => ia.max(ib),
            }
        } else {
            ia.max(ib)
        }
    };
    let settle_interval_ms = funding_interval_ms(Some(recv_interval_h));
    let crossed_settlement = state
        .opened_at_ms
        .is_some_and(|opened| crossed_settlement_boundary(opened, ts, settle_interval_ms));
    if crossed_settlement {
        return if state.accrued_funding_usd.is_finite() {
            Some(state.accrued_funding_usd)
        } else {
            None
        };
    }
    // Fail-closed before the first settlement boundary: include any already-settled single-leg
    // ledger amount (capped at <= 0 when only a paying leg posted) without crediting unsettled accrual.
    if let Some(partial_ledger) = state.ledger_funding_usd.filter(|v| v.is_finite()) {
        return Some((partial_ledger + unpaid_pay_liability).min(partial_ledger.min(0.0)));
    }
    if state.opened_at_ms.is_some() {
        return Some(unpaid_pay_liability.min(0.0));
    }
    None
}

pub(super) struct MixedIntervalReconcileCtx<'a> {
    pub(super) catalog: &'a crate::MarketCatalog,
    pub(super) cur_row: Option<&'a RotationSignalRow>,
    pub(super) notional_usd: f64,
    pub(super) ts_ms: i64,
}

pub(super) fn compute_single_leg_unsettled_funding_usd(
    state: &RotationState,
    inst: &StrategyInstance,
    sym_a: &str,
    sym_b: &str,
    ctx: &MixedIntervalReconcileCtx<'_>,
    empty_is_a: bool,
) -> Option<f64> {
    let cur_row = ctx.cur_row?;
    let catalog = ctx.catalog;
    let notional_usd = ctx.notional_usd;
    let now_ms = ctx.ts_ms;
    if !notional_usd.is_finite() || notional_usd <= 0.0 {
        return None;
    }
    let interval_h = if empty_is_a {
        catalog
            .get_exact(&inst.leg_a.exchange_id, sym_a)
            .and_then(|m| m.funding_interval_h)
            .unwrap_or(1.0)
    } else {
        catalog
            .get_exact(&inst.leg_b.exchange_id, sym_b)
            .and_then(|m| m.funding_interval_h)
            .unwrap_or(1.0)
    };
    if !interval_h.is_finite() || interval_h <= 1.0 {
        return None;
    }
    let since = if empty_is_a {
        state.last_settled_ms_a.or(state.opened_at_ms)?
    } else {
        state.last_settled_ms_b.or(state.opened_at_ms)?
    };
    let long_a = state.direction == Some(DirectionChoice::LongAShortB);
    let cf_1h_bps = if empty_is_a {
        if long_a {
            -cur_row.rate_a_1h_bps
        } else {
            cur_row.rate_a_1h_bps
        }
    } else if long_a {
        cur_row.rate_b_1h_bps
    } else {
        -cur_row.rate_b_1h_bps
    };
    let hours = ((now_ms - since).max(0) as f64 / 3_600_000.0).min(interval_h);
    let accrual = notional_usd * (cf_1h_bps / 10_000.0) * hours;
    accrual.is_finite().then_some(accrual)
}

pub(super) async fn reconcile_real_funding_payments_inner(
    sync: &crate::market::sync::SyncManager,
    inst: &StrategyInstance,
    state: &mut RotationState,
    sym_a: &str,
    sym_b: &str,
    mixed_ctx: Option<&MixedIntervalReconcileCtx<'_>>,
) -> bool {
    let Some(opened_at) = state.opened_at_ms else {
        return false;
    };
    let (Some(ad_a), Some(ad_b)) = (
        sync.adapter(&inst.leg_a.account_id),
        sync.adapter(&inst.leg_b.account_id),
    ) else {
        return false;
    };
    let (res_a, res_b) = tokio::join!(
        ad_a.query_funding_payments(&inst.leg_a.account_id, sym_a, opened_at),
        ad_b.query_funding_payments(&inst.leg_b.account_id, sym_b, opened_at),
    );
    let (Ok(pa), Ok(pb)) = (res_a, res_b) else {
        // Fallback: if both legs expose real exchange-reported `cum_funding_usd` on their live
        // positions, update `accrued_funding_usd` without claiming a full ledger reconcile.
        if let (Some(la), Some(lb)) = (
            sync.get_live(&inst.leg_a.account_id),
            sync.get_live(&inst.leg_b.account_id),
        ) {
            let sum_matching = |positions: &[crate::core::types::LivePosition], sym: &str| -> Option<f64> {
                let mut found = false;
                let mut sum = 0.0;
                for p in positions.iter().filter(|p| p.symbol.eq_ignore_ascii_case(sym)) {
                    if let Some(v) = p.cum_funding_usd.filter(|v| v.is_finite()) {
                        found = true;
                        sum += v;
                    }
                }
                found.then_some(sum)
            };
            let fa = sum_matching(&la.positions, sym_a);
            let fb = sum_matching(&lb.positions, sym_b);
            if let (Some(a), Some(b)) = (fa, fb) {
                state.accrued_funding_usd = a + b;
                if state.last_funding_ts_ms.is_none() {
                    let ts_now = mixed_ctx.map(|c| c.ts_ms).unwrap_or_else(now_ms);
                    state.last_funding_ts_ms = Some(ts_now);
                }
            }
        }
        return false;
    };
    if pa.is_empty() && pb.is_empty() {
        return false;
    }
    let sum_a: f64 = pa
        .iter()
        .map(|p| p.amount_usd)
        .filter(|v| v.is_finite())
        .sum();
    let sum_b: f64 = pb
        .iter()
        .map(|p| p.amount_usd)
        .filter(|v| v.is_finite())
        .sum();
    let eff_a = if !pa.is_empty() {
        sum_a
    } else {
        state.ledger_funding_a_usd.filter(|v| v.is_finite()).unwrap_or(0.0)
    };
    let eff_b = if !pb.is_empty() {
        sum_b
    } else {
        state.ledger_funding_b_usd.filter(|v| v.is_finite()).unwrap_or(0.0)
    };
    let total = eff_a + eff_b;
    if total.is_finite() {
        let now = mixed_ctx.map(|c| c.ts_ms).unwrap_or_else(now_ms);
        state.last_ledger_reconcile_ms = Some(now);
        if !pa.is_empty() {
            state.ledger_funding_a_usd = Some(sum_a);
            state.last_settled_ms_a = Some(
                pa.iter()
                    .map(|p| p.ts_ms)
                    .filter(|&t| t > 0)
                    .max()
                    .unwrap_or(now),
            );
        }
        if !pb.is_empty() {
            state.ledger_funding_b_usd = Some(sum_b);
            state.last_settled_ms_b = Some(
                pb.iter()
                    .map(|p| p.ts_ms)
                    .filter(|&t| t > 0)
                    .max()
                    .unwrap_or(now),
            );
        }
        state.ledger_funding_usd = Some(total);
        if !pa.is_empty() && !pb.is_empty() {
            let mut unsettled_tail = 0.0_f64;
            let mut accounted_to_now = false;
            if let Some(ctx) = mixed_ctx {
                if let Some(cur_row) = ctx.cur_row {
                    if ctx.notional_usd.is_finite() && ctx.notional_usd > 0.0 {
                        let long_a = state.direction == Some(DirectionChoice::LongAShortB);
                        let tail_for = |last_settled: Option<i64>, ex_id: &str, sym: &str, cf_1h_bps: f64| -> f64 {
                            let Some(since) = last_settled else { return 0.0; };
                            let interval_h = ctx
                                .catalog
                                .get_exact(ex_id, sym)
                                .and_then(|m| m.funding_interval_h)
                                .filter(|v| v.is_finite() && *v > 0.0)
                                .unwrap_or(1.0);
                            let hours = ((now - since).max(0) as f64 / 3_600_000.0).min(interval_h);
                            let v = ctx.notional_usd * (cf_1h_bps / 10_000.0) * hours;
                            if v.is_finite() { v } else { 0.0 }
                        };
                        let cf_a = if long_a { -cur_row.rate_a_1h_bps } else { cur_row.rate_a_1h_bps };
                        let cf_b = if long_a { cur_row.rate_b_1h_bps } else { -cur_row.rate_b_1h_bps };
                        unsettled_tail = tail_for(state.last_settled_ms_a, &inst.leg_a.exchange_id, sym_a, cf_a)
                            + tail_for(state.last_settled_ms_b, &inst.leg_b.exchange_id, sym_b, cf_b);
                        accounted_to_now = true;
                    }
                }
            }
            state.accrued_funding_usd = total + unsettled_tail;
            let cursor_ts = if accounted_to_now {
                now
            } else {
                match (state.last_settled_ms_a, state.last_settled_ms_b) {
                    (Some(a), Some(b)) => a.max(b),
                    (Some(a), None) => a,
                    (None, Some(b)) => b,
                    (None, None) => now,
                }
            };
            state.last_funding_ts_ms = Some(
                state.last_funding_ts_ms.unwrap_or(cursor_ts).max(cursor_ts),
            );
        } else {
            // Mixed-interval partial settlement: one leg posted while the other leg has not yet
            // settled. Never overwrite `accrued_funding_usd` with single-leg `total`.
            let empty_is_a = pa.is_empty();
            if let Some(ctx) = mixed_ctx {
                if let Some(unsettled_accrual) = compute_single_leg_unsettled_funding_usd(
                    state, inst, sym_a, sym_b, ctx, empty_is_a,
                ) {
                    state.accrued_funding_usd = total + unsettled_accrual;
                    state.last_funding_ts_ms =
                        Some(state.last_funding_ts_ms.unwrap_or(now).max(now));
                }
            }
        }
        return true;
    }
    false
}

pub(crate) async fn reconcile_real_funding_payments_with_sync(
    sync: &crate::market::sync::SyncManager,
    inst: &StrategyInstance,
    state: &mut RotationState,
    sym_a: &str,
    sym_b: &str,
) -> bool {
    reconcile_real_funding_payments_inner(sync, inst, state, sym_a, sym_b, None).await
}

pub(super) async fn reconcile_real_funding_payments(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    state: &mut RotationState,
    sym_a: &str,
    sym_b: &str,
) -> bool {
    reconcile_real_funding_payments_with_sync(&deps.exec.sync, inst, state, sym_a, sym_b).await
}

/// Default UTC funding settlement interval (1 hour in milliseconds).
pub(super) const DEFAULT_FUNDING_INTERVAL_MS: i64 = 3_600_000;

/// Delay after each UTC settlement boundary before polling exchange funding ledgers (30s).
pub(super) const FUNDING_RECONCILE_POST_HOUR_DELAY_MS: i64 = 30_000;

/// Minimum interval between failed/empty funding reconcile retries (60s).
pub(super) const FUNDING_RECONCILE_RETRY_COOLDOWN_MS: i64 = 60_000;

/// Convert an optional funding settlement interval in hours to milliseconds.
/// Falls back to 1h (`3_600_000` ms) ONLY when `None`, non-finite, or non-positive.
#[inline]
pub(super) fn funding_interval_ms(funding_interval_hours: Option<f64>) -> i64 {
    match funding_interval_hours {
        Some(h) if h.is_finite() && h > 0.0 => {
            ((h * DEFAULT_FUNDING_INTERVAL_MS as f64).round() as i64).max(1)
        }
        _ => DEFAULT_FUNDING_INTERVAL_MS,
    }
}

/// Returns true when `[opened_at_ms, now_ms]` crossed at least one UTC boundary
/// of `interval_ms` and at least `FUNDING_RECONCILE_POST_HOUR_DELAY_MS` elapsed past it.
#[inline]
pub(super) fn crossed_settlement_boundary(opened_at_ms: i64, now_ms: i64, interval_ms: i64) -> bool {
    let iv = if interval_ms > 0 {
        interval_ms
    } else {
        DEFAULT_FUNDING_INTERVAL_MS
    };
    now_ms.div_euclid(iv) > opened_at_ms.div_euclid(iv)
        && now_ms.rem_euclid(iv) >= FUNDING_RECONCILE_POST_HOUR_DELAY_MS
}

/// Returns `Some(cur_bucket)` when an opened position crossed a UTC settlement boundary
/// for `interval_ms` (e.g. 1h/4h/8h), at least 30s elapsed past the boundary,
/// `cur_bucket` has not yet been reconciled, and at least 60s elapsed since the previous attempt.
pub(super) fn should_attempt_funding_reconcile_for_interval(
    opened_at_ms: Option<i64>,
    now_ms: i64,
    last_ok_bucket: Option<i64>,
    last_attempt_ms: Option<i64>,
    interval_ms: i64,
) -> Option<i64> {
    let opened = opened_at_ms?;
    let iv = if interval_ms > 0 {
        interval_ms
    } else {
        DEFAULT_FUNDING_INTERVAL_MS
    };
    if !crossed_settlement_boundary(opened, now_ms, iv) {
        return None;
    }
    let cur_bucket = now_ms.div_euclid(iv);
    if last_ok_bucket == Some(cur_bucket) {
        return None;
    }
    if last_attempt_ms
        .is_some_and(|t| now_ms.saturating_sub(t) < FUNDING_RECONCILE_RETRY_COOLDOWN_MS)
    {
        return None;
    }
    Some(cur_bucket)
}

/// Returns `Some(cur_bucket)` when an opened position crossed a UTC hour boundary,
/// at least 30s elapsed past the boundary, `cur_bucket` has not yet been reconciled,
/// and at least 60s elapsed since the previous attempt.
#[cfg(test)]
pub(super) fn should_attempt_hourly_funding_reconcile(
    opened_at_ms: Option<i64>,
    now_ms: i64,
    last_ok_bucket: Option<i64>,
    last_attempt_ms: Option<i64>,
) -> Option<i64> {
    should_attempt_funding_reconcile_for_interval(
        opened_at_ms,
        now_ms,
        last_ok_bucket,
        last_attempt_ms,
        DEFAULT_FUNDING_INTERVAL_MS,
    )
}

/// Resolve the pair's faster funding settlement interval (in hours, clamped to `[1.0, 8.0]`)
/// from `MarketCatalog`, matching `signal.rs` so 8h venues never have decay amplified 8x.
pub(super) fn resolve_pair_funding_interval_hours(
    catalog: &crate::market::catalog::MarketCatalog,
    ex_a: &str,
    sym_a: &str,
    ex_b: &str,
    sym_b: &str,
) -> f64 {
    [
        catalog.get_exact(ex_a, sym_a).and_then(|m| m.funding_interval_h),
        catalog.get_exact(ex_b, sym_b).and_then(|m| m.funding_interval_h),
    ]
    .into_iter()
    .flatten()
    .filter(|h| h.is_finite() && *h > 0.0)
    .reduce(f64::min)
    .unwrap_or(1.0)
    .clamp(1.0, 8.0)
}

