//! Rotation open & idle candidate-selection phase (split from `rotation/exec.rs`).

use super::*;

pub(super) async fn tick_idle(ctx: TickCtx<'_>) {
    let TickCtx {
        deps,
        cache,
        inst,
        master_on,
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
        pin_symbol: None,
    });

    // Pre-warm Top-5 BasisMidlineRing (hydrated from SQLite) and Top-30 FundingSpreadRing.
    // Rank #6+ symbols stay absent from `cache.rings` until selected so they also hydrate
    // from SQLite history before evaluating entry timing.
    for (idx, row) in report.rows.iter().take(30).enumerate() {
        if idx < 5 {
            if let Some(b) = row.raw_basis_bps {
                let key = format!("{}:{}", inst.id, row.symbol);
                let pair_key = rotation_basis_pair_key(
                    &inst.leg_a.exchange_id,
                    &row.leg_a_symbol,
                    &inst.leg_b.exchange_id,
                    &row.leg_b_symbol,
                );
                hydrate_and_record_basis(
                    deps,
                    cache,
                    &BasisPersistCtx {
                        strategy_id: &inst.id,
                        ring_key: &key,
                        pair_key: &pair_key,
                        window_hours: params.basis_window_hours,
                        ts_ms: ts,
                        basis_bps: b,
                    },
                )
                .await;
            }
        }
        let skey = format!("{}:{}:{}", inst.id, row.symbol, row.direction);
        cache.with_slot_mut(&inst.id, |s| {
            s.spread_rings
                .entry(skey)
                .or_default()
                .push(ts, row.gross_spread_1h_bps);
        });
    }
    cache.with_slot_mut(&inst.id, |s| {
        s.spread_rings.retain(|_, r| {
            r.last_ts_ms().is_some_and(|t| {
                ts.saturating_sub(t) <= crate::strategy::rotation::timing::DEFAULT_FUNDING_SPREAD_WINDOW_MS
            })
        });
        s.rings.retain(|_, r| {
            r.last_ts_ms()
                .is_some_and(|t| ts.saturating_sub(t) <= r.window_ms())
        });
    });

    // Subscribe all common symbols in the auto_pool_size-capped signal pool
    // (matching spread/auto_pool.rs) so every candidate has live WS L2 depth.
    {
        let owner = format!("strategy:{}", inst.id);
        let wanted_keys = idle_wanted_stream_keys(
            &report.rows,
            &inst.leg_a.exchange_id,
            &inst.leg_b.exchange_id,
        );
        deps.exec.streams.replace_wanted_for(&owner, wanted_keys);
    }

    let timing_candidates = cache.with_slot_mut(&inst.id, |slot| {
        select_idle_candidates_for_timing(
            &report.rows,
            &state,
            &mut slot.spread_rings,
            &inst.id,
            params,
            ts,
            |row| {
                resolve_pair_funding_interval_hours(
                    &deps.exec.catalog,
                    &inst.leg_a.exchange_id,
                    &row.leg_a_symbol,
                    &inst.leg_b.exchange_id,
                    &row.leg_b_symbol,
                )
            },
        )
    });
    let qualified_count = timing_candidates.as_ref().map(|rows| rows.len()).unwrap_or(0);
    let should_log_monitor = cache.with_slot_mut(&inst.id, |slot| {
        let due = slot
            .last_monitor_log_ms
            .is_none_or(|last| ts.saturating_sub(last) >= ROTATION_MONITOR_LOG_INTERVAL_MS);
        if due {
            slot.last_monitor_log_ms = Some(ts);
        }
        due
    });
    if should_log_monitor {
        deps.exec.bus.log(
            "info",
            "策略",
            format!(
                "[监控中] 策略 {} 轮换扫描中（{} 个共同标的，{} 个达标）",
                inst.display_tag(),
                report.rows.len(),
                qualified_count
            ),
        );
    }
    let timing_candidates = match timing_candidates {
        Ok(rows) => rows,
        Err(spike_note) => {
            deps.pair_leases.clear_bid(
                &inst.leg_a.account_id,
                &inst.leg_b.account_id,
                &inst.id,
            );
            let note = spike_note.as_deref().unwrap_or("暂无满足门槛的可交易标的");
            clear_wait_and_defer(deps, cache, inst, &mut state, note, ts).await;
            return;
        }
    };
    // Check sibling lease access BEFORE publishing our bid so a blocked strategy
    // never advertises `actionable_now: true` (matches `spread::auto_pool`).
    let blocked_lease = match deps.pair_leases.check_access(
        &inst.leg_a.account_id,
        &inst.leg_b.account_id,
        &inst.id,
    ) {
        crate::strategy::arbiter::PairAccess::BlockedBySibling(lease) => Some(lease),
        _ => None,
    };
    let sibling_blocked = blocked_lease.is_some();

    // When a sibling strategy in the same AB pair holds the exclusive position lease,
    // stay strictly read-only (keep basis rings warm) and clear all wait timers so
    // timing timeout cannot accumulate while blocked and force a bad-basis entry on release.
    if let Some(lease) = blocked_lease {
        let clear_rot_bid = || {
            deps.pair_leases.clear_bid(
                &inst.leg_a.account_id,
                &inst.leg_b.account_id,
                &inst.id,
            );
        };
        if master_on
            && !inst.record_only
            && check_pre_open_live_and_margin(deps, inst, params.margin_per_leg_usd).is_ok()
        {
            let actionable_best = timing_candidates.iter().copied().find(|cand| {
                let Some(raw_b) = cand.raw_basis_bps else {
                    return false;
                };
                let ring_key = format!("{}:{}", inst.id, cand.symbol);
                let dir_long_a = cand.direction == "longAShortB";
                cache.with_slot(&inst.id, |slot_opt| {
                    let Some(ring) = slot_opt.and_then(|s| s.rings.get(&ring_key)) else {
                        return true;
                    };
                    matches!(
                        ring.evaluate_entry(
                            ts,
                            ts,
                            raw_b,
                            dir_long_a,
                            params.entry_edge_bps,
                            params.timing_timeout_min,
                        ),
                        TimingDecision::Execute { .. }
                            | TimingDecision::TimeoutExecute { .. }
                    )
                })
            });
            if let Some(best) = actionable_best {
                let h_eval = rotation_bid_h_eval(best);
                let rot_usd_per_h = if best.expected_net_usd.is_finite() {
                    best.expected_net_usd.max(0.0) / h_eval
                } else {
                    0.0
                };
                if rot_usd_per_h > 0.0 {
                    let rot_margin_per_leg = params.margin_per_leg_usd.max(1.0);
                    let rot_notional_per_leg = if best.target_notional_usd.is_finite()
                        && best.target_notional_usd > 0.0
                    {
                        best.target_notional_usd
                    } else if best.safe_leverage.is_finite() && best.safe_leverage > 0.0 {
                        rot_margin_per_leg * best.safe_leverage
                    } else {
                        rot_margin_per_leg
                    };
                    let p_be_fill = crate::strategy::funding::breakeven_fill_prob(
                        best.breakeven_hours,
                        h_eval,
                        best.diffusion_horizon_hours,
                    );
                    let vol_usd_per_h = (4.0 * rot_notional_per_leg * p_be_fill) / h_eval;
                    deps.pair_leases.update_top_bid_at(
                        &inst.leg_a.account_id,
                        &inst.leg_b.account_id,
                        crate::strategy::arbiter::LeaseBidInput {
                            strategy_id: &inst.id,
                            kind: &inst.kind,
                            symbol: &best.symbol,
                            score: rot_usd_per_h,
                            vol_usd_per_h,
                            pair_margin_usd: 2.0 * rot_margin_per_leg,
                            actionable_now: true,
                        },
                        ts,
                    );
                } else {
                    clear_rot_bid();
                }
            } else {
                clear_rot_bid();
            }
        } else {
            clear_rot_bid();
        }
        let note = format!(
            "锁仓暂停：同组{}持仓 {} 中（只读预热）",
            crate::strategy::arbiter::strategy_kind_label(&lease.owner_kind),
            lease.symbol
        );
        clear_wait_and_defer(deps, cache, inst, &mut state, &note, ts).await;
        return;
    }

    // Non-openable states (!master_on, unhealthy live snapshots, insufficient margin)
    // must never accumulate wait timers or trigger TimeoutExecute on resume (INV-14).
    if !master_on {
        deps.pair_leases.clear_bid(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        );
        clear_wait_and_defer(deps, cache, inst, &mut state, "总闸关闭，暂停开仓计时", ts).await;
        return;
    }
    if !inst.record_only {
        if let Err(note) = check_pre_open_live_and_margin(deps, inst, params.margin_per_leg_usd)
        {
            deps.pair_leases.clear_bid(
                &inst.leg_a.account_id,
                &inst.leg_b.account_id,
                &inst.id,
            );
            clear_wait_and_defer(deps, cache, inst, &mut state, &note, ts).await;
            return;
        }
    }

    // Maintain per-(symbol, direction) wait timers so #1/#2 rank swaps never reset
    // timeout countdown, while direction flips start fresh and stale entries prune after 60s.
    let candidate_wait_starts: Vec<i64> = cache.with_slot_mut(&inst.id, |slot| {
        let map = &mut slot.wait_started_by_candidate;
        let mut starts = Vec::with_capacity(timing_candidates.len());
        for row in &timing_candidates {
            let key = (row.symbol.clone(), row.direction.clone());
            let entry = map.entry(key).or_insert((ts, ts));
            entry.1 = ts;
            starts.push(entry.0);
        }
        map.retain(|_, (_, last_seen)| ts.saturating_sub(*last_seen) <= 60_000);
        starts
    });

    // Evaluate Top-5 high-scoring passing candidates in rank order: open the first
    // candidate whose basis timing triggers Execute or TimeoutExecute.
    let mut chosen_candidate: Option<&RotationSignalRow> = None;
    let mut lead_wait_note: Option<String> = None;
    for (cand_idx, &cand) in timing_candidates.iter().enumerate() {
        let wait_since = candidate_wait_starts.get(cand_idx).copied().unwrap_or(ts);
        let in_top5 = report.rows.iter().take(5).any(|r| r.symbol == cand.symbol);
        let ring_key = format!("{}:{}", inst.id, cand.symbol);
        if !in_top5 {
            if let Some(b) = cand.raw_basis_bps {
                let pair_key = rotation_basis_pair_key(
                    &inst.leg_a.exchange_id,
                    &cand.leg_a_symbol,
                    &inst.leg_b.exchange_id,
                    &cand.leg_b_symbol,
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
        }
        let dir_long_a = cand.direction == "longAShortB";
        let exec_bbo_basis = crate::strategy::rotation::maker::fresh_executable_bbo_basis_bps(
            &deps.exec,
            &inst.leg_a.exchange_id,
            &cand.leg_a_symbol,
            &inst.leg_b.exchange_id,
            &cand.leg_b_symbol,
            dir_long_a,
            ts,
        );
        let decision = cache.with_slot_mut(&inst.id, |slot| {
            let ring = slot
                .rings
                .entry(ring_key)
                .or_insert_with(|| BasisMidlineRing::new(params.basis_window_hours));
            if let Some(raw_b) = cand.raw_basis_bps {
                // During cold start (ring not yet warm), guard against executable BBO
                // adverse spread even when mark-price basis looks neutral.
                let eval_basis = if !ring.stats(ts).is_warm {
                    match exec_bbo_basis {
                        Some(exec_b) if dir_long_a => raw_b.min(exec_b),
                        Some(exec_b) => raw_b.max(exec_b),
                        None => raw_b,
                    }
                } else {
                    raw_b
                };
                ring.evaluate_entry(
                    ts,
                    wait_since,
                    eval_basis,
                    dir_long_a,
                    params.entry_edge_bps,
                    params.timing_timeout_min,
                )
            } else {
                TimingDecision::Execute {
                    edge_bps: 0.0,
                    reason: "缺少实时原始基差，跳过基差择时",
                }
            }
        });
        match decision {
            TimingDecision::Execute { .. } | TimingDecision::TimeoutExecute { .. } => {
                state.wait_started_ms = Some(wait_since);
                chosen_candidate = Some(cand);
                break;
            }
            TimingDecision::Wait {
                edge_bps,
                needed_bps,
            } => {
                if cand_idx == 0 {
                    state.wait_started_ms = Some(wait_since);
                    let rem_sec = ((params.timing_timeout_min * 60.0)
                        - (ts.saturating_sub(wait_since) as f64 / 1000.0))
                        .max(0.0)
                        .ceil() as i64;
                    lead_wait_note = Some(format!(
                        "候选 {} 等待基差 ({:.2}/{:.2} bps · 超时剩余 {}s)",
                        cand.symbol, edge_bps, needed_bps, rem_sec
                    ));
                }
            }
            TimingDecision::Blocked { reason, .. } => {
                if cand_idx == 0 {
                    state.wait_started_ms = Some(wait_since);
                    lead_wait_note = Some(reason.to_string());
                }
            }
        }
    }

    let Some(best) = chosen_candidate else {
        deps.pair_leases.clear_bid(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        );
        let note = lead_wait_note
            .as_deref()
            .unwrap_or("候选等待基差择时触发");
        defer_with_note(deps, cache, inst, &state, note, ts).await;
        return;
    };

    if inst.record_only {
        deps.pair_leases.clear_bid(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        );
        let note = format!(
            "[演练] 最优 {} ({}) 净年化 {:.1}% / 走廊 {:.2}%",
            best.symbol, best.direction_label, best.net_apr_pct, best.corridor_pct
        );
        defer_with_note(deps, cache, inst, &state, &note, ts).await;
        return;
    }

    if let Err(note) = check_pre_open_depth(best.depth_cost_bps, &best.symbol) {
        deps.pair_leases.clear_bid(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            &inst.id,
        );
        let owner = format!("strategy:{}", inst.id);
        deps.exec.streams.ensure_wanted_for(
            &owner,
            vec![
                (inst.leg_a.exchange_id.clone(), best.leg_a_symbol.clone()),
                (inst.leg_b.exchange_id.clone(), best.leg_b_symbol.clone()),
            ],
        );
        defer_with_note(deps, cache, inst, &state, &note, ts).await;
        return;
    }

    let (la, lb) =
        match check_pre_open_live_and_margin(deps, inst, params.margin_per_leg_usd) {
            Ok(pair) => pair,
            Err(note) => {
                deps.pair_leases.clear_bid(
                    &inst.leg_a.account_id,
                    &inst.leg_b.account_id,
                    &inst.id,
                );
                defer_with_note(deps, cache, inst, &state, &note, ts).await;
                return;
            }
        };

    // Publish arbiter bid ONLY after passing basis timing, record_only, depth, and margin checks
    // (symmetric with `spread::auto_pool`), using the actual winning `best` candidate.
    {
        let h_eval = rotation_bid_h_eval(best);
        let rot_usd_per_h = if best.expected_net_usd.is_finite() {
            best.expected_net_usd.max(0.0) / h_eval
        } else {
            0.0
        };
        let rot_margin_per_leg = params.margin_per_leg_usd.max(1.0);
        let rot_notional_per_leg = if best.target_notional_usd.is_finite()
            && best.target_notional_usd > 0.0
        {
            best.target_notional_usd
        } else if best.safe_leverage.is_finite() && best.safe_leverage > 0.0 {
            rot_margin_per_leg * best.safe_leverage
        } else {
            rot_margin_per_leg
        };
        let p_be_fill = crate::strategy::funding::breakeven_fill_prob(
            best.breakeven_hours,
            h_eval,
            best.diffusion_horizon_hours,
        );
        let vol_usd_per_h = (4.0 * rot_notional_per_leg * p_be_fill) / h_eval;
        let pair_margin_usd = 2.0 * rot_margin_per_leg;
        deps.pair_leases.update_top_bid_at(
            &inst.leg_a.account_id,
            &inst.leg_b.account_id,
            crate::strategy::arbiter::LeaseBidInput {
                strategy_id: &inst.id,
                kind: &inst.kind,
                symbol: &best.symbol,
                score: rot_usd_per_h,
                vol_usd_per_h,
                pair_margin_usd,
                actionable_now: master_on && !inst.record_only && !sibling_blocked,
            },
            ts,
        );
    }
    let avail_a = la.available_usd;
    let avail_b = lb.available_usd;
    let mut lease_guard = match deps.pair_leases.try_acquire_pending(
        crate::strategy::arbiter::LeaseAcquireRequest {
            acc_a: &inst.leg_a.account_id,
            acc_b: &inst.leg_b.account_id,
            strategy_id: &inst.id,
            kind: &inst.kind,
            symbol: &best.symbol,
            master_enabled: master_on,
            record_only: inst.record_only,
        },
    ) {
        Ok(g) => g,
        Err(reason) => {
            defer_with_note(deps, cache, inst, &state, &reason, ts).await;
            return;
        }
    };
    let _margin_guard = match deps.margin_res.try_reserve_pair(
        &effective_margin_key(&la),
        params.margin_per_leg_usd,
        avail_a.unwrap_or(0.0),
        &effective_margin_key(&lb),
        params.margin_per_leg_usd,
        avail_b.unwrap_or(0.0),
    ) {
        Ok(g) => g,
        Err(note) => {
            defer_with_note(deps, cache, inst, &state, &note, ts).await;
            return;
        }
    };

    let direction = if best.direction == "longAShortB" {
        DirectionChoice::LongAShortB
    } else {
        DirectionChoice::ShortALongB
    };
    let (next_state, cmds) = step(
        &state,
        RotationEvent::CandidateSelected {
            now_ms: ts,
            symbol: best.symbol.clone(),
            leg_a_symbol: best.leg_a_symbol.clone(),
            leg_b_symbol: best.leg_b_symbol.clone(),
            direction,
            anchor_px: best.mark_px,
            safe_leverage: best.safe_leverage,
            target_qty: best.target_qty,
        },
        params,
    );
    state = next_state;
    cache.with_slot_mut(&inst.id, |s| s.wait_started_by_candidate.clear());
    if let Err(e) = strategy::update_active_symbol(
        &deps.db,
        &inst.id,
        Some(best.symbol.clone()),
        Some(best.leg_a_symbol.clone()),
        Some(best.leg_b_symbol.clone()),
    ) {
        tracing::warn!(
            "[rotation] update_active_symbol failed for {} ({}): {e}",
            inst.id,
            best.symbol
        );
    }
    crate::strategy::runtime::invalidate_strategy_cache(&deps.db);
    persist_and_cache(deps, cache, inst, &state, ts).await;

    for cmd in cmds {
        if let RotationCommand::StartOpen {
            symbol,
            direction,
            target_qty,
            safe_leverage,
        } = cmd
        {
            // Ensure safe leverage L_safe on both legs before placing open orders;
            // fail closed on any leverage error by aborting the open cleanly.
            let lev_u32 = safe_leverage.round().max(1.0) as u32;
            let (lev_a_res, lev_b_res) = tokio::join!(
                execution::ensure_leverage(
                    &deps.exec,
                    &inst.leg_a.account_id,
                    &best.leg_a_symbol,
                    lev_u32,
                ),
                execution::ensure_leverage(
                    &deps.exec,
                    &inst.leg_b.account_id,
                    &best.leg_b_symbol,
                    lev_u32,
                ),
            );
            if let Err(err) = lev_a_res.and(lev_b_res) {
                clear_active_symbol_and_invalidate(deps, inst);
                let (s_after, _) = step(
                    &state,
                    RotationEvent::OpenAborted {
                        now_ms: now_ms(),
                        reason: format!("{symbol}: 杠杆设置失败 ({err})"),
                    },
                    params,
                );
                state = s_after;
                persist_and_cache(deps, cache, inst, &state, now_ms()).await;
                continue;
            }

            let mark_px_a = deps
                .exec
                .catalog
                .get_quote_px(&inst.leg_a.exchange_id, &best.leg_a_symbol)
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(best.mark_px);
            let mark_px_b = deps
                .exec
                .catalog
                .get_quote_px(&inst.leg_b.exchange_id, &best.leg_b_symbol)
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(best.mark_px);
            let leg_a = LegExecSpec {
                account_id: inst.leg_a.account_id.clone(),
                exchange_id: inst.leg_a.exchange_id.clone(),
                symbol: best.leg_a_symbol.clone(),
                side: direction.leg_a_side().to_string(),
                mark_px: mark_px_a,
                reduce_only: false,
                taker_fee: taker_a,
                maker_fee: maker_a,
            };
            let leg_b = LegExecSpec {
                account_id: inst.leg_b.account_id.clone(),
                exchange_id: inst.leg_b.exchange_id.clone(),
                symbol: best.leg_b_symbol.clone(),
                side: direction.leg_b_side().to_string(),
                mark_px: mark_px_b,
                reduce_only: false,
                taker_fee: taker_b,
                maker_fee: maker_b,
            };
            let origin = format!("strategy:{}", inst.id);
            let cancel_flag = deps.get_or_create_cancel_flag(&inst.id);
            let open_started_ms = now_ms();
            let open_maker_timeout_sec = if best.auto_maker_timeout_sec.is_finite()
                && best.auto_maker_timeout_sec > 0.0
            {
                best.auto_maker_timeout_sec
            } else {
                60.0
            };
            let outcome = execute_two_leg_with_cancel(
                &deps.exec,
                &TwoLegExecCtx {
                    leg_a: &leg_a,
                    leg_b: &leg_b,
                    quantity: target_qty,
                    maker_timeout_sec: open_maker_timeout_sec,
                    order_slippage_bps: params.order_slippage_bps,
                    origin: &origin,
                    cancel_flag: Some(&cancel_flag),
                    action_label: "轮换开仓",
                },
            )
            .await;
            let mut opened_entry_fee_usd: Option<f64> = None;
            let ev = match outcome {
                TwoLegOutcome::Hedged {
                    filled_qty,
                    avg_px,
                    ref orphan_rollback,
                    ..
                } => {
                    lease_guard.commit();
                    maybe_record_orphan_rollback(
                        deps,
                        inst,
                        &symbol,
                        orphan_rollback.as_ref(),
                    );
                    let fill_end_ms = now_ms();
                    let fallback_entry_fee =
                        (filled_qty * avg_px) * (0.5 * best.round_trip_fee_bps / 10_000.0);
                    // When an asymmetric fill triggered an orphan rollback, the original
                    // entry order under `origin` includes the rolled-back excess qty (which
                    // is already accounted for in `maybe_record_orphan_rollback`), so
                    // summing all real entry fees without proration would double-count.
                    let real_or_est = if orphan_rollback.is_some() {
                        fallback_entry_fee
                    } else {
                        deps.exec
                            .orders
                            .sum_real_fill_fees_usd_for_orders(
                                &origin,
                                &[],
                                &[":orphan", ":reconcile"],
                                open_started_ms,
                                fill_end_ms,
                                2,
                            )
                            .unwrap_or(fallback_entry_fee)
                    };
                    if real_or_est.is_finite() {
                        opened_entry_fee_usd = Some(real_or_est);
                    }
                    RotationEvent::OpenCompleted {
                        now_ms: fill_end_ms,
                        anchor_px: avg_px,
                        filled_qty,
                    }
                }
                TwoLegOutcome::NoFill {
                    reason,
                    stop_reason: _,
                } => {
                    clear_active_symbol_and_invalidate(deps, inst);
                    RotationEvent::OpenAborted {
                        now_ms: now_ms(),
                        reason: format!("{symbol}: {reason}"),
                    }
                }
                TwoLegOutcome::RolledBack {
                    reason,
                    ref orphan_rollback,
                } => {
                    maybe_record_orphan_rollback(
                        deps,
                        inst,
                        &symbol,
                        orphan_rollback.as_ref(),
                    );
                    clear_active_symbol_and_invalidate(deps, inst);
                    RotationEvent::OpenAborted {
                        now_ms: now_ms(),
                        reason: format!("{symbol}: {reason}"),
                    }
                }
                TwoLegOutcome::TradingBound { reason } => {
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[轮换暂停] {} {} 触发交易所价格带限制：{}",
                            inst.display_tag(),
                            symbol,
                            reason
                        ),
                    );
                    clear_active_symbol_and_invalidate(deps, inst);
                    // Opening TradingBound only fires on guaranteed zero-fill rejections;
                    // clear in-memory active_symbol before step/persist so pause expiry
                    // resumes cleanly to Idle instead of Reconciling.
                    state.active_symbol = None;
                    state.leg_a_symbol = None;
                    state.leg_b_symbol = None;
                    RotationEvent::TradingBoundHit {
                        now_ms: now_ms(),
                        reason,
                    }
                }
                TwoLegOutcome::Imbalanced { reason, .. } => {
                    deps.exec.bus.log(
                        "warn",
                        "策略",
                        format!(
                            "[轮换敞口] {} {} 开仓后检测到双腿失衡，转入对账补平：{}",
                            inst.display_tag(),
                            symbol,
                            reason
                        ),
                    );
                    lease_guard.commit();
                    RotationEvent::ImbalanceDetected {
                        now_ms: now_ms(),
                        reason,
                    }
                }
            };
            let (s_after, after_cmds) = step(&state, ev, params);
            state = s_after;
            if state.phase == RotationPhase::Holding {
                state.entry_fee_usd = opened_entry_fee_usd;
            }
            persist_and_cache(deps, cache, inst, &state, now_ms()).await;
            for ac in after_cmds {
                if matches!(ac, RotationCommand::SyncProtect) {
                    sync_protect_orders(deps, cache, inst, &mut state, params).await;
                }
            }
        }
    }
}

pub(super) async fn tick_opening(ctx: TickCtx<'_>) {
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
        if any_leg_in_grace(deps, inst) {
            return;
        }
        let Some((sym_a, sym_b)) =
            resolve_leg_symbols_or_pause(deps, cache, inst, &mut state, &base_sym, ts).await
        else {
            return;
        };
        const OPENING_CANCEL_WAIT_CAP_MS: i64 = 120_000;
        let (step_a, step_b) = leg_step_sizes(deps, inst, &sym_a, &sym_b);
        let all_cancels_ok =
            cancel_both_legs_open_orders_checked(deps, inst, &sym_a, &sym_b, false).await;
        let base_legs = observe_legs(deps, inst, &sym_a, &sym_b, 0.0, None, 0.0);
        let auth_legs =
            fetch_authoritative_observed_legs(deps, inst, &sym_a, &sym_b, &base_legs).await;
        let mut decision =
            decide_opening_recovery(false, auth_legs, all_cancels_ok, step_a, step_b);
        let mut abort_reason = "重启恢复时双腿均无持仓";
        let timed_out_ms = cache.with_slot_mut(&inst.id, |slot| {
            update_opening_cancel_wait(
                &mut slot.opening_cancel_wait_since_ms,
                &decision,
                auth_legs.is_some(),
                all_cancels_ok,
                ts,
                OPENING_CANCEL_WAIT_CAP_MS,
            )
        });
        if let Some(elapsed) = timed_out_ms {
            tracing::warn!(
                strategy_id = %inst.id,
                symbol = %base_sym,
                elapsed_ms = elapsed,
                "开仓恢复撤单超时（仍双腿空仓，已释放锁仓；请核实交易所无残留挂单）"
            );
            decision = OpeningRecoveryDecision::OpenAborted;
            abort_reason = "开仓恢复撤单超时（仍双腿空仓，已释放锁仓，请核实交易所无残留挂单）";
        }
        let ev = match decision {
            OpeningRecoveryDecision::Wait => return,
            OpeningRecoveryDecision::OpenCompleted {
                anchor_px,
                filled_qty,
            } => RotationEvent::OpenCompleted {
                now_ms: ts,
                anchor_px,
                filled_qty,
            },
            OpeningRecoveryDecision::OpenAborted => {
                cache.with_slot_mut(&inst.id, |slot| {
                    slot.opening_cancel_wait_since_ms = None;
                });
                clear_active_symbol_and_invalidate(deps, inst);
                RotationEvent::OpenAborted {
                    now_ms: ts,
                    reason: abort_reason.into(),
                }
            }
            OpeningRecoveryDecision::ImbalanceDetected => {
                RotationEvent::ImbalanceDetected {
                    now_ms: ts,
                    reason: "重启恢复检测到单腿持仓".into(),
                }
            }
        };
        let cmds = step_and_persist(deps, cache, inst, &mut state, ev, params, ts).await;
        if cmds
            .iter()
            .any(|c| matches!(c, RotationCommand::SyncProtect))
        {
            sync_protect_orders(deps, cache, inst, &mut state, params).await;
        }
        return;
    }
    reset_to_idle_and_persist(deps, cache, inst, &mut state, ts).await;
}

pub(super) fn idle_utility_score(row: &RotationSignalRow) -> f64 {
    let v = if row.volume_score.is_finite() {
        row.volume_score.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let f = if row.funding_score.is_finite() {
        row.funding_score.clamp(0.0, 1.0)
    } else {
        0.0
    };
    crate::strategy::funding::OMEGA_WEIGHT_VOLUME * v
        + crate::strategy::funding::OMEGA_WEIGHT_FUNDING * f
}

/// Select up to 5 highest-ranked tradable, non-cooled-down candidates that pass the
/// 5m `p25` (min 60s continuous span) `FundingSpreadRing` anti-spike gate and lie within 15% of
/// the top passing candidate's utility score (never scaling tiered `rank_score` offsets).
pub(super) fn select_idle_candidates_for_timing<'a, F>(
    rows: &'a [RotationSignalRow],
    state: &RotationState,
    spread_rings: &mut HashMap<String, FundingSpreadRing>,
    strategy_id: &str,
    params: &RotationParams,
    ts: i64,
    mut interval_for_row: F,
) -> Result<Vec<&'a RotationSignalRow>, Option<String>>
where
    F: FnMut(&RotationSignalRow) -> f64,
{
    const MAX_TIMING_CANDIDATES: usize = 5;
    const SCORE_TOLERANCE_RATIO: f64 = 0.85;

    let mut first_spike_note: Option<String> = None;
    let mut passed: Vec<&'a RotationSignalRow> = Vec::with_capacity(MAX_TIMING_CANDIDATES);
    let mut top_utility: Option<f64> = None;

    for (idx, row) in rows.iter().enumerate() {
        if !row.tradable || state.is_symbol_cooled_down(&row.symbol, ts) {
            continue;
        }
        let util = idle_utility_score(row);
        if let Some(best_u) = top_utility {
            if best_u <= 0.0 {
                break;
            }
            if util < best_u * SCORE_TOLERANCE_RATIO {
                continue;
            }
        }
        let skey = format!("{strategy_id}:{}:{}", row.symbol, row.direction);
        let sring = spread_rings.entry(skey).or_default();
        if idx >= 30 {
            sring.push(ts, row.gross_spread_1h_bps);
        }
        let interval_h = interval_for_row(row);
        match check_conservative_spread_gate(sring, row, params, interval_h, ts) {
            Ok(()) => {
                if top_utility.is_none() {
                    top_utility = Some(util);
                }
                passed.push(row);
                if passed.len() >= MAX_TIMING_CANDIDATES || top_utility.unwrap_or(0.0) <= 0.0 {
                    break;
                }
            }
            Err(note) => {
                if first_spike_note.is_none() {
                    first_spike_note = Some(note);
                }
            }
        }
    }
    if passed.is_empty() {
        Err(first_spike_note)
    } else {
        Ok(passed)
    }
}

/// Select the single highest-ranked passing candidate (thin wrapper used by unit tests).
#[cfg(test)]
pub(super) fn select_best_idle_candidate<'a>(
    rows: &'a [RotationSignalRow],
    state: &RotationState,
    spread_rings: &mut HashMap<String, FundingSpreadRing>,
    strategy_id: &str,
    params: &RotationParams,
    ts: i64,
) -> Result<&'a RotationSignalRow, Option<String>> {
    select_idle_candidates_for_timing(rows, state, spread_rings, strategy_id, params, ts, |_| 1.0)
        .map(|list| list[0])
}

pub(super) fn check_conservative_spread_gate(
    ring: &FundingSpreadRing,
    best: &RotationSignalRow,
    params: &RotationParams,
    interval_hours: f64,
    now_ms: i64,
) -> Result<(), String> {
    if !ring.is_warm_at(now_ms) {
        return Err(format!(
            "候选 {} 5m 稳健费率差预热中 ({}/{}s)，等待确认持续性",
            best.symbol,
            ring.elapsed_ms() / 1_000,
            ring.min_span_ms() / 1_000
        ));
    }
    const APR_PER_1H_BPS: f64 = 87.60;
    let next_spread_1h_bps = best.next_apr_pct.map(|n| n / APR_PER_1H_BPS);
    let cons_1h_bps = ring.conservative_spread_1h_bps(best.gross_spread_1h_bps, next_spread_1h_bps);
    let c_eff = if best.effective_cost_bps.is_finite() && best.effective_cost_bps > 0.0 {
        best.effective_cost_bps
    } else {
        best.round_trip_fee_bps
            + best
                .depth_cost_bps
                .filter(|v| v.is_finite() && *v >= 0.0)
                .unwrap_or(0.0)
    };
    let lambda_f = crate::strategy::funding::estimate_funding_decay_lambda(
        best.gross_spread_1h_bps,
        next_spread_1h_bps,
        interval_hours,
    );
    let adverse_basis = best.basis_bps.map(|b| (-b).max(0.0)).unwrap_or(0.0);
    let tail_depth = (best.stress_cost_bps - c_eff).max(0.0);
    let stress_depth = (best.stress_cost_bps - best.round_trip_fee_bps).max(0.0);
    let (sigma_basis, sigma_mark_1h_pct) =
        crate::strategy::funding::estimate_ev_risk_inputs(adverse_basis, tail_depth, stress_depth);
    let ev = crate::strategy::funding::evaluate_survival_ev(
        &crate::strategy::funding::SurvivalEvInput {
            s_1h_bps: cons_1h_bps,
            c_eff_bps: c_eff,
            lambda_f,
            sigma_basis_bps: sigma_basis,
            kappa_b: 1.0,
            close_corridor_pct: best.close_corridor_pct.max(0.1),
            sigma_mark_1h_pct,
        },
    );
    if !ev.feasible || ev.net_apr_pct + 1e-9 < params.min_apr_pct {
        return Err(format!(
            "候选 {} 5m 稳健费率差(p25)净年化 {:.1}% < {:.1}%，过滤瞬时尖峰",
            best.symbol, ev.net_apr_pct, params.min_apr_pct
        ));
    }
    Ok(())
}

pub(super) fn check_pre_open_depth(depth_cost_bps: Option<f64>, symbol: &str) -> Result<(), String> {
    match depth_cost_bps {
        Some(v) if v.is_finite() => Ok(()),
        _ => Err(format!("候选 {symbol} 等待双腿实时盘口深度就绪后再开仓")),
    }
}


/// Validate that BOTH legs have connected, non-degraded live account snapshots with `ts > 0`.
pub(super) fn check_pre_open_live_health(
    live_a: Option<&crate::core::types::AccountLive>,
    live_b: Option<&crate::core::types::AccountLive>,
) -> Result<(), String> {
    let check_leg =
        |label: &str, live: Option<&crate::core::types::AccountLive>| -> Result<(), String> {
            match live {
                Some(a) if a.status == "connected" && !a.degraded && a.ts > 0 => Ok(()),
                Some(a) => Err(format!(
                    "{label} 账户状态未就绪 (status={}, degraded={}, ts={})，保持扫描",
                    a.status, a.degraded, a.ts
                )),
                None => Err(format!("{label} 账户实时状态缺失，等待同步后再开仓")),
            }
        };
    check_leg("A 腿", live_a)?;
    check_leg("B 腿", live_b)?;
    Ok(())
}

/// Minimum free-margin safety multiplier (`1.05x`) required on BOTH legs before opening.
pub(super) const PRE_OPEN_MARGIN_BUFFER: f64 = 1.05;

/// Validate that BOTH legs report a finite `available_usd >= margin_per_leg_usd * 1.05`.
/// Fails closed with a clear status note when either leg's available balance is unknown or insufficient.
pub(super) fn check_pre_open_margin(
    avail_a: Option<f64>,
    avail_b: Option<f64>,
    margin_per_leg_usd: f64,
) -> Result<(), String> {
    let required = margin_per_leg_usd * PRE_OPEN_MARGIN_BUFFER;
    if !required.is_finite() || required <= 0.0 {
        return Err("单腿保证金配置无效，暂不开仓".to_string());
    }
    let check_leg = |label: &str, avail: Option<f64>| -> Result<(), String> {
        match avail {
            Some(v) if v.is_finite() && v >= required => Ok(()),
            Some(v) if v.is_finite() => Err(format!(
                "{label} 可用保证金不足 ({v:.2} < {required:.2} USD)，保持扫描"
            )),
            _ => Err(format!("{label} 可用保证金尚未就绪，等待余额同步后再开仓")),
        }
    };
    check_leg("A 腿", avail_a)?;
    check_leg("B 腿", avail_b)?;
    Ok(())
}

pub(super) fn check_pre_open_live_and_margin(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    margin_per_leg_usd: f64,
) -> Result<(crate::core::types::AccountLive, crate::core::types::AccountLive), String> {
    let live_a = deps.exec.sync.get_live(&inst.leg_a.account_id);
    let live_b = deps.exec.sync.get_live(&inst.leg_b.account_id);
    check_pre_open_live_health(live_a.as_ref(), live_b.as_ref())?;
    let avail_a = live_a.as_ref().and_then(|a| a.available_usd);
    let avail_b = live_b.as_ref().and_then(|a| a.available_usd);
    check_pre_open_margin(avail_a, avail_b, margin_per_leg_usd)?;
    let (Some(la), Some(lb)) = (live_a, live_b) else {
        return Err("账户实时快照缺失".to_string());
    };
    Ok((la, lb))
}

