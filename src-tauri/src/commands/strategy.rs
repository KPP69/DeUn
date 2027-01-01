//! Strategy commands: thin Tauri IPC wrappers over `crate::strategy`.
//! Validation and storage live in `crate::strategy` so unit tests exercise
//! them directly; commands adapt `AppState` to those functions.

use crate::strategy::{SaveStrategyInput, SaveStrategyResult, StrategyInstance, StrategyView};
use crate::AppState;
use std::sync::Arc;
use tauri::State;

/// Emergency stop for all strategies: disables every enabled strategy
/// in SQLite, releases their pinned streams, and cancels any open
/// `strategy:*` orders (leaving existing positions untouched).
#[tauri::command]
pub async fn disable_all_strategies(state: State<'_, Arc<AppState>>) -> Result<usize, String> {
    // 1. Atomically persist disabled flags, bump epochs, signal cooperative cancel flags,
    //    and invalidate cache under `strategy_control_lock()` (never held across `.await`).
    let db_disable = state.db.clone();
    let (ids, epochs) = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let _ctl = crate::strategy::runtime::strategy_control_lock();
        let ids = crate::strategy::pairs::disable_all_pairs_and_strategies_atomic(&db_disable)?;
        let mut epochs = std::collections::HashMap::with_capacity(ids.len());
        for id in &ids {
            let epoch = crate::strategy::runtime::bump_epoch_and_signal_cancel(id);
            epochs.insert(id.clone(), epoch);
        }
        if let Ok(all) = crate::strategy::load_strategies(&db_disable) {
            for s in &all {
                if !epochs.contains_key(&s.id) {
                    let epoch = crate::strategy::runtime::bump_strategy_control_epoch(&s.id);
                    epochs.insert(s.id.clone(), epoch);
                }
            }
        }
        crate::strategy::runtime::invalidate_strategy_cache(&db_disable);
        Ok((ids, epochs))
    })
    .await
    .map_err(|e| format!("后台任务执行失败：{e}"))??;
    let count = ids.len();
    // 2. Run per-strategy round-lock acquisition, order cancellation, and stream release
    //    concurrently with an independent 3s deadline per strategy so one slow strategy
    //    never starves cancellation or stream cleanup for strategies 2..N.
    let mut sorted_ids = ids.clone();
    // W2-4: Also sweep any residual non-protection `strategy:*` open orders belonging to
    // previously disabled/paused strategies that still have resting orders on the book.
    for o in state.orders.list_open() {
        if o.trigger_px.is_some() || o.is_position_tpsl {
            continue;
        }
        if let Some(rest) = o.origin.strip_prefix("strategy:") {
            let sid = rest.split(':').next().unwrap_or("").trim();
            if !sid.is_empty() {
                sorted_ids.push(sid.to_string());
            }
        }
    }
    sorted_ids.sort();
    sorted_ids.dedup();
    let app = state.inner();
    let tasks = sorted_ids.into_iter().map(|id| {
        let expected_epoch = epochs
            .get(&id)
            .copied()
            .unwrap_or_else(|| crate::strategy::runtime::strategy_control_epoch(&id));
        async move {
            let guard = crate::strategy::runtime::acquire_strategy_round_lock_with_barrier(
                &id,
                &app.bus,
                "全部停止",
                std::time::Duration::from_secs(3),
                Some(&app.runner_shutdown),
            )
            .await
            .into_guard();
            let mut strategy_canceled = 0usize;
            if let Some(_g) = guard {
                if is_strategy_still_disabled_async(&app.db, &id, expected_epoch).await {
                    strategy_canceled =
                        cancel_strategy_open_orders(app, Some(&format!("strategy:{id}"))).await;
                }
                if is_strategy_still_disabled_async(&app.db, &id, expected_epoch).await {
                    app.streams
                        .release_all_for(&format!("strategy:{id}"), "全部停止策略");
                }
            }
            strategy_canceled
        }
    });
    let canceled: usize = futures_util::future::join_all(tasks).await.into_iter().sum();
    state.bus.log(
        "warn",
        "策略",
        format!("[全部停止] 共停用 {count} 个策略，撤销在途委托 {canceled} 笔"),
    );
    Ok(count)
}

struct RestoreCancelOnDrop<'a> {
    db: &'a crate::data_engine::DataEngine,
    id: String,
    waiter_held: bool,
}

impl RestoreCancelOnDrop<'_> {
    /// Release the held cancel-waiter reference while the caller already holds
    /// `strategy_control_lock()`, without clearing `cancel_flag`. The caller is
    /// responsible for updating `(epoch, cancel_flag)` via `bump_epoch_and_*`.
    fn release_waiter_locked(&mut self) {
        if self.waiter_held {
            self.waiter_held = false;
            crate::strategy::runtime::release_strategy_cancel_waiter(&self.id, false);
        }
    }
}

impl Drop for RestoreCancelOnDrop<'_> {
    fn drop(&mut self) {
        if self.waiter_held {
            self.waiter_held = false;
            let _ctl = crate::strategy::runtime::strategy_control_lock();
            let allow_clear = is_strategy_enabled_in_db(self.db, &self.id);
            crate::strategy::runtime::release_strategy_cancel_waiter(&self.id, allow_clear);
        }
    }
}

fn is_strategy_enabled_in_db(db: &crate::data_engine::DataEngine, id: &str) -> bool {
    crate::strategy::load_strategies(db)
        .ok()
        .and_then(|list| list.into_iter().find(|s| s.id == id))
        .map(|s| s.enabled)
        .unwrap_or(false)
}

fn is_strategy_absent_in_db(db: &crate::data_engine::DataEngine, id: &str) -> bool {
    match crate::strategy::load_strategies(db) {
        Ok(list) => !list.iter().any(|s| s.id == id),
        Err(e) => {
            tracing::warn!(
                "[delete_strategy] failed to verify strategy {id} absence in DB: {e}; skipping control/cancel cleanup"
            );
            false
        }
    }
}

pub(crate) async fn is_strategy_still_disabled_async(
    db: &Arc<crate::data_engine::DataEngine>,
    id: &str,
    expected_epoch: u64,
) -> bool {
    let db = Arc::clone(db);
    let id = id.to_string();
    tokio::task::spawn_blocking(move || is_strategy_still_disabled(&db, &id, expected_epoch))
        .await
        .unwrap_or(false)
}

pub(crate) fn is_strategy_still_disabled(
    db: &crate::data_engine::DataEngine,
    id: &str,
    expected_epoch: u64,
) -> bool {
    crate::strategy::runtime::strategy_control_epoch(id) == expected_epoch
        && match crate::strategy::load_strategies(db) {
            Ok(list) => list
                .into_iter()
                .find(|s| s.id == id)
                .map(|s| !s.enabled)
                .unwrap_or(true),
            Err(_) => false,
        }
}

async fn save_strategy_with_round_lock<F>(
    db: &crate::data_engine::DataEngine,
    exec: &crate::execution::ExecDeps,
    edit_id: Option<&str>,
    action_label: &str,
    lock_timeout: std::time::Duration,
    save_fn: F,
) -> Result<
    (
        SaveStrategyResult,
        Option<crate::strategy::StrategyInstance>,
        Option<tokio::sync::OwnedMutexGuard<()>>,
    ),
    String,
>
where
    F: FnOnce() -> Result<SaveStrategyResult, String>,
{
    let mut cancel_restore: Option<RestoreCancelOnDrop<'_>> = None;
    let round_guard = if let Some(id) = edit_id {
        let _ = crate::strategy::runtime::signal_strategy_cancel_with_epoch(id);
        cancel_restore = Some(RestoreCancelOnDrop {
            db,
            id: id.to_string(),
            waiter_held: true,
        });
        let guard = crate::strategy::runtime::acquire_strategy_round_lock(
            id,
            &exec.bus,
            action_label,
            lock_timeout,
        )
        .await
        .ok_or_else(|| "策略正在执行当前轮次，请稍后重试保存".to_string())?;
        Some(guard)
    } else {
        None
    };
    let prev = edit_id.and_then(|id| {
        crate::strategy::load_strategies(db)
            .ok()
            .and_then(|list| list.into_iter().find(|s| s.id == id))
    });
    let res = {
        let _ctl = crate::strategy::runtime::strategy_control_lock();
        let res = save_fn()?;
        if let Some(ref mut g) = cancel_restore {
            g.release_waiter_locked();
        }
        if res.instance.enabled {
            crate::strategy::runtime::bump_epoch_and_clear_cancel(&res.instance.id);
        } else {
            crate::strategy::runtime::bump_epoch_and_signal_cancel(&res.instance.id);
        }
        crate::strategy::runtime::invalidate_strategy_cache(db);
        res
    };
    Ok((res, prev, round_guard))
}

async fn cancel_and_release_if_needed(
    exec: &crate::execution::ExecDeps,
    inst_id: &str,
    changed: bool,
    disabling: bool,
) {
    if changed || disabling {
        let origin = format!("strategy:{inst_id}");
        let _ = cancel_open_orders_for_origin(exec, Some(&origin)).await;
        exec.streams.release_all_for(
            &origin,
            if changed {
                "策略配置变更"
            } else {
                "策略已停用"
            },
        );
    }
}

struct SaveStrategyDeps<'a> {
    db: &'a crate::data_engine::DataEngine,
    exec: &'a crate::execution::ExecDeps,
    open_rounds: &'a std::sync::Arc<
        std::sync::Mutex<std::collections::HashMap<String, crate::strategy::runtime::OpenRound>>,
    >,
    dust_exempt: &'a std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, (String, f64)>>>,
    dust_bump_tried: &'a crate::strategy::runtime::DustBumpTriedMap,
    auto_pools: &'a std::sync::Arc<std::sync::Mutex<std::collections::HashMap<String, Vec<String>>>>,
    pair_leases: &'a crate::strategy::arbiter::PairLeaseManager,
}

#[inline]
fn trim_edit_id(id: Option<&str>) -> Option<String> {
    id.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string)
}

async fn save_strategy_inner(
    deps: SaveStrategyDeps<'_>,
    input: SaveStrategyInput,
    lock_timeout: std::time::Duration,
) -> Result<SaveStrategyResult, String> {
    let SaveStrategyDeps {
        db,
        exec,
        open_rounds,
        dust_exempt,
        dust_bump_tried,
        auto_pools,
        pair_leases,
    } = deps;

    let edit_id = trim_edit_id(input.id.as_deref());
    let (res, prev, _round_guard) = save_strategy_with_round_lock(
        db,
        exec,
        edit_id.as_deref(),
        "更新策略",
        lock_timeout,
        || crate::strategy::save_strategy(db, &exec.sync, input),
    )
    .await?;
    let is_update = prev.is_some();
    if let Some(old) = prev {
        let changed = old.mode != res.instance.mode
            || old.leg_a.account_id != res.instance.leg_a.account_id
            || old.leg_b.account_id != res.instance.leg_b.account_id
            || old.leg_a.symbol != res.instance.leg_a.symbol
            || old.leg_b.symbol != res.instance.leg_b.symbol;
        let disabling = old.enabled && !res.instance.enabled;
        cancel_and_release_if_needed(exec, &res.instance.id, changed, disabling).await;
        let legs_or_dry_changed = old.leg_a.account_id != res.instance.leg_a.account_id
            || old.leg_b.account_id != res.instance.leg_b.account_id
            || (!old.record_only && res.instance.record_only);
        if legs_or_dry_changed {
            crate::strategy::common::try_release_strategy_lease_if_flat(
                db,
                exec,
                pair_leases,
                Some(&old),
                &res.instance.id,
            );
        }
        if changed {
            crate::core::util::lock_recover(dust_exempt).remove(&res.instance.id);
            crate::core::util::lock_recover(dust_bump_tried)
                .retain(|(id, _, _), _| id != &res.instance.id);
            crate::strategy::round_tracker::mutate_and_persist_open_rounds(
                db,
                open_rounds,
                |rounds| rounds.remove(&res.instance.id),
            );
        }
    }
    crate::core::util::lock_recover(auto_pools).remove(&res.instance.id);
    drop(_round_guard);
    let msg = if is_update {
        format!("[策略更新] {}", res.instance.display_tag())
    } else {
        format!(
            "[策略新建] {}（{}，{}）",
            res.instance.display_tag(),
            if res.instance.mode == "auto" { "自动" } else { "手动" },
            if res.instance.enabled { "已启用" } else { "未启用" }
        )
    };
    exec.bus.log("info", "策略", msg);
    Ok(res)
}

/// Create or replace one instance. Returns the stored instance plus
/// the midline warning when it applies (a warning, not an error —
/// the save succeeds).
#[tauri::command]
pub async fn save_strategy(
    state: State<'_, Arc<AppState>>,
    input: SaveStrategyInput,
) -> Result<SaveStrategyResult, String> {
    let exec = super::exec_deps(&state);
    save_strategy_inner(
        SaveStrategyDeps {
            db: &state.db,
            exec: &exec,
            open_rounds: &state.open_rounds,
            dust_exempt: &state.dust_exempt,
            dust_bump_tried: &state.dust_bump_tried,
            auto_pools: &state.auto_pools,
            pair_leases: &state.pair_leases,
        },
        input,
        std::time::Duration::from_secs(3),
    )
    .await
}

fn set_strategy_enabled_atomic(
    db: &crate::data_engine::DataEngine,
    id: &str,
    enabled: bool,
) -> Result<(StrategyInstance, u64), String> {
    let _ctl = crate::strategy::runtime::strategy_control_lock();
    if !enabled {
        let _pre_epoch = crate::strategy::runtime::signal_strategy_cancel_with_epoch(id);
        let inst = match crate::strategy::set_strategy_enabled(db, id, false) {
            Ok(inst) => inst,
            Err(e) => {
                let allow_clear = is_strategy_enabled_in_db(db, id);
                crate::strategy::runtime::release_strategy_cancel_waiter(id, allow_clear);
                return Err(e);
            }
        };
        crate::strategy::runtime::release_strategy_cancel_waiter(id, false);
        let control_epoch = crate::strategy::runtime::bump_epoch_and_signal_cancel(id);
        crate::strategy::runtime::invalidate_strategy_cache(db);
        Ok((inst, control_epoch))
    } else {
        let inst = crate::strategy::set_strategy_enabled(db, id, true)?;
        let control_epoch = crate::strategy::runtime::bump_epoch_and_clear_cancel(id);
        crate::strategy::runtime::invalidate_strategy_cache(db);
        Ok((inst, control_epoch))
    }
}

/// Flip one instance's enabled flag. The runtime supervisor picks up
/// the change immediately on its next wake cycle. Disabling an instance
/// with a residual position warns once without auto-closing.
#[tauri::command]
pub async fn set_strategy_enabled(
    state: State<'_, Arc<AppState>>,
    id: String,
    enabled: bool,
) -> Result<StrategyInstance, String> {
    let db_toggle = state.db.clone();
    let id_toggle = id.clone();
    let (inst, control_epoch) = tokio::task::spawn_blocking(move || {
        set_strategy_enabled_atomic(&db_toggle, &id_toggle, enabled)
    })
    .await
    .map_err(|e| format!("后台任务执行失败：{e}"))??;
    if !enabled {
        let guard = crate::strategy::runtime::acquire_strategy_round_lock_with_barrier(
            &id,
            &state.bus,
            "停用策略",
            std::time::Duration::from_secs(3),
            Some(&state.runner_shutdown),
        )
        .await
        .into_guard();
        if !is_strategy_still_disabled_async(&state.db, &id, control_epoch).await {
            drop(guard);
            return Ok(inst);
        }
        let canceled = if guard.is_some() {
            cancel_strategy_open_orders(state.inner(), Some(&format!("strategy:{id}"))).await
        } else {
            0
        };
        if let Some(w) = crate::strategy::residual_position_warn_with_db(
            &state.db,
            &state.sync,
            &state.catalog,
            &inst,
        ) {
            state.bus.log("warn", "策略", w);
        }
        let timed_out = guard.is_none();
        if guard.is_some() {
            if !is_strategy_still_disabled_async(&state.db, &id, control_epoch).await {
                drop(guard);
                return Ok(inst);
            }
            state.streams.release_all_for(&format!("strategy:{id}"), "策略已停用");
            let fallback = inst.active_symbol.as_deref().unwrap_or("");
            let (sym_a, sym_b, step_a, step_b) =
                crate::strategy::resolve_flat_check_symbols_and_steps(
                    &state.db,
                    &state.catalog,
                    &inst,
                    fallback,
                );
            let live_a = state.sync.get_live(&inst.leg_a.account_id);
            let live_b = state.sync.get_live(&inst.leg_b.account_id);
            let origin = format!("strategy:{id}");
            let has_inflight = state.orders.has_active_for_origin(&origin);
            if let Some(proof) = crate::strategy::arbiter::verify_confirmed_flat(
                crate::strategy::arbiter::FlatCheckInput {
                    acc_a: &inst.leg_a.account_id,
                    acc_b: &inst.leg_b.account_id,
                    strategy_id: &id,
                    sym_a: &sym_a,
                    sym_b: &sym_b,
                    live_a: live_a.as_ref(),
                    live_b: live_b.as_ref(),
                    step_a,
                    step_b,
                    has_inflight_order: has_inflight,
                    has_unresolved_for_origin: state.orders.has_any_unresolved_for_origin(&origin),
                },
            ) {
                state.pair_leases.release_if_confirmed_flat(proof);
            }
        }
        drop(guard);
        if timed_out {
            tracing::warn!(
                "[set_strategy_enabled] round lock timed out for {id}; scheduling background cancel and stream release"
            );
            let bg_state = Arc::clone(state.inner());
            let bg_inst = inst.clone();
            let bg_id = id.clone();
            let bg_handle = tauri::async_runtime::spawn(async move {
                let Some(bg_guard) = crate::strategy::runtime::acquire_strategy_round_lock_with_barrier(
                    &bg_id,
                    &bg_state.bus,
                    "停用策略后台收尾",
                    std::time::Duration::from_secs(30),
                    Some(&bg_state.runner_shutdown),
                )
                .await
                .into_guard()
                else {
                    tracing::warn!(
                        "[set_strategy_enabled] background cleanup skipped for {bg_id}: round lock timed out or shutting down"
                    );
                    return;
                };
                if !is_strategy_still_disabled_async(&bg_state.db, &bg_id, control_epoch).await {
                    drop(bg_guard);
                    return;
                }
                let origin = format!("strategy:{bg_id}");
                let bg_canceled = cancel_strategy_open_orders(&bg_state, Some(&origin)).await;
                bg_state
                    .streams
                    .release_all_for(&origin, "策略已停用（后台收尾）");
                let fallback = bg_inst.active_symbol.as_deref().unwrap_or("");
                let (sym_a, sym_b, step_a, step_b) =
                    crate::strategy::resolve_flat_check_symbols_and_steps(
                        &bg_state.db,
                        &bg_state.catalog,
                        &bg_inst,
                        fallback,
                    );
                let live_a = bg_state.sync.get_live(&bg_inst.leg_a.account_id);
                let live_b = bg_state.sync.get_live(&bg_inst.leg_b.account_id);
                let has_inflight = bg_state.orders.has_active_for_origin(&origin);
                if let Some(proof) = crate::strategy::arbiter::verify_confirmed_flat(
                    crate::strategy::arbiter::FlatCheckInput {
                        acc_a: &bg_inst.leg_a.account_id,
                        acc_b: &bg_inst.leg_b.account_id,
                        strategy_id: &bg_id,
                        sym_a: &sym_a,
                        sym_b: &sym_b,
                        live_a: live_a.as_ref(),
                        live_b: live_b.as_ref(),
                        step_a,
                        step_b,
                        has_inflight_order: has_inflight,
                        has_unresolved_for_origin: bg_state
                            .orders
                            .has_any_unresolved_for_origin(&origin),
                    },
                ) {
                    bg_state.pair_leases.release_if_confirmed_flat(proof);
                }
                drop(bg_guard);
                bg_state.bus.log(
                    "info",
                    "策略",
                    format!(
                        "[策略停用] {} 后台收尾完成（补撤 {} 笔委托并释放行情流）",
                        bg_inst.display_tag(),
                        bg_canceled
                    ),
                );
            });
            {
                let mut tasks = crate::core::util::lock_recover(&state.background_tasks);
                if state.runner_shutdown.is_stopping() {
                    bg_handle.abort();
                } else {
                    tasks.retain(|h| !h.inner().is_finished());
                    tasks.push(bg_handle);
                }
            }
            state.bus.log(
                "warn",
                "策略",
                format!(
                    "[策略停用] {} 已停用并发送取消信号；当前轮次 3 秒内未结束，已转入后台自动补撤委托并释放行情流",
                    inst.display_tag()
                ),
            );
        } else {
            state.bus.log(
                "info",
                "策略",
                format!("[策略停用] {}（撤销在途委托 {canceled} 笔）", inst.display_tag()),
            );
        }
    } else {
        state.bus.log("info", "策略", format!("[策略启用] {}", inst.display_tag()));
    }
    Ok(inst)
}

struct DeleteGuardRollback {
    db: Arc<crate::data_engine::DataEngine>,
    id: String,
    was_enabled: bool,
    expected_epoch: u64,
    armed: bool,
}
impl Drop for DeleteGuardRollback {
    fn drop(&mut self) {
        if self.armed && self.was_enabled {
            let _ctl = crate::strategy::runtime::strategy_control_lock();
            if crate::strategy::runtime::strategy_control_epoch(&self.id) == self.expected_epoch {
                match crate::strategy::set_strategy_enabled(&self.db, &self.id, true) {
                    Ok(_) => {
                        crate::strategy::runtime::bump_epoch_and_clear_cancel(&self.id);
                        crate::strategy::runtime::invalidate_strategy_cache(&self.db);
                    }
                    Err(e) => {
                        tracing::warn!(
                            "[DeleteGuardRollback] failed to restore enabled=true for {}: {e}; keeping cancel=true",
                            self.id
                        );
                    }
                }
            }
        }
    }
}

async fn acquire_delete_round_guard_armed(
    db: &Arc<crate::data_engine::DataEngine>,
    bus: &crate::bus::EventBus,
    id: &str,
    timeout: std::time::Duration,
) -> Result<(Option<tokio::sync::OwnedMutexGuard<()>>, Option<DeleteGuardRollback>), String> {
    // Atomically read `was_enabled`, disable in SQLite if enabled, bump/signal
    // cancel, and invalidate cache under `strategy_control_lock()` on a blocking
    // thread (never blocking Tokio worker threads or held across `.await`).
    let db_c = Arc::clone(db);
    let id_c = id.to_string();
    let rollback_opt = tokio::task::spawn_blocking(move || -> Result<Option<DeleteGuardRollback>, String> {
        let _ctl = crate::strategy::runtime::strategy_control_lock();
        let list = crate::strategy::load_strategies(&db_c)?;
        let Some(existing) = list.into_iter().find(|s| s.id == id_c) else {
            return Ok(None);
        };
        let was_enabled = existing.enabled;
        let expected_epoch = if was_enabled {
            crate::strategy::set_strategy_enabled(&db_c, &id_c, false)?;
            let epoch = crate::strategy::runtime::bump_epoch_and_signal_cancel(&id_c);
            crate::strategy::runtime::invalidate_strategy_cache(&db_c);
            epoch
        } else {
            crate::strategy::runtime::signal_strategy_cancel(&id_c);
            crate::strategy::runtime::strategy_control_epoch(&id_c)
        };
        Ok(Some(DeleteGuardRollback {
            db: db_c,
            id: id_c,
            was_enabled,
            expected_epoch,
            armed: was_enabled,
        }))
    })
    .await
    .map_err(|e| format!("删除策略准备任务失败：{e}"))??;
    let Some(rollback) = rollback_opt else {
        return Ok((None, None));
    };
    let guard = crate::strategy::runtime::acquire_strategy_round_lock(
        id,
        bus,
        "删除策略",
        timeout,
    )
    .await
    .ok_or_else(|| "策略正在执行当前轮次，请稍后重试删除".to_string())?;
    Ok((Some(guard), Some(rollback)))
}

/// Delete one instance. Signals cancel first, waits for any in-flight round lock,
/// cancels this strategy's non-TPSL open orders, and then removes the DB row so
/// deleting a running strategy never leaves orphaned resting orders or a
/// half-persisted `enabled = false` state on timeout.
#[tauri::command]
pub async fn delete_strategy(
    state: State<'_, Arc<AppState>>,
    id: String,
) -> Result<StrategyInstance, String> {
    let (mut guards, mut rollbacks) =
        lock_children_armed(state.inner(), std::slice::from_ref(&id)).await?;
    let guard = guards.pop().and_then(|(_, g)| g);
    let canceled = if guard.is_some() {
        cancel_strategy_open_orders(state.inner(), Some(&format!("strategy:{id}"))).await
    } else {
        0
    };
    let st_del = Arc::clone(state.inner());
    let id_del = id.clone();
    let res = tokio::task::spawn_blocking(move || {
        crate::strategy::delete_strategy_with_canceled(
            &st_del.db,
            &st_del.streams,
            &id_del,
            canceled,
        )
    })
    .await
    .map_err(|e| format!("后台任务执行失败：{e}"))??;
    for rb in &mut rollbacks {
        rb.armed = false;
    }
    drop(rollbacks);
    cleanup_deleted_strategy_state(state.inner(), &id, guard);
    Ok(res)
}

/// Shared post-delete cleanup for both `delete_strategy` and `delete_strategy_pair`:
/// evicts rotation_state, open_rounds, dust maps, stats, auto_pools, pair_leases,
/// and per-strategy control/round-lock entries so deleted strategies leave zero leaks.
fn cleanup_deleted_strategy_state(
    state: &Arc<AppState>,
    id: &str,
    round_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
) {
    {
        let _ctl = crate::strategy::runtime::strategy_control_lock();
        if is_strategy_absent_in_db(&state.db, id) {
            crate::strategy::runtime::clear_strategy_cancel(id);
        }
    }
    if let Err(e) = crate::strategy::rotation::store::delete_rotation_state(&state.db, id) {
        tracing::warn!("[delete_strategy] delete_rotation_state failed for {id}: {e}");
        state
            .bus
            .log("warn", "策略", format!("[删除策略] 清理轮换状态失败：{e}"));
    }
    state.rotation_cache.evict(id);
    let exec = super::exec_deps(state);
    crate::strategy::common::try_release_strategy_lease_if_flat(
        &state.db,
        &exec,
        &state.pair_leases,
        None,
        id,
    );
    crate::core::util::lock_recover(&state.strategy_stats).remove(id);
    crate::strategy::round_tracker::mutate_and_persist_open_rounds(
        &state.db,
        &state.open_rounds,
        |rounds| rounds.remove(id),
    );
    crate::core::util::lock_recover(&state.dust_exempt).remove(id);
    crate::core::util::lock_recover(&state.dust_bump_tried).retain(|(sid, _, _), _| sid != id);
    crate::core::util::lock_recover(&state.auto_pools).remove(id);
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    drop(round_guard);
    let round_lock_removed = {
        let _ctl = crate::strategy::runtime::strategy_control_lock();
        if is_strategy_absent_in_db(&state.db, id) {
            let removed = crate::strategy::runtime::remove_strategy_round_lock_only(id);
            if removed {
                crate::strategy::runtime::clear_strategy_control_and_cancel(id);
            } else {
                crate::strategy::runtime::clear_strategy_control_epoch(id);
            }
            removed
        } else {
            true
        }
    };
    if !round_lock_removed && !state.runner_shutdown.is_stopping() {
        let cleanup_id = id.to_string();
        let cleanup_db = state.db.clone();
        let cleanup_shutdown = state.runner_shutdown.clone();
        tokio::spawn(async move {
            let Some(_inflight) = cleanup_shutdown.enter() else {
                return;
            };
            let mut cleaned = false;
            for attempt in 1..=3 {
                if cleanup_shutdown.is_stopping() {
                    return;
                }
                let lock = crate::strategy::runtime::strategy_round_lock(&cleanup_id);
                let acquired = tokio::select! {
                    biased;
                    _ = cleanup_shutdown.wait_stopping() => return,
                    res = tokio::time::timeout(
                        std::time::Duration::from_secs(30),
                        lock.lock_owned(),
                    ) => res,
                };
                if let Ok(guard) = acquired {
                    drop(guard);
                    let db_c = cleanup_db.clone();
                    let id_c = cleanup_id.clone();
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ctl = crate::strategy::runtime::strategy_control_lock();
                        if is_strategy_absent_in_db(&db_c, &id_c) {
                            let _ = crate::strategy::runtime::remove_strategy_round_lock(&id_c);
                        }
                    })
                    .await;
                    cleaned = true;
                    break;
                }
                tracing::warn!(
                    strategy_id = %cleanup_id,
                    attempt,
                    "post-delete round-lock cleanup timed out waiting for in-flight guard"
                );
            }
            if !cleaned {
                tracing::warn!(
                    strategy_id = %cleanup_id,
                    "post-delete round-lock cleanup exhausted retries; lock entry remains until next sweep"
                );
            }
        });
    }
}

/// Recent completed strategy trade rounds (`strategy_records` table).
#[tauri::command]
pub async fn list_strategy_records(
    state: State<'_, Arc<AppState>>,
    limit: Option<usize>,
) -> Result<Vec<crate::data_engine::StrategyRecord>, String> {
    state
        .db
        .list_strategy_records_async(limit.unwrap_or(200).min(2_000))
        .await
}

/// Manually flatten both legs of a strategy instance via the escalating
/// IOC rescue ladder (`reduce_only = true`), clearing any auto-mode lock
/// and saving a `StrategyRecord` with `close_reason = "manual_strategy_close"`.
#[tauri::command]
pub async fn close_strategy_positions(
    state: State<'_, Arc<AppState>>,
    strategy_id: String,
) -> Result<String, String> {
    let deps = super::exec_deps(&state);
    let state_for_cleanup = Arc::clone(state.inner());
    let strategy_id_for_cleanup = strategy_id.clone();
    crate::strategy::runtime::close_strategy_positions_with_context(
        &deps,
        &state.db,
        &strategy_id,
        Some(&state.open_rounds),
        Some(&state.rotation_cache),
        Some(Box::new(move || {
            crate::core::util::lock_recover(&state_for_cleanup.dust_exempt)
                .remove(&strategy_id_for_cleanup);
            crate::core::util::lock_recover(&state_for_cleanup.dust_bump_tried)
                .retain(|(sid, _, _), _| sid != &strategy_id_for_cleanup);
            let exec = super::exec_deps(&state_for_cleanup);
            crate::strategy::common::try_release_strategy_lease_if_flat(
                &state_for_cleanup.db,
                &exec,
                &state_for_cleanup.pair_leases,
                None,
                &strategy_id_for_cleanup,
            );
            if let Some(st) = crate::core::util::lock_recover(&state_for_cleanup.strategy_stats)
                .get_mut(&strategy_id_for_cleanup)
            {
                st.rotation_live = None;
                st.spread_live = None;
            }
        })),
        Some(&state.pair_leases),
    )
    .await
}

/// Auto-mode 24h pool calibration ranking: evaluates all common symbols in the
/// strategy's recording pool, ranks by 50% space + 50% bidirectional frequency
/// within-pool percentiles, and matches top-down against `auto_min_upper_bps`
/// and `auto_min_lower_bps`.
fn compute_spread_fees_bps(
    inst: &StrategyInstance,
    accounts: &[crate::store::accounts::AccountRow],
) -> f64 {
    let acc_a = accounts.iter().find(|a| a.id == inst.leg_a.account_id);
    let acc_b = accounts.iter().find(|a| a.id == inst.leg_b.account_id);
    acc_a
        .map(|a| a.taker_fee_pct * 100.0)
        .unwrap_or_else(|| inst.params.effective_fee_a())
        + acc_b
            .map(|b| b.taker_fee_pct * 100.0)
            .unwrap_or_else(|| inst.params.effective_fee_b())
}

fn build_spread_auto_analysis(
    state: &AppState,
    inst: &StrategyInstance,
    ranked: &[crate::market::catalog::CommonSymbolRank],
    fees_bps: f64,
) -> Result<crate::strategy::spread::premium::AutoPoolAnalysis, String> {
    let cap = inst.params.effective_auto_pool_size();
    let runtime_bases: Option<Vec<String>> = crate::core::util::lock_recover(&state.auto_pools)
        .get(&inst.id)
        .cloned()
        .filter(|v| !v.is_empty());
    let to_pair = |c: &crate::market::catalog::CommonSymbolRank| {
        let pk = format!(
            "{}|{}|{}|{}",
            inst.leg_a.exchange_id, c.symbol_a, inst.leg_b.exchange_id, c.symbol_b
        );
        (c.base_symbol.clone(), pk)
    };
    let pool: Vec<(String, String)> = if let Some(bases) = runtime_bases {
        let by_base: std::collections::HashMap<&str, &crate::market::catalog::CommonSymbolRank> =
            ranked.iter().map(|c| (c.base_symbol.as_str(), c)).collect();
        let matched: Vec<(String, String)> = bases
            .iter()
            .filter_map(|b| by_base.get(b.as_str()).copied())
            .map(to_pair)
            .collect();
        if matched.is_empty() {
            ranked.iter().take(cap).map(to_pair).collect()
        } else {
            matched
        }
    } else {
        ranked.iter().take(cap).map(to_pair).collect()
    };
    crate::strategy::spread::premium::analyze_auto_pool(
        &state.db,
        &pool,
        24,
        fees_bps,
        inst.params.effective_auto_min_upper_bps(),
        inst.params.effective_auto_min_lower_bps(),
    )
}

fn origin_matches(order_origin: &str, filter: Option<&str>) -> bool {
    if order_origin.starts_with("protect:") {
        return false;
    }
    match filter {
        None => order_origin.starts_with("strategy:"),
        Some(orig) => {
            let id = orig
                .strip_prefix("strategy:")
                .unwrap_or(orig);
            let strat_prefix = format!("strategy:{id}");
            crate::store::orders::origin_matches_prefix(order_origin, &strat_prefix)
        }
    }
}

pub(crate) fn count_open_orders_for_origin(
    deps: &crate::execution::ExecDeps,
    exact_origin: Option<&str>,
) -> usize {
    deps.orders
        .list_open()
        .into_iter()
        .filter(|o| o.tpsl.is_none() && origin_matches(&o.origin, exact_origin))
        .count()
}

pub(crate) async fn cancel_open_orders_for_origin(
    deps: &crate::execution::ExecDeps,
    exact_origin: Option<&str>,
) -> usize {
    let cancel_futs: Vec<_> = deps
        .orders
        .list_open()
        .into_iter()
        .filter(|o| o.tpsl.is_none() && origin_matches(&o.origin, exact_origin))
        .map(|o| {
            let deps = deps.clone();
            async move {
                let cancel_ref = if o.order_id.is_empty() {
                    o.client_order_id.as_str()
                } else {
                    o.order_id.as_str()
                };
                match crate::execution::cancel_order(&deps, &o.account_id, cancel_ref, &o.symbol)
                    .await
                {
                    Ok(info)
                        if info.error.is_none()
                            && matches!(
                                info.status,
                                crate::core::types::OrderStatus::Canceled
                                    | crate::core::types::OrderStatus::Filled
                                    | crate::core::types::OrderStatus::Expired
                            ) =>
                    {
                        true
                    }
                    Ok(info) => {
                        tracing::warn!(
                            order_id = %cancel_ref,
                            symbol = %o.symbol,
                            status = ?info.status,
                            error = ?info.error,
                            "[cancel_open_orders_for_origin] cancel order not confirmed"
                        );
                        false
                    }
                    Err(e) => {
                        tracing::warn!(
                            order_id = %cancel_ref,
                            symbol = %o.symbol,
                            error = %e,
                            "[cancel_open_orders_for_origin] cancel order failed"
                        );
                        false
                    }
                }
            }
        })
        .collect();
    futures_util::future::join_all(cancel_futs)
        .await
        .into_iter()
        .filter(|ok| *ok)
        .count()
}

pub(crate) async fn cancel_strategy_open_orders(
    state: &Arc<AppState>,
    exact_origin: Option<&str>,
) -> usize {
    let deps = super::exec_deps(state);
    cancel_open_orders_for_origin(&deps, exact_origin).await
}

async fn save_rotation_strategy_inner(
    db: &crate::data_engine::DataEngine,
    exec: &crate::execution::ExecDeps,
    rotation_cache: &crate::strategy::rotation::exec::RotationRuntimeCache,
    pair_leases: &crate::strategy::arbiter::PairLeaseManager,
    input: crate::strategy::rotation::SaveRotationStrategyInput,
    lock_timeout: std::time::Duration,
) -> Result<crate::strategy::SaveStrategyResult, String> {
    let edit_id = trim_edit_id(input.id.as_deref());
    // Hold the per-strategy round lock across config save, order cancellation,
    // stream release, rotation state deletion, and cache eviction so no
    // in-flight tick can resurrect pre-edit RotationState or starve on torn-down streams.
    let (saved, prev, _round_guard) = save_strategy_with_round_lock(
        db,
        exec,
        edit_id.as_deref(),
        "更新轮换策略",
        lock_timeout,
        || crate::strategy::save_rotation_strategy(db, &exec.sync, input),
    )
    .await?;
    let was_existing = prev.is_some();
    let inst = &saved.instance;
    if let Some(old) = prev {
        let accounts_or_exchanges_changed = old.leg_a.account_id != inst.leg_a.account_id
            || old.leg_b.account_id != inst.leg_b.account_id
            || old.leg_a.exchange_id != inst.leg_a.exchange_id
            || old.leg_b.exchange_id != inst.leg_b.exchange_id;
        let disabling = old.enabled && !inst.enabled;
        // Cancel ONLY this strategy's non-TPSL `strategy:{id}` orders so exchange-side
        // `protect:*` TP/SL orders stay intact while positions remain open.
        cancel_and_release_if_needed(exec, &inst.id, accounts_or_exchanges_changed, disabling)
            .await;
        if accounts_or_exchanges_changed || (!old.record_only && inst.record_only) {
            crate::strategy::common::try_release_strategy_lease_if_flat(
                db,
                exec,
                pair_leases,
                Some(&old),
                &inst.id,
            );
        }
        if accounts_or_exchanges_changed {
            if let Err(e) =
                crate::strategy::rotation::store::delete_rotation_state(db, &inst.id)
            {
                tracing::warn!(
                    "[save_rotation_strategy] delete_rotation_state failed for {}: {e}",
                    inst.id
                );
                exec.bus
                    .log("warn", "策略", format!("[策略更新] 清理旧轮换状态失败：{e}"));
            }
        }
        rotation_cache.evict(&inst.id);
    }
    drop(_round_guard);
    let action = if was_existing { "更新" } else { "创建" };
    exec.bus.log(
        "info",
        "策略",
        format!(
            "{}已{}费率对冲轮换策略（{}，{}）",
            inst.display_tag(),
            action,
            if inst.enabled { "已启用" } else { "已停用" },
            if inst.record_only { "仅记录" } else { "实盘" }
        ),
    );
    Ok(saved)
}

#[tauri::command]
pub async fn save_rotation_strategy(
    state: State<'_, Arc<AppState>>,
    input: crate::strategy::rotation::SaveRotationStrategyInput,
) -> Result<crate::strategy::SaveStrategyResult, String> {
    let exec = super::exec_deps(&state);
    save_rotation_strategy_inner(
        &state.db,
        &exec,
        &state.rotation_cache,
        &state.pair_leases,
        input,
        std::time::Duration::from_secs(3),
    )
    .await
}



/// Build an authoritative live `HoldingSnapshot` for a strategy that currently
/// owns the pair's position lease (or holds a live position on the pair).
fn build_live_holding_snapshot(
    state: &AppState,
    inst: &StrategyInstance,
    lease: Option<&crate::strategy::arbiter::PositionLease>,
) -> Option<crate::strategy::arbiter::HoldingSnapshot> {
    let owned_lease = lease.filter(|l| l.owner_strategy_id == inst.id);
    let sym_base = owned_lease
        .map(|l| l.symbol.clone())
        .or_else(|| inst.active_symbol.clone())
        .or_else(|| {
            if !inst.leg_a.symbol.is_empty() {
                Some(
                    inst.leg_a
                        .symbol
                        .split(':')
                        .next_back()
                        .unwrap_or(&inst.leg_a.symbol)
                        .to_string(),
                )
            } else {
                None
            }
        })?;
    let is_healthy_live = |l: &crate::core::types::AccountLive| {
        l.status == "connected" && !l.degraded && l.ts > 0
    };
    let live_a = state.sync.get_live(&inst.leg_a.account_id).filter(is_healthy_live);
    let live_b = state.sync.get_live(&inst.leg_b.account_id).filter(is_healthy_live);
    let target = crate::core::symbol::normalize_base_symbol(&sym_base);
    let agg_leg = |live: Option<&crate::core::types::AccountLive>| -> (bool, f64, f64, f64) {
        let Some(l) = live else {
            return (false, 0.0, 0.0, 0.0);
        };
        let mut found = false;
        let mut signed_qty = 0.0;
        let mut mark_px = 0.0;
        let mut upnl = 0.0;
        for p in &l.positions {
            if !p.qty.is_finite() || p.qty.abs() <= 0.0 {
                continue;
            }
            if crate::core::symbol::normalize_base_symbol(&p.symbol) != target {
                continue;
            }
            found = true;
            let q = if p.side.eq_ignore_ascii_case("short") {
                -p.qty.abs()
            } else {
                p.qty.abs()
            };
            signed_qty += q;
            if mark_px <= 0.0 && p.mark_price.is_finite() && p.mark_price > 0.0 {
                mark_px = p.mark_price;
            }
            if p.unrealized_pnl.is_finite() {
                upnl += p.unrealized_pnl;
            }
        }
        (found, signed_qty, mark_px, upnl)
    };
    let (has_a, qty_a, mark_a, upnl_a) = agg_leg(live_a.as_ref());
    let (has_b, qty_b, mark_b, upnl_b) = agg_leg(live_b.as_ref());
    if !has_a && !has_b && owned_lease.is_none() {
        return None;
    }
    let qty_base = qty_a.abs().max(qty_b.abs());
    let mark_px = if mark_a > 0.0 { mark_a } else { mark_b };
    let notional_per_leg_usd = if qty_base > 0.0 && mark_px > 0.0 {
        qty_base * mark_px
    } else {
        0.0
    };
    let upnl = upnl_a + upnl_b;
    // Paired two-leg margin total so `arbiter.rs` efficiency rates match the
    // `2.0 * margin_per_leg` denominator used for fresh-entry candidates.
    let margin_per_leg_usd = if inst.kind == "rotation" {
        inst.rotation_params
            .as_ref()
            .map(|rp| rp.margin_per_leg_usd)
            .unwrap_or(0.0)
    } else {
        inst.params.margin_per_leg_usd
    };
    let margin_used_usd = if margin_per_leg_usd.is_finite() && margin_per_leg_usd > 0.0 {
        2.0 * margin_per_leg_usd
    } else {
        0.0
    };
    let ex_a = crate::core::util::exchange_label(&inst.leg_a.exchange_id);
    let ex_b = crate::core::util::exchange_label(&inst.leg_b.exchange_id);
    let direction_label = if qty_a > 0.0 || qty_b < 0.0 {
        format!("多{ex_a}/空{ex_b}")
    } else if qty_a < 0.0 || qty_b > 0.0 {
        format!("空{ex_a}/多{ex_b}")
    } else {
        format!("{ex_a}↔{ex_b}")
    };
    let phase = owned_lease
        .map(|l| format!("{:?}", l.phase).to_ascii_lowercase())
        .unwrap_or_else(|| "holding".to_string());
    Some(crate::strategy::arbiter::HoldingSnapshot {
        symbol: sym_base,
        direction_label,
        qty_base,
        notional_per_leg_usd,
        margin_used_usd,
        unrealized_pnl_usd: upnl,
        held_since_ms: owned_lease.map(|l| l.acquired_at_ms),
        phase,
    })
}

/// Overlay live holding metadata onto a `RotationSignalReport` so UI command
/// endpoints reflect real held qty / notional / effective leverage.
fn overlay_rotation_holding_report(
    state: &AppState,
    inst: &StrategyInstance,
    lease: Option<&crate::strategy::arbiter::PositionLease>,
    report: &mut crate::strategy::rotation::RotationSignalReport,
) -> Option<crate::strategy::arbiter::HoldingSnapshot> {
    let holding = build_live_holding_snapshot(state, inst, lease)?;
    if holding.qty_base <= 0.0 && lease.filter(|l| l.owner_strategy_id == inst.id).is_none() {
        return None;
    }
    report.active_symbol = Some(holding.symbol.clone());
    report.active_phase = Some(holding.phase.clone());
    let per_leg_margin = 0.5 * holding.margin_used_usd;
    let eff_lev = if per_leg_margin > 0.0 && holding.notional_per_leg_usd > 0.0 {
        holding.notional_per_leg_usd / per_leg_margin
    } else {
        0.0
    };
    if let Some(row) = report
        .rows
        .iter_mut()
        .find(|r| r.symbol.eq_ignore_ascii_case(&holding.symbol))
    {
        row.is_active_holding = true;
        row.active_holding_notional_usd = Some(holding.notional_per_leg_usd);
        row.active_holding_qty = Some(holding.qty_base);
        row.active_effective_leverage = Some(eff_lev);
    }
    Some(holding)
}

/// Build the full `Vec<StrategyPairView>` with automatic backward-compatible
/// migration for legacy standalone strategies and live Position Lease metadata.
fn build_strategy_pair_views(
    state: &Arc<AppState>,
) -> Result<Vec<crate::strategy::pairs::StrategyPairView>, String> {
    let pairs = crate::strategy::pairs::load_pairs(&state.db)?;
    let views = crate::strategy::list_strategy_views(&state.db, &state.orders, &state.strategy_stats)?;
    let mut grouped: std::collections::HashMap<String, Vec<StrategyView>> =
        std::collections::HashMap::new();
    for v in views {
        let key = v.pair_id.clone().unwrap_or_else(|| {
            crate::strategy::pairs::canonical_pair_key(&v.leg_a.account_id, &v.leg_b.account_id)
        });
        grouped.entry(key).or_default().push(v);
    }
    let out = pairs
        .into_iter()
        .map(|p| {
            let mut children = grouped.remove(&p.id).unwrap_or_default();
            if let Some(by_key) = grouped.remove(&p.pair_key()) {
                for c in by_key {
                    if !children.iter().any(|existing| existing.id == c.id) {
                        children.push(c);
                    }
                }
            }
            // Sort children deterministically: spread first, rotation second, then created_at.
            children.sort_by(|a, b| {
                let ord = |k: &str| match k {
                    "spread" => 0u8,
                    "rotation" => 1u8,
                    _ => 2u8,
                };
                ord(&a.kind)
                    .cmp(&ord(&b.kind))
                    .then_with(|| a.created_at.cmp(&b.created_at))
            });
            let lease = state
                .pair_leases
                .get(&p.leg_a.account_id, &p.leg_b.account_id);
            let (lease_owner_strategy_id, lease_owner_kind, lease_symbol) = match lease {
                Some(l) => (Some(l.owner_strategy_id), Some(l.owner_kind), Some(l.symbol)),
                None => (None, None, None),
            };
            let persisted_active_symbol = children
                .iter()
                .find_map(|c| {
                    c.active_symbol
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .map(str::to_string)
                });
            crate::strategy::pairs::StrategyPairView {
                id: p.id,
                leg_a: p.leg_a,
                leg_b: p.leg_b,
                master_enabled: p.master_enabled,
                created_at: p.created_at,
                lease_owner_strategy_id,
                lease_owner_kind,
                lease_symbol,
                persisted_active_symbol,
                strategies: children,
            }
        })
        .collect();
    Ok(out)
}

/// List all AB-leg strategy pair containers with their child strategies and live lease info.
#[tauri::command]
pub async fn list_strategy_pairs(
    state: State<'_, Arc<AppState>>,
) -> Result<Vec<crate::strategy::pairs::StrategyPairView>, String> {
    let st = Arc::clone(state.inner());
    tokio::task::spawn_blocking(move || build_strategy_pair_views(&st))
        .await
        .map_err(|e| format!("后台任务执行失败：{e}"))?
}

/// Create a new AB-leg strategy pair container.
#[tauri::command]
pub async fn create_strategy_pair(
    state: State<'_, Arc<AppState>>,
    leg_a: crate::strategy::LegRef,
    leg_b: crate::strategy::LegRef,
) -> Result<crate::strategy::pairs::StrategyPair, String> {
    let st = Arc::clone(state.inner());
    tokio::task::spawn_blocking(move || {
        let pair = crate::strategy::pairs::create_pair(&st.db, &st.sync, leg_a, leg_b)?;
        st.bus.log(
            "info",
            "策略",
            format!("[新建策略组] {}", pair.display_tag()),
        );
        Ok(pair)
    })
    .await
    .map_err(|e| format!("后台任务执行失败：{e}"))?
}

/// Toggle the master breaker of one AB-leg pair container without mutating
/// child strategies' remembered enabled states or auto-flattening positions.
#[tauri::command]
pub async fn set_pair_enabled(
    state: State<'_, Arc<AppState>>,
    pair_id: String,
    enabled: bool,
) -> Result<crate::strategy::pairs::StrategyPair, String> {
    let db_pair = state.db.clone();
    let pair_id_bg = pair_id.clone();
    let pair = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let _ctl = crate::strategy::runtime::strategy_control_lock();
        let pair = crate::strategy::pairs::set_pair_enabled(&db_pair, &pair_id_bg, enabled)?;
        crate::strategy::runtime::invalidate_strategy_cache(&db_pair);
        Ok(pair)
    })
    .await
    .map_err(|e| format!("后台任务执行失败：{e}"))??;
    state.bus.log(
        "info",
        "策略",
        format!(
            "[策略组总闸] {} {}",
            pair.display_tag(),
            if enabled { "已开启" } else { "已关闭（已有持仓进入护仓/只平不开）" }
        ),
    );
    Ok(pair)
}

/// Deterministically lock and disable every strategy in `child_ids`, keeping
/// all `DeleteGuardRollback` guards armed so the caller can re-verify pair
/// membership before disarming rollbacks, deleting DB rows, or canceling orders.
async fn lock_children_armed(
    state: &Arc<AppState>,
    child_ids: &[String],
) -> Result<(Vec<(String, Option<tokio::sync::OwnedMutexGuard<()>>)>, Vec<DeleteGuardRollback>), String> {
    let mut ids = child_ids.to_vec();
    ids.sort();
    ids.dedup();
    let mut guards: Vec<(String, Option<tokio::sync::OwnedMutexGuard<()>>)> =
        Vec::with_capacity(ids.len());
    let mut rollbacks: Vec<DeleteGuardRollback> = Vec::with_capacity(ids.len());
    for cid in &ids {
        let (g, rb) = acquire_delete_round_guard_armed(
            &state.db,
            &state.bus,
            cid,
            std::time::Duration::from_secs(3),
        )
        .await?;
        guards.push((cid.clone(), g));
        if let Some(rb) = rb {
            rollbacks.push(rb);
        }
    }
    Ok((guards, rollbacks))
}

#[inline]
fn strategy_belongs_to_pair(
    s: &StrategyInstance,
    pair_id: &str,
    pair_key: Option<&str>,
) -> bool {
    s.pair_id.as_deref() == Some(pair_id)
        || pair_key.is_some_and(|pk| {
            crate::strategy::pairs::canonical_pair_key(&s.leg_a.account_id, &s.leg_b.account_id)
                == pk
        })
}

/// Delete an AB-leg pair container and all of its child strategies cleanly.
#[tauri::command]
pub async fn delete_strategy_pair(
    state: State<'_, Arc<AppState>>,
    pair_id: String,
) -> Result<crate::strategy::pairs::StrategyPair, String> {
    let all = crate::strategy::load_strategies(&state.db)?;
    let pair_opt = crate::strategy::pairs::load_pairs(&state.db)?
        .into_iter()
        .find(|p| p.id == pair_id);
    let pair_key = pair_opt.as_ref().map(|p| p.pair_key());
    let mut child_ids: Vec<String> = all
        .into_iter()
        .filter(|s| strategy_belongs_to_pair(s, &pair_id, pair_key.as_deref()))
        .map(|s| s.id)
        .collect();
    // Deterministic lock ordering across children prevents deadlock and ensures
    // zero partial deletion if any child's round lock times out.
    child_ids.sort();
    child_ids.dedup();

    let (guards, mut rollbacks) = lock_children_armed(state.inner(), &child_ids).await?;

    // Cancel non-TPSL open orders BEFORE removing DB rows so a failed DB write
    // never leaves orphaned resting orders while rollbacks remain armed.
    let mut canceled_counts: Vec<(String, usize)> = Vec::with_capacity(guards.len());
    for (cid, g) in &guards {
        let canceled = if g.is_some() {
            cancel_strategy_open_orders(state.inner(), Some(&format!("strategy:{cid}"))).await
        } else {
            0
        };
        canceled_counts.push((cid.clone(), canceled));
    }

    // Atomically re-verify under STRATEGY_CFG_LOCK -> PAIRS_CFG_LOCK inside
    // `spawn_blocking` so SQLite writes never block async Tokio workers.
    let st_del = Arc::clone(state.inner());
    let pair_id_del = pair_id.clone();
    let child_ids_del = child_ids.clone();
    let removed = tokio::task::spawn_blocking(move || -> Result<_, String> {
        let _cfg_guard = crate::strategy::strategy_cfg_lock();
        let _pairs_guard = crate::strategy::pairs::pairs_cfg_lock();
        let mut current_strategies = crate::strategy::load_strategies_unlocked(&st_del.db)?;
        let current_pairs = crate::strategy::pairs::load_pairs_unlocked(&st_del.db)?;
        let current_pair_key = current_pairs
            .iter()
            .find(|p| p.id == pair_id_del)
            .map(|p| p.pair_key());
        let locked_set: std::collections::HashSet<&str> =
            child_ids_del.iter().map(String::as_str).collect();
        let has_concurrent_new_child = current_strategies.iter().any(|s| {
            strategy_belongs_to_pair(s, &pair_id_del, current_pair_key.as_deref())
                && !locked_set.contains(s.id.as_str())
        });
        if has_concurrent_new_child {
            return Err("删除期间策略组内有新策略加入，请重试删除".to_string());
        }
        current_strategies.retain(|s| !locked_set.contains(s.id.as_str()));
        crate::strategy::pairs::delete_pair_and_strategies_atomic_unlocked(
            &st_del.db,
            &pair_id_del,
            &current_strategies,
        )
    })
    .await
    .map_err(|e| format!("后台任务执行失败：{e}"))??;
    for rb in &mut rollbacks {
        rb.armed = false;
    }
    drop(rollbacks);
    for (cid, _canceled) in &canceled_counts {
        state
            .streams
            .release_all_for(&format!("strategy:{cid}"), "策略已删除");
    }

    // Run full 6-store cleanup for every deleted child strategy.
    for (cid, g) in guards {
        cleanup_deleted_strategy_state(state.inner(), &cid, g);
    }
    crate::strategy::runtime::invalidate_strategy_cache(&state.db);
    state.bus.log(
        "info",
        "策略",
        format!("[删除策略组] {}", removed.display_tag()),
    );
    Ok(removed)
}

/// Evaluate whether live order books for a calibrated spread pair currently touch
/// either entry band (`prem_sell > mid + upper + fees` or `prem_buy > reciprocal_mid + lower + fees`).
/// Returns `None` when either book is missing or older than `STALE_MS`.
fn compute_spread_live_band_touch(
    state: &AppState,
    leg_a: (&str, &str),
    leg_b: (&str, &str),
    bands: (f64, f64, f64),
    fees_bps: f64,
) -> Option<bool> {
    let (midline, upper, lower) = bands;
    if !midline.is_finite() || !upper.is_finite() || !lower.is_finite() {
        return None;
    }
    let now = crate::core::util::now_ms();
    let ba = state.bus.get_book(leg_a.0, leg_a.1)?;
    let bb = state.bus.get_book(leg_b.0, leg_b.1)?;
    let key_a = (leg_a.0.to_string(), leg_a.1.to_string());
    let key_b = (leg_b.0.to_string(), leg_b.1.to_string());
    if !state.streams.is_entry_fresh_at(&key_a, Some(ba.ts), now)
        || !state.streams.is_entry_fresh_at(&key_b, Some(bb.ts), now)
    {
        return None;
    }
    let snap_a = crate::strategy::guard::BookSnapshot::from_order_book_with_ts(&ba, ba.ts);
    let snap_b = crate::strategy::guard::BookSnapshot::from_order_book_with_ts(&bb, bb.ts);
    let (prem_sell, prem_buy) = crate::strategy::spread::signal::premiums(&snap_a, &snap_b);
    let fees = if fees_bps.is_finite() {
        fees_bps.max(0.0)
    } else {
        0.0
    };
    let buy_mid = crate::strategy::spread::signal::reciprocal_midline_bps(midline);
    let sell_ok = prem_sell.is_some_and(|prem| prem > midline + upper.max(0.0) + fees);
    let buy_ok = prem_buy.is_some_and(|prem| prem > buy_mid + lower.max(0.0) + fees);
    Some(sell_ok || buy_ok)
}

/// Pull-Based Pair Arbiter analysis for one AB-leg pair container:
/// pulls native read-only snapshots from every child strategy in the pair,
/// adapts them into unified `ArbiterCandidate`s, ranks Tier A by physical
/// `$/h` (with diagnostic geometric-mean anchors for telemetry), and returns the unified
/// `PairSignalBundle` powering `[综合排行]` + every native strategy tab.
#[tauri::command]
pub async fn analyze_pair_signals(
    state: State<'_, Arc<AppState>>,
    pair_id: String,
) -> Result<crate::strategy::arbiter::PairSignalBundle, String> {
    let state = Arc::clone(state.inner());
    tokio::task::spawn_blocking(move || {
        let pairs = build_strategy_pair_views(&state)?;
        let pair = pairs
            .into_iter()
            .find(|p| p.id == pair_id)
            .ok_or_else(|| format!("未找到策略组：{pair_id}"))?;
        let all_insts = crate::strategy::load_strategies(&state.db)?;
        let child_insts: Vec<StrategyInstance> = all_insts
            .into_iter()
            .filter(|s| {
                s.pair_id.as_deref() == Some(pair.id.as_str())
                    || crate::strategy::pairs::canonical_pair_key(
                        &s.leg_a.account_id,
                        &s.leg_b.account_id,
                    ) == crate::strategy::pairs::canonical_pair_key(
                        &pair.leg_a.account_id,
                        &pair.leg_b.account_id,
                    )
            })
            .collect();

        let lease = state
            .pair_leases
            .get(&pair.leg_a.account_id, &pair.leg_b.account_id);
        let accounts = state.db.list_accounts().unwrap_or_default();

        let mut all_candidates = Vec::new();
        let mut spread_auto = None;
        let mut spread_manual = None;
        let mut spread_strategy_id = None;
        let mut spread_mode = None;
        let mut spread_legs_label = None;
        let mut rotation_report = None;
        let mut rotation_strategy_id = None;

        for inst in &child_insts {
            if inst.kind == "spread" {
                spread_strategy_id = Some(inst.id.clone());
                spread_mode = Some(inst.mode.clone());
                let fees_bps = compute_spread_fees_bps(inst, &accounts);
                let ranked = state.catalog.rank_common_symbols_with_max_diff(
                    &inst.leg_a.exchange_id,
                    &inst.leg_b.exchange_id,
                    &inst.kind,
                    inst.params.effective_max_price_diff_bps(),
                );
                let lev_by_base: std::collections::HashMap<String, f64> = ranked
                    .iter()
                    .map(|r| {
                        (
                            r.base_symbol.to_ascii_uppercase(),
                            r.max_leverage.unwrap_or(1) as f64,
                        )
                    })
                    .collect();

                if inst.mode == "auto" {
                    let analysis = build_spread_auto_analysis(&state, inst, &ranked, fees_bps)?;
                    let holding = build_live_holding_snapshot(&state, inst, lease.as_ref());
                    let live_band_touch = analysis
                        .entries
                        .iter()
                        .find(|e| e.is_top_hit)
                        .and_then(|top| {
                            let (mid, upper, lower) =
                                (top.midline_bps?, top.upper_bps?, top.lower_bps?);
                            let sym_base =
                                crate::core::symbol::normalize_base_symbol(&top.symbol);
                            let matched = ranked.iter().find(|r| {
                                r.base_symbol.eq_ignore_ascii_case(&top.symbol)
                                    || crate::core::symbol::normalize_base_symbol(&r.base_symbol)
                                        == sym_base
                            })?;
                            compute_spread_live_band_touch(
                                &state,
                                (&inst.leg_a.exchange_id, &matched.symbol_a),
                                (&inst.leg_b.exchange_id, &matched.symbol_b),
                                (mid, upper, lower),
                                fees_bps,
                            )
                        });
                    let cands = crate::strategy::arbiter::adapt_spread_auto_candidates_with_opts(
                        inst,
                        &analysis,
                        pair.master_enabled,
                        lease.as_ref(),
                        |sym| {
                            lev_by_base
                                .get(&sym.to_ascii_uppercase())
                                .copied()
                                .unwrap_or(1.0)
                        },
                        crate::strategy::arbiter::SpreadAdaptOpts {
                            holding: holding.as_ref(),
                            live_band_touch,
                        },
                    );
                    all_candidates.extend(cands);
                    spread_legs_label = Some(format!(
                        "{} ↔ {}",
                        crate::core::util::exchange_label(&inst.leg_a.exchange_id),
                        crate::core::util::exchange_label(&inst.leg_b.exchange_id)
                    ));
                    spread_auto = Some(analysis);
                } else if !inst.leg_a.symbol.is_empty() && !inst.leg_b.symbol.is_empty() {
                    let pair_key = format!(
                        "{}|{}|{}|{}",
                        inst.leg_a.exchange_id,
                        inst.leg_a.symbol,
                        inst.leg_b.exchange_id,
                        inst.leg_b.symbol
                    );
                    let analysis = crate::strategy::spread::premium::analyze_premium(
                        &state.db, &pair_key, 24.0, fees_bps,
                    )?;
                    let base_sym = inst
                        .leg_a
                        .symbol
                        .split(':')
                        .next_back()
                        .unwrap_or(&inst.leg_a.symbol)
                        .to_string();
                    let eff_lev = if inst.params.leverage_a >= 1.0 && inst.params.leverage_b >= 1.0
                    {
                        inst.params.leverage_a.min(inst.params.leverage_b)
                    } else {
                        lev_by_base
                            .get(&base_sym.to_ascii_uppercase())
                            .copied()
                            .unwrap_or(1.0)
                    };
                    let holding = build_live_holding_snapshot(&state, inst, lease.as_ref());
                    let live_band_touch = compute_spread_live_band_touch(
                        &state,
                        (&inst.leg_a.exchange_id, &inst.leg_a.symbol),
                        (&inst.leg_b.exchange_id, &inst.leg_b.symbol),
                        (analysis.midline, analysis.upper, analysis.lower),
                        fees_bps,
                    );
                    let cand = crate::strategy::arbiter::adapt_spread_manual_candidate_with_opts(
                        inst,
                        &base_sym,
                        &analysis,
                        pair.master_enabled,
                        lease.as_ref(),
                        eff_lev,
                        crate::strategy::arbiter::SpreadAdaptOpts {
                            holding: holding.as_ref(),
                            live_band_touch,
                        },
                    );
                    all_candidates.push(cand);
                    spread_legs_label =
                        Some(format!("{} ↔ {}", inst.leg_a.symbol, inst.leg_b.symbol));
                    spread_manual = Some(analysis);
                }
            } else if inst.kind == "rotation" {
                rotation_strategy_id = Some(inst.id.clone());
                let params = inst.rotation_params.clone().unwrap_or_default();
                let fees_a = crate::strategy::rotation::exec::account_fees_fraction(
                    &state.db,
                    &inst.leg_a.account_id,
                );
                let fees_b = crate::strategy::rotation::exec::account_fees_fraction(
                    &state.db,
                    &inst.leg_b.account_id,
                );
                let pin_sym = lease
                    .as_ref()
                    .filter(|l| l.owner_strategy_id == inst.id)
                    .map(|l| l.symbol.as_str())
                    .or(inst.active_symbol.as_deref());
                let mut report = crate::strategy::rotation::signal::analyze_rotation_signals_with_pin(
                    &crate::strategy::rotation::signal::RotationSignalCtx {
                        catalog: &state.catalog,
                        bus: &state.bus,
                        streams: Some(&state.streams),
                        exchange_a: &inst.leg_a.exchange_id,
                        exchange_b: &inst.leg_b.exchange_id,
                        params: &params,
                        fees_a,
                        fees_b,
                        now_ms: crate::core::util::now_ms(),
                        pin_symbol: pin_sym,
                    },
                );
                let holding =
                    overlay_rotation_holding_report(&state, inst, lease.as_ref(), &mut report);
                let mut cands = crate::strategy::arbiter::adapt_rotation_candidates_with_holding(
                    inst,
                    &report,
                    pair.master_enabled,
                    lease.as_ref(),
                    holding.as_ref(),
                );
                if pair.master_enabled && inst.enabled && !inst.record_only {
                    let now_overlay_ms = crate::core::util::now_ms();
                    for c in &mut cands {
                        if c.tier == "A" && c.status_label == "可开仓" {
                            if let Some(dir) = report
                                .rows
                                .iter()
                                .find(|r| r.symbol == c.symbol && r.direction_label == c.direction_label)
                                .map(|r| r.direction.as_str())
                            {
                                if let Some(live_label) = state.rotation_cache.idle_status_label(
                                    &inst.id,
                                    &c.symbol,
                                    dir,
                                    now_overlay_ms,
                                ) {
                                    c.status_label = live_label.to_string();
                                    c.actionable_now = false;
                                }
                            }
                        }
                    }
                }
                all_candidates.extend(cands);
                rotation_report = Some(report);
            }
        }

        let (anchor, rows, tier_d_rows) =
            crate::strategy::arbiter::rank_arbiter_candidates(all_candidates);

        let dispatch_status = if !pair.master_enabled {
            if pair.lease_symbol.is_some() {
                "总关 · 仅护仓".to_string()
            } else {
                "整组暂停".to_string()
            }
        } else if pair.lease_symbol.is_some() {
            "锁仓运行".to_string()
        } else if rows.iter().any(|r| r.tier == "A") {
            "空仓竞标中".to_string()
        } else {
            "空仓待命".to_string()
        };

        let arbiter = crate::strategy::arbiter::PairArbiterReport {
            pair_id: pair.id.clone(),
            exchange_a: pair.leg_a.exchange_id.clone(),
            exchange_b: pair.leg_b.exchange_id.clone(),
            master_enabled: pair.master_enabled,
            lease_owner_strategy_id: pair.lease_owner_strategy_id.clone(),
            lease_owner_kind: pair.lease_owner_kind.clone(),
            lease_symbol: pair.lease_symbol.clone(),
            dispatch_status,
            anchor,
            rows,
            tier_d_rows,
            generated_at_ms: crate::core::util::now_ms(),
        };

        Ok(crate::strategy::arbiter::PairSignalBundle {
            pair,
            arbiter,
            spread_auto,
            spread_manual,
            spread_strategy_id,
            spread_mode,
            spread_legs_label,
            rotation_report,
            rotation_strategy_id,
        })
    })
    .await
    .map_err(|e| format!("策略组信号分析任务异常：{e}"))?
}

#[cfg(test)]
mod lock_concurrency_tests {
    async fn acquire_delete_round_guard(
        db: &std::sync::Arc<crate::data_engine::DataEngine>,
        bus: &crate::bus::EventBus,
        id: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>, String> {
        let (guard, rollback) = super::acquire_delete_round_guard_armed(db, bus, id, timeout).await?;
        if let Some(mut rb) = rollback {
            rb.armed = false;
        }
        Ok(guard)
    }

    struct CancelFlagRollback<'a> {
        db: &'a crate::data_engine::DataEngine,
        id: &'a str,
        epoch: u64,
        armed: bool,
    }

    impl Drop for CancelFlagRollback<'_> {
        fn drop(&mut self) {
            if self.armed {
                let _ctl = crate::strategy::runtime::strategy_control_lock();
                if crate::strategy::runtime::strategy_control_epoch(self.id) == self.epoch
                    && super::is_strategy_enabled_in_db(self.db, self.id)
                {
                    crate::strategy::runtime::clear_strategy_cancel_if_epoch(self.id, self.epoch);
                }
            }
        }
    }

    use crate::bus::EventBus;
    use crate::strategy::runtime::{
        acquire_strategy_round_lock, remove_strategy_round_lock, strategy_round_lock,
    };
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use std::time::Duration;

    #[tokio::test]
    async fn disable_or_delete_holds_guard_and_never_interleaves_inflight_round() {
        let id = format!("test-lock-order-{}", uuid::Uuid::new_v4());
        let bus = EventBus::default();
        let inflight_done = Arc::new(AtomicBool::new(false));
        let entered_cleanup_before_done = Arc::new(AtomicBool::new(false));
        let release = Arc::new(tokio::sync::Notify::new());

        let lock = strategy_round_lock(&id);
        let round_guard = lock.lock_owned().await;

        let done_bg = Arc::clone(&inflight_done);
        let release_bg = Arc::clone(&release);
        let worker = tokio::spawn(async move {
            release_bg.notified().await;
            done_bg.store(true, Ordering::SeqCst);
            drop(round_guard);
        });

        let release_trigger = Arc::clone(&release);
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            release_trigger.notify_one();
        });

        let guard = acquire_strategy_round_lock(&id, &bus, "停用策略", Duration::from_secs(2)).await;
        assert!(guard.is_some(), "should acquire guard once in-flight round finishes");
        if !inflight_done.load(Ordering::SeqCst) {
            entered_cleanup_before_done.store(true, Ordering::SeqCst);
        }
        // While guard is held, another strong reference exists so remove_strategy_round_lock must refuse removal.
        assert!(!remove_strategy_round_lock(&id));
        drop(guard);
        worker.await.unwrap();
        assert!(!entered_cleanup_before_done.load(Ordering::SeqCst));
        // Once all guards are dropped, remove_strategy_round_lock cleanly removes the map entry.
        assert!(remove_strategy_round_lock(&id));
    }

    #[tokio::test]
    async fn acquire_round_lock_timeout_emits_warn_log_and_keeps_lock_entry_while_held() {
        let id = format!("test-lock-timeout-{}", uuid::Uuid::new_v4());
        let bus = EventBus::default();
        let lock = strategy_round_lock(&id);
        let _inflight = lock.lock_owned().await;

        let timed_out =
            acquire_strategy_round_lock(&id, &bus, "删除策略", Duration::from_millis(30)).await;
        assert!(timed_out.is_none());
        let logs = bus.snapshot_logs();
        assert!(
            logs.iter()
                .any(|l| l.level == "warn" && l.source == "策略" && l.message.contains(&id)),
            "expected timeout warn log mentioning strategy id {id}, got: {logs:?}"
        );
        // Orphan-lock protection: must NOT remove map entry while `_inflight` is still alive.
        assert!(!remove_strategy_round_lock(&id));
        drop(_inflight);
        assert!(remove_strategy_round_lock(&id));
    }

    #[tokio::test]
    async fn round_lock_with_barrier_returns_shutting_down_immediately() {
        let id = format!("test-lock-barrier-{}", uuid::Uuid::new_v4());
        let bus = EventBus::default();
        let lock = strategy_round_lock(&id);
        let _inflight = lock.lock_owned().await;
        let barrier = crate::core::types::ShutdownBarrier::new();
        let b2 = Arc::clone(&barrier);
        let start = std::time::Instant::now();
        let task = tokio::spawn(async move {
            crate::strategy::runtime::acquire_strategy_round_lock_with_barrier(
                &id,
                &bus,
                "停用策略",
                Duration::from_secs(10),
                Some(&b2),
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(15)).await;
        barrier.request_stop();
        let outcome = task.await.expect("join");
        assert!(matches!(
            outcome,
            crate::strategy::runtime::RoundLockOutcome::ShuttingDown
        ));
        assert!(start.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn delete_strategy_rejects_when_round_lock_times_out() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let lock = strategy_round_lock(&id);
        let inflight = lock.lock_owned().await;

        let err = acquire_delete_round_guard(
            &env.db,
            &env.exec.bus,
            &id,
            Duration::from_millis(20),
        )
        .await
        .expect_err("delete must fail while round lock is held");
        assert_eq!(err, "策略正在执行当前轮次，请稍后重试删除");

        // Strategy must remain intact in SQLite (not deleted), with enabled restored and cancel flag cleared on rollback.
        let remaining = crate::strategy::load_strategies(&env.db).expect("load strategies");
        let kept = remaining
            .iter()
            .find(|s| s.id == id)
            .expect("strategy must not be deleted on round-lock timeout");
        assert!(kept.enabled, "enabled must be restored after delete round-lock timeout");
        assert!(
            !crate::strategy::runtime::get_or_create_cancel_flag(&id).load(std::sync::atomic::Ordering::Acquire),
            "cancel flag must be cleared after delete round-lock timeout"
        );
        assert!(!remove_strategy_round_lock(&id));

        // Once the active round releases the lock, delete guard acquisition succeeds cleanly.
        drop(inflight);
        let guard = acquire_delete_round_guard(
            &env.db,
            &env.exec.bus,
            &id,
            Duration::from_millis(100),
        )
        .await
        .expect("guard acquisition succeeds after round finishes");
        assert!(guard.is_some());
        drop(guard);
        assert!(remove_strategy_round_lock(&id));
    }

    #[tokio::test]
    async fn save_rotation_strategy_respects_round_lock_timeout_and_waits() {
        let (db, _dir) = crate::strategy::testkit::temp_db();
        let now = 1_700_000_000_000_i64;
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let fake_a = Arc::new(crate::strategy::testkit::FakeStrategyAdapter::new(
            "hyperliquid",
        ));
        let fake_b = Arc::new(crate::strategy::testkit::FakeStrategyAdapter::new(
            "entropy",
        ));
        let fake_c = Arc::new(crate::strategy::testkit::FakeStrategyAdapter::new(
            "hyperliquid",
        ));
        db.insert_account(&crate::strategy::testkit::account_row("acc-a", "hyperliquid"))
            .expect("insert acc-a");
        db.insert_account(&crate::strategy::testkit::account_row("acc-b", "entropy"))
            .expect("insert acc-b");
        db.insert_account(&crate::strategy::testkit::account_row("acc-c", "hyperliquid"))
            .expect("insert acc-c");
        sync.insert("acc-a".to_string(), fake_a);
        sync.insert("acc-b".to_string(), fake_b);
        sync.insert("acc-c".to_string(), fake_c);

        let bus = EventBus::new(16);
        let catalog = Arc::new(crate::market::catalog::MarketCatalog::with_db(
            bus.clone(),
            db.clone(),
        ));
        let streams = Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
            bus.clone(),
            catalog.clone(),
            None,
        ));
        let orders = Arc::new(crate::store::orders::OrderStore::with_runtime(
            db.clone(),
            bus.clone(),
        ));
        let exec = crate::execution::ExecDeps {
            orders,
            sync: sync.clone(),
            streams: streams.clone(),
            catalog,
            bus: bus.clone(),
        };
        let cache = crate::strategy::rotation::exec::RotationRuntimeCache::new();
        let leases = crate::strategy::arbiter::PairLeaseManager::new();

        let created = super::save_rotation_strategy_inner(
            &db,
            &exec,
            &cache,
            &leases,
            crate::strategy::rotation::SaveRotationStrategyInput {
                id: None,
            pair_id: None,
                leg_a: crate::strategy::LegRef {
                    account_id: "acc-a".to_string(),
                    exchange_id: "hyperliquid".to_string(),
                    symbol: String::new(),
                },
                leg_b: crate::strategy::LegRef {
                    account_id: "acc-b".to_string(),
                    exchange_id: "entropy".to_string(),
                    symbol: String::new(),
                },
                params: crate::strategy::rotation::RotationParams::default(),
                enabled: true,
                record_only: false,
            },
            Duration::from_secs(2),
        )
        .await
        .expect("create rotation strategy");
        let id = created.instance.id.clone();

        let holding = crate::strategy::rotation::state_machine::RotationState {
            phase: crate::strategy::rotation::state_machine::RotationPhase::Holding,
            active_symbol: Some("BTC".to_string()),
            leg_a_symbol: Some("BTC".to_string()),
            leg_b_symbol: Some("io:BTC".to_string()),
            ..Default::default()
        };
        crate::strategy::rotation::store::save_rotation_state(&db, &id, &holding, false, now)
            .expect("seed holding state");
        cache.set_state(&id, holding);

        let edit_input = crate::strategy::rotation::SaveRotationStrategyInput {
            id: Some(id.clone()),
            pair_id: None,
            leg_a: crate::strategy::LegRef {
                account_id: "acc-c".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: String::new(),
            },
            leg_b: crate::strategy::LegRef {
                account_id: "acc-b".to_string(),
                exchange_id: "entropy".to_string(),
                symbol: String::new(),
            },
            params: crate::strategy::rotation::RotationParams::default(),
            enabled: true,
            record_only: false,
        };

        // Hold round lock to simulate an in-flight tick_rotation_strategy.
        let lock = strategy_round_lock(&id);
        let inflight = lock.lock_owned().await;

        let err = super::save_rotation_strategy_inner(
            &db,
            &exec,
            &cache,
            &leases,
            edit_input.clone(),
            Duration::from_millis(25),
        )
        .await
        .expect_err("edit must fail cleanly when round lock times out");
        assert_eq!(err, "策略正在执行当前轮次，请稍后重试保存");

        // Neither persisted RotationState, in-memory cache, nor DB config may be touched on timeout.
        assert_eq!(
            crate::strategy::rotation::store::load_rotation_state(&db, &id).phase,
            crate::strategy::rotation::state_machine::RotationPhase::Holding
        );
        assert!(cache.has_state(&id));
        let unchanged = crate::strategy::load_strategies(&db)
            .expect("load strategies")
            .into_iter()
            .find(|s| s.id == id)
            .expect("strategy still exists");
        assert_eq!(unchanged.leg_a.account_id, "acc-a");

        // Now verify save_rotation_strategy waits for the active tick to release the lock and then succeeds.
        let inflight_released = Arc::new(AtomicBool::new(false));
        let released_bg = Arc::clone(&inflight_released);
        let releaser = tokio::spawn(async move {
            tokio::task::yield_now().await;
            released_bg.store(true, Ordering::SeqCst);
            drop(inflight);
        });

        let updated = super::save_rotation_strategy_inner(
            &db,
            &exec,
            &cache,
            &leases,
            edit_input,
            Duration::from_secs(2),
        )
        .await
        .expect("edit must succeed once active tick releases round lock");
        assert!(inflight_released.load(Ordering::SeqCst));
        assert_eq!(updated.instance.leg_a.account_id, "acc-c");
        assert_eq!(
            crate::strategy::rotation::store::load_rotation_state(&db, &id).phase,
            crate::strategy::rotation::state_machine::RotationPhase::Idle
        );
        assert!(!cache.has_state(&id));

        releaser.await.expect("releaser task");
        assert!(remove_strategy_round_lock(&id));
    }

    #[test]
    fn origin_matches_excludes_protect_orders_on_disable_delete_stop() {
        assert!(super::origin_matches("strategy:s1", None));
        assert!(super::origin_matches("strategy:s1:close", None));
        assert!(!super::origin_matches("protect:s1", None));
        assert!(!super::origin_matches("protect:s1:sl", None));
        assert!(!super::origin_matches("manual", None));

        assert!(super::origin_matches("strategy:s1", Some("strategy:s1")));
        assert!(super::origin_matches("strategy:s1:reconcile", Some("strategy:s1")));
        assert!(!super::origin_matches("strategy:s10", Some("strategy:s1")));
        assert!(!super::origin_matches("protect:s1", Some("strategy:s1")));
        assert!(!super::origin_matches("protect:s1:tp", Some("strategy:s1")));
    }

    #[tokio::test]
    async fn cancel_open_orders_for_origin_skips_tpsl_and_protect_orders() {
        let store = std::sync::Arc::new(crate::store::orders::OrderStore::new());
        let mk_order = |cid: &str, origin: &str, tpsl: Option<&str>| crate::core::types::OrderInfo {
            order_id: format!("oid-{cid}"),
            client_order_id: cid.to_string(),
            account_id: "acc-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            side: "sell".to_string(),
            order_type: "limit".to_string(),
            quantity: 1.0,
            price: Some(100.0),
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            status: crate::core::types::OrderStatus::Open,
            reduce_only: true,
            trigger_px: tpsl.map(|_| 95.0),
            tpsl: tpsl.map(str::to_string),
            is_position_tpsl: tpsl.is_some(),
            error: None,
            created_at: 1,
            updated_at: 1,
            origin: origin.to_string(),
        };
        store.insert(mk_order("c-strat", "strategy:s1", None));
        store.insert(mk_order("c-prot", "protect:s1:sl", Some("sl")));
        store.insert(mk_order("c-tpsl", "strategy:s1:close", Some("tp")));
        store.insert(mk_order("c-other", "strategy:s2", None));

        let bus = crate::bus::EventBus::new(64);
        let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
        let catalog = std::sync::Arc::new(crate::market::catalog::MarketCatalog::new(bus.clone()));
        let streams = std::sync::Arc::new(crate::data_engine::realtime::RealtimeEngine::new(
            bus.clone(),
            catalog.clone(),
            Some(sync.clone()),
        ));
        let deps = crate::execution::ExecDeps {
            orders: store,
            sync,
            streams,
            catalog,
            bus,
        };
        let canceled = super::cancel_open_orders_for_origin(&deps, Some("strategy:s1")).await;
        assert_eq!(canceled, 0, "without a registered adapter, failed cancel RPC must not be counted as canceled");
    }

    #[tokio::test]
    async fn save_rotation_timeout_does_not_leave_cancel_flag_stuck_true() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let lock = strategy_round_lock(&id);
        let _inflight = lock.lock_owned().await;
        let input = crate::strategy::rotation::SaveRotationStrategyInput {
            id: Some(id.clone()),
            pair_id: None,
            leg_a: env.instance.leg_a.clone(),
            leg_b: env.instance.leg_b.clone(),
            enabled: true,
            record_only: false,
            params: crate::strategy::rotation::RotationParams::default(),
        };
        let cache = crate::strategy::rotation::exec::RotationRuntimeCache::default();
        let leases = crate::strategy::arbiter::PairLeaseManager::new();
        let err = super::save_rotation_strategy_inner(
            &env.db,
            &env.exec,
            &cache,
            &leases,
            input,
            Duration::from_millis(20),
        )
        .await
        .expect_err("save must time out while round lock is held");
        assert!(err.contains("请稍后重试保存"));
        let flag = crate::strategy::runtime::get_or_create_cancel_flag(&id);
        assert!(
            !flag.load(std::sync::atomic::Ordering::Acquire),
            "cancel_flag must be cleared on save timeout so enabled strategy is not bricked"
        );
    }

    #[tokio::test]
    async fn save_strategy_timeout_does_not_leave_cancel_flag_stuck_true() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let lock = strategy_round_lock(&id);
        let _inflight = lock.lock_owned().await;
        let mut input = crate::strategy::testkit::input();
        input.id = Some(id.clone());
        let open_rounds = std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
        let dust_exempt = std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
        let dust_bump_tried =
            std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
        let auto_pools = std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
        let err = super::save_strategy_inner(
            super::SaveStrategyDeps {
                db: &env.db,
                exec: &env.exec,
                open_rounds: &open_rounds,
                dust_exempt: &dust_exempt,
                dust_bump_tried: &dust_bump_tried,
                auto_pools: &auto_pools,
                pair_leases: &crate::strategy::arbiter::PairLeaseManager::new(),
            },
            input,
            Duration::from_millis(20),
        )
        .await
        .expect_err("save_strategy must time out while round lock is held");
        assert!(err.contains("请稍后重试保存"));
        let flag = crate::strategy::runtime::get_or_create_cancel_flag(&id);
        assert!(
            !flag.load(std::sync::atomic::Ordering::Acquire),
            "cancel_flag must be cleared on save_strategy timeout so enabled strategy is not bricked"
        );
    }

    #[test]
    fn is_strategy_still_disabled_detects_concurrent_reenable_and_epoch_bump() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();

        // Simulate disable path: DB enabled = false and control epoch bumped.
        crate::strategy::set_strategy_enabled(&env.db, &id, false).expect("disable in db");
        let epoch = crate::strategy::runtime::bump_strategy_control_epoch(&id);
        assert!(super::is_strategy_still_disabled(&env.db, &id, epoch));

        // Epoch bumped while DB still false (e.g., concurrent save/disable/reenable started).
        let newer_epoch = crate::strategy::runtime::bump_strategy_control_epoch(&id);
        assert!(!super::is_strategy_still_disabled(&env.db, &id, epoch));
        assert!(super::is_strategy_still_disabled(&env.db, &id, newer_epoch));

        // DB concurrently re-enabled even without epoch bump: must return false.
        crate::strategy::set_strategy_enabled(&env.db, &id, true).expect("re-enable in db");
        assert!(!super::is_strategy_still_disabled(&env.db, &id, newer_epoch));

        // [INF-1] Deleted strategy must still be treated as disabled while epoch matches
        // so disable-all / toggle-off cleanup finishes canceling orphan orders & releasing leases.
        crate::strategy::delete_strategy(&env.db, &env.exec.streams, &id).expect("delete strategy");
        assert!(super::is_strategy_still_disabled(&env.db, &id, newer_epoch));
        let post_delete_epoch = crate::strategy::runtime::bump_strategy_control_epoch(&id);
        assert!(!super::is_strategy_still_disabled(&env.db, &id, newer_epoch));
        assert!(super::is_strategy_still_disabled(&env.db, &id, post_delete_epoch));

        crate::strategy::runtime::clear_strategy_control_epoch(&id);
        let _ = remove_strategy_round_lock(&id);
    }

    #[test]
    fn cancel_flag_rollback_respects_epoch_and_db_enabled_state() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let flag = crate::strategy::runtime::get_or_create_cancel_flag(&id);

        // Case 1: epoch unchanged and DB still enabled => Drop clears cancel flag.
        let epoch1 = crate::strategy::runtime::strategy_control_epoch(&id);
        crate::strategy::runtime::signal_strategy_cancel(&id);
        {
            let _rb = CancelFlagRollback {
                db: &env.db,
                id: &id,
                epoch: epoch1,
                armed: true,
            };
        }
        assert!(
            !flag.load(Ordering::Acquire),
            "rollback must clear cancel flag when epoch unchanged and DB enabled"
        );

        // Case 2: epoch bumped concurrently => Drop must NOT clear cancel flag.
        let epoch2 = crate::strategy::runtime::strategy_control_epoch(&id);
        crate::strategy::runtime::signal_strategy_cancel(&id);
        {
            let _rb = CancelFlagRollback {
                db: &env.db,
                id: &id,
                epoch: epoch2,
                armed: true,
            };
            crate::strategy::runtime::bump_strategy_control_epoch(&id);
        }
        assert!(
            flag.load(Ordering::Acquire),
            "rollback must NOT clear cancel flag when control epoch was concurrently bumped"
        );

        // Case 3: DB concurrently disabled (epoch matches) => Drop must NOT clear cancel flag.
        let epoch3 = crate::strategy::runtime::strategy_control_epoch(&id);
        crate::strategy::runtime::signal_strategy_cancel(&id);
        crate::strategy::set_strategy_enabled(&env.db, &id, false).expect("disable in db");
        {
            let _rb = CancelFlagRollback {
                db: &env.db,
                id: &id,
                epoch: epoch3,
                armed: true,
            };
        }
        assert!(
            flag.load(Ordering::Acquire),
            "rollback must NOT clear cancel flag when SQLite reports enabled == false"
        );

        crate::strategy::runtime::clear_strategy_control_epoch(&id);
        let _ = remove_strategy_round_lock(&id);
    }

    #[test]
    fn clear_strategy_control_epoch_removes_tracked_entry() {
        let id = format!("test-epoch-clear-{}", uuid::Uuid::new_v4());
        assert_eq!(crate::strategy::runtime::strategy_control_epoch(&id), 0);
        let bumped = crate::strategy::runtime::bump_strategy_control_epoch(&id);
        assert!(bumped > 0);
        assert_eq!(crate::strategy::runtime::strategy_control_epoch(&id), bumped);
        crate::strategy::runtime::clear_strategy_control_epoch(&id);
        assert_eq!(crate::strategy::runtime::strategy_control_epoch(&id), 0);
    }

    #[test]
    fn restore_cancel_on_drop_respects_control_epoch_and_db_state() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let flag = crate::strategy::runtime::get_or_create_cancel_flag(&id);

        // Case 1: DB enabled and last waiter exits => Drop clears cancel flag.
        let _ = crate::strategy::runtime::signal_strategy_cancel_with_epoch(&id);
        {
            let _guard = super::RestoreCancelOnDrop {
                db: &env.db,
                id: id.clone(),
                waiter_held: true,
            };
        }
        assert!(
            !flag.load(Ordering::Acquire),
            "RestoreCancelOnDrop must clear cancel flag when DB enabled and last waiter drops"
        );

        // Case 2: concurrent disable -> enable while waiter is held => enable keeps
        // cancel=true while waiter > 0; waiter exit clears cancel=false (no stuck canceled).
        let _ = crate::strategy::runtime::signal_strategy_cancel_with_epoch(&id);
        {
            let _guard = super::RestoreCancelOnDrop {
                db: &env.db,
                id: id.clone(),
                waiter_held: true,
            };
            let _ = super::set_strategy_enabled_atomic(&env.db, &id, false)
                .expect("disable strategy");
            let _ = super::set_strategy_enabled_atomic(&env.db, &id, true)
                .expect("re-enable strategy");
            assert!(
                flag.load(Ordering::Acquire),
                "re-enable must NOT clear cancel flag while RestoreCancelOnDrop holds a waiter"
            );
        }
        assert!(
            !flag.load(Ordering::Acquire),
            "RestoreCancelOnDrop must clear cancel flag after disable->enable when DB enabled"
        );

        // Case 3: DB concurrently disabled => Drop must NOT clear cancel flag.
        let _ = crate::strategy::runtime::signal_strategy_cancel_with_epoch(&id);
        crate::strategy::set_strategy_enabled(&env.db, &id, false).expect("disable in db");
        {
            let _guard = super::RestoreCancelOnDrop {
                db: &env.db,
                id: id.clone(),
                waiter_held: true,
            };
        }
        assert!(
            flag.load(Ordering::Acquire),
            "RestoreCancelOnDrop must NOT clear cancel flag when SQLite reports enabled == false"
        );

        // Case 4: already released (waiter_held == false) => Drop must NOT clear cancel flag.
        crate::strategy::set_strategy_enabled(&env.db, &id, true).expect("re-enable in db");
        let _ = crate::strategy::runtime::strategy_control_epoch(&id);
        crate::strategy::runtime::signal_strategy_cancel(&id);
        {
            let _guard = super::RestoreCancelOnDrop {
                db: &env.db,
                id: id.clone(),
                waiter_held: false,
            };
        }
        assert!(
            flag.load(Ordering::Acquire),
            "RestoreCancelOnDrop must NOT clear cancel flag when waiter_held == false"
        );

        crate::strategy::runtime::clear_strategy_control_epoch(&id);
        let _ = remove_strategy_round_lock(&id);
    }

    #[test]
    fn restore_cancel_concurrent_waiters_only_clear_on_last_exit() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let flag = crate::strategy::runtime::get_or_create_cancel_flag(&id);

        // Simulate concurrent close + save holding cancel waiters at the same epoch.
        let e1 = crate::strategy::runtime::signal_strategy_cancel_with_epoch(&id);
        let g1 = super::RestoreCancelOnDrop {
            db: &env.db,
            id: id.clone(),
            waiter_held: true,
        };
        let e2 = crate::strategy::runtime::signal_strategy_cancel_with_epoch(&id);
        let g2 = super::RestoreCancelOnDrop {
            db: &env.db,
            id: id.clone(),
            waiter_held: true,
        };
        assert_eq!(e1, e2);
        assert!(flag.load(Ordering::Acquire));

        // First exiting waiter must keep cancel=true while the second waiter is still active.
        drop(g1);
        assert!(
            flag.load(Ordering::Acquire),
            "first concurrent waiter exit must NOT clear cancel flag"
        );

        // Last exiting waiter sees DB enabled == true and clears cancel=false.
        drop(g2);
        assert!(
            !flag.load(Ordering::Acquire),
            "last concurrent waiter exit must clear cancel flag when DB enabled"
        );

        crate::strategy::runtime::clear_strategy_control_epoch(&id);
        let _ = remove_strategy_round_lock(&id);
    }

    #[test]
    fn restore_cancel_disable_then_enable_does_not_stick_canceled() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let flag = crate::strategy::runtime::get_or_create_cancel_flag(&id);

        let _ = crate::strategy::runtime::signal_strategy_cancel_with_epoch(&id);
        let guard = super::RestoreCancelOnDrop {
            db: &env.db,
            id: id.clone(),
            waiter_held: true,
        };

        // Concurrent disable -> enable while waiter is held.
        let _ = super::set_strategy_enabled_atomic(&env.db, &id, false).expect("disable");
        assert!(flag.load(Ordering::Acquire));
        let _ = super::set_strategy_enabled_atomic(&env.db, &id, true).expect("enable");
        assert!(
            flag.load(Ordering::Acquire),
            "enable must defer clearing cancel flag while a waiter is still held"
        );

        // Waiter exit sees DB enabled == true under strategy_control_lock and clears cancel.
        drop(guard);
        assert!(
            !flag.load(Ordering::Acquire),
            "cancel flag must return to false after waiter exits following disable->enable"
        );

        crate::strategy::runtime::clear_strategy_control_epoch(&id);
        let _ = remove_strategy_round_lock(&id);
    }

    #[tokio::test]
    async fn acquire_delete_round_guard_timeout_when_disabled_keeps_cancel_flag() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        // Strategy is disabled and canceled before delete attempt.
        let _ = super::set_strategy_enabled_atomic(&env.db, &id, false).expect("disable strategy");
        let flag = crate::strategy::runtime::get_or_create_cancel_flag(&id);
        assert!(flag.load(Ordering::Acquire));

        let lock = strategy_round_lock(&id);
        let _inflight = lock.lock_owned().await;

        let err = acquire_delete_round_guard(
            &env.db,
            &env.exec.bus,
            &id,
            Duration::from_millis(20),
        )
        .await
        .expect_err("delete must fail while round lock is held");
        assert_eq!(err, "策略正在执行当前轮次，请稍后重试删除");

        // Rollback MUST NOT re-enable or clear cancel_flag for a strategy that was already disabled.
        let kept = crate::strategy::load_strategies(&env.db)
            .expect("load strategies")
            .into_iter()
            .find(|s| s.id == id)
            .expect("strategy must still exist");
        assert!(!kept.enabled, "disabled strategy must remain disabled on delete timeout");
        assert!(
            flag.load(Ordering::Acquire),
            "cancel_flag must stay true when was_enabled == false and delete lock times out"
        );

        crate::strategy::runtime::clear_strategy_control_epoch(&id);
        drop(_inflight);
        let _ = remove_strategy_round_lock(&id);
    }

    #[test]
    fn concurrent_enable_disable_maintains_db_and_cancel_invariant() {
        let env = crate::strategy::testkit::pair_env(1000, crate::strategy::testkit::input());
        let id = env.instance.id.clone();
        let db = Arc::clone(&env.db);

        let db_en = Arc::clone(&db);
        let id_en = id.clone();
        let t_enable = std::thread::spawn(move || {
            for _ in 0..50 {
                let _ = super::set_strategy_enabled_atomic(&db_en, &id_en, true);
            }
        });

        let db_dis = Arc::clone(&db);
        let id_dis = id.clone();
        let t_disable = std::thread::spawn(move || {
            for _ in 0..50 {
                let _ = super::set_strategy_enabled_atomic(&db_dis, &id_dis, false);
            }
        });

        let db_all = Arc::clone(&db);
        let t_disable_all = std::thread::spawn(move || {
            for _ in 0..25 {
                let _ctl = crate::strategy::runtime::strategy_control_lock();
                if let Ok(ids) = crate::strategy::disable_all_strategies_db_only(&db_all) {
                    if let Ok(all) = crate::strategy::load_strategies(&db_all) {
                        for s in &all {
                            let _ = crate::strategy::runtime::bump_strategy_control_epoch(&s.id);
                        }
                    }
                    for sid in &ids {
                        let _ = crate::strategy::runtime::bump_epoch_and_signal_cancel(sid);
                    }
                    crate::strategy::runtime::invalidate_strategy_cache(&db_all);
                }
            }
        });

        t_enable.join().expect("enable thread");
        t_disable.join().expect("disable thread");
        t_disable_all.join().expect("disable_all thread");

        let inst = crate::strategy::load_strategies(&db)
            .expect("load strategies")
            .into_iter()
            .find(|s| s.id == id)
            .expect("strategy must exist");
        let canceled = crate::strategy::runtime::get_or_create_cancel_flag(&id)
            .load(Ordering::Acquire);
        assert_eq!(
            inst.enabled, !canceled,
            "DB enabled ({}) must strictly match !cancel_flag ({}) after concurrent enable/disable/disable_all",
            inst.enabled, canceled
        );

        crate::strategy::runtime::clear_strategy_control_epoch(&id);
        let _ = remove_strategy_round_lock(&id);
    }

    #[test]
    fn compute_spread_fees_bps_falls_back_per_leg_when_one_account_missing() {
        let mut inst = crate::strategy::testkit::pair_env(1_000, crate::strategy::testkit::input())
            .instance;
        inst.params.fee_bps_a = 4.0;
        inst.params.fee_bps_b = 6.0;

        let acc_a = crate::store::accounts::AccountRow {
            id: inst.leg_a.account_id.clone(),
            label: "A".into(),
            exchange_id: inst.leg_a.exchange_id.clone(),
            masked_identifier: "0xA".into(),
            created_at: 0,
            updated_at: 0,
            status: "ok".into(),
            credential_configured: true,
            maker_fee_pct: 0.01,
            taker_fee_pct: 0.02, // 2 bps
        };
        let acc_b = crate::store::accounts::AccountRow {
            id: inst.leg_b.account_id.clone(),
            label: "B".into(),
            exchange_id: inst.leg_b.exchange_id.clone(),
            masked_identifier: "0xB".into(),
            created_at: 0,
            updated_at: 0,
            status: "ok".into(),
            credential_configured: true,
            maker_fee_pct: 0.01,
            taker_fee_pct: 0.05, // 5 bps
        };

        // Both present -> 2 + 5 = 7 bps
        assert!((super::compute_spread_fees_bps(&inst, &[acc_a.clone(), acc_b.clone()]) - 7.0).abs() < 1e-9);
        // Only A present -> 2 + fallback(6) = 8 bps
        assert!((super::compute_spread_fees_bps(&inst, &[acc_a]) - 8.0).abs() < 1e-9);
        // Only B present -> fallback(4) + 5 = 9 bps
        assert!((super::compute_spread_fees_bps(&inst, &[acc_b]) - 9.0).abs() < 1e-9);
        // Neither present -> fallback(4) + fallback(6) = 10 bps
        assert!((super::compute_spread_fees_bps(&inst, &[]) - 10.0).abs() < 1e-9);
    }
}
