use crate::AppState;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tauri::State;

static ACCOUNT_LIFECYCLE_LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    OnceLock::new();

fn account_lifecycle_lock(id: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut map = ACCOUNT_LIFECYCLE_LOCKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.entry(id.to_string())
        .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
        .clone()
}

struct LifecycleGuard {
    id: String,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl LifecycleGuard {
    async fn acquire(id: &str) -> Self {
        let lc_lock = account_lifecycle_lock(id);
        let guard = lc_lock.lock_owned().await;
        Self {
            id: id.to_string(),
            guard: Some(guard),
        }
    }
}

impl Drop for LifecycleGuard {
    fn drop(&mut self) {
        // Drop OwnedMutexGuard FIRST so the mutex is released and its Arc
        // strong count decrements before checking Arc::strong_count.
        drop(self.guard.take());
        if let Some(locks) = ACCOUNT_LIFECYCLE_LOCKS.get() {
            let mut m = crate::core::util::lock_recover(locks);
            if m.get(&self.id).is_some_and(|l| Arc::strong_count(l) == 1) {
                m.remove(&self.id);
            }
        }
    }
}

// ---- Real read-only exchange sync (phase 3) ----
// Only the public identifier (wallet address / account index) is read from
// the vault to build an adapter. Private keys are never used here and no
// command ever returns credential material.

pub(crate) async fn connect_account_internal(
    state: &Arc<AppState>,
    id: &str,
) -> Result<crate::core::types::AccountLive, String> {
    // Connect failures used to be invisible: the frontend swallowed the
    // error and the backend logged nothing, so a failed click left the
    // account on "未连接" with no feedback at all. Log the reason to the
    // console drawer so the user can see why.
    //
    // Exception: the account was deleted while the connect was in flight.
    // That is not an error — the connect is simply cancelled — so it is
    // logged as a warning and never lights the console red dot.
    match connect_account_inner(Arc::clone(state), id.to_string()).await {
        Ok(live) => Ok(live),
        Err(e) => {
            let tag = state.bus.account_tag(id);
            if e == "找不到该账户" || e == "该账户已被移除" {
                state
                    .bus
                    .log("warn", "账户", format!("[账户连接取消] {tag} 已移除"));
            } else {
                state.bus.log("error", "账户", format!("[账户连接失败] {tag}：{e}"));
            }
            Err(e)
        }
    }
}

#[tauri::command]
pub async fn connect_account(
    state: State<'_, Arc<AppState>>,
    id: String,
) -> Result<crate::core::types::AccountLive, String> {
    connect_account_internal(state.inner(), &id).await
}

async fn connect_account_inner(
    state: Arc<AppState>,
    id: String,
) -> Result<crate::core::types::AccountLive, String> {
    let _lc_guard = LifecycleGuard::acquire(&id).await;
    let res = async {
        if state.sync.is_running(&id) {
            if let Some(live) = state
                .sync
                .live_states()
                .into_iter()
                .find(|l| l.account_id == id)
            {
                return Ok(live);
            }
            let adapter_id = state
                .db
                .get_account(&id)
                .ok()
                .flatten()
                .map(|r| r.exchange_id)
                .unwrap_or_default();
            return Ok(crate::core::types::AccountLive {
                account_id: id.clone(),
                adapter_id,
                wallet_key: None,
                status: "connecting".to_string(),
                latency_ms: None,
                equity_usd: 0.0,
                available_usd: None,
                pnl_usd: None,
                currency: String::new(),
                positions: vec![],
                source: "rest".to_string(),
                degraded: false,
                error: None,
                ts: chrono::Utc::now().timestamp_millis(),
            });
        }
        let row = state
            .db
            .get_account(&id)?
            .ok_or_else(|| "找不到该账户".to_string())?;
        let vault = state.vault.store()?;
        let mut creds = vault
            .get(&id)
            .ok_or_else(|| "该账户未保存凭证".to_string())?;
        let adapter_res = crate::market::sync::build_adapter(
            &row,
            &creds,
            &crate::venues::VenueCtx {
                account_id: row.id.clone(),
                bus: state.bus.clone(),
                live: state.sync.live_map(),
                reconcile: state.sync.reconcile_state(),
                orders: state.orders.clone(),
                sync: state.sync.clone(),
                catalog: state.catalog.clone(),
            },
        );
        crate::vault::zeroize_json_value(&mut creds);
        let adapter = adapter_res?;
        let acct_tag = format!(
            "{} · {}",
            row.label,
            crate::core::util::exchange_label(&row.exchange_id)
        );
        state.bus.register_account_label(&row.id, acct_tag.clone());
        state
            .bus
            .log("info", "账户", format!("[账户连接中] {acct_tag}"));
        match tokio::time::timeout(Duration::from_secs(15), adapter.connect()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                let _ = adapter.disconnect().await;
                return Err(e.to_string());
            }
            Err(_) => {
                let _ = adapter.disconnect().await;
                return Err("账户连接超时（15 秒）".to_string());
            }
        }
        state.sync.insert(id.clone(), adapter.clone());
        // The account may have been deleted while the connect was in flight:
        // re-check the row before spawning the run loop, or a deleted account
        // would keep syncing with no DB row behind it.
        match state.db.get_account(&id) {
            Ok(Some(_)) => {}
            Ok(None) => {
                stop_account_sync_parts_locked(&state.sync, &state.bus, &id).await;
                return Err("该账户已被移除".to_string());
            }
            Err(e) => {
                stop_account_sync_parts_locked(&state.sync, &state.bus, &id).await;
                return Err(e);
            }
        }
        let a = adapter.clone();
        let handle = tauri::async_runtime::spawn(async move {
            a.run().await;
        });
        state.sync.register_task(id.clone(), handle);
        // The account may have been deleted between the DB re-check and the
        // spawn: if it is gone now, abort the just-spawned task at once
        // instead of leaving an orphaned poll loop (and its credentials)
        // behind. A delete landing after this check aborts the task via the
        // registered handle in stop_account_sync instead.
        match state.db.get_account(&id) {
            Ok(Some(_)) => {}
            Ok(None) => {
                stop_account_sync_parts_locked(&state.sync, &state.bus, &id).await;
                return Err("该账户已被移除".to_string());
            }
            Err(e) => {
                stop_account_sync_parts_locked(&state.sync, &state.bus, &id).await;
                return Err(e);
            }
        }
        state
            .bus
            .log("info", "账户", format!("[账户已连接] {acct_tag}"));
        // Return the latest live snapshot (connecting), if any was published.
        Ok(state
            .sync
            .live_states()
            .into_iter()
            .find(|l| l.account_id == id)
            .unwrap_or(crate::core::types::AccountLive {
                account_id: id.clone(),
                adapter_id: row.exchange_id,
                wallet_key: None,
                status: "connecting".to_string(),
                latency_ms: None,
                equity_usd: 0.0,
                available_usd: None,
                pnl_usd: None,
                currency: String::new(),
                positions: vec![],
                source: "rest".to_string(),
                degraded: false,
                error: None,
                ts: chrono::Utc::now().timestamp_millis(),
            }))
    }
    .await;
    res
}

/// Stop whatever is running for an account and drop its cached live
/// state: remove and disconnect the adapter first (3s timeout), then
/// await the run task handle (2s timeout, aborting if it does not exit
/// in time), and finally remove the live snapshot. Used by both
/// disconnect and delete — delete must stop the sync before the DB row
/// and vault credential disappear, or the adapter would keep syncing a
/// deleted account. A disconnect failure is a warning, never a reason
/// to block the delete.
async fn stop_account_sync_parts_locked(
    sync: &crate::market::sync::SyncManager,
    bus: &crate::bus::EventBus,
    id: &str,
) {
    let adapter = sync.remove(id);
    stop_account_sync_with_detached_adapter(sync, bus, id, adapter).await;
}

async fn stop_account_sync_with_detached_adapter(
    sync: &crate::market::sync::SyncManager,
    bus: &crate::bus::EventBus,
    id: &str,
    adapter: Option<Arc<dyn crate::venues::ExchangeAdapter>>,
) {
    if let Some(adapter) = adapter {
        match tokio::time::timeout(Duration::from_secs(3), adapter.disconnect()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                let tag = bus.account_tag(id);
                bus.log("warn", "账户", format!("[账户断开异常] {tag}：{e}"));
            }
            Err(_) => {
                let tag = bus.account_tag(id);
                bus.log("warn", "账户", format!("[账户断开异常] {tag} 超时（3 秒），已强制释放"));
            }
        }
    }
    if let Some(mut handle) = sync.take_task(id) {
        if tokio::time::timeout(Duration::from_secs(2), &mut handle)
            .await
            .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
    }
    sync.remove_live(id);
}

#[tauri::command]
pub async fn disconnect_account(state: State<'_, Arc<AppState>>, id: String) -> Result<(), String> {
    let _lc_guard = LifecycleGuard::acquire(&id).await;
    let st_chk = Arc::clone(state.inner());
    let id_chk = id.clone();
    let detached_adapter = tokio::task::spawn_blocking(
        move || -> Result<Option<Arc<dyn crate::venues::ExchangeAdapter>>, String> {
            let _strat_guard = crate::strategy::strategy_cfg_lock();
            let _pairs_guard = crate::strategy::pairs::pairs_cfg_lock();
            let strategies = crate::strategy::load_strategies_unlocked(&st_chk.db)?;
            if let Some(active) = strategies
                .iter()
                .find(|s| s.enabled && (s.leg_a.account_id == id_chk || s.leg_b.account_id == id_chk))
            {
                return Err(format!(
                    "账户正被运行中的策略「{}」引用，请先暂停策略后再断开连接",
                    active.display_tag()
                ));
            }
            if st_chk.pair_leases.has_lease_for_account(&id_chk) {
                return Err("该账户所在策略组仍持有未核销仓位租约，请先确认平仓后再断开连接".to_string());
            }
            if st_chk.orders.has_active_for_account(&id_chk) {
                return Err("账户仍有未结案/在途委托，请先撤单或等待结案后再断开连接".to_string());
            }
            // Detach adapter & live state atomically while still holding strategy/pair locks
            // so concurrent strategy enable commands cannot observe this account as connected.
            let adapter = st_chk.sync.remove(&id_chk);
            st_chk.sync.remove_live(&id_chk);
            Ok(adapter)
        },
    )
    .await
    .map_err(|e| format!("后台任务执行失败：{e}"))??;
    stop_account_sync_with_detached_adapter(&state.sync, &state.bus, &id, detached_adapter).await;
    let tag = state.bus.account_tag(&id);
    state.bus.log("info", "账户", format!("[账户已断开] {tag}"));
    Ok(())
}

#[tauri::command]
pub fn list_account_live(state: State<'_, Arc<AppState>>) -> Vec<crate::core::types::AccountLive> {
    state.sync.live_states()
}

// ---- Account center (phase 2) ----
// Credentials pass through these commands exactly once, into the encrypted
// vault. No command ever returns credential material back to the frontend.

#[tauri::command]
pub fn list_accounts(
    state: State<'_, Arc<AppState>>,
) -> Result<Vec<crate::accounts::AccountView>, String> {
    crate::accounts::list_accounts(&state.db)
}

#[tauri::command]
pub async fn create_account(
    state: State<'_, Arc<AppState>>,
    label: String,
    exchange_id: String,
    credentials: serde_json::Map<String, serde_json::Value>,
    maker_fee_pct: Option<f64>,
    taker_fee_pct: Option<f64>,
) -> Result<crate::accounts::AccountView, String> {
    let st = Arc::clone(state.inner());
    tokio::task::spawn_blocking(move || {
        let vault = match st.vault.store() {
            Ok(v) => v,
            Err(e) => {
                let mut val = serde_json::Value::Object(credentials);
                crate::vault::zeroize_json_value(&mut val);
                return Err(e);
            }
        };
        crate::accounts::create_account(
            &st.db,
            vault,
            &label,
            &exchange_id,
            credentials,
            maker_fee_pct,
            taker_fee_pct,
        )
    })
    .await
    .map_err(|e| format!("后台任务执行失败：{e}"))?
}

fn update_account_checked_sync(
    db: &crate::data_engine::DataEngine,
    vault: &crate::vault::VaultStore,
    sync: Option<&crate::market::sync::SyncManager>,
    orders: Option<&crate::store::orders::OrderStore>,
    pair_leases: Option<&crate::strategy::arbiter::PairLeaseManager>,
    input: crate::accounts::AccountUpdateInput<'_>,
) -> Result<(crate::accounts::AccountView, Option<Arc<dyn crate::venues::ExchangeAdapter>>), String> {
    let id = input.id.to_string();
    let mut input = input;
    let rotating_creds = input
        .credentials
        .as_ref()
        .is_some_and(crate::accounts::has_new_credentials);
    let _strat_guard = rotating_creds.then(crate::strategy::strategy_cfg_lock);
    let _pairs_guard = rotating_creds.then(crate::strategy::pairs::pairs_cfg_lock);
    if rotating_creds {
        let zeroize_and_err = |inp: &mut crate::accounts::AccountUpdateInput<'_>, msg: String| {
            if let Some(ref mut c) = inp.credentials {
                for v in c.values_mut() {
                    crate::vault::zeroize_json_value(v);
                }
            }
            Err(msg)
        };
        let active_strats = match crate::strategy::load_strategies_unlocked(db) {
            Ok(list) => list
                .into_iter()
                .filter(|s| {
                    s.enabled && (s.leg_a.account_id == id || s.leg_b.account_id == id)
                })
                .count(),
            Err(e) => return zeroize_and_err(&mut input, e),
        };
        if active_strats > 0 {
            return zeroize_and_err(
                &mut input,
                format!(
                    "该账户仍有 {active_strats} 个运行中策略，请先停用相关策略后再更换 API 凭据"
                ),
            );
        }
        if pair_leases.is_some_and(|pl| pl.has_lease_for_account(&id)) {
            return zeroize_and_err(
                &mut input,
                "该账户所在策略组仍持有未核销仓位租约，请先确认平仓后再更换 API 凭据".to_string(),
            );
        }
        if orders.is_some_and(|os| os.has_active_for_account(&id)) {
            return zeroize_and_err(
                &mut input,
                "该账户仍有未结在途委托，请先撤单或等待成交后再更换 API 凭据".to_string(),
            );
        }
    }
    // Validate and persist FIRST so validation errors never disconnect a healthy live account.
    let view = crate::accounts::update_account(db, vault, input)?;
    // Detach adapter & live state while still holding strategy + pair locks so no concurrent
    // strategy enable can observe the stale-credential adapter as connected.
    let detached = if rotating_creds {
        sync.and_then(|s| {
            let a = s.remove(&id);
            s.remove_live(&id);
            a
        })
    } else {
        None
    };
    Ok((view, detached))
}

#[cfg(test)]
pub(crate) async fn update_account_inner(
    db: &crate::data_engine::DataEngine,
    vault: &crate::vault::VaultStore,
    sync: &crate::market::sync::SyncManager,
    orders: Option<&crate::store::orders::OrderStore>,
    bus: &crate::bus::EventBus,
    input: crate::accounts::AccountUpdateInput<'_>,
) -> Result<crate::accounts::AccountView, String> {
    let id = input.id.to_string();
    let rotating_creds = input
        .credentials
        .as_ref()
        .is_some_and(crate::accounts::has_new_credentials);
    let _lc_guard = LifecycleGuard::acquire(&id).await;
    let (view, detached) = update_account_checked_sync(db, vault, Some(sync), orders, None, input)?;
    if rotating_creds {
        stop_account_sync_with_detached_adapter(sync, bus, &id, detached).await;
    }
    let acct_tag = format!(
        "{} · {}",
        view.label,
        crate::core::util::exchange_label(&view.exchange_id)
    );
    bus.register_account_label(&view.id, acct_tag);
    Ok(view)
}

#[tauri::command]
pub async fn update_account(
    state: State<'_, Arc<AppState>>,
    id: String,
    label: String,
    exchange_id: String,
    credentials: Option<serde_json::Map<String, serde_json::Value>>,
    maker_fee_pct: Option<f64>,
    taker_fee_pct: Option<f64>,
) -> Result<crate::accounts::AccountView, String> {
    let rotating_creds = credentials
        .as_ref()
        .is_some_and(crate::accounts::has_new_credentials);
    let _lc_guard = LifecycleGuard::acquire(&id).await;
    let st = Arc::clone(state.inner());
    let id_upd = id.clone();
    let (view, detached) = tokio::task::spawn_blocking(move || {
        let vault = match st.vault.store() {
            Ok(v) => v,
            Err(e) => {
                if let Some(creds) = credentials {
                    let mut val = serde_json::Value::Object(creds);
                    crate::vault::zeroize_json_value(&mut val);
                }
                return Err(e);
            }
        };
        update_account_checked_sync(
            &st.db,
            vault,
            Some(&st.sync),
            Some(&st.orders),
            Some(&st.pair_leases),
            crate::accounts::AccountUpdateInput {
                id: &id_upd,
                label: &label,
                exchange_id: &exchange_id,
                credentials,
                maker_fee_pct,
                taker_fee_pct,
            },
        )
    })
    .await
    .map_err(|e| format!("后台任务执行失败：{e}"))??;
    if rotating_creds {
        stop_account_sync_with_detached_adapter(&state.sync, &state.bus, &id, detached).await;
    }
    let acct_tag = format!(
        "{} · {}",
        view.label,
        crate::core::util::exchange_label(&view.exchange_id)
    );
    state.bus.register_account_label(&view.id, acct_tag);
    Ok(view)
}

#[tauri::command]
pub async fn delete_account(state: State<'_, Arc<AppState>>, id: String) -> Result<(), String> {
    let _lc_guard = LifecycleGuard::acquire(&id).await;
    if let Some(used_by) = crate::strategy::strategy_referencing_account(&state.db, &id)? {
        return Err(format!(
            "该账户正被策略 {used_by} 使用，请先修改或删除该策略后再移除账户"
        ));
    }
    if let Some(used_by) = crate::strategy::pairs::pair_referencing_account(&state.db, &id)? {
        return Err(format!(
            "该账户正被策略组 {used_by} 使用，请先删除该策略组后再移除账户"
        ));
    }
    if state.orders.has_active_for_account(&id) {
        return Err("该账户仍有在途/未平挂单，请先撤单后再删除".to_string());
    }
    if state.pair_leases.has_lease_for_account(&id) {
        return Err("该账户所在策略组仍持有未核销仓位租约，请先确认平仓后再删除".to_string());
    }
    let tag = state.bus.account_tag(&id);
    let adapter_id = state
        .db
        .get_account(&id)
        .ok()
        .flatten()
        .map(|r| r.exchange_id)
        .unwrap_or_default();
    // Stop the sync first while holding the per-account lifecycle lock: abort
    // any running connection / reconnect task and drop the cached live state
    // (zeroizing any in-memory signer keys) before the DB row and vault
    // credential disappear.
    stop_account_sync_parts_locked(&state.sync, &state.bus, &id).await;
    let abort_after_disconnect = |reason: String| -> String {
        let msg = format!("{reason}（该账户连接已断开，如需继续使用请重新连接）");
        tracing::warn!("[账户已断开] {tag} 删除失败：{reason}");
        state.bus.publish(crate::bus::AppEvent::AccountLive(
            crate::core::types::AccountLive {
                account_id: id.clone(),
                adapter_id: adapter_id.clone(),
                wallet_key: None,
                status: "disconnected".to_string(),
                latency_ms: None,
                equity_usd: 0.0,
                available_usd: None,
                pnl_usd: None,
                currency: String::new(),
                positions: vec![],
                source: "rest".to_string(),
                degraded: false,
                error: Some(reason.clone()),
                ts: chrono::Utc::now().timestamp_millis(),
            },
        ));
        state
            .bus
            .log("warn", "账户", format!("[账户已断开] {tag} · 删除未完成：{msg}"));
        msg
    };
    // P1 #5 & P1-6: Re-check strategy + pair references and perform the final DB/vault
    // deletion under `STRATEGY_CFG_LOCK -> PAIRS_CFG_LOCK` inside `spawn_blocking` so
    // vault fsync + SQLite writes never stall Tokio workers.
    let st_del = Arc::clone(state.inner());
    let id_del = id.clone();
    let del_res = tokio::task::spawn_blocking(move || -> Result<(), String> {
        let _strat_guard = crate::strategy::strategy_cfg_lock();
        let _pairs_guard = crate::strategy::pairs::pairs_cfg_lock();
        if let Some(used_by) =
            crate::strategy::strategy_referencing_account_unlocked(&st_del.db, &id_del)?
        {
            return Err(format!(
                "该账户正被策略 {used_by} 使用，请先修改或删除该策略后再移除账户"
            ));
        }
        if let Some(used_by) =
            crate::strategy::pairs::pair_referencing_account_unlocked(&st_del.db, &id_del)?
        {
            return Err(format!(
                "该账户正被策略组 {used_by} 使用，请先删除该策略组后再移除账户"
            ));
        }
        if st_del.orders.has_active_for_account(&id_del) {
            return Err("该账户仍有在途/未平挂单，请先撤单后再删除".to_string());
        }
        if st_del.pair_leases.has_lease_for_account(&id_del) {
            return Err("该账户所在策略组仍持有未核销仓位租约，请先确认平仓后再删除".to_string());
        }
        let vault = st_del.vault.store()?;
        crate::accounts::delete_account(&st_del.db, vault, &id_del)
    })
    .await
    .map_err(|e| abort_after_disconnect(format!("后台任务执行失败：{e}")))?;
    if let Err(e) = del_res {
        return Err(abort_after_disconnect(e));
    }
    state.orders.remove_account(&id);
    state.bus.remove_account_label(&id);
    state.bus.log("info", "账户", format!("[账户已移除] {tag}"));
    Ok(())
}

#[tauri::command]
pub fn get_vault_status(state: State<'_, Arc<AppState>>) -> Result<Option<String>, String> {
    Ok(state.vault.init_error().map(|e| e.to_string()))
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::update_account_inner;
    use crate::core::util::now_ms;
    use crate::strategy::testkit;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        #[test]
        fn prop_update_account_rotation_order_and_label(
            new_label in r"[A-Za-z][A-Za-z0-9_-]{0,10}",
            case_kind in 0u8..3,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let now = now_ms();
                let env = testkit::pair_env(now, testkit::input());
                let vault = crate::vault::VaultStore::open(&env.db.paths).expect("open vault");

                let mut init_creds = serde_json::Map::new();
                init_creds.insert(
                    "wallet_address".into(),
                    serde_json::Value::String("0x1111111111111111111111111111111111111111".into()),
                );
                init_creds.insert(
                    "agent_private_key".into(),
                    serde_json::Value::String(
                        "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
                    ),
                );
                let created = crate::accounts::create_account(
                    &env.db,
                    &vault,
                    "InitialAcc",
                    "hyperliquid",
                    init_creds,
                    Some(0.01),
                    Some(0.03),
                )
                .expect("create account");

                env.exec.sync.insert(created.id.clone(), env.fake_a.clone());
                assert!(env.exec.sync.adapter(&created.id).is_some());

                match case_kind {
                    0 => {
                        let mut rot = serde_json::Map::new();
                        rot.insert(
                            "wallet_address".into(),
                            serde_json::Value::String("0x2222222222222222222222222222222222222222".into()),
                        );
                        rot.insert(
                            "agent_private_key".into(),
                            serde_json::Value::String(
                                "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                                    .into(),
                            ),
                        );
                        let res = update_account_inner(
                            &env.db,
                            &vault,
                            &env.exec.sync,
                            None,
                            &env.exec.bus,
                            crate::accounts::AccountUpdateInput {
                                id: &created.id,
                                label: "   ",
                                exchange_id: "hyperliquid",
                                credentials: Some(rot),
                                maker_fee_pct: None,
                                taker_fee_pct: None,
                            },
                        )
                        .await;
                        assert!(res.is_err(), "blank label must fail validation");
                        assert!(
                            env.exec.sync.adapter(&created.id).is_some(),
                            "validation failure must NOT disconnect healthy live adapter"
                        );
                    }
                    1 => {
                        let mut empty_creds = serde_json::Map::new();
                        empty_creds.insert("wallet_address".into(), serde_json::Value::String("".into()));
                        empty_creds.insert("agent_private_key".into(), serde_json::Value::String("   ".into()));
                        let res = update_account_inner(
                            &env.db,
                            &vault,
                            &env.exec.sync,
                            None,
                            &env.exec.bus,
                            crate::accounts::AccountUpdateInput {
                                id: &created.id,
                                label: &new_label,
                                exchange_id: "hyperliquid",
                                credentials: Some(empty_creds),
                                maker_fee_pct: None,
                                taker_fee_pct: None,
                            },
                        )
                        .await;
                        assert!(res.is_ok(), "empty creds metadata edit must succeed: {:?}", res);
                        assert!(
                            env.exec.sync.adapter(&created.id).is_some(),
                            "empty credential strings must NOT disconnect active adapter"
                        );
                        let expected_tag = format!(
                            "{} · {}",
                            new_label,
                            crate::core::util::exchange_label("hyperliquid")
                        );
                        assert_eq!(env.exec.bus.account_tag(&created.id), expected_tag);
                    }
                    _ => {
                        let mut rot = serde_json::Map::new();
                        rot.insert(
                            "wallet_address".into(),
                            serde_json::Value::String("0x3333333333333333333333333333333333333333".into()),
                        );
                        rot.insert(
                            "agent_private_key".into(),
                            serde_json::Value::String(
                                "0xcccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                                    .into(),
                            ),
                        );
                        let res = update_account_inner(
                            &env.db,
                            &vault,
                            &env.exec.sync,
                            None,
                            &env.exec.bus,
                            crate::accounts::AccountUpdateInput {
                                id: &created.id,
                                label: &new_label,
                                exchange_id: "hyperliquid",
                                credentials: Some(rot),
                                maker_fee_pct: None,
                                taker_fee_pct: None,
                            },
                        )
                        .await;
                        assert!(res.is_ok(), "valid credential rotation must succeed: {:?}", res);
                        assert!(
                            env.exec.sync.adapter(&created.id).is_none(),
                            "valid credential rotation must disconnect old adapter"
                        );
                        let expected_tag = format!(
                            "{} · {}",
                            new_label,
                            crate::core::util::exchange_label("hyperliquid")
                        );
                        assert_eq!(env.exec.bus.account_tag(&created.id), expected_tag);
                    }
                }
            });
        }
    }
}

#[cfg(test)]
mod lifecycle_guard_tests {
    use super::{ACCOUNT_LIFECYCLE_LOCKS, LifecycleGuard};

    fn has_entry(id: &str) -> bool {
        ACCOUNT_LIFECYCLE_LOCKS
            .get()
            .is_some_and(|locks| crate::core::util::lock_recover(locks).contains_key(id))
    }

    #[tokio::test]
    async fn lifecycle_guard_prunes_on_early_return_and_waits_for_contended_holder() {
        let id = "test-lifecycle-guard-raii-early-return";
        // Early return drops guard and prunes map entry.
        let res: Result<(), &'static str> = async {
            let _g = LifecycleGuard::acquire(id).await;
            assert!(has_entry(id), "entry must exist while guard is held");
            Err("simulated early return")
        }
        .await;
        assert!(res.is_err());
        assert!(
            !has_entry(id),
            "entry must be pruned after LifecycleGuard drops on early return"
        );

        // Contended second waiter keeps the map entry alive until the last holder drops.
        let id2 = "test-lifecycle-guard-raii-contended";
        let g1 = LifecycleGuard::acquire(id2).await;
        assert!(has_entry(id2));
        let waiter = tokio::spawn(async move {
            let _g2 = LifecycleGuard::acquire(id2).await;
            assert!(
                has_entry(id2),
                "entry must remain while second holder holds LifecycleGuard"
            );
        });
        // Give the spawned task a moment to clone the Arc and await the mutex.
        tokio::task::yield_now().await;
        drop(g1);
        let _ = waiter.await;
        assert!(
            !has_entry(id2),
            "entry must be pruned once the last LifecycleGuard drops"
        );
    }
}
