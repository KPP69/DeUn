//! Account management, credential vault, system info, and proxy IPC commands.

use std::sync::Arc;

use deun_core::{AccountLive, VenueSchema};
use deun_venues::common::now_ms;
use deun_venues::transport::proxy;
use serde::{Deserialize, Serialize};
use tauri::State;

use crate::state::{AppState, venue_display_name};
use crate::storage::AccountView;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AppInfo {
    pub name: String,
    pub version: String,
    pub data_dir: String,
    pub db_path: String,
    pub portable: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyState {
    pub custom: Option<String>,
    pub effective: Option<String>,
}

#[tauri::command]
pub fn get_app_info(state: State<'_, Arc<AppState>>) -> AppInfo {
    AppInfo {
        name: "DeUn".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        data_dir: state.data_dir.display().to_string(),
        db_path: state.storage.db_path().display().to_string(),
        portable: state.portable,
    }
}

fn read_proxy_state() -> ProxyState {
    ProxyState {
        custom: proxy::read_proxy_file(),
        effective: proxy::resolve_proxy(),
    }
}

#[tauri::command]
pub async fn get_vault_status(state: State<'_, Arc<AppState>>) -> Result<Option<String>, String> {
    Ok(state.storage.vault_status())
}

#[tauri::command]
pub fn get_venue_schemas() -> Vec<VenueSchema> {
    deun_venues::venue_schemas()
}

#[tauri::command]
pub async fn get_proxy() -> ProxyState {
    read_proxy_state()
}

#[tauri::command]
pub async fn set_proxy(state: State<'_, Arc<AppState>>, url: String) -> Result<ProxyState, String> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        if let Err(e) = proxy::write_proxy_file(None) {
            state.push_log("error", "代理", format!("清除代理配置失败：{e}"));
            return Err(e);
        }
        state.push_log("info", "代理", "已清除自定义代理，恢复系统代理自动检测");
    } else {
        if let Err(e) = proxy::write_proxy_file(Some(trimmed)) {
            state.push_log("error", "代理", format!("更新代理配置失败：{e}"));
            return Err(e);
        }
        state.push_log(
            "info",
            "代理",
            format!("已更新代理配置：{}", proxy::redact_proxy_url(trimmed)),
        );
    }

    // P1-4: Hot-rebuild shared HTTP client & asynchronously reconnect public market WS + connected accounts.
    deun_venues::transport::reset_http_client();
    let bg_state = Arc::clone(&state);
    tokio::spawn(async move {
        let rt_count = bg_state.realtime.reconnect_all();
        let acc_count = bg_state.accounts.reconnect_all_accounts().await;
        bg_state.push_log(
            "info",
            "代理",
            format!("代理热切换已生效：重建 {rt_count} 条行情 WS、重连 {acc_count} 个已连接账户（未撤单/未平仓）"),
        );
    });

    Ok(read_proxy_state())
}

#[tauri::command]
pub async fn list_accounts(state: State<'_, Arc<AppState>>) -> Result<Vec<AccountView>, String> {
    let st = Arc::clone(&state);
    let mut rows = tokio::task::spawn_blocking(move || st.storage.list_accounts())
        .await
        .map_err(|e| format!("读取账户列表任务失败：{e}"))??;
    for row in &mut rows {
        if let Some(live) = state.accounts.get_live(&row.id) {
            row.status = live.status;
        } else if state.accounts.get_venue(&row.id).is_some() {
            row.status = "connected".to_string();
        }
    }
    Ok(rows)
}

#[tauri::command]
pub async fn create_account(
    state: State<'_, Arc<AppState>>,
    label: String,
    exchange_id: String,
    credentials: serde_json::Value,
    maker_fee_pct: Option<f64>,
    taker_fee_pct: Option<f64>,
) -> Result<AccountView, String> {
    let venue = match deun_venues::find_public_venue(&exchange_id) {
        Some(v) => v,
        None => {
            let err = format!("未知交易所：{exchange_id}");
            state.push_log("error", "账户", format!("添加账户失败：{err}"));
            return Err(err);
        }
    };
    let creds_map = match credentials.as_object() {
        Some(m) => m,
        None => {
            let err = "凭证格式必须为 JSON 对象".to_string();
            state.push_log("error", "账户", format!("添加账户失败：{err}"));
            return Err(err);
        }
    };
    let masked = match venue.validate_credentials(creds_map) {
        Ok(m) => m,
        Err(e) => {
            state.push_log("error", "账户", format!("添加账户失败：{e}"));
            return Err(e);
        }
    };

    let id = uuid::Uuid::new_v4().to_string();
    let label = if label.trim().is_empty() {
        format!("{} 账户", venue.display_name())
    } else {
        label.trim().to_string()
    };
    let st = Arc::clone(&state);
    let mk = maker_fee_pct.unwrap_or(0.0);
    let tk = taker_fee_pct.unwrap_or(0.0);
    let view = match tokio::task::spawn_blocking(move || {
        st.storage
            .create_account(id, label, exchange_id, masked, &credentials, mk, tk)
    })
    .await
    .map_err(|e| format!("保存账户任务失败：{e}"))
    .and_then(|r| r)
    {
        Ok(v) => v,
        Err(e) => {
            state.push_log("error", "账户", format!("添加账户失败：{e}"));
            return Err(e);
        }
    };
    state
        .accounts
        .set_account_fees(&view.id, view.maker_fee_pct, view.taker_fee_pct);
    state.push_log(
        "info",
        "账户",
        format!(
            "已添加账户：{} · {}",
            venue_display_name(&view.exchange_id),
            view.label
        ),
    );
    Ok(view)
}

pub(crate) async fn update_account_inner(
    state: &AppState,
    id: String,
    label: String,
    exchange_id: String,
    credentials: Option<serde_json::Value>,
    maker_fee_pct: Option<f64>,
    taker_fee_pct: Option<f64>,
) -> Result<AccountView, String> {
    let venue = match deun_venues::find_public_venue(&exchange_id) {
        Some(v) => v,
        None => {
            let err = format!("未知交易所：{exchange_id}");
            state.push_log("error", "账户", format!("更新账户失败：{err}"));
            return Err(err);
        }
    };
    let has_new_creds = credentials
        .as_ref()
        .and_then(|v| v.as_object())
        .is_some_and(|m| !m.is_empty());
    let masked = if let Some(ref creds) = credentials {
        let creds_map = match creds.as_object() {
            Some(m) => m,
            None => {
                let err = "凭证格式必须为 JSON 对象".to_string();
                state.push_log("error", "账户", format!("更新账户失败：{err}"));
                return Err(err);
            }
        };
        match venue.validate_credentials(creds_map) {
            Ok(m) => Some(m),
            Err(e) => {
                state.push_log("error", "账户", format!("更新账户失败：{e}"));
                return Err(e);
            }
        }
    } else {
        None
    };

    let view = match state.storage.update_account(
        &id,
        label.trim().to_string(),
        exchange_id,
        masked,
        credentials.as_ref(),
        maker_fee_pct,
        taker_fee_pct,
    ) {
        Ok(v) => v,
        Err(e) => {
            state.push_log("error", "账户", format!("更新账户失败：{e}"));
            return Err(e);
        }
    };
    state
        .accounts
        .set_account_fees(&view.id, view.maker_fee_pct, view.taker_fee_pct);

    if has_new_creds && state.accounts.get_venue(&id).is_some() {
        state.accounts.disconnect_account(&id).await;
        state.push_log(
            "info",
            "账户",
            format!(
                "密钥已更新，已断开旧连接，请重新连接生效：{} · {}",
                venue_display_name(&view.exchange_id),
                view.label
            ),
        );
    } else {
        state.push_log(
            "info",
            "账户",
            format!("已更新账户：{} · {}", venue_display_name(&view.exchange_id), view.label),
        );
    }
    Ok(view)
}

#[tauri::command]
pub async fn update_account(
    state: State<'_, Arc<AppState>>,
    id: String,
    label: String,
    exchange_id: String,
    credentials: Option<serde_json::Value>,
    maker_fee_pct: Option<f64>,
    taker_fee_pct: Option<f64>,
) -> Result<AccountView, String> {
    update_account_inner(
        state.inner(),
        id,
        label,
        exchange_id,
        credentials,
        maker_fee_pct,
        taker_fee_pct,
    )
    .await
}

#[tauri::command]
pub async fn delete_account(state: State<'_, Arc<AppState>>, id: String) -> Result<(), String> {
    // Resolve friendly display tag before deleting from storage.
    let tag = state.account_display_tag(&id);
    // Delete in storage first so referenced accounts fail fast without disconnecting live sessions.
    if let Err(e) = state.storage.delete_account(&id) {
        state.push_log("error", "账户", format!("删除账户 {tag} 失败：{e}"));
        return Err(e);
    }
    state.accounts.remove_account_fees(&id);
    state.accounts.disconnect_account(&id).await;
    state.push_log("info", "账户", format!("已删除账户：{tag}"));
    Ok(())
}

#[tauri::command]
pub async fn connect_account(
    state: State<'_, Arc<AppState>>,
    id: String,
) -> Result<AccountLive, String> {
    let tag = state.account_display_tag(&id);
    let (exchange_id, creds) = match state.storage.decrypt_account_credentials(&id) {
        Ok(pair) => pair,
        Err(e) => {
            state.push_log("error", "账户", format!("{tag} 连接失败：{e}"));
            return Err(e);
        }
    };
    if let Err(e) = state
        .accounts
        .connect_account(id.clone(), exchange_id.clone(), &creds)
        .await
    {
        state.push_log("error", "账户", format!("{tag} 连接失败：{e}"));
        return Err(e);
    }
    state.push_log("info", "账户", format!("{tag} 已连接"));

    if let Some(live) = state.accounts.get_live(&id) {
        return Ok(live);
    }
    Ok(AccountLive {
        account_id: id,
        adapter_id: exchange_id,
        wallet_key: None,
        status: "connected".to_string(),
        latency_ms: None,
        equity_usd: 0.0,
        available_usd: None,
        pnl_usd: None,
        currency: "USDC".to_string(),
        positions: vec![],
        error: None,
        source: "rest".to_string(),
        degraded: false,
        ts: now_ms(),
    })
}

#[tauri::command]
pub async fn disconnect_account(state: State<'_, Arc<AppState>>, id: String) -> Result<(), String> {
    let tag = state.account_display_tag(&id);
    state.accounts.disconnect_account(&id).await;
    state.push_log("info", "账户", format!("{tag} 已断开连接"));
    Ok(())
}

#[tauri::command]
pub async fn list_account_live(state: State<'_, Arc<AppState>>) -> Result<Vec<AccountLive>, String> {
    Ok(state.accounts.all_live())
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use deun_core::{Order, OrderInfo, OrderRequest, PrivateVenue, TradeInfo, VenueError, VenueResult};

    struct StubVenue;

    #[async_trait]
    impl PrivateVenue for StubVenue {
        fn id(&self) -> &str {
            "hyperliquid"
        }
        fn name(&self) -> &str {
            "Hyperliquid"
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
        async fn place_order(&self, _req: OrderRequest) -> VenueResult<Order> {
            Err(VenueError::Unsupported("stub"))
        }
        async fn cancel_order(&self, _account_id: &str, _oid: &str, _sym: &str) -> VenueResult<()> {
            Ok(())
        }
        async fn query_order_by_cloid(&self, _a: &str, _c: &str) -> VenueResult<OrderInfo> {
            Err(VenueError::Unsupported("stub"))
        }
        async fn query_order_by_oid(&self, _a: &str, _o: u64) -> VenueResult<OrderInfo> {
            Err(VenueError::Unsupported("stub"))
        }
        async fn query_fills(&self, _a: &str, _c: &str) -> VenueResult<Vec<TradeInfo>> {
            Ok(vec![])
        }
    }

    #[tokio::test]
    async fn update_account_credential_rotation_disconnects_only_on_valid_new_creds() {
        let dir = std::env::temp_dir().join(format!(
            "deun_acc_rot_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let state = AppState::init(dir.clone(), true).unwrap();
        let valid_creds = serde_json::json!({
            "wallet_address": "0x1111111111111111111111111111111111111111",
            "agent_private_key": "0x2222222222222222222222222222222222222222222222222222222222222222"
        });
        let created = state
            .storage
            .create_account(
                "acc-rot-1".into(),
                "Main".into(),
                "hyperliquid".into(),
                "0x1111...1111".into(),
                &valid_creds,
                0.01,
                0.04,
            )
            .unwrap();
        state
            .accounts
            .register_venue(created.id.clone(), "hyperliquid".into(), Arc::new(StubVenue), false)
            .await
            .unwrap();

        update_account_inner(
            &state,
            created.id.clone(),
            "MainRenamed".into(),
            "hyperliquid".into(),
            None,
            Some(0.02),
            Some(0.05),
        )
        .await
        .unwrap();
        assert!(state.accounts.get_venue(&created.id).is_some());

        let bad = serde_json::json!({"wallet_address": "not-an-address"});
        assert!(
            update_account_inner(
                &state,
                created.id.clone(),
                "MainRenamed".into(),
                "hyperliquid".into(),
                Some(bad),
                None,
                None,
            )
            .await
            .is_err()
        );
        assert!(state.accounts.get_venue(&created.id).is_some());

        let rotated = serde_json::json!({
            "wallet_address": "0x3333333333333333333333333333333333333333",
            "agent_private_key": "0x4444444444444444444444444444444444444444444444444444444444444444"
        });
        update_account_inner(
            &state,
            created.id.clone(),
            "MainRotated".into(),
            "hyperliquid".into(),
            Some(rotated),
            None,
            None,
        )
        .await
        .unwrap();
        assert!(state.accounts.get_venue(&created.id).is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
