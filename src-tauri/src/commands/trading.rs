//! Manual trading, order query, and fill history Tauri IPC commands.

use std::sync::Arc;
use std::time::Duration;

use deun_core::{OrderInfo, OrderRequest, PlaceOrderInput, TradeInfo};
use tauri::State;

use crate::state::AppState;

#[tauri::command]
pub async fn place_order(
    state: State<'_, Arc<AppState>>,
    input: PlaceOrderInput,
) -> Result<OrderInfo, String> {
    let exchange_id = state
        .accounts
        .get_exchange_id(&input.account_id)
        .ok_or_else(|| format!("账户未连接：{}", state.account_display_tag(&input.account_id)))?;

    let req = OrderRequest {
        exchange_id,
        account_id: input.account_id,
        symbol: input.symbol,
        side: input.side,
        order_type: input.order_type,
        quantity: input.quantity,
        price: if input.price > 0.0 {
            Some(input.price)
        } else {
            None
        },
        client_order_id: None,
        reduce_only: input.reduce_only.unwrap_or(false),
        trigger_px: input.trigger_px,
        tpsl: input.tpsl,
        is_market: input.is_market,
        trigger_is_market: input.trigger_is_market,
    };

    let is_immediate_type = req.order_type.eq_ignore_ascii_case("ioc")
        || req.order_type.eq_ignore_ascii_case("market");
    let account_id = req.account_id.clone();
    let ord = state
        .execution
        .place_order(req, "manual")
        .await
        .map_err(|e| e.to_string())?;
    if is_immediate_type && !ord.status.is_terminal() {
        let cloid = ord.client_order_id.clone();
        return Ok(state
            .reconcile
            .wait_order_settled(&account_id, &cloid, ord, Duration::from_secs(5))
            .await);
    }
    Ok(ord)
}

#[tauri::command]
pub async fn cancel_order(
    state: State<'_, Arc<AppState>>,
    account_id: String,
    order_id: String,
    symbol: String,
) -> Result<OrderInfo, String> {
    state
        .execution
        .cancel_order(&account_id, &order_id, &symbol)
        .await
        .map_err(|e| e.to_string())
}

#[tauri::command]
pub async fn list_open_orders(
    state: State<'_, Arc<AppState>>,
    account_id: String,
) -> Result<Vec<OrderInfo>, String> {
    // Trigger one open-order reconcile pass when account is connected.
    let _ = state.reconcile.reconcile_account_open_orders(&account_id).await;
    Ok(state.orders.active_orders(Some(&account_id)))
}

#[tauri::command]
pub fn list_order_records(state: State<'_, Arc<AppState>>) -> Vec<OrderInfo> {
    let mut out = state.orders.active_orders(None);
    out.extend(state.orders.history_orders(None, 500));
    out
}

#[tauri::command]
pub fn list_order_fills(state: State<'_, Arc<AppState>>) -> Vec<TradeInfo> {
    state.recent_fills()
}
