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
    let tag = state.account_display_tag(&input.account_id);
    let side_label = if input.side.eq_ignore_ascii_case("buy") {
        "买入"
    } else {
        "卖出"
    };
    let symbol_log = input.symbol.clone();
    let qty_log = input.quantity;
    let exchange_id = match state.accounts.get_exchange_id(&input.account_id) {
        Some(ex) => ex,
        None => {
            let err = format!("账户未连接：{tag}");
            state.push_log(
                "error",
                "交易",
                format!("{tag} {symbol_log} {side_label} 下单失败：{err}"),
            );
            return Err(err);
        }
    };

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
    let ord = match state.execution.place_order(req, "manual").await {
        Ok(o) => o,
        Err(e) => {
            let msg = e.to_string();
            state.push_log(
                "error",
                "交易",
                format!("{tag} {symbol_log} {side_label} {qty_log} 下单失败：{msg}"),
            );
            return Err(msg);
        }
    };
    let final_ord = if is_immediate_type && !ord.status.is_terminal() {
        let cloid = ord.client_order_id.clone();
        state
            .reconcile
            .wait_order_settled(&account_id, &cloid, ord, Duration::from_secs(5))
            .await
    } else {
        ord
    };
    match final_ord.status {
        deun_core::OrderStatus::Rejected | deun_core::OrderStatus::Failed => {
            let reason = final_ord
                .error
                .as_deref()
                .unwrap_or(final_ord.status.label_zh());
            state.push_log(
                "error",
                "交易",
                format!("{tag} {symbol_log} {side_label} 下单未通过：{reason}"),
            );
        }
        deun_core::OrderStatus::Unresolved => {
            let reason = final_ord
                .error
                .as_deref()
                .unwrap_or("交易所响应超时，已转入自动对账");
            state.push_log(
                "warn",
                "交易",
                format!("{tag} {symbol_log} {side_label} 订单待确认：{reason}"),
            );
        }
        _ => {
            state.push_log(
                "info",
                "交易",
                format!(
                    "{tag} {symbol_log} {side_label} {}（{}）",
                    final_ord.quantity,
                    final_ord.status.label_zh()
                ),
            );
        }
    }
    Ok(final_ord)
}

#[tauri::command]
pub async fn cancel_order(
    state: State<'_, Arc<AppState>>,
    account_id: String,
    order_id: String,
    symbol: String,
) -> Result<OrderInfo, String> {
    let tag = state.account_display_tag(&account_id);
    match state
        .execution
        .cancel_order(&account_id, &order_id, &symbol)
        .await
    {
        Ok(ord) => {
            state.push_log(
                "info",
                "交易",
                format!("{tag} {symbol} 撤单成功（{}）", ord.status.label_zh()),
            );
            Ok(ord)
        }
        Err(e) => {
            let msg = e.to_string();
            state.push_log("error", "交易", format!("{tag} {symbol} 撤单失败：{msg}"));
            Err(msg)
        }
    }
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
pub async fn list_order_records(state: State<'_, Arc<AppState>>) -> Result<Vec<OrderInfo>, String> {
    let mut out = state.orders.active_orders(None);
    out.extend(state.orders.history_orders(None, 500));
    Ok(out)
}

#[tauri::command]
pub async fn list_order_fills(state: State<'_, Arc<AppState>>) -> Result<Vec<TradeInfo>, String> {
    Ok(state.recent_fills())
}
