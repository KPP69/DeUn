use crate::AppState;
use std::sync::Arc;
use tauri::State;

// ---------------------------------------------------------------------------
// Orders (phase 5A §4) — every write goes through the execution
// engine (intent → risk → execution → adapter). The commands below
// are thin wrappers: they build the deps and hand over.
// ---------------------------------------------------------------------------

fn exec_deps(state: &State<'_, Arc<AppState>>) -> crate::execution::ExecDeps {
    super::exec_deps(state)
}

fn validate_account_id(account_id: &str) -> Result<String, String> {
    let account_id = account_id.trim();
    if account_id.is_empty() {
        return Err("账户 ID 不能为空".to_string());
    }
    Ok(account_id.to_string())
}

/// Validate and trim `account_id` and `symbol` consistently across order commands.
/// Preserves symbol casing so the execution layer can match catalog rows verbatim.
fn validate_account_and_symbol(account_id: &str, symbol: &str) -> Result<(String, String), String> {
    let account_id = validate_account_id(account_id)?;
    let symbol = symbol.trim();
    if symbol.is_empty() {
        return Err("交易标的不能为空".to_string());
    }
    Ok((account_id, symbol.to_string()))
}

fn intent_from_input(
    input: crate::core::types::PlaceOrderInput,
) -> Result<crate::execution::PlaceIntent, String> {
    let (account_id, symbol) = validate_account_and_symbol(&input.account_id, &input.symbol)?;
    Ok(crate::execution::PlaceIntent {
        account_id,
        // No case rewrite here either: the execution layer looks
        // the symbol up case-insensitively and uses the catalog
        // row's symbol verbatim downstream (rule 2.2).
        symbol,
        side: input.side,
        order_type: input.order_type,
        quantity: input.quantity,
        price: input.price,
        // Manual orders pass false unless this is a close / TP/SL
        // (reduceOnly) — the strategy runner sets it for its own
        // balancing orders; the trigger fields ride through as-is
        // (None for ordinary orders).
        reduce_only: input.reduce_only.unwrap_or(false),
        trigger_px: input.trigger_px,
        tpsl: input.tpsl,
        is_market: input.is_market,
        trigger_is_market: input.trigger_is_market,
        origin: "manual".to_string(),
        client_order_id: None,
        trigger_slippage_bps: None,
    })
}

/// Place one order. Returns the order record — Open / Filled /
/// Unresolved are all Ok (Unresolved is a result the user must see,
/// with the reason in `error`); definite failures are Err.
#[tauri::command]
pub async fn place_order(
    state: State<'_, Arc<AppState>>,
    input: crate::core::types::PlaceOrderInput,
) -> Result<crate::core::types::OrderInfo, String> {
    let intent = intent_from_input(input)?;
    let deps = exec_deps(&state);
    crate::execution::place_order(&deps, intent).await
}

/// Atomically place a paired `(SL, TP)` protection bracket on venues that
/// require whole-position atomic TP/SL (e.g. Arcus), or fall back to two
/// independent trigger orders on all other venues.
#[tauri::command]
pub async fn place_tpsl_pair(
    state: State<'_, Arc<AppState>>,
    sl: crate::core::types::PlaceOrderInput,
    tp: crate::core::types::PlaceOrderInput,
) -> Result<Vec<crate::core::types::OrderInfo>, String> {
    let mut sl_intent = intent_from_input(sl)?;
    let mut tp_intent = intent_from_input(tp)?;
    sl_intent.reduce_only = true;
    tp_intent.reduce_only = true;
    sl_intent.tpsl = Some("sl".to_string());
    tp_intent.tpsl = Some("tp".to_string());
    let deps = exec_deps(&state);
    let (sl_info, tp_info) =
        crate::execution::place_position_tpsl_pair(&deps, sl_intent, tp_intent).await?;
    Ok(vec![sl_info, tp_info])
}

/// Cancel one order and wait for the result. `order_id` is the
/// exchange oid (from the open-orders list) or a cloid.
#[tauri::command]
pub async fn cancel_order(
    state: State<'_, Arc<AppState>>,
    account_id: String,
    order_id: String,
    symbol: String,
) -> Result<crate::core::types::OrderInfo, String> {
    let (account_id, symbol) = validate_account_and_symbol(&account_id, &symbol)?;
    let order_id = order_id.trim();
    if order_id.is_empty() {
        return Err("订单号不能为空".to_string());
    }
    let deps = exec_deps(&state);
    crate::execution::cancel_order(&deps, &account_id, order_id, &symbol).await
}

/// Live open orders from the in-memory `OrderStore` (maintained by private WS & background reconcile).
#[tauri::command]
pub async fn list_open_orders(
    state: State<'_, Arc<AppState>>,
    account_id: String,
) -> Result<Vec<crate::core::types::OrderInfo>, String> {
    let account_id = validate_account_id(&account_id)?;
    let deps = exec_deps(&state);
    crate::execution::list_open_orders(&deps, &account_id).await
}

/// Order records kept by the execution engine (newest first).
/// Supports optional `limit` and `since_ts` for bounded incremental queries.
#[tauri::command]
pub fn list_order_records(
    state: State<'_, Arc<AppState>>,
    limit: Option<usize>,
    since_ts: Option<i64>,
) -> Vec<crate::core::types::OrderInfo> {
    let mut rows = state.orders.list();
    if let Some(ts) = since_ts {
        rows.retain(|o| o.updated_at >= ts);
    }
    let max = limit.unwrap_or(2_000).min(2_000);
    rows.truncate(max);
    rows
}

/// Recorded fills (newest first). Supports optional `limit` and `since_ts`.
#[tauri::command]
pub fn list_order_fills(
    state: State<'_, Arc<AppState>>,
    limit: Option<usize>,
    since_ts: Option<i64>,
) -> Vec<crate::core::types::TradeInfo> {
    let mut rows = state.orders.list_fills();
    if let Some(ts) = since_ts {
        rows.retain(|f| f.timestamp >= ts);
    }
    let max = limit.unwrap_or(2_000).min(2_000);
    rows.truncate(max);
    rows
}

#[tauri::command]
pub async fn get_today_trading_summary(
    state: State<'_, Arc<AppState>>,
    start_ms: i64,
) -> Result<crate::data_engine::TodayTradingSummary, String> {
    if start_ms < 0 {
        return Err("start_ms 不能为负数".to_string());
    }
    state.db.get_today_trading_summary_async(start_ms).await
}

#[cfg(test)]
mod tests {
    use super::{validate_account_and_symbol, validate_account_id};

    #[test]
    fn validate_account_and_symbol_trims_and_preserves_case() {
        let (acc, sym) = validate_account_and_symbol("  acc-1  ", "  BTC-USDC \t")
            .expect("valid inputs should pass");
        assert_eq!(acc, "acc-1");
        assert_eq!(sym, "BTC-USDC");
    }

    #[test]
    fn validate_account_and_symbol_rejects_empty_account_id() {
        let err = validate_account_and_symbol("   ", "BTC").unwrap_err();
        assert!(err.contains("账户"), "unexpected error: {err}");
    }

    #[test]
    fn validate_account_and_symbol_rejects_empty_symbol() {
        let err = validate_account_and_symbol("acc-1", " \n\t ").unwrap_err();
        assert!(err.contains("标的"), "unexpected error: {err}");
    }

    #[test]
    fn validate_account_id_trims_and_rejects_empty() {
        assert_eq!(validate_account_id("  acc-42 \t").unwrap(), "acc-42");
        let err = validate_account_id(" \n\t ").unwrap_err();
        assert_eq!(err, "账户 ID 不能为空");
    }
}
