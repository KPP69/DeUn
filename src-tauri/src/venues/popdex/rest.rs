//! PopDEX REST sync, account/position/order/fill/funding parsers, and polling loop.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::catalog::PopdexMarketSpec;
use super::{PopdexAdapter, Snapshot, POPDEX_REST_URL};
use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};
use crate::core::types::{FundingPayment, LivePosition, Order, OrderInfo, OrderStatus, TradeInfo};
use crate::core::util::{now_ms, parse_finite_f64};
use crate::venues::common::{id_str, to_ms, LiveSnapshotPayload};
use crate::venues::ExchangeAdapter;

pub(crate) const MARKETS_TTL: Duration = Duration::from_secs(60);

pub(crate) fn percent_encode_query_component(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

fn parse_i64_any(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok()))
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

pub(crate) fn extract_popdex_error_code(v: &Value) -> Option<String> {
    if let Some(s) = v["code"].as_str() {
        let t = s.trim();
        if !t.is_empty() && t != "200" && t != "0" {
            return Some(t.to_string());
        }
    } else if let Some(n) = v["code"].as_i64() {
        if n != 200 && n != 0 {
            return Some(n.to_string());
        }
    } else if let Some(n) = v["code"].as_u64() {
        if n != 200 && n != 0 {
            return Some(n.to_string());
        }
    }
    None
}

pub(crate) fn unwrap_rest_data<'a>(v: &'a Value, ctx: &str) -> Result<&'a Value, String> {
    if let Some(code) = extract_popdex_error_code(v) {
        let msg = crate::venues::common::sanitize_http_error_body(
            v["msg"].as_str().unwrap_or("unknown error"),
            200,
        );
        return Err(format!("PopDEX {ctx} 错误 code={code}: {msg}"));
    }
    Ok(&v["data"])
}

pub(crate) fn parse_position_mode(data: &Value) -> Result<bool, String> {
    let mode = data
        .get("positionMode")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "PopDEX settings 缺少有效的 positionMode 字段".to_string())?;
    match mode.to_ascii_lowercase().as_str() {
        "hedge" => Ok(true),
        "oneway" | "one_way" | "one-way" => Ok(false),
        other => Err(format!("PopDEX settings 未知 positionMode={other}")),
    }
}

pub(crate) fn should_use_stale_settings(
    cached_elapsed: Option<Duration>,
    max_stale: Duration,
) -> bool {
    cached_elapsed.is_some_and(|e| e < max_stale)
}

pub(crate) fn map_popdex_order_status(status: &str) -> OrderStatus {
    match status.to_ascii_lowercase().as_str() {
        "waittosend" | "pendingnew" | "newaccept" | "waittotrigger" | "open" | "new" | "pendingcancel" => {
            OrderStatus::Open
        }
        "partiallyfilled" | "partially_filled" => OrderStatus::PartiallyFilled,
        "fullyfilled" | "filled" | "alreadytrigger" => OrderStatus::Filled,
        "cancelled" | "canceled" | "partiallyfilledcancelled" => {
            OrderStatus::Canceled
        }
        "expired" => OrderStatus::Expired,
        "rejected" | "failed" => OrderStatus::Rejected,
        _ => OrderStatus::Unresolved,
    }
}

pub(crate) fn parse_side(v: &Value) -> String {
    match v.as_str().unwrap_or("").to_ascii_lowercase().as_str() {
        "buy" | "long" | "bid" => "buy".to_string(),
        "sell" | "short" | "ask" => "sell".to_string(),
        _ => String::new(),
    }
}

pub(crate) fn parse_position_side(v: &Value) -> Option<String> {
    match v.as_str().unwrap_or("").to_ascii_lowercase().as_str() {
        "long" | "buy" => Some("long".to_string()),
        "short" | "sell" => Some("short".to_string()),
        _ => None,
    }
}

fn sum_fee_detail_usd(v: &Value) -> Option<(f64, Option<String>)> {
    let arr = v.as_array()?;
    if arr.is_empty() {
        return None;
    }
    let mut sum = 0.0;
    let mut ccy: Option<String> = None;
    let mut found = false;
    for row in arr {
        if let Some(fee) = parse_finite_f64(&row["fee"]) {
            sum += fee;
            found = true;
            if ccy.is_none() {
                ccy = row["feeToken"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string());
            }
        }
    }
    if found {
        Some((sum, ccy))
    } else {
        None
    }
}

/// Parsed PopDEX futures position update (shared by REST `/positions` and WS `position`).
#[derive(Debug, Clone)]
pub(crate) enum ParsedPopdexPosition {
    Active(LivePosition),
    Closed { symbol: String, side: Option<String> },
}

/// Parse one PopDEX futures position JSON item.
/// Returns `Ok(None)` for non-Futures items and `Err` on malformed Futures rows (fail-closed).
pub(crate) fn parse_position_item(p: &Value) -> Result<Option<ParsedPopdexPosition>, String> {
    let cat = p["category"].as_str().unwrap_or("Futures");
    if !cat.eq_ignore_ascii_case("Futures") {
        return Ok(None);
    }
    let symbol = p["symbol"].as_str().unwrap_or("").trim().to_string();
    if symbol.is_empty() {
        return Err("PopDEX 持仓缺少合法 symbol".to_string());
    }
    let raw_qty = parse_finite_f64(&p["holdQty"]).ok_or_else(|| {
        format!(
            "PopDEX 持仓 {symbol} 缺少合法 holdQty: {}",
            p["holdQty"]
        )
    })?;
    let qty = raw_qty.abs();
    let side_opt = parse_position_side(&p["positionSide"]);
    if qty <= 0.0 {
        return Ok(Some(ParsedPopdexPosition::Closed {
            symbol,
            side: side_opt,
        }));
    }
    let side = side_opt.ok_or_else(|| {
        format!(
            "PopDEX 持仓 {symbol} 缺少合法 positionSide: {}",
            p["positionSide"]
        )
    })?;
    let entry_price = parse_finite_f64(&p["avgOpenPrice"])
        .filter(|v| *v > 0.0)
        .or_else(|| parse_finite_f64(&p["markPrice"]).filter(|v| *v > 0.0))
        .unwrap_or(0.0);
    let mark_price = parse_finite_f64(&p["markPrice"])
        .filter(|v| *v > 0.0)
        .unwrap_or(entry_price);
    let unrealized_pnl = parse_finite_f64(&p["unPnl"]).unwrap_or_else(|| {
        if entry_price > 0.0 && mark_price > 0.0 {
            let dir = if side == "long" { 1.0 } else { -1.0 };
            (mark_price - entry_price) * qty * dir
        } else {
            0.0
        }
    });
    let liquidation_price = parse_finite_f64(&p["liquidationPrice"]).filter(|p| *p > 0.0);
    let margin_used = parse_finite_f64(&p["initialMargin"]).filter(|m| *m >= 0.0);
    let leverage = parse_finite_f64(&p["symbolLeverage"]).filter(|l| *l > 0.0);
    let is_isolated = p["marginMode"]
        .as_str()
        .map(|m| m.eq_ignore_ascii_case("Isolated"));
    let cum_funding_usd = parse_finite_f64(&p["fundingFee"]);

    Ok(Some(ParsedPopdexPosition::Active(LivePosition {
        symbol,
        side,
        qty,
        entry_price,
        mark_price,
        unrealized_pnl,
        liquidation_price,
        margin_used,
        is_isolated,
        leverage,
        cum_funding_usd,
    })))
}

/// Case-insensitive check that a parsed PopDEX order actually belongs to `cloid` / `clean`.
pub(crate) fn matches_popdex_cloid(order: &Order, cloid: &str, clean: &str) -> bool {
    let raw = cloid.trim();
    let order_cloid = order.client_order_id.trim();
    let order_id = order.order_id.trim();
    (!order_cloid.is_empty()
        && (order_cloid.eq_ignore_ascii_case(clean)
            || (!raw.is_empty() && order_cloid.eq_ignore_ascii_case(raw))))
        || (!order_id.is_empty()
            && (order_id.eq_ignore_ascii_case(clean)
                || (!raw.is_empty() && order_id.eq_ignore_ascii_case(raw))))
}

/// Detect whether a PopDEX order JSON payload represents a plan / trigger / TP-SL order.
pub(crate) fn is_popdex_plan_order_payload(item: &Value) -> bool {
    item["plan"].is_object()
        || item["tpsl"].is_object()
        || item["orderType"].as_str().is_some_and(|s| {
            s.eq_ignore_ascii_case("plan") || s.eq_ignore_ascii_case("trigger")
        })
        || item["type"].as_str().is_some_and(|s| {
            s.eq_ignore_ascii_case("plan") || s.eq_ignore_ascii_case("trigger")
        })
        || item["status"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("waittotrigger"))
        || parse_finite_f64(&item["triggerPrice"]).is_some_and(|p| p > 0.0)
}

/// Parse `/api/v1/account/{wallet}/overview` + `/api/v1/account/{wallet}/positions`.
pub(crate) fn parse_account_snapshot(
    overview_v: &Value,
    positions_v: &Value,
) -> Result<Snapshot, String> {
    let ov = unwrap_rest_data(overview_v, "overview")?;
    let equity_usd = parse_finite_f64(&ov["accountEquity"]).ok_or_else(|| {
        format!(
            "PopDEX overview 缺少合法 accountEquity: {}",
            ov["accountEquity"]
        )
    })?;
    let available_usd = parse_finite_f64(&ov["availableMargin"]);

    let pos_data = unwrap_rest_data(positions_v, "positions")?;
    let mut positions = Vec::new();
    let mut pnl_sum = 0.0;
    if let Some(arr) = pos_data.as_array() {
        for p in arr {
            if let Some(ParsedPopdexPosition::Active(pos)) = parse_position_item(p)? {
                pnl_sum += pos.unrealized_pnl;
                positions.push(pos);
            }
        }
    }

    Ok(Snapshot {
        equity_usd,
        available_usd,
        pnl_usd: pnl_sum,
        positions,
    })
}

/// Parse one regular order object from `/orders`, `/order`, `/history/orders`, or WS `order`.
pub(crate) fn parse_order_item(item: &Value, account_id: &str, exchange_id: &str) -> Option<Order> {
    let order_id = id_str(&item["orderId"]);
    let client_order_id = item["clientOid"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| if order_id.is_empty() { String::new() } else { format!("{account_id}:oid:{order_id}") });
    if order_id.is_empty() && client_order_id.is_empty() {
        return None;
    }
    let symbol = item["symbol"].as_str().unwrap_or("").trim().to_string();
    if symbol.is_empty() {
        return None;
    }
    let side = parse_side(&item["side"]);
    let order_type = item["type"]
        .as_str()
        .or_else(|| item["orderType"].as_str())
        .unwrap_or("limit")
        .to_ascii_lowercase();
    let quantity = parse_finite_f64(&item["qty"]).unwrap_or(0.0);
    let filled_quantity = parse_finite_f64(&item["filledQty"]).unwrap_or(0.0);
    let price = parse_finite_f64(&item["price"]).filter(|p| *p > 0.0);
    let average_fill_price = parse_finite_f64(&item["avgDealPrice"]).filter(|p| *p > 0.0);
    let reduce_only = item["reduceOnly"].as_bool().unwrap_or(false);
    let status = map_popdex_order_status(item["status"].as_str().unwrap_or(""));
    let ts = parse_i64_any(&item["updatedAt"])
        .or_else(|| parse_i64_any(&item["createdAt"]))
        .map(to_ms)
        .unwrap_or_else(now_ms);

    Some(Order {
        order_id,
        client_order_id,
        account_id: account_id.to_string(),
        exchange_id: exchange_id.to_string(),
        symbol,
        side,
        order_type,
        price,
        quantity,
        filled_quantity,
        average_fill_price,
        status,
        reduce_only,
        ts,
        trigger_px: None,
        tpsl: None,
        is_position_tpsl: false,
    })
}

/// Parse one strategy / plan trigger order from `/plan-orders`.
pub(crate) fn parse_plan_order_item(
    item: &Value,
    account_id: &str,
    exchange_id: &str,
) -> Option<Order> {
    let order_id = id_str(&item["orderId"]);
    let client_order_id = item["clientOid"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| if order_id.is_empty() { String::new() } else { format!("{account_id}:oid:{order_id}") });
    if order_id.is_empty() && client_order_id.is_empty() {
        return None;
    }
    let symbol = item["symbol"].as_str().unwrap_or("").trim().to_string();
    if symbol.is_empty() {
        return None;
    }
    let side = parse_side(&item["side"]);
    let quantity = parse_finite_f64(&item["qty"]).unwrap_or(0.0);
    let reduce_only = item["isReduceOnly"]
        .as_bool()
        .or_else(|| item["reduceOnly"].as_bool())
        .unwrap_or(true);
    let status = map_popdex_order_status(item["status"].as_str().unwrap_or("WaitToTrigger"));

    let plan = &item["plan"];
    let tpsl_obj = &item["tpsl"];
    let sl_px = parse_finite_f64(&tpsl_obj["stopLossPrice"]).filter(|p| *p > 0.0);
    let tp_px = parse_finite_f64(&tpsl_obj["takeProfitPrice"]).filter(|p| *p > 0.0);
    let trigger_px = parse_finite_f64(&plan["triggerPrice"])
        .filter(|p| *p > 0.0)
        .or_else(|| parse_finite_f64(&item["triggerPrice"]).filter(|p| *p > 0.0))
        .or(sl_px)
        .or(tp_px);
    let price = parse_finite_f64(&plan["executePrice"])
        .filter(|p| *p > 0.0)
        .or_else(|| parse_finite_f64(&tpsl_obj["stopLossExecutePrice"]).filter(|p| *p > 0.0))
        .or_else(|| parse_finite_f64(&tpsl_obj["takeProfitExecutePrice"]).filter(|p| *p > 0.0));

    // Invariant: PopDEX plan orders are single-leg SL or TP; when both fields appear,
    // SL takes precedence over TP so risk-limiting protection is never misclassified.
    let tpsl = if sl_px.is_some() {
        Some("sl".to_string())
    } else if tp_px.is_some() {
        Some("tp".to_string())
    } else {
        None
    };
    let filled_quantity = parse_finite_f64(&item["filledQty"])
        .or_else(|| parse_finite_f64(&item["executedQty"]))
        .or_else(|| parse_finite_f64(&item["dealSize"]))
        .filter(|q| *q >= 0.0)
        .unwrap_or(0.0);
    let average_fill_price = parse_finite_f64(&item["avgPrice"])
        .or_else(|| parse_finite_f64(&item["dealAvgPrice"]))
        .filter(|p| *p > 0.0);

    let ts = parse_i64_any(&item["updatedAt"])
        .or_else(|| parse_i64_any(&item["createdAt"]))
        .map(to_ms)
        .unwrap_or_else(now_ms);

    Some(Order {
        order_id,
        client_order_id,
        account_id: account_id.to_string(),
        exchange_id: exchange_id.to_string(),
        symbol,
        side,
        order_type: "trigger".to_string(),
        price,
        quantity,
        filled_quantity,
        average_fill_price,
        status,
        reduce_only,
        ts,
        trigger_px,
        tpsl,
        is_position_tpsl: false,
    })
}

pub(crate) fn parse_any_order_item(
    item: &Value,
    account_id: &str,
    exchange_id: &str,
) -> Option<Order> {
    if is_popdex_plan_order_payload(item) {
        parse_plan_order_item(item, account_id, exchange_id)
    } else {
        parse_order_item(item, account_id, exchange_id)
    }
}

pub(crate) fn order_to_info(o: &Order) -> OrderInfo {
    OrderInfo {
        order_id: o.order_id.clone(),
        client_order_id: o.client_order_id.clone(),
        exchange_id: o.exchange_id.clone(),
        account_id: o.account_id.clone(),
        symbol: o.symbol.clone(),
        side: o.side.clone(),
        order_type: o.order_type.clone(),
        status: o.status,
        price: o.price,
        quantity: o.quantity,
        filled_quantity: o.filled_quantity,
        remaining_quantity: (o.quantity - o.filled_quantity).max(0.0),
        average_fill_price: o.average_fill_price,
        trigger_px: o.trigger_px,
        tpsl: o.tpsl.clone(),
        reduce_only: o.reduce_only,
        is_position_tpsl: o.is_position_tpsl,
        error: None,
        origin: String::new(),
        created_at: o.ts,
        updated_at: o.ts,
    }
}

/// Parse one fill row from `/trade/fills` or WS `fill`.
pub(crate) fn parse_fill_item(
    item: &Value,
    account_id: &str,
    exchange_id: &str,
) -> Option<TradeInfo> {
    let trade_id = id_str(&item["execId"]);
    let order_id = id_str(&item["orderId"]);
    let symbol = item["symbol"].as_str().unwrap_or("").trim().to_string();
    if symbol.is_empty() || (trade_id.is_empty() && order_id.is_empty()) {
        return None;
    }
    let side = parse_side(&item["side"]);
    let price = parse_finite_f64(&item["execPrice"]).filter(|p| *p > 0.0)?;
    let quantity = parse_finite_f64(&item["execQty"]).filter(|q| *q > 0.0)?;
    let (fee, fee_currency) = match sum_fee_detail_usd(&item["feeDetail"]) {
        Some((f, c)) => (Some(f), c),
        None => (None, None),
    };
    let timestamp = parse_i64_any(&item["updatedAt"])
        .or_else(|| parse_i64_any(&item["createdAt"]))
        .map(to_ms)
        .unwrap_or_else(now_ms);
    let client_order_id = item["clientOid"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| if order_id.is_empty() { String::new() } else { format!("{account_id}:oid:{order_id}") });

    Some(TradeInfo {
        trade_id,
        order_id,
        client_order_id,
        account_id: account_id.to_string(),
        exchange_id: exchange_id.to_string(),
        symbol,
        side,
        price,
        quantity,
        fee,
        fee_currency: fee_currency.or_else(|| Some("USDT".to_string())),
        timestamp,
    })
}

/// Parse `/history/funding-rate` into `Vec<FundingPayment>`.
pub(crate) fn parse_funding_payments(
    v: &Value,
    symbol_filter: &str,
    since_ms: i64,
) -> Result<Vec<FundingPayment>, String> {
    let data = unwrap_rest_data(v, "funding-rate history")?;
    let Some(arr) = data.as_array() else {
        return Ok(Vec::new());
    };
    let filter_upper = symbol_filter.trim().to_ascii_uppercase();
    let mut out = Vec::new();
    for item in arr {
        let sym = item["symbol"].as_str().unwrap_or("").trim();
        if sym.is_empty() {
            continue;
        }
        if !filter_upper.is_empty() && sym.to_ascii_uppercase() != filter_upper {
            continue;
        }
        let Some(ts_ms) = parse_i64_any(&item["createdAt"]).map(to_ms) else {
            continue;
        };
        if ts_ms < since_ms {
            continue;
        }
        let Some(amount_usd) = parse_finite_f64(&item["fundingFee"]) else {
            continue;
        };
        out.push(FundingPayment {
            symbol: sym.to_string(),
            amount_usd,
            ts_ms,
        });
    }
    Ok(out)
}

impl PopdexAdapter {
    pub(crate) fn publish_live(&self, _source: &str) {
        let snap = self
            .snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        self.base.publish_ws_or_rest_live(LiveSnapshotPayload {
            equity_usd: snap.equity_usd,
            available_usd: snap.available_usd,
            pnl_usd: Some(snap.pnl_usd),
            currency: "USDT".to_string(),
            positions: snap.positions,
        });
    }

    pub(crate) fn patch_live_status(&self, source: Option<&'static str>) {
        self.base
            .patch_live_status_with(source, |s| self.publish_live(s));
    }

    pub(crate) fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        self.base.set_rest_with(ok, rtt, |s| self.publish_live(s));
    }

    pub(crate) async fn refresh_markets(&self) -> Result<(), String> {
        let specs = super::catalog::fetch_popdex_symbol_specs(&self.http()).await?;
        let mut by_sym = HashMap::with_capacity(specs.len());
        let mut by_id = HashMap::with_capacity(specs.len());
        for s in specs {
            by_id.insert(s.symbol_id, s.clone());
            by_sym.insert(s.symbol.clone(), s);
        }
        *self.markets.lock().unwrap_or_else(|e| e.into_inner()) = by_sym;
        *self.markets_by_id.lock().unwrap_or_else(|e| e.into_inner()) = by_id;
        *self
            .markets_fetched_at
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        Ok(())
    }

    pub(crate) async fn ensure_markets(&self) -> Result<(), String> {
        let stale = {
            let fetched = self
                .markets_fetched_at
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            fetched.is_none_or(|t| t.elapsed() >= MARKETS_TTL)
        };
        if stale {
            self.refresh_markets().await?;
        }
        Ok(())
    }

    pub(crate) async fn resolve_market(&self, symbol: &str) -> Result<PopdexMarketSpec, String> {
        let _ = self.ensure_markets().await;
        let upper = symbol.trim().to_ascii_uppercase();
        let found = {
            let map = self.markets.lock().unwrap_or_else(|e| e.into_inner());
            map.get(symbol).or_else(|| map.get(&upper)).cloned()
        };
        if let Some(spec) = found {
            return Ok(spec);
        }
        self.refresh_markets().await?;
        let map = self.markets.lock().unwrap_or_else(|e| e.into_inner());
        map.get(symbol)
            .or_else(|| map.get(&upper))
            .cloned()
            .ok_or_else(|| format!("PopDEX 未找到交易对 {symbol}"))
    }

    pub(crate) fn invalidate_account_settings(&self) {
        *self
            .settings_loaded_at
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub(crate) async fn ensure_account_settings(&self) -> VenueResult<()> {
        self.ensure_account_settings_with_priority(false).await
    }

    pub(crate) async fn ensure_account_settings_with_priority(
        &self,
        risk_reducing: bool,
    ) -> VenueResult<()> {
        const SETTINGS_TTL: Duration = Duration::from_secs(60);
        const SETTINGS_MAX_STALE: Duration = Duration::from_secs(60 * 5);
        let (fresh, cached_elapsed) = {
            let loaded_at = self
                .settings_loaded_at
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let elapsed = loaded_at.map(|t| t.elapsed());
            (elapsed.is_some_and(|e| e < SETTINGS_TTL), elapsed)
        };
        if fresh {
            return Ok(());
        }
        let allow_stale = |err: VenueError| -> VenueResult<()> {
            if should_use_stale_settings(cached_elapsed, SETTINGS_MAX_STALE) {
                let age_s = cached_elapsed.map(|e| e.as_secs()).unwrap_or(0);
                tracing::warn!(
                    "PopDEX 刷新账户持仓模式失败，暂用 {age_s}s 前缓存：{err}"
                );
                Ok(())
            } else {
                Err(err)
            }
        };
        let url = format!(
            "{POPDEX_REST_URL}/api/v1/account/{}/settings",
            self.wallet_hex
        );
        match self
            .get_rest_json_venue_with_priority(&url, risk_reducing)
            .await
        {
            Ok(v) => match unwrap_rest_data(&v, "settings").and_then(parse_position_mode) {
                Ok(is_hedge) => {
                    self.is_hedge_mode.store(is_hedge, Ordering::Relaxed);
                    *self
                        .settings_loaded_at
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                    Ok(())
                }
                Err(e) => allow_stale(VenueError::rejected(format!(
                    "PopDEX 无法解析账户持仓模式设置：{e}"
                ))),
            },
            Err(VenueError::RateLimited { code, msg }) => allow_stale(VenueError::RateLimited {
                code,
                msg: format!("PopDEX 无法获取账户持仓模式设置：{msg}"),
            }),
            Err(e) => allow_stale(VenueError::rejected(format!(
                "PopDEX 无法获取账户持仓模式设置：{e}"
            ))),
        }
    }

    pub(crate) async fn get_rest_json_venue(&self, url: &str) -> VenueResult<Value> {
        self.get_rest_json_venue_with_priority(url, false).await
    }

    pub(crate) async fn get_rest_json_venue_with_priority(
        &self,
        url: &str,
        risk_reducing: bool,
    ) -> VenueResult<Value> {
        if risk_reducing {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        let (status, text) = crate::net::send_read_text(|| self.http().get(url))
            .await
            .map_err(|e| VenueError::transport(format!("PopDEX REST 请求失败：{e}")))?;
        self.cool_down.note_read_http_status(status);
        if matches!(status.as_u16(), 418 | 429) {
            return Err(VenueError::rate_limited(
                Some(status.as_u16() as i64),
                format!(
                    "PopDEX {} 限流：{}",
                    status.as_u16(),
                    crate::venues::common::sanitize_http_error_body(&text, 200)
                ),
            ));
        }
        if !status.is_success() {
            return Err(VenueError::transport(format!(
                "PopDEX HTTP {}: {}",
                status.as_u16(),
                crate::venues::common::sanitize_http_error_body(&text, 200)
            )));
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            VenueError::transport(format!(
                "PopDEX JSON 解析失败：{e} ({})",
                crate::venues::common::sanitize_http_error_body(&text, 200)
            ))
        })?;
        if let Some(code) = extract_popdex_error_code(&v) {
            if matches!(code.as_str(), "418" | "429") {
                let st = if code == "418" {
                    reqwest::StatusCode::IM_A_TEAPOT
                } else {
                    reqwest::StatusCode::TOO_MANY_REQUESTS
                };
                self.cool_down.note_read_http_status(st);
                let msg = crate::venues::common::sanitize_http_error_body(
                    v["msg"].as_str().unwrap_or("rate limited"),
                    200,
                );
                return Err(VenueError::rate_limited(
                    code.parse::<i64>().ok(),
                    format!("PopDEX HTTP 200 限流 code={code}: {msg}"),
                ));
            }
        }
        Ok(v)
    }

    pub(crate) async fn get_rest_json(&self, url: &str) -> Result<Value, String> {
        self.get_rest_json_venue(url)
            .await
            .map_err(|e| e.to_string())
    }

    pub(crate) async fn fetch_account_state(&self) -> Result<Snapshot, String> {
        let ov_url = format!(
            "{POPDEX_REST_URL}/api/v1/account/{}/overview",
            self.wallet_hex
        );
        let pos_url = format!(
            "{POPDEX_REST_URL}/api/v1/account/{}/positions",
            self.wallet_hex
        );
        let (ov_res, pos_res) =
            tokio::join!(self.get_rest_json(&ov_url), self.get_rest_json(&pos_url));
        match (ov_res, pos_res) {
            (Ok(ov), Ok(pos)) => parse_account_snapshot(&ov, &pos),
            (Err(e), _) | (_, Err(e)) => Err(e),
        }
    }

    pub(crate) async fn fetch_and_publish_account(&self, force: bool) {
        self.base
            .poll_account_with(
                "PopDEX",
                force,
                || self.fetch_account_state(),
                |snap, started| {
                    let payload = LiveSnapshotPayload {
                        equity_usd: snap.equity_usd,
                        available_usd: snap.available_usd,
                        pnl_usd: Some(snap.pnl_usd),
                        currency: "USDT".to_string(),
                        positions: snap.positions.clone(),
                    };
                    self.base.apply_polled_snapshot(
                        &self.snapshot,
                        payload,
                        force,
                        started,
                        |prev| (prev.positions.clone(), Some(prev.pnl_usd)),
                        |dst, positions, pnl_usd, _held_sticky| {
                            dst.equity_usd = snap.equity_usd;
                            dst.available_usd = snap.available_usd;
                            dst.pnl_usd = pnl_usd.unwrap_or(snap.pnl_usd);
                            dst.positions = positions.to_vec();
                        },
                    );
                },
                || self.set_rest(false, None),
            )
            .await;
    }

    pub(crate) async fn poll_account_force(&self) {
        self.fetch_and_publish_account(true).await;
    }

    pub(crate) async fn rest_loop(&self) {
        crate::reconcile::run_account_reconcile_loop(
            crate::reconcile::AccountReconcileLoop::from_base(&self.base),
            || self.ws_healthy(),
            |force| self.fetch_and_publish_account(force),
            || async {
                if self.check_cool().is_err() {
                    return;
                }
                let _ = crate::reconcile::sync_open_orders_for_adapter(
                    self,
                    &self.orders,
                    self.sync.as_deref(),
                    &self.bus,
                    &self.account_id,
                )
                .await;
            },
        )
        .await;
    }

    pub(crate) fn invalidate_plan_orders_cache(&self) {
        *crate::core::util::lock_recover(&self.plan_orders_cache) = None;
    }

    pub(crate) async fn fetch_plan_orders_cached(&self) -> VenueResult<Vec<Order>> {
        const PLAN_ORDERS_CACHE_TTL: Duration = Duration::from_secs(2);
        const PLAN_ORDERS_EMPTY_TTL: Duration = Duration::from_millis(250);
        {
            let guard = crate::core::util::lock_recover(&self.plan_orders_cache);
            if let Some((ts, list)) = guard.as_ref() {
                let ttl = if list.is_empty() {
                    PLAN_ORDERS_EMPTY_TTL
                } else {
                    PLAN_ORDERS_CACHE_TTL
                };
                if ts.elapsed() < ttl {
                    return Ok(list.clone());
                }
            }
        }
        let plan_url = format!(
            "{POPDEX_REST_URL}/api/v1/account/{}/plan-orders?category=Futures",
            self.wallet_hex
        );
        let v = self.get_rest_json_venue(&plan_url).await?;
        let data = unwrap_rest_data(&v, "plan-orders").map_err(VenueError::transport)?;
        let mut out = Vec::new();
        if let Some(arr) = data.as_array() {
            for item in arr {
                if let Some(o) = parse_plan_order_item(item, &self.account_id, "popdex") {
                    out.push(o);
                }
            }
        }
        *crate::core::util::lock_recover(&self.plan_orders_cache) =
            Some((Instant::now(), out.clone()));
        Ok(out)
    }

    pub(crate) async fn get_open_orders_rest(&self) -> VenueResult<Vec<Order>> {
        self.check_cool()?;
        let reg_url = format!(
            "{POPDEX_REST_URL}/api/v1/account/{}/orders?category=Futures",
            self.wallet_hex
        );
        let plan_url = format!(
            "{POPDEX_REST_URL}/api/v1/account/{}/plan-orders?category=Futures",
            self.wallet_hex
        );
        let (reg_res, plan_res) =
            tokio::join!(self.get_rest_json_venue(&reg_url), self.get_rest_json_venue(&plan_url));

        if let Ok(ref plan_v) = plan_res {
            if let Ok(data) = unwrap_rest_data(plan_v, "plan-orders") {
                if let Some(arr) = data.as_array() {
                    let cached: Vec<Order> = arr
                        .iter()
                        .filter_map(|item| parse_plan_order_item(item, &self.account_id, "popdex"))
                        .collect();
                    *crate::core::util::lock_recover(&self.plan_orders_cache) =
                        Some((Instant::now(), cached));
                }
            }
        }

        let reg_v = reg_res?;
        let plan_v = plan_res?;
        parse_open_orders_responses(Ok(&reg_v), Ok(&plan_v), &self.account_id, "popdex")
    }

    pub(crate) async fn query_order_by_cloid_rest(&self, cloid: &str) -> VenueResult<OrderInfo> {
        self.check_cool()?;
        let clean = super::sign::sanitize_client_order_id(cloid);

        let mut first_err: Option<VenueError> = None;

        let active_url = format!(
            "{POPDEX_REST_URL}/api/v1/account/{}/order?clientOid={clean}",
            self.wallet_hex
        );
        match self.get_rest_json_venue(&active_url).await {
            Ok(v) => match unwrap_rest_data(&v, "order") {
                Ok(data) => {
                    if data.is_object() {
                        if let Some(o) = parse_any_order_item(data, &self.account_id, "popdex") {
                            if matches_popdex_cloid(&o, cloid, &clean) {
                                return Ok(order_to_info(&o));
                            }
                        }
                    }
                }
                Err(msg) => {
                    if first_err.is_none() {
                        first_err = Some(VenueError::transport(msg));
                    }
                }
            },
            Err(e @ VenueError::RateLimited { .. }) => return Err(e),
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }

        let hist_url = format!(
            "{POPDEX_REST_URL}/api/v1/account/{}/history/orders?clientOid={clean}&limit=20",
            self.wallet_hex
        );
        match self.get_rest_json_venue(&hist_url).await {
            Ok(v) => match unwrap_rest_data(&v, "history/orders") {
                Ok(data) => {
                    if let Some(arr) = data.as_array() {
                        if let Some(o) = arr
                            .iter()
                            .filter_map(|item| parse_any_order_item(item, &self.account_id, "popdex"))
                            .find(|o| matches_popdex_cloid(o, cloid, &clean))
                        {
                            return Ok(order_to_info(&o));
                        }
                    }
                }
                Err(msg) => {
                    if first_err.is_none() {
                        first_err = Some(VenueError::transport(msg));
                    }
                }
            },
            Err(e @ VenueError::RateLimited { .. }) => return Err(e),
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }

        let mut plan_miss = false;
        match self.fetch_plan_orders_cached().await {
            Ok(plans) => {
                for o in plans {
                    if matches_popdex_cloid(&o, cloid, &clean) {
                        return Ok(order_to_info(&o));
                    }
                }
                plan_miss = true;
            }
            Err(e @ VenueError::RateLimited { .. }) => return Err(e),
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
        // W3-2: Negative cache hit bypass — a 2s non-empty plan_orders_cache can hide a
        // freshly placed 2nd protection leg; invalidate and retry once.
        if plan_miss {
            self.invalidate_plan_orders_cache();
            match self.fetch_plan_orders_cached().await {
                Ok(plans) => {
                    for o in plans {
                        if matches_popdex_cloid(&o, cloid, &clean) {
                            return Ok(order_to_info(&o));
                        }
                    }
                }
                Err(e @ VenueError::RateLimited { .. }) => return Err(e),
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }
        Err(VenueError::rejected(UNKNOWN_OID))
    }

    pub(crate) async fn query_order_by_oid_rest(&self, oid: u64) -> VenueResult<OrderInfo> {
        let oid_str = oid.to_string();
        let synthetic_prefix = format!("{}:oid:", self.account_id);
        if let Some(local) = self.orders.get_by_account_oid(&self.account_id, &oid_str) {
            if !local.client_order_id.is_empty()
                && !local.client_order_id.starts_with(&synthetic_prefix)
            {
                return self.query_order_by_cloid_rest(&local.client_order_id).await;
            }
        }

        const OID_SCAN_CACHE_TTL: Duration = Duration::from_millis(1500);
        let cached_hit = {
            let guard = crate::core::util::lock_recover(&self.oid_scan_cache);
            guard
                .as_ref()
                .filter(|(ts, _)| ts.elapsed() < OID_SCAN_CACHE_TTL)
                .and_then(|(_, list)| list.iter().find(|o| o.order_id == oid_str).cloned())
        };
        if let Some(found) = cached_hit {
            return Ok(found);
        }

        // Cache expired, empty, or negative miss: bypass cache and perform a fresh scan
        // covering open regular orders + active plan-orders (via get_open_orders_rest)
        // and recent history/orders. (PopDEX has no separate history/plan-orders endpoint.)
        self.check_cool()?;
        let hist_url = format!(
            "{POPDEX_REST_URL}/api/v1/account/{}/history/orders?limit=100",
            self.wallet_hex
        );
        let (open_res, hist_res) =
            tokio::join!(self.get_open_orders_rest(), self.get_rest_json_venue(&hist_url));
        let open_orders = open_res?;
        let hist_v = hist_res?;
        let hist_data =
            unwrap_rest_data(&hist_v, "history/orders").map_err(VenueError::transport)?;

        let mut combined: Vec<OrderInfo> = open_orders.iter().map(order_to_info).collect();
        if let Some(arr) = hist_data.as_array() {
            for item in arr {
                if let Some(o) = parse_any_order_item(item, &self.account_id, "popdex") {
                    combined.push(order_to_info(&o));
                }
            }
        }

        if let Some(found) = combined.iter().find(|o| o.order_id == oid_str).cloned() {
            *crate::core::util::lock_recover(&self.oid_scan_cache) =
                Some((Instant::now(), combined));
            return Ok(found);
        }

        // Invalidate cache on negative miss so a newly placed order isn't falsely
        // rejected as UNKNOWN_OID during the TTL window.
        *crate::core::util::lock_recover(&self.oid_scan_cache) = None;
        Err(VenueError::rejected(UNKNOWN_OID))
    }

    pub(crate) async fn fetch_fills_for_cloid(&self, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        let cloid = cloid.trim();
        if cloid.is_empty() {
            return Ok(Vec::new());
        }
        self.check_cool()?;
        const MAX_PAGES: usize = 10;
        const PAGE_LIMIT: usize = 100;
        let clean = super::sign::sanitize_client_order_id(cloid);
        let stored_oid = self
            .orders
            .get_for_account(&self.account_id, cloid)
            .or_else(|| self.orders.get_for_account(&self.account_id, &clean))
            .map(|o| o.order_id)
            .filter(|id| !id.is_empty());
        let mut seen_ids = std::collections::HashSet::new();
        let mut seen_cursors = std::collections::HashSet::new();
        let mut out = Vec::new();
        let mut end_time: Option<i64> = None;
        let mut cursor: Option<String> = None;

        for _ in 0..MAX_PAGES {
            let mut url = format!(
                "{POPDEX_REST_URL}/api/v1/account/{}/trade/fills?category=Futures&limit={PAGE_LIMIT}",
                self.wallet_hex
            );
            if let Some(ref c) = cursor {
                url.push_str(&format!("&nextCursor={}", percent_encode_query_component(c)));
            } else if let Some(et) = end_time {
                url.push_str(&format!("&endTime={et}"));
            }
            let v = self.get_rest_json_venue(&url).await?;
            let data = unwrap_rest_data(&v, "trade/fills").map_err(VenueError::transport)?;
            let Some(arr) = data.as_array() else {
                break;
            };
            let page_len = arr.len();
            let mut oldest_ts: Option<i64> = None;
            let mut empty_id_occ: std::collections::HashMap<String, usize> =
                std::collections::HashMap::new();
            for item in arr {
                if let Some(t) = parse_fill_item(item, &self.account_id, "popdex") {
                    oldest_ts = Some(oldest_ts.map_or(t.timestamp, |cur| cur.min(t.timestamp)));
                    let cloid_matches = t.client_order_id.eq_ignore_ascii_case(cloid)
                        || t.client_order_id.eq_ignore_ascii_case(&clean)
                        || t.order_id.eq_ignore_ascii_case(cloid)
                        || stored_oid
                            .as_deref()
                            .is_some_and(|oid| !oid.is_empty() && t.order_id.eq_ignore_ascii_case(oid));
                    let dedup_key = if !t.trade_id.is_empty() {
                        t.trade_id.clone()
                    } else {
                        let base = format!(
                            "empty:{}:{}:{}:{}:{}",
                            t.order_id,
                            t.timestamp,
                            t.side,
                            t.price.to_bits(),
                            t.quantity.to_bits()
                        );
                        let occ = empty_id_occ.entry(base.clone()).or_insert(0);
                        *occ += 1;
                        format!("{base}#{occ}")
                    };
                    if cloid_matches && seen_ids.insert(dedup_key) {
                        out.push(t);
                    }
                }
            }
            if page_len < PAGE_LIMIT {
                break;
            }
            let next_cur = extract_next_cursor(&v);
            if let Some(c) = next_cur {
                if !seen_cursors.insert(c.clone()) {
                    break;
                }
                cursor = Some(c);
            } else if let Some(oldest) = oldest_ts {
                let next_end = oldest.saturating_sub(1);
                if next_end < 0 || end_time.is_some_and(|prev| next_end >= prev) {
                    break;
                }
                cursor = None;
                end_time = Some(next_end);
            } else {
                break;
            }
        }
        Ok(out)
    }

    pub(crate) async fn get_funding_payments_rest(
        &self,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<FundingPayment>> {
        self.check_cool()?;
        const MAX_PAGES: usize = 10;
        const PAGE_LIMIT: usize = 100;
        let floor = since_ms.max(0);
        let sym = symbol.trim();
        let mut seen = std::collections::HashSet::new();
        let mut seen_cursors = std::collections::HashSet::new();
        let mut out = Vec::new();
        let mut end_time: Option<i64> = None;
        let mut cursor: Option<String> = None;

        for _ in 0..MAX_PAGES {
            let encoded_sym = percent_encode_query_component(sym);
            let mut url = format!(
                "{POPDEX_REST_URL}/api/v1/account/{}/history/funding-rate?startTime={floor}&limit={PAGE_LIMIT}&symbol={encoded_sym}",
                self.wallet_hex
            );
            if let Some(ref c) = cursor {
                url.push_str(&format!("&nextCursor={}", percent_encode_query_component(c)));
            } else if let Some(et) = end_time {
                url.push_str(&format!("&endTime={et}"));
            }
            let v = self.get_rest_json_venue(&url).await?;
            let data =
                unwrap_rest_data(&v, "funding-rate history").map_err(VenueError::transport)?;
            let Some(arr) = data.as_array() else {
                break;
            };
            let page_len = arr.len();
            let mut oldest_ts: Option<i64> = None;
            for item in arr {
                if let Some(ts_ms) = parse_i64_any(&item["createdAt"]).map(to_ms) {
                    oldest_ts = Some(oldest_ts.map_or(ts_ms, |cur| cur.min(ts_ms)));
                }
            }
            let parsed =
                parse_funding_payments(&v, symbol, since_ms).map_err(VenueError::transport)?;
            for fp in parsed {
                let key = (fp.symbol.clone(), fp.ts_ms, fp.amount_usd.to_bits());
                if seen.insert(key) {
                    out.push(fp);
                }
            }
            if page_len < PAGE_LIMIT {
                break;
            }
            if let Some(oldest) = oldest_ts {
                if oldest <= floor {
                    break;
                }
                let next_cur = extract_next_cursor(&v);
                if let Some(c) = next_cur {
                    if !seen_cursors.insert(c.clone()) {
                        break;
                    }
                    cursor = Some(c);
                } else {
                    let next_end = oldest.saturating_sub(1);
                    if next_end < floor || end_time.is_some_and(|prev| next_end >= prev) {
                        break;
                    }
                    cursor = None;
                    end_time = Some(next_end);
                }
            } else {
                break;
            }
        }
        Ok(out)
    }
}

fn extract_next_cursor(v: &Value) -> Option<String> {
    v.get("nextCursor")
        .or_else(|| v.get("data").and_then(|d| d.get("nextCursor")))
        .and_then(|c| c.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub(crate) fn parse_open_orders_responses(
    reg_res: Result<&Value, &str>,
    plan_res: Result<&Value, &str>,
    account_id: &str,
    exchange_id: &str,
) -> VenueResult<Vec<Order>> {
    let reg_v = reg_res.map_err(VenueError::transport)?;
    let reg_data = unwrap_rest_data(reg_v, "orders").map_err(VenueError::transport)?;
    let plan_v = plan_res.map_err(VenueError::transport)?;
    let plan_data = unwrap_rest_data(plan_v, "plan-orders").map_err(VenueError::transport)?;

    let mut out = Vec::new();
    if let Some(arr) = reg_data.as_array() {
        for item in arr {
            if let Some(o) = parse_order_item(item, account_id, exchange_id) {
                out.push(o);
            }
        }
    }
    if let Some(arr) = plan_data.as_array() {
        for item in arr {
            if let Some(o) = parse_plan_order_item(item, account_id, exchange_id) {
                out.push(o);
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_account_snapshot_extracts_balances_and_positions() {
        let ov = serde_json::json!({
            "code": "200",
            "msg": "success",
            "data": {
                "accountEquity": "12500.5",
                "availableMargin": "9800.25"
            }
        });
        let pos = serde_json::json!({
            "code": "200",
            "msg": "success",
            "data": [
                {
                    "category": "Futures",
                    "symbol": "BTCUSDT",
                    "positionSide": "Long",
                    "holdQty": "0.25",
                    "avgOpenPrice": "95000",
                    "markPrice": "96000",
                    "unPnl": "250.0",
                    "liquidationPrice": "72000.5",
                    "initialMargin": "1187.5",
                    "symbolLeverage": "20",
                    "marginMode": "Cross",
                    "fundingFee": "-1.25"
                }
            ]
        });
        let snap = parse_account_snapshot(&ov, &pos).expect("snapshot");
        assert_eq!(snap.equity_usd, 12500.5);
        assert_eq!(snap.available_usd, Some(9800.25));
        assert_eq!(snap.pnl_usd, 250.0);
        assert_eq!(snap.positions.len(), 1);
        let p = &snap.positions[0];
        assert_eq!(p.symbol, "BTCUSDT");
        assert_eq!(p.side, "long");
        assert_eq!(p.qty, 0.25);
        assert_eq!(p.liquidation_price, Some(72000.5));
        assert_eq!(p.leverage, Some(20.0));
        assert_eq!(p.is_isolated, Some(false));
        assert_eq!(p.cum_funding_usd, Some(-1.25));
    }

    #[test]
    fn parse_order_fill_and_funding_fixtures() {
        let order_v = serde_json::json!({
            "orderId": "1001",
            "clientOid": "deun-abc",
            "symbol": "ETHUSDT",
            "side": "Buy",
            "type": "Limit",
            "price": "3000",
            "qty": "1.5",
            "filledQty": "1.5",
            "remainingQty": "0",
            "avgDealPrice": "2999.5",
            "status": "FullyFilled",
            "reduceOnly": false,
            "createdAt": "1773228715000",
            "updatedAt": "1773228715200"
        });
        let o = parse_order_item(&order_v, "acc-1", "popdex").expect("order");
        assert_eq!(o.status, OrderStatus::Filled);
        assert_eq!(o.average_fill_price, Some(2999.5));

        let fill_v = serde_json::json!({
            "execId": "f-99",
            "orderId": "1001",
            "clientOid": "deun-abc",
            "symbol": "ETHUSDT",
            "side": "Buy",
            "execPrice": "2999.5",
            "execQty": "1.5",
            "tradeScope": "Maker",
            "feeDetail": [{ "feeToken": "USDT", "fee": "0.45" }],
            "updatedAt": "1773228715200"
        });
        let f = parse_fill_item(&fill_v, "acc-1", "popdex").expect("fill");
        assert_eq!(f.fee, Some(0.45));
        assert_eq!(f.fee_currency.as_deref(), Some("USDT"));

        let fund_v = serde_json::json!({
            "code": "200",
            "data": [
                { "symbol": "ETHUSDT", "createdAt": "1773228715000", "fundingFee": "2.15" },
                { "symbol": "BTCUSDT", "createdAt": "1773228715000", "fundingFee": "-1.0" }
            ]
        });
        let fps = parse_funding_payments(&fund_v, "ETHUSDT", 1773228700000).expect("funding");
        assert_eq!(fps.len(), 1);
        assert_eq!(fps[0].amount_usd, 2.15);
    }

    #[test]
    fn position_mode_requires_valid_string_and_stale_cache_is_bounded() {
        assert!(
            parse_position_mode(&serde_json::json!({ "positionMode": "Hedge" })).unwrap()
        );
        assert!(
            !parse_position_mode(&serde_json::json!({ "positionMode": "OneWay" })).unwrap()
        );
        assert!(parse_position_mode(&serde_json::json!({})).is_err());
        assert!(parse_position_mode(&serde_json::json!({ "positionMode": null })).is_err());
        assert!(parse_position_mode(&serde_json::json!({ "positionMode": 1 })).is_err());
        assert!(parse_position_mode(&serde_json::json!({ "positionMode": "  " })).is_err());
        assert!(parse_position_mode(&serde_json::json!({ "positionMode": "CrossMode" })).is_err());
        assert!(!parse_position_mode(&serde_json::json!({ "positionMode": "one_way" })).unwrap());

        let max_stale = Duration::from_secs(300);
        assert!(!should_use_stale_settings(None, max_stale));
        assert!(should_use_stale_settings(Some(Duration::from_secs(120)), max_stale));
        assert!(!should_use_stale_settings(Some(Duration::from_secs(300)), max_stale));
        assert!(!should_use_stale_settings(Some(Duration::from_secs(600)), max_stale));
    }

    #[test]
    fn parse_any_order_item_dispatches_plan_orders_and_maps_alreadytrigger_to_filled() {
        assert_eq!(map_popdex_order_status("alreadyTrigger"), OrderStatus::Filled);
        assert_eq!(map_popdex_order_status("alreadytrigger"), OrderStatus::Filled);

        let plan_json = serde_json::json!({
            "orderId": "plan-1001",
            "clientOid": "cl-plan-1",
            "symbol": "BTCUSDT",
            "side": "sell",
            "qty": "0.25",
            "status": "WaitToTrigger",
            "tpsl": { "stopLossPrice": "68000.5" },
            "isReduceOnly": true,
            "createdAt": 1700000000000i64
        });
        let ord = parse_any_order_item(&plan_json, "acc-pop", "popdex")
            .expect("plan order must parse via parse_any_order_item");
        assert_eq!(ord.order_type, "trigger");
        assert_eq!(ord.trigger_px, Some(68000.5));
        assert_eq!(ord.tpsl.as_deref(), Some("sl"));
        assert_eq!(ord.status, OrderStatus::Open);
    }
}
