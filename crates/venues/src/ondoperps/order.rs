//! Ondo Perps order placement, stop-order (TP/SL), cancellation, query, fills,
//! and leverage management over authenticated REST endpoints.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use deun_core::precision::{align_down, align_price_for_side, align_up, to_decimal};
use deun_core::{
    Order, OrderInfo, OrderRequest, OrderStatus, RejectReason, TradeInfo, UNKNOWN_OID, VenueError,
    VenueResult,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{Value, json};

use super::catalog::get_json;
use super::sign::parse_rfc3339_ms;
use super::{MarketPrecision, ONDOPERPS_REST_URL, OndoPerpsAdapter};
use crate::common::{f64_from, format_decimal, id_str, now_ms, to_ms};

const PRECISION_CACHE_TTL: Duration = Duration::from_secs(60);
static CLOID_SEQ: AtomicU64 = AtomicU64::new(1);

fn fallback_cloid() -> String {
    let seq = CLOID_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("deun-ondo-{}-{seq}", now_ms())
}

fn parse_iso_or_num_ms(v: &Value) -> i64 {
    if let Some(s) = v.as_str() {
        if let Some(ms) = parse_rfc3339_ms(s) {
            return ms;
        }
        if let Ok(n) = s.parse::<i64>() {
            return to_ms(n);
        }
    }
    if let Some(n) = v.as_i64() {
        return to_ms(n);
    }
    now_ms()
}

/// Extract `(error_code, error_message)` from an Ondo Perps JSON error envelope.
fn extract_error_parts(body: &str) -> (Option<String>, String) {
    if let Ok(v) = serde_json::from_str::<Value>(body) {
        let code = v
            .get("error_code")
            .or_else(|| v.get("code"))
            .and_then(|c| c.as_str())
            .map(|s| s.to_string());
        let msg = v
            .get("error")
            .or_else(|| v.get("message"))
            .and_then(|m| m.as_str())
            .map(|s| s.to_string())
            .unwrap_or_else(|| body.chars().take(200).collect());
        return (code, msg);
    }
    (None, body.chars().take(200).collect())
}

/// Classify an Ondo Perps `error_code` / error message into a strongly-typed [`RejectReason`].
pub fn classify_ondo_error(err_code: Option<&str>, msg: &str) -> RejectReason {
    let c_low = err_code.unwrap_or("").trim().to_ascii_lowercase();
    let m_low = msg.trim().to_ascii_lowercase();

    if c_low.contains("rate_limit")
        || m_low.contains("too many requests")
        || m_low.contains("rate limit")
    {
        return RejectReason::RateLimited;
    }
    if c_low == "order_not_found" || m_low == UNKNOWN_OID.to_ascii_lowercase() {
        return RejectReason::OrderNotFound;
    }
    if c_low == "post_only_has_match"
        || c_low.contains("post_only")
        || m_low.contains("post only")
        || m_low.contains("post_only")
    {
        return RejectReason::PostOnlyCrossed;
    }
    if c_low.starts_with("reduce_only")
        || m_low.contains("reduce only")
        || m_low.contains("reduce_only")
    {
        return RejectReason::ReduceOnlyRejected;
    }
    if matches!(c_low.as_str(), "insufficient_margin" | "insufficient_balance")
        || m_low.contains("insufficient margin")
        || m_low.contains("not enough margin")
        || m_low.contains("insufficient balance")
    {
        return RejectReason::InsufficientMargin;
    }
    if matches!(
        c_low.as_str(),
        "min_notional" | "min_order_size" | "below_minimum"
    ) || m_low.contains("min_notional")
        || m_low.contains("min notional")
        || m_low.contains("minimum notional")
    {
        return RejectReason::MinNotional;
    }
    if matches!(
        c_low.as_str(),
        "market_closed"
            | "market_paused"
            | "trading_halted"
            | "price_over_ui_limit_10mm"
            | "symbol_restricted"
    ) {
        return RejectReason::SymbolRestricted;
    }
    RejectReason::Unknown
}

/// Classify a non-2xx HTTP response on a READ path (`GET`).
pub(crate) fn map_read_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    let code_num = status.as_u16() as i64;
    let (err_code, msg) = extract_error_parts(body);
    let reason = classify_ondo_error(err_code.as_deref(), &msg);
    if status.as_u16() == 429 || reason == RejectReason::RateLimited {
        return VenueError::RateLimited {
            code: Some(code_num),
            msg,
        };
    }
    if status.is_server_error() {
        return VenueError::Transport(format!("HTTP {code_num}：{msg}"));
    }
    if status.as_u16() == 404 || reason == RejectReason::OrderNotFound {
        return VenueError::rejected_with(
            Some(404),
            RejectReason::OrderNotFound,
            UNKNOWN_OID.to_string(),
        );
    }
    let detail = match err_code {
        Some(c) if !msg.contains(&c) => format!("{c}: {msg}"),
        _ => msg,
    };
    VenueError::rejected_with(Some(code_num), reason, detail)
}

/// Classify a non-2xx HTTP response on a WRITE path (`POST` / `DELETE`).
pub(crate) fn map_write_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    let code_num = status.as_u16() as i64;
    let (err_code, msg) = extract_error_parts(body);
    let reason = classify_ondo_error(err_code.as_deref(), &msg);
    if status.as_u16() == 429 || reason == RejectReason::RateLimited {
        return VenueError::RateLimited {
            code: Some(code_num),
            msg,
        };
    }
    if status.is_server_error() {
        return VenueError::UnknownOutcome(format!("HTTP {code_num}：{msg}"));
    }
    if status.as_u16() == 404 || reason == RejectReason::OrderNotFound {
        return VenueError::rejected_with(
            Some(code_num),
            RejectReason::OrderNotFound,
            UNKNOWN_OID.to_string(),
        );
    }
    let detail = match err_code {
        Some(c) if !msg.contains(&c) => format!("{c}: {msg}"),
        _ => msg,
    };
    VenueError::rejected_with(Some(code_num), reason, detail)
}

/// Map Ondo Perps order status string to `OrderStatus`.
pub(crate) fn map_order_status(raw: &str, filled: f64) -> OrderStatus {
    match raw.to_ascii_lowercase().as_str() {
        "open" | "untriggered" | "pending" => {
            if filled > 0.0 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Open
            }
        }
        "fullyfilled" | "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" => OrderStatus::Canceled,
        "expired" => OrderStatus::Expired,
        "rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Unresolved,
    }
}

/// True when `id` matches Ondo Perps's 32-char hex internal `orderId`.
pub(crate) fn is_internal_order_id(id: &str) -> bool {
    let s = id.trim();
    s.len() == 32 && s.chars().all(|c| c.is_ascii_hexdigit())
}

/// Format an order identifier for Ondo's `{orderID}` path parameter:
/// 32-char hex internal IDs are sent bare; anything else uses `client:{id}`.
pub(crate) fn format_order_path_id(id: &str) -> String {
    let s = id.trim();
    if s.starts_with("client:") {
        return s.to_string();
    }
    if is_internal_order_id(s) {
        s.to_string()
    } else {
        format!("client:{s}")
    }
}

fn align_price(price: f64, tick: f64, is_buy: bool, is_taker: bool) -> Decimal {
    let p = to_decimal(price);
    let t = to_decimal(tick);
    if t <= Decimal::ZERO {
        return p;
    }
    if is_taker {
        if is_buy {
            align_up(p, t)
        } else {
            align_down(p, t)
        }
    } else {
        align_price_for_side(p, t, is_buy)
    }
}

impl OndoPerpsAdapter {
    async fn market_precision(&self, symbol: &str) -> VenueResult<MarketPrecision> {
        let now = Instant::now();
        {
            let cache = self
                .precision_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some((prec, ts)) = cache.get(symbol)
                && now.saturating_duration_since(*ts) < PRECISION_CACHE_TTL {
                    return Ok(*prec);
                }
        }
        let url = format!("{ONDOPERPS_REST_URL}/v1/markets");
        let v = get_json(&self.http, &url).await?;
        let pairs = v
            .get("result")
            .and_then(|r| r.get("perps"))
            .and_then(|p| p.get("tradingPairs"))
            .and_then(|t| t.as_array())
            .ok_or_else(|| VenueError::transport("Ondo Perps /v1/markets 响应格式异常"))?;
        let mut found = None;
        {
            let mut cache = self
                .precision_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for item in pairs {
                let Some(mkt) = item.get("market").and_then(|m| m.as_str()) else {
                    continue;
                };
                let tick_size = f64_from(&item["quoteIncrement"]);
                let step_size = f64_from(&item["baseIncrement"]);
                if tick_size > 0.0 && step_size > 0.0 {
                    let prec = MarketPrecision {
                        tick_size,
                        step_size,
                    };
                    cache.insert(mkt.to_string(), (prec, now));
                    if mkt == symbol {
                        found = Some(prec);
                    }
                }
            }
        }
        found.ok_or_else(|| VenueError::invalid_params(format!("未找到标的 {symbol} 的精度信息")))
    }

    pub(crate) fn parse_order_object(&self, o: &Value) -> OrderInfo {
        let order_id = id_str(&o["orderId"]);
        let cloid_raw = o["clientOrderId"].as_str().unwrap_or("").to_string();
        let client_order_id = if !cloid_raw.is_empty() {
            cloid_raw
        } else if !order_id.is_empty() {
            self.cloid_for_oid(&order_id)
                .unwrap_or_else(|| order_id.clone())
        } else {
            String::new()
        };
        if !client_order_id.is_empty() && !order_id.is_empty() {
            self.remember_order_ids(&client_order_id, &order_id);
        }
        let qty = f64_from(&o["size"]);
        let filled = f64_from(&o["filledSize"]);
        let remaining = (qty - filled).max(0.0);
        let filled_cost = f64_from(&o["filledCost"]);
        let avg_px = if filled > 0.0 && filled_cost > 0.0 {
            Some(filled_cost / filled)
        } else {
            None
        };
        let price = {
            let p = f64_from(&o["price"]);
            if p > 0.0 { Some(p) } else { None }
        };
        let raw_type = o["type"].as_str().unwrap_or("limit").to_ascii_lowercase();
        let tif = o["timeInForce"].as_str().unwrap_or("").to_ascii_uppercase();
        let trigger_px = {
            let t = f64_from(&o["triggerPrice"]);
            if t > 0.0 { Some(t) } else { None }
        };
        let tpsl = match o["stopOrderType"]
            .as_str()
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            Some("takeprofit") => Some("tp".to_string()),
            Some("stoploss") => Some("sl".to_string()),
            _ => match raw_type.as_str() {
                "takeprofitmarket" => Some("tp".to_string()),
                "stopmarket" => Some("sl".to_string()),
                _ => None,
            },
        };
        let order_type = if trigger_px.is_some() || tpsl.is_some() {
            "trigger".to_string()
        } else if raw_type == "market" {
            "market".to_string()
        } else if tif == "IOC" {
            "ioc".to_string()
        } else if o["postOnly"].as_bool() == Some(true) {
            "post_only".to_string()
        } else {
            "limit".to_string()
        };
        let status = map_order_status(o["status"].as_str().unwrap_or(""), filled);
        let created_at = parse_iso_or_num_ms(&o["createdAt"]);
        let updated_at = o
            .get("filledAt")
            .or_else(|| o.get("canceledAt"))
            .filter(|v| !v.is_null())
            .map(parse_iso_or_num_ms)
            .unwrap_or(created_at);
        let error = o["cancelReason"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string());

        OrderInfo {
            order_id,
            client_order_id,
            exchange_id: self.id.clone(),
            account_id: self.account_id.clone(),
            symbol: o["market"].as_str().unwrap_or("").to_string(),
            side: o["side"].as_str().unwrap_or("").to_ascii_lowercase(),
            order_type,
            status,
            price,
            quantity: qty,
            filled_quantity: filled,
            remaining_quantity: remaining,
            average_fill_price: avg_px,
            trigger_px,
            tpsl,
            error,
            origin: String::new(),
            created_at,
            updated_at,
        }
    }

    pub(crate) async fn place_order_ondoperps(&self, req: OrderRequest) -> VenueResult<Order> {
        self.check_cool()?;
        if req.quantity <= 0.0 || !req.quantity.is_finite() {
            return Err(VenueError::invalid_params("下单数量必须大于 0"));
        }
        let side = req.side.to_ascii_lowercase();
        if side != "buy" && side != "sell" {
            return Err(VenueError::invalid_params(format!("无效的买卖方向：{}", req.side)));
        }
        let prec = self.market_precision(&req.symbol).await?;
        let aligned_qty = align_down(to_decimal(req.quantity), to_decimal(prec.step_size));
        if aligned_qty <= Decimal::ZERO {
            return Err(VenueError::invalid_params(format!(
                "下单数量 {} 小于最小步长 {}",
                req.quantity, prec.step_size
            )));
        }
        let size_str = format_decimal(aligned_qty);
        let cloid = req
            .client_order_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(fallback_cloid);

        // Trigger (TP/SL) order -> POST /v1/perps/stop_order
        if let Some(trigger_px) = req.trigger_px {
            if trigger_px <= 0.0 || !trigger_px.is_finite() {
                return Err(VenueError::invalid_params("触发价必须大于 0"));
            }
            let is_buy = side == "buy";
            let aligned_trig = align_price(trigger_px, prec.tick_size, is_buy, false);
            let trig_str = format_decimal(aligned_trig);
            // Closing a long requires selling; closing a short requires buying.
            let position_direction = if is_buy { "short" } else { "long" };
            let stop_type = match req.tpsl.as_deref().map(|s| s.to_ascii_lowercase()) {
                Some(ref s) if s == "tp" => "takeProfit",
                _ => "stopLoss",
            };
            let payload = json!({
                "market": req.symbol,
                "positionDirection": position_direction,
                "type": stop_type,
                "triggerPrice": trig_str,
                "quantity": size_str,
                "clientOrderId": cloid,
            });
            let body_str = payload.to_string();
            let (status, resp_body) = self
                .signed_write_raw(reqwest::Method::POST, "/v1/perps/stop_order", &body_str)
                .await
                .map_err(VenueError::UnknownOutcome)?;
            if !status.is_success() {
                return Err(map_write_error(status, &resp_body));
            }
            let v: Value = serde_json::from_str(&resp_body).map_err(|e| {
                VenueError::UnknownOutcome(format!("Ondo Perps 条件单响应解析失败：{e}"))
            })?;
            if v.get("success").and_then(|s| s.as_bool()) == Some(false) {
                return Err(map_write_error(status, &resp_body));
            }
            let res = v.get("result").unwrap_or(&Value::Null);
            let order_id = id_str(&res["orderId"]);
            if !order_id.is_empty() {
                self.remember_order_ids(&cloid, &order_id);
            }
            return Ok(Order {
                order_id: if order_id.is_empty() {
                    cloid.clone()
                } else {
                    order_id
                },
                client_order_id: cloid,
                exchange_id: self.id.clone(),
                account_id: self.account_id.clone(),
                symbol: req.symbol,
                side,
                order_type: "trigger".to_string(),
                quantity: aligned_qty.to_f64().unwrap_or(req.quantity),
                price: Some(aligned_trig.to_f64().unwrap_or(trigger_px)),
                status: OrderStatus::Open,
                ts: now_ms(),
                trigger_px: Some(aligned_trig.to_f64().unwrap_or(trigger_px)),
                tpsl: req.tpsl,
                filled_quantity: 0.0,
                average_fill_price: None,
            });
        }

        // Standard order -> POST /v1/perps/orders
        let kind = req.order_type.to_ascii_lowercase();
        let is_buy = side == "buy";
        let mut obj = serde_json::Map::new();
        obj.insert("market".into(), Value::String(req.symbol.clone()));
        obj.insert("side".into(), Value::String(side.clone()));
        obj.insert("size".into(), Value::String(size_str));
        obj.insert("clientOrderId".into(), Value::String(cloid.clone()));
        if req.reduce_only {
            obj.insert("reduceOnly".into(), Value::Bool(true));
        }
        match kind.as_str() {
            "market" => {
                obj.insert("type".into(), Value::String("market".into()));
            }
            "ioc" => {
                let px = req
                    .price
                    .filter(|p| *p > 0.0 && p.is_finite())
                    .ok_or_else(|| VenueError::invalid_params("IOC 订单缺少有效价格"))?;
                let aligned_px = align_price(px, prec.tick_size, is_buy, true);
                obj.insert("type".into(), Value::String("limit".into()));
                obj.insert("timeInForce".into(), Value::String("IOC".into()));
                obj.insert("price".into(), Value::String(format_decimal(aligned_px)));
            }
            "post_only" => {
                let px = req
                    .price
                    .filter(|p| *p > 0.0 && p.is_finite())
                    .ok_or_else(|| VenueError::invalid_params("PostOnly 订单缺少有效价格"))?;
                let aligned_px = align_price(px, prec.tick_size, is_buy, false);
                obj.insert("type".into(), Value::String("limit".into()));
                obj.insert("timeInForce".into(), Value::String("GTC".into()));
                obj.insert("postOnly".into(), Value::Bool(true));
                obj.insert("price".into(), Value::String(format_decimal(aligned_px)));
            }
            _ => {
                let px = req
                    .price
                    .filter(|p| *p > 0.0 && p.is_finite())
                    .ok_or_else(|| VenueError::invalid_params("限价单缺少有效价格"))?;
                let aligned_px = align_price(px, prec.tick_size, is_buy, false);
                obj.insert("type".into(), Value::String("limit".into()));
                obj.insert("timeInForce".into(), Value::String("GTC".into()));
                obj.insert("price".into(), Value::String(format_decimal(aligned_px)));
            }
        }
        let body_str = Value::Object(obj).to_string();
        let (status, resp_body) = self
            .signed_write_raw(reqwest::Method::POST, "/v1/perps/orders", &body_str)
            .await
            .map_err(VenueError::UnknownOutcome)?;
        if !status.is_success() {
            return Err(map_write_error(status, &resp_body));
        }
        let v: Value = serde_json::from_str(&resp_body).map_err(|e| {
            VenueError::UnknownOutcome(format!("Ondo Perps 下单响应解析失败：{e}"))
        })?;
        if v.get("success").and_then(|s| s.as_bool()) == Some(false) {
            return Err(map_write_error(status, &resp_body));
        }
        let res = v.get("result").unwrap_or(&Value::Null);
        let mut info = self.parse_order_object(res);
        if info.client_order_id.is_empty() {
            info.client_order_id = cloid;
        }
        if info.symbol.is_empty() {
            info.symbol = req.symbol;
        }
        if !info.order_id.is_empty() {
            self.remember_order_ids(&info.client_order_id, &info.order_id);
        }
        Ok(Order::from(&info))
    }

    pub(crate) async fn cancel_order_ondoperps(
        &self,
        order_id: &str,
        _symbol: &str,
    ) -> VenueResult<()> {
        self.check_cool()?;
        let resolved_id = self
            .oid_for_cloid(order_id)
            .unwrap_or_else(|| order_id.to_string());
        let path = format!("/v1/perps/orders/{}", format_order_path_id(&resolved_id));
        let (status, resp_body) = self
            .signed_write_raw(reqwest::Method::DELETE, &path, "")
            .await
            .map_err(VenueError::UnknownOutcome)?;
        if !status.is_success() {
            return Err(map_write_error(status, &resp_body));
        }
        if let Ok(v) = serde_json::from_str::<Value>(&resp_body)
            && v.get("success").and_then(|s| s.as_bool()) == Some(false) {
                return Err(map_write_error(status, &resp_body));
            }
        Ok(())
    }

    pub(crate) async fn open_orders_ondoperps(&self) -> VenueResult<Vec<Order>> {
        self.check_cool()?;
        let res = self
            .signed_get_result("/v1/perps/orders?status=open&limit=200")
            .await?;
        let arr = res.as_array().map(|a| a.as_slice()).unwrap_or(&[]);
        Ok(arr
            .iter()
            .map(|o| Order::from(&self.parse_order_object(o)))
            .collect())
    }

    pub(crate) async fn query_order_by_id_ondoperps(&self, id: &str) -> VenueResult<OrderInfo> {
        self.check_cool()?;
        let path = format!("/v1/perps/orders/{}", format_order_path_id(id));
        let res = self.signed_get_result(&path).await?;
        if res.is_null() {
            return Err(VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID));
        }
        Ok(self.parse_order_object(&res))
    }

    pub(crate) async fn query_order_by_cloid_ondoperps(
        &self,
        cloid: &str,
    ) -> VenueResult<OrderInfo> {
        let mut info = self.query_order_by_id_ondoperps(cloid).await?;
        if info.client_order_id.is_empty() && !is_internal_order_id(cloid) {
            info.client_order_id = cloid.to_string();
        }
        Ok(info)
    }

    pub(crate) async fn query_fills_ondoperps(&self, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.check_cool()?;
        let resolved_id = self
            .oid_for_cloid(cloid)
            .unwrap_or_else(|| format!("client:{cloid}"));
        let path = format!(
            "/v1/perps/orders/{}/fills",
            format_order_path_id(&resolved_id)
        );
        let res = self.signed_get_result(&path).await?;
        let arr = res.as_array().map(|a| a.as_slice()).unwrap_or(&[]);
        Ok(arr
            .iter()
            .filter_map(|f| {
                super::account_ws::parse_ws_fill(f, &self.id, &self.account_id, &|_| {
                    Some(cloid.to_string())
                })
            })
            .collect())
    }

    pub(crate) async fn set_leverage_ondoperps(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.check_cool()?;
        if leverage == 0 {
            return Err(VenueError::invalid_params("杠杆倍数必须大于 0"));
        }
        let body = json!({
            "market": symbol,
            "leverage": leverage.to_string(),
        })
        .to_string();
        let (status, resp_body) = self
            .signed_write_raw(reqwest::Method::POST, "/v1/perps/leverage", &body)
            .await
            .map_err(VenueError::UnknownOutcome)?;
        if !status.is_success() {
            return Err(map_write_error(status, &resp_body));
        }
        if let Ok(v) = serde_json::from_str::<Value>(&resp_body)
            && v.get("success").and_then(|s| s.as_bool()) == Some(false) {
                return Err(map_write_error(status, &resp_body));
            }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_order_status_and_path_id() {
        assert_eq!(map_order_status("open", 0.0), OrderStatus::Open);
        assert_eq!(map_order_status("open", 1.5), OrderStatus::PartiallyFilled);
        assert_eq!(map_order_status("fullyfilled", 10.0), OrderStatus::Filled);
        assert_eq!(map_order_status("canceled", 0.0), OrderStatus::Canceled);
        assert_eq!(map_order_status("untriggered", 0.0), OrderStatus::Open);
        assert_eq!(map_order_status("unknown", 0.0), OrderStatus::Unresolved);

        assert_eq!(
            format_order_path_id("197ec08e001658690721be129e7fa595"),
            "197ec08e001658690721be129e7fa595"
        );
        assert_eq!(
            format_order_path_id("550e8400-e29b-41d4-a716-446655440000"),
            "client:550e8400-e29b-41d4-a716-446655440000"
        );
        assert_eq!(format_order_path_id("client:abc123"), "client:abc123");
        assert!(is_internal_order_id("197ec08e001658690721be129e7fa595"));
        assert!(!is_internal_order_id("550e8400-e29b-41d4-a716-446655440000"));
        assert!(!is_internal_order_id("0x1234"));
    }

    #[test]
    fn parses_trigger_stop_order_fields() {
        let signer = std::sync::Arc::new(
            super::super::sign::OndoPerpsSigner::new("ondoKeyId_t", "ondoApiSecret_s").unwrap(),
        );
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let adapter = OndoPerpsAdapter::new("ondoperps", "acc1".into(), signer, tx);
        let stop_json = serde_json::json!({
            "orderId": "3f1c2b9a7d4e4f6a8b0c1d2e3f4a5b6c",
            "clientOrderId": "tp-001",
            "side": "sell",
            "price": "0",
            "size": "2.5",
            "market": "AAPL-USD.P",
            "filledSize": "0",
            "filledCost": "0",
            "status": "untriggered",
            "createdAt": "2026-12-10T12:00:00Z",
            "type": "takeProfitMarket",
            "stopOrderType": "takeProfit",
            "triggerPrice": "240.50"
        });
        let info = adapter.parse_order_object(&stop_json);
        assert_eq!(info.order_type, "trigger");
        assert_eq!(info.trigger_px, Some(240.5));
        assert_eq!(info.tpsl.as_deref(), Some("tp"));
        assert_eq!(info.status, OrderStatus::Open);
    }

    #[test]
    fn maps_read_and_write_errors_correctly() {
        let not_found = map_read_error(
            reqwest::StatusCode::NOT_FOUND,
            r#"{"success":false,"error_code":"order_not_found","error":"Order not found"}"#,
        );
        assert_eq!(
            not_found,
            VenueError::Rejected {
                code: Some(404),
                reason: RejectReason::OrderNotFound,
                msg: UNKNOWN_OID.to_string(),
            }
        );

        let post_only = map_write_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"success":false,"error_code":"post_only_has_match","error":"Would match"}"#,
        );
        assert!(post_only.pre_send());
        assert_eq!(post_only.reject_reason(), Some(RejectReason::PostOnlyCrossed));

        let reduce_only = map_write_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"success":false,"error_code":"reduce_only_exceeds_position","error":"Exceeds"}"#,
        );
        assert_eq!(reduce_only.reject_reason(), Some(RejectReason::ReduceOnlyRejected));

        let restricted = map_write_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"success":false,"error_code":"price_over_ui_limit_10mm","error":"Over limit"}"#,
        );
        assert_eq!(restricted.reject_reason(), Some(RejectReason::SymbolRestricted));

        let rl_by_code = map_write_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"success":false,"error_code":"rate_limit_exceeded","error":"Slow down"}"#,
        );
        assert!(matches!(rl_by_code, VenueError::RateLimited { .. }));

        let server_err = map_write_error(
            reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            r#"{"success":false,"error":"internal"}"#,
        );
        assert!(!server_err.pre_send());

        let rate = map_write_error(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            r#"{"success":false,"error":"rate limit"}"#,
        );
        assert!(matches!(rate, VenueError::RateLimited { .. }));
    }

    #[test]
    fn ioc_zero_and_partial_fill_and_trigger_error_codes() {
        let signer = std::sync::Arc::new(
            super::super::sign::OndoPerpsSigner::new("ondoKeyId_t", "ondoApiSecret_s").unwrap(),
        );
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let adapter = OndoPerpsAdapter::new("ondoperps", "acc1".into(), signer, tx);

        let zero_ioc = serde_json::json!({
            "orderId": "11112222333344445555666677778888",
            "clientOrderId": "ioc-zero",
            "side": "buy",
            "price": "250.0",
            "size": "1.0",
            "market": "AAPL-USD.P",
            "filledSize": "0",
            "filledCost": "0",
            "status": "canceled",
            "type": "limit",
            "timeInForce": "IOC"
        });
        let z = adapter.parse_order_object(&zero_ioc);
        assert_eq!(z.status, OrderStatus::Canceled);
        assert_eq!(z.filled_quantity, 0.0);
        assert_eq!(z.average_fill_price, None);

        let part_ioc = serde_json::json!({
            "orderId": "99998888777766665555444433332222",
            "clientOrderId": "ioc-part",
            "side": "buy",
            "price": "250.0",
            "size": "1.0",
            "market": "AAPL-USD.P",
            "filledSize": "0.4",
            "filledCost": "100.0",
            "status": "canceled",
            "type": "limit",
            "timeInForce": "IOC"
        });
        let p = adapter.parse_order_object(&part_ioc);
        assert_eq!(p.status, OrderStatus::Canceled);
        assert!((p.filled_quantity - 0.4).abs() < 1e-9);
        assert!((p.average_fill_price.expect("vwap") - 250.0).abs() < 1e-6);

        let ins = map_write_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"success":false,"error_code":"insufficient_margin","error":"Not enough margin"}"#,
        );
        assert_eq!(ins.reject_reason(), Some(RejectReason::InsufficientMargin));

        let unk = map_write_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"success":false,"error_code":"novel_trigger_code","error":"Novel stop error"}"#,
        );
        assert_eq!(unk.reject_reason(), Some(RejectReason::Unknown));
        assert!(unk.to_string().contains("Novel stop error"));
    }
}
