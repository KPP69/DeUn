//! Ondo Perps order placement, stop-order (TP/SL), cancellation, query, fills,
//! and leverage management over authenticated REST endpoints.

use std::time::{Duration, Instant};

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde_json::{json, Value};

use super::{MarketPrecision, OndoPerpsAdapter, ONDOPERPS_REST_URL};
use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};
use crate::core::precision::{align_down, align_price_for_side, align_up, to_decimal};
use crate::core::types::{Order, OrderInfo, OrderRequest, OrderStatus, TradeInfo};
use crate::core::util::{f64_from, now_ms};
use crate::venues::common::{format_decimal, id_str, to_ms};

const PRECISION_CACHE_TTL: Duration = Duration::from_secs(60);

fn parse_iso_or_num_ms(v: &Value) -> i64 {
    if let Some(s) = v.as_str() {
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
            return dt.timestamp_millis();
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

/// Classify a non-2xx HTTP response on a READ path (`GET`).
pub(crate) fn map_read_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    let code_num = status.as_u16() as i64;
    let (err_code, msg) = extract_error_parts(body);
    if status.as_u16() == 429 {
        return VenueError::RateLimited {
            code: Some(429),
            msg,
        };
    }
    if status.is_server_error() {
        return VenueError::Transport(format!("HTTP {code_num}：{msg}"));
    }
    if status.as_u16() == 404 || err_code.as_deref() == Some("order_not_found") {
        return VenueError::Rejected {
            code: Some(404),
            msg: UNKNOWN_OID.to_string(),
        };
    }
    let detail = match err_code {
        Some(c) if !msg.contains(&c) => format!("{c}: {msg}"),
        _ => msg,
    };
    VenueError::Rejected {
        code: Some(code_num),
        msg: detail,
    }
}

/// Classify a non-2xx HTTP response on a WRITE path (`POST` / `DELETE`).
pub(crate) fn map_write_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    let code_num = status.as_u16() as i64;
    let (err_code, msg) = extract_error_parts(body);
    if status.as_u16() == 429 {
        return VenueError::RateLimited {
            code: Some(429),
            msg,
        };
    }
    if status.is_server_error() {
        return VenueError::UnknownOutcome(format!("HTTP {code_num}：{msg}"));
    }
    let detail = match err_code {
        Some(c) if !msg.contains(&c) => format!("{c}: {msg}"),
        _ => msg,
    };
    VenueError::Rejected {
        code: Some(code_num),
        msg: detail,
    }
}

/// Map Ondo Perps order status string to DeUn `OrderStatus`.
pub(crate) fn map_order_status(raw: &str, filled: f64) -> OrderStatus {
    match raw.to_ascii_lowercase().as_str() {
        "open" | "untriggered" | "pending" => {
            if filled > 0.0 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Open
            }
        }
        "partiallyfilled" | "partially_filled" => OrderStatus::PartiallyFilled,
        "fullyfilled" | "filled" => OrderStatus::Filled,
        "canceled" | "cancelled" => OrderStatus::Canceled,
        "expired" => OrderStatus::Expired,
        "rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Unresolved,
    }
}

/// Reject an HTTP 200 order acknowledgement whose payload status is `"rejected"`.
pub(crate) fn parse_stop_order_ack(res: &Value) -> VenueResult<(OrderStatus, f64, Option<f64>)> {
    let filled = f64_from(&res["filledSize"]).max(0.0);
    let filled_cost = f64_from(&res["filledCost"]).max(0.0);
    let avg_px = if filled > 0.0 && filled_cost > 0.0 {
        Some(filled_cost / filled)
    } else {
        None
    };
    let stop_status = match res["status"].as_str() {
        Some(s) if !s.trim().is_empty() => map_order_status(s, filled),
        _ if res.is_null() => OrderStatus::Unresolved,
        _ => map_order_status("", filled),
    };
    check_ack_rejected(res, stop_status, None)?;
    Ok((stop_status, filled, avg_px))
}

fn check_ack_rejected(
    res: &Value,
    status: OrderStatus,
    err_hint: Option<&str>,
) -> VenueResult<()> {
    if status != OrderStatus::Rejected {
        return Ok(());
    }
    let reason = err_hint
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or_else(|| {
            res.get("rejectReason")
                .or_else(|| res.get("cancelReason"))
                .or_else(|| res.get("error"))
                .or_else(|| res.get("message"))
                .and_then(|x| x.as_str())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
        })
        .unwrap_or_else(|| "Ondo Perps 订单被拒（status=rejected）".to_string());
    Err(VenueError::rejected(reason))
}

/// Format an order identifier for Ondo's `{orderID}` path parameter:
/// Ondo internal IDs are 32-char lowercase hex strings; anything else (UUID with `-`,
/// `0x`-prefixed cloid, or custom clientOrderId) uses the `client:{id}` prefix.
/// True when `id` matches Ondo Perps's 32-char lowercase/hex internal `orderId`.
pub(crate) fn is_internal_order_id(id: &str) -> bool {
    let s = id.trim();
    s.len() == 32 && s.chars().all(|c| c.is_ascii_hexdigit())
}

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

/// Format an explicit client order ID (`cloid`) for Ondo's `{orderID}` path parameter:
/// always prefixes with `client:` (avoiding `is_internal_order_id` heuristic misclassification
/// when an external `cloid` happens to be 32 hex chars).
pub(crate) fn format_client_order_path_id(cloid: &str) -> String {
    let s = cloid.trim();
    if s.starts_with("client:") {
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
            if let Some((prec, ts)) = cache.get(symbol) {
                if now.saturating_duration_since(*ts) < PRECISION_CACHE_TTL {
                    return Ok(*prec);
                }
            }
        }
        // Check shared MarketCatalog first to avoid redundant HTTP fetches.
        if let Some(ref catalog) = self.catalog {
            if let Some(info) = catalog.get_exact(&self.id, symbol) {
                if let (Some(tick_size), Some(step_size)) = (info.tick_size, info.step_size) {
                    if tick_size > 0.0 && step_size > 0.0 {
                        let prec = MarketPrecision {
                            tick_size,
                            step_size,
                        };
                        self.precision_cache
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(symbol.to_string(), (prec, now));
                        return Ok(prec);
                    }
                }
            }
        }
        // Fallback: fetch `/v1/markets` directly.
        let url = format!("{ONDOPERPS_REST_URL}/v1/markets");
        let v = crate::core::market::get_json(&self.http(), &url)
            .await
            .map_err(VenueError::transport)?;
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
        found.ok_or_else(|| VenueError::rejected(format!("未找到标的 {symbol} 的精度信息")))
    }

    pub(crate) fn parse_order_object(&self, o: &Value) -> OrderInfo {
        let order_id = id_str(&o["orderId"]);
        let cloid_raw = o["clientOrderId"].as_str().unwrap_or("").to_string();
        let client_order_id = if !cloid_raw.is_empty() {
            cloid_raw
        } else if !order_id.is_empty() {
            self.orders
                .get_by_account_oid(&self.account_id, &order_id)
                .map(|s| s.client_order_id)
                .unwrap_or_default()
        } else {
            String::new()
        };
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
            if p > 0.0 {
                Some(p)
            } else {
                None
            }
        };
        let raw_type = o["type"].as_str().unwrap_or("limit").to_ascii_lowercase();
        let tif = o["timeInForce"].as_str().unwrap_or("").to_ascii_uppercase();
        let trigger_px = {
            let t = f64_from(&o["triggerPrice"]);
            if t > 0.0 {
                Some(t)
            } else {
                None
            }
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
            reduce_only: o["reduceOnly"].as_bool().unwrap_or(trigger_px.is_some()),
            is_position_tpsl: false,
        }
    }

    pub(crate) async fn place_order_ondoperps(&self, req: OrderRequest) -> VenueResult<Order> {
        self.check_cool()?;
        if req.quantity <= 0.0 || !req.quantity.is_finite() {
            return Err(VenueError::rejected("下单数量必须大于 0"));
        }
        let side = req.side.to_ascii_lowercase();
        if side != "buy" && side != "sell" {
            return Err(VenueError::rejected(format!("无效的买卖方向：{}", req.side)));
        }
        let prec = self.market_precision(&req.symbol).await?;
        let aligned_qty = align_down(to_decimal(req.quantity), to_decimal(prec.step_size));
        if aligned_qty <= Decimal::ZERO {
            return Err(VenueError::rejected(format!(
                "下单数量 {} 小于最小步长 {}",
                req.quantity, prec.step_size
            )));
        }
        let size_str = format_decimal(aligned_qty);
        let cloid = req
            .client_order_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());

        // Trigger (TP/SL) order -> POST /v1/perps/stop_order
        if let Some(trigger_px) = req.trigger_px {
            if req.trigger_is_market.or(req.is_market) == Some(false) {
                return Err(VenueError::rejected("Ondo Perps 止盈止损仅支持市价触发"));
            }
            if trigger_px <= 0.0 || !trigger_px.is_finite() {
                return Err(VenueError::rejected("触发价必须大于 0"));
            }
            let is_buy = side == "buy";
            let tpsl_tag = match req.tpsl.as_deref().map(|s| s.to_ascii_lowercase()) {
                Some(ref s) if s == "tp" => "tp",
                _ => "sl",
            };
            let aligned_trig = crate::core::precision::align_trigger_price(
                crate::core::precision::to_decimal(trigger_px),
                crate::core::precision::to_decimal(prec.tick_size),
                is_buy,
                tpsl_tag,
            );
            if aligned_trig <= Decimal::ZERO {
                return Err(VenueError::rejected(format!(
                    "触发价 {trigger_px} 对齐步长 {} 后无效（<= 0）",
                    prec.tick_size
                )));
            }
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
            let (stop_status, filled_quantity, average_fill_price) = parse_stop_order_ack(res)?;
            let order_id = id_str(&res["orderId"]);
            return Ok(Order {
                order_id,
                client_order_id: cloid,
                exchange_id: self.id.clone(),
                account_id: self.account_id.clone(),
                symbol: req.symbol,
                side,
                order_type: "trigger".to_string(),
                quantity: aligned_qty.to_f64().unwrap_or(req.quantity),
                price: Some(aligned_trig.to_f64().unwrap_or(trigger_px)),
                status: stop_status,
                ts: now_ms(),
                trigger_px: Some(aligned_trig.to_f64().unwrap_or(trigger_px)),
                tpsl: req.tpsl,
                filled_quantity,
                average_fill_price,
                reduce_only: req.reduce_only,
                is_position_tpsl: false,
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
                    .ok_or_else(|| VenueError::rejected("IOC 订单缺少有效价格"))?;
                let aligned_px = align_price(px, prec.tick_size, is_buy, true);
                if aligned_px <= Decimal::ZERO {
                    return Err(VenueError::rejected("归整后价格不大于 0，无法下单"));
                }
                obj.insert("type".into(), Value::String("limit".into()));
                obj.insert("timeInForce".into(), Value::String("IOC".into()));
                obj.insert("price".into(), Value::String(format_decimal(aligned_px)));
            }
            "post_only" => {
                let px = req
                    .price
                    .filter(|p| *p > 0.0 && p.is_finite())
                    .ok_or_else(|| VenueError::rejected("PostOnly 订单缺少有效价格"))?;
                let aligned_px = align_price(px, prec.tick_size, is_buy, false);
                if aligned_px <= Decimal::ZERO {
                    return Err(VenueError::rejected("归整后价格不大于 0，无法下单"));
                }
                obj.insert("type".into(), Value::String("limit".into()));
                obj.insert("timeInForce".into(), Value::String("GTC".into()));
                obj.insert("postOnly".into(), Value::Bool(true));
                obj.insert("price".into(), Value::String(format_decimal(aligned_px)));
            }
            "limit" => {
                let px = req
                    .price
                    .filter(|p| *p > 0.0 && p.is_finite())
                    .ok_or_else(|| VenueError::rejected("限价单缺少有效价格"))?;
                let aligned_px = align_price(px, prec.tick_size, is_buy, false);
                if aligned_px <= Decimal::ZERO {
                    return Err(VenueError::rejected("归整后价格不大于 0，无法下单"));
                }
                obj.insert("type".into(), Value::String("limit".into()));
                obj.insert("timeInForce".into(), Value::String("GTC".into()));
                obj.insert("price".into(), Value::String(format_decimal(aligned_px)));
            }
            other => {
                return Err(VenueError::rejected(format!("不支持的订单类型：{other}")));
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
        check_ack_rejected(res, info.status, info.error.as_deref())?;
        if info.client_order_id.is_empty() {
            info.client_order_id = cloid;
        }
        if info.symbol.is_empty() {
            info.symbol = req.symbol;
        }
        Ok(Order::from(&info))
    }

    pub(crate) async fn cancel_order_ondoperps(
        &self,
        order_id: &str,
        _symbol: &str,
    ) -> VenueResult<()> {
        self.check_cool()?;
        // Resolve stored internal exchange order_id when caller passes a cloid;
        // otherwise treat uncached IDs as client order IDs (always `client:`-prefixed)
        // unless matched by `get_by_account_oid` as an internal order_id.
        let path_seg = if let Some(stored) = self
            .orders
            .get(order_id)
            .or_else(|| self.orders.get_by_account_oid(&self.account_id, order_id))
        {
            let oid = stored.order_id.trim();
            if is_internal_order_id(oid)
                && (!oid.eq_ignore_ascii_case(&stored.client_order_id)
                    || stored.origin == "external")
            {
                format_order_path_id(oid)
            } else {
                format_client_order_path_id(order_id)
            }
        } else if is_internal_order_id(order_id) {
            format_order_path_id(order_id)
        } else {
            format_client_order_path_id(order_id)
        };
        let path = format!("/v1/perps/orders/{path_seg}");
        let (status, resp_body) = self
            .signed_write_raw(reqwest::Method::DELETE, &path, "")
            .await
            .map_err(VenueError::UnknownOutcome)?;
        if !status.is_success() {
            return Err(map_write_error(status, &resp_body));
        }
        if !resp_body.trim().is_empty() {
            let v: Value = serde_json::from_str(&resp_body).map_err(|e| {
                VenueError::UnknownOutcome(format!("Ondo Perps 撤单响应解析失败：{e}"))
            })?;
            if v.get("success").and_then(|s| s.as_bool()) == Some(false) {
                return Err(map_write_error(status, &resp_body));
            }
        }
        Ok(())
    }

    pub(crate) async fn open_orders_ondoperps(&self) -> VenueResult<Vec<Order>> {
        self.check_cool()?;
        let (open_res, trig_res) = tokio::join!(
            self.signed_get_result("/v1/perps/orders?status=open&limit=200"),
            self.signed_get_result("/v1/perps/orders?status=untriggered&limit=200"),
        );
        let open_val = open_res?;
        let mut out: Vec<Order> = open_val
            .as_array()
            .map(|a| a.as_slice())
            .unwrap_or(&[])
            .iter()
            .map(|o| Order::from(&self.parse_order_object(o)))
            .collect();
        match trig_res {
            Ok(trig_val) => {
                let mut seen: std::collections::HashSet<String> =
                    out.iter().map(|o| o.order_id.clone()).collect();
                for o in trig_val.as_array().map(|a| a.as_slice()).unwrap_or(&[]) {
                    let parsed = Order::from(&self.parse_order_object(o));
                    if parsed.order_id.is_empty() || seen.insert(parsed.order_id.clone()) {
                        out.push(parsed);
                    }
                }
            }
            Err(VenueError::Rejected { code: Some(404), .. }) => {}
            Err(e) => {
                self.log(
                    "warn",
                    format!(
                        "[REST] {} 条件挂单列表查询失败：{e}",
                        self.account_tag()
                    ),
                );
                return Err(e);
            }
        }
        Ok(out)
    }

    pub(crate) async fn query_order_by_id_ondoperps(&self, id: &str) -> VenueResult<OrderInfo> {
        self.check_cool()?;
        let path = format!("/v1/perps/orders/{}", format_order_path_id(id));
        let res = self.signed_get_result(&path).await?;
        if res.is_null() {
            return Err(VenueError::rejected(UNKNOWN_OID));
        }
        Ok(self.parse_order_object(&res))
    }

    pub(crate) fn order_query_path_for_cloid(&self, cloid: &str) -> String {
        if let Some(oid) = self
            .orders
            .get(cloid)
            .or_else(|| self.orders.get_by_account_oid(&self.account_id, cloid))
            .filter(|o| {
                let s = o.order_id.trim();
                is_internal_order_id(s)
                    && (!s.eq_ignore_ascii_case(cloid)
                        || (o.client_order_id.eq_ignore_ascii_case(s) && o.origin == "external"))
            })
            .map(|o| o.order_id.trim().to_string())
        {
            format!("/v1/perps/orders/{oid}")
        } else {
            format!("/v1/perps/orders/{}", format_client_order_path_id(cloid))
        }
    }

    pub(crate) async fn query_order_by_cloid_ondoperps(
        &self,
        cloid: &str,
    ) -> VenueResult<OrderInfo> {
        self.check_cool()?;
        let path = self.order_query_path_for_cloid(cloid);
        let res = self.signed_get_result(&path).await?;
        if res.is_null() {
            return Err(VenueError::rejected(UNKNOWN_OID));
        }
        let mut info = self.parse_order_object(&res);
        if info.client_order_id.is_empty() {
            info.client_order_id = cloid.to_string();
        }
        Ok(info)
    }

    pub(crate) fn fills_query_path(&self, cloid: &str) -> String {
        if let Some(oid) = self
            .orders
            .get(cloid)
            .or_else(|| self.orders.get_by_account_oid(&self.account_id, cloid))
            .filter(|o| {
                let s = o.order_id.trim();
                is_internal_order_id(s)
                    && (!s.eq_ignore_ascii_case(cloid)
                        || (o.client_order_id.eq_ignore_ascii_case(s) && o.origin == "external"))
            })
            .map(|o| o.order_id.trim().to_string())
        {
            format!("/v1/perps/orders/{oid}/fills")
        } else {
            format!("/v1/perps/orders/{}/fills", format_client_order_path_id(cloid))
        }
    }

    pub(crate) async fn query_fills_ondoperps(&self, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.check_cool()?;
        let path = self.fills_query_path(cloid);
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

    /// Query realized funding fees from Ondo Perps `GET /v1/perps/funding_fees`
    /// with bounded cursor pagination and `id` deduplication.
    pub(crate) async fn query_funding_payments_ondoperps(
        &self,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<crate::core::types::FundingPayment>> {
        self.check_cool()?;
        let clamped_since = since_ms.max(0);
        let sym = symbol.trim();
        let mut cursor: Option<String> = None;
        let mut visited = std::collections::HashSet::<String>::new();
        let mut seen_ids = std::collections::HashSet::<String>::new();
        let mut out = Vec::new();
        for _ in 0..5 {
            let mut path = format!("/v1/perps/funding_fees?market={sym}&limit=100");
            if let Some(ref c) = cursor {
                if !c.is_empty() && !c.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
                    path.push_str("&cursor=");
                    for b in c.bytes() {
                        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
                            path.push(b as char);
                        } else {
                            path.push_str(&format!("%{b:02X}"));
                        }
                    }
                }
            }
            let v = self.signed_get_result(&path).await?;
            let (rows, next_cursor, min_ts_ms) =
                parse_ondoperps_funding_fees(&v, sym, clamped_since);
            for (id_opt, payment) in rows {
                if id_opt.is_none_or(|id| seen_ids.insert(id)) {
                    out.push(payment);
                }
            }
            if min_ts_ms.is_some_and(|m| m < clamped_since) {
                break;
            }
            match next_cursor {
                Some(nc) if visited.insert(nc.clone()) => cursor = Some(nc),
                _ => break,
            }
        }
        Ok(out)
    }

    pub(crate) async fn set_leverage_ondoperps(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.check_cool()?;
        if leverage == 0 {
            return Err(VenueError::rejected("杠杆倍数必须大于 0"));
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
        if !resp_body.trim().is_empty() {
            let v: Value = serde_json::from_str(&resp_body).map_err(|e| {
                VenueError::UnknownOutcome(format!("Ondo Perps 杠杆响应解析失败：{e}"))
            })?;
            if v.get("success").and_then(|s| s.as_bool()) == Some(false) {
                return Err(map_write_error(status, &resp_body));
            }
        }
        Ok(())
    }
}

pub(crate) type OndoFundingPage = (
    Vec<(Option<String>, crate::core::types::FundingPayment)>,
    Option<String>,
    Option<i64>,
);

fn parse_ondo_funding_ts_ms(val: &Value) -> Option<i64> {
    if let Some(n) = val.as_i64() {
        return Some(crate::venues::common::to_ms(n));
    }
    if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
            return Some(dt.timestamp_millis());
        }
        if let Ok(n) = s.parse::<i64>() {
            return Some(crate::venues::common::to_ms(n));
        }
    }
    None
}

/// Parse an Ondo Perps `/v1/perps/funding_fees` page into `(rows_with_id, next_cursor, min_row_ts_ms)`.
pub(crate) fn parse_ondoperps_funding_fees(
    v: &Value,
    symbol: &str,
    since_ms: i64,
) -> OndoFundingPage {
    let next_cursor = v["nextCursor"]
        .as_str()
        .or_else(|| v["next_cursor"].as_str())
        .or_else(|| v["cursor"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let arr_opt = v
        .as_array()
        .or_else(|| v["data"].as_array())
        .or_else(|| v["items"].as_array())
        .or_else(|| v["fundingFees"].as_array())
        .or_else(|| v["payments"].as_array());
    let Some(arr) = arr_opt else {
        return (Vec::new(), next_cursor, None);
    };
    let target = symbol.trim();
    if target.is_empty() {
        return (Vec::new(), next_cursor, None);
    }
    let mut rows = Vec::new();
    let mut seen_ids = std::collections::HashSet::<String>::new();
    let mut min_ts_ms: Option<i64> = None;
    for row in arr {
        let market = row["market"]
            .as_str()
            .or_else(|| row["symbol"].as_str())
            .unwrap_or("")
            .trim();
        if !market.eq_ignore_ascii_case(target) {
            continue;
        }
        let ts_ms = parse_ondo_funding_ts_ms(&row["time"])
            .or_else(|| parse_ondo_funding_ts_ms(&row["timestamp"]))
            .or_else(|| parse_ondo_funding_ts_ms(&row["createdAt"]));
        let Some(ts_ms) = ts_ms else {
            continue;
        };
        min_ts_ms = Some(min_ts_ms.map_or(ts_ms, |m| m.min(ts_ms)));
        if ts_ms < since_ms {
            continue;
        }
        let amount_usd = crate::core::util::parse_finite_f64(&row["amount"])
            .or_else(|| crate::core::util::parse_finite_f64(&row["payment"]))
            .or_else(|| crate::core::util::parse_finite_f64(&row["fundingPayment"]))
            .or_else(|| crate::core::util::parse_finite_f64(&row["fundingFee"]));
        let Some(amount_usd) = amount_usd else {
            continue;
        };
        let id = crate::venues::common::id_str(&row["id"]);
        let id_opt = (!id.is_empty()).then_some(id);
        if id_opt.as_ref().is_some_and(|id| !seen_ids.insert(id.clone())) {
            continue;
        }
        rows.push((
            id_opt,
            crate::core::types::FundingPayment {
                symbol: market.to_string(),
                amount_usd,
                ts_ms,
            },
        ));
    }
    (rows, next_cursor, min_ts_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_order_status_and_path_id() {
        assert_eq!(map_order_status("open", 0.0), OrderStatus::Open);
        assert_eq!(map_order_status("open", 1.5), OrderStatus::PartiallyFilled);
        assert_eq!(
            map_order_status("partiallyFilled", 0.5),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(
            map_order_status("partially_filled", 0.5),
            OrderStatus::PartiallyFilled
        );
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
    fn cloid_and_fills_query_paths_always_prefix_cloids_and_keep_raw_known_order_ids() {
        let signer = std::sync::Arc::new(
            super::super::sign::OndoPerpsSigner::new("ondoKeyId_t", "ondoApiSecret_s").unwrap(),
        );
        let orders = std::sync::Arc::new(crate::store::orders::OrderStore::new());
        let adapter = OndoPerpsAdapter::new(
            crate::venues::common::VenueBase::new("ondoperps", "acc-fills-path".into(), crate::bus::EventBus::new(8), std::sync::Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())), orders.clone(), std::sync::Arc::new(crate::reconcile::ReconcileState::new())),
            signer,
        );
        // Unknown 32-char hex cloid MUST be prefixed with `client:` (never misclassified as internal orderId).
        assert_eq!(
            adapter.order_query_path_for_cloid("197ec08e001658690721be129e7fa595"),
            "/v1/perps/orders/client:197ec08e001658690721be129e7fa595"
        );
        assert_eq!(
            adapter.fills_query_path("197ec08e001658690721be129e7fa595"),
            "/v1/perps/orders/client:197ec08e001658690721be129e7fa595/fills"
        );
        assert_eq!(
            adapter.order_query_path_for_cloid("550e8400-e29b-41d4-a716-446655440000"),
            "/v1/perps/orders/client:550e8400-e29b-41d4-a716-446655440000"
        );
        assert_eq!(
            adapter.fills_query_path("550e8400-e29b-41d4-a716-446655440000"),
            "/v1/perps/orders/client:550e8400-e29b-41d4-a716-446655440000/fills"
        );

        // Known order in store resolves to its raw internal `order_id` path.
        orders.insert(OrderInfo {
            order_id: "abcdef0123456789abcdef0123456789".into(),
            client_order_id: "550e8400-e29b-41d4-a716-446655440000".into(),
            exchange_id: "ondoperps".into(),
            account_id: "acc-fills-path".into(),
            symbol: "AAPL-USD.P".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            status: OrderStatus::Open,
            price: Some(220.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 1,
            updated_at: 1,
            reduce_only: false,
            is_position_tpsl: false,
        });
        assert_eq!(
            adapter.order_query_path_for_cloid("550e8400-e29b-41d4-a716-446655440000"),
            "/v1/perps/orders/abcdef0123456789abcdef0123456789"
        );
        assert_eq!(
            adapter.fills_query_path("550e8400-e29b-41d4-a716-446655440000"),
            "/v1/perps/orders/abcdef0123456789abcdef0123456789/fills"
        );
        // When query key equals the stored order_id, guard keeps `client:` prefix
        // so a cloid colliding with itself is never sent bare.
        assert_eq!(
            adapter.fills_query_path("abcdef0123456789abcdef0123456789"),
            "/v1/perps/orders/client:abcdef0123456789abcdef0123456789/fills"
        );

        // Stored order whose order_id is a non-internal ID (e.g., UUID copied from cloid)
        // must still emit the `client:` prefix.
        orders.insert(OrderInfo {
            order_id: "660e8400-e29b-41d4-a716-446655440000".into(),
            client_order_id: "660e8400-e29b-41d4-a716-446655440000".into(),
            exchange_id: "ondoperps".into(),
            account_id: "acc-fills-path".into(),
            symbol: "AAPL-USD.P".into(),
            side: "sell".into(),
            order_type: "trigger".into(),
            status: OrderStatus::Open,
            price: Some(210.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            trigger_px: Some(210.0),
            tpsl: Some("sl".into()),
            error: None,
            origin: "manual".into(),
            created_at: 2,
            updated_at: 2,
            reduce_only: true,
            is_position_tpsl: false,
        });
        assert_eq!(
            adapter.order_query_path_for_cloid("660e8400-e29b-41d4-a716-446655440000"),
            "/v1/perps/orders/client:660e8400-e29b-41d4-a716-446655440000"
        );
        assert_eq!(
            adapter.fills_query_path("660e8400-e29b-41d4-a716-446655440000"),
            "/v1/perps/orders/client:660e8400-e29b-41d4-a716-446655440000/fills"
        );

        // Stored order with empty order_id (e.g., stop_order ack lacking orderId)
        // must also keep the `client:` prefix.
        orders.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: "770e8400-e29b-41d4-a716-446655440000".into(),
            exchange_id: "ondoperps".into(),
            account_id: "acc-fills-path".into(),
            symbol: "AAPL-USD.P".into(),
            side: "sell".into(),
            order_type: "trigger".into(),
            status: OrderStatus::Open,
            price: Some(205.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            trigger_px: Some(205.0),
            tpsl: Some("sl".into()),
            error: None,
            origin: "manual".into(),
            created_at: 3,
            updated_at: 3,
            reduce_only: true,
            is_position_tpsl: false,
        });
        assert_eq!(
            adapter.order_query_path_for_cloid("770e8400-e29b-41d4-a716-446655440000"),
            "/v1/perps/orders/client:770e8400-e29b-41d4-a716-446655440000"
        );
        assert_eq!(
            adapter.fills_query_path("770e8400-e29b-41d4-a716-446655440000"),
            "/v1/perps/orders/client:770e8400-e29b-41d4-a716-446655440000/fills"
        );
    }

    #[test]
    fn parses_trigger_stop_order_fields() {
        let signer = std::sync::Arc::new(
            super::super::sign::OndoPerpsSigner::new("ondoKeyId_t", "ondoApiSecret_s").unwrap(),
        );
        let adapter = OndoPerpsAdapter::new(
            crate::venues::common::VenueBase::new("ondoperps", "acc1".into(), crate::bus::EventBus::new(8), std::sync::Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())), std::sync::Arc::new(crate::store::orders::OrderStore::new()), std::sync::Arc::new(crate::reconcile::ReconcileState::new())),
            signer,
        );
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
                msg: UNKNOWN_OID.to_string(),
            }
        );

        let post_only = map_write_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"success":false,"error_code":"post_only_has_match","error":"Would match"}"#,
        );
        assert!(post_only.pre_send());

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
    fn http_200_rejected_order_ack_returns_venue_error_rejected() {
        let res = serde_json::json!({
            "orderId": "3f1c2b9a7d4e4f6a8b0c1d2e3f4a5b6c",
            "status": "rejected",
            "rejectReason": "post_only_would_cross"
        });
        let st = map_order_status(res["status"].as_str().unwrap(), 0.0);
        assert_eq!(st, OrderStatus::Rejected);
        let err = check_ack_rejected(&res, st, None).unwrap_err();
        assert!(matches!(err, VenueError::Rejected { .. }));
        assert!(err.to_string().contains("post_only_would_cross"));

        assert!(check_ack_rejected(&serde_json::json!({"status": "open"}), OrderStatus::Open, None).is_ok());
    }

    #[test]
    fn stop_order_ack_propagates_status_and_parses_filled_size_and_cost() {
        let filled_res = serde_json::json!({
            "orderId": "stop-1",
            "status": "filled",
            "filledSize": "2.5",
            "filledCost": "500.0"
        });
        let (st, filled, avg) = parse_stop_order_ack(&filled_res).expect("filled stop ack");
        assert_eq!(st, OrderStatus::Filled);
        assert!((filled - 2.5).abs() < 1e-9);
        assert_eq!(avg, Some(200.0));

        let canceled_res = serde_json::json!({
            "orderId": "stop-2",
            "status": "canceled",
            "filledSize": "0"
        });
        let (st2, filled2, avg2) = parse_stop_order_ack(&canceled_res).expect("canceled stop ack");
        assert_eq!(st2, OrderStatus::Canceled);
        assert_eq!(filled2, 0.0);
        assert_eq!(avg2, None);

        let rejected_res = serde_json::json!({
            "orderId": "stop-3",
            "status": "rejected",
            "rejectReason": "invalid_trigger"
        });
        assert!(parse_stop_order_ack(&rejected_res).is_err());
    }

    proptest::proptest! {
        /// Ondo Perps `align_price` always produces tick-aligned Decimal prices.
        #[test]
        fn prop_ondo_align_price_always_aligned(
            px in 0.05f64..100_000.0,
            tick in proptest::sample::select(vec![0.001f64, 0.01, 0.1, 0.5, 1.0]),
            is_buy in proptest::prelude::any::<bool>(),
            is_taker in proptest::prelude::any::<bool>(),
        ) {
            let aligned = align_price(px, tick, is_buy, is_taker);
            let tick_d = crate::core::precision::to_decimal(tick);
            proptest::prop_assert!(aligned > rust_decimal::Decimal::ZERO);
            proptest::prop_assert_eq!(aligned % tick_d, rust_decimal::Decimal::ZERO);
        }
    }

    #[test]
    fn align_price_below_tick_floors_to_zero_for_passive_buy() {
        assert_eq!(align_price(0.0001, 0.01, true, false), Decimal::ZERO);
    }

    #[test]
    fn parse_ondoperps_funding_fees_handles_rfc3339_cursor_and_amount_aliases() {
        let payload = serde_json::json!({
            "data": [
                {"id": "f1", "market": "BTC-PERP", "amount": "-0.80", "createdAt": "2023-11-14T23:13:20Z"},
                {"id": "f1", "market": "BTC-PERP", "amount": "-0.80", "createdAt": "2023-11-14T23:13:20Z"},
                {"id": "f2", "symbol": "btc-perp", "fundingPayment": 1.30, "timestamp": 1_700_007_200_000i64},
                {"id": "f3", "market": "BTC-PERP", "fundingFee": "0.50", "time": 1_700_010_800i64},
                {"id": "f4", "market": "ETH-PERP", "amount": "99.0", "timestamp": 1_700_007_200_000i64},
                {"id": "f5", "market": "BTC-PERP", "amount": "12.0", "timestamp": 1_699_999_000_000i64},
                {"id": "f6", "market": "BTC-PERP", "amount": "NaN", "timestamp": 1_700_007_200_000i64}
            ],
            "nextCursor": "ondo-cur-2"
        });
        let (rows, cursor, min_ts) =
            super::parse_ondoperps_funding_fees(&payload, "BTC-PERP", 1_700_000_000_000);
        assert_eq!(cursor.as_deref(), Some("ondo-cur-2"));
        assert_eq!(min_ts, Some(1_699_999_000_000));
        assert_eq!(rows.len(), 3);
        let sum: f64 = rows.iter().map(|(_, p)| p.amount_usd).sum();
        assert!((sum - 1.0).abs() < 1e-12);
    }
}
