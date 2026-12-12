//! Arcus order placement, tiered tick alignment, cancellation, leverage update,
//! order queries, fill queries, and status/error mapping.

use std::sync::Arc;
use std::time::{Duration, Instant};

use deun_core::precision::{align_price_for_side, align_price_for_taker, to_decimal};
use deun_core::{
    Order, OrderInfo, OrderRequest, OrderStatus, RejectReason, TradeInfo, UNKNOWN_OID, VenueError,
    VenueResult,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{Value, json};

use super::{ARCUS_REST_URL, ArcusAdapter, sign};
use crate::common::{f64_from, format_decimal, id_str, to_ms};

const MARKET_CACHE_TTL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TickTier {
    pub up_to_price: Option<f64>,
    pub tick: f64,
}

pub fn parse_tick_tiers(v: &Value) -> Vec<TickTier> {
    let Some(list) = v.get("tickTiers").and_then(|t| t.as_array()) else {
        return Vec::new();
    };
    list.iter()
        .filter_map(|t| {
            let tick = f64_from(&t["tick"]);
            if tick <= 0.0 {
                return None;
            }
            Some(TickTier {
                up_to_price: t.get("upToPrice").and_then(|u| {
                    let f = f64_from(u);
                    if f > 0.0 { Some(f) } else { None }
                }),
                tick,
            })
        })
        .collect()
}

pub fn tick_for_price(tiers: &[TickTier], price: f64) -> Option<f64> {
    for t in tiers {
        match t.up_to_price {
            Some(up) if price <= up => return Some(t.tick),
            Some(_) => continue,
            None => return Some(t.tick),
        }
    }
    None
}

pub fn to_ticks_decimal(p: Decimal, tick_size: f64) -> Result<i64, String> {
    let t = to_decimal(tick_size);
    if t <= Decimal::ZERO {
        return Err("tick 必须大于 0".to_string());
    }
    let ticks = p / t;
    if ticks.fract() != Decimal::ZERO {
        return Err(format!("价格 {p} 不是 tick {tick_size} 的倍数"));
    }
    ticks
        .to_i64()
        .ok_or_else(|| format!("tick 数超出范围：{p} / {tick_size}"))
}

pub fn to_quantums(size: f64, step_size: f64) -> Result<i64, String> {
    let s = to_decimal(size);
    let t = to_decimal(step_size);
    if t <= Decimal::ZERO {
        return Err("step 必须大于 0".to_string());
    }
    let q = s / t;
    if q.fract() != Decimal::ZERO {
        return Err(format!("数量 {size} 不是 step {step_size} 的倍数"));
    }
    q.to_i64()
        .ok_or_else(|| format!("quantum 数超出范围：{size} / {step_size}"))
}

pub fn map_order_status(s: &str, filled: f64) -> OrderStatus {
    match s {
        "PENDING" => OrderStatus::Pending,
        "ACK" => OrderStatus::Submitted,
        "OPEN" | "UNTRIGGERED" | "TPSL_PLACED" | "TPSL_TRIGGERED" => {
            if filled > 0.0 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Open
            }
        }
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED"
        | "MARGIN_CANCELED"
        | "TPSL_CANCELED"
        | "LIQUIDATED"
        | "ADL"
        | "CANCEL_ACKNOWLEDGED"
        | "CANCEL_ALL_ACKNOWLEDGED"
        | "CANCEL_PENDING" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        "ERROR" => OrderStatus::Failed,
        _ => OrderStatus::Unresolved,
    }
}

/// Classify an Arcus `rejectionReason` / error message into a strongly-typed [`RejectReason`].
pub fn classify_arcus_error(reason: &str, msg: &str) -> RejectReason {
    let r_up = reason.trim().to_ascii_uppercase();
    let m_low = msg.trim().to_ascii_lowercase();
    let r_low = reason.trim().to_ascii_lowercase();

    if r_up == "ORDER_NOT_FOUND" || m_low == UNKNOWN_OID.to_ascii_lowercase() {
        return RejectReason::OrderNotFound;
    }
    if r_up == "FILL_WILL_EXCEED_TRADING_BOUND"
        || msg.contains("FILL_WILL_EXCEED_TRADING_BOUND")
        || r_up == "MARKET_CLOSED"
        || r_up == "TRADING_HALTED"
    {
        return RejectReason::SymbolRestricted;
    }
    if r_up == "INSUFFICIENT_MARGIN"
        || r_up == "INSUFFICIENT_BALANCE"
        || m_low.contains("insufficient margin")
        || m_low.contains("not enough margin")
        || m_low.contains("insufficient balance")
    {
        return RejectReason::InsufficientMargin;
    }
    if r_up == "POST_ONLY"
        || r_up.contains("POST_ONLY")
        || m_low.contains("post only")
        || m_low.contains("post_only")
    {
        return RejectReason::PostOnlyCrossed;
    }
    if r_up == "REDUCE_ONLY"
        || r_up.contains("REDUCE_ONLY")
        || m_low.contains("reduce only")
        || m_low.contains("reduce_only")
    {
        return RejectReason::ReduceOnlyRejected;
    }
    if r_low.contains("min_notional")
        || r_low.contains("min_size")
        || m_low.contains("min_notional")
        || m_low.contains("min notional")
        || m_low.contains("minimum notional")
        || m_low.contains("min_size")
    {
        return RejectReason::MinNotional;
    }
    if m_low.contains("rate limit") || m_low.contains("too many requests") {
        return RejectReason::RateLimited;
    }
    RejectReason::Unknown
}

pub fn map_order_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    let v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let msg = v["error"].as_str().unwrap_or("").to_string();
    let reason_str = v["rejectionReason"].as_str().unwrap_or("");
    if reason_str == "ORDER_NOT_FOUND" || status.as_u16() == 404 {
        return VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID.to_string());
    }
    if reason_str == "FILL_WILL_EXCEED_TRADING_BOUND"
        || msg.contains("FILL_WILL_EXCEED_TRADING_BOUND")
    {
        return VenueError::rejected_with(
            None,
            RejectReason::SymbolRestricted,
            "超出 Arcus 盘后交易价格限制（FILL_WILL_EXCEED_TRADING_BOUND）".to_string(),
        );
    }
    if status.as_u16() == 429 {
        return VenueError::RateLimited {
            code: Some(429),
            msg: if msg.is_empty() {
                "请求过于频繁".to_string()
            } else {
                msg
            },
        };
    }
    if status.is_success() {
        let detail = if !reason_str.is_empty() {
            reason_str.to_string()
        } else if !msg.is_empty() {
            msg.clone()
        } else if let Some(st) = v["status"].as_str() {
            st.to_string()
        } else {
            body.chars().take(200).collect()
        };
        let classified = classify_arcus_error(reason_str, &detail);
        if classified == RejectReason::RateLimited {
            return VenueError::RateLimited {
                code: Some(429),
                msg: detail,
            };
        }
        return VenueError::rejected_with(None, classified, detail);
    }
    if status.is_client_error() {
        let detail = if msg.is_empty() {
            body.chars().take(200).collect()
        } else {
            msg
        };
        let classified = classify_arcus_error(reason_str, &detail);
        if classified == RejectReason::RateLimited {
            return VenueError::RateLimited {
                code: Some(429),
                msg: detail,
            };
        }
        return VenueError::rejected_with(None, classified, detail);
    }
    VenueError::transport(format!("Arcus 接口返回 HTTP {status}"))
}

#[derive(Debug, Clone)]
pub(crate) struct MarketRow {
    pub market_id: u64,
    pub tick_size: f64,
    pub step_size: f64,
    pub tick_tiers: Vec<TickTier>,
}

fn parse_market_row(v: &Value, symbol: &str) -> Option<MarketRow> {
    let list = v.get("markets")?.as_array()?;
    let m = list.iter().find(|m| {
        m.get("marketDisplayName")
            .and_then(|s| s.as_str())
            .is_some_and(|s| s.eq_ignore_ascii_case(symbol))
    })?;
    let market_id = m.get("marketId").and_then(|n| n.as_u64()).unwrap_or(0);
    let tick_size = f64_from(&m["tickSize"]);
    let step_size = f64_from(&m["stepSize"]);
    if market_id == 0 || tick_size <= 0.0 || step_size <= 0.0 {
        return None;
    }
    Some(MarketRow {
        market_id,
        tick_size,
        step_size,
        tick_tiers: parse_tick_tiers(m),
    })
}

fn order_type_of(v: &Value) -> String {
    let raw_type = v["type"].as_str().unwrap_or("");
    let trigger_px = f64_from(&v["triggerPrice"]);
    let has_trigger = trigger_px > 0.0
        || v["triggerType"].as_str().is_some_and(|s| !s.is_empty())
        || matches!(
            raw_type,
            "STOP" | "STOP_MARKET" | "TAKE_PROFIT" | "TAKE_PROFIT_MARKET" | "TPSL" | "TRIGGER"
        );
    if has_trigger {
        return "trigger".to_string();
    }
    match (raw_type, v["timeInForce"].as_str().unwrap_or("")) {
        ("LIMIT", "IOC") | ("LIMIT", "FOK") => "ioc".to_string(),
        ("LIMIT", "ALO") => "post_only".to_string(),
        ("MARKET", _) => "market".to_string(),
        _ => "limit".to_string(),
    }
}

fn parse_arcus_tpsl(v: &Value) -> Option<String> {
    let tt = v["triggerType"]
        .as_str()
        .or_else(|| v["tpsl"].as_str())
        .or_else(|| v["type"].as_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    if tt == "tp" || tt.contains("take_profit") || tt.contains("takeprofit") {
        Some("tp".to_string())
    } else if tt == "sl" || tt.contains("stop") {
        Some("sl".to_string())
    } else {
        None
    }
}

enum CancelId {
    Client,
    Order,
}

fn is_arcus_order_id(order_id: &str) -> bool {
    let s = order_id.trim();
    if s.is_empty() || s.starts_with("0x") || s.starts_with("0X") || s.len() > 64 {
        return false;
    }
    s.chars().all(|c| c.is_ascii_digit())
        || (s.len() >= 8 && s.chars().all(|c| c.is_ascii_hexdigit()))
}

fn is_uuid(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 36
        && b[8] == b'-'
        && b[13] == b'-'
        && b[18] == b'-'
        && b[23] == b'-'
        && b.iter()
            .enumerate()
            .all(|(i, c)| matches!(i, 8 | 13 | 18 | 23) || c.is_ascii_hexdigit())
}

fn cancel_id(order_id: &str) -> Result<CancelId, VenueError> {
    let s = order_id.trim();
    if s.starts_with("0x") || s.starts_with("0X") || is_uuid(s) {
        Ok(CancelId::Client)
    } else if is_arcus_order_id(s) {
        Ok(CancelId::Order)
    } else {
        Err(VenueError::invalid_params(format!("无法识别的订单号：{order_id}")))
    }
}

impl ArcusAdapter {
    pub(crate) async fn market_row(&self, symbol: &str) -> VenueResult<Arc<MarketRow>> {
        if let Some((row, fetched_at)) = self
            .markets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(symbol)
            && fetched_at.elapsed() < MARKET_CACHE_TTL
        {
            return Ok(row.clone());
        }
        let url = format!("{ARCUS_REST_URL}/v1/markets?market={symbol}");
        let resp = crate::transport::send_read(|| self.http.get(&url))
            .await
            .map_err(VenueError::transport)?;
        if !resp.status().is_success() {
            return Err(VenueError::transport(format!(
                "Arcus /v1/markets 返回 HTTP {}",
                resp.status()
            )));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| VenueError::transport(format!("Arcus 市场解析失败：{e}")))?;
        let row = parse_market_row(&v, symbol).ok_or_else(|| {
            VenueError::invalid_params(format!("无法下单：标的 {symbol} 未在 Arcus 上线"))
        })?;
        let row = Arc::new(row);
        self.markets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(symbol.to_string(), (row.clone(), Instant::now()));
        Ok(row)
    }

    #[allow(clippy::too_many_arguments)]
    fn place_canonical(
        address: &str,
        market_id: u64,
        side: i64,
        tif: i64,
        p: i64,
        q: i64,
        reduce_only: bool,
        cloid: &str,
        ts_ns: i64,
        good_til_us: i64,
    ) -> String {
        let mut pairs: Vec<(&str, Value)> = vec![
            ("ad", json!(address.to_lowercase())),
            ("ai", json!(0)),
            ("ct", json!(ts_ns)),
            ("g", json!(good_til_us * 1000)),
            ("m", json!(market_id)),
            ("op", json!(1)),
            ("p", json!(p)),
            ("q", json!(q)),
            ("r", json!(if reduce_only { 1 } else { 0 })),
            ("s", json!(side)),
            ("t", json!(tif)),
            ("v", json!(1)),
        ];
        if cloid.starts_with("0x") || cloid.starts_with("0X") {
            pairs.push(("c", json!(cloid.to_ascii_lowercase())));
        }
        sign::canonical_json(&pairs)
    }

    #[allow(clippy::too_many_arguments)]
    fn batch_tpsl_canonical(
        address: &str,
        market_id: u64,
        side: i64,
        tif: i64,
        p: i64,
        tp: i64,
        q: i64,
        tpsl: &str,
        cloid: &str,
        ts_ns: i64,
        good_til_us: i64,
    ) -> String {
        let mut order_map = serde_json::Map::new();
        if cloid.starts_with("0x") || cloid.starts_with("0X") {
            order_map.insert("c".to_string(), json!(cloid.to_ascii_lowercase()));
        }
        order_map.insert("g".to_string(), json!(good_til_us * 1000));
        order_map.insert("m".to_string(), json!(market_id));
        order_map.insert("p".to_string(), json!(p));
        order_map.insert("q".to_string(), json!(q));
        order_map.insert("r".to_string(), json!(1));
        order_map.insert("s".to_string(), json!(side));
        order_map.insert("t".to_string(), json!(tif));
        order_map.insert("tp".to_string(), json!(tp));
        order_map.insert("tt".to_string(), json!(tpsl));
        sign::canonical_json(&[
            ("ad", json!(address.to_lowercase())),
            ("ai", json!(0)),
            ("ct", json!(ts_ns)),
            ("op", json!(4)),
            ("os", Value::Array(vec![Value::Object(order_map)])),
            ("v", json!(1)),
        ])
    }

    pub(crate) async fn place_order_arcus(&self, req: OrderRequest) -> VenueResult<Order> {
        self.check_cool()?;
        let (side, side_str) = match req.side.as_str() {
            "buy" => (0i64, "BUY"),
            "sell" => (1i64, "SELL"),
            _ => {
                return Err(VenueError::invalid_params(format!(
                    "不支持的下单方向：{}",
                    req.side
                )));
            }
        };
        if req.quantity <= 0.0 {
            return Err(VenueError::invalid_params("下单数量必须大于 0".to_string()));
        }
        if let Some(trigger_px) = req.trigger_px {
            if !trigger_px.is_finite() || trigger_px <= 0.0 {
                return Err(VenueError::invalid_params("触发价必须大于 0".to_string()));
            }
            let is_market = req.trigger_is_market.or(req.is_market).unwrap_or(true);
            let tpsl = match req.tpsl.as_deref() {
                Some("tp") => "tp",
                _ => "sl",
            };
            let exec_px = if is_market {
                trigger_px * if side == 0 { 1.05 } else { 0.95 }
            } else {
                req.price.filter(|p| *p > 0.0).unwrap_or(trigger_px)
            };
            let market = self.market_row(&req.symbol).await?;
            let trig_tick = tick_for_price(&market.tick_tiers, trigger_px)
                .ok_or_else(|| VenueError::invalid_params("无法下单：该标的无可用 tick 档位".to_string()))?;
            let exec_tick = tick_for_price(&market.tick_tiers, exec_px)
                .ok_or_else(|| VenueError::invalid_params("无法下单：该标的无可用 tick 档位".to_string()))?;
            let trigger_dec = if is_market {
                align_price_for_taker(to_decimal(trigger_px), to_decimal(trig_tick), side == 0)
            } else {
                align_price_for_side(to_decimal(trigger_px), to_decimal(trig_tick), side == 0)
            };
            let rounded_dec = if is_market {
                align_price_for_taker(to_decimal(exec_px), to_decimal(exec_tick), side == 0)
            } else {
                align_price_for_side(to_decimal(exec_px), to_decimal(exec_tick), side == 0)
            };
            let rounded = rounded_dec.to_f64().unwrap_or(0.0);
            if rounded <= 0.0 {
                return Err(VenueError::invalid_params("归整后价格不大于 0，无法下单".to_string()));
            }
            let p = to_ticks_decimal(rounded_dec, market.tick_size).map_err(VenueError::invalid_params)?;
            let tp = to_ticks_decimal(trigger_dec, market.tick_size).map_err(VenueError::invalid_params)?;
            let q = to_quantums(req.quantity, market.step_size).map_err(VenueError::invalid_params)?;
            let (tif, order_type, time_in_force) = if is_market {
                (2i64, "MARKET", "IOC")
            } else {
                (0i64, "LIMIT", "GTT")
            };
            let cloid = req.client_order_id.clone().unwrap_or_default();
            let (ts, v) = {
                let _write_guard = self.write_lock.lock().await;
                let ts = sign::now_ns();
                let good_til = sign::good_til_us();
                let msg = Self::batch_tpsl_canonical(
                    &self.address,
                    market.market_id,
                    side,
                    tif,
                    p,
                    tp,
                    q,
                    tpsl,
                    &cloid,
                    ts,
                    good_til,
                );
                let mut order_obj = json!({
                    "marketId": market.market_id,
                    "orderSide": side_str,
                    "orderType": order_type,
                    "quantity": format_decimal(to_decimal(req.quantity)),
                    "price": format_decimal(rounded_dec),
                    "triggerPrice": format_decimal(trigger_dec),
                    "tpsl": tpsl,
                    "timeInForce": time_in_force,
                    "goodTilTime": good_til.to_string(),
                    "reduceOnly": true,
                });
                if cloid.starts_with("0x") || cloid.starts_with("0X") {
                    order_obj["clientId"] = json!(cloid.to_ascii_lowercase());
                }
                let body = json!({
                    "address": self.address,
                    "accountIndex": 0,
                    "grouping": "positionTpsl",
                    "timestamp": ts,
                    "orders": [order_obj],
                });
                let body_str = serde_json::to_string(&body)
                    .map_err(|e| VenueError::transport(format!("触发单请求构造失败：{e}")))?;
                let v = self
                    .signed_post("/v1/batchPlaceOrders", &msg, &body_str, ts)
                    .await?;
                (ts, v)
            };
            let first = v
                .get("orders")
                .and_then(|o| o.as_array())
                .and_then(|a| a.first())
                .unwrap_or(&v);
            let mut info = self.parse_place_response(first, &req, rounded, ts);
            info.trigger_px = Some(trigger_px);
            info.tpsl = Some(tpsl.to_string());
            return Ok(Order::from(&info));
        }

        let (tif, order_type, time_in_force) = match req.order_type.as_str() {
            "limit" => (0i64, "LIMIT", "GTT"),
            "ioc" => (2i64, "LIMIT", "IOC"),
            "post_only" => (3i64, "LIMIT", "ALO"),
            "market" => (2i64, "MARKET", "IOC"),
            other => return Err(VenueError::invalid_params(format!("不支持的订单类型：{other}"))),
        };
        let price = req
            .price
            .filter(|p| *p > 0.0)
            .ok_or_else(|| VenueError::invalid_params("下单必须有大于 0 的价格".to_string()))?;
        let market = self.market_row(&req.symbol).await?;
        let tick = tick_for_price(&market.tick_tiers, price)
            .ok_or_else(|| VenueError::invalid_params("无法下单：该标的无可用 tick 档位".to_string()))?;
        let is_taker = matches!(req.order_type.as_str(), "ioc" | "market");
        let rounded_dec = if is_taker {
            align_price_for_taker(to_decimal(price), to_decimal(tick), side == 0)
        } else {
            align_price_for_side(to_decimal(price), to_decimal(tick), side == 0)
        };
        let rounded = rounded_dec.to_f64().unwrap_or(0.0);
        if rounded <= 0.0 {
            return Err(VenueError::invalid_params("归整后价格不大于 0，无法下单".to_string()));
        }
        let p = to_ticks_decimal(rounded_dec, market.tick_size).map_err(VenueError::invalid_params)?;
        let q = to_quantums(req.quantity, market.step_size).map_err(VenueError::invalid_params)?;
        let cloid = req.client_order_id.clone().unwrap_or_default();
        let (ts, v) = {
            let _write_guard = self.write_lock.lock().await;
            let ts = sign::now_ns();
            let good_til = sign::good_til_us();
            let msg = Self::place_canonical(
                &self.address,
                market.market_id,
                side,
                tif,
                p,
                q,
                req.reduce_only,
                &cloid,
                ts,
                good_til,
            );
            let mut body = json!({
                "address": self.address,
                "accountIndex": 0,
                "marketId": market.market_id,
                "orderSide": side_str,
                "orderType": order_type,
                "quantity": format_decimal(to_decimal(req.quantity)),
                "price": format_decimal(rounded_dec),
                "timeInForce": time_in_force,
                "goodTilTime": good_til.to_string(),
                "timestamp": ts,
                "reduceOnly": req.reduce_only,
            });
            if cloid.starts_with("0x") || cloid.starts_with("0X") {
                body["clientId"] = json!(cloid.to_ascii_lowercase());
            }
            let body_str = serde_json::to_string(&body)
                .map_err(|e| VenueError::transport(format!("下单请求构造失败：{e}")))?;
            let v = self
                .signed_post("/v1/placeOrder", &msg, &body_str, ts)
                .await?;
            (ts, v)
        };
        Ok(Order::from(&self.parse_place_response(&v, &req, rounded, ts)))
    }

    fn parse_place_response(
        &self,
        v: &Value,
        req: &OrderRequest,
        price: f64,
        ts_ns: i64,
    ) -> OrderInfo {
        let status_raw = v["status"].as_str().unwrap_or("");
        let filled = f64_from(&v["filledSize"]);
        let status = if status_raw.is_empty() {
            OrderStatus::Submitted
        } else {
            map_order_status(status_raw, filled)
        };
        let avg_px = {
            let a = f64_from(&v["averageFillPrice"]);
            if a > 0.0 { a } else { f64_from(&v["avgPrice"]) }
        };
        let order_id = id_str(&v["orderId"]);
        let cloid = req.client_order_id.clone().unwrap_or_default();
        self.remember_order_meta(&cloid, &order_id, &req.symbol);
        OrderInfo {
            order_id,
            client_order_id: cloid,
            exchange_id: self.id.clone(),
            account_id: self.account_id.clone(),
            symbol: req.symbol.clone(),
            side: req.side.clone(),
            order_type: req.order_type.clone(),
            status,
            price: Some(price),
            quantity: req.quantity,
            filled_quantity: filled,
            remaining_quantity: (req.quantity - filled).max(0.0),
            average_fill_price: if filled > 0.0 && avg_px > 0.0 {
                Some(avg_px)
            } else {
                None
            },
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: String::new(),
            created_at: ts_ns / 1_000_000,
            updated_at: ts_ns / 1_000_000,
        }
    }

    pub(crate) async fn cancel_order_arcus(&self, order_id: &str, symbol: &str) -> VenueResult<()> {
        self.check_cool()?;
        if symbol.is_empty() {
            return Err(VenueError::invalid_params("撤单缺少标的".to_string()));
        }
        let (signed_key, kind, target_id) = if !order_id.starts_with("0x")
            && !order_id.starts_with("0X")
            && !is_arcus_order_id(order_id)
        {
            if let Some(oid) = self.oid_for_cloid(order_id)
                && is_arcus_order_id(&oid)
            {
                ("id", "orderId", oid)
            } else {
                match cancel_id(order_id)? {
                    CancelId::Client => ("c", "clientId", order_id.trim().to_string()),
                    CancelId::Order => ("id", "orderId", order_id.trim().to_string()),
                }
            }
        } else {
            match cancel_id(order_id)? {
                CancelId::Client => ("c", "clientId", order_id.trim().to_string()),
                CancelId::Order => ("id", "orderId", order_id.trim().to_string()),
            }
        };
        let market = self.market_row(symbol).await?;
        {
            let _write_guard = self.write_lock.lock().await;
            let ts = sign::now_ns();
            let msg = sign::canonical_json(&[
                ("ad", json!(self.address.to_lowercase())),
                ("ai", json!(0)),
                (signed_key, json!(target_id)),
                ("ct", json!(ts)),
                ("m", json!(market.market_id)),
                ("op", json!(2)),
                ("v", json!(1)),
            ]);
            let mut body = json!({
                "address": self.address,
                "accountIndex": 0,
                "marketId": market.market_id,
                "kind": kind,
                "timestamp": ts,
            });
            body[kind] = json!(target_id);
            let body_str = serde_json::to_string(&body)
                .map_err(|e| VenueError::transport(format!("撤单请求构造失败：{e}")))?;
            self.signed_post("/v1/cancelOrder", &msg, &body_str, ts)
                .await?;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        Ok(())
    }

    pub(crate) async fn set_leverage_arcus(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.check_cool()?;
        if symbol.is_empty() {
            return Err(VenueError::invalid_params("设置杠杆缺少标的".to_string()));
        }
        if leverage == 0 {
            return Err(VenueError::invalid_params("杠杆倍数必须大于 0".to_string()));
        }
        let market = self.market_row(symbol).await?;
        let body_json = sign::canonical_json(&[
            ("accountIndex", json!(0)),
            ("address", json!(self.address.to_lowercase())),
            ("isolated", json!(false)),
            ("leverage", json!(leverage)),
            ("marketId", json!(market.market_id)),
        ]);
        {
            let _write_guard = self.write_lock.lock().await;
            let ts = sign::now_ns();
            self.signed_legacy_post("/v1/setLeverage", "setLeverage", &body_json, ts)
                .await?;
        }
        Ok(())
    }

    pub(crate) fn parse_order_object(&self, v: &Value) -> OrderInfo {
        let v = v.get("order").unwrap_or(v);
        let filled = f64_from(&v["filledSize"]);
        let qty = f64_from(&v["originalSize"]);
        let price = f64_from(&v["price"]);
        let avg_px = {
            let a = f64_from(&v["averageFillPrice"]);
            if a > 0.0 { a } else { f64_from(&v["avgPrice"]) }
        };
        let trigger_px = {
            let tp = f64_from(&v["triggerPrice"]);
            if tp > 0.0 { Some(tp) } else { None }
        };
        let order_id = id_str(&v["orderId"]);
        let client_order_id = v["clientId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| self.cloid_for_oid(&order_id))
            .unwrap_or_default();
        let symbol = v["marketDisplayName"].as_str().unwrap_or("").to_string();
        self.remember_order_meta(&client_order_id, &order_id, &symbol);
        OrderInfo {
            order_id,
            client_order_id,
            exchange_id: self.id.clone(),
            account_id: self.account_id.clone(),
            symbol,
            side: v["side"].as_str().unwrap_or("").to_ascii_lowercase(),
            order_type: order_type_of(v),
            status: map_order_status(v["status"].as_str().unwrap_or(""), filled),
            price: if price > 0.0 { Some(price) } else { None },
            quantity: qty,
            filled_quantity: filled,
            remaining_quantity: f64_from(&v["remainingSize"]).max(0.0),
            average_fill_price: if filled > 0.0 && avg_px > 0.0 {
                Some(avg_px)
            } else {
                None
            },
            trigger_px,
            tpsl: parse_arcus_tpsl(v),
            error: None,
            origin: String::new(),
            created_at: to_ms(v["createdAt"].as_i64().unwrap_or(0)),
            updated_at: to_ms(v["updatedAt"].as_i64().unwrap_or(0)),
        }
    }

    pub(crate) async fn open_orders_arcus(&self) -> VenueResult<Vec<Order>> {
        self.check_cool()?;
        let v = self
            .unsigned_get(&format!(
                "/v1/openOrders?address={}&accountIndex=0",
                self.address
            ))
            .await?;
        let arr = v["orders"].as_array().cloned().unwrap_or_default();
        Ok(arr
            .iter()
            .map(|o| Order::from(&self.parse_order_object(o)))
            .collect())
    }

    pub(crate) async fn query_order_by_id_arcus(&self, oid: &str) -> VenueResult<OrderInfo> {
        self.check_cool()?;
        let oid = oid.trim();
        if oid.is_empty() {
            return Err(VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID.to_string()));
        }
        let v = self
            .unsigned_get(&format!(
                "/v1/order/{oid}?address={}&accountIndex=0",
                self.address
            ))
            .await?;
        let mut parsed = self.parse_order_object(&v);
        if parsed.filled_quantity > 0.0
            && parsed.average_fill_price.is_none()
            && !parsed.order_id.trim().is_empty()
            && let Ok(Some(px)) = self
                .fetch_fill_vwap_for_order(&parsed.order_id, &parsed.symbol)
                .await
        {
            parsed.average_fill_price = Some(px);
        }
        Ok(parsed)
    }

    async fn fetch_fill_vwap_for_order(
        &self,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<Option<f64>> {
        let mut url = format!(
            "/v1/fills?address={}&accountIndex=0&limit=100",
            self.address
        );
        if !symbol.is_empty() {
            url.push_str(&format!("&market={symbol}"));
        }
        let v = self.unsigned_get(&url).await?;
        let arr = v["fills"].as_array().cloned().unwrap_or_default();
        let mut notional = 0.0;
        let mut qty = 0.0;
        for f in &arr {
            if !id_str(&f["orderId"]).eq_ignore_ascii_case(order_id) {
                continue;
            }
            let px = f64_from(&f["price"]);
            let sz = f64_from(&f["size"]);
            if px > 0.0 && sz > 0.0 {
                notional += px * sz;
                qty += sz;
            }
        }
        Ok(if qty > 0.0 { Some(notional / qty) } else { None })
    }

    pub(crate) async fn query_order_by_cloid_arcus(&self, cloid: &str) -> VenueResult<OrderInfo> {
        let oid = self
            .oid_for_cloid(cloid)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                if is_arcus_order_id(cloid) {
                    Some(cloid.to_string())
                } else {
                    None
                }
            })
            .ok_or_else(|| VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID.to_string()))?;
        let mut parsed = self.query_order_by_id_arcus(&oid).await?;
        if parsed.client_order_id.is_empty() {
            parsed.client_order_id = cloid.to_string();
        }
        Ok(parsed)
    }

    pub(crate) async fn query_order_by_oid_arcus(&self, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_id_arcus(&oid.to_string()).await
    }

    pub(crate) async fn query_fills_arcus(&self, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        let oid = self
            .oid_for_cloid(cloid)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                if is_arcus_order_id(cloid) {
                    Some(cloid.to_string())
                } else {
                    None
                }
            })
            .ok_or_else(|| VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID.to_string()))?;
        let mut url = format!(
            "/v1/fills?address={}&accountIndex=0&limit=100",
            self.address
        );
        if let Some(sym) = self.symbol_for_cloid(cloid) {
            url.push_str(&format!("&market={sym}"));
        }
        let v = self.unsigned_get(&url).await?;
        let arr = v["fills"].as_array().cloned().unwrap_or_default();
        Ok(arr
            .iter()
            .filter(|f| id_str(&f["orderId"]).eq_ignore_ascii_case(&oid))
            .map(|f| TradeInfo {
                trade_id: id_str(&f["tradeId"]),
                exchange_id: self.id.clone(),
                order_id: id_str(&f["orderId"]),
                client_order_id: cloid.to_string(),
                account_id: self.account_id.clone(),
                symbol: f["marketDisplayName"].as_str().unwrap_or("").to_string(),
                side: f["side"].as_str().unwrap_or("").to_ascii_lowercase(),
                price: f64_from(&f["price"]),
                quantity: f64_from(&f["size"]),
                fee: Some(f64_from(&f["fee"]).abs()),
                fee_currency: Some("USDG".to_string()),
                timestamp: to_ms(f["createdAt"].as_i64().unwrap_or(0)),
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tick_tiers_and_cancel_id_parsing() {
        let v = serde_json::json!({"tickTiers": [
            {"upToPrice": "500000", "tick": "0.1"},
            {"upToPrice": "1000000", "tick": "0.2"},
            {"tick": "5"}
        ]});
        let tiers = parse_tick_tiers(&v);
        assert_eq!(tick_for_price(&tiers, 100_000.0), Some(0.1));
        assert_eq!(tick_for_price(&tiers, 500_000.1), Some(0.2));
        assert_eq!(tick_for_price(&tiers, 12_000_000.0), Some(5.0));

        assert!(matches!(cancel_id("0xabcdef123456"), Ok(CancelId::Client)));
        assert!(matches!(cancel_id("e394ef1516284e61"), Ok(CancelId::Order)));
        assert!(matches!(
            cancel_id("732e6442-abaf-458b-b48e-3e7fcfcab00b"),
            Ok(CancelId::Client)
        ));
        assert!(cancel_id("not-valid!").is_err());
    }

    #[test]
    fn map_order_error_classifies_arcus_reasons() {
        let bound = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"REJECTED","rejectionReason":"FILL_WILL_EXCEED_TRADING_BOUND"}"#,
        );
        assert_eq!(bound.reject_reason(), Some(RejectReason::SymbolRestricted));

        let nf = map_order_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"rejectionReason":"ORDER_NOT_FOUND"}"#,
        );
        assert_eq!(nf.reject_reason(), Some(RejectReason::OrderNotFound));

        let rl = map_order_error(reqwest::StatusCode::TOO_MANY_REQUESTS, r#"{"error":"limit"}"#);
        assert!(matches!(rl, VenueError::RateLimited { .. }));
        assert_eq!(rl.reject_reason(), Some(RejectReason::RateLimited));

        let margin = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"REJECTED","rejectionReason":"INSUFFICIENT_MARGIN"}"#,
        );
        assert_eq!(margin.reject_reason(), Some(RejectReason::InsufficientMargin));

        let po = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"REJECTED","rejectionReason":"POST_ONLY"}"#,
        );
        assert_eq!(po.reject_reason(), Some(RejectReason::PostOnlyCrossed));

        let ro = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"REJECTED","rejectionReason":"REDUCE_ONLY"}"#,
        );
        assert_eq!(ro.reject_reason(), Some(RejectReason::ReduceOnlyRejected));

        let min_n = map_order_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"error":"order below min_notional"}"#,
        );
        assert_eq!(min_n.reject_reason(), Some(RejectReason::MinNotional));

        let unk = map_order_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"error":"something completely novel"}"#,
        );
        assert_eq!(unk.reject_reason(), Some(RejectReason::Unknown));
    }

    #[test]
    fn http_200_rejected_margin_canceled_202_submitted_and_batch_tpsl_op4() {
        let rej = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"REJECTED","rejectionReason":"INSUFFICIENT_MARGIN"}"#,
        );
        assert!(matches!(rej, VenueError::Rejected { .. }));
        assert_eq!(rej.reject_reason(), Some(RejectReason::InsufficientMargin));

        let mc = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"MARGIN_CANCELED","rejectionReason":"INSUFFICIENT_MARGIN"}"#,
        );
        assert!(matches!(mc, VenueError::Rejected { .. }));
        assert_eq!(mc.reject_reason(), Some(RejectReason::InsufficientMargin));

        let signer = Arc::new(sign::ArcusSigner::from_seed(&[7u8; 32]).expect("signer"));
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let adapter = ArcusAdapter::new(
            "arcus",
            "0x000000000000000000000000000000000000dead".into(),
            "acc-a".into(),
            signer,
            tx,
        );
        let req = OrderRequest {
            account_id: "acc-a".into(),
            exchange_id: "arcus".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            quantity: 0.1,
            price: Some(90_000.0),
            reduce_only: false,
            client_order_id: Some("0x112233".into()),
            trigger_px: None,
            tpsl: None,
            trigger_is_market: None,
            is_market: None,
        };
        // HTTP 202 async ack carries orderId without terminal status -> Submitted.
        let v202 = serde_json::json!({"orderId": "e394ef1516284e61"});
        let info = adapter.parse_place_response(&v202, &req, 90_000.0, 1_700_000_000_000_000_000);
        assert_eq!(info.status, OrderStatus::Submitted);
        assert_eq!(info.order_id, "e394ef1516284e61");

        // batch_tpsl_canonical op=4 signing payload verification.
        let payload = ArcusAdapter::batch_tpsl_canonical(
            "0xAbCd",
            7,
            1,
            2,
            850_000,
            860_000,
            100,
            "sl",
            "0xABCDEF",
            1_700_000_000_000_000_000,
            1_700_000_060_000_000,
        );
        let parsed: Value = serde_json::from_str(&payload).expect("canonical json");
        assert_eq!(parsed["op"], 4);
        assert_eq!(parsed["ad"], "0xabcd");
        let ord = &parsed["os"][0];
        assert_eq!(ord["m"], 7);
        assert_eq!(ord["r"], 1);
        assert_eq!(ord["tp"], 860_000);
        assert_eq!(ord["tt"], "sl");
        assert_eq!(ord["c"], "0xabcdef");
    }
}
