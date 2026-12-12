//! Lighter / RH Lighter order placement, cancellation, leverage update,
//! order queries, fill queries, and status/error mapping.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use deun_core::{Order, OrderInfo, OrderRequest, OrderStatus, RejectReason, TradeInfo, UNKNOWN_OID, VenueError, VenueResult};
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;

use super::LighterAdapter;
use super::sign;
use crate::common::{f64_from, id_str, now_ms, to_ms};

pub const ORDER_TYPE_LIMIT: u8 = 0;
pub const ORDER_TYPE_MARKET: u8 = 1;
pub const ORDER_TYPE_STOP_LOSS: u8 = 2;
pub const ORDER_TYPE_STOP_LOSS_LIMIT: u8 = 3;
pub const ORDER_TYPE_TAKE_PROFIT: u8 = 4;
pub const ORDER_TYPE_TAKE_PROFIT_LIMIT: u8 = 5;

pub const TIF_IOC: u8 = 0;
pub const TIF_GTT: u8 = 1;
pub const TIF_POST_ONLY: u8 = 2;

pub const ORDER_EXPIRY_IOC: i64 = 0;
pub const ORDER_EXPIRY_GTT: i64 = -1;
pub const COOL_DOWN_SECS: u64 = 120;

/// Resolve Lighter trigger order parameters: `(order_type, tif, expiry, exec_price)`.
pub(crate) fn resolve_lighter_trigger(
    tpsl: Option<&str>,
    req_order_type: &str,
    trigger_px: f64,
    limit_px: Option<f64>,
    is_ask: bool,
    trigger_is_market: bool,
    price_decimals: u32,
) -> Result<(u8, u8, i64, f64), VenueError> {
    if !trigger_px.is_finite() || trigger_px <= 0.0 {
        return Err(VenueError::invalid_params("触发价必须大于 0".to_string()));
    }
    let is_tp = matches!((tpsl, req_order_type), (Some("tp"), _) | (_, "tp"));
    let (otype, tif, raw_px) = if trigger_is_market {
        let prot = trigger_px * if is_ask { 0.95 } else { 1.05 };
        (
            if is_tp {
                ORDER_TYPE_TAKE_PROFIT
            } else {
                ORDER_TYPE_STOP_LOSS
            },
            TIF_IOC,
            prot,
        )
    } else {
        (
            if is_tp {
                ORDER_TYPE_TAKE_PROFIT_LIMIT
            } else {
                ORDER_TYPE_STOP_LOSS_LIMIT
            },
            TIF_GTT,
            limit_px.filter(|p| *p > 0.0).unwrap_or(trigger_px),
        )
    };
    let d = deun_core::precision::to_decimal(raw_px).round_dp(price_decimals);
    let exec_px = d.to_f64().unwrap_or(raw_px);
    Ok((otype, tif, ORDER_EXPIRY_GTT, exec_px))
}

type NonceCache = HashMap<(u32, u64, u8), i64>;
static LAST_NONCES: OnceLock<Mutex<NonceCache>> = OnceLock::new();

fn last_nonces() -> &'static Mutex<NonceCache> {
    LAST_NONCES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn next_monotonic_nonce(fetched: i64, last: Option<i64>) -> i64 {
    match last {
        Some(prev) => fetched.max(prev + 1),
        None => fetched,
    }
}

/// Classify a Lighter / RH Lighter error code and message into a strongly-typed [`RejectReason`].
///
/// Official codes take priority; conservative English phrase fallbacks follow.
/// Unverified codes (such as `23000`) fall into [`RejectReason::Unknown`].
pub fn classify_lighter_error(code: Option<i64>, msg: &str) -> RejectReason {
    let low = msg.trim().to_ascii_lowercase();
    if code == Some(429) || low.contains("too many requests") || low.contains("rate limit") {
        return RejectReason::RateLimited;
    }
    if code == Some(21706)
        || low.contains("min_base_amount")
        || low.contains("min_quote_amount")
        || low.contains("min notional")
        || low.contains("minimum notional")
        || low.contains("invalid order base or quote amount")
    {
        return RejectReason::MinNotional;
    }
    if matches!(code, Some(21638 | 21753 | 21733 | 21734 | 21735))
        || low.contains("order book is frozen")
        || low.contains("too far from the index price")
        || low.contains("price protection")
        || low.contains("open interest")
    {
        return RejectReason::SymbolRestricted;
    }
    if code == Some(21104) || low.contains("invalid nonce") {
        return RejectReason::InvalidParams;
    }
    if low.contains("insufficient margin")
        || low.contains("not enough margin")
        || low.contains("insufficient balance")
    {
        return RejectReason::InsufficientMargin;
    }
    if low.contains("post only") || low.contains("post_only") {
        return RejectReason::PostOnlyCrossed;
    }
    if low.contains("reduce only") || low.contains("reduce_only") {
        return RejectReason::ReduceOnlyRejected;
    }
    if low == UNKNOWN_OID.to_ascii_lowercase() || low.contains("order not found") {
        return RejectReason::OrderNotFound;
    }
    RejectReason::Unknown
}

pub(crate) fn lighter_rejection(code: Option<i64>, msg: String) -> VenueError {
    let reason = classify_lighter_error(code, &msg);
    if reason == RejectReason::RateLimited {
        VenueError::RateLimited {
            code: code.or(Some(429)),
            msg,
        }
    } else {
        VenueError::rejected_with(code, reason, msg)
    }
}

pub(crate) fn is_invalid_nonce_err(err: &VenueError) -> bool {
    matches!(
        err,
        VenueError::Rejected { code, msg, .. }
            if *code == Some(21104) || msg.to_ascii_lowercase().contains("invalid nonce")
    )
}

#[derive(Debug, Clone)]
pub(crate) struct LighterTxStatus {
    pub status: i64,
    pub reason: Option<String>,
}

#[derive(Debug, Clone)]
pub(crate) struct MarketPrecision {
    pub market_id: u64,
    pub size_decimals: u32,
    pub price_decimals: u32,
}

fn parse_precision(v: &Value, symbol: &str) -> Option<MarketPrecision> {
    let rows = v.get("order_book_details")?.as_array()?;
    let r = rows.iter().find(|r| {
        if r.get("symbol").and_then(|s| s.as_str()) != Some(symbol) {
            return false;
        }
        if let Some(t) = r.get("market_type").and_then(|s| s.as_str())
            && t != "perp"
        {
            return false;
        }
        if let Some(s) = r.get("status").and_then(|s| s.as_str())
            && s != "active"
        {
            return false;
        }
        true
    })?;
    let market_id = r.get("market_id").and_then(|n| n.as_u64())?;
    Some(MarketPrecision {
        market_id,
        size_decimals: r.get("size_decimals").and_then(|n| n.as_u64()).unwrap_or(0) as u32,
        price_decimals: r
            .get("price_decimals")
            .and_then(|n| n.as_u64())
            .unwrap_or(0) as u32,
    })
}

pub fn map_order_status(status: &str, filled: f64) -> OrderStatus {
    match status {
        "in-progress" => OrderStatus::Submitted,
        "pending" => OrderStatus::Open,
        "open" => {
            if filled > 0.0 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Open
            }
        }
        "filled" => OrderStatus::Filled,
        "canceled-expired" => OrderStatus::Expired,
        s if s.starts_with("canceled") => OrderStatus::Canceled,
        _ => OrderStatus::Unresolved,
    }
}

fn order_type_of(v: &Value) -> String {
    match (
        v["type"].as_str().unwrap_or(""),
        v["time_in_force"].as_str().unwrap_or(""),
    ) {
        ("market", _) => "market".to_string(),
        ("limit", "immediate-or-cancel") => "ioc".to_string(),
        ("limit", "post-only") => "post_only".to_string(),
        ("stop-loss" | "stop-loss-limit" | "take-profit" | "take-profit-limit", _) => {
            "trigger".to_string()
        }
        _ => "limit".to_string(),
    }
}

fn tpsl_of(v: &Value) -> Option<String> {
    match v["type"].as_str().unwrap_or("") {
        "stop-loss" | "stop-loss-limit" => Some("sl".to_string()),
        "take-profit" | "take-profit-limit" => Some("tp".to_string()),
        _ => None,
    }
}

pub fn map_order_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    let v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let msg = v["message"]
        .as_str()
        .or_else(|| v["error"].as_str())
        .unwrap_or("")
        .to_string();
    let code = v.get("code").and_then(|c| c.as_i64());
    match status.as_u16() {
        429 => VenueError::RateLimited {
            code,
            msg: if msg.is_empty() {
                "请求过于频繁".to_string()
            } else {
                msg
            },
        },
        _ if status.is_client_error() => {
            let detail = if msg.is_empty() {
                body.chars().take(200).collect()
            } else {
                msg
            };
            lighter_rejection(code, detail)
        }
        _ => VenueError::transport(format!("Lighter 接口返回 HTTP {status}")),
    }
}

impl LighterAdapter {
    pub(crate) async fn market_precision(&self, symbol: &str) -> VenueResult<Arc<MarketPrecision>> {
        if let Some(row) = self
            .precision
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(symbol)
        {
            return Ok(row.clone());
        }
        let v = self.get_json_read("/api/v1/orderBookDetails").await?;
        let row = parse_precision(&v, symbol).ok_or_else(|| {
            VenueError::invalid_params(format!("无法下单：标的 {symbol} 未在 Lighter 上线"))
        })?;
        let row = Arc::new(row);
        self.precision
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(symbol.to_string(), row.clone());
        Ok(row)
    }

    async fn next_nonce(&self) -> VenueResult<i64> {
        let v = self
            .get_json_read(&format!(
                "/api/v1/nextNonce?account_index={}&api_key_index={}",
                self.account_index, self.api_key_index
            ))
            .await?;
        v.get("nonce")
            .and_then(|n| n.as_i64())
            .ok_or_else(|| VenueError::transport("Lighter nextNonce 响应缺少 nonce".to_string()))
    }

    fn nonce_key(&self) -> (u32, u64, u8) {
        (
            self.network.chain_id(),
            self.account_index,
            self.api_key_index,
        )
    }

    async fn allocate_nonce(&self) -> VenueResult<i64> {
        let fetched = self.next_nonce().await?;
        let last = last_nonces()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&self.nonce_key())
            .copied();
        Ok(next_monotonic_nonce(fetched, last))
    }

    fn record_nonce(&self, nonce: i64) {
        last_nonces()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(self.nonce_key(), nonce);
    }

    fn reset_nonce(&self) {
        last_nonces()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.nonce_key());
    }

    pub(crate) fn parse_order_object(&self, v: &Value, cloid: &str) -> OrderInfo {
        let filled = f64_from(&v["filled_base_amount"]);
        let qty = f64_from(&v["initial_base_amount"]);
        let price = f64_from(&v["price"]);
        let filled_quote = f64_from(&v["filled_quote_amount"]);
        let symbol = v["market_symbol"]
            .as_str()
            .map(|s| s.to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                v.get("market_index")
                    .or_else(|| v.get("market_id"))
                    .and_then(|m| m.as_u64())
                    .map(|id| self.symbol_for(id))
            })
            .unwrap_or_default();
        let is_ask = v["is_ask"].as_bool().unwrap_or_else(|| {
            v["side"]
                .as_str()
                .is_some_and(|s| s.eq_ignore_ascii_case("sell"))
        });
        let trigger_px = {
            let t = f64_from(&v["trigger_price"]);
            if t > 0.0 { Some(t) } else { None }
        };
        let order_id = v
            .get("order_index")
            .and_then(|n| n.as_u64())
            .map(|n| n.to_string())
            .unwrap_or_else(|| id_str(&v["order_id"]));
        let client_order_id = if cloid.is_empty() {
            self.cloid_for_oid(&order_id).unwrap_or_else(|| {
                v["client_order_id"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| {
                        v.get("client_order_index")
                            .and_then(|n| n.as_u64())
                            .map(|n| n.to_string())
                            .unwrap_or_default()
                    })
            })
        } else {
            cloid.to_string()
        };
        if !order_id.is_empty() && !client_order_id.is_empty() {
            self.remember_oid(&client_order_id, &order_id);
        }
        OrderInfo {
            order_id,
            client_order_id,
            exchange_id: self.id.clone(),
            account_id: self.account_id.clone(),
            symbol,
            side: if is_ask { "sell" } else { "buy" }.to_string(),
            order_type: order_type_of(v),
            status: map_order_status(v["status"].as_str().unwrap_or(""), filled),
            price: if price > 0.0 { Some(price) } else { None },
            quantity: qty,
            filled_quantity: filled,
            remaining_quantity: f64_from(&v["remaining_base_amount"]).max(0.0),
            average_fill_price: if filled > 0.0 && filled_quote > 0.0 {
                Some(filled_quote / filled)
            } else {
                None
            },
            trigger_px,
            tpsl: tpsl_of(v),
            error: None,
            origin: String::new(),
            created_at: to_ms(
                v["created_at"]
                    .as_i64()
                    .unwrap_or_else(|| v["timestamp"].as_i64().unwrap_or(0)),
            ),
            updated_at: to_ms(
                v["updated_at"]
                    .as_i64()
                    .unwrap_or_else(|| v["timestamp"].as_i64().unwrap_or(0)),
            ),
        }
    }

    fn orders_of(v: &Value) -> Vec<Value> {
        v.get("orders")
            .and_then(|o| o.as_array())
            .cloned()
            .unwrap_or_default()
    }

    async fn account_orders_by_client_index(&self, client_order_index: i64) -> VenueResult<Value> {
        self.authed_get(&format!(
            "/api/v1/accountOrders?client_order_indexes={client_order_index}&account_index={}",
            self.account_index
        ))
        .await
    }

    async fn resolve_order_index(&self, client_order_index: i64) -> Option<u64> {
        for _ in 0..3 {
            if let Ok(v) = self
                .account_orders_by_client_index(client_order_index)
                .await
                && let Some(idx) = Self::orders_of(&v)
                    .first()
                    .and_then(|o| o.get("order_index"))
                    .and_then(|n| n.as_u64())
            {
                return Some(idx);
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        None
    }

    fn remember_tx_hash(&self, cloid: &str, tx_hash: &str) {
        if cloid.is_empty() || tx_hash.is_empty() {
            return;
        }
        let mut q = self.tx_hashes.lock().unwrap_or_else(|e| e.into_inner());
        q.push_back((cloid.to_string(), tx_hash.to_string()));
        while q.len() > 512 {
            q.pop_front();
        }
    }

    fn tx_hash_for(&self, cloid: &str) -> Option<String> {
        let q = self.tx_hashes.lock().unwrap_or_else(|e| e.into_inner());
        q.iter().rev().find(|(c, _)| c == cloid).map(|(_, h)| h.clone())
    }

    async fn fetch_tx_status(&self, tx_hash: &str) -> Option<LighterTxStatus> {
        let url = format!("/api/v1/tx?by=hash&value={tx_hash}");
        let v = self.get_json_read(&url).await.ok()?;
        let status = v
            .get("status")
            .and_then(|s| s.as_i64())
            .or_else(|| v.get("tx").and_then(|t| t.get("status")).and_then(|s| s.as_i64()))?;
        let reason = v
            .get("event_info")
            .or_else(|| v.get("message"))
            .or_else(|| v.get("error"))
            .and_then(|r| r.as_str())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        Some(LighterTxStatus { status, reason })
    }

    pub(crate) async fn place_order_lighter(&self, req: OrderRequest) -> VenueResult<Order> {
        self.check_cool()?;
        let is_ask = match req.side.as_str() {
            "buy" => false,
            "sell" => true,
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
        let cloid = req.client_order_id.clone().unwrap_or_default();
        if cloid.is_empty() {
            return Err(VenueError::invalid_params("下单缺少 client order id".to_string()));
        }
        let client_order_index = sign::cloid_to_client_order_index(&cloid).ok_or_else(|| {
            VenueError::invalid_params("client order id 无法转为 Lighter 订单号".to_string())
        })?;
        let precision = self.market_precision(&req.symbol).await?;
        let base_amount = sign::to_base_amount(req.quantity, precision.size_decimals)
            .map_err(VenueError::invalid_params)?;

        let (order_type, time_in_force, order_expiry, price, trigger_price_int, reduce_only) =
            if let Some(tp) = req.trigger_px {
                let trigger_is_market = req.trigger_is_market.or(req.is_market).unwrap_or(true);
                let (ot, tif, exp, exec_px) = resolve_lighter_trigger(
                    req.tpsl.as_deref(),
                    &req.order_type,
                    tp,
                    req.price,
                    is_ask,
                    trigger_is_market,
                    precision.price_decimals,
                )?;
                let tp_int = sign::to_price_int(tp, precision.price_decimals)
                    .map_err(VenueError::invalid_params)?;
                (ot, tif, exp, exec_px, tp_int, true)
            } else {
                let (ot, tif, exp) = match req.order_type.as_str() {
                    "limit" => (ORDER_TYPE_LIMIT, TIF_GTT, ORDER_EXPIRY_GTT),
                    "ioc" => (ORDER_TYPE_LIMIT, TIF_IOC, ORDER_EXPIRY_IOC),
                    "post_only" => (ORDER_TYPE_LIMIT, TIF_POST_ONLY, ORDER_EXPIRY_GTT),
                    "market" => (ORDER_TYPE_MARKET, TIF_IOC, ORDER_EXPIRY_IOC),
                    other => {
                        return Err(VenueError::invalid_params(format!("不支持的订单类型：{other}")));
                    }
                };
                let p = req
                    .price
                    .filter(|p| *p > 0.0)
                    .ok_or_else(|| VenueError::invalid_params("下单必须有大于 0 的价格".to_string()))?;
                (ot, tif, exp, p, 0, req.reduce_only)
            };
        let price_int =
            sign::to_price_int(price, precision.price_decimals).map_err(VenueError::invalid_params)?;

        let tx_hash = {
            let _write_guard = self.write_lock.lock().await;
            let nonce = self.allocate_nonce().await?;
            let signed = self
                .signer
                .sign_create_order_async(
                    precision.market_id as i64,
                    client_order_index,
                    base_amount,
                    price_int,
                    is_ask,
                    order_type,
                    time_in_force,
                    reduce_only,
                    trigger_price_int,
                    order_expiry,
                    nonce,
                )
                .await
                .map_err(VenueError::invalid_params)?;
            match self.post_send_tx(signed.tx_type, &signed.tx_info).await {
                Ok(h) => {
                    self.record_nonce(nonce);
                    h
                }
                Err(e) => {
                    if is_invalid_nonce_err(&e) {
                        self.reset_nonce();
                    } else if !e.pre_send() {
                        self.record_nonce(nonce);
                    }
                    return Err(e);
                }
            }
        };
        self.remember_tx_hash(&cloid, &tx_hash);

        let is_taker = matches!(req.order_type.as_str(), "ioc" | "market");
        if is_taker {
            let deadline = Instant::now() + Duration::from_millis(2_000);
            let mut interval = Duration::from_millis(200);
            let mut last_parsed: Option<OrderInfo> = None;
            while Instant::now() < deadline {
                tokio::time::sleep(interval).await;
                interval = (interval + Duration::from_millis(100)).min(Duration::from_millis(400));

                if let Ok(v) = self.account_orders_by_client_index(client_order_index).await
                    && let Some(row) = Self::orders_of(&v).into_iter().next()
                {
                    let parsed = self.parse_order_object(&row, &cloid);
                    if parsed.status.is_terminal() || parsed.filled_quantity > 0.0 {
                        return Ok(Order::from(&parsed));
                    }
                    last_parsed = Some(parsed);
                }

                if !tx_hash.is_empty()
                    && let Some(tx) = self.fetch_tx_status(&tx_hash).await
                {
                    if tx.status == 0 {
                        let reason = tx
                            .reason
                            .unwrap_or_else(|| "Lighter 排序器拒绝了该交易".to_string());
                        return Err(lighter_rejection(None, reason));
                    }
                    if tx.status == 2 {
                        for _ in 0..3 {
                            if let Ok(v) =
                                self.account_orders_by_client_index(client_order_index).await
                                && let Some(row) = Self::orders_of(&v).into_iter().next()
                            {
                                let parsed = self.parse_order_object(&row, &cloid);
                                if parsed.status.is_terminal() || parsed.filled_quantity > 0.0 {
                                    return Ok(Order::from(&parsed));
                                }
                                last_parsed = Some(parsed);
                            }
                            tokio::time::sleep(Duration::from_millis(150)).await;
                        }
                        break;
                    }
                }
            }
            let now = now_ms();
            let mut info = last_parsed.unwrap_or_else(|| OrderInfo {
                order_id: String::new(),
                client_order_id: cloid.clone(),
                exchange_id: self.id.clone(),
                account_id: self.account_id.clone(),
                symbol: req.symbol.clone(),
                side: req.side.clone(),
                order_type: req.order_type.clone(),
                status: OrderStatus::Unresolved,
                price: Some(price),
                quantity: req.quantity,
                filled_quantity: 0.0,
                remaining_quantity: req.quantity,
                average_fill_price: None,
                trigger_px: req.trigger_px,
                tpsl: req.tpsl,
                error: None,
                origin: String::new(),
                created_at: now,
                updated_at: now,
            });
            if !info.status.is_terminal() {
                info.status = OrderStatus::Unresolved;
            }
            return Ok(Order::from(&info));
        }

        if !tx_hash.is_empty() {
            tokio::time::sleep(Duration::from_millis(250)).await;
            if let Some(tx) = self.fetch_tx_status(&tx_hash).await
                && tx.status == 0
            {
                let reason = tx
                    .reason
                    .unwrap_or_else(|| "Lighter 排序器拒绝了该交易".to_string());
                return Err(lighter_rejection(None, reason));
            }
        }
        let order_id = self
            .resolve_order_index(client_order_index)
            .await
            .map(|n| n.to_string())
            .unwrap_or_default();
        if !order_id.is_empty() {
            self.remember_oid(&cloid, &order_id);
        }
        let now = now_ms();
        let info = OrderInfo {
            order_id,
            client_order_id: cloid,
            exchange_id: self.id.clone(),
            account_id: self.account_id.clone(),
            symbol: req.symbol.clone(),
            side: req.side.clone(),
            order_type: req.order_type.clone(),
            status: OrderStatus::Submitted,
            price: Some(price),
            quantity: req.quantity,
            filled_quantity: 0.0,
            remaining_quantity: req.quantity,
            average_fill_price: None,
            trigger_px: req.trigger_px,
            tpsl: req.tpsl,
            error: None,
            origin: String::new(),
            created_at: now,
            updated_at: now,
        };
        Ok(Order::from(&info))
    }

    pub(crate) async fn cancel_order_lighter(
        &self,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        self.check_cool()?;
        if symbol.is_empty() {
            return Err(VenueError::invalid_params("撤单缺少标的".to_string()));
        }
        let cancel_index: i64 = if order_id.starts_with("0x") {
            match sign::cloid_to_client_order_index(order_id) {
                Some(idx) => idx,
                None => self
                    .oid_for_cloid(order_id)
                    .and_then(|o| o.parse::<i64>().ok())
                    .ok_or_else(|| VenueError::invalid_params(format!("无法识别的订单号：{order_id}")))?,
            }
        } else if let Ok(idx) = order_id.parse::<i64>() {
            idx
        } else {
            return Err(VenueError::invalid_params(format!(
                "无法识别的订单号：{order_id}"
            )));
        };
        let precision = self.market_precision(symbol).await?;
        let cancel_tx_hash = {
            let _write_guard = self.write_lock.lock().await;
            let nonce = self.allocate_nonce().await?;
            let signed = self
                .signer
                .sign_cancel_order_async(precision.market_id as i64, cancel_index, nonce)
                .await
                .map_err(VenueError::invalid_params)?;
            match self.post_send_tx(signed.tx_type, &signed.tx_info).await {
                Ok(h) => {
                    self.record_nonce(nonce);
                    h
                }
                Err(e) => {
                    if is_invalid_nonce_err(&e) {
                        self.reset_nonce();
                    } else if !e.pre_send() {
                        self.record_nonce(nonce);
                    }
                    return Err(e);
                }
            }
        };
        if !cancel_tx_hash.is_empty() {
            let deadline = Instant::now() + Duration::from_millis(1_800);
            while Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(200)).await;
                if let Some(tx) = self.fetch_tx_status(&cancel_tx_hash).await {
                    if tx.status == 2 {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        break;
                    }
                    if tx.status == 0 {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn set_leverage_lighter(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.check_cool()?;
        if symbol.is_empty() {
            return Err(VenueError::invalid_params("设置杠杆缺少标的".to_string()));
        }
        if leverage == 0 {
            return Err(VenueError::invalid_params("杠杆倍数必须大于 0".to_string()));
        }
        let fraction = sign::leverage_to_imf(leverage as f64).map_err(VenueError::invalid_params)?;
        let precision = self.market_precision(symbol).await?;
        {
            let _write_guard = self.write_lock.lock().await;
            let nonce = self.allocate_nonce().await?;
            let signed = self
                .signer
                .sign_update_leverage_async(precision.market_id as i64, fraction, 0, nonce)
                .await
                .map_err(VenueError::invalid_params)?;
            match self.post_send_tx(signed.tx_type, &signed.tx_info).await {
                Ok(_) => self.record_nonce(nonce),
                Err(e) => {
                    if is_invalid_nonce_err(&e) {
                        self.reset_nonce();
                    } else if !e.pre_send() {
                        self.record_nonce(nonce);
                    }
                    return Err(e);
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn open_orders_lighter(&self) -> VenueResult<Vec<Order>> {
        self.check_cool()?;
        let v = self
            .authed_get(&format!(
                "/api/v1/accountActiveOrders?account_index={}",
                self.account_index
            ))
            .await?;
        Ok(Self::orders_of(&v)
            .iter()
            .map(|o| Order::from(&self.parse_order_object(o, "")))
            .collect())
    }

    pub(crate) async fn query_order_by_cloid_lighter(&self, cloid: &str) -> VenueResult<OrderInfo> {
        self.check_cool()?;
        let client_order_index = sign::cloid_to_client_order_index(cloid)
            .ok_or_else(|| VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID.to_string()))?;
        let v = self
            .account_orders_by_client_index(client_order_index)
            .await?;
        if let Some(row) = Self::orders_of(&v).into_iter().next() {
            return Ok(self.parse_order_object(&row, cloid));
        }
        if let Some(tx_hash) = self.tx_hash_for(cloid)
            && let Some(tx) = self.fetch_tx_status(&tx_hash).await
            && tx.status == 0
        {
            let now = now_ms();
            return Ok(OrderInfo {
                order_id: String::new(),
                client_order_id: cloid.to_string(),
                exchange_id: self.id.clone(),
                account_id: self.account_id.clone(),
                symbol: String::new(),
                side: String::new(),
                order_type: "limit".to_string(),
                status: OrderStatus::Rejected,
                price: None,
                quantity: 0.0,
                filled_quantity: 0.0,
                remaining_quantity: 0.0,
                average_fill_price: None,
                trigger_px: None,
                tpsl: None,
                error: Some(
                    tx.reason
                        .unwrap_or_else(|| "Lighter 排序器拒绝了该交易".to_string()),
                ),
                origin: String::new(),
                created_at: now,
                updated_at: now,
            });
        }
        Err(VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID.to_string()))
    }

    pub(crate) async fn query_order_by_oid_lighter(&self, oid: u64) -> VenueResult<OrderInfo> {
        self.check_cool()?;
        let cloid = self.cloid_for_oid(&oid.to_string()).unwrap_or_default();
        let active = self
            .authed_get(&format!(
                "/api/v1/accountActiveOrders?account_index={}",
                self.account_index
            ))
            .await?;
        for row in Self::orders_of(&active) {
            if row
                .get("order_index")
                .and_then(|n| n.as_u64())
                .is_some_and(|n| n == oid)
            {
                return Ok(self.parse_order_object(&row, &cloid));
            }
        }
        let inactive = self
            .authed_get(&format!(
                "/api/v1/accountInactiveOrders?account_index={}&limit=100",
                self.account_index
            ))
            .await?;
        for row in Self::orders_of(&inactive) {
            if row
                .get("order_index")
                .and_then(|n| n.as_u64())
                .is_some_and(|n| n == oid)
            {
                return Ok(self.parse_order_object(&row, &cloid));
            }
        }
        Err(VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID.to_string()))
    }

    pub(crate) async fn query_fills_lighter(&self, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        let oid: u64 = match self.oid_for_cloid(cloid).and_then(|s| s.parse::<u64>().ok()) {
            Some(o) => o,
            None => {
                let queried = self.query_order_by_cloid_lighter(cloid).await?;
                queried
                    .order_id
                    .parse::<u64>()
                    .map_err(|_| VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID.to_string()))?
            }
        };
        let v = self
            .get_json_read(&format!(
                "/api/v1/trades?account_index={}&order_index={}&sort_by=timestamp&limit=100",
                self.account_index, oid
            ))
            .await?;
        let oid_str = oid.to_string();
        let arr = v["trades"].as_array().cloned().unwrap_or_default();
        Ok(arr
            .iter()
            .filter(|f| id_str(&f["ask_id"]) == oid_str || id_str(&f["bid_id"]) == oid_str)
            .map(|f| {
                let side = if id_str(&f["ask_id"]) == oid_str {
                    "sell"
                } else {
                    "buy"
                };
                TradeInfo {
                    trade_id: id_str(&f["trade_id"]),
                    exchange_id: self.id.clone(),
                    order_id: oid_str.clone(),
                    client_order_id: cloid.to_string(),
                    account_id: self.account_id.clone(),
                    symbol: f["market_symbol"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                    side: side.to_string(),
                    price: f64_from(&f["price"]),
                    quantity: f64_from(&f["size"]),
                    fee: None,
                    fee_currency: Some(self.network.currency().to_string()),
                    timestamp: f["timestamp"].as_i64().map(to_ms).unwrap_or_else(now_ms),
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_lighter_trigger_handles_market_and_limit() {
        let (ot, tif, exp, px) =
            resolve_lighter_trigger(Some("sl"), "trigger", 60_000.0, None, true, true, 1).unwrap();
        assert_eq!((ot, tif, exp), (ORDER_TYPE_STOP_LOSS, TIF_IOC, ORDER_EXPIRY_GTT));
        assert!((px - 57_000.0).abs() < 1e-6);

        let (ot, tif, exp, px) = resolve_lighter_trigger(
            Some("tp"),
            "trigger",
            65_000.0,
            Some(64_950.5),
            true,
            false,
            1,
        )
        .unwrap();
        assert_eq!(
            (ot, tif, exp),
            (ORDER_TYPE_TAKE_PROFIT_LIMIT, TIF_GTT, ORDER_EXPIRY_GTT)
        );
        assert!((px - 64_950.5).abs() < 1e-6);
    }

    #[test]
    fn map_order_status_and_monotonic_nonce() {
        assert_eq!(map_order_status("open", 0.0), OrderStatus::Open);
        assert_eq!(map_order_status("open", 0.5), OrderStatus::PartiallyFilled);
        assert_eq!(map_order_status("canceled-expired", 0.0), OrderStatus::Expired);
        assert_eq!(map_order_status("canceled-by-user", 0.0), OrderStatus::Canceled);
        assert_eq!(next_monotonic_nonce(5, Some(7)), 8);
        assert_eq!(next_monotonic_nonce(10, Some(7)), 10);
    }

    #[test]
    fn classify_lighter_error_official_codes_and_nonce_21104() {
        assert_eq!(
            classify_lighter_error(Some(429), "rate limit"),
            RejectReason::RateLimited
        );
        assert_eq!(
            classify_lighter_error(Some(21706), "invalid order base or quote amount"),
            RejectReason::MinNotional
        );
        for code in [21638, 21753, 21733, 21734, 21735] {
            assert_eq!(
                classify_lighter_error(Some(code), "restricted"),
                RejectReason::SymbolRestricted
            );
        }
        assert_eq!(
            classify_lighter_error(Some(21104), "bad seq"),
            RejectReason::InvalidParams
        );
        let nonce_err = lighter_rejection(Some(21104), "nonce mismatch".to_string());
        assert!(is_invalid_nonce_err(&nonce_err));
        assert_eq!(nonce_err.reject_reason(), Some(RejectReason::InvalidParams));

        // 23000 is NOT a verified error code -> must remain Unknown.
        assert_eq!(
            classify_lighter_error(Some(23000), "some message"),
            RejectReason::Unknown
        );

    }

    #[test]
    fn parse_order_object_canceled_reduce_only_partial_ioc_preserves_fill_and_avg_price() {
        let key_hex = "01".repeat(40);
        let signer = Arc::new(
            super::super::sign::LighterSigner::new(304, 0, 123, &key_hex).expect("signer"),
        );
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let adapter = LighterAdapter::new(
            "lighter",
            super::super::LighterNetwork::Mainnet,
            123,
            0,
            signer,
            "acc-l".into(),
            tx,
        );
        let row = serde_json::json!({
            "order_index": 987654321u64,
            "client_order_index": 42i64,
            "market_index": 1u64,
            "symbol": "BTC",
            "is_ask": true,
            "type": "limit",
            "time_in_force": "immediate-or-cancel",
            "status": "canceled-reduce-only",
            "price": "89900.0",
            "initial_base_amount": "1.0",
            "filled_base_amount": "0.35",
            "filled_quote_amount": "31500.0",
            "remaining_base_amount": "0.65",
            "created_at": 1700000000i64,
            "updated_at": 1700000001i64
        });
        let info = adapter.parse_order_object(&row, "0xabcd");
        assert_eq!(info.status, OrderStatus::Canceled);
        assert_eq!(info.order_type, "ioc");
        assert!((info.filled_quantity - 0.35).abs() < 1e-9);
        assert!((info.average_fill_price.expect("avg fill px") - 90_000.0).abs() < 1e-6);
    }
}
