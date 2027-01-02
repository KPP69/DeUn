//! Lighter order methods (pure Rust signing + REST submit): POST
//! /api/v1/sendTx, GET /api/v1/accountActiveOrders,
//! /api/v1/accountOrders, /api/v1/accountInactiveOrders,
//! /api/v1/trades, GET /api/v1/nextNonce and
//! /api/v1/orderBookDetails.
//!
//! Endpoint verification (lighter-sdk 1.2.0 + live probes
//! 2026-11-28):
//! - `accountAllOrders` and `accountTrades` do **not** exist.
//!   The SDK has `accountActiveOrders`, `accountInactiveOrders`
//!   and `accountOrders` (by client order index); fills come from
//!   `GET /api/v1/trades` (account_index + order_index filter).
//! - The three order-read endpoints require an auth token
//!   (`CreateAuthToken`); without one the server answers
//!   `code 20001`. `/api/v1/trades` and `/api/v1/nextNonce` work
//!   without auth.
//! - `SignCancelOrder` takes the client order index **or** the
//!   exchange order index (lighter-go `L2CancelOrderTxInfo.Index`:
//!   "Client Order Index or Order Index of the order to cancel").
//!   Live order placement/cancellation uses signed L2 transactions with
//!   serialized per-key nonce allocation.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::sign;
use super::LighterAdapter;
use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};
use crate::core::types::{Order, OrderInfo, OrderRequest, OrderStatus, TradeInfo};
use crate::core::util::{f64_from, now_ms};
use crate::venues::common::{id_str, to_ms};

/// Lighter order types (lighter-sdk `ORDER_TYPE_*`).
pub const ORDER_TYPE_LIMIT: u8 = 0;
pub const ORDER_TYPE_MARKET: u8 = 1;
pub const ORDER_TYPE_STOP_LOSS: u8 = 2;
pub const ORDER_TYPE_STOP_LOSS_LIMIT: u8 = 3;
pub const ORDER_TYPE_TAKE_PROFIT: u8 = 4;
pub const ORDER_TYPE_TAKE_PROFIT_LIMIT: u8 = 5;
/// Lighter time-in-force values (`ORDER_TIME_IN_FORCE_*`).
pub const TIF_IOC: u8 = 0;
pub const TIF_GTT: u8 = 1;
pub const TIF_POST_ONLY: u8 = 2;
/// IOC orders carry expiry 0 (`DEFAULT_IOC_EXPIRY`).
pub const ORDER_EXPIRY_IOC: i64 = 0;
/// GTT / post-only orders carry -1 (`DEFAULT_28_DAY_ORDER_EXPIRY`):
/// expanded to `now + 28d - 60s` by `tx::resolve_order_expiry`.
pub const ORDER_EXPIRY_GTT: i64 = -1;
/// 429/5xx cool-down (same as Arcus).
pub const COOL_DOWN_SECS: u64 = 120;

/// Resolve Lighter trigger order parameters: `(order_type, tif, expiry, exec_price)`.
/// Market triggers apply a ±5% protection price (sell: ×0.95, buy: ×1.05); limit triggers
/// use `limit_px` (or `trigger_px` if absent). Always uses 28-day expiry (`ORDER_EXPIRY_GTT`).
pub(crate) struct LighterTriggerSpec<'a> {
    pub tpsl: Option<&'a str>,
    pub req_order_type: &'a str,
    pub trigger_px: f64,
    pub limit_px: Option<f64>,
    pub is_ask: bool,
    pub trigger_is_market: bool,
    pub price_decimals: u32,
    pub slippage_bps: Option<i64>,
}

pub(crate) fn resolve_lighter_trigger(
    spec: &LighterTriggerSpec<'_>,
) -> Result<(u8, u8, i64, f64), VenueError> {
    use rust_decimal::prelude::ToPrimitive;
    if !spec.trigger_px.is_finite() || spec.trigger_px <= 0.0 {
        return Err(VenueError::rejected("触发价必须大于 0".to_string()));
    }
    let is_tp = match (spec.tpsl, spec.req_order_type) {
        (Some("tp"), _) | (_, "tp") => true,
        (Some("sl"), _) | (_, "sl") => false,
        _ => {
            return Err(VenueError::rejected(
                "触发单必须指定 tpsl 为 tp 或 sl".to_string(),
            ))
        }
    };
    let (otype, tif, raw_px) = if spec.trigger_is_market {
        let prot = crate::venues::common::market_trigger_exec_price(
            spec.trigger_px,
            !spec.is_ask,
            spec.slippage_bps,
        );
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
            spec.limit_px
                .filter(|p| p.is_finite() && *p > 0.0)
                .unwrap_or(spec.trigger_px),
        )
    };
    let tick = rust_decimal::Decimal::try_new(1, spec.price_decimals).map_err(|_| {
        VenueError::rejected(format!("价格精度位数 {} 超出范围", spec.price_decimals))
    })?;
    let align_order_type = if spec.trigger_is_market { "market" } else { "limit" };
    let d = crate::core::precision::align_price_for_order_type(
        crate::core::precision::to_decimal(raw_px),
        tick,
        !spec.is_ask,
        align_order_type,
    );
    let exec_px = d.to_f64().unwrap_or(raw_px);
    Ok((otype, tif, ORDER_EXPIRY_GTT, exec_px))
}

/// Process-wide monotonic nonce tracker keyed by `(chain_id, account_index, api_key_index)`.
/// Prevents back-to-back writes from reusing nonce `K` while the sequencer mempool lags.
type NonceKey = (u64, u64, i32);
type NonceCache = HashMap<NonceKey, i64>;
static LAST_NONCES: OnceLock<Mutex<NonceCache>> = OnceLock::new();
static TOUCHED_NONCE_KEYS: OnceLock<Mutex<std::collections::HashSet<NonceKey>>> = OnceLock::new();

fn last_nonces() -> &'static Mutex<HashMap<NonceKey, i64>> {
    LAST_NONCES.get_or_init(|| Mutex::new(HashMap::new()))
}

fn touched_nonce_keys() -> &'static Mutex<std::collections::HashSet<NonceKey>> {
    TOUCHED_NONCE_KEYS.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
}

/// Monotonic nonce progression: never reuse or regress below `last + 1`.
fn next_monotonic_nonce(fetched: i64, last: Option<i64>) -> i64 {
    match last {
        Some(prev) => fetched.max(prev + 1),
        None => fetched,
    }
}

/// Local monotonic nonce allocator: when `last` is cached (`Some(prev)`),
/// advances locally (`prev + 1`) with 0 REST calls; only invokes `fetch` on cold
/// start (`None`) or after `invalid nonce` calls `reset_nonce()`.
async fn allocate_nonce_with<F, Fut>(last: Option<i64>, fetch: F) -> VenueResult<i64>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = VenueResult<i64>>,
{
    if let Some(prev) = last {
        return Ok(prev.saturating_add(1));
    }
    let fetched = fetch().await?;
    Ok(next_monotonic_nonce(fetched, None))
}

/// True when Lighter rejected a tx specifically for an invalid/stale nonce.
fn is_invalid_nonce_err(err: &VenueError) -> bool {
    matches!(
        err,
        VenueError::Rejected { code, msg }
            if *code == Some(21104) || msg.to_ascii_lowercase().contains("invalid nonce")
    )
}

/// Parsed status of a Lighter transaction from `GET /api/v1/tx?by=hash`.
/// Official status codes: 0 = Failed, 1 = Pending, 2 = Executed, 3 = Pending - Final State.
#[derive(Debug, Clone)]
pub(crate) struct LighterTxStatus {
    pub status: i64,
    pub reason: Option<String>,
}

/// One market's order precision, from `GET /api/v1/orderBookDetails`.
/// Cached on the adapter for the session (decimals are static).
#[derive(Debug, Clone)]
pub(crate) struct MarketPrecision {
    pub market_id: u64,
    pub size_decimals: u32,
    pub price_decimals: u32,
    pub min_base_amount: f64,
}

/// Parse all active perpetual market precision rows out of an
/// `orderBookDetails` response for bulk connect-time prewarming.
pub(crate) fn parse_all_precisions(v: &Value) -> Vec<(String, MarketPrecision)> {
    let Some(rows) = v.get("order_book_details").and_then(|r| r.as_array()) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for r in rows {
        if let Some(t) = r.get("market_type").and_then(|s| s.as_str()) {
            if t != "perp" {
                continue;
            }
        }
        if let Some(s) = r.get("status").and_then(|s| s.as_str()) {
            if s != "active" {
                continue;
            }
        }
        let Some(sym) = r.get("symbol").and_then(|s| s.as_str()).filter(|s| !s.is_empty()) else {
            continue;
        };
        let Some(market_id) = r.get("market_id").and_then(|n| n.as_u64()) else {
            continue;
        };
        let Some(size_decimals) = r.get("size_decimals").and_then(|n| n.as_u64()).filter(|&d| d <= 28) else {
            continue;
        };
        let Some(price_decimals) = r.get("price_decimals").and_then(|n| n.as_u64()).filter(|&d| d <= 28) else {
            continue;
        };
        out.push((
            sym.to_string(),
            MarketPrecision {
                market_id,
                size_decimals: size_decimals as u32,
                price_decimals: price_decimals as u32,
                min_base_amount: f64_from(&r["min_base_amount"]),
            },
        ));
    }
    out
}

/// Parse the precision row for `symbol` out of an
/// `orderBookDetails` response. Perp + active rows only; `None`
/// when the market is absent or unusable.
fn parse_precision(v: &Value, symbol: &str) -> Option<MarketPrecision> {
    parse_all_precisions(v)
        .into_iter()
        .find(|(s, _)| s == symbol)
        .map(|(_, p)| p)
}

/// Prewarm `LAST_NONCES` with `fetched - 1` ONLY when `key` is still absent,
/// so the first `allocate_nonce` returns exact `fetched` with 0 REST calls
/// without ever overwriting an in-flight nonce.
pub(crate) fn prewarm_nonce_if_absent(key: (u64, u64, i32), fetched: i64) -> bool {
    let mut map = last_nonces().lock().unwrap_or_else(|e| e.into_inner());
    let touched = touched_nonce_keys()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if map.contains_key(&key) || touched.contains(&key) {
        return false;
    }
    map.insert(key, fetched.saturating_sub(1));
    true
}

/// Reset ONLY the local monotonic nonce cache for `key` (used on key rotation
/// or adapter rebuild so `OrderStore` is never cleared).
pub(crate) fn reset_nonce_for_key(key: (u64, u64, i32)) {
    let mut map = last_nonces().lock().unwrap_or_else(|e| e.into_inner());
    touched_nonce_keys()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(key);
    map.remove(&key);
}

/// Check if `LAST_NONCES` already holds a cached nonce for `key`.
pub(crate) fn has_cached_nonce(key: (u64, u64, i32)) -> bool {
    last_nonces()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains_key(&key)
}

/// Lighter order status → our `OrderStatus`. The enum is the
/// SDK's `Order.status` validator
/// (`in-progress`, `pending`, `open`, `filled`, `canceled`,
/// `canceled-*`); the `open` + filled split and the
/// `canceled-expired` → Expired mapping follow the LI.FI
/// perps-sdk-provider-lighter table. Unknown strings → Unresolved.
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

/// The canonical order type from an order object's `type` +
/// `timeInForce` (SDK enums: `limit` / `market` / `stop-loss` /
/// `take-profit` / … and `good-till-time` / `immediate-or-cancel` /
/// `post-only`).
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

/// Trigger purpose from the order type: stop-loss → "sl",
/// take-profit → "tp".
fn tpsl_of(v: &Value) -> Option<String> {
    match v["type"].as_str().unwrap_or("") {
        "stop-loss" | "stop-loss-limit" => Some("sl".to_string()),
        "take-profit" | "take-profit-limit" => Some("tp".to_string()),
        _ => None,
    }
}

/// Lighter REST error → `VenueError`. The body is the
/// `{code, message}` envelope. 429 → RateLimited (pre-send);
/// other 4xx → Rejected; 5xx → Transport.
pub fn map_order_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    let v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let raw_msg = v["message"]
        .as_str()
        .or_else(|| v["error"].as_str())
        .unwrap_or("");
    let safe_msg = if raw_msg.trim().is_empty() {
        String::new()
    } else {
        crate::venues::common::sanitize_http_error_body(raw_msg, 200)
    };
    let code = v.get("code").and_then(|c| c.as_i64());
    let lower_msg = raw_msg.to_ascii_lowercase();
    let is_rate_limited = matches!(status.as_u16(), 418 | 429)
        || code == Some(23000)
        || lower_msg.contains("rate limit")
        || lower_msg.contains("too many requests");
    if is_rate_limited {
        return VenueError::RateLimited {
            code: code.or(Some(i64::from(status.as_u16()))),
            msg: if safe_msg.is_empty() {
                "请求过于频繁".to_string()
            } else {
                safe_msg
            },
        };
    }
    let detail = if safe_msg.is_empty() {
        crate::venues::common::sanitize_http_error_body(body, 200)
    } else {
        safe_msg
    };
    match status.as_u16() {
        408 | 409 | 425 => VenueError::UnknownOutcome(format!(
            "Lighter 接口返回不确定状态 HTTP {}：{detail}",
            status.as_u16(),
        )),
        _ if status.is_client_error() => VenueError::Rejected {
            code: code.or(Some(i64::from(status.as_u16()))),
            msg: detail,
        },
        _ => VenueError::transport(format!("Lighter 接口返回 HTTP {status}")),
    }
}

impl LighterAdapter {
    /// The market precision for `symbol` (session cache; one public
    /// `orderBookDetails` fetch on a miss). The place path needs it
    /// for the market id and the integer conversions.
    pub(crate) async fn market_precision(&self, symbol: &str) -> VenueResult<Arc<MarketPrecision>> {
        self.market_precision_with_priority(symbol, super::rest::RequestPriority::Normal)
            .await
    }

    pub(crate) async fn market_precision_with_priority(
        &self,
        symbol: &str,
        priority: super::rest::RequestPriority,
    ) -> VenueResult<Arc<MarketPrecision>> {
        if let Some(row) = self
            .precision
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(symbol)
        {
            return Ok(row.clone());
        }
        let v = self
            .get_json_read_with_priority("/api/v1/orderBookDetails", priority)
            .await?;
        let row = parse_precision(&v, symbol).ok_or_else(|| {
            VenueError::rejected(format!("无法下单：标的 {symbol} 未在 Lighter 上线"))
        })?;
        let row = Arc::new(row);
        self.precision
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(symbol.to_string(), row.clone());
        Ok(row)
    }

    fn nonce_lock_for(key: NonceKey) -> Arc<tokio::sync::Mutex<()>> {
        static NONCE_LOCKS: OnceLock<Mutex<HashMap<NonceKey, Arc<tokio::sync::Mutex<()>>>>> =
            OnceLock::new();
        let mut map = NONCE_LOCKS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry(key)
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// The next nonce for this account + API key
    /// (`GET /api/v1/nextNonce`). Inherits `priority` so emergency closes/cancels
    /// can always re-sync nonces via the reserved Safety pool.
    async fn next_nonce(&self, priority: super::rest::RequestPriority) -> VenueResult<i64> {
        let v = self
            .get_json_read_with_priority(
                &format!(
                    "/api/v1/nextNonce?account_index={}&api_key_index={}",
                    self.account_index, self.api_key_index
                ),
                priority,
            )
            .await?;
        v.get("nonce")
            .and_then(|n| n.as_i64())
            .ok_or_else(|| VenueError::transport("Lighter nextNonce 响应缺少 nonce".to_string()))
    }

    pub(crate) fn nonce_key(&self) -> (u64, u64, i32) {
        (
            self.network.chain_id(),
            self.account_index,
            self.api_key_index,
        )
    }

    /// Record `client_order_index -> cloid` (capped at 512 entries) before
    /// `sendTx` so private WS `account_all_orders` correlates immediately.
    pub(crate) fn remember_client_index(&self, client_order_index: i64, cloid: &str) {
        if cloid.is_empty() {
            return;
        }
        self.client_index_to_cloid
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(client_order_index, cloid.to_string());
    }

    pub(crate) fn cloid_for_client_index(&self, client_order_index: i64) -> Option<String> {
        self.client_index_to_cloid
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&client_order_index)
            .cloned()
    }

    async fn allocate_nonce(&self, priority: super::rest::RequestPriority) -> VenueResult<i64> {
        let key = self.nonce_key();
        let last = {
            let map = last_nonces().lock().unwrap_or_else(|e| e.into_inner());
            touched_nonce_keys()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key);
            map.get(&key).copied()
        };
        allocate_nonce_with(last, || self.next_nonce(priority)).await
    }

    fn record_nonce(&self, nonce: i64) {
        let key = self.nonce_key();
        let mut map = last_nonces().lock().unwrap_or_else(|e| e.into_inner());
        touched_nonce_keys()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key);
        map.insert(key, nonce);
    }

    fn reset_nonce(&self) {
        let key = self.nonce_key();
        let mut map = last_nonces().lock().unwrap_or_else(|e| e.into_inner());
        touched_nonce_keys()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key);
        map.remove(&key);
    }

    fn clear_nonce_if(&self, nonce: i64) {
        let mut map = last_nonces().lock().unwrap_or_else(|e| e.into_inner());
        let key = self.nonce_key();
        if map.get(&key).copied() == Some(nonce) {
            map.remove(&key);
        }
    }

    async fn send_signed_with_nonce_retry<F, Fut>(
        &self,
        priority: super::rest::RequestPriority,
        mut sign_fn: F,
    ) -> VenueResult<(String, i64)>
    where
        F: FnMut(i64) -> Fut,
        Fut: std::future::Future<Output = Result<super::sign::SignedTx, String>>,
    {
        let key_lock = Self::nonce_lock_for(self.nonce_key());
        let _write_guard = key_lock.lock().await;
        let mut attempt = 0u8;
        loop {
            let nonce = self.allocate_nonce(priority).await?;
            let signed = sign_fn(nonce).await.map_err(VenueError::rejected)?;
            match self
                .post_send_tx(signed.tx_type, &signed.tx_info, priority)
                .await
            {
                Ok(h) => {
                    self.record_nonce(nonce);
                    return Ok((h, nonce));
                }
                Err(e) => {
                    if is_invalid_nonce_err(&e) {
                        self.reset_nonce();
                        if attempt == 0 {
                            attempt = 1;
                            continue;
                        }
                    } else if matches!(e, VenueError::UnknownOutcome(_)) {
                        // Never retry UnknownOutcome (double-fill risk), but drop cached nonce
                        // so the next write re-syncs cleanly from GET /api/v1/nextNonce.
                        self.reset_nonce();
                    } else if !e.pre_send() {
                        self.record_nonce(nonce);
                    }
                    return Err(e);
                }
            }
        }
    }

    /// One order object → the canonical record. `cloid` is the
    /// store key to use (the place/query path's cloid); when empty
    /// the response's own client order id is used (open-orders
    /// import). The exchange order index is the `order_id`.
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
                    .and_then(super::rest::u64_from)
                    .or_else(|| v.get("market_id").and_then(super::rest::u64_from))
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
            if t > 0.0 {
                Some(t)
            } else {
                None
            }
        };
        let order_id = v
            .get("order_index")
            .and_then(super::rest::u64_from)
            .map(|n| n.to_string())
            .unwrap_or_else(|| id_str(&v["order_id"]));
        let client_order_id = if cloid.is_empty() {
            let cidx = v.get("client_order_index").and_then(|n| {
                n.as_i64()
                    .or_else(|| n.as_str().and_then(|s| s.parse::<i64>().ok()))
            });
            cidx.and_then(|idx| self.cloid_for_client_index(idx))
                .or_else(|| {
                    (!order_id.is_empty())
                        .then(|| self.orders.get_by_account_oid(&self.account_id, &order_id))
                        .flatten()
                        .map(|t| t.client_order_id)
                })
                .unwrap_or_else(|| {
                    if !order_id.is_empty() {
                        format!("{}:oid:{}", self.account_id, order_id)
                    } else {
                        String::new()
                    }
                })
        } else {
            cloid.to_string()
        };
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
            average_fill_price: (filled > 0.0 && filled_quote > 0.0)
                .then_some(filled_quote / filled)
                .filter(|v| v.is_finite() && *v > 0.0),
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
            reduce_only: v["reduce_only"].as_bool().unwrap_or(false),
            is_position_tpsl: false,
        }
    }

    /// The `Orders` envelope (`{code, orders}`) of an order read.
    fn orders_of(v: &Value) -> Vec<Value> {
        v.get("orders")
            .and_then(|o| o.as_array())
            .cloned()
            .unwrap_or_default()
    }

    /// `GET /api/v1/accountOrders` for one client order index.
    async fn account_orders_by_client_index_with_priority(
        &self,
        client_order_index: i64,
        priority: super::rest::RequestPriority,
    ) -> VenueResult<Value> {
        self.authed_get_with_priority(
            &format!(
                "/api/v1/accountOrders?client_order_indexes={client_order_index}&account_index={}",
                self.account_index
            ),
            priority,
        )
        .await
    }

    async fn account_orders_by_client_index(&self, client_order_index: i64) -> VenueResult<Value> {
        self.account_orders_by_client_index_with_priority(
            client_order_index,
            super::rest::RequestPriority::Normal,
        )
        .await
    }

    /// Best-effort: resolve the exchange order index right after a
    /// place, so the store record carries its oid (otherwise the
    /// open-orders merge can duplicate the record — `sendTx`
    /// returns only a tx hash, never the order index). Up to 3
    /// tries, 300ms apart; `None` when the sequencer has not
    /// indexed the order yet — reconcile fills it in later.
    fn find_order_by_client_index(v: &Value, client_order_index: i64) -> Option<Value> {
        Self::orders_of(v).into_iter().find(|o| {
            o.get("client_order_index")
                .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok())))
                == Some(client_order_index)
        })
    }

    async fn resolve_order_index(&self, client_order_index: i64) -> Option<u64> {
        for _ in 0..3 {
            if let Ok(v) = self
                .account_orders_by_client_index(client_order_index)
                .await
            {
                if let Some(idx) = Self::find_order_by_client_index(&v, client_order_index)
                    .and_then(|o| o.get("order_index").and_then(super::rest::u64_from))
                {
                    return Some(idx);
                }
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        None
    }

    /// Place one order (regular limit/IOC/market or TP/SL trigger):
    /// precision → integer amounts → nonce → sign → sendTx →
    /// (best-effort) resolve the order index.
    pub(crate) async fn place_order_lighter(&self, req: OrderRequest) -> VenueResult<Order> {
        self.ensure_trading_ready()?;
        if req.reduce_only {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        let is_ask = match req.side.as_str() {
            "buy" => false,
            "sell" => true,
            _ => {
                return Err(VenueError::rejected(format!(
                    "不支持的下单方向：{}",
                    req.side
                )))
            }
        };
        if !req.quantity.is_finite() || req.quantity <= 0.0 {
            return Err(VenueError::rejected("下单数量必须大于 0".to_string()));
        }
        let cloid = req.client_order_id.clone().unwrap_or_default();
        if cloid.is_empty() {
            return Err(VenueError::rejected("下单缺少 client order id".to_string()));
        }
        let client_order_index = sign::cloid_to_client_order_index(&cloid).ok_or_else(|| {
            VenueError::rejected("client order id 无法转为 Lighter 订单号".to_string())
        })?;
        let precision_priority = if req.reduce_only {
            super::rest::RequestPriority::Safety
        } else {
            super::rest::RequestPriority::Normal
        };
        let precision = self
            .market_precision_with_priority(&req.symbol, precision_priority)
            .await?;
        check_min_base_amount(req.quantity, precision.min_base_amount)?;
        let base_amount = sign::to_base_amount(req.quantity, precision.size_decimals)
            .map_err(VenueError::rejected)?;
        if base_amount <= 0 {
            return Err(VenueError::rejected("下单数量必须大于 0".to_string()));
        }

        let (order_type, time_in_force, order_expiry, price, trigger_price_int, reduce_only) =
            if let Some(tp) = req.trigger_px {
                let trigger_is_market = req.trigger_is_market.or(req.is_market).unwrap_or(true);
                let (ot, tif, exp, exec_px) = resolve_lighter_trigger(&LighterTriggerSpec {
                    tpsl: req.tpsl.as_deref(),
                    req_order_type: &req.order_type,
                    trigger_px: tp,
                    limit_px: req.price,
                    is_ask,
                    trigger_is_market,
                    price_decimals: precision.price_decimals,
                    slippage_bps: req.trigger_slippage_bps,
                })?;
                let tick_step = rust_decimal::Decimal::try_new(1, precision.price_decimals)
                    .map_err(|_| {
                        VenueError::rejected(format!(
                            "价格精度位数 {} 超出范围",
                            precision.price_decimals
                        ))
                    })?;
                let aligned_tp_dec = crate::core::precision::align_trigger_price(
                    crate::core::precision::to_decimal(tp),
                    tick_step,
                    !is_ask,
                    req.tpsl.as_deref().unwrap_or("sl"),
                );
                if aligned_tp_dec <= rust_decimal::Decimal::ZERO {
                    return Err(VenueError::rejected(
                        "归整后触发价不大于 0，无法下单".to_string(),
                    ));
                }
                let aligned_tp = rust_decimal::prelude::ToPrimitive::to_f64(&aligned_tp_dec)
                    .ok_or_else(|| VenueError::rejected("归整后触发价超出范围".to_string()))?;
                let tp_int = sign::to_price_int(aligned_tp, precision.price_decimals)
                    .map_err(VenueError::rejected)?;
                (ot, tif, exp, exec_px, tp_int, true)
            } else {
                let (ot, tif, exp) = match req.order_type.as_str() {
                    "limit" => (ORDER_TYPE_LIMIT, TIF_GTT, ORDER_EXPIRY_GTT),
                    "ioc" => (ORDER_TYPE_LIMIT, TIF_IOC, ORDER_EXPIRY_IOC),
                    "post_only" => (ORDER_TYPE_LIMIT, TIF_POST_ONLY, ORDER_EXPIRY_GTT),
                    "market" => (ORDER_TYPE_MARKET, TIF_IOC, ORDER_EXPIRY_IOC),
                    other => {
                        return Err(VenueError::rejected(format!("不支持的订单类型：{other}")))
                    }
                };
                let p = req
                    .price
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .ok_or_else(|| VenueError::rejected("下单必须有大于 0 的价格".to_string()))?;
                (ot, tif, exp, p, 0, req.reduce_only)
            };
        let price_int =
            sign::to_price_int(price, precision.price_decimals).map_err(VenueError::rejected)?;
        // Register client_order_index -> cloid and arm the WS notifier BEFORE
        // sending `sendTx` so an instant private WS terminal frame is never missed.
        self.remember_client_index(client_order_index, &cloid);
        let ws_notify = self.orders.notifier_for(&cloid);
        let mut ws_wake = Box::pin(ws_notify.notified());
        ws_wake.as_mut().enable();

        // Serialize nonce fetch + sign + sendTx per process-wide NonceKey so concurrent
        // place/cancel calls across adapters never collide on the same nonce.
        let priority = if reduce_only {
            super::rest::RequestPriority::Safety
        } else {
            super::rest::RequestPriority::Normal
        };
        let (tx_hash, used_nonce) = self
            .send_signed_with_nonce_retry(priority, |nonce| {
                let signer = &self.signer;
                let market_index = precision.market_id as i64;
                async move {
                    signer
                        .sign_create_order_async(super::sign::CreateOrderSignParams {
                            market_index,
                            client_order_index,
                            base_amount,
                            price: price_int,
                            is_ask,
                            order_type,
                            time_in_force,
                            reduce_only,
                            trigger_price: trigger_price_int,
                            order_expiry,
                            nonce,
                        })
                        .await
                }
            })
            .await?;
        self.remember_tx_hash(&cloid, &tx_hash);

        let is_taker =
            req.trigger_px.is_none() && matches!(req.order_type.as_str(), "ioc" | "market");
        if is_taker {
            // Fast path: if private WS already pushed a terminal/filled frame
            // while `sendTx` was in flight, return immediately (0ms, 0 REST).
            if let Some(o) = self.orders.get_for_account(&self.account_id, &cloid) {
                if o.status.is_terminal() {
                    return Ok(Order::from(&o));
                }
            }
            // Wait on private WS notifier first; fall back to `/api/v1/accountOrders`
            // + `/api/v1/tx` polling only when WS does not deliver within `interval`.
            let deadline = Instant::now() + Duration::from_millis(2_000);
            let mut interval = Duration::from_millis(200);
            let mut last_parsed: Option<OrderInfo> = None;
            while Instant::now() < deadline {
                let wait_dur = interval.min(deadline.saturating_duration_since(Instant::now()));
                let ws_woke = tokio::select! {
                    biased;
                    _ = ws_wake.as_mut() => {
                        ws_wake.set(ws_notify.notified());
                        ws_wake.as_mut().enable();
                        true
                    }
                    _ = tokio::time::sleep(wait_dur) => false,
                };
                if let Some(o) = self.orders.get_for_account(&self.account_id, &cloid) {
                    if o.status.is_terminal() {
                        return Ok(Order::from(&o));
                    }
                }
                if ws_woke {
                    continue;
                }
                interval = (interval + Duration::from_millis(100)).min(Duration::from_millis(400));

                if let Ok(v) = self.account_orders_by_client_index(client_order_index).await {
                    if let Some(row) = Self::find_order_by_client_index(&v, client_order_index) {
                        let parsed = self.parse_order_object(&row, &cloid);
                        if parsed.status.is_terminal() {
                            return Ok(Order::from(&parsed));
                        }
                        last_parsed = Some(parsed);
                    }
                }

                if !tx_hash.is_empty() {
                    if let Some(tx) = self.fetch_tx_status(&tx_hash).await {
                        if tx.status == 0 {
                            self.clear_nonce_if(used_nonce);
                            let reason = tx
                                .reason
                                .unwrap_or_else(|| "Lighter 排序器拒绝了该交易".to_string());
                            return Err(VenueError::rejected(reason));
                        }
                        if tx.status == 2 {
                            // Executed on sequencer — give accountOrders up to 3 quick reads to index.
                            for _ in 0..3 {
                                if let Ok(v) =
                                    self.account_orders_by_client_index(client_order_index).await
                                {
                                    if let Some(row) = Self::find_order_by_client_index(&v, client_order_index) {
                                        let parsed = self.parse_order_object(&row, &cloid);
                                        if parsed.status.is_terminal() {
                                            return Ok(Order::from(&parsed));
                                        }
                                        last_parsed = Some(parsed);
                                    }
                                }
                                tokio::time::sleep(Duration::from_millis(150)).await;
                            }
                            break;
                        }
                    }
                }
            }
            // Still not confirmed terminal after 2s: return Unresolved (NOT
            // Submitted with filled=0) so strategy/rescue waits for reconcile.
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
                reduce_only,
                is_position_tpsl: false,
            });
            if !info.status.is_terminal() {
                info.status = OrderStatus::Unresolved;
            }
            return Ok(Order::from(&info));
        }

        // Passive order (limit / post_only): race already-armed WS notifier against a
        // 250ms timeout so we skip the blind sleep and redundant REST calls when private
        // WS delivers an order_id or terminal update first.
        let mut ws_info = self
            .orders
            .get_for_account(&self.account_id, &cloid)
            .filter(|o| !o.order_id.is_empty() || o.status.is_terminal());
        if ws_info.is_none() {
            let deadline = Instant::now() + Duration::from_millis(250);
            while Instant::now() < deadline {
                let wait_dur = deadline.saturating_duration_since(Instant::now());
                if wait_dur.is_zero() {
                    break;
                }
                let ws_woke = tokio::select! {
                    biased;
                    _ = ws_wake.as_mut() => {
                        ws_wake.set(ws_notify.notified());
                        ws_wake.as_mut().enable();
                        true
                    }
                    _ = tokio::time::sleep(wait_dur) => false,
                };
                if let Some(o) = self
                    .orders
                    .get_for_account(&self.account_id, &cloid)
                    .filter(|o| !o.order_id.is_empty() || o.status.is_terminal())
                {
                    ws_info = Some(o);
                    break;
                }
                if !ws_woke {
                    break;
                }
            }
        }
        if let Some(o) = ws_info {
            if o.status == OrderStatus::Rejected || o.status == OrderStatus::Failed {
                self.clear_nonce_if(used_nonce);
                let reason = o
                    .error
                    .unwrap_or_else(|| "Lighter 排序器拒绝了该交易".to_string());
                return Err(VenueError::rejected(reason));
            }
            if o.status.is_terminal() || !o.order_id.is_empty() {
                return Ok(Order::from(&o));
            }
        }
        if !tx_hash.is_empty() {
            if let Some(tx) = self.fetch_tx_status(&tx_hash).await {
                if tx.status == 0 {
                    self.clear_nonce_if(used_nonce);
                    let reason = tx
                        .reason
                        .unwrap_or_else(|| "Lighter 排序器拒绝了该交易".to_string());
                    return Err(VenueError::rejected(reason));
                }
            }
        }
        let order_id = self
            .resolve_order_index(client_order_index)
            .await
            .map(|n| n.to_string())
            .unwrap_or_default();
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
            reduce_only,
            is_position_tpsl: false,
        };
        Ok(Order::from(&info))
    }

    /// Cancel one order: the `order_id` is a cloid (`0x…`) or a
    /// numeric exchange order index — `SignCancelOrder` accepts
    /// either. The market index comes from the symbol's precision.
    pub(crate) async fn cancel_order_lighter(
        &self,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        self.ensure_trading_ready()?;
        self.check_cool_risk_reducing()?;
        if symbol.is_empty() {
            return Err(VenueError::rejected("撤单缺少标的".to_string()));
        }
        let order_id = order_id.trim();
        let cancel_index: i64 = if order_id.starts_with("0x") {
            match sign::cloid_to_client_order_index(order_id) {
                Some(idx) => idx,
                None => self
                    .orders
                    .get_for_account(&self.account_id, order_id)
                    .and_then(|o| o.order_id.parse::<i64>().ok())
                    .ok_or_else(|| VenueError::rejected(format!("无法识别的订单号：{order_id}")))?,
            }
        } else if let Ok(idx) = order_id.parse::<i64>() {
            idx
        } else {
            return Err(VenueError::rejected(format!(
                "无法识别的订单号：{order_id}"
            )));
        };
        let tracked_cloid = if order_id.starts_with("0x") {
            Some(order_id.to_string())
        } else {
            self.orders
                .get_for_account(&self.account_id, order_id)
                .or_else(|| self.orders.get_by_account_oid(&self.account_id, order_id))
                .map(|o| o.client_order_id)
                .or_else(|| self.cloid_for_client_index(cancel_index))
        };
        let ws_notify = tracked_cloid.as_deref().map(|c| self.orders.notifier_for(c));
        let mut ws_wake = ws_notify.as_ref().map(|n| {
            let mut f = Box::pin(n.notified());
            f.as_mut().enable();
            f
        });

        let precision = self
            .market_precision_with_priority(symbol, super::rest::RequestPriority::Safety)
            .await?;
        let (cancel_tx_hash, cancel_nonce) = self
            .send_signed_with_nonce_retry(super::rest::RequestPriority::Safety, |nonce| {
                self.signer
                    .sign_cancel_order_async(precision.market_id as i64, cancel_index, nonce)
            })
            .await?;
        // Fast path: if private WS already pushed a terminal state (Canceled/Expired/Filled),
        // return at 0ms without hitting `fetch_tx_status` or sleeping 150ms.
        let is_terminal_stored = |orders: &crate::store::orders::OrderStore, cloid: &Option<String>| {
            cloid
                .as_deref()
                .and_then(|c| orders.get_for_account(&self.account_id, c))
                .is_some_and(|o| o.status.is_terminal())
        };
        if is_terminal_stored(&self.orders, &tracked_cloid) {
            return Ok(());
        }
        // Wait for private WS terminal push first; fall back to `fetch_tx_status`
        // polling only when WS does not deliver within 200ms.
        if !cancel_tx_hash.is_empty() {
            let deadline = Instant::now() + Duration::from_millis(1_800);
            while Instant::now() < deadline {
                let wait_dur = Duration::from_millis(200)
                    .min(deadline.saturating_duration_since(Instant::now()));
                let ws_woke = if let (Some(notify), Some(wake)) =
                    (ws_notify.as_ref(), ws_wake.as_mut())
                {
                    tokio::select! {
                        biased;
                        _ = wake.as_mut() => {
                            wake.set(notify.notified());
                            wake.as_mut().enable();
                            true
                        }
                        _ = tokio::time::sleep(wait_dur) => false,
                    }
                } else {
                    tokio::time::sleep(wait_dur).await;
                    false
                };
                if is_terminal_stored(&self.orders, &tracked_cloid) {
                    return Ok(());
                }
                if ws_woke {
                    continue;
                }
                if let Some(tx) = self.fetch_tx_status(&cancel_tx_hash).await {
                    if tx.status == 2 {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        return Ok(());
                    }
                    if tx.status == 0 {
                        self.clear_nonce_if(cancel_nonce);
                        if is_terminal_stored(&self.orders, &tracked_cloid) {
                            return Ok(());
                        }
                        let confirmed_gone = if let Some(cloid) = tracked_cloid.as_deref() {
                            Self::is_cancel_tx_rejected_confirmed_gone(
                                &self
                                    .query_order_by_cloid_lighter_with_priority(
                                        cloid,
                                        super::rest::RequestPriority::Safety,
                                    )
                                    .await,
                            )
                        } else if let Ok(oid) = order_id.parse::<u64>() {
                            Self::is_cancel_tx_rejected_confirmed_gone(
                                &self
                                    .query_order_by_oid_lighter_with_priority(
                                        oid,
                                        super::rest::RequestPriority::Safety,
                                    )
                                    .await,
                            )
                        } else {
                            false
                        };
                        if confirmed_gone {
                            return Ok(());
                        }
                        return Err(VenueError::rejected(format!(
                            "Lighter 撤单交易被拒（tx_status=0，order_id={order_id}），请对账确认订单状态"
                        )));
                    }
                }
            }
            if is_terminal_stored(&self.orders, &tracked_cloid) {
                return Ok(());
            }
            return Err(VenueError::UnknownOutcome(format!(
                "Lighter 撤单交易在 1.8s 内未确认终态（order_id={order_id}, tx={cancel_tx_hash}），需对账确认"
            )));
        }
        Err(VenueError::UnknownOutcome(format!(
            "Lighter 撤单未返回交易哈希（order_id={order_id}），需对账确认"
        )))
    }

    /// Only treat a `tx_status == 0` cancel as confirmed-gone when REST returns
    /// an explicit terminal order status. `UNKNOWN_OID` rejections may reflect
    /// lookup/indexing lag while the order is still live.
    fn is_cancel_tx_rejected_confirmed_gone(
        query_res: &VenueResult<crate::core::types::OrderInfo>,
    ) -> bool {
        matches!(query_res, Ok(o) if o.status.is_terminal())
    }

    /// Returns `1` (isolated) when an existing cached position for `symbol`
    /// is marked isolated; otherwise defaults to `0` (cross).
    pub(crate) fn resolve_margin_mode_for_symbol(
        positions: &[crate::core::types::LivePosition],
        symbol: &str,
    ) -> i32 {
        if positions
            .iter()
            .any(|p| p.symbol.eq_ignore_ascii_case(symbol) && p.is_isolated == Some(true))
        {
            1
        } else {
            0
        }
    }

    /// Set leverage for `symbol` via `SignUpdateLeverage` + `sendTx`,
    /// preserving isolated margin mode (`margin_mode = 1`) when an existing
    /// cached position for `symbol` is isolated; otherwise defaults to cross (`0`).
    pub(crate) async fn set_leverage_lighter(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.ensure_trading_ready()?;
        self.check_cool()?;
        if symbol.is_empty() {
            return Err(VenueError::rejected("设置杠杆缺少标的".to_string()));
        }
        if leverage == 0 {
            return Err(VenueError::rejected("杠杆倍数必须大于 0".to_string()));
        }
        let fraction = sign::leverage_to_imf(leverage as f64).map_err(VenueError::rejected)?;
        let margin_mode = {
            let snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
            Self::resolve_margin_mode_for_symbol(&snap.positions, symbol)
        };
        let precision = self.market_precision(symbol).await?;
        let _ = self
            .send_signed_with_nonce_retry(super::rest::RequestPriority::Normal, |nonce| {
                self.signer.sign_update_leverage_async(
                    precision.market_id as i64,
                    fraction,
                    margin_mode,
                    nonce,
                )
            })
            .await?;
        Ok(())
    }

    /// GET /api/v1/accountActiveOrders (all markets): the account's
    /// open orders. Needs an auth token.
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

    /// Query by cloid: `GET /api/v1/accountOrders` with the
    /// client order index derived from the cloid. An empty result
    /// is UNKNOWN_OID (the order is not indexed yet — reconcile
    /// counts a strike, it does not mean the order was never placed).
    /// Remember `cloid -> tx_hash` (capped at 512 entries).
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

    /// Look up the saved `tx_hash` for a `cloid`.
    fn tx_hash_for(&self, cloid: &str) -> Option<String> {
        let q = self.tx_hashes.lock().unwrap_or_else(|e| e.into_inner());
        q.iter()
            .rev()
            .find(|(c, _)| c == cloid)
            .map(|(_, h)| h.clone())
    }

    /// Query `GET /api/v1/tx?by=hash&value={tx_hash}` (official status mapping:
    /// 0 = Failed, 1 = Pending, 2 = Executed, 3 = Pending - Final State).
    async fn fetch_tx_status(&self, tx_hash: &str) -> Option<LighterTxStatus> {
        self.fetch_tx_status_with_priority(tx_hash, super::rest::RequestPriority::Safety)
            .await
    }

    async fn fetch_tx_status_with_priority(
        &self,
        tx_hash: &str,
        priority: super::rest::RequestPriority,
    ) -> Option<LighterTxStatus> {
        let url = format!("/api/v1/tx?by=hash&value={tx_hash}");
        let v = self.get_json_read_with_priority(&url, priority).await.ok()?;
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

    pub(crate) async fn query_order_by_cloid_lighter(&self, cloid: &str) -> VenueResult<OrderInfo> {
        self.query_order_by_cloid_lighter_with_priority(
            cloid,
            super::rest::RequestPriority::Normal,
        )
        .await
    }

    async fn query_order_by_cloid_lighter_with_priority(
        &self,
        cloid: &str,
        priority: super::rest::RequestPriority,
    ) -> VenueResult<OrderInfo> {
        match priority {
            super::rest::RequestPriority::Safety => self.check_cool_risk_reducing()?,
            super::rest::RequestPriority::Normal => self.check_cool()?,
        }
        let cloid = cloid.trim();
        let client_order_index = sign::cloid_to_client_order_index(cloid)
            .ok_or_else(|| VenueError::rejected(UNKNOWN_OID.to_string()))?;
        let v = self
            .account_orders_by_client_index_with_priority(client_order_index, priority)
            .await?;
        if let Some(row) = Self::find_order_by_client_index(&v, client_order_index) {
            return Ok(self.parse_order_object(&row, cloid));
        }
        // Not indexed in accountOrders: check saved tx_hash via /api/v1/tx so
        // sequencer-rejected transactions (status == 0) resolve immediately to
        // Rejected instead of looping on UNKNOWN_OID.
        if let Some(tx_hash) = self.tx_hash_for(cloid) {
            if let Some(tx) = self.fetch_tx_status_with_priority(&tx_hash, priority).await {
                if tx.status == 0 {
                    let now = now_ms();
                    let mut info = self.orders.get_for_account(&self.account_id, cloid).unwrap_or_else(|| OrderInfo {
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
                        error: None,
                        origin: String::new(),
                        created_at: now,
                        updated_at: now,
                        reduce_only: false,
                        is_position_tpsl: false,
                    });
                    info.status = OrderStatus::Rejected;
                    info.error = Some(
                        tx.reason
                            .unwrap_or_else(|| "Lighter 排序器拒绝了该交易".to_string()),
                    );
                    info.updated_at = now;
                    return Ok(info);
                }
            }
        }
        Err(VenueError::rejected(UNKNOWN_OID.to_string()))
    }

    /// Query by exchange order index: scan the active list, then
    /// the inactive list (limit 100), for the matching
    /// `order_index`. The `accountOrders` endpoint takes only
    /// client order indexes, so there is no direct by-oid read.
    pub(crate) async fn query_order_by_oid_lighter(&self, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_oid_lighter_with_priority(oid, super::rest::RequestPriority::Normal)
            .await
    }

    async fn query_order_by_oid_lighter_with_priority(
        &self,
        oid: u64,
        priority: super::rest::RequestPriority,
    ) -> VenueResult<OrderInfo> {
        match priority {
            super::rest::RequestPriority::Safety => self.check_cool_risk_reducing()?,
            super::rest::RequestPriority::Normal => self.check_cool()?,
        }
        let cloid = self
            .orders
            .get_by_account_oid(&self.account_id, &oid.to_string())
            .map(|o| o.client_order_id)
            .unwrap_or_default();
        for path in [
            format!("/api/v1/accountActiveOrders?account_index={}", self.account_index),
            format!(
                "/api/v1/accountInactiveOrders?account_index={}&limit=100",
                self.account_index
            ),
        ] {
            let v = self.authed_get_with_priority(&path, priority).await?;
            for row in Self::orders_of(&v) {
                if row
                    .get("order_index")
                    .and_then(super::rest::u64_from)
                    .is_some_and(|n| n == oid)
                {
                    return Ok(self.parse_order_object(&row, &cloid));
                }
            }
        }
        Err(VenueError::rejected(UNKNOWN_OID.to_string()))
    }

    /// Fills of one order: `GET /api/v1/trades` filtered by
    /// account + order index. No auth needed (verified live).
    /// The exchange order index comes from the stored record; when
    /// it is still empty (place's best-effort resolution missed)
    /// a by-cloid query resolves it first. The trades endpoint's
    /// fee unit is not verified, so the fee is left `None` rather
    /// than a guessed number.
    pub(crate) async fn query_fills_lighter(&self, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.check_cool()?;
        let mut info = self
            .orders
            .get_for_account(&self.account_id, cloid)
            .or_else(|| self.orders.get_by_account_oid(&self.account_id, cloid))
            .ok_or_else(|| VenueError::rejected(UNKNOWN_OID.to_string()))?;
        let oid: u64 = match info.order_id.parse::<u64>() {
            Ok(o) => o,
            Err(_) => {
                let queried = self.query_order_by_cloid_lighter(cloid).await?;
                queried
                    .order_id
                    .parse::<u64>()
                    .map_err(|_| VenueError::rejected(UNKNOWN_OID.to_string()))?
            }
        };
        let v = self
            .get_json_read(&format!(
                "/api/v1/trades?account_index={}&order_index={}&sort_by=timestamp&limit=100",
                self.account_index, oid
            ))
            .await?;
        let oid_str = oid.to_string();
        info.order_id = oid_str.clone();
        let arr = v["trades"].as_array().cloned().unwrap_or_default();
        Ok(arr
            .iter()
            .filter(|f| id_str(&f["ask_id"]) == oid_str || id_str(&f["bid_id"]) == oid_str)
            .map(|f| parse_trade(f, &info))
            .filter(|t| t.quantity.is_finite() && t.quantity > 0.0)
            .collect())
    }

    /// Query realized position funding payments from Lighter / RH Lighter
    /// `GET /api/v1/positionFunding` with bounded cursor pagination and `funding_id` dedup.
    pub(crate) async fn query_funding_payments_lighter(
        &self,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<crate::core::types::FundingPayment>> {
        self.check_cool()?;
        let clamped_since = since_ms.max(0);
        let market_id = self.market_precision(symbol).await?.market_id;
        let mut cursor: Option<String> = None;
        let mut visited = std::collections::HashSet::<String>::new();
        let mut seen_ids = std::collections::HashSet::<i64>::new();
        let mut out = Vec::new();
        for _ in 0..5 {
            let mut path = format!(
                "/api/v1/positionFunding?account_index={}&market_id={}&limit=100",
                self.account_index, market_id
            );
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
            let v = self.authed_get(&path).await?;
            let (rows, next_cursor, min_ts_ms) =
                parse_lighter_position_funding(&v, market_id, symbol, clamped_since);
            for (fid, payment) in rows {
                if fid.is_none_or(|id| seen_ids.insert(id)) {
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
}

pub(crate) type LighterFundingPage = (
    Vec<(Option<i64>, crate::core::types::FundingPayment)>,
    Option<String>,
    Option<i64>,
);

/// Parse a `/api/v1/positionFunding` page into `(rows_with_funding_id, next_cursor, min_row_ts_ms)`.
pub(crate) fn parse_lighter_position_funding(
    v: &Value,
    expected_market_id: u64,
    symbol: &str,
    since_ms: i64,
) -> LighterFundingPage {
    let next_cursor = v["next_cursor"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let Some(arr) = v["position_fundings"].as_array() else {
        return (Vec::new(), next_cursor, None);
    };
    let mut rows = Vec::new();
    let mut seen_ids = std::collections::HashSet::<i64>::new();
    let mut min_ts_ms: Option<i64> = None;
    for row in arr {
        let raw_ts = row["timestamp"]
            .as_i64()
            .or_else(|| row["timestamp"].as_str().and_then(|s| s.trim().parse().ok()));
        let Some(raw_ts) = raw_ts else {
            continue;
        };
        let ts_ms = to_ms(raw_ts);
        min_ts_ms = Some(min_ts_ms.map_or(ts_ms, |m| m.min(ts_ms)));
        if ts_ms < since_ms {
            continue;
        }
        if let Some(mid) = super::rest::u64_from(&row["market_id"]) {
            if mid != expected_market_id {
                continue;
            }
        }
        let Some(amount_usd) = crate::core::util::parse_finite_f64(&row["change"]) else {
            continue;
        };
        let funding_id = row["funding_id"]
            .as_i64()
            .or_else(|| row["funding_id"].as_str().and_then(|s| s.trim().parse().ok()));
        if funding_id.is_some_and(|id| !seen_ids.insert(id)) {
            continue;
        }
        rows.push((
            funding_id,
            crate::core::types::FundingPayment {
                symbol: symbol.trim().to_string(),
                amount_usd,
                ts_ms,
            },
        ));
    }
    (rows, next_cursor, min_ts_ms)
}

/// Verify unscaled order quantity against Lighter's `min_base_amount`
/// (which `orderBookDetails` reports in unscaled base units, e.g. `0.001`).
pub(crate) fn check_min_base_amount(quantity: f64, min_base_amount: f64) -> VenueResult<()> {
    if quantity < min_base_amount {
        return Err(VenueError::rejected(format!(
            "下单数量低于最小值 {min_base_amount}"
        )));
    }
    Ok(())
}

/// One `/api/v1/trades` row → the canonical fill. The trade's
/// `ask_id` / `bid_id` are the two orders' exchange indexes; the
/// side is the order's own side. Fee is `None`: the endpoint's
/// fee unit is not verified, so no number is guessed.
fn parse_trade(f: &Value, info: &OrderInfo) -> TradeInfo {
    TradeInfo {
        trade_id: id_str(&f["trade_id"]),
        exchange_id: info.exchange_id.clone(),
        order_id: info.order_id.clone(),
        client_order_id: info.client_order_id.clone(),
        account_id: info.account_id.clone(),
        symbol: f["market_symbol"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .unwrap_or_else(|| info.symbol.clone()),
        side: info.side.clone(),
        price: f64_from(&f["price"]),
        quantity: f64_from(&f["size"]),
        fee: None,
        fee_currency: None,
        timestamp: to_ms(f["timestamp"].as_i64().unwrap_or(0)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::RwLock;

    use super::super::sign::LighterSigner;
    use crate::bus::EventBus;
    use crate::reconcile::ReconcileState;
    use crate::store::orders::OrderStore;

    /// An adapter with a test signer for pure parse tests (never touches network).
    fn test_adapter() -> LighterAdapter {
        LighterAdapter::new(
            crate::venues::common::VenueBase::new("lighter", "acc-1".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(OrderStore::new()), Arc::new(ReconcileState::new())),
            super::super::LighterNetwork::Mainnet,
            0,
            4,
            Arc::new(
                LighterSigner::new(super::super::LighterNetwork::Mainnet, 4, 0, format!("0x{}", "11".repeat(40))).unwrap(),
            ),
        )
    }

    #[test]
    fn status_mapping_covers_the_sdk_enum() {
        assert_eq!(map_order_status("in-progress", 0.0), OrderStatus::Submitted);
        assert_eq!(map_order_status("pending", 0.0), OrderStatus::Open);
        assert_eq!(map_order_status("open", 0.0), OrderStatus::Open);
        assert_eq!(map_order_status("open", 0.1), OrderStatus::PartiallyFilled);
        assert_eq!(map_order_status("filled", 0.4), OrderStatus::Filled);
        assert_eq!(map_order_status("canceled", 0.0), OrderStatus::Canceled);
        assert_eq!(
            map_order_status("canceled-post-only", 0.0),
            OrderStatus::Canceled
        );
        assert_eq!(
            map_order_status("canceled-reduce-only", 0.0),
            OrderStatus::Canceled
        );
        assert_eq!(
            map_order_status("canceled-expired", 0.0),
            OrderStatus::Expired
        );
        assert_eq!(
            map_order_status("canceled-self-trade", 0.0),
            OrderStatus::Canceled
        );
        assert_eq!(
            map_order_status("something-new", 0.0),
            OrderStatus::Unresolved
        );
    }

    #[test]
    fn error_mapping_rate_limit_and_params() {
        // 429 → RateLimited (pre-send).
        let e = map_order_error(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            r#"{"code":429,"message":"rate limited"}"#,
        );
        assert!(matches!(e, VenueError::RateLimited { .. }));
        assert!(e.pre_send());
        // 4xx param error → Rejected with the envelope message.
        let e = map_order_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"code":400,"message":"invalid param"}"#,
        );
        assert_eq!(
            e,
            VenueError::Rejected {
                code: Some(400),
                msg: "invalid param".to_string(),
            }
        );
        assert!(e.pre_send());
        // 5xx → Transport (not pre-send).
        let e = map_order_error(reqwest::StatusCode::INTERNAL_SERVER_ERROR, "boom");
        assert!(matches!(e, VenueError::Transport(_)));
        assert!(!e.pre_send());
        // NOTE: a 200 with a non-200 code in the body (e.g. 20001
        // auth missing) is NOT map_order_error's job — the HTTP
        // layer's check_code_ok (rest.rs) rejects it. See the
        // check_code_ok test there.
    }

    #[test]
    fn precision_parses_order_book_details() {
        let v = serde_json::json!({"code":200,"order_book_details":[
            {"symbol":"BTC","market_id":1,"market_type":"perp","status":"active",
             "size_decimals":5,"price_decimals":1,
             "min_base_amount":"0.00001","min_quote_amount":"10.000000"},
            {"symbol":"ETH","market_id":0,"market_type":"perp","status":"active",
             "size_decimals":4,"price_decimals":2,
             "min_base_amount":"0.001","min_quote_amount":"10.000000"},
            {"symbol":"BTC/USDC","market_id":2049,"market_type":"spot","status":"active",
             "size_decimals":5,"price_decimals":1,
             "min_base_amount":"0.00001","min_quote_amount":"10.000000"}
        ]});
        let btc = parse_precision(&v, "BTC").expect("btc");
        assert_eq!(btc.market_id, 1);
        assert_eq!(btc.size_decimals, 5);
        assert_eq!(btc.price_decimals, 1);
        assert!((btc.min_base_amount - 0.00001).abs() < 1e-12);
        let eth = parse_precision(&v, "ETH").expect("eth");
        assert_eq!(eth.market_id, 0);
        assert_eq!(eth.size_decimals, 4);
        // Spot BTC/USDC is not a perp: the place path must not use
        // it, so it does not parse for that symbol either.
        assert!(parse_precision(&v, "BTC/USDC").is_none());
        assert!(parse_precision(&v, "SOL").is_none());
    }

    #[test]
    fn send_tx_response_parses_accepted_and_rejected() {
        // Accepted: code 200 + tx hash.
        let v = serde_json::json!({"code":200,"tx_hash":"0xabc",
            "predicted_execution_time_ms":100,"volume_quota_remaining":1000});
        assert_eq!(v["code"].as_i64(), Some(200));
        assert_eq!(v["tx_hash"].as_str(), Some("0xabc"));
        // Rejected: non-200 code carries the message.
        let v = serde_json::json!({"code":400,"message":"bad nonce"});
        assert_ne!(v["code"].as_i64(), Some(200));
        assert_eq!(v["message"].as_str(), Some("bad nonce"));
    }

    #[test]
    fn order_object_parses_open_and_filled() {
        let a = test_adapter();
        let v = serde_json::json!({
            "order_index": 12345, "client_order_index": 987,
            "order_id": "12345", "client_order_id": "987",
            "market_index": 1, "market_symbol": "BTC",
            "owner_account_index": 0,
            "initial_base_amount": "0.4", "price": "60000.1",
            "remaining_base_amount": "0.4",
            "filled_base_amount": "0", "filled_quote_amount": "0",
            "is_ask": false, "base_size": 40000, "base_price": 600001,
            "side": "buy", "type": "limit", "time_in_force": "good-till-time",
            "reduce_only": false, "trigger_price": "0", "order_expiry": 1795875105487i64,
            "status": "open", "trigger_status": "na", "trigger_time": 0,
            "created_at": 1795874665516i64, "updated_at": 1795874665516i64,
            "timestamp": 1795874665516i64
        });
        let info = a.parse_order_object(&v, "0xabc");
        assert_eq!(info.order_id, "12345");
        assert_eq!(info.client_order_id, "0xabc");
        assert_eq!(info.symbol, "BTC");
        assert_eq!(info.side, "buy");
        assert_eq!(info.order_type, "limit");
        assert_eq!(info.status, OrderStatus::Open);
        assert!((info.quantity - 0.4).abs() < 1e-9);
        assert!((info.price.unwrap() - 60000.1).abs() < 1e-9);
        assert_eq!(info.created_at, 1795874665516);
        // Partially filled: status open + filled > 0.
        let mut p = v.clone();
        p["filled_base_amount"] = serde_json::json!("0.1");
        p["filled_quote_amount"] = serde_json::json!("6000.01");
        p["remaining_base_amount"] = serde_json::json!("0.3");
        let pi = a.parse_order_object(&p, "0xabc");
        assert_eq!(pi.status, OrderStatus::PartiallyFilled);
        assert!((pi.filled_quantity - 0.1).abs() < 1e-9);
        assert!((pi.average_fill_price.unwrap() - 60000.1).abs() < 1e-9);
        // Filled + canceled-expired.
        let mut f = v.clone();
        f["status"] = serde_json::json!("filled");
        f["filled_base_amount"] = serde_json::json!("0.4");
        assert_eq!(
            a.parse_order_object(&f, "0xabc").status,
            OrderStatus::Filled
        );
        let mut e = v.clone();
        e["status"] = serde_json::json!("canceled-expired");
        assert_eq!(
            a.parse_order_object(&e, "0xabc").status,
            OrderStatus::Expired
        );
        // Trigger order: type stop-loss → trigger + tpsl sl.
        let mut t = v.clone();
        t["type"] = serde_json::json!("stop-loss");
        t["trigger_price"] = serde_json::json!("59000");
        let ti = a.parse_order_object(&t, "0xabc");
        assert_eq!(ti.order_type, "trigger");
        assert_eq!(ti.tpsl.as_deref(), Some("sl"));
        assert_eq!(ti.trigger_px, Some(59000.0));
    }

    #[test]
    fn trade_row_maps_to_fill_without_fee() {
        let a = test_adapter();
        // Shape mirrors the real /api/v1/trades row (verified live
        // 2026-11-28): maker_fee is an int whose unit is not
        // verified, so the fill carries no fee.
        let f = serde_json::json!({
            "trade_id": 43012776435i64, "trade_id_str": "43012776435",
            "type": "trade", "market_id": 0, "market_symbol": "ETH",
            "size": "0.6665", "price": "1642.54", "usd_amount": "1094.752910",
            "ask_id": 281478468348065i64, "bid_id": 562946342340445i64,
            "ask_account_id": 722270, "bid_account_id": 281474976618239i64,
            "is_maker_ask": false, "timestamp": 1795874665516i64,
            "taker_fee": null, "maker_fee": 34,
            "ask_client_id": 14680776553i64, "bid_client_id": 45631881249461i64
        });
        let info = OrderInfo {
            order_id: "562946342340445".to_string(),
            client_order_id: "0xabc".to_string(),
            exchange_id: "lighter".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "ETH".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Filled,
            price: Some(1642.54),
            quantity: 0.6665,
            filled_quantity: 0.6665,
            remaining_quantity: 0.0,
            average_fill_price: Some(1642.54),
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".to_string(),
            created_at: 1795874665516,
            updated_at: 1795874665516,
            reduce_only: false,
            is_position_tpsl: false,
        };
        let t = parse_trade(&f, &info);
        assert_eq!(t.trade_id, "43012776435");
        assert_eq!(t.order_id, "562946342340445");
        assert_eq!(t.client_order_id, "0xabc");
        assert_eq!(t.side, "buy");
        assert!((t.price - 1642.54).abs() < 1e-9);
        assert!((t.quantity - 0.6665).abs() < 1e-9);
        assert_eq!(t.fee, None);
        assert_eq!(t.timestamp, 1795874665516);
        let _ = a;
    }

    #[test]
    fn to_ms_normalizes_units() {
        assert_eq!(to_ms(1795874665680164), 1795874665680); // µs
        assert_eq!(to_ms(1795874665516), 1795874665516); // ms
        assert_eq!(to_ms(1795874665), 1795874665000); // s
    }

    #[test]
    fn min_base_amount_compares_unscaled_quantity() {
        // ETH min_base_amount is 0.001 (unscaled); 0.0005 must fail even
        // though its scaled base_amount (5 with size_decimals=4) > 0.001.
        assert!(check_min_base_amount(0.0005, 0.001).is_err());
        assert!(check_min_base_amount(0.001, 0.001).is_ok());
        assert!(check_min_base_amount(0.01, 0.001).is_ok());
    }

    #[test]
    fn order_object_falls_back_to_market_index_when_symbol_missing() {
        let a = test_adapter();
        a.symbols.lock().unwrap().insert(7, "SOL".to_string());
        let v = serde_json::json!({
            "order_index": 55,
            "market_index": 7,
            "initial_base_amount": "1.0",
            "remaining_base_amount": "1.0",
            "filled_base_amount": "0",
            "filled_quote_amount": "0",
            "price": "150.0",
            "is_ask": false,
            "type": "limit",
            "time_in_force": "good-till-time",
            "status": "open",
            "timestamp": 1795874665516i64
        });
        let info = a.parse_order_object(&v, "0xabc");
        assert_eq!(info.symbol, "SOL");
    }

    #[test]
    fn monotonic_nonce_progression_and_invalid_nonce_detection() {
        assert_eq!(next_monotonic_nonce(10, None), 10);
        // Server mempool lag returns 10 again after we sent 10 → must advance to 11.
        assert_eq!(next_monotonic_nonce(10, Some(10)), 11);
        // Server lags further (returns 9) → still advances to 11.
        assert_eq!(next_monotonic_nonce(9, Some(10)), 11);
        // Server jumped ahead to 15 → use 15.
        assert_eq!(next_monotonic_nonce(15, Some(10)), 15);
        // Invalid nonce detection triggers reset (by code 21104 or message).
        assert!(is_invalid_nonce_err(&VenueError::Rejected {
            code: Some(21104),
            msg: "invalid nonce".to_string(),
        }));
        assert!(is_invalid_nonce_err(&VenueError::Rejected {
            code: Some(21104),
            msg: "nonce error".to_string(),
        }));
        assert!(!is_invalid_nonce_err(&VenueError::Rejected {
            code: Some(400),
            msg: "insufficient margin".to_string(),
        }));
    }

    #[test]
    fn order_object_correlates_client_order_index_when_cloid_empty() {
        let a = test_adapter();
        let cloid = "0x00112233445566778899aabbccddeeff";
        let cidx = sign::cloid_to_client_order_index(cloid).expect("cidx");
        a.remember_client_index(cidx, cloid);
        let v = serde_json::json!({
            "order_index": 777,
            "client_order_index": cidx,
            "client_order_id": cidx.to_string(),
            "market_index": 1,
            "market_symbol": "BTC",
            "initial_base_amount": "0.5",
            "remaining_base_amount": "0.5",
            "filled_base_amount": "0",
            "filled_quote_amount": "0",
            "price": "60000.0",
            "is_ask": false,
            "type": "limit",
            "time_in_force": "good-till-time",
            "status": "open",
            "timestamp": 1795874665516i64
        });
        let info = a.parse_order_object(&v, "");
        assert_eq!(info.client_order_id, cloid);
        assert_eq!(info.order_id, "777");
        // Also works with string-encoded client_order_index.
        let mut vs = v.clone();
        vs["client_order_index"] = serde_json::json!(cidx.to_string());
        assert_eq!(a.parse_order_object(&vs, "").client_order_id, cloid);
    }

    #[test]
    fn resolve_lighter_trigger_handles_market_protection_and_limit() {
        let mk = |tpsl, trigger_px, limit_px, is_ask, trigger_is_market, price_decimals| {
            resolve_lighter_trigger(&LighterTriggerSpec {
                tpsl,
                req_order_type: "trigger",
                trigger_px,
                limit_px,
                is_ask,
                trigger_is_market,
                price_decimals,
                slippage_bps: None,
            })
        };
        // Sell stop-loss market: -5% protection price, 28d expiry.
        let (ot, tif, exp, px) = mk(Some("sl"), 60_000.0, None, true, true, 1).unwrap();
        assert_eq!(ot, ORDER_TYPE_STOP_LOSS);
        assert_eq!(tif, TIF_IOC);
        assert_eq!(exp, ORDER_EXPIRY_GTT);
        assert!((px - 57_000.0).abs() < 1e-9);
        // Buy take-profit limit: uses explicit limit price.
        let (ot, tif, exp, px) = mk(Some("tp"), 55_000.0, Some(55_100.5), false, false, 1).unwrap();
        assert_eq!(ot, ORDER_TYPE_TAKE_PROFIT_LIMIT);
        assert_eq!(tif, TIF_GTT);
        assert_eq!(exp, ORDER_EXPIRY_GTT);
        assert!((px - 55_100.5).abs() < 1e-9);
        // Missing or invalid tpsl must be rejected explicitly (no silent default to SL).
        assert!(mk(None, 60_000.0, None, true, true, 1).is_err());
        assert!(mk(Some("bad"), 60_000.0, None, true, true, 1).is_err());
        // Directional alignment: buy limit floors (100.09 -> 100.0), sell market floors (99.99 -> 99.9).
        let (_, _, _, buy_lim_px) = mk(Some("tp"), 100.0, Some(100.09), false, false, 1).unwrap();
        assert!((buy_lim_px - 100.0).abs() < 1e-9);
        let (_, _, _, buy_mkt_px) = mk(Some("sl"), 100.01, None, false, true, 1).unwrap();
        // 100.01 * 1.05 = 105.0105 -> buy market ceils to 105.1
        assert!((buy_mkt_px - 105.1).abs() < 1e-9);
    }

    mod nonce_prop_tests {
        use super::*;
        use proptest::prelude::*;
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Clone, Debug)]
        enum NonceOp {
            Success,
            InvalidNonceReset(i64),
            UnknownTransport,
            PreSendRejected,
        }

        fn arb_op() -> impl Strategy<Value = NonceOp> {
            prop_oneof![
                5 => Just(NonceOp::Success),
                2 => (0i64..50i64).prop_map(NonceOp::InvalidNonceReset),
                2 => Just(NonceOp::UnknownTransport),
                2 => Just(NonceOp::PreSendRejected),
            ]
        }

        proptest! {
            #[test]
            fn prop_lighter_nonce_monotonic_and_zero_rest_on_warm_path(
                init_chain_nonce in 0i64..100_000i64,
                ops in prop::collection::vec(arb_op(), 1..40),
            ) {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let mut cached: Option<i64> = None;
                    let mut chain_nonce = init_chain_nonce;
                    let fetches = AtomicUsize::new(0);
                    let mut expected_fetches = 0usize;
                    let mut prev_consumed: Option<i64> = None;

                    for op in ops {
                        let was_cold = cached.is_none();
                        let cur_chain = chain_nonce;
                        let n = allocate_nonce_with(cached, || {
                            fetches.fetch_add(1, Ordering::SeqCst);
                            async move { Ok(cur_chain) }
                        })
                        .await
                        .unwrap();

                        if was_cold {
                            expected_fetches += 1;
                            prop_assert_eq!(n, cur_chain);
                        } else {
                            prop_assert_eq!(n, cached.unwrap() + 1);
                        }
                        if let Some(prev) = prev_consumed {
                            prop_assert!(n > prev || was_cold, "nonce regressed without reset: prev={prev}, n={n}");
                        }

                        match op {
                            NonceOp::Success => {
                                cached = Some(n);
                                prev_consumed = Some(n);
                                chain_nonce = chain_nonce.max(n + 1);
                            }
                            NonceOp::UnknownTransport => {
                                // Non-pre_send transport failure still records nonce to avoid reuse.
                                cached = Some(n);
                                prev_consumed = Some(n);
                                chain_nonce = chain_nonce.max(n + 1);
                            }
                            NonceOp::PreSendRejected => {
                                // Pre-send rejection never reached the exchange: do NOT advance
                                // `cached`, so the unconsumed nonce is reused on the next attempt.
                            }
                            NonceOp::InvalidNonceReset(bump) => {
                                cached = None;
                                prev_consumed = Some(n);
                                chain_nonce = chain_nonce.max(n + 1) + bump;
                            }
                        }
                    }
                    prop_assert_eq!(fetches.load(Ordering::SeqCst), expected_fetches);
                    Ok(())
                })?;
            }

            #[test]
            fn prop_lighter_consecutive_successes_always_fetch_once(
                init_chain_nonce in 0i64..100_000i64,
                count in 1usize..30usize,
            ) {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let mut cached: Option<i64> = None;
                    let fetches = AtomicUsize::new(0);
                    let mut issued = Vec::with_capacity(count);
                    for _ in 0..count {
                        let n = allocate_nonce_with(cached, || {
                            fetches.fetch_add(1, Ordering::SeqCst);
                            async move { Ok(init_chain_nonce) }
                        })
                        .await
                        .unwrap();
                        cached = Some(n);
                        issued.push(n);
                    }
                    prop_assert_eq!(fetches.load(Ordering::SeqCst), 1);
                    for w in issued.windows(2) {
                        prop_assert_eq!(w[1], w[0] + 1);
                    }
                    Ok(())
                })?;
            }

            #[test]
            fn prop_lighter_prewarm_nonce_first_order_exact_and_zero_rest(
                fetched in 1i64..1_000_000i64,
                n_orders in 1usize..20usize,
                key_salt in 1u64..100_000u64,
            ) {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let key = (999_000u64 + key_salt, key_salt, 99);
                    last_nonces().lock().unwrap().remove(&key);

                    // Prewarm sets `fetched - 1` when absent.
                    prop_assert!(prewarm_nonce_if_absent(key, fetched));
                    // Second prewarm MUST NOT overwrite an existing/in-flight entry.
                    prop_assert!(!prewarm_nonce_if_absent(key, fetched + 500));

                    let fetches = AtomicUsize::new(0);
                    for i in 0..n_orders {
                        let last = last_nonces().lock().unwrap().get(&key).copied();
                        let allocated = allocate_nonce_with(last, || {
                            fetches.fetch_add(1, Ordering::SeqCst);
                            async move { Ok(-1i64) }
                        })
                        .await
                        .unwrap();
                        prop_assert_eq!(allocated, fetched + i as i64);
                        last_nonces().lock().unwrap().insert(key, allocated);
                    }
                    prop_assert_eq!(fetches.load(Ordering::SeqCst), 0);
                    last_nonces().lock().unwrap().remove(&key);
                    Ok(())
                })?;
            }
        }

        #[test]
        fn parse_all_precisions_filters_active_perps_only() {
            let v = serde_json::json!({
                "order_book_details": [
                    {"symbol": "BTC", "market_id": 1, "market_type": "perp", "status": "active", "size_decimals": 4, "price_decimals": 1, "min_base_amount": "0.001"},
                    {"symbol": "ETH", "market_id": 0, "market_type": "perp", "status": "active", "size_decimals": 3, "price_decimals": 2, "min_base_amount": "0.01"},
                    {"symbol": "BTC/USDC", "market_id": 2049, "market_type": "spot", "status": "active", "size_decimals": 4, "price_decimals": 1, "min_base_amount": "0.001"},
                    {"symbol": "OLD", "market_id": 9, "market_type": "perp", "status": "inactive", "size_decimals": 2, "price_decimals": 2, "min_base_amount": "1"},
                    {"symbol": "BAD_DEC", "market_id": 10, "market_type": "perp", "status": "active", "size_decimals": 29, "price_decimals": 2, "min_base_amount": "1"},
                    {"symbol": "BAD_PDEC", "market_id": 11, "market_type": "perp", "status": "active", "size_decimals": 2, "price_decimals": 29, "min_base_amount": "1"}
                ]
            });
            let rows = parse_all_precisions(&v);
            assert_eq!(rows.len(), 2);
            assert!(rows.iter().any(|(s, p)| s == "BTC" && p.market_id == 1 && p.size_decimals == 4));
            assert!(rows.iter().any(|(s, p)| s == "ETH" && p.market_id == 0 && p.price_decimals == 2));
            assert!(resolve_lighter_trigger(&LighterTriggerSpec { tpsl: Some("sl"), req_order_type: "trigger", trigger_px: 100.0, limit_px: None, is_ask: true, trigger_is_market: true, price_decimals: 29, slippage_bps: None }).is_err());
        }

        #[test]
        fn resolve_lighter_trigger_falls_back_on_non_finite_limit_px() {
            for bad in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
                let (_, _, _, exec_px) = resolve_lighter_trigger(&LighterTriggerSpec {
                    tpsl: Some("sl"),
                    req_order_type: "trigger",
                    trigger_px: 100.0,
                    limit_px: Some(bad),
                    is_ask: false,
                    trigger_is_market: false,
                    price_decimals: 2,
                    slippage_bps: None,
                })
                .expect("should fall back to trigger_px");
                assert!((exec_px - 100.0).abs() < 1e-9);
            }
        }
    }

    #[test]
    fn parse_order_object_resolves_string_encoded_market_index_and_market_id() {
        let adapter = test_adapter();
        {
            let mut syms = adapter.symbols.lock().unwrap();
            syms.insert(1, "BTC".to_string());
            syms.insert(2, "ETH".to_string());
        }
        let by_index = serde_json::json!({
            "order_index": 1001,
            "client_order_index": 123,
            "market_symbol": "",
            "market_index": "1",
            "is_ask": false,
            "price": "100.0",
            "initial_base_amount": "1.0",
            "filled_base_amount": "0.0",
            "status": "open"
        });
        let info1 = adapter.parse_order_object(&by_index, "cloid-1");
        assert_eq!(info1.symbol, "BTC");

        let by_id = serde_json::json!({
            "order_index": 1002,
            "client_order_index": 124,
            "market_id": "2",
            "is_ask": true,
            "price": "200.0",
            "initial_base_amount": "1.0",
            "filled_base_amount": "0.0",
            "status": "open"
        });
        let info2 = adapter.parse_order_object(&by_id, "cloid-2");
        assert_eq!(info2.symbol, "ETH");

        // Null primary market_index must fall back to market_id, and string order_index must parse.
        let null_primary = serde_json::json!({
            "order_index": "998877",
            "client_order_index": 125,
            "market_index": null,
            "market_id": "2",
            "is_ask": false,
            "price": "205.0",
            "initial_base_amount": "1.0",
            "filled_base_amount": "0.0",
            "status": "open"
        });
        let info3 = adapter.parse_order_object(&null_primary, "cloid-3");
        assert_eq!(info3.symbol, "ETH");
        assert_eq!(info3.order_id, "998877");
    }

    #[test]
    fn parse_lighter_position_funding_handles_units_market_filter_and_cursor() {
        let payload = serde_json::json!({
            "code": 200,
            "position_fundings": [
                {"timestamp": 1_700_003_600, "market_id": "1", "funding_id": 101, "change": "1.25"},
                {"timestamp": "1700007200000", "market_id": 1, "funding_id": "102", "change": -0.5},
                {"timestamp": 1_700_003_600, "market_id": 2, "funding_id": 103, "change": "99.0"},
                {"timestamp": 1_699_999_000, "market_id": 1, "funding_id": 100, "change": "50.0"},
                {"timestamp": 1_700_003_600, "market_id": 1, "funding_id": 104, "change": "NaN"}
            ],
            "next_cursor": "cur-2"
        });
        let (rows, cursor, min_ts) =
            super::parse_lighter_position_funding(&payload, 1, "BTC", 1_700_000_000_000);
        assert_eq!(cursor.as_deref(), Some("cur-2"));
        assert_eq!(min_ts, Some(1_699_999_000_000));
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].0, Some(101));
        assert_eq!(rows[0].1.ts_ms, 1_700_003_600_000);
        assert_eq!(rows[1].0, Some(102));
        assert_eq!(rows[1].1.ts_ms, 1_700_007_200_000);
        let sum: f64 = rows.iter().map(|(_, p)| p.amount_usd).sum();
        assert!((sum - 0.75).abs() < 1e-12);
    }

    #[test]
    fn resolve_margin_mode_preserves_isolated_and_defaults_cross() {
        let iso = crate::venues::common::test_support::test_pos("BTC", "long", 1.0, 100.0, 100.0);
        let mut iso_pos = iso.clone();
        iso_pos.is_isolated = Some(true);
        let mut cross_pos = iso.clone();
        cross_pos.symbol = "ETH".to_string();
        cross_pos.is_isolated = Some(false);
        let positions = vec![iso_pos, cross_pos];
        assert_eq!(LighterAdapter::resolve_margin_mode_for_symbol(&positions, "BTC"), 1);
        assert_eq!(LighterAdapter::resolve_margin_mode_for_symbol(&positions, "btc"), 1);
        assert_eq!(LighterAdapter::resolve_margin_mode_for_symbol(&positions, "ETH"), 0);
        assert_eq!(LighterAdapter::resolve_margin_mode_for_symbol(&positions, "SOL"), 0);
    }

    #[test]
    fn cancel_tx_rejected_confirmed_gone_requires_explicit_terminal_status() {
        let make_info = |status: OrderStatus| crate::core::types::OrderInfo {
            order_id: "123".to_string(),
            client_order_id: "cloid-1".to_string(),
            exchange_id: "lighter".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(100.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: "manual".to_string(),
            created_at: 0,
            updated_at: 0,
        };

        assert!(LighterAdapter::is_cancel_tx_rejected_confirmed_gone(&Ok(
            make_info(OrderStatus::Canceled)
        )));
        assert!(LighterAdapter::is_cancel_tx_rejected_confirmed_gone(&Ok(
            make_info(OrderStatus::Filled)
        )));
        assert!(!LighterAdapter::is_cancel_tx_rejected_confirmed_gone(&Ok(
            make_info(OrderStatus::Open)
        )));
        assert!(!LighterAdapter::is_cancel_tx_rejected_confirmed_gone(&Err(
            VenueError::rejected(format!(
                "order lookup failed: {}",
                crate::core::error::UNKNOWN_OID
            ))
        )));
        assert!(!LighterAdapter::is_cancel_tx_rejected_confirmed_gone(&Err(
            VenueError::transport("timeout")
        )));
    }

    #[test]
    fn map_order_error_classifies_409_425_unknown_and_preserves_4xx_status_code() {
        let e409 = map_order_error(reqwest::StatusCode::CONFLICT, r#"{"message":"conflict"}"#);
        assert!(matches!(e409, VenueError::UnknownOutcome(_)), "got {e409:?}");
        let e425 = map_order_error(reqwest::StatusCode::TOO_EARLY, r#"{"message":"too early"}"#);
        assert!(matches!(e425, VenueError::UnknownOutcome(_)), "got {e425:?}");
        let e400 = map_order_error(reqwest::StatusCode::BAD_REQUEST, r#"{"message":"bad"}"#);
        assert!(
            matches!(e400, VenueError::Rejected { code: Some(400), .. }),
            "got {e400:?}"
        );
    }
}
