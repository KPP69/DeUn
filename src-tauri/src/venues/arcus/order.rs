//! Arcus order methods (Scheme 1 / Ed25519): POST /v1/placeOrder,
//! POST /v1/cancelOrder, GET /v1/openOrders, /v1/order/{id},
//! /v1/fills. Reads are address-only (no signature); writes sign
//! the canonical JSON payload and carry it in the headers.
//! `capabilities().trading` is true (enabled by user order 2026-11-28).
//!
//! Tick tiers live on the market row: the adapter fetches
//! `/v1/markets?market=` per symbol (60s TTL cache) and the
//! place path aligns the price to the tier tick before signing.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rust_decimal::prelude::ToPrimitive;
use rust_decimal::Decimal;
use serde_json::{json, Value};

use super::sign;
use super::{ArcusAdapter, ARCUS_REST_URL};
use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};
use crate::core::precision::to_decimal;
use crate::core::types::{Order, OrderInfo, OrderRequest, OrderStatus, TradeInfo};
use crate::core::util::f64_from;
use crate::venues::common::{format_decimal, id_str, to_ms};

/// Market row cache TTL (keeps mark_price fresh for the 10% deviation guard).
const MARKET_CACHE_TTL: Duration = Duration::from_secs(60);

/// One tick tier from `GET /v1/markets` (`tickTiers`): prices up
/// to `up_to_price` use this `tick`. The last tier has no
/// `up_to_price` (open-ended).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TickTier {
    pub up_to_price: Option<f64>,
    pub tick: f64,
}

/// Parse the `tickTiers` array of one market row. Returns the
/// tiers in wire order (ascending price).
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
                    if f > 0.0 {
                        Some(f)
                    } else {
                        None
                    }
                }),
                tick,
            })
        })
        .collect()
}

/// The tick a price must be a multiple of: the first tier whose
/// `up_to_price` covers it, else the open-ended last tier.
/// `None` when the market carries no tiers at all (order §四.12:
/// take no tier — refuse to place, never guess a tick).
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

/// Directionally align a price to a multiple of `tick` in `Decimal` math
/// (no `f64` round-trip drift):
/// - taker (`ioc` / `market`): buys round UP (`ceil`), sells round DOWN (`floor`) to cross.
/// - maker (`limit` / `post_only`): buys round DOWN (`floor`), sells round UP (`ceil`) to stay passive.
pub fn align_price_decimal(price: f64, tick: f64, is_buy: bool, is_taker: bool) -> Decimal {
    crate::venues::common::align_price_directional(price, tick, is_buy, is_taker)
}

/// Exact conversion `Decimal` price → integer ticks (order §5: the signed
/// `p` is `price ÷ tickSize` with no remainder). Keeping `Decimal` through
/// this conversion avoids `f64` round-trip drift after tier alignment.
pub fn to_ticks_decimal(p: Decimal, tick_size: f64) -> Result<i64, String> {
    let t = to_decimal(tick_size);
    if t <= Decimal::ZERO {
        return Err("tick 必须大于 0".to_string());
    }
    let ticks = p
        .checked_div(t)
        .ok_or_else(|| format!("tick 数超出范围：{p} / {tick_size}"))?;
    if ticks.fract() != Decimal::ZERO {
        return Err(format!("价格 {p} 不是 tick {tick_size} 的倍数"));
    }
    ticks
        .to_i64()
        .ok_or_else(|| format!("tick 数超出范围：{p} / {tick_size}"))
}

/// Convert a price already aligned to `tier_tick` into signed Arcus wire ticks
/// (`p = price / market_tick_size`). Never falls back to dividing by `tier_tick`,
/// which would corrupt the signed wire `p` on non-multiple higher tick tiers.
pub fn to_ticks_for_tier(p: Decimal, _tier_tick: f64, market_tick_size: f64) -> Result<i64, String> {
    to_ticks_decimal(p, market_tick_size)
}

/// Returns `true` iff `cloid` is a valid Arcus wire `clientId` (`0x`/`0X` prefix
/// followed by 1..=64 ASCII hex chars), matching what canonical signing includes in `"c"`.
fn is_valid_arcus_cloid(cloid: &str) -> bool {
    let Some(hex) = cloid.strip_prefix("0x").or_else(|| cloid.strip_prefix("0X")) else {
        return false;
    };
    !hex.is_empty() && hex.len() <= 64 && hex.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Validate an optional Arcus `client_order_id`: empty omits `clientId`,
/// `0x`/`0X` + 1..=64 ASCII hex chars are lowercased and sent, anything else
/// (including UUIDs that canonical signing omits) is rejected pre-send.
pub fn validate_arcus_cloid(cloid: &str) -> Result<Option<String>, String> {
    if cloid.is_empty() {
        return Ok(None);
    }
    if is_valid_arcus_cloid(cloid) {
        return Ok(Some(cloid.to_ascii_lowercase()));
    }
    Err(format!(
        "不支持的 Arcus client_order_id 格式：{cloid}（仅支持 0x + 1..=64 位十六进制）"
    ))
}

/// Exact conversion size → integer quantums (`q` = size ÷
/// stepSize with no remainder).
pub fn to_quantums(size: f64, step_size: f64) -> Result<i64, String> {
    if !size.is_finite() || !step_size.is_finite() {
        return Err("数量与 step 必须为有限数值".to_string());
    }
    let s = to_decimal(size);
    let t = to_decimal(step_size);
    if s <= Decimal::ZERO {
        return Err("数量必须大于 0".to_string());
    }
    if t <= Decimal::ZERO {
        return Err("step 必须大于 0".to_string());
    }
    let q = s.checked_div(t).ok_or_else(|| {
        format!(
            "quantum 数超出范围：{} / {}",
            crate::core::util::fmt_price_or_qty(size),
            crate::core::util::fmt_price_or_qty(step_size)
        )
    })?;
    if q <= Decimal::ZERO {
        return Err("数量过小，低于最小步长".to_string());
    }
    if q.fract() != Decimal::ZERO {
        return Err(format!(
            "数量 {} 不是 step {} 的倍数",
            crate::core::util::fmt_price_or_qty(size),
            crate::core::util::fmt_price_or_qty(step_size)
        ));
    }
    q.to_i64().ok_or_else(|| {
        format!(
            "quantum 数超出范围：{} / {}",
            crate::core::util::fmt_price_or_qty(size),
            crate::core::util::fmt_price_or_qty(step_size)
        )
    })
}

/// Arcus order status → our `OrderStatus`. `filled` is the
/// filled quantity (used to catch an OPEN row that already
/// filled part). Unknown strings → Unresolved.
pub fn map_order_status(s: &str, filled: f64) -> OrderStatus {
    match s {
        "PENDING" => OrderStatus::Pending,
        "ACK" => OrderStatus::Submitted,
        "OPEN" | "UNTRIGGERED" | "TPSL_PLACED" | "TPSL_TRIGGERED" | "CANCEL_PENDING" => {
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
        | "CANCEL_ALL_ACKNOWLEDGED" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        "ERROR" => OrderStatus::Failed,
        _ => OrderStatus::Unresolved,
    }
}

/// Arcus order error → `VenueError` (order §五.14). The body is
/// a `generic-error` (`{error, code?}`) or a rate-limit body
/// (`{error: "rate limited", reason, retryAfterMs}`). Unknown
/// order is HTTP 404 on `GET /v1/order` or a
/// `rejectionReason` of `ORDER_NOT_FOUND` — both map to the
/// UNKNOWN_OID sentinel so reconcile counts strikes.
fn map_order_error_inner(
    status: reqwest::StatusCode,
    body: &str,
    map_404_to_unknown_oid: bool,
) -> VenueError {
    let v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    let inner = v.get("order").filter(|o| o.is_object());
    let err_str = v["error"]
        .as_str()
        .or_else(|| inner.and_then(|o| o["error"].as_str()))
        .unwrap_or("");
    let message_str = v["message"]
        .as_str()
        .or_else(|| inner.and_then(|o| o["message"].as_str()))
        .unwrap_or("");
    let raw_msg = if !err_str.is_empty() {
        err_str
    } else {
        message_str
    };
    let raw_reason = v["rejectionReason"]
        .as_str()
        .or_else(|| v["rejectReason"].as_str())
        .or_else(|| inner.and_then(|o| o["rejectionReason"].as_str()))
        .or_else(|| inner.and_then(|o| o["rejectReason"].as_str()))
        .unwrap_or("");
    if raw_reason == "ORDER_NOT_FOUND" || raw_msg == "ORDER_NOT_FOUND" {
        return VenueError::rejected(UNKNOWN_OID.to_string());
    }
    if raw_reason == "FILL_WILL_EXCEED_TRADING_BOUND"
        || err_str.contains("FILL_WILL_EXCEED_TRADING_BOUND")
        || message_str.contains("FILL_WILL_EXCEED_TRADING_BOUND")
    {
        return VenueError::Rejected {
            code: None,
            msg: "超出 Arcus 盘后交易价格限制（FILL_WILL_EXCEED_TRADING_BOUND）".to_string(),
        };
    }
    if map_404_to_unknown_oid && status.as_u16() == 404 {
        return VenueError::rejected(UNKNOWN_OID.to_string());
    }
    let msg = if raw_msg.is_empty() {
        String::new()
    } else {
        crate::venues::common::sanitize_http_error_body(raw_msg, 200)
    };
    let reason = if raw_reason.is_empty() {
        String::new()
    } else {
        crate::venues::common::sanitize_http_error_body(raw_reason, 200)
    };
    if status.is_success() {
        let detail = if !reason.is_empty() {
            reason
        } else if !msg.is_empty() {
            msg
        } else if let Some(st) = v.get("order").unwrap_or(&v)["status"].as_str() {
            crate::venues::common::sanitize_http_error_body(st, 200)
        } else {
            crate::venues::common::sanitize_http_error_body(body, 200)
        };
        let err_code = v
            .get("code")
            .and_then(|c| c.as_i64().or_else(|| c.as_str().and_then(|s| s.parse::<i64>().ok())));
        let detail_lower = detail.to_ascii_lowercase();
        if matches!(err_code, Some(418 | 429))
            || detail_lower.contains("rate limit")
            || detail_lower.contains("rate_limit")
            || detail_lower.contains("ratelimit")
            || detail_lower.contains("too many requests")
        {
            let rl_code = if err_code == Some(418)
                || crate::core::error::contains_code_token(&detail_lower, "418")
            {
                418
            } else {
                429
            };
            return VenueError::RateLimited {
                code: Some(rl_code),
                msg: detail,
            };
        }
        return VenueError::Rejected {
            code: None,
            msg: detail,
        };
    }
    match status.as_u16() {
        418 | 429 => VenueError::RateLimited {
            code: Some(i64::from(status.as_u16())),
            msg: if msg.is_empty() {
                "请求过于频繁".to_string()
            } else {
                msg
            },
        },
        408 => VenueError::UnknownOutcome(format!(
            "Arcus 接口请求超时 HTTP 408：{}",
            if msg.is_empty() {
                crate::venues::common::sanitize_http_error_body(body, 200)
            } else {
                msg
            }
        )),
        409 | 425 => VenueError::UnknownOutcome(format!(
            "Arcus 接口返回不确定状态 HTTP {}：{}",
            status.as_u16(),
            if msg.is_empty() {
                crate::venues::common::sanitize_http_error_body(body, 200)
            } else {
                msg
            }
        )),
        _ if status.is_client_error() => VenueError::Rejected {
            code: Some(i64::from(status.as_u16())),
            msg: if !reason.is_empty() && msg.is_empty() {
                reason.to_string()
            } else if msg.is_empty() {
                crate::venues::common::sanitize_http_error_body(body, 200)
            } else {
                msg
            },
        },
        _ => VenueError::transport(format!("Arcus 接口返回 HTTP {status}")),
    }
}

/// Error mapper for order query and cancel paths where HTTP 404 means the order
/// does not exist (`UNKNOWN_OID`).
pub fn map_order_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    map_order_error_inner(status, body, true)
}

/// Error mapper for order placement / leverage paths where HTTP 404 must NOT be
/// collapsed into `UNKNOWN_OID`.
/// Pure predicate for Arcus's 10% mark-price deviation guard:
/// non-`reduce_only` orders deviating >10% from `mark_price` are rejected;
/// `reduce_only` orders are ALWAYS exempt so emergency closes cannot be blocked.
pub fn exceeds_arcus_mark_deviation(rounded: f64, mark_price: f64, reduce_only: bool) -> bool {
    !reduce_only && mark_price > 0.0 && (rounded - mark_price).abs() / mark_price > 0.10
}

pub(crate) fn map_place_order_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    map_order_error_inner(status, body, false)
}

/// One market's order precision, from `GET /v1/markets?market=`.
/// Cached on the adapter for the session (tiers are static).
#[derive(Debug, Clone)]
pub(crate) struct MarketRow {
    pub market_id: u64,
    pub tick_size: f64,
    pub step_size: f64,
    pub min_notional: f64,
    pub tick_tiers: Vec<TickTier>,
    pub mark_price: f64,
}

/// Parse the market row for `symbol` out of a `/v1/markets`
/// response. `None` when the market is absent or unusable.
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
        min_notional: f64_from(&m["minOrderNotional"]),
        tick_tiers: parse_tick_tiers(m),
        mark_price: f64_from(&m["markPrice"]),
    })
}

/// Parse every valid market row from a bulk `GET /v1/markets` response for
/// `connect()` prewarming.
pub(crate) fn parse_all_market_rows(v: &Value) -> Vec<(String, MarketRow)> {
    let Some(list) = v.get("markets").and_then(|m| m.as_array()) else {
        return Vec::new();
    };
    list.iter()
        .filter_map(|m| {
            let sym = m.get("marketDisplayName").and_then(|s| s.as_str())?;
            let market_id = m.get("marketId").and_then(|n| n.as_u64()).unwrap_or(0);
            let tick_size = f64_from(&m["tickSize"]);
            let step_size = f64_from(&m["stepSize"]);
            if sym.is_empty() || market_id == 0 || tick_size <= 0.0 || step_size <= 0.0 {
                return None;
            }
            Some((
                sym.to_string(),
                MarketRow {
                    market_id,
                    tick_size,
                    step_size,
                    min_notional: f64_from(&m["minOrderNotional"]),
                    tick_tiers: parse_tick_tiers(m),
                    mark_price: f64_from(&m["markPrice"]),
                },
            ))
        })
        .collect()
}

/// The canonical order type from an order object's `type` +
/// `timeInForce` + trigger fields. FOK has no canonical kind — it reads as ioc.
fn order_type_of(v: &Value) -> String {
    let raw_type = v["type"].as_str().unwrap_or("");
    let trigger_px = {
        let tp = f64_from(&v["triggerPrice"]);
        if tp > 0.0 { tp } else { f64_from(&v["stopPrice"]) }
    };
    let has_trigger = trigger_px > 0.0
        || parse_arcus_tpsl(v).is_some()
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
    let non_empty = |k: &str| v[k].as_str().map(str::trim).filter(|s| !s.is_empty());
    let tt = non_empty("tpslType")
        .or_else(|| non_empty("triggerType"))
        .or_else(|| non_empty("tpsl"))
        .or_else(|| non_empty("type"))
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

struct PreparedTpslLeg {
    side: i64,
    side_str: &'static str,
    tif: i64,
    order_type: &'static str,
    time_in_force: &'static str,
    rounded_dec: Decimal,
    trigger_dec: Decimal,
    p: i64,
    tpsl: &'static str,
    cloid: String,
}

struct PositionTpslEntrySpec<'a> {
    market_id: u64,
    side_str: &'a str,
    order_type: &'a str,
    rounded_dec: Decimal,
    trigger_dec: Decimal,
    tpsl: &'a str,
    time_in_force: &'a str,
    good_til_us: i64,
    cloid: &'a str,
}

fn build_position_tpsl_order_entry(spec: &PositionTpslEntrySpec<'_>) -> Value {
    let tpsl_type = if spec.tpsl == "tp" { "TAKE_PROFIT" } else { "STOP_LOSS" };
    let mut order_obj = json!({
        "marketId": spec.market_id,
        "orderSide": spec.side_str,
        "orderType": spec.order_type,
        "quantity": "0",
        "price": format_decimal(spec.rounded_dec),
        "stopPrice": format_decimal(spec.trigger_dec),
        "tpslType": tpsl_type,
        "isPositionTPSL": true,
        "timeInForce": spec.time_in_force,
        "goodTilTime": spec.good_til_us.to_string(),
        "reduceOnly": true,
    });
    if is_valid_arcus_cloid(spec.cloid) {
        order_obj["clientId"] = json!(spec.cloid.to_ascii_lowercase());
    }
    order_obj
}

struct CanonicalOrderPayload<'a> {
    address: &'a str,
    market_id: u64,
    side: i64,
    tif: i64,
    p: i64,
    q: i64,
    reduce_only: bool,
    cloid: &'a str,
    ts_ns: i64,
    good_til_us: i64,
}

fn check_batch_tpsl_leg(leg: &Value) -> VenueResult<()> {
    let inner = leg.get("order").unwrap_or(leg);
    if leg.get("success").and_then(|b| b.as_bool()) == Some(false)
        || inner.get("success").and_then(|b| b.as_bool()) == Some(false)
    {
        return Err(map_place_order_error(
            reqwest::StatusCode::BAD_REQUEST,
            &leg.to_string(),
        ));
    }
    let has_non_empty = |obj: &Value, key: &str| match obj.get(key) {
        None | Some(Value::Null) | Some(Value::Bool(false)) => false,
        Some(Value::Number(n)) => {
            !(n.as_i64() == Some(0) || n.as_u64() == Some(0) || n.as_f64() == Some(0.0))
        }
        Some(Value::String(s)) => !s.trim().is_empty(),
        Some(Value::Array(a)) => !a.is_empty(),
        Some(Value::Object(m)) => !m.is_empty(),
        Some(Value::Bool(true)) => true,
    };
    for key in ["error", "rejectReason", "rejectionReason"] {
        if has_non_empty(leg, key) || has_non_empty(inner, key) {
            return Err(map_place_order_error(
                reqwest::StatusCode::BAD_REQUEST,
                &leg.to_string(),
            ));
        }
    }
    if let Some(st) = inner
        .get("status")
        .or_else(|| leg.get("status"))
        .and_then(|s| s.as_str())
    {
        if matches!(
            st.to_ascii_uppercase().as_str(),
            "REJECTED" | "ERROR" | "FAILED" | "MARGIN_CANCELED"
        ) {
            return Err(map_place_order_error(
                reqwest::StatusCode::BAD_REQUEST,
                &leg.to_string(),
            ));
        }
    }
    Ok(())
}

fn parse_batch_tpsl_first_response(v: &Value) -> VenueResult<&Value> {
    let first = if let Some(arr) = v
        .get("responses")
        .or_else(|| v.get("orders"))
        .or_else(|| v.get("results"))
        .and_then(|r| r.as_array())
    {
        arr.first()
            .ok_or_else(|| map_place_order_error(reqwest::StatusCode::BAD_REQUEST, &v.to_string()))?
    } else {
        v
    };
    check_batch_tpsl_leg(first)?;
    Ok(first)
}

enum BatchTpslPairOutcome<'a> {
    BothOk(&'a Value, &'a Value),
    Partial {
        succeeded_idx: usize,
        succeeded_leg: &'a Value,
        failed_err: VenueError,
    },
}

fn inspect_batch_tpsl_pair_responses(v: &Value) -> VenueResult<BatchTpslPairOutcome<'_>> {
    let arr = v
        .get("responses")
        .or_else(|| v.get("orders"))
        .or_else(|| v.get("results"))
        .and_then(|x| x.as_array())
        .filter(|a| a.len() >= 2)
        .ok_or_else(|| {
            VenueError::UnknownOutcome("Arcus batchPlaceOrders 返回结果不足 2 条".to_string())
        })?;
    match (check_batch_tpsl_leg(&arr[0]), check_batch_tpsl_leg(&arr[1])) {
        (Ok(()), Ok(())) => Ok(BatchTpslPairOutcome::BothOk(&arr[0], &arr[1])),
        (Ok(()), Err(failed_err)) => Ok(BatchTpslPairOutcome::Partial {
            succeeded_idx: 0,
            succeeded_leg: &arr[0],
            failed_err,
        }),
        (Err(failed_err), Ok(())) => Ok(BatchTpslPairOutcome::Partial {
            succeeded_idx: 1,
            succeeded_leg: &arr[1],
            failed_err,
        }),
        (Err(first_err), Err(_)) => Err(first_err),
    }
}

fn extract_batch_leg_cancel_id(leg: &Value, fallback_cloid: &str) -> Option<String> {
    let inner = leg.get("order").unwrap_or(leg);
    let oid = id_str(&inner["orderId"]);
    if !oid.is_empty() {
        return Some(oid);
    }
    if let Some(c) = inner["clientId"]
        .as_str()
        .or_else(|| inner["clientOrderId"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(c.to_string());
    }
    let fb = fallback_cloid.trim();
    if !fb.is_empty() {
        Some(fb.to_string())
    } else {
        None
    }
}

#[cfg(test)]
fn parse_batch_tpsl_pair_responses(v: &Value) -> VenueResult<(&Value, &Value)> {
    match inspect_batch_tpsl_pair_responses(v)? {
        BatchTpslPairOutcome::BothOk(sl, tp) => Ok((sl, tp)),
        BatchTpslPairOutcome::Partial { failed_err, .. } => Err(failed_err),
    }
}

fn merge_arcus_open_order_values(active: Vec<Value>, untriggered: Vec<Value>) -> Vec<Value> {
    let mut seen = std::collections::HashSet::<String>::new();
    let mut out = Vec::with_capacity(active.len() + untriggered.len());
    for item in active.into_iter().chain(untriggered) {
        let inner = item.get("order").unwrap_or(&item);
        let oid = id_str(&inner["orderId"]);
        let key = if !oid.is_empty() {
            format!("oid:{oid}")
        } else {
            let cid = inner["clientId"].as_str().unwrap_or("");
            if !cid.is_empty() {
                format!("cid:{}", cid.to_ascii_lowercase())
            } else {
                String::new()
            }
        };
        if key.is_empty() || seen.insert(key) {
            out.push(item);
        }
    }
    out
}

async fn market_row_swr_with_freshness<F, Fut>(
    markets: &super::MarketCache,
    refreshing: &Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    symbol: &str,
    fetch: F,
) -> VenueResult<(Arc<MarketRow>, bool)>
where
    F: FnOnce(String) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = VenueResult<MarketRow>> + Send + 'static,
{
    let cached = markets
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(symbol)
        .map(|(row, fetched_at)| (Arc::clone(row), fetched_at.elapsed() >= MARKET_CACHE_TTL));
    if let Some((row, stale)) = cached {
        if stale {
            let should_spawn = refreshing
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(symbol.to_string());
            if should_spawn {
                let cache = Arc::clone(markets);
                let inflight = Arc::clone(refreshing);
                let sym = symbol.to_string();
                tokio::spawn(async move {
                    if let Ok(fresh) = fetch(sym.clone()).await {
                        cache
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(sym.clone(), (Arc::new(fresh), Instant::now()));
                    }
                    inflight.lock().unwrap_or_else(|e| e.into_inner()).remove(&sym);
                });
            }
        }
        return Ok((row, !stale));
    }
    let row = Arc::new(fetch(symbol.to_string()).await?);
    markets
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(symbol.to_string(), (Arc::clone(&row), Instant::now()));
    Ok((row, true))
}

#[cfg(test)]
async fn market_row_swr<F, Fut>(
    markets: &super::MarketCache,
    refreshing: &Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
    symbol: &str,
    fetch: F,
) -> VenueResult<Arc<MarketRow>>
where
    F: FnOnce(String) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = VenueResult<MarketRow>> + Send + 'static,
{
    Ok(market_row_swr_with_freshness(markets, refreshing, symbol, fetch).await?.0)
}

async fn await_arcus_cancel_settle<'a>(
    orders: &crate::store::orders::OrderStore,
    account_id: &str,
    cloid: Option<&str>,
    notify: Option<&'a tokio::sync::Notify>,
    mut wake: Option<&mut std::pin::Pin<Box<tokio::sync::futures::Notified<'a>>>>,
    max_wait: Duration,
) {
    let Some(c) = cloid else {
        tokio::time::sleep(max_wait).await;
        return;
    };
    if orders
        .get_for_account(account_id, c)
        .is_some_and(|o| o.status.is_terminal())
    {
        return;
    }
    let Some(notify) = notify else {
        tokio::time::sleep(max_wait).await;
        return;
    };
    let deadline = Instant::now() + max_wait;
    while Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        let woke = if let Some(w) = wake.as_mut() {
            let res = tokio::time::timeout(remaining, w.as_mut()).await.is_ok();
            if res {
                w.set(notify.notified());
                w.as_mut().enable();
            }
            res
        } else {
            tokio::time::timeout(remaining, notify.notified())
                .await
                .is_ok()
        };
        if orders
            .get_for_account(account_id, c)
            .is_some_and(|o| o.status.is_terminal())
        {
            return;
        }
        if !woke {
            break;
        }
    }
}

fn align_order_price_for_market(
    market: &MarketRow,
    price: f64,
    is_buy: bool,
    is_taker: bool,
) -> VenueResult<(f64, Decimal, f64)> {
    let tick = tick_for_price(&market.tick_tiers, price)
        .ok_or_else(|| VenueError::rejected("无法下单：该标的无可用 tick 档位".to_string()))?;
    let rounded_dec = align_price_decimal(price, tick, is_buy, is_taker);
    let rounded = rounded_dec.to_f64().unwrap_or(0.0);
    if rounded <= 0.0 {
        return Err(VenueError::rejected(
            "归整后价格不大于 0，无法下单".to_string(),
        ));
    }
    Ok((tick, rounded_dec, rounded))
}

impl ArcusAdapter {
    /// The market row for `symbol` (Stale-While-Revalidate, 60s TTL):
    /// returns cached specs immediately with 0 blocking REST even past TTL,
    /// refreshing asynchronously via a per-symbol single-flight task.
    pub(crate) async fn market_row(&self, symbol: &str) -> VenueResult<Arc<MarketRow>> {
        Ok(self.market_row_with_freshness_priority(symbol, false).await?.0)
    }

    pub(crate) async fn market_row_risk_reducing(&self, symbol: &str) -> VenueResult<Arc<MarketRow>> {
        Ok(self.market_row_with_freshness_priority(symbol, true).await?.0)
    }

    async fn fetch_market_row(
        http: &reqwest::Client,
        cool_down: &crate::venues::common::CoolDown,
        sym: &str,
        risk_reducing: bool,
    ) -> VenueResult<MarketRow> {
        let v = crate::venues::common::get_json_with_cooldown_priority(
            http,
            &format!("{ARCUS_REST_URL}/v1/markets?market={sym}"),
            cool_down,
            "Arcus",
            false,
            risk_reducing,
        )
        .await?;
        parse_market_row(&v, sym).ok_or_else(|| {
            VenueError::rejected(format!("无法下单：标的 {sym} 未在 Arcus 上线"))
        })
    }

    async fn market_row_with_freshness_priority(
        &self,
        symbol: &str,
        risk_reducing: bool,
    ) -> VenueResult<(Arc<MarketRow>, bool)> {
        let http = self.http();
        let cool_down = self.cool_down.clone();
        market_row_swr_with_freshness(&self.markets, &self.markets_refreshing, symbol, move |sym| {
            let http = http.clone();
            let cool_down = cool_down.clone();
            async move { Self::fetch_market_row(&http, &cool_down, &sym, risk_reducing).await }
        })
        .await
    }

    async fn refresh_market_row_sync(&self, symbol: &str) -> VenueResult<Arc<MarketRow>> {
        let http = self.http();
        let row = Arc::new(Self::fetch_market_row(&http, &self.cool_down, symbol, false).await?);
        self.markets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(symbol.to_string(), (Arc::clone(&row), Instant::now()));
        Ok(row)
    }

    /// The signed canonical payload for a place (op 1). Pure: the
    /// caller supplies the timestamp and goodTilTime, so the exact
    /// bytes are testable.
    fn canonical_order_msg(op: i64, payload: &CanonicalOrderPayload<'_>) -> String {
        let mut pairs: Vec<(&str, Value)> = vec![
            ("ad", json!(payload.address.to_lowercase())),
            ("ai", json!(0)),
            ("ct", json!(payload.ts_ns)),
            ("g", json!(payload.good_til_us * 1000)),
            ("m", json!(payload.market_id)),
            ("op", json!(op)),
            ("p", json!(payload.p)),
            ("q", json!(payload.q)),
            ("r", json!(if payload.reduce_only { 1 } else { 0 })),
            ("s", json!(payload.side)),
            ("t", json!(payload.tif)),
            ("v", json!(1)),
        ];
        if is_valid_arcus_cloid(payload.cloid) {
            pairs.push(("c", json!(payload.cloid.to_ascii_lowercase())));
        }
        sign::canonical_json(&pairs)
    }

    fn place_canonical(payload: &CanonicalOrderPayload<'_>) -> String {
        Self::canonical_order_msg(1, payload)
    }

    /// The signed canonical payload for a `positionTpsl` batch place (`op = 4`).
    /// Uses flat keys (`q = 0`, `r = 1`, `op = 4`) matching Arcus Scheme 1 without nested `os`.
    fn batch_tpsl_canonical(payload: &CanonicalOrderPayload<'_>) -> String {
        Self::canonical_order_msg(
            4,
            &CanonicalOrderPayload {
                q: 0,
                reduce_only: true,
                ..*payload
            },
        )
    }

    /// POST /v1/placeOrder (op 1): tick-rounded, exact ticks and
    /// quantums. A 202 (ACK) has no status → Submitted; a 200
    /// carries the definitive status.
    /// Atomically submit a paired `(SL, TP)` `positionTpsl` batch on Arcus.
    /// Each order is individually signed with `op = 4` and carries its own
    /// `address`/`accountIndex`/`timestamp`/`signature`; `X-Signature` matches `orders[0]`.
    fn prepare_tpsl_leg(
        market: &MarketRow,
        req: &OrderRequest,
        default_tpsl: &'static str,
    ) -> VenueResult<PreparedTpslLeg> {
        let (side, side_str) = match req.side.as_str() {
            "buy" => (0i64, "BUY"),
            "sell" => (1i64, "SELL"),
            _ => return Err(VenueError::rejected(format!("不支持的下单方向：{}", req.side))),
        };
        let trigger_px = req
            .trigger_px
            .filter(|p| p.is_finite() && *p > 0.0)
            .ok_or_else(|| VenueError::rejected("触发价必须大于 0"))?;
        let is_market = req.trigger_is_market.or(req.is_market).unwrap_or(true);
        let tpsl = match req.tpsl.as_deref() {
            Some(s) if s.eq_ignore_ascii_case("tp") => "tp",
            Some(s) if s.eq_ignore_ascii_case("sl") => "sl",
            None => default_tpsl,
            Some(other) => {
                return Err(VenueError::rejected(format!(
                    "不支持的 tpsl 类型：{other}（仅支持 tp 或 sl）"
                )));
            }
        };
        let exec_px = if is_market {
            crate::venues::common::market_trigger_exec_price(
                trigger_px,
                side == 0,
                req.trigger_slippage_bps,
            )
        } else {
            req.price.filter(|p| p.is_finite() && *p > 0.0).unwrap_or(trigger_px)
        };
        let trig_tick = tick_for_price(&market.tick_tiers, trigger_px)
            .ok_or_else(|| VenueError::rejected("无法下单：该标的无可用 tick 档位"))?;
        let exec_tick = tick_for_price(&market.tick_tiers, exec_px)
            .ok_or_else(|| VenueError::rejected("无法下单：该标的无可用 tick 档位"))?;
        let trigger_dec = crate::core::precision::align_trigger_price(
            to_decimal(trigger_px),
            to_decimal(trig_tick),
            side == 0,
            tpsl,
        );
        let rounded_dec = align_price_decimal(exec_px, exec_tick, side == 0, is_market);
        if rounded_dec <= Decimal::ZERO {
            return Err(VenueError::rejected("归整后价格不大于 0，无法下单"));
        }
        let p = to_ticks_for_tier(rounded_dec, exec_tick, market.tick_size)
            .map_err(VenueError::rejected)?;
        let _ = to_ticks_for_tier(trigger_dec, trig_tick, market.tick_size)
            .map_err(VenueError::rejected)?;
        let (tif, order_type, time_in_force) = if is_market {
            (2i64, "MARKET", "IOC")
        } else {
            (0i64, "LIMIT", "GTT")
        };
        let raw_cloid = req.client_order_id.clone().unwrap_or_default();
        let cloid = validate_arcus_cloid(&raw_cloid)
            .map_err(VenueError::rejected)?
            .unwrap_or_default();
        Ok(PreparedTpslLeg {
            side,
            side_str,
            tif,
            order_type,
            time_in_force,
            rounded_dec,
            trigger_dec,
            p,
            tpsl,
            cloid,
        })
    }

    fn sign_tpsl_entry(
        &self,
        market_id: u64,
        leg: &PreparedTpslLeg,
        ts: i64,
        good_til: i64,
    ) -> (String, Value) {
        let msg = Self::batch_tpsl_canonical(&CanonicalOrderPayload {
            address: &self.address,
            market_id,
            side: leg.side,
            tif: leg.tif,
            p: leg.p,
            q: 0,
            reduce_only: true,
            cloid: &leg.cloid,
            ts_ns: ts,
            good_til_us: good_til,
        });
        let sig = self.signer.sign_hex(msg.as_bytes());
        let mut obj = build_position_tpsl_order_entry(&PositionTpslEntrySpec {
            market_id,
            side_str: leg.side_str,
            order_type: leg.order_type,
            rounded_dec: leg.rounded_dec,
            trigger_dec: leg.trigger_dec,
            tpsl: leg.tpsl,
            time_in_force: leg.time_in_force,
            good_til_us: good_til,
            cloid: &leg.cloid,
        });
        if let Some(m) = obj.as_object_mut() {
            m.insert("address".into(), json!(self.address));
            m.insert("accountIndex".into(), json!(0));
            m.insert("timestamp".into(), json!(ts));
            m.insert("signature".into(), json!(sig));
        }
        (msg, obj)
    }

    fn finalize_tpsl_order(
        &self,
        resp: &Value,
        req: &OrderRequest,
        leg: &PreparedTpslLeg,
        ts: i64,
    ) -> Order {
        let mut info = self.parse_place_response(
            resp,
            req,
            leg.rounded_dec.to_f64().unwrap_or(0.0),
            ts,
            &leg.cloid,
        );
        info.trigger_px = Some(leg.trigger_dec.to_f64().unwrap_or(0.0));
        info.tpsl = Some(leg.tpsl.to_string());
        info.reduce_only = true;
        info.is_position_tpsl = true;
        Order::from(&info)
    }

    pub(crate) async fn place_tpsl_pair_arcus(
        &self,
        sl: OrderRequest,
        tp: OrderRequest,
    ) -> VenueResult<(Order, Order)> {
        self.check_cool_risk_reducing()?;
        if sl.symbol != tp.symbol {
            return Err(VenueError::rejected("positionTpsl 配对保护单标的必须一致"));
        }
        let market = self.market_row_risk_reducing(&sl.symbol).await?;
        let sl_p = Self::prepare_tpsl_leg(&market, &sl, "sl")?;
        let tp_p = Self::prepare_tpsl_leg(&market, &tp, "tp")?;
        let (ts, v) = {
            let _write_guard = self.write_lock.lock().await;
            let ts = sign::now_ns();
            let good_til = sign::good_til_us();
            let (sl_msg, sl_obj) = self.sign_tpsl_entry(market.market_id, &sl_p, ts, good_til);
            let (_tp_msg, tp_obj) = self.sign_tpsl_entry(market.market_id, &tp_p, ts, good_til);
            let body = json!({
                "address": self.address,
                "accountIndex": 0,
                "grouping": "positionTpsl",
                "timestamp": ts,
                "orders": [sl_obj, tp_obj],
            });
            let body_str = serde_json::to_string(&body)
                .map_err(|e| VenueError::rejected(format!("配对保护单请求构造失败：{e}")))?;
            let v = if let Some(waiter) =
                self.try_enqueue_ws_post("batchPlaceOrders", &sl_msg, &body_str, ts)?
            {
                drop(_write_guard);
                self.await_ws_post("batchPlaceOrders", waiter).await?
            } else {
                self.signed_post("/v1/batchPlaceOrders", &sl_msg, &body_str, ts)
                    .await?
            };
            (ts, v)
        };
        let (sl_resp, tp_resp) = match inspect_batch_tpsl_pair_responses(&v)? {
            BatchTpslPairOutcome::BothOk(sl_r, tp_r) => (sl_r, tp_r),
            BatchTpslPairOutcome::Partial {
                succeeded_idx,
                succeeded_leg,
                failed_err,
            } => {
                let (succeeded_label, fallback_cloid) = if succeeded_idx == 0 {
                    ("SL", sl_p.cloid.as_str())
                } else {
                    ("TP", tp_p.cloid.as_str())
                };
                let Some(cancel_target) =
                    extract_batch_leg_cancel_id(succeeded_leg, fallback_cloid)
                else {
                    return Err(VenueError::UnknownOutcome(format!(
                        "Arcus positionTpsl 配对单部分失败（{failed_err}），且成功侧（{succeeded_label}）缺少可撤单 ID"
                    )));
                };
                return match self.cancel_order_arcus(&cancel_target, &sl.symbol).await {
                    Ok(()) => Err(VenueError::rejected(format!(
                        "Arcus positionTpsl 配对单部分失败，已自动撤销成功侧（{succeeded_label} {cancel_target}）：{failed_err}"
                    ))),
                    Err(cancel_err) => Err(VenueError::UnknownOutcome(format!(
                        "Arcus positionTpsl 配对单部分失败（{failed_err}），自动撤销成功侧（{succeeded_label} {cancel_target}）失败：{cancel_err}"
                    ))),
                };
            }
        };
        Ok((
            self.finalize_tpsl_order(sl_resp, &sl, &sl_p, ts),
            self.finalize_tpsl_order(tp_resp, &tp, &tp_p, ts),
        ))
    }

    pub(crate) async fn place_order_arcus(&self, req: OrderRequest) -> VenueResult<Order> {
        if req.reduce_only {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        let (side, side_str) = match req.side.as_str() {
            "buy" => (0i64, "BUY"),
            "sell" => (1i64, "SELL"),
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
        if req.trigger_px.is_some() {
            let market = self
                .market_row_with_freshness_priority(&req.symbol, req.reduce_only)
                .await?
                .0;
            let leg = Self::prepare_tpsl_leg(&market, &req, "sl")?;
            let (ts, v) = {
                let _write_guard = self.write_lock.lock().await;
                let ts = sign::now_ns();
                let good_til = sign::good_til_us();
                let (msg, order_obj) = self.sign_tpsl_entry(market.market_id, &leg, ts, good_til);
                let body = json!({
                    "address": self.address,
                    "accountIndex": 0,
                    "grouping": "positionTpsl",
                    "timestamp": ts,
                    "orders": [order_obj],
                });
                let body_str = serde_json::to_string(&body)
                    .map_err(|e| VenueError::rejected(format!("触发单请求构造失败：{e}")))?;
                let v = if let Some(waiter) =
                    self.try_enqueue_ws_post("batchPlaceOrders", &msg, &body_str, ts)?
                {
                    drop(_write_guard);
                    self.await_ws_post("batchPlaceOrders", waiter).await?
                } else {
                    self.signed_post("/v1/batchPlaceOrders", &msg, &body_str, ts)
                        .await?
                };
                (ts, v)
            };
            let first = parse_batch_tpsl_first_response(&v)?;
            return Ok(self.finalize_tpsl_order(first, &req, &leg, ts));
        }
        let (tif, order_type, time_in_force) = match req.order_type.as_str() {
            "limit" => (0i64, "LIMIT", "GTT"),
            "ioc" => (2i64, "LIMIT", "IOC"),
            "post_only" => (3i64, "LIMIT", "ALO"),
            "market" => (2i64, "MARKET", "IOC"),
            other => return Err(VenueError::rejected(format!("不支持的订单类型：{other}"))),
        };
        let price = req
            .price
            .filter(|p| p.is_finite() && *p > 0.0)
            .ok_or_else(|| VenueError::rejected("下单必须有大于 0 的价格".to_string()))?;
        let (mut market, mut mark_fresh) = self
            .market_row_with_freshness_priority(&req.symbol, req.reduce_only)
            .await?;
        let is_taker = matches!(req.order_type.as_str(), "ioc" | "market");
        let (mut tick, mut rounded_dec, mut rounded) =
            align_order_price_for_market(&market, price, side == 0, is_taker)?;
        if exceeds_arcus_mark_deviation(rounded, market.mark_price, req.reduce_only) {
            if !mark_fresh {
                if let Ok(fresh) = self.refresh_market_row_sync(&req.symbol).await {
                    market = fresh;
                    mark_fresh = true;
                    (tick, rounded_dec, rounded) =
                        align_order_price_for_market(&market, price, side == 0, is_taker)?;
                }
            }
            if !mark_fresh {
                return Err(VenueError::rejected(
                    "归整后价格偏离缓存标记价超过 10%，且实时标记价刷新失败，已拒绝下单".to_string(),
                ));
            }
            if exceeds_arcus_mark_deviation(rounded, market.mark_price, req.reduce_only) {
                return Err(VenueError::rejected(
                    "归整后价格偏离标记价超过 10%，无法下单".to_string(),
                ));
            }
        }
        if !req.reduce_only && market.min_notional > 0.0 {
            let notional = rounded_dec
                .checked_mul(to_decimal(req.quantity))
                .ok_or_else(|| VenueError::rejected("订单名义价值计算溢出".to_string()))?;
            if notional < to_decimal(market.min_notional) {
                return Err(VenueError::rejected(format!(
                    "订单名义价值低于该标的最小值 ${}",
                    market.min_notional
                )));
            }
        }
        let p = to_ticks_for_tier(rounded_dec, tick, market.tick_size)
            .map_err(VenueError::rejected)?;
        let q = to_quantums(req.quantity, market.step_size).map_err(VenueError::rejected)?;
        let raw_cloid = req.client_order_id.clone().unwrap_or_default();
        let validated_cloid = validate_arcus_cloid(&raw_cloid).map_err(VenueError::rejected)?;
        let cloid = validated_cloid.clone().unwrap_or_default();
        let (ts, v) = {
            let _write_guard = self.write_lock.lock().await;
            let ts = sign::now_ns();
            let good_til = sign::good_til_us_for(if !req.reduce_only {
                req.expires_after_ms
            } else {
                None
            });
            let msg = Self::place_canonical(&CanonicalOrderPayload {
                address: &self.address,
                market_id: market.market_id,
                side,
                tif,
                p,
                q,
                reduce_only: req.reduce_only,
                cloid: &cloid,
                ts_ns: ts,
                good_til_us: good_til,
            });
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
            if let Some(ref cid) = validated_cloid {
                body["clientId"] = json!(cid);
            }
            let body_str = serde_json::to_string(&body)
                .map_err(|e| VenueError::rejected(format!("下单请求构造失败：{e}")))?;
            if let Some(waiter) = self.try_enqueue_ws_post("placeOrder", &msg, &body_str, ts)? {
                drop(_write_guard);
                let v = self.await_ws_post("placeOrder", waiter).await?;
                (ts, v)
            } else {
                // Keep `_write_guard` held across REST `signed_post` so monotonic
                // `now_ns()` timestamps reach Arcus strictly in order.
                let v = self
                    .signed_post("/v1/placeOrder", &msg, &body_str, ts)
                    .await?;
                (ts, v)
            }
        };
        Ok(Order::from(&self.parse_place_response(
            &v,
            &req,
            rounded,
            ts,
            validated_cloid.as_deref().unwrap_or(""),
        )))
    }

    /// A place response → the canonical record. A 202 ACK carries no
    /// status (Submitted); a 200 carries the definitive state.
    fn parse_place_response(
        &self,
        v: &Value,
        req: &OrderRequest,
        price: f64,
        ts_ns: i64,
        cloid: &str,
    ) -> OrderInfo {
        let v = v.get("order").unwrap_or(v);
        let status_raw = v["status"].as_str().unwrap_or("");
        let filled = f64_from(&v["filledSize"]);
        let status = if status_raw.is_empty() {
            OrderStatus::Submitted
        } else {
            map_order_status(status_raw, filled)
        };
        let avg_px = Some(f64_from(&v["averageFillPrice"]))
            .filter(|&a| a > 0.0)
            .unwrap_or_else(|| f64_from(&v["avgPrice"]));
        OrderInfo {
            order_id: id_str(&v["orderId"]),
            client_order_id: cloid.to_string(),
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
            reduce_only: req.reduce_only,
            is_position_tpsl: false,
        }
    }

    /// POST /v1/cancelOrder (op 2): exactly one of `c` (0x cloid)
    /// or `id` (numeric oid). The body carries `kind` + the same id.
    pub(crate) async fn cancel_order_arcus(&self, order_id: &str, symbol: &str) -> VenueResult<()> {
        self.check_cool_risk_reducing()?;
        if symbol.is_empty() {
            return Err(VenueError::rejected("撤单缺少标的".to_string()));
        }
        // Website orders on Arcus carry a UUID clientId alongside a 16-char hex
        // server orderId. When the store already knows the server orderId for a
        // non-0x clientId, prefer canceling by server orderId (`kind = "orderId"`).
        let trimmed = order_id.trim();
        let stored_oid = (!trimmed.starts_with("0x")
            && !trimmed.starts_with("0X")
            && !is_arcus_order_id(trimmed))
        .then(|| self.orders.get_for_account(&self.account_id, trimmed).map(|o| o.order_id))
        .flatten()
        .filter(|oid| is_arcus_order_id(oid));
        let (signed_key, kind, target_id) = if let Some(oid) = stored_oid {
            ("id", "orderId", oid)
        } else {
            match cancel_id(trimmed)? {
                CancelId::Client => (
                    "c",
                    "clientId",
                    if trimmed.starts_with("0x") || trimmed.starts_with("0X") {
                        trimmed.to_ascii_lowercase()
                    } else {
                        trimmed.to_string()
                    },
                ),
                CancelId::Order => ("id", "orderId", trimmed.to_string()),
            }
        };
        let tracked_cloid = self
            .orders
            .get_for_account(&self.account_id, trimmed)
            .or_else(|| self.orders.get_by_account_oid(&self.account_id, trimmed))
            .map(|o| o.client_order_id);
        let ws_notify = tracked_cloid.as_deref().map(|c| self.orders.notifier_for(c));
        let mut ws_wake = ws_notify.as_ref().map(|n| {
            let mut f = Box::pin(n.notified());
            f.as_mut().enable();
            f
        });

        let market = self.market_row_risk_reducing(symbol).await?;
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
            // The id field is named by `kind` ("clientId" / "orderId").
            body[kind] = json!(target_id);
            let body_str = serde_json::to_string(&body)
                .map_err(|e| VenueError::rejected(format!("撤单请求构造失败：{e}")))?;
            if let Some(waiter) = self.try_enqueue_ws_post("cancelOrder", &msg, &body_str, ts)? {
                drop(_write_guard);
                self.await_ws_post("cancelOrder", waiter).await?;
            } else {
                self.signed_post("/v1/cancelOrder", &msg, &body_str, ts)
                    .await?;
            }
        }
        // Arcus cancel may return 202 (async); wake at 0ms when private WS pushes
        // terminal state, capping fallback wait at 250ms when WS has not arrived.
        await_arcus_cancel_settle(
            &self.orders,
            &self.account_id,
            tracked_cloid.as_deref(),
            ws_notify.as_deref(),
            ws_wake.as_mut(),
            Duration::from_millis(250),
        )
        .await;
        Ok(())
    }

    /// POST /v1/setLeverage (Scheme 2 legacy signing): set target cross
    /// leverage for a market.
    pub(crate) async fn set_leverage_arcus(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.check_cool()?;
        if symbol.is_empty() {
            return Err(VenueError::rejected("设置杠杆缺少标的".to_string()));
        }
        if leverage == 0 {
            return Err(VenueError::rejected("杠杆倍数必须大于 0".to_string()));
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
            let sig = self.signer.sign_legacy_action(ts, "setLeverage", &body_json);
            if let Some(waiter) =
                self.try_enqueue_ws_post_signed("setLeverage", &body_json, ts, &sig)?
            {
                drop(_write_guard);
                self.await_ws_post("setLeverage", waiter).await?;
            } else {
                self.signed_legacy_post("/v1/setLeverage", "setLeverage", &body_json, ts)
                    .await?;
            }
        }
        Ok(())
    }

    /// One order object → the canonical record (openOrders, order,
    /// and 200 place responses share the shape).
    pub(crate) fn parse_order_object(&self, v: &Value) -> OrderInfo {
        let v = v.get("order").unwrap_or(v);
        let filled = f64_from(&v["filledSize"]);
        let qty = f64_from(&v["originalSize"]);
        let price = f64_from(&v["price"]);
        let avg_px = Some(f64_from(&v["averageFillPrice"]))
            .filter(|&a| a > 0.0)
            .unwrap_or_else(|| f64_from(&v["avgPrice"]));
        let trigger_px = Some(f64_from(&v["triggerPrice"]))
            .filter(|&p| p > 0.0)
            .or_else(|| Some(f64_from(&v["stopPrice"])).filter(|&p| p > 0.0));
        let tpsl = parse_arcus_tpsl(v);
        OrderInfo {
            order_id: id_str(&v["orderId"]),
            client_order_id: v["clientId"].as_str().unwrap_or("").to_string(),
            exchange_id: self.id.clone(),
            account_id: self.account_id.clone(),
            symbol: v["marketDisplayName"].as_str().unwrap_or("").to_string(),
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
            tpsl,
            error: None,
            origin: String::new(),
            created_at: to_ms(v["createdAt"].as_i64().unwrap_or(0)),
            updated_at: to_ms(v["updatedAt"].as_i64().unwrap_or(0)),
            reduce_only: v["reduceOnly"].as_bool().unwrap_or(false),
            is_position_tpsl: v["isPositionTPSL"].as_bool().unwrap_or(false),
        }
    }

    async fn fetch_open_order_values(&self) -> VenueResult<Vec<Value>> {
        let active_path = format!("/v1/openOrders?address={}&accountIndex=0", self.address);
        let untriggered_path = format!(
            "/v1/openOrders?address={}&accountIndex=0&status=UNTRIGGERED",
            self.address
        );
        let (active_res, untriggered_res) = tokio::join!(
            self.unsigned_get(&active_path),
            self.unsigned_get(&untriggered_path)
        );
        let active_arr = active_res?["orders"].as_array().cloned().unwrap_or_default();
        let untriggered_arr = match untriggered_res {
            Ok(v) => v["orders"].as_array().cloned().unwrap_or_default(),
            Err(VenueError::Rejected { code, ref msg })
                if code == Some(404)
                    || msg == UNKNOWN_OID
                    || msg.to_ascii_lowercase().contains("not found")
                    || msg.to_ascii_lowercase().contains("no orders") =>
            {
                tracing::debug!("[arcus] untriggered openOrders empty/404: {msg}");
                Vec::new()
            }
            Err(e) => return Err(e),
        };
        Ok(merge_arcus_open_order_values(active_arr, untriggered_arr))
    }

    /// GET /v1/openOrders (address only): merges active open orders with
    /// `status=UNTRIGGERED` position TPSL protection orders, deduplicated by `orderId`.
    pub(crate) async fn open_orders_arcus(&self) -> VenueResult<Vec<Order>> {
        self.check_cool()?;
        let merged = self.fetch_open_order_values().await?;
        Ok(merged
            .iter()
            .map(|o| Order::from(&self.parse_order_object(o)))
            .collect())
    }

    /// GET /v1/order/{oid} (address only). Accepts both numeric and hex
    /// Arcus `orderId` strings (e.g. `e394ef1516284e61`). A 404 maps to
    /// UNKNOWN_OID in `map_order_error`, so reconcile counts strikes.
    pub(crate) async fn query_order_by_id_arcus(&self, oid: &str) -> VenueResult<OrderInfo> {
        self.check_cool()?;
        let oid = oid.trim();
        if oid.is_empty() {
            return Err(VenueError::rejected(UNKNOWN_OID.to_string()));
        }
        let v = self
            .unsigned_get(&format!(
                "/v1/order/{oid}?address={}&accountIndex=0",
                self.address
            ))
            .await?;
        let mut parsed = self.parse_order_object(&v);
        if parsed.filled_quantity > 0.0 && parsed.average_fill_price.is_none() {
            let covered_vwap = |key: &str| -> Option<f64> {
                self.orders
                    .real_fill_vwap_if_covered(key, parsed.filled_quantity)
            };
            let cached_vwap = (!parsed.client_order_id.is_empty())
                .then(|| covered_vwap(&parsed.client_order_id))
                .flatten()
                .or_else(|| {
                    self.orders
                        .get_by_account_oid(&self.account_id, &parsed.order_id)
                        .and_then(|o| covered_vwap(&o.client_order_id))
                });
            if let Some(px) = cached_vwap {
                parsed.average_fill_price = Some(px);
            } else if !parsed.order_id.trim().is_empty() {
                if let Ok(Some(px)) = self
                    .fetch_fill_vwap_for_order(&parsed.order_id, &parsed.symbol)
                    .await
                {
                    parsed.average_fill_price = Some(px);
                }
            }
        }
        Ok(parsed)
    }

    async fn fetch_fills_rows(&self, symbol: &str, limit: usize) -> VenueResult<Vec<Value>> {
        let mut url = format!(
            "/v1/fills?address={}&accountIndex=0&limit={limit}",
            self.address
        );
        if !symbol.is_empty() {
            url.push_str(&format!("&market={symbol}"));
        }
        let v = self.unsigned_get(&url).await?;
        Ok(v["fills"].as_array().cloned().unwrap_or_default())
    }

    async fn fetch_fill_vwap_for_order(
        &self,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<Option<f64>> {
        let arr = self.fetch_fills_rows(symbol, 100).await?;
        let mut notional = 0.0;
        let mut qty = 0.0;
        for f in &arr {
            if !id_str(&f["orderId"]).eq_ignore_ascii_case(order_id) {
                continue;
            }
            let px = f64_from(&f["price"]);
            let sz = f64_from(&f["size"]);
            if px.is_finite() && px > 0.0 && sz.is_finite() && sz > 0.0 {
                let prod = px * sz;
                if prod.is_finite() {
                    notional += prod;
                    qty += sz;
                }
            }
        }
        Ok((qty > 0.0)
            .then_some(notional / qty)
            .filter(|v| v.is_finite() && *v > 0.0))
    }

    /// Query by cloid (or hex server orderId imported from website openOrders):
    /// resolves the exchange orderId from the store when present, or queries
    /// directly when `cloid` itself is a non-0x Arcus server orderId.
    pub(crate) async fn query_order_by_cloid_arcus(&self, cloid: &str) -> VenueResult<OrderInfo> {
        let with_cloid = |mut parsed: OrderInfo| {
            if parsed.client_order_id.is_empty() {
                parsed.client_order_id = cloid.to_string();
            }
            parsed
        };
        let stored = self.orders.get_for_account(&self.account_id, cloid);
        let known_oid = stored
            .as_ref()
            .map(|o| o.order_id.clone())
            .filter(|s| !s.is_empty())
            .or_else(|| is_arcus_order_id(cloid).then(|| cloid.to_string()));
        if let Some(oid) = known_oid {
            return self.query_order_by_id_arcus(&oid).await.map(with_cloid);
        }

        // UnknownOutcome recovery: order_id is not yet cached locally, so probe
        // Arcus active + UNTRIGGERED openOrders before ever reporting UNKNOWN_OID.
        self.check_cool()?;
        let open_rows = self.fetch_open_order_values().await?;
        if let Some(row) = open_rows.iter().find(|o| {
            o.get("order").unwrap_or(o)["clientId"]
                .as_str()
                .is_some_and(|c| c.eq_ignore_ascii_case(cloid))
        }) {
            return Ok(with_cloid(self.parse_order_object(row)));
        }

        let sym = stored.as_ref().map(|o| o.symbol.as_str()).unwrap_or("");
        let fills = self.fetch_fills_rows(sym, 50).await?;
        if let Some(found_oid) = fills
            .iter()
            .find(|f| {
                f["clientId"]
                    .as_str()
                    .is_some_and(|c| c.eq_ignore_ascii_case(cloid))
            })
            .map(|f| id_str(&f["orderId"]))
            .filter(|s| !s.is_empty())
        {
            return self.query_order_by_id_arcus(&found_oid).await.map(with_cloid);
        }

        match self.query_order_by_id_arcus(&cloid.to_ascii_lowercase()).await {
            Ok(parsed) => Ok(with_cloid(parsed)),
            Err(VenueError::Rejected { code, ref msg })
                if !matches!(code, Some(401 | 403))
                    && !crate::core::error::contains_code_token(&msg.to_ascii_lowercase(), "401")
                    && !crate::core::error::contains_code_token(&msg.to_ascii_lowercase(), "403")
                    && !msg.to_ascii_lowercase().contains("unauthorized")
                    && !msg.to_ascii_lowercase().contains("forbidden") =>
            {
                Err(VenueError::rejected(UNKNOWN_OID.to_string()))
            }
            Err(e) => Err(e),
        }
    }

    /// Query by numeric oid.
    pub(crate) async fn query_order_by_oid_arcus(&self, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_id_arcus(&oid.to_string()).await
    }

    /// GET /v1/fills (address only, this market): filter to the
    /// order by oid (numeric or hex string). Fee is a decimal string; currency is USDG.
    pub(crate) async fn query_fills_arcus(&self, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        let info = self
            .orders
            .get_for_account(&self.account_id, cloid)
            .or_else(|| self.orders.get_by_account_oid(&self.account_id, cloid))
            .ok_or_else(|| VenueError::rejected(UNKNOWN_OID.to_string()))?;
        if info.order_id.trim().is_empty() {
            return Err(VenueError::rejected("订单号为空，无法查询成交"));
        }
        let arr = self.fetch_fills_rows(&info.symbol, 100).await?;
        Ok(arr
            .iter()
            .filter(|f| id_str(&f["orderId"]).eq_ignore_ascii_case(&info.order_id))
            .map(|f| parse_fill(f, &info))
            .collect())
    }

    /// Query realized funding payments from Arcus `GET /v1/funding`
    /// (`from` uses epoch microseconds).
    pub(crate) async fn query_funding_payments_arcus(
        &self,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<crate::core::types::FundingPayment>> {
        self.check_cool()?;
        let clamped_since = since_ms.max(0);
        let since_us = clamped_since.saturating_mul(1_000);
        let sym = symbol.trim();
        let path = format!(
            "/v1/funding?address={}&accountIndex=0&market={}&from={since_us}",
            self.address, sym
        );
        let v = self.unsigned_get(&path).await?;
        Ok(parse_arcus_funding_payments(&v, sym, clamped_since))
    }
}

fn parse_flexible_ts_ms(val: &Value) -> Option<i64> {
    if let Some(n) = val.as_i64() {
        return Some(to_ms(n));
    }
    if let Some(s) = val.as_str().map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
            return Some(dt.timestamp_millis());
        }
        if let Ok(n) = s.parse::<i64>() {
            return Some(to_ms(n));
        }
    }
    None
}

/// Parse Arcus `GET /v1/funding` response into signed `FundingPayment` rows,
/// supporting `payments`, `funding`, `data`, or top-level array envelopes.
pub(crate) fn parse_arcus_funding_payments(
    v: &Value,
    symbol: &str,
    since_ms: i64,
) -> Vec<crate::core::types::FundingPayment> {
    let arr_opt = v
        .as_array()
        .or_else(|| v["payments"].as_array())
        .or_else(|| v["funding"].as_array())
        .or_else(|| v["data"].as_array());
    let Some(arr) = arr_opt else {
        return Vec::new();
    };
    let target = symbol.trim();
    if target.is_empty() {
        return Vec::new();
    }
    let mut seen_ids = std::collections::HashSet::<String>::new();
    let mut out = Vec::new();
    for row in arr {
        let market = row["market"]
            .as_str()
            .or_else(|| row["marketDisplayName"].as_str())
            .unwrap_or("")
            .trim();
        if !market.eq_ignore_ascii_case(target) {
            continue;
        }
        let Some(ts_ms) = parse_flexible_ts_ms(&row["time"])
            .or_else(|| parse_flexible_ts_ms(&row["timestamp"]))
        else {
            continue;
        };
        if ts_ms < since_ms {
            continue;
        }
        let amount_usd = crate::core::util::parse_finite_f64(&row["amount"])
            .or_else(|| crate::core::util::parse_finite_f64(&row["payment"]))
            .or_else(|| crate::core::util::parse_finite_f64(&row["funding"]));
        let Some(amount_usd) = amount_usd else {
            continue;
        };
        let id = id_str(&row["id"]);
        if !id.is_empty() && !seen_ids.insert(id) {
            continue;
        }
        out.push(crate::core::types::FundingPayment {
            symbol: market.to_string(),
            amount_usd,
            ts_ms,
        });
    }
    out
}

/// One fills row → the canonical fill.
fn parse_fill(f: &Value, info: &OrderInfo) -> TradeInfo {
    TradeInfo {
        trade_id: id_str(&f["tradeId"]),
        exchange_id: info.exchange_id.clone(),
        order_id: id_str(&f["orderId"]),
        client_order_id: info.client_order_id.clone(),
        account_id: info.account_id.clone(),
        symbol: f["marketDisplayName"].as_str().unwrap_or("").to_string(),
        side: f["side"].as_str().unwrap_or("").to_ascii_lowercase(),
        price: f64_from(&f["price"]),
        quantity: f64_from(&f["size"]),
        fee: Some(f64_from(&f["fee"])),
        fee_currency: Some("USDG".to_string()),
        timestamp: to_ms(f["createdAt"].as_i64().unwrap_or(0)),
    }
}

/// A cancel target: exactly one of a client id (`0x…`) or a
/// numeric server order id.
enum CancelId {
    Client,
    Order,
}

/// Arcus server `orderId` is either a non-empty decimal integer
/// (e.g. `12345`) or an 8..=64-char hex string without `0x`
/// (e.g. `e394ef1516284e61`). Short non-numeric strings like `"abc"` are rejected.
fn is_arcus_order_id(order_id: &str) -> bool {
    let s = order_id.trim();
    if s.is_empty() || s.starts_with("0x") || s.starts_with("0X") || s.len() > 64 {
        return false;
    }
    s.chars().all(|c| c.is_ascii_digit())
        || (s.len() >= 8 && s.chars().all(|c| c.is_ascii_hexdigit()))
}

/// Standard 36-char UUID (`8-4-4-4-12` hex with hyphens), used by Arcus
/// website as `clientId` (e.g. `732e6442-abaf-458b-b48e-3e7fcfcab00b`).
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
        Err(VenueError::rejected(format!(
            "无法识别的订单号：{order_id}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tiers() -> Vec<TickTier> {
        // The live BTC-USD ladder (verified 2026-11-28).
        let v = serde_json::json!({"tickTiers": [
            {"upToPrice": "500000", "tick": "0.1"},
            {"upToPrice": "1000000", "tick": "0.2"},
            {"upToPrice": "2000000", "tick": "0.5"},
            {"upToPrice": "5000000", "tick": "1"},
            {"upToPrice": "10000000", "tick": "2"},
            {"tick": "5"}
        ]});
        parse_tick_tiers(&v)
    }

    #[test]
    fn cancel_id_accepts_hex_and_decimal_order_ids() {
        assert!(matches!(cancel_id("0xabcdef123456"), Ok(CancelId::Client)));
        assert!(matches!(cancel_id("e394ef1516284e61"), Ok(CancelId::Order)));
        assert!(matches!(cancel_id("123456789"), Ok(CancelId::Order)));
        assert!(cancel_id("").is_err());
        assert!(cancel_id("not-hex!").is_err());
    }

    #[test]
    fn tick_tiers_select_by_price_band() {
        let t = tiers();
        assert_eq!(t.len(), 6);
        // Band edges: at the boundary the lower (first matching)
        // tier wins.
        assert_eq!(tick_for_price(&t, 100_000.0), Some(0.1));
        assert_eq!(tick_for_price(&t, 500_000.0), Some(0.1));
        assert_eq!(tick_for_price(&t, 500_000.1), Some(0.2));
        assert_eq!(tick_for_price(&t, 1_500_000.0), Some(0.5));
        assert_eq!(tick_for_price(&t, 10_000_000.0), Some(2.0));
        // Above every upToPrice → the open-ended last tier.
        assert_eq!(tick_for_price(&t, 12_000_000.0), Some(5.0));
    }

    #[test]
    fn tick_tiers_missing_means_no_tier() {
        assert_eq!(tick_for_price(&[], 100.0), None);
        let v = serde_json::json!({"tickTiers": [{"upToPrice": "10", "tick": "0"}]});
        assert_eq!(tick_for_price(&parse_tick_tiers(&v), 5.0), None);
    }

    #[test]
    fn align_price_decimal_is_directional() {
        // Maker / passive (limit, post_only): buys floor, sells ceil.
        assert_eq!(align_price_decimal(60000.06, 0.1, true, false), to_decimal(60000.0));
        assert_eq!(align_price_decimal(60000.04, 0.1, false, false), to_decimal(60000.1));
        assert_eq!(align_price_decimal(1_500_000.3, 0.5, true, false), to_decimal(1_500_000.0));
        assert_eq!(align_price_decimal(1_500_000.3, 0.5, false, false), to_decimal(1_500_000.5));
        // Taker (ioc, market): buys ceil, sells floor (crosses spread).
        assert_eq!(align_price_decimal(60000.01, 0.1, true, true), to_decimal(60000.1));
        assert_eq!(align_price_decimal(60000.09, 0.1, false, true), to_decimal(60000.0));
        assert_eq!(align_price_decimal(1_500_000.1, 0.5, true, true), to_decimal(1_500_000.5));
        assert_eq!(align_price_decimal(1_500_000.4, 0.5, false, true), to_decimal(1_500_000.0));
        // Already a multiple: unchanged in all modes.
        assert_eq!(align_price_decimal(60000.2, 0.2, true, false), to_decimal(60000.2));
        assert_eq!(align_price_decimal(60000.2, 0.2, false, true), to_decimal(60000.2));
        // Decimal pipeline avoids f64 round-trip drift into to_ticks_decimal.
        let aligned = align_price_decimal(500_000.15, 0.2, true, true);
        assert_eq!(to_ticks_decimal(aligned, 0.1), Ok(5_000_002));
    }

    #[test]
    fn to_ticks_decimal_and_quantums_require_exact_multiples() {
        assert_eq!(to_ticks_decimal(to_decimal(60000.2), 0.1), Ok(600002));
        assert!(to_ticks_decimal(to_decimal(60000.25), 0.1).is_err());
        assert_eq!(to_quantums(0.001, 0.00000001), Ok(100000));
        assert!(to_quantums(0.0010000001, 0.00000001).is_err());
    }

    #[test]
    fn to_ticks_for_tier_enforces_market_tick_size_wire_invariant() {
        // Multiple tier tick (0.2 over base 0.1) preserves p * market_tick_size == price.
        let aligned_mult = align_price_decimal(500_000.15, 0.2, true, true);
        let p = to_ticks_for_tier(aligned_mult, 0.2, 0.1).expect("exact multiple");
        assert_eq!(p, 5_000_002);
        assert_eq!(Decimal::from(p) * to_decimal(0.1), aligned_mult);
        // Non-multiple tier tick (0.25 over base 0.1) must be rejected pre-send
        // instead of dividing by tier_tick and corrupting signed wire `p`.
        let aligned_non_mult = align_price_decimal(60_000.2, 0.25, true, true);
        assert_eq!(aligned_non_mult, to_decimal(60_000.25));
        assert!(to_ticks_decimal(aligned_non_mult, 0.1).is_err());
        assert!(to_ticks_for_tier(aligned_non_mult, 0.25, 0.1).is_err());
    }

    #[test]
    fn validate_arcus_cloid_accepts_hex_and_rejects_uuid_and_other() {
        assert_eq!(validate_arcus_cloid(""), Ok(None));
        assert_eq!(
            validate_arcus_cloid("0xAbCd1234"),
            Ok(Some("0xabcd1234".to_string()))
        );
        let uuid = "732E6442-ABAF-458B-B48E-3E7FCFCAB00B";
        assert!(validate_arcus_cloid(uuid).is_err());
        assert!(validate_arcus_cloid("0x").is_err());
        assert!(validate_arcus_cloid(&format!("0x{}", "a".repeat(65))).is_err());
        assert!(validate_arcus_cloid("legacy-non-hex-id").is_err());

        let msg_hex = ArcusAdapter::place_canonical(&CanonicalOrderPayload {
            address: "0xabc",
            market_id: 1,
            side: 0,
            tif: 0,
            p: 100,
            q: 10,
            reduce_only: false,
            cloid: "0xAbCd1234",
            ts_ns: 1,
            good_til_us: 2,
        });
        assert!(msg_hex.contains("\"c\":\"0xabcd1234\""));
        let msg_uuid = ArcusAdapter::place_canonical(&CanonicalOrderPayload {
            address: "0xabc",
            market_id: 1,
            side: 0,
            tif: 0,
            p: 100,
            q: 10,
            reduce_only: false,
            cloid: uuid,
            ts_ns: 1,
            good_til_us: 2,
        });
        assert!(!msg_uuid.contains("\"c\""));
    }

    #[test]
    fn status_mapping_covers_the_enum() {
        assert_eq!(map_order_status("PENDING", 0.0), OrderStatus::Pending);
        assert_eq!(map_order_status("ACK", 0.0), OrderStatus::Submitted);
        assert_eq!(map_order_status("OPEN", 0.0), OrderStatus::Open);
        assert_eq!(map_order_status("OPEN", 0.1), OrderStatus::PartiallyFilled);
        assert_eq!(
            map_order_status("PARTIALLY_FILLED", 0.1),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(map_order_status("FILLED", 0.4), OrderStatus::Filled);
        assert_eq!(map_order_status("CANCELED", 0.0), OrderStatus::Canceled);
        assert_eq!(
            map_order_status("MARGIN_CANCELED", 0.0),
            OrderStatus::Canceled
        );
        assert_eq!(map_order_status("REJECTED", 0.0), OrderStatus::Rejected);
        assert_eq!(map_order_status("UNTRIGGERED", 0.0), OrderStatus::Open);
        assert_eq!(
            map_order_status("TPSL_CANCELED", 0.0),
            OrderStatus::Canceled
        );
        assert_eq!(map_order_status("LIQUIDATED", 0.0), OrderStatus::Canceled);
        assert_eq!(map_order_status("ERROR", 0.0), OrderStatus::Failed);
        assert_eq!(
            map_order_status("SOMETHING_NEW", 0.0),
            OrderStatus::Unresolved
        );
    }

    #[test]
    fn error_mapping_unknown_order_rate_limit_and_params() {
        // GET /v1/order 404 → UNKNOWN_OID.
        let e = map_order_error(
            reqwest::StatusCode::NOT_FOUND,
            r#"{"error":"Order not found"}"#,
        );
        assert_eq!(e, VenueError::rejected(UNKNOWN_OID.to_string()));
        assert!(e.pre_send());
        // Cancel rejectionReason ORDER_NOT_FOUND → UNKNOWN_OID.
        let e = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"REJECTED","rejectionReason":"ORDER_NOT_FOUND"}"#,
        );
        assert_eq!(e, VenueError::rejected(UNKNOWN_OID.to_string()));
        // HTTP 200 REJECTED with another rejectionReason → Rejected (never Transport).
        let e = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"REJECTED","rejectionReason":"POST_ONLY_REJECTED"}"#,
        );
        assert_eq!(
            e,
            VenueError::Rejected {
                code: None,
                msg: "POST_ONLY_REJECTED".to_string(),
            }
        );
        assert!(e.pre_send());
        // HTTP 200 MARGIN_CANCELED without rejectionReason → Rejected with status.
        let e = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"MARGIN_CANCELED"}"#,
        );
        assert_eq!(
            e,
            VenueError::Rejected {
                code: None,
                msg: "MARGIN_CANCELED".to_string(),
            }
        );
        // 429 → RateLimited (pre-send).
        let e = map_order_error(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            r#"{"error":"rate limited","reason":"account_empty","retryAfterMs":850}"#,
        );
        assert!(matches!(e, VenueError::RateLimited { .. }));
        assert!(e.pre_send());
        // 4xx param error → Rejected verbatim.
        let e = map_order_error(
            reqwest::StatusCode::BAD_REQUEST,
            r#"{"error":"quantity is not a multiple of step size"}"#,
        );
        assert_eq!(
            e,
            VenueError::Rejected {
                code: Some(400),
                msg: "quantity is not a multiple of step size".to_string(),
            }
        );
        assert!(e.pre_send());
        // 5xx → Transport (not pre-send).
        let e = map_order_error(reqwest::StatusCode::INTERNAL_SERVER_ERROR, "boom");
        assert!(matches!(e, VenueError::Transport(_)));
        assert!(!e.pre_send());
    }

    use crate::bus::EventBus;
    use crate::reconcile::ReconcileState;
    use crate::store::orders::OrderStore;
    use std::collections::HashMap;
    use std::sync::RwLock;

    /// A test adapter (no network): signer from the [0x11; 32] key.
    fn adapter() -> ArcusAdapter {
        ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-1".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(OrderStore::new()), Arc::new(ReconcileState::new())),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(sign::ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
        )
    }

    #[test]
    fn cancel_id_selects_client_or_order() {
        assert!(matches!(cancel_id("0xabc").unwrap(), CancelId::Client));
        assert!(matches!(cancel_id("12345").unwrap(), CancelId::Order));
        assert!(matches!(
            cancel_id("732e6442-abaf-458b-b48e-3e7fcfcab00b").unwrap(),
            CancelId::Client
        ));
        assert!(cancel_id("abc").is_err());
        assert!(cancel_id("").is_err());
    }

    #[test]
    fn place_canonical_matches_the_vector() {
        // Same fixed inputs as sign.rs's canonical test: the place
        // builder must produce the identical bytes.
        let msg = ArcusAdapter::place_canonical(&CanonicalOrderPayload {
            address: "0x1111111111111111111111111111111111111111",
            market_id: 1,
            side: 0,
            tif: 0,
            p: 600001,
            q: 100000,
            reduce_only: false,
            cloid: "0xabc",
            ts_ns: 1795588490732000000,
            good_til_us: 1799044490732000,
        });
        assert_eq!(
            msg,
            r#"{"ad":"0x1111111111111111111111111111111111111111","ai":0,"c":"0xabc","ct":1795588490732000000,"g":1799044490732000000,"m":1,"op":1,"p":600001,"q":100000,"r":0,"s":0,"t":0,"v":1}"#
        );
        // No cloid → the `c` key is omitted entirely.
        let no_cloid = ArcusAdapter::place_canonical(&CanonicalOrderPayload {
            address: "0x1111111111111111111111111111111111111111",
            market_id: 1,
            side: 0,
            tif: 0,
            p: 600001,
            q: 100000,
            reduce_only: false,
            cloid: "",
            ts_ns: 1795588490732000000,
            good_til_us: 1799044490732000,
        });
        assert!(!no_cloid.contains("\"c\":"));
    }

    #[test]
    fn market_row_parses_live_shape() {
        let v = serde_json::json!({"markets": [{
            "marketDisplayName": "BTC-USD", "marketId": 1,
            "tickSize": "0.1", "stepSize": "0.00000001", "markPrice": "59094.1",
            "tickTiers": [
                {"upToPrice": "500000", "tick": "0.1"},
                {"upToPrice": "1000000", "tick": "0.2"},
                {"tick": "5"}
            ]
        }]});
        let row = parse_market_row(&v, "BTC-USD").expect("row");
        assert_eq!(row.market_id, 1);
        assert!((row.tick_size - 0.1).abs() < 1e-12);
        assert_eq!(row.tick_tiers.len(), 3);
        assert!((row.mark_price - 59094.1).abs() < 1e-9);
        assert!(parse_market_row(&v, "ETH-USD").is_none());
    }

    #[test]
    fn to_ms_normalizes_units() {
        assert_eq!(to_ms(1795588490732000), 1795588490732); // µs
        assert_eq!(to_ms(1795588490732), 1795588490732); // ms
        assert_eq!(to_ms(1795588490), 1795588490000); // s
    }

    #[test]
    fn order_object_parses_open_and_filled() {
        let a = adapter();
        let v = serde_json::json!({
            "orderId": "12345", "clientId": "0xabc", "marketDisplayName": "BTC-USD",
            "side": "BUY", "status": "OPEN", "type": "LIMIT", "timeInForce": "GTT",
            "price": "60000.1", "originalSize": "0.4", "filledSize": "0",
            "remainingSize": "0.4",
            "createdAt": 1795588490732000i64, "updatedAt": 1795588490733000i64
        });
        let info = a.parse_order_object(&v);
        assert_eq!(info.order_id, "12345");
        assert_eq!(info.client_order_id, "0xabc");
        assert_eq!(info.symbol, "BTC-USD");
        assert_eq!(info.side, "buy");
        assert_eq!(info.order_type, "limit");
        assert_eq!(info.status, OrderStatus::Open);
        assert!((info.quantity - 0.4).abs() < 1e-9);
        assert_eq!(info.created_at, 1795588490732); // µs → ms
        let mut p = v.clone();
        p["status"] = serde_json::json!("PARTIALLY_FILLED");
        p["filledSize"] = serde_json::json!("0.1");
        p["remainingSize"] = serde_json::json!("0.3");
        let pi = a.parse_order_object(&p);
        assert_eq!(pi.status, OrderStatus::PartiallyFilled);
        assert!((pi.filled_quantity - 0.1).abs() < 1e-9);
        // Never fabricate average_fill_price from the limit price.
        assert_eq!(pi.average_fill_price, None);
        p["averageFillPrice"] = serde_json::json!("59990.5");
        let pi_avg = a.parse_order_object(&p);
        assert_eq!(pi_avg.average_fill_price, Some(59990.5));
    }

    #[test]
    fn fill_row_maps_to_trade() {
        let a = adapter();
        let v = serde_json::json!({
            "orderId": "12345", "clientId": "0xabc", "marketDisplayName": "BTC-USD",
            "side": "BUY", "status": "FILLED", "type": "LIMIT", "timeInForce": "GTT",
            "price": "60000.1", "originalSize": "0.4", "filledSize": "0.4",
            "remainingSize": "0",
            "createdAt": 1795588490732000i64, "updatedAt": 1795588490733000i64
        });
        let info = a.parse_order_object(&v);
        let f = serde_json::json!({
            "tradeId": "999", "orderId": "12345", "marketDisplayName": "BTC-USD",
            "side": "BUY", "price": "60000.1", "size": "0.1", "fee": "-0.05",
            "createdAt": 1795588490732000i64
        });
        let t = parse_fill(&f, &info);
        assert_eq!(t.trade_id, "999");
        assert_eq!(t.order_id, "12345");
        assert_eq!(t.client_order_id, "0xabc");
        assert_eq!(t.side, "buy");
        assert!((t.price - 60000.1).abs() < 1e-9);
        assert!((t.fee.unwrap() - (-0.05)).abs() < 1e-9);
        assert_eq!(t.fee_currency.as_deref(), Some("USDG"));
        assert_eq!(t.timestamp, 1795588490732);
    }

    #[test]
    fn trading_bound_error_is_explicitly_classified() {
        let e = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status":"REJECTED","rejectionReason":"FILL_WILL_EXCEED_TRADING_BOUND"}"#,
        );
        assert!(matches!(e, VenueError::Rejected { code: None, .. }));
        assert!(e.to_string().contains("FILL_WILL_EXCEED_TRADING_BOUND"));
    }

    #[test]
    fn batch_tpsl_canonical_op4_payload_flat_wire_and_untriggered_dedup() {
        let msg = ArcusAdapter::batch_tpsl_canonical(&CanonicalOrderPayload {
            address: "0x1111111111111111111111111111111111111111",
            market_id: 1,
            side: 1,
            tif: 2,
            p: 570000,
            q: 0,
            reduce_only: true,
            cloid: "0xABC",
            ts_ns: 1795588490732000000,
            good_til_us: 1799044490732000,
        });
        assert_eq!(
            msg,
            r#"{"ad":"0x1111111111111111111111111111111111111111","ai":0,"c":"0xabc","ct":1795588490732000000,"g":1799044490732000000,"m":1,"op":4,"p":570000,"q":0,"r":1,"s":1,"t":2,"v":1}"#
        );
        assert!(!msg.contains("\"os\""));

        let entry = build_position_tpsl_order_entry(&PositionTpslEntrySpec {
            market_id: 1,
            side_str: "SELL",
            order_type: "MARKET",
            rounded_dec: to_decimal(57000.0),
            trigger_dec: to_decimal(60000.0),
            tpsl: "sl",
            time_in_force: "IOC",
            good_til_us: 1799044490732000,
            cloid: "0xABC",
        });
        assert_eq!(entry["quantity"], "0");
        assert_eq!(entry["tpslType"], "STOP_LOSS");
        assert_eq!(entry["stopPrice"], "60000");
        assert_eq!(entry["isPositionTPSL"], true);
        assert!(entry.get("triggerPrice").is_none());
        assert!(entry.get("tpsl").is_none());

        let ok_resp = json!({"responses": [{"orderId": "ord-1", "status": "UNTRIGGERED"}]});
        assert_eq!(parse_batch_tpsl_first_response(&ok_resp).unwrap()["orderId"], "ord-1");
        let err_resp = json!({"responses": [{"success": false, "error": "invalid price"}]});
        assert!(parse_batch_tpsl_first_response(&err_resp).is_err());

        let a = adapter();
        let active = vec![json!({"orderId": "o1", "marketDisplayName": "BTC-USD", "side": "BUY", "type": "LIMIT", "status": "OPEN", "price": "60000", "originalSize": "1"})];
        let untriggered = vec![
            json!({"orderId": "o1", "marketDisplayName": "BTC-USD", "side": "BUY", "type": "LIMIT", "status": "OPEN", "price": "60000", "originalSize": "1"}),
            json!({"orderId": "o2", "marketDisplayName": "BTC-USD", "side": "SELL", "type": "MARKET", "status": "UNTRIGGERED", "stopPrice": "58000", "tpslType": "STOP_LOSS", "originalSize": "0"}),
        ];
        let merged = merge_arcus_open_order_values(active, untriggered);
        assert_eq!(merged.len(), 2);
        let parsed = a.parse_order_object(&merged[1]);
        assert_eq!(parsed.order_id, "o2");
        assert_eq!(parsed.order_type, "trigger");
        assert_eq!(parsed.trigger_px, Some(58000.0));
        assert_eq!(parsed.tpsl.as_deref(), Some("sl"));
    }

    #[tokio::test]
    async fn arcus_concurrent_ws_writes_do_not_block_across_rtt() {
        let a = Arc::new(adapter());
        a.markets.lock().unwrap().insert(
            "BTC-USD".to_string(),
            (
                Arc::new(MarketRow {
                    market_id: 1,
                    tick_size: 0.1,
                    step_size: 0.001,
                    min_notional: 0.0,
                    tick_tiers: tiers(),
                    mark_price: 60000.0,
                }),
                Instant::now(),
            ),
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        a.ws_rpc.attach(tx);
        { let mut st = a.ws_state.lock().unwrap(); st.on_connect(Instant::now()); st.degraded = false; }
        let a_bg = Arc::clone(&a);
        let timestamps = Arc::new(std::sync::Mutex::new(Vec::<i64>::new()));
        let ts_bg = Arc::clone(&timestamps);
        tokio::spawn(async move {
            while let Some(frame) = rx.recv().await {
                let v: serde_json::Value = serde_json::from_str(&frame).unwrap();
                let id = v["id"].as_u64().unwrap().to_string();
                let ts: i64 = v["request"]["timestamp"].as_str().unwrap().parse().unwrap();
                ts_bg.lock().unwrap().push(ts);
                let hub = Arc::clone(&a_bg);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    hub.ws_rpc.resolve(
                        &id,
                        serde_json::json!({
                            "status": 200,
                            "result": {
                                "orderId": format!("ord-{id}"),
                                "status": "OPEN",
                                "filledSize": "0",
                                "originalSize": "0.1"
                            }
                        }),
                    );
                });
            }
        });
        let req = OrderRequest {
            exchange_id: "arcus".into(),
            account_id: "acc".into(),
            symbol: "BTC-USD".into(),
            is_market: None,
            trigger_is_market: None,
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: 0.1,
            price: Some(60000.0),
            reduce_only: false,
            client_order_id: Some("0x00000000000000000000000000000001".into()),
            trigger_px: None,
            tpsl: None,
            trigger_slippage_bps: None,
            expires_after_ms: None,
        };
        let t0 = Instant::now();
        let (r1, r2) = tokio::join!(
            a.place_order_arcus(req.clone()),
            a.place_order_arcus(req)
        );
        let elapsed_ms = t0.elapsed().as_millis();
        r1.unwrap();
        r2.unwrap();
        let ts = timestamps.lock().unwrap().clone();
        assert_eq!(ts.len(), 2);
        assert!(ts[1] > ts[0], "timestamps must be strictly increasing");
        assert!(elapsed_ms < 130, "expected concurrent WS RTT <130ms, got {elapsed_ms}ms");
    }

    #[tokio::test]
    async fn arcus_stale_market_row_swr_returns_zero_blocking_rest_and_refreshes_bg() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let stale_at = Instant::now() - MARKET_CACHE_TTL - Duration::from_secs(30);
        let cache = Arc::new(std::sync::Mutex::new(std::collections::HashMap::from([(
            "BTC-USD".to_string(),
            (
                Arc::new(MarketRow {
                    market_id: 1,
                    tick_size: 0.1,
                    step_size: 0.001,
                    min_notional: 0.0,
                    tick_tiers: tiers(),
                    mark_price: 60000.0,
                }),
                stale_at,
            ),
        )])));
        let refreshing = Arc::new(std::sync::Mutex::new(std::collections::HashSet::new()));
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_bg = Arc::clone(&calls);

        let t0 = Instant::now();
        let row = market_row_swr(&cache, &refreshing, "BTC-USD", move |_sym| {
            let calls_bg = Arc::clone(&calls_bg);
            async move {
                calls_bg.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(60)).await;
                Ok(MarketRow {
                    market_id: 1,
                    tick_size: 0.1,
                    step_size: 0.001,
                    min_notional: 0.0,
                    tick_tiers: tiers(),
                    mark_price: 61000.0,
                })
            }
        })
        .await
        .unwrap();
        let hot_ms = t0.elapsed().as_millis();
        assert_eq!(row.market_id, 1);
        assert!(hot_ms < 20, "expected <20ms hot-path return, got {hot_ms}ms");

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let (updated, fetched_at) = cache.lock().unwrap().get("BTC-USD").unwrap().clone();
        assert!((updated.mark_price - 61000.0).abs() < 1e-6);
        assert!(fetched_at.elapsed() < Duration::from_secs(5));
        assert!(refreshing.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn arcus_cancel_ws_early_exit_wakes_under_20ms() {
        let orders = std::sync::Arc::new(crate::store::orders::OrderStore::new());
        let cloid = "0x11223344556677889900aabbccddeeff".to_string();
        orders.insert(OrderInfo {
            order_id: "0123456789abcdef".into(),
            client_order_id: cloid.clone(),
            exchange_id: "arcus".into(),
            account_id: "acc-arcus-1".into(),
            symbol: "BTC-USD".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            status: OrderStatus::Open,
            price: Some(60000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "strategy:s1".into(),
            created_at: 1,
            updated_at: 1,
            reduce_only: false,
            is_position_tpsl: false,
        });
        let notify = orders.notifier_for(&cloid);
        let mut wake = Box::pin(notify.notified());
        wake.as_mut().enable();

        let orders_bg = std::sync::Arc::clone(&orders);
        let cloid_bg = cloid.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(3)).await;
            orders_bg.apply_query(&OrderInfo {
                order_id: "0123456789abcdef".into(),
                client_order_id: cloid_bg,
                exchange_id: "arcus".into(),
                account_id: "acc-arcus-1".into(),
                symbol: "BTC-USD".into(),
                side: "buy".into(),
                order_type: "limit".into(),
                status: OrderStatus::Canceled,
                price: Some(60000.0),
                quantity: 0.1,
                filled_quantity: 0.0,
                remaining_quantity: 0.0,
                average_fill_price: None,
                trigger_px: None,
                tpsl: None,
                error: None,
                origin: "strategy:s1".into(),
                created_at: 1,
                updated_at: 2,
                reduce_only: false,
                is_position_tpsl: false,
            });
        });

        let t0 = Instant::now();
        await_arcus_cancel_settle(
            &orders,
            "acc-arcus-1",
            Some(&cloid),
            Some(notify.as_ref()),
            Some(&mut wake),
            Duration::from_millis(250),
        )
        .await;
        let elapsed_ms = t0.elapsed().as_millis();
        assert!(
            elapsed_ms < 20,
            "expected <20ms WS early-exit on Arcus cancel, got {elapsed_ms}ms"
        );
    }

        #[test]
    fn parse_arcus_tpsl_and_order_type_and_cid_dedup_handle_edge_cases() {
        let v_empty_tt = json!({ "tpslType": "", "tpsl": "sl", "type": "MARKET" });
        assert_eq!(parse_arcus_tpsl(&v_empty_tt).as_deref(), Some("sl"));
        assert_eq!(order_type_of(&v_empty_tt), "trigger");

        let v_none = json!({ "tpslType": "NONE", "type": "LIMIT", "timeInForce": "GTT" });
        assert_eq!(parse_arcus_tpsl(&v_none), None);
        assert_eq!(order_type_of(&v_none), "limit");

        let active = vec![json!({ "orderId": "", "clientId": "0xAbCdEf" })];
        let untriggered = vec![json!({ "orderId": "", "clientId": "0xabcdef" })];
        assert_eq!(merge_arcus_open_order_values(active, untriggered).len(), 1);
    }

    mod prop_tests {
        use super::*;
        use proptest::prelude::*;

        #[test]
        fn batch_tpsl_first_response_rejects_empty_and_child_error_statuses() {
            let empty = json!({"responses": []});
            assert!(parse_batch_tpsl_first_response(&empty).is_err());

            let rejected = json!({
                "responses": [{
                    "status": "REJECTED",
                    "message": "FILL_WILL_EXCEED_TRADING_BOUND"
                }]
            });
            let err = parse_batch_tpsl_first_response(&rejected).unwrap_err();
            assert!(matches!(err, VenueError::Rejected { .. }), "got {err:?}");

            let margin_canceled = json!({
                "responses": [{
                    "status": "MARGIN_CANCELED",
                    "orderId": "abc"
                }]
            });
            assert!(parse_batch_tpsl_first_response(&margin_canceled).is_err());
        }

        proptest! {
            #[test]
            fn prop_arcus_tick_tiers_align_cleanly_to_base_ticks(
                price in 1.0f64..12_000_000.0f64,
                is_buy in any::<bool>(),
                is_taker in any::<bool>(),
            ) {
                let t = tiers();
                let tick = tick_for_price(&t, price).unwrap();
                let aligned = align_price_decimal(price, tick, is_buy, is_taker);
                // Every BTC-USD tier tick (0.1, 0.2, 0.5, 1, 2, 5) is a multiple of base tick 0.1.
                let ticks = to_ticks_decimal(aligned, 0.1);
                prop_assert!(ticks.is_ok(), "aligned={aligned}, tick={tick}, err={ticks:?}");
            }

            #[test]
            fn prop_arcus_op4_canonical_flat_keys_and_untriggered_dedup(
                market_id in 1u64..10_000,
                side in 0i64..=1,
                tif in prop::sample::select(vec![0i64, 2]),
                p in 1i64..10_000_000,
                ts_ns in 1_700_000_000_000_000_000i64..1_900_000_000_000_000_000,
                gtt_us in 1_700_000_000_000_000i64..1_900_000_000_000_000,
                is_tp in any::<bool>(),
                stop_px in 10.0f64..100_000.0,
                dup_count in 1usize..5,
            ) {
                let msg = ArcusAdapter::batch_tpsl_canonical(&CanonicalOrderPayload {
                    address: "0xAaBbCcDdEeFf0011223344556677889900112233",
                    market_id,
                    side,
                    tif,
                    p,
                    q: 0,
                    reduce_only: true,
                    cloid: "0xDeAdBeEf",
                    ts_ns,
                    good_til_us: gtt_us,
                });
                let parsed: Value = serde_json::from_str(&msg).unwrap();
                let obj = parsed.as_object().unwrap();
                prop_assert!(obj.get("os").is_none());
                prop_assert_eq!(obj.get("op").and_then(|v| v.as_i64()), Some(4));
                prop_assert_eq!(obj.get("q").and_then(|v| v.as_i64()), Some(0));
                prop_assert_eq!(obj.get("r").and_then(|v| v.as_i64()), Some(1));
                prop_assert_eq!(obj.get("c").and_then(|v| v.as_str()), Some("0xdeadbeef"));
                let keys: Vec<&String> = obj.keys().collect();
                let mut sorted = keys.clone();
                sorted.sort();
                prop_assert_eq!(keys, sorted);

                let tpsl_arg = if is_tp { "tp" } else { "sl" };
                let entry = build_position_tpsl_order_entry(&PositionTpslEntrySpec {
                    market_id,
                    side_str: if side == 0 { "BUY" } else { "SELL" },
                    order_type: if tif == 2 { "MARKET" } else { "LIMIT" },
                    rounded_dec: to_decimal(stop_px),
                    trigger_dec: to_decimal(stop_px),
                    tpsl: tpsl_arg,
                    time_in_force: if tif == 2 { "IOC" } else { "GTT" },
                    good_til_us: gtt_us,
                    cloid: "0xDeAdBeEf",
                });
                prop_assert_eq!(entry["quantity"].as_str(), Some("0"));
                prop_assert_eq!(entry["isPositionTPSL"].as_bool(), Some(true));
                prop_assert_eq!(
                    entry["tpslType"].as_str(),
                    Some(if is_tp { "TAKE_PROFIT" } else { "STOP_LOSS" })
                );

                let active = (0..dup_count)
                    .map(|i| json!({"orderId": format!("id-{i}"), "status": "OPEN"}))
                    .collect::<Vec<_>>();
                let untriggered = (0..dup_count)
                    .map(|i| json!({
                        "orderId": format!("id-{i}"),
                        "status": "UNTRIGGERED",
                        "stopPrice": format!("{stop_px:.2}"),
                        "tpslType": if is_tp { "TAKE_PROFIT" } else { "STOP_LOSS" }
                    }))
                    .chain(std::iter::once(json!({
                        "orderId": "only-untriggered",
                        "status": "UNTRIGGERED",
                        "stopPrice": format!("{stop_px:.2}"),
                        "tpslType": if is_tp { "TAKE_PROFIT" } else { "STOP_LOSS" }
                    })))
                    .collect::<Vec<_>>();
                let merged = merge_arcus_open_order_values(active, untriggered);
                prop_assert_eq!(merged.len(), dup_count + 1);
                let a = adapter();
                let info = a.parse_order_object(merged.last().unwrap());
                prop_assert_eq!(info.tpsl.as_deref(), Some(tpsl_arg));
                prop_assert!(info.trigger_px.is_some_and(|x| x > 0.0));
                prop_assert_eq!(info.order_type, "trigger");
            }

            #[test]
            fn prop_arcus_good_til_time_ge_32d_and_ns_scaled(
                offset_days in 32i64..90i64,
            ) {
                let now_us = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_micros() as i64)
                    .unwrap_or(0);
                let gtt_us = sign::good_til_us();
                prop_assert!(gtt_us >= now_us + 32 * 24 * 3600 * 1_000_000);
                let sample_gtt = now_us + offset_days * 24 * 3600 * 1_000_000;
                let msg = ArcusAdapter::place_canonical(&CanonicalOrderPayload {
                    address: "0x1111111111111111111111111111111111111111",
                    market_id: 1,
                    side: 0,
                    tif: 0,
                    p: 600001,
                    q: 100000,
                    reduce_only: false,
                    cloid: "0xabc",
                    ts_ns: now_us * 1000,
                    good_til_us: sample_gtt,
                });
                let needle = format!("\"g\":{}", sample_gtt * 1000);
                prop_assert!(msg.contains(&needle));
            }
        }
    }

    #[test]
    fn batch_tpsl_pair_inspects_both_legs_across_response_shapes() {
        for key in ["responses", "orders", "results"] {
            let ok_body = json!({
                key: [
                    {"orderId": "sl-1", "status": "UNTRIGGERED"},
                    {"orderId": "tp-1", "status": "UNTRIGGERED"}
                ]
            });
            let (sl, tp) = parse_batch_tpsl_pair_responses(&ok_body).expect("both legs ok");
            assert_eq!(sl["orderId"], "sl-1");
            assert_eq!(tp["orderId"], "tp-1");

            let bad_second = json!({
                key: [
                    {"orderId": "sl-1", "status": "UNTRIGGERED"},
                    {"success": false, "rejectReason": "INVALID_TRIGGER"}
                ]
            });
            assert!(parse_batch_tpsl_pair_responses(&bad_second).is_err());

            let bad_first = json!({
                key: [
                    {"orderId": "sl-1", "status": "REJECTED", "error": "margin"},
                    {"orderId": "tp-1", "status": "UNTRIGGERED"}
                ]
            });
            assert!(parse_batch_tpsl_pair_responses(&bad_first).is_err());
        }
    }

    #[test]
    fn map_place_order_error_does_not_map_404_to_unknown_oid() {
        let e_query = map_order_error(reqwest::StatusCode::NOT_FOUND, r#"{"error":"route"}"#);
        assert_eq!(e_query, VenueError::rejected(UNKNOWN_OID.to_string()));
        let e_place = map_place_order_error(reqwest::StatusCode::NOT_FOUND, r#"{"error":"route"}"#);
        assert_eq!(
            e_place,
            VenueError::Rejected {
                code: Some(404),
                msg: "route".to_string(),
            }
        );
    }

    #[test]
    fn parse_place_response_leaves_average_fill_price_none_when_ack_has_none() {
        let a = adapter();
        let req = OrderRequest {
            exchange_id: "arcus".into(),
            account_id: "acc-1".into(),
            symbol: "BTC-USD".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            quantity: 0.1,
            price: Some(90000.0),
            client_order_id: Some("0x01".into()),
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            trigger_slippage_bps: None,
            expires_after_ms: None,
        };
        let ack = json!({"orderId": "ord-1", "status": "FILLED", "filledSize": "0.1"});
        let info = a.parse_place_response(&ack, &req, 90000.0, 1_000_000_000, "0x01");
        assert_eq!(info.average_fill_price, None);
    }

    #[test]
    fn map_order_error_extracts_message_field_for_trading_bound_and_rejections() {
        let e = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status": "REJECTED", "message": "FILL_WILL_EXCEED_TRADING_BOUND"}"#,
        );
        assert!(matches!(e, VenueError::Rejected { code: None, .. }));
        assert!(
            e.to_string().contains("FILL_WILL_EXCEED_TRADING_BOUND"),
            "expected TradingBound classification, got {e}"
        );

        let e_msg = map_order_error(
            reqwest::StatusCode::OK,
            r#"{"status": "REJECTED", "message": "INSUFFICIENT_MARGIN"}"#,
        );
        assert_eq!(
            e_msg,
            VenueError::Rejected {
                code: None,
                msg: "INSUFFICIENT_MARGIN".to_string(),
            }
        );
    }

    #[test]
    fn batch_tpsl_pair_partial_failure_identifies_succeeded_leg_and_cancel_target() {
        let partial_second_failed = json!({
            "responses": [
                {"orderId": "e394ef1516284e61", "status": "UNTRIGGERED"},
                {"status": "REJECTED", "message": "FILL_WILL_EXCEED_TRADING_BOUND"}
            ]
        });
        match inspect_batch_tpsl_pair_responses(&partial_second_failed).expect("partial outcome") {
            BatchTpslPairOutcome::Partial {
                succeeded_idx,
                succeeded_leg,
                failed_err,
            } => {
                assert_eq!(succeeded_idx, 0);
                assert_eq!(
                    extract_batch_leg_cancel_id(succeeded_leg, "0xabc").as_deref(),
                    Some("e394ef1516284e61")
                );
                assert!(failed_err.to_string().contains("FILL_WILL_EXCEED_TRADING_BOUND"));
            }
            BatchTpslPairOutcome::BothOk(_, _) => panic!("expected Partial outcome"),
        }

        let partial_first_failed = json!({
            "responses": [
                {"status": "REJECTED", "error": "invalid trigger"},
                {"status": "UNTRIGGERED"}
            ]
        });
        match inspect_batch_tpsl_pair_responses(&partial_first_failed).expect("partial outcome") {
            BatchTpslPairOutcome::Partial {
                succeeded_idx,
                succeeded_leg,
                ..
            } => {
                assert_eq!(succeeded_idx, 1);
                assert_eq!(
                    extract_batch_leg_cancel_id(succeeded_leg, "0xdeadbeef").as_deref(),
                    Some("0xdeadbeef")
                );
            }
            BatchTpslPairOutcome::BothOk(_, _) => panic!("expected Partial outcome"),
        }
    }

    #[test]
    fn check_batch_tpsl_leg_inspects_nested_order_object() {
        let ok_leg = json!({
            "order": {
                "orderId": "ord-nested-ok",
                "status": "UNTRIGGERED"
            }
        });
        assert!(check_batch_tpsl_leg(&ok_leg).is_ok());

        let nested_rejected = json!({
            "order": {
                "orderId": "ord-nested-rej",
                "status": "REJECTED",
                "rejectReason": "INVALID_TRIGGER"
            }
        });
        assert!(check_batch_tpsl_leg(&nested_rejected).is_err());

        let nested_reason_only = json!({
            "order": {
                "rejectionReason": "POST_ONLY_CROSS"
            }
        });
        assert!(check_batch_tpsl_leg(&nested_reason_only).is_err());

        let outer_success_false = json!({
            "success": false,
            "order": {
                "status": "UNTRIGGERED"
            }
        });
        assert!(check_batch_tpsl_leg(&outer_success_false).is_err());

        let outer_error = json!({
            "error": "upstream failure",
            "order": {
                "status": "UNTRIGGERED"
            }
        });
        assert!(check_batch_tpsl_leg(&outer_error).is_err());
    }

    #[test]
    fn parse_place_response_unwraps_nested_order_object() {
        let a = adapter();
        let req = OrderRequest {
            exchange_id: "arcus".into(),
            account_id: "acc-1".into(),
            symbol: "BTC-USD".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            quantity: 0.5,
            price: Some(92000.0),
            client_order_id: Some("0x02".into()),
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            trigger_slippage_bps: None,
            expires_after_ms: None,
        };
        let nested_ack = json!({
            "order": {
                "orderId": "ord-nested-1",
                "status": "FILLED",
                "filledSize": "0.25",
                "averageFillPrice": "91234.5"
            }
        });
        let info = a.parse_place_response(&nested_ack, &req, 92000.0, 2_000_000_000, "0x02");
        assert_eq!(info.order_id, "ord-nested-1");
        assert_eq!(info.status, OrderStatus::Filled);
        assert!((info.filled_quantity - 0.25).abs() < 1e-9);
        assert_eq!(info.average_fill_price, Some(91234.5));
    }

    #[test]
    fn parse_arcus_funding_payments_normalizes_us_envelopes_and_dedups() {
        let payments_env = json!({
            "payments": [
                {"id": "p1", "market": "BTC-USD", "amount": "-1.50", "time": 1_700_003_600_000_000i64},
                {"id": "p1", "market": "BTC-USD", "amount": "-1.50", "time": 1_700_003_600_000_000i64},
                {"id": "p2", "marketDisplayName": "btc-usd", "payment": 2.25, "time": 1_700_007_200_000_000i64},
                {"id": "p3", "market": "ETH-USD", "amount": "50.0", "time": 1_700_003_600_000_000i64},
                {"id": "p4", "market": "BTC-USD", "amount": "10.0", "time": 1_699_999_000_000_000i64},
                {"id": "p5", "market": "BTC-USD", "amount": "NaN", "time": 1_700_003_600_000_000i64}
            ]
        });
        let rows = super::parse_arcus_funding_payments(&payments_env, "BTC-USD", 1_700_000_000_000);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].ts_ms, 1_700_003_600_000);
        assert_eq!(rows[1].ts_ms, 1_700_007_200_000);
        let sum: f64 = rows.iter().map(|p| p.amount_usd).sum();
        assert!((sum - 0.75).abs() < 1e-12);

        let alt_env = json!({
            "funding": [
                {"market": "SOL-USD", "funding": "0.40", "timestamp": "2023-11-14T23:13:20Z"}
            ]
        });
        let alt_rows = super::parse_arcus_funding_payments(&alt_env, "SOL-USD", 1_700_000_000_000);
        assert_eq!(alt_rows.len(), 1);
        assert!((alt_rows[0].amount_usd - 0.40).abs() < 1e-12);

        let bare = json!([
            {"market": "SOL-USD", "amount": "-0.10", "time": 1_700_003_600_000i64}
        ]);
        assert_eq!(super::parse_arcus_funding_payments(&bare, "SOL-USD", 0).len(), 1);
    }

    #[test]
    fn parse_place_response_uses_passed_lowercased_cloid() {
        let a = adapter();
        let req = OrderRequest {
            exchange_id: "arcus".into(),
            account_id: "acc-1".into(),
            symbol: "BTC-USD".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: 0.1,
            price: Some(90000.0),
            client_order_id: Some("0xABCDEF".into()),
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            trigger_slippage_bps: None,
            expires_after_ms: None,
        };
        let validated = super::validate_arcus_cloid("0xABCDEF").unwrap();
        let cloid = validated.as_deref().unwrap_or("");
        let ack = json!({"orderId": "ord-cloid-1", "status": "OPEN"});
        let info = a.parse_place_response(&ack, &req, 90000.0, 3_000_000_000, cloid);
        assert_eq!(info.client_order_id, "0xabcdef");
    }

    #[test]
    fn align_order_price_for_market_recomputes_tick_after_refresh() {
        let stale = super::MarketRow {
            market_id: 1,
            tick_size: 0.1,
            step_size: 0.001,
            min_notional: 0.0,
            tick_tiers: vec![super::TickTier {
                up_to_price: None,
                tick: 0.1,
            }],
            mark_price: 100.0,
        };
        let fresh = super::MarketRow {
            market_id: 1,
            tick_size: 0.1,
            step_size: 0.001,
            min_notional: 0.0,
            tick_tiers: vec![super::TickTier {
                up_to_price: None,
                tick: 0.5,
            }],
            mark_price: 120.0,
        };
        let (stale_tick, stale_dec, stale_rounded) =
            super::align_order_price_for_market(&stale, 120.34, true, false).unwrap();
        assert!((stale_tick - 0.1).abs() < 1e-12);
        assert_eq!(super::format_decimal(stale_dec), "120.3");
        assert!((stale_rounded - 120.3).abs() < 1e-12);

        let (fresh_tick, fresh_dec, fresh_rounded) =
            super::align_order_price_for_market(&fresh, 120.34, true, false).unwrap();
        assert!((fresh_tick - 0.5).abs() < 1e-12);
        assert_eq!(super::format_decimal(fresh_dec), "120");
        assert!((fresh_rounded - 120.0).abs() < 1e-12);
        let p = super::to_ticks_for_tier(fresh_dec, fresh_tick, fresh.tick_size).unwrap();
        assert_eq!(p, 1200);
    }

    #[test]
    fn parse_market_row_extracts_min_notional() {
        let v = serde_json::json!({
            "markets": [{
                "marketDisplayName": "BTC-USD",
                "marketId": 1,
                "tickSize": "0.1",
                "stepSize": "0.001",
                "minOrderNotional": "5.5",
                "markPrice": "60000"
            }]
        });
        let row = super::parse_market_row(&v, "BTC-USD").expect("row");
        assert!((row.min_notional - 5.5).abs() < 1e-12);
    }

    #[test]
    fn prepare_tpsl_leg_rejects_unknown_tpsl_and_accepts_case_insensitive() {
        let market = super::MarketRow {
            market_id: 1,
            tick_size: 0.1,
            step_size: 0.001,
            min_notional: 5.0,
            tick_tiers: vec![super::TickTier {
                up_to_price: None,
                tick: 0.1,
            }],
            mark_price: 100.0,
        };
        let mut req = OrderRequest {
            exchange_id: "arcus".into(),
            account_id: "acc".into(),
            symbol: "BTC-USD".into(),
            is_market: Some(true),
            trigger_is_market: Some(true),
            side: "sell".into(),
            order_type: "trigger".into(),
            quantity: 1.0,
            price: Some(90.0),
            reduce_only: true,
            client_order_id: None,
            trigger_px: Some(90.0),
            tpsl: Some("invalid".into()),
            trigger_slippage_bps: None,
            expires_after_ms: None,
        };
        assert!(super::ArcusAdapter::prepare_tpsl_leg(&market, &req, "sl").is_err());

        req.tpsl = Some("TP".into());
        assert_eq!(
            super::ArcusAdapter::prepare_tpsl_leg(&market, &req, "sl")
                .unwrap()
                .tpsl,
            "tp"
        );
        req.tpsl = Some("SL".into());
        assert_eq!(
            super::ArcusAdapter::prepare_tpsl_leg(&market, &req, "tp")
                .unwrap()
                .tpsl,
            "sl"
        );
        req.tpsl = None;
        assert_eq!(
            super::ArcusAdapter::prepare_tpsl_leg(&market, &req, "tp")
                .unwrap()
                .tpsl,
            "tp"
        );
    }

    #[test]
    fn map_order_error_treats_http_418_as_rate_limited() {
        let err = super::map_order_error(
            reqwest::StatusCode::IM_A_TEAPOT,
            r#"{"message":"ip banned temporarily"}"#,
        );
        assert!(matches!(
            err,
            crate::core::error::VenueError::RateLimited { code: Some(418), msg }
                if msg == "ip banned temporarily"
        ));
    }

    #[test]
    fn map_order_error_treats_http_200_rate_limit_as_rate_limited() {
        let err_429 = super::map_place_order_error(
            reqwest::StatusCode::OK,
            r#"{"code":429,"message":"rate limit exceeded"}"#,
        );
        assert!(matches!(
            err_429,
            crate::core::error::VenueError::RateLimited { code: Some(429), .. }
        ));

        let err_text = super::map_order_error(
            reqwest::StatusCode::OK,
            r#"{"reason":"TOO_MANY_REQUESTS: rate_limit hit"}"#,
        );
        assert!(matches!(
            err_text,
            crate::core::error::VenueError::RateLimited { code: Some(429), .. }
        ));
    }

    #[test]
    fn v2_audit_a7_1_check_batch_tpsl_leg_detects_non_string_errors() {
        let obj_err = serde_json::json!({ "error": { "code": 500, "msg": "internal" } });
        assert!(super::check_batch_tpsl_leg(&obj_err).is_err());

        let num_reason = serde_json::json!({ "order": { "rejectReason": 42 } });
        assert!(super::check_batch_tpsl_leg(&num_reason).is_err());

        let ok_leg = serde_json::json!({ "success": true, "error": null, "rejectReason": 0, "status": "OPEN" });
        assert!(super::check_batch_tpsl_leg(&ok_leg).is_ok());
    }
}
