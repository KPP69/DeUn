//! Hyperliquid / Entropy orders: placement, cancel, status queries
//! and fills, plus the `ExchangeAdapter` surface.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use serde_json::Value;

use super::sign::{
    cancel_action_json_with_fast, cancel_action_mp_with_fast, cancel_by_cloid_action_json_with_fast, cancel_by_cloid_action_mp_with_fast,
    update_isolated_margin_action_json, update_isolated_margin_action_mp,
    update_leverage_action_json, update_leverage_action_mp, usd_to_ntli,
};
use super::{AssetMeta, HyperliquidAdapter, ASSET_META_TTL};
use crate::core::error::{VenueError, VenueResult};
use crate::venues::hyperliquid::signing::{self, Mp, NonceAllocator};
use crate::core::types::{Order, OrderInfo, OrderRequest, OrderStatus, TradeInfo};
use crate::core::util::{f64_from, now_ms};
use crate::venues::ExchangeAdapter;

/// Validate a caller-supplied Hyperliquid/Entropy client order ID:
/// must be `0x` followed by exactly 32 ASCII hex characters.
pub(crate) fn validate_hl_cloid(cloid: &str) -> Result<String, String> {
    let hex = cloid
        .strip_prefix("0x")
        .ok_or_else(|| format!("无效的 client_order_id：{cloid}（须为 0x + 32 位十六进制）"))?;
    if hex.len() != 32 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!(
            "无效的 client_order_id：{cloid}（须为 0x + 32 位十六进制）"
        ));
    }
    Ok(cloid.to_ascii_lowercase())
}

/// Align a Hyperliquid order price to the venue's 5-sigfig & `6 - szDecimals`
/// tick rule (`hyperliquid_tick_size`) with directional rounding:
/// - taker (`ioc` / trigger): buys round UP (`ceil`), sells round DOWN (`floor`).
/// - maker (`limit` / `post_only`): buys round DOWN (`floor`), sells round UP (`ceil`).
pub(crate) fn align_hl_price(
    price: f64,
    sz_decimals: u8,
    is_buy: bool,
    is_taker: bool,
) -> Result<String, String> {
    use crate::core::precision::{align_down, align_price_for_side, align_up, to_decimal};
    use rust_decimal::Decimal;
    if !price.is_finite() || price <= 0.0 {
        return Err("价格必须为正有限实数".to_string());
    }
    let tick = super::catalog::hyperliquid_tick_size(price, sz_decimals as i64);
    let p = to_decimal(price);
    let t = to_decimal(tick);
    let aligned = if t <= Decimal::ZERO {
        p
    } else if is_taker {
        if is_buy {
            align_up(p, t)
        } else {
            align_down(p, t)
        }
    } else {
        align_price_for_side(p, t, is_buy)
    };
    if aligned <= Decimal::ZERO {
        return Err("归整后价格必须大于 0".to_string());
    }
    Ok(crate::venues::common::format_decimal(aligned))
}

/// A wire price/size string: Decimal, at most 8 decimals (the SDK's
/// `float_to_wire` rule), trailing zeros stripped.
#[cfg(test)]
fn decimal_to_wire(v: f64) -> Result<String, String> {
    // `to_decimal` maps NaN / infinity to zero; the caller checks
    // > 0, so an invalid number can never reach the wire.
    let d = crate::core::precision::to_decimal(v).normalize();
    if d.scale() > 8 {
        return Err("价格/数量精度超过 8 位小数".to_string());
    }
    Ok(d.to_string())
}

/// `openOrders` / `frontendOpenOrders` side: "A" is the ask (sell),
/// "B" is the bid (buy).
pub(crate) fn hl_side_to_side(s: &str) -> String {
    if s == "A" {
        "sell".to_string()
    } else {
        "buy".to_string()
    }
}

/// Map an `orderStatus` status string onto the canonical enum.
/// Anything unrecognised stays Unresolved — a status we do not
/// understand is never guessed into Filled or Canceled.
fn map_order_status(s: &str) -> OrderStatus {
    match s {
        "open" | "triggered" => OrderStatus::Open,
        "filled" => OrderStatus::Filled,
        s if s == "canceled" || s.ends_with("Canceled") => OrderStatus::Canceled,
        s if s == "rejected" || s.ends_with("Rejected") => OrderStatus::Rejected,
        _ => OrderStatus::Unresolved,
    }
}

/// Parse one `orderStatus` response into an OrderInfo. `fills_avg`
/// is the volume-weighted average fill price from the fills query
/// (None when the order never filled or the fills query failed — the
/// caller falls back to the limit price and logs it).
/// TP/SL purpose from the exchange's human-readable order type
/// ("Take Profit Market" / "Stop Loss Market"); None when the type
/// does not say — plain `openOrders` reports "Trigger Market",
/// which carries no tp/sl, so the caller derives it from the
/// position or keeps the placement intent's value (see
/// `apply_query`).
fn tpsl_from_order_type(order_type: &str) -> Option<String> {
    if order_type.contains("Take Profit") {
        Some("tp".to_string())
    } else if order_type.contains("Stop") {
        Some("sl".to_string())
    } else {
        None
    }
}

pub(crate) fn parse_order_status_response(
    v: &Value,
    exchange_id: &str,
    account_id: &str,
    cloid: &str,
    fills_avg: Option<f64>,
) -> Result<OrderInfo, VenueError> {
    if v["status"].as_str() == Some(crate::core::error::UNKNOWN_OID) {
        return Err(VenueError::rejected(
            crate::core::error::UNKNOWN_OID.to_string(),
        ));
    }
    let inner = &v["order"];
    let o = &inner["order"];
    if o.is_null() {
        return Err(VenueError::transport("订单状态响应无法解析".to_string()));
    }
    let status = map_order_status(inner["status"].as_str().unwrap_or(""));
    let orig_sz = f64_from(&o["origSz"]);
    let remaining = f64_from(&o["sz"]);
    let filled = (orig_sz - remaining).max(0.0);
    let status = if status == OrderStatus::Open && filled > 0.0 {
        OrderStatus::PartiallyFilled
    } else {
        status
    };
    let limit_px = f64_from(&o["limitPx"]);
    let avg = if filled > 0.0 { fills_avg } else { None };
    let tif = o["tif"].as_str().unwrap_or("Gtc");
    // A trigger order's TIF is meaningless (it fires at market);
    // record it as "trigger" so the type tells the truth.
    let is_trigger = o["isTrigger"].as_bool().unwrap_or(false);
    let order_type = if is_trigger {
        "trigger".to_string()
    } else {
        match tif {
            "Alo" => "post_only",
            "Ioc" => "ioc",
            _ => "limit",
        }
        .to_string()
    };
    Ok(OrderInfo {
        order_id: o["oid"].as_u64().map(|n| n.to_string()).unwrap_or_default(),
        client_order_id: o["cloid"]
            .as_str()
            .map(|c| c.to_string())
            .filter(|c| !c.is_empty())
            .unwrap_or_else(|| cloid.to_string()),
        exchange_id: exchange_id.to_string(),
        account_id: account_id.to_string(),
        symbol: o["coin"].as_str().unwrap_or("").to_string(),
        side: hl_side_to_side(o["side"].as_str().unwrap_or("B")),
        order_type,
        status,
        price: Some(limit_px),
        quantity: orig_sz,
        filled_quantity: filled,
        remaining_quantity: remaining,
        average_fill_price: avg,
        error: None,
        trigger_px: if is_trigger {
            Some(f64_from(&o["triggerPx"])).filter(|p| *p > 0.0)
        } else {
            None
        },
        tpsl: if is_trigger {
            tpsl_from_order_type(o["orderType"].as_str().unwrap_or(""))
        } else {
            None
        },
        // A queried record carries no origin; the caller keeps the
        // stored one (see `apply_query`). "manual" is only the
        // placeholder for a record the store has never seen.
        origin: "manual".to_string(),
        created_at: o["timestamp"].as_i64().unwrap_or(0),
        updated_at: inner["statusTimestamp"].as_i64().unwrap_or(0),
        reduce_only: o["reduceOnly"].as_bool().unwrap_or(false),
        is_position_tpsl: o["isPositionTpsl"].as_bool().unwrap_or(false),
    })
}

/// Parse an `openOrders` response into wire orders.
pub(crate) fn parse_open_orders(
    v: &Value,
    exchange_id: &str,
    account_id: &str,
) -> Result<Vec<Order>, String> {
    let arr = v
        .as_array()
        .ok_or_else(|| "挂单列表响应无法解析".to_string())?;
    Ok(arr
        .iter()
        .filter_map(|o| {
            let oid = o["oid"].as_u64()?;
            let is_trigger = o["isTrigger"].as_bool().unwrap_or(false);
            Some(Order {
                order_id: oid.to_string(),
                // The exchange returns the cloid when the order was
                // placed with one (null otherwise). It must be kept:
                // without it a website / restarted-session order can
                // only be cancelled by oid, and its post-cancel
                // reconcile has no cloid to query by.
                client_order_id: o["cloid"].as_str().unwrap_or("").to_string(),
                exchange_id: exchange_id.to_string(),
                account_id: account_id.to_string(),
                symbol: o["coin"].as_str().unwrap_or("").to_string(),
                side: hl_side_to_side(o["side"].as_str().unwrap_or("B")),
                order_type: if is_trigger {
                    "trigger".to_string()
                } else {
                    "limit".to_string()
                },
                quantity: f64_from(&o["sz"]),
                price: Some(f64_from(&o["limitPx"])),
                status: OrderStatus::Open,
                ts: o["timestamp"].as_i64().unwrap_or(0),
                trigger_px: if is_trigger {
                    Some(f64_from(&o["triggerPx"])).filter(|p| *p > 0.0)
                } else {
                    None
                },
                tpsl: if is_trigger {
                    tpsl_from_order_type(o["orderType"].as_str().unwrap_or(""))
                } else {
                    None
                },
                filled_quantity: 0.0,
                average_fill_price: None,
                reduce_only: o["reduceOnly"].as_bool().unwrap_or(false),
                is_position_tpsl: o["isPositionTpsl"].as_bool().unwrap_or(false),
            })
        })
        .collect())
}

/// Parse a `userFillsByTime` response into TradeInfo rows for one
/// oid. The exchange returns the fills newest-first; order here is
/// kept as returned (the store sorts by timestamp on display).
fn parse_fills(
    v: &Value,
    exchange_id: &str,
    account_id: &str,
    cloid: &str,
    oid: u64,
) -> Vec<TradeInfo> {
    let Some(arr) = v.as_array() else {
        return Vec::new();
    };
    arr.iter()
        .filter(|f| f["oid"].as_u64() == Some(oid))
        .map(|f| TradeInfo {
            trade_id: f["tid"].as_u64().map(|n| n.to_string()).unwrap_or_default(),
            exchange_id: exchange_id.to_string(),
            order_id: oid.to_string(),
            client_order_id: cloid.to_string(),
            account_id: account_id.to_string(),
            symbol: f["coin"].as_str().unwrap_or("").to_string(),
            side: hl_side_to_side(f["side"].as_str().unwrap_or("B")),
            price: f64_from(&f["px"]),
            quantity: f64_from(&f["sz"]),
            fee: Some(f64_from(&f["fee"])),
            fee_currency: Some(f["feeToken"].as_str().unwrap_or("USDC").trim().to_string()),
            timestamp: crate::venues::common::to_ms(f["time"].as_i64().unwrap_or(0)),
        })
        .collect()
}

/// HIP-3 dex offset from the null-filtered `perpDexs` name list:
/// the official SDK's rule (`hyperliquid/info.py`,
/// `for i, perp_dex in enumerate(self.perp_dexs()[1:])` →
/// `110000 + i * 10000`). `names` is that filtered list — the raw
/// response's `[0]` is the null main slot, so the 0-based index here
/// IS the SDK's `i`. (The old code subtracted 1 again and put `io`
/// at 190000 instead of 200000.)
fn dex_offset_for(names: &[String], dex: &str) -> Option<u32> {
    names
        .iter()
        .position(|n| n == dex)
        .map(|pos| 110_000 + pos as u32 * 10_000)
}

/// The wire "t" value: a limit order carries its TIF; a trigger
/// order carries isMarket / triggerPx / tpsl (HL docs: the "t" object
/// is either {"limit": {"tif": ...}} or {"trigger": {...}}).
pub(crate) enum OrderTypeWire<'a> {
    Limit(&'a str),
    Trigger {
        is_market: bool,
        trigger_px: &'a str,
        tpsl: &'a str,
    },
}

/// Build the signed order action — msgpack form (for the signature)
/// and JSON form (for the POST body) — from the already-wired
/// strings. Key order follows the official SDK
/// (`order_request_to_order_wire` / `order_wires_to_order_action`).
///
/// D8: `p` is the worst-acceptable (limit) price even for a market
/// trigger (isMarket=true) — the official SDK example
/// `basic_tpsl.py` sets the stop's limit ~3-4% beyond the trigger
/// and the take-profit's limit equal to it, so a stop whose `p`
/// equals its trigger can rest unfilled through a gap. The caller
/// (execution::place_order) pre-buffers a stop-loss `p` by
/// SL_SLIPPAGE_BPS; a take-profit's `p` is its trigger price. This
/// builder only wires the strings it is given.
/// a, b, p, s, r, t, c inside each order; type, orders, grouping
/// outside. Grouping follows the variant: a trigger order is a
/// position TP/SL ("positionTpsl"), a plain order is ungrouped ("na").
/// The golden-vector test in `super::signing` covers this builder
/// against the SDK's own bytes, so a key-order slip here fails loudly.
pub(crate) fn build_order_action<'a>(
    asset: u32,
    is_buy: bool,
    price: &'a str,
    qty: &'a str,
    reduce_only: bool,
    order_type: OrderTypeWire<'a>,
    cloid: &'a str,
) -> (Mp<'a>, serde_json::Value) {
    let (t_mp, t_json, grouping) = match order_type {
        OrderTypeWire::Limit(tif) => (
            Mp::Map(vec![("limit", Mp::Map(vec![("tif", Mp::Str(tif))]))]),
            serde_json::json!({"limit": {"tif": tif}}),
            "na",
        ),
        OrderTypeWire::Trigger {
            is_market,
            trigger_px,
            tpsl,
        } => (
            Mp::Map(vec![(
                "trigger",
                Mp::Map(vec![
                    ("isMarket", Mp::Bool(is_market)),
                    ("triggerPx", Mp::Str(trigger_px)),
                    ("tpsl", Mp::Str(tpsl)),
                ]),
            )]),
            serde_json::json!({"trigger": {"isMarket": is_market, "triggerPx": trigger_px, "tpsl": tpsl}}),
            "positionTpsl",
        ),
    };
    let action_mp = Mp::Map(vec![
        ("type", Mp::Str("order")),
        (
            "orders",
            Mp::Array(vec![Mp::Map(vec![
                ("a", Mp::UInt(asset as u64)),
                ("b", Mp::Bool(is_buy)),
                ("p", Mp::Str(price)),
                ("s", Mp::Str(qty)),
                ("r", Mp::Bool(reduce_only)),
                ("t", t_mp),
                ("c", Mp::Str(cloid)),
            ])]),
        ),
        ("grouping", Mp::Str(grouping)),
    ]);
    let action_json = serde_json::json!({
        "type": "order",
        "orders": [{
            "a": asset,
            "b": is_buy,
            "p": price,
            "s": qty,
            "r": reduce_only,
            "t": t_json,
            "c": cloid,
        }],
        "grouping": grouping,
    });
    (action_mp, action_json)
}

/// Parse one `statuses` entry of a place-order response (D10 §1):
/// `filled` carries the fill (`totalSz` is the filled size — for a
/// partial IOC, NOT the requested qty — and `avgPx` the fill price),
/// `resting` the resting oid, `error` the exchange's own message
/// (recorded verbatim, no wrapper), anything else is an unknown
/// outcome — never guessed. Returns (oid, status, filled_qty,
/// avg_px); the filled pair is (0, 0) unless the status is Filled.
/// Hyperliquid / Entropy official `IocCancel` response: an IOC order that
/// could not immediately match any resting orders is a normal zero-fill cancel,
/// NOT a hard exchange rejection.
pub(crate) fn is_ioc_no_match_error(err: &str) -> bool {
    err.to_ascii_lowercase()
        .contains("order could not immediately match")
}

/// Reconcile an exchange `statuses[0]` result against the requested quantity:
/// for IOC/market orders that only partially filled (`fill_qty + eps < aligned_qty`),
/// Hyperliquid reports `filled` with `totalSz < requested` and cancels the remainder;
/// surface `OrderStatus::Canceled` with `filled_quantity: fill_qty` instead of `Filled`.
pub(crate) fn finalize_place_order_status(
    raw_status: OrderStatus,
    is_ioc: bool,
    aligned_qty: f64,
    fill_qty: f64,
) -> (OrderStatus, f64) {
    let eps = 1e-9_f64.max(aligned_qty * 1e-6);
    if raw_status == OrderStatus::Filled && is_ioc && fill_qty + eps < aligned_qty {
        (OrderStatus::Canceled, fill_qty)
    } else if raw_status == OrderStatus::Filled || raw_status == OrderStatus::PartiallyFilled {
        (raw_status, fill_qty)
    } else {
        (raw_status, 0.0)
    }
}

/// Recover the exchange `oid` of a newly placed trigger order when Hyperliquid
/// responds with `"waitingForTrigger"` (which carries no `oid`).
pub(crate) fn find_trigger_order_oid_in_open(
    orders: &[Order],
    cloid: &str,
    symbol: &str,
    side: &str,
    trigger_px: f64,
) -> Option<String> {
    if !cloid.is_empty() {
        if let Some(found) = orders
            .iter()
            .find(|o| !o.order_id.is_empty() && o.client_order_id == cloid)
        {
            return Some(found.order_id.clone());
        }
    }
    let tol = (trigger_px.abs() * 1e-6).max(1e-6);
    orders
        .iter()
        .find(|o| {
            !o.order_id.is_empty()
                && o.symbol == symbol
                && o.side.eq_ignore_ascii_case(side)
                && (o.order_type.eq_ignore_ascii_case("trigger") || o.tpsl.is_some() || o.is_position_tpsl)
                && o.reduce_only
                && o.trigger_px.is_some_and(|p| (p - trigger_px).abs() <= tol)
        })
        .map(|o| o.order_id.clone())
}

fn parse_place_status(first: &Value) -> VenueResult<(String, OrderStatus, f64, f64)> {
    if let Some(resting) = first.get("resting") {
        Ok((
            resting["oid"]
                .as_u64()
                .filter(|&n| n > 0)
                .map(|n| n.to_string())
                .unwrap_or_default(),
            OrderStatus::Open,
            0.0,
            0.0,
        ))
    } else if let Some(filled) = first.get("filled") {
        Ok((
            filled["oid"]
                .as_u64()
                .filter(|&n| n > 0)
                .map(|n| n.to_string())
                .unwrap_or_default(),
            OrderStatus::Filled,
            f64_from(&filled["totalSz"]),
            f64_from(&filled["avgPx"]),
        ))
    } else if first.as_str() == Some("waitingForTrigger") {
        Ok((String::new(), OrderStatus::Open, 0.0, 0.0))
    } else if let Some(err) = first.get("error").and_then(|e| e.as_str()) {
        if is_ioc_no_match_error(err) {
            Ok((String::new(), OrderStatus::Canceled, 0.0, 0.0))
        } else {
            Err(VenueError::rejected(err.to_string()))
        }
    } else {
        Err(VenueError::UnknownOutcome(
            "下单响应状态无法识别，订单状态未知".to_string(),
        ))
    }
}

impl HyperliquidAdapter {
    /// Resolve a catalog symbol to `(asset_index, sz_decimals, only_isolated)`,
    /// using the cached meta universe (5 min TTL) (N36).
    async fn resolve_asset_info_with_mode(
        &self,
        symbol: &str,
        risk_reducing: bool,
    ) -> Result<(u32, u8, bool), VenueError> {
        let primary_dex = self.dex_name();
        let use_main_fallback = !primary_dex.is_empty() && !symbol.contains(':');
        let dex = if use_main_fallback { "" } else { primary_dex };
        let dex_is_isolated = !dex.is_empty();
        let (meta_slot, refreshing) = if use_main_fallback {
            (&self.main_asset_meta, &self.main_asset_meta_refreshing)
        } else {
            (&self.asset_meta, &self.asset_meta_refreshing)
        };
        let http = self.http();
        let cool_down = self.cool_down.clone();
        let dex_owned = dex.to_string();
        resolve_asset_info_swr(
            meta_slot,
            refreshing,
            symbol,
            &dex_owned,
            dex_is_isolated,
            move |body| {
                let http = http.clone();
                let cool_down = cool_down.clone();
                async move { post_info_http_with_mode(&http, &cool_down, body, risk_reducing).await }
            },
        )
        .await
    }

    async fn resolve_asset_info(&self, symbol: &str) -> Result<(u32, u8, bool), VenueError> {
        self.resolve_asset_info_with_mode(symbol, false).await
    }

    async fn resolve_asset_with_decimals(
        &self,
        symbol: &str,
        risk_reducing: bool,
    ) -> Result<(u32, u8), VenueError> {
        self.resolve_asset_info_with_mode(symbol, risk_reducing)
            .await
            .map(|(a, d, _)| (a, d))
    }

    async fn resolve_asset(&self, symbol: &str, risk_reducing: bool) -> Result<u32, VenueError> {
        self.resolve_asset_info_with_mode(symbol, risk_reducing)
            .await
            .map(|(a, _, _)| a)
    }

    /// One `orderStatus` lookup. `numeric` posts the id as a JSON
    /// number (a real oid); otherwise it is posted as a string (a
    /// cloid). The two forms must never be confused: the exchange
    /// rejects a decimal oid sent as a string (verified live
    /// 2026-11-26), and the parse below needs the id back as the
    /// fallback `client_order_id` for orders the exchange reports
    /// without one.
    async fn query_order(&self, id: &str, numeric: bool) -> VenueResult<OrderInfo> {
        let oid_json = if numeric {
            let n: u64 = id
                .parse()
                .map_err(|_| VenueError::rejected("订单号无法解析".to_string()))?;
            serde_json::json!(n)
        } else {
            Value::String(id.to_string())
        };
        let v = self
            .post_info(serde_json::json!({
                "type": "orderStatus",
                "user": self.address,
                "oid": oid_json,
            }))
            .await?;
        // Fill details need the oid + order time; fetch them first so
        // the average price below is real, not the limit price.
        let mut fills_avg = None;
        if let Some(o) = v["order"]["order"].as_object() {
            let oid = o["oid"].as_u64().unwrap_or(0);
            let ts = o["timestamp"].as_i64().unwrap_or(0);
            let orig_sz = o["origSz"].as_str().and_then(|s| s.parse::<f64>().ok()).unwrap_or(0.0);
            let rem_sz = o["sz"].as_str().and_then(|s| s.parse::<f64>().ok()).unwrap_or(orig_sz);
            if oid != 0 && ts > 0 && orig_sz > rem_sz + 1e-12 {
                fills_avg = self.fills_avg(oid, ts).await;
            }
        }
        parse_order_status_response(&v, &self.id, &self.account_id, id, fills_avg)
    }

    /// Volume-weighted average fill price of one order, from
    /// `userFillsByTime` (matched by oid). `None` when there are no
    /// fills yet or the query fails — the caller falls back to the
    /// limit price and logs it.
    async fn fills_avg(&self, oid: u64, created_at_ms: i64) -> Option<f64> {
        let v = self
            .post_info(serde_json::json!({
                "type": "userFillsByTime",
                "user": self.address,
                "startTime": created_at_ms,
                "aggregateByTime": true,
            }))
            .await
            .ok()?;
        let arr = v.as_array()?;
        compute_fills_vwap(arr, oid)
    }
}

fn compute_fills_vwap(arr: &[Value], oid: u64) -> Option<f64> {
    let mut qty = 0.0f64;
    let mut notional = 0.0f64;
    for f in arr {
        if f["oid"].as_u64() != Some(oid) {
            continue;
        }
        let sz = f64_from(&f["sz"]);
        let px = f64_from(&f["px"]);
        let prod = sz * px;
        if !sz.is_finite() || sz <= 0.0 || !px.is_finite() || px <= 0.0 || !prod.is_finite() {
            continue;
        }
        qty += sz;
        notional += prod;
    }
    (qty > 0.0)
        .then_some(notional / qty)
        .filter(|p| p.is_finite() && *p > 0.0)
}


async fn post_info_http_with_mode(
    http: &reqwest::Client,
    cool_down: &crate::venues::common::CoolDown,
    body: Value,
    risk_reducing: bool,
) -> Result<Value, VenueError> {
    if risk_reducing {
        cool_down.check_risk_reducing("Hyperliquid")?;
        let (status, text) = crate::net::send_read_text(|| http.post(super::HL_INFO_URL).json(&body))
            .await
            .map_err(|e| VenueError::transport(format!("Hyperliquid POST failed: {e}")))?;
        if !status.is_success() {
            cool_down.note_read_http_status(status);
            let code = status.as_u16();
            let snippet = crate::venues::common::sanitize_http_error_body(&text, 200);
            let msg = format!("Hyperliquid HTTP {code}: {snippet}");
            if code == 418 || code == 429 {
                return Err(VenueError::rate_limited(Some(code as i64), msg));
            }
            return Err(VenueError::transport(msg));
        }
        return serde_json::from_str::<Value>(&text).map_err(|e| {
            let snippet = crate::venues::common::sanitize_http_error_body(&text, 200);
            VenueError::transport(format!("Hyperliquid JSON decode failed: {e} ({snippet})"))
        });
    }
    crate::venues::common::post_json_with_cooldown(
        http,
        super::HL_INFO_URL,
        &body,
        cool_down,
        "Hyperliquid",
        false,
    )
    .await
}

async fn post_info_http(
    http: &reqwest::Client,
    cool_down: &crate::venues::common::CoolDown,
    body: Value,
) -> Result<Value, VenueError> {
    post_info_http_with_mode(http, cool_down, body, false).await
}

fn lookup_asset_in_meta(m: &AssetMeta, symbol: &str, dex_is_isolated: bool) -> Option<(u32, u8, bool)> {
    m.universe.iter().position(|n| n == symbol).map(|i| {
        (
            m.dex_offset + i as u32,
            m.sz_decimals.get(i).copied().unwrap_or(0),
            dex_is_isolated || m.only_isolated.get(i).copied().unwrap_or(false),
        )
    })
}

async fn fetch_asset_meta_with<F, Fut>(
    dex: &str,
    dex_is_isolated: bool,
    post: F,
) -> Result<AssetMeta, VenueError>
where
    F: Fn(Value) -> Fut,
    Fut: std::future::Future<Output = Result<Value, VenueError>>,
{
    let mut meta_body = serde_json::json!({"type": "meta"});
    if !dex.is_empty() {
        meta_body["dex"] = Value::String(dex.to_string());
    }
    let (meta, dexs_opt) = if !dex.is_empty() {
        let (m_res, d_res) = tokio::join!(
            post(meta_body),
            post(serde_json::json!({"type": "perpDexs"}))
        );
        (m_res?, Some(d_res?))
    } else {
        (post(meta_body).await?, None)
    };
    let universe: Vec<String> = meta["universe"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|u| u["name"].as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let sz_decimals: Vec<u8> = meta["universe"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|u| u["szDecimals"].as_u64().unwrap_or(0).min(u8::MAX as u64) as u8)
                .collect()
        })
        .unwrap_or_default();
    let only_isolated: Vec<bool> = meta["universe"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .map(|u| dex_is_isolated || u["onlyIsolated"].as_bool().unwrap_or(false))
                .collect()
        })
        .unwrap_or_default();
    if universe.is_empty() {
        return Err(VenueError::rejected(
            "Hyperliquid 标的列表为空，无法解析标的".to_string(),
        ));
    }
    let dex_offset = if let Some(dexs) = dexs_opt {
        let names: Vec<String> = dexs
            .as_array()
            .map(|arr| {
                arr.iter()
                    .skip(1)
                    .map(|d| d["name"].as_str().unwrap_or("").to_string())
                    .collect()
            })
            .unwrap_or_default();
        dex_offset_for(&names, dex).ok_or_else(|| {
            VenueError::rejected(format!("交易所未返回 {dex} dex，无法解析标的"))
        })?
    } else {
        0u32
    };
    Ok(AssetMeta {
        fetched_at: Instant::now(),
        universe,
        sz_decimals,
        only_isolated,
        dex_offset,
    })
}

fn spawn_swr_meta_refresh<F, Fut>(
    meta_slot: &Arc<Mutex<Option<AssetMeta>>>,
    refreshing: &Arc<AtomicBool>,
    dex: String,
    dex_is_isolated: bool,
    post: F,
) where
    F: Fn(Value) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Value, VenueError>> + Send + 'static,
{
    if refreshing
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }
    let slot = Arc::clone(meta_slot);
    let flag = Arc::clone(refreshing);
    tokio::spawn(async move {
        if let Ok(fresh) = fetch_asset_meta_with(&dex, dex_is_isolated, post).await {
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(fresh);
        }
        flag.store(false, Ordering::Release);
    });
}

async fn resolve_asset_info_swr<F, Fut>(
    meta_slot: &Arc<Mutex<Option<AssetMeta>>>,
    refreshing: &Arc<AtomicBool>,
    symbol: &str,
    dex: &str,
    dex_is_isolated: bool,
    post: F,
) -> Result<(u32, u8, bool), VenueError>
where
    F: Fn(Value) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Value, VenueError>> + Send + 'static,
{
    let cached_hit = {
        let cache = meta_slot.lock().unwrap_or_else(|e| e.into_inner());
        cache.as_ref().map(|m| {
            let stale = m.fetched_at.elapsed() >= ASSET_META_TTL;
            (lookup_asset_in_meta(m, symbol, dex_is_isolated), stale)
        })
    };
    if let Some((hit, stale)) = cached_hit {
        if let Some(found) = hit {
            if stale {
                spawn_swr_meta_refresh(
                    meta_slot,
                    refreshing,
                    dex.to_string(),
                    dex_is_isolated,
                    post,
                );
            }
            return Ok(found);
        }
        if !stale {
            return Err(VenueError::rejected(format!(
                "{symbol} 不在该交易所的标的列表中"
            )));
        }
        // Stale cache miss (e.g. newly listed symbol): fall through to synchronous refresh.
    }
    let fresh = fetch_asset_meta_with(dex, dex_is_isolated, post).await?;
    let found = lookup_asset_in_meta(&fresh, symbol, dex_is_isolated)
        .ok_or_else(|| VenueError::rejected(format!("{symbol} 不在该交易所的标的列表中")))?;
    *meta_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(fresh);
    Ok(found)
}

impl HyperliquidAdapter {
    fn spawn_asset_meta_prewarm(&self) {
        let http = self.http();
        let cool_down = self.cool_down.clone();
        let dex = self.dex_name().to_string();
        let dex_is_isolated = !dex.is_empty();
        spawn_swr_meta_refresh(
            &self.asset_meta,
            &self.asset_meta_refreshing,
            dex,
            dex_is_isolated,
            move |body| {
                let http = http.clone();
                let cool_down = cool_down.clone();
                async move { post_info_http(&http, &cool_down, body).await }
            },
        );
        if self.dex.is_some() {
            let http = self.http();
            let cool_down = self.cool_down.clone();
            spawn_swr_meta_refresh(
                &self.main_asset_meta,
                &self.main_asset_meta_refreshing,
                String::new(),
                false,
                move |body| {
                    let http = http.clone();
                    let cool_down = cool_down.clone();
                    async move { post_info_http(&http, &cool_down, body).await }
                },
            );
        }
    }
}

#[async_trait]
impl ExchangeAdapter for HyperliquidAdapter {
    fn id(&self) -> &str {
        &self.id
    }
    fn name(&self) -> &str {
        if self.dex.is_some() {
            "Entropy"
        } else {
            "Hyperliquid"
        }
    }

    async fn connect(&self) -> VenueResult<()> {
        crate::core::util::lock_recover(super::active_hl_adapters()).insert(
            self.account_id.clone(),
            (self.instance_id, self.address.clone(), self.id.clone()),
        );
        self.running.store(true, Ordering::SeqCst);
        self.spawn_agent_expiry_preflight();
        self.spawn_asset_meta_prewarm();
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        crate::venues::common::rest_poll_clear(&format!("{}:{}", self.id, self.account_id));
        self.unregister_active_adapter();
        self.running.store(false, Ordering::SeqCst);
        self.stop.notify_waiters();
        self.wake.notify_waiters();
        Ok(())
    }

    fn trigger_ws_reconnect(&self) {
        self.base.trigger_ws_reconnect();
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        let dex = self.dex_name();
        if dex.is_empty() {
            let body = serde_json::json!({
                "type": "frontendOpenOrders",
                "user": self.address,
            });
            let v = self.post_info(body).await?;
            return parse_open_orders(&v, &self.id, &self.account_id).map_err(VenueError::transport);
        }
        // When a sibling Hyperliquid main-dex account shares this wallet,
        // it owns main-dex open orders; Entropy only tracks its own `dex` leg
        // to avoid cross-account order hijacking.
        let body_io = serde_json::json!({
            "type": "frontendOpenOrders",
            "user": self.address,
            "dex": dex,
        });
        if self.has_sibling_main_hl_account() {
            let io_val = self.post_info(body_io).await?;
            let mut merged = Vec::new();
            let mut seen = std::collections::HashSet::new();
            let orders = parse_open_orders(&io_val, &self.id, &self.account_id)
                .map_err(VenueError::transport)?;
            for o in orders {
                if super::account_ws::coin_matches_dex(&o.symbol, dex)
                    && seen.insert(o.order_id.clone())
                {
                    merged.push(o);
                }
            }
            return Ok(merged);
        }
        // Standalone Entropy balances/positions merge `main` + `io`, so open
        // orders query both legs (deduped by order_id) so website orders on
        // either dex always appear in DeUn.
        let body_main = serde_json::json!({
            "type": "frontendOpenOrders",
            "user": self.address,
        });
        let (res_io, res_main) = tokio::join!(self.post_info(body_io), self.post_info(body_main));
        let io_val = res_io?;
        let main_val = res_main?;
        let mut merged = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for o in parse_open_orders(&io_val, &self.id, &self.account_id)
            .map_err(VenueError::transport)?
        {
            if seen.insert(o.order_id.clone()) {
                merged.push(o);
            }
        }
        let main_orders = parse_open_orders(&main_val, &self.id, &self.account_id)
            .map_err(VenueError::transport)?;
        let (foreign_oids, foreign_cloids) =
            super::account_ws::foreign_order_keys(&self.orders, &self.account_id);
        for o in main_orders {
            if foreign_oids.contains(&o.order_id)
                || (!o.client_order_id.is_empty()
                    && foreign_cloids.contains(&o.client_order_id))
            {
                continue;
            }
            if seen.insert(o.order_id.clone()) {
                merged.push(o);
            }
        }
        Ok(merged)
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        let (_secret, agent_addr) = self.signing_key()?;
        let (asset, sz_decimals) = self
            .resolve_asset_with_decimals(&req.symbol, req.reduce_only)
            .await?;
        let price = req
            .price
            .filter(|p| p.is_finite() && *p > 0.0)
            .ok_or_else(|| VenueError::rejected("限价单必须有大于 0 的价格".to_string()))?;
        if !req.quantity.is_finite() || req.quantity <= 0.0 {
            return Err(VenueError::rejected("下单数量必须大于 0".to_string()));
        }
        let trigger_is_market = req.trigger_is_market.or(req.is_market).unwrap_or(true);
        let is_taker = (req.trigger_px.is_some() && trigger_is_market)
            || matches!(req.order_type.as_str(), "ioc" | "market");
        let price_wire = align_hl_price(price, sz_decimals, req.side == "buy", is_taker)
            .map_err(VenueError::rejected)?;
        let aligned_price = price_wire.parse::<f64>().unwrap_or(price);
        if sz_decimals > 28 {
            return Err(VenueError::rejected(format!(
                "标的精度 szDecimals 超出范围：{sz_decimals}"
            )));
        }
        let qty_step =
            rust_decimal::Decimal::try_new(1, u32::from(sz_decimals)).map_err(|_| {
                VenueError::rejected(format!("标的精度 szDecimals 超出范围：{sz_decimals}"))
            })?;
        let qty_dec = crate::core::precision::align_down(
            crate::core::precision::to_decimal(req.quantity),
            qty_step,
        );
        if qty_dec <= rust_decimal::Decimal::ZERO {
            return Err(VenueError::rejected(
                "归整后数量不大于 0，无法下单".to_string(),
            ));
        }
        let qty_wire = crate::venues::common::format_decimal(qty_dec);
        let qty_f64 = rust_decimal::prelude::ToPrimitive::to_f64(&qty_dec).unwrap_or(0.0);
        let aligned_qty = qty_wire.parse::<f64>().unwrap_or(qty_f64);
        let is_ioc =
            req.trigger_px.is_none() && matches!(req.order_type.as_str(), "ioc" | "market");
        let cloid = match req.client_order_id.as_deref().filter(|c| !c.is_empty()) {
            Some(c) => validate_hl_cloid(c).map_err(VenueError::rejected)?,
            None => signing::generate_cloid(),
        };
        let trigger_px_wire: String;
        let mut aligned_trigger_px: Option<f64> = None;
        let order_type = if let Some(tp) = req.trigger_px {
            if !tp.is_finite() || tp <= 0.0 {
                return Err(VenueError::rejected("触发价必须大于 0".to_string()));
            }
            let tpsl = match req.tpsl.as_deref() {
                Some(tag @ ("tp" | "sl")) => tag,
                _ => {
                    return Err(VenueError::rejected(
                        "触发单必须指定 tpsl 为 tp 或 sl".to_string(),
                    ))
                }
            };
            let earlier_up = (req.side == "buy" && tpsl == "tp")
                || (req.side != "buy" && tpsl == "sl");
            // align_hl_price rounds UP when (is_buy && is_taker) || (!is_buy && !is_taker)
            let hl_is_taker = earlier_up == (req.side == "buy");
            trigger_px_wire = align_hl_price(tp, sz_decimals, req.side == "buy", hl_is_taker)
                .map_err(VenueError::rejected)?;
            aligned_trigger_px = trigger_px_wire.parse::<f64>().ok().or(Some(tp));
            OrderTypeWire::Trigger {
                is_market: trigger_is_market,
                trigger_px: &trigger_px_wire,
                tpsl,
            }
        } else {
            let tif = match req.order_type.as_str() {
                "limit" => "Gtc",
                "post_only" => "Alo",
                "ioc" | "market" => "Ioc",
                other => {
                    return Err(VenueError::rejected(format!(
                        "不支持的订单类型：{other}（仅支持 limit / post_only / ioc / market）"
                    )))
                }
            };
            OrderTypeWire::Limit(tif)
        };
        let nonce = NonceAllocator::next(&agent_addr);
        let (action_mp, action_json) = build_order_action(
            asset,
            req.side == "buy",
            &price_wire,
            &qty_wire,
            req.reduce_only,
            order_type,
            &cloid,
        );
        let expires_after = if !req.reduce_only && req.trigger_px.is_none() {
            req.expires_after_ms.filter(|&ms| ms > 0).map(|ms| ms as u64)
        } else {
            None
        };
        let v = self
            .post_exchange_with_expiry(
                action_json,
                &action_mp,
                nonce,
                req.reduce_only,
                expires_after,
            )
            .await?;
        if v["status"].as_str() == Some("err") {
            let reason = crate::venues::common::sanitize_http_error_body(
                v["response"].as_str().unwrap_or("未知原因"),
                200,
            );
            return Err(VenueError::rejected(format!("交易所拒绝下单：{reason}")));
        }
        let statuses = v["response"]["data"]["statuses"]
            .as_array()
            .ok_or_else(|| {
                VenueError::UnknownOutcome("下单响应中没有订单状态，订单状态未知".to_string())
            })?;
        let first = statuses.first().ok_or_else(|| {
            VenueError::UnknownOutcome("下单响应中没有订单状态，订单状态未知".to_string())
        })?;
        let (mut oid, raw_status, fill_qty, fill_px) = parse_place_status(first)?;
        if oid.is_empty() && raw_status == OrderStatus::Open {
            if let Some(trig_px) = aligned_trigger_px {
                if let Some(cached) = self.orders.get_for_account(&self.account_id, &cloid).filter(|o| !o.order_id.is_empty()) {
                    oid = cached.order_id;
                } else if let Ok(open_orders) = self.get_open_orders(&req.account_id).await {
                    if let Some(recovered) = find_trigger_order_oid_in_open(
                        &open_orders,
                        &cloid,
                        &req.symbol,
                        &req.side,
                        trig_px,
                    ) {
                        oid = recovered;
                    }
                }
            }
        }
        let (status, filled_quantity) =
            finalize_place_order_status(raw_status, is_ioc, aligned_qty, fill_qty);
        Ok(Order {
            order_id: oid,
            client_order_id: cloid,
            exchange_id: self.id.clone(),
            account_id: req.account_id,
            symbol: req.symbol,
            side: req.side,
            order_type: req.order_type,
            quantity: aligned_qty,
            price: Some(if filled_quantity > 0.0 && fill_px > 0.0 {
                fill_px
            } else {
                aligned_price
            }),
            status,
            ts: now_ms(),
            trigger_px: aligned_trigger_px,
            tpsl: req.tpsl,
            filled_quantity,
            average_fill_price: if filled_quantity > 0.0 && fill_px > 0.0 {
                Some(fill_px)
            } else {
                None
            },
            reduce_only: req.reduce_only,
            is_position_tpsl: req.trigger_px.is_some(),
        })
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        let (_secret, agent_addr) = self.signing_key()?;
        let asset = self.resolve_asset(symbol, true).await?;
        let normalized_cloid: String;
        // Hyperliquid fast-cancel (`f: true`) is strictly for non-trigger orders;
        // trigger cancels reject `f: true` and `f: false` must be omitted.
        let use_fast_cancel = self
            .orders
            .get_by_account_oid(&self.account_id, order_id)
            .or_else(|| self.orders.get_for_account(&self.account_id, order_id))
            .is_some_and(|o| o.trigger_px.is_none() && !o.is_position_tpsl && o.tpsl.is_none() && !o.order_type.eq_ignore_ascii_case("trigger"));
        let (action_mp, action_json) = if order_id.starts_with("0x") || order_id.starts_with("0X") {
            normalized_cloid = validate_hl_cloid(order_id).map_err(VenueError::rejected)?;
            (
                cancel_by_cloid_action_mp_with_fast(asset, &normalized_cloid, use_fast_cancel),
                cancel_by_cloid_action_json_with_fast(asset, &normalized_cloid, use_fast_cancel),
            )
        } else {
            let oid: u64 = order_id
                .parse()
                .map_err(|_| VenueError::rejected(format!("订单号格式不正确：{order_id}")))?;
            (
                cancel_action_mp_with_fast(asset, oid, use_fast_cancel),
                cancel_action_json_with_fast(asset, oid, use_fast_cancel),
            )
        };
        let nonce = NonceAllocator::next(&agent_addr);
        let v = self
            .post_exchange(action_json, &action_mp, nonce, true)
            .await?;
        if v["status"].as_str() == Some("err") {
            let reason = crate::venues::common::sanitize_http_error_body(
                v["response"].as_str().unwrap_or("未知原因"),
                200,
            );
            return Err(VenueError::rejected(format!("交易所拒绝撤单：{reason}")));
        }
        let statuses = v["response"]["data"]["statuses"]
            .as_array()
            .ok_or_else(|| {
                VenueError::UnknownOutcome("撤单响应中没有撤单状态，撤单结果未知".to_string())
            })?;
        let first = statuses.first().ok_or_else(|| {
            VenueError::UnknownOutcome("撤单响应中没有撤单状态，撤单结果未知".to_string())
        })?;
        if first.as_str() == Some("success") {
            Ok(())
        } else if let Some(err) = first.get("error").and_then(|e| e.as_str()) {
            // "Order was never placed, already canceled, or filled."
            // is a definite answer about the cancel, but NOT about the
            // order: the caller queries the order to find out which.
            let safe_err = crate::venues::common::sanitize_http_error_body(err, 200);
            Err(VenueError::rejected(format!("交易所拒绝撤单：{safe_err}")))
        } else {
            Err(VenueError::UnknownOutcome(
                "撤单响应状态无法识别，撤单结果未知".to_string(),
            ))
        }
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        // A decimal oid passed as a string is NOT a cloid: the
        // exchange rejects it with "Failed to deserialize the JSON
        // body into the target type" (verified live 2026-11-26), so
        // the post-cancel reconcile of an oid-only order silently
        // kept the old state. Route it to the numeric form instead.
        if !cloid.starts_with("0x") && !cloid.starts_with("0X") {
            if let Ok(oid) = cloid.parse::<u64>() {
                return self.query_order_by_oid(_account_id, oid).await;
            }
        }
        self.query_order(cloid, false).await
    }

    async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order(&oid.to_string(), true).await
    }

    async fn query_fills(&self, _account_id: &str, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        let info = self.query_order_by_cloid(_account_id, cloid).await?;
        let oid: u64 = info
            .order_id
            .parse()
            .map_err(|_| VenueError::rejected("订单号无法解析，无法查询成交".to_string()))?;
        let v = self
            .post_info(serde_json::json!({
                "type": "userFillsByTime",
                "user": self.address,
                "startTime": info.created_at,
                "aggregateByTime": true,
            }))
            .await?;
        Ok(parse_fills(&v, &self.id, &self.account_id, cloid, oid))
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        if leverage == 0 {
            return Err(VenueError::rejected("杠杆倍数必须大于 0".to_string()));
        }
        let (_secret, agent_addr) = self.signing_key()?;
        let (asset, _sz_dec, only_isolated) = self.resolve_asset_info(symbol).await?;
        // N36: main-dex `onlyIsolated` coins and HIP-3 builder dexes must send `isCross: false`.
        let is_cross = !only_isolated;
        let nonce = NonceAllocator::next(&agent_addr);
        let action_mp = update_leverage_action_mp(asset, is_cross, leverage);
        let action_json = update_leverage_action_json(asset, is_cross, leverage);
        let v = self
            .post_exchange(action_json, &action_mp, nonce, false)
            .await?;
        match v["status"].as_str() {
            Some("ok") => Ok(()),
            Some("err") => Err(VenueError::rejected(format!(
                "交易所拒绝设置杠杆：{}",
                crate::venues::common::sanitize_http_error_body(
                    v["response"].as_str().unwrap_or("未知原因"),
                    200,
                )
            ))),
            _ => Err(VenueError::UnknownOutcome(
                "设置杠杆响应状态无法识别".to_string(),
            )),
        }
    }

    async fn is_isolated_symbol(&self, symbol: &str) -> bool {
        if !self.dex_name().is_empty() && symbol.contains(':') {
            return true;
        }
        self.resolve_asset_info(symbol)
            .await
            .map(|(_, _, iso)| iso)
            .unwrap_or(false)
    }

    async fn update_isolated_margin(
        &self,
        symbol: &str,
        is_buy: bool,
        delta_usd: f64,
    ) -> VenueResult<()> {
        let ntli = usd_to_ntli(delta_usd).map_err(VenueError::rejected)?;
        if ntli == 0 {
            return Ok(());
        }
        let (_secret, agent_addr) = self.signing_key()?;
        let asset = self.resolve_asset(symbol, ntli > 0).await?;
        let nonce = NonceAllocator::next(&agent_addr);
        let action_mp = update_isolated_margin_action_mp(asset, is_buy, ntli);
        let action_json = update_isolated_margin_action_json(asset, is_buy, ntli);
        let v = self
            .post_exchange(action_json, &action_mp, nonce, ntli > 0)
            .await?;
        match v["status"].as_str() {
            Some("ok") => Ok(()),
            Some("err") => Err(VenueError::rejected(format!(
                "交易所拒绝划转逐仓保证金：{}",
                crate::venues::common::sanitize_http_error_body(
                    v["response"].as_str().unwrap_or("未知原因"),
                    200,
                )
            ))),
            _ => Err(VenueError::UnknownOutcome(
                "划转逐仓保证金响应状态无法识别".to_string(),
            )),
        }
    }

    async fn run(&self) {
        // Account sync is the REST poll loop plus the per-account
        // private WS: both run until the adapter stops.
        // Public market data still comes from the on-demand catalog,
        // never from a per-account connection.
        tokio::join!(self.rest_loop(), self.ws_loop());
    }

    /// The local fill estimate is skipped while the
    /// account WS is live — the full snapshot carries every fill.
    fn ws_healthy(&self) -> bool {
        self.base.ws_healthy()
    }

    /// Degraded is the stored WS flag (socket down or 30s without a frame).
    fn ws_degraded(&self) -> bool {
        self.base.ws_degraded()
    }

    fn supports_ws_trading(&self) -> bool {
        true
    }

    fn wake_sync(&self) {
        self.wake.notify_one();
    }

    async fn fetch_positions_rest(&self) -> Result<Option<Vec<crate::core::types::LivePosition>>, String> {
        self.fetch_account_state_with_force(true)
            .await
            .map(|s| Some(s.positions))
    }

    async fn query_funding_payments(
        &self,
        _account_id: &str,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<crate::core::types::FundingPayment>> {
        const PAGE_LIMIT: usize = 500;
        const MAX_PAGES: usize = 10;
        let mut cursor_start = since_ms.max(0);
        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();
        for _ in 0..MAX_PAGES {
            let body = serde_json::json!({
                "type": "userFunding",
                "user": self.address,
                "startTime": cursor_start,
            });
            let v = self.post_info(body).await?;
            let Some(arr) = v.as_array() else {
                break;
            };
            let max_ts = arr
                .iter()
                .filter_map(|e| e["time"].as_i64())
                .max();
            for p in parse_hl_user_funding(&v, symbol, cursor_start) {
                if seen.insert((p.ts_ms, p.symbol.clone(), p.amount_usd.to_bits())) {
                    out.push(p);
                }
            }
            if arr.len() < PAGE_LIMIT {
                break;
            }
            let Some(mt) = max_ts.filter(|&t| t >= cursor_start) else {
                break;
            };
            // W3-4: Advance to `mt` when progress is made (relying on `seen` for dedup)
            // so additional coins sharing the exact boundary millisecond are never skipped.
            cursor_start = if mt > cursor_start {
                mt
            } else {
                mt.saturating_add(1)
            };
        }
        Ok(out)
    }
}

/// Parse Hyperliquid/Entropy `userFunding` ledger entries for an exact `symbol`
/// (case-insensitive, keeping `io:BTC` isolated from mainnet `BTC`) since `since_ms`.
pub(crate) fn parse_hl_user_funding(
    v: &Value,
    symbol: &str,
    since_ms: i64,
) -> Vec<crate::core::types::FundingPayment> {
    let Some(arr) = v.as_array() else {
        return Vec::new();
    };
    let target = symbol.trim();
    if target.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    for entry in arr {
        let Some(ts_ms) = entry["time"].as_i64() else {
            continue;
        };
        if ts_ms < since_ms {
            continue;
        }
        let delta = &entry["delta"];
        if let Some(ty) = delta["type"].as_str() {
            if ty != "funding" {
                continue;
            }
        }
        let Some(coin) = delta["coin"].as_str() else {
            continue;
        };
        if !coin.eq_ignore_ascii_case(target) {
            continue;
        }
        let Some(amount_usd) = crate::core::util::parse_finite_f64(&delta["usdc"]) else {
            continue;
        };
        out.push(crate::core::types::FundingPayment {
            symbol: coin.to_string(),
            amount_usd,
            ts_ms,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// F2 evidence (2026-11-26, real `perpDexs` fetches — the full raw
    /// responses are archived under the goal workspace
    /// `evidence/perpdexs-*-2026-11-26.json`; the fixtures keep the
    /// name sequence, the only field the offset uses, in fetched
    /// order, null included): the SDK enumerates `perpDexs()[1:]`,
    /// so `io` — 10th raw, 9th after the null main slot — sits at
    /// 200000. The old formula subtracted 1 again and put it at
    /// 190000; on testnet (288 dexes) every dex past the first was
    /// 10000 short.
    const PERP_DEXS_MAINNET_JSON: &str =
        r#"[null,"xyz","flx","vntl","hyna","km","abcd","cash","para","mkts","io"]"#;
    const PERP_DEXS_TESTNET_JSON: &str = r#"[null,"test","unit","scam","felix","volmex","angry","TOON","VOLMEX","test21","pluto","zigg","i<3fl","KNETIQ",
"knetiq","ddot","venone","tstdex","vntls","oracle","hb","sports","aura","hybet","orange","sekai","flow","x","t",
"sekaw","gpu","qwerty","merrli","dex","olvb","nq","fx","nqz","btcx","woof","shiok","z","hbtwo","tndex","rrrrr",
"hbhb","stocks","nunchi","sqtwr","y","hypodd","strat","zdex","crayon","walao","slpy","tsts","mbx","food","meng",
"rawr","mmmg","msdx","wrld","hodd","xyz","flx","nmx","pyth","msda","ho","flsh","hyfl","csan","sedx","rbbt",
"rbte","demo","flxn","bsx","loh","xvm","dydx","fzx","abdc","fam","gato","bart","sss","owal","gg","fdnk","trve",
"odd","trv","qwrn","zzzz","gass","whtm","rip","sand","hmax","slob","hyfi","str","trov","erez","paef","mcd",
"birb","plsh","cnst","trvv","trvo","tvr","torv","tvro","tvor","hyna","tdex","neo","bhpx","yldx","dpro","wa",
"org","hfx","fxx","pmt","trva","trvb","perp","elxl","ddd","trvc","brd","axx","ddex","ab","etft","llll","nuts",
"jdo","otcm","xmas","rub","avtr","wgts","vrse","gst","otc","bee","trvd","unc","dddd","dxn","egrl","nyc","bmx",
"purr","vdex","narr","abcd","mox","angl","trvf","hnb","ggwp","plat","orma","ormb","ormc","ormd","orme","ormf",
"ormg","ormh","tngs","ormi","brnt","yex","ez","rbit","ysh","moo","guac","osrs","moom","idx","scpe","mag","frce",
"hodx","yoyo","cmdt","cmda","xoxo","idxx","cmdb","ycl","ohtn","zktx","soci","otni","nova","ani","soya","brs",
"tenx","jack","myx","pmas","dude","rsge","hov","dlx","dxx","dyel","blob","mooo","rolo","sejp","sjhu","dolo",
"sqxl","krzh","kwo","name","aha","tsst","neol","flxx","dd","vt","hfl","hkx","pew","magm","eepy","magk","ktob",
"nxlb","dur","shm","mmmm","acmt","cna","bb","dmhs","lah","lob","vkjf","ignp","kjex","arg","cfbx","lon","par",
"aix","parx","rrup","fcmt","nimb","sta","stt","pmew","tape","goy","eqde","one","pa","pas","lab","oxob","oxoc",
"ppp","bit","mew","vmsj","kz","qosm","poep","qhte","vmse","prb","prs","otrk","qaz","div"]"#;

    /// Parse a `perpDexs` fixture the way `resolve_asset` does:
    /// drop the null slots, keep the names in order. Fixture entries
    /// are bare names; real responses are objects with a `name`
    /// field — both shapes are accepted.
    fn perp_dex_names(json: &str) -> Vec<String> {
        serde_json::from_str::<serde_json::Value>(json)
            .expect("fixture")
            .as_array()
            .expect("array")
            .iter()
            .filter_map(|d| {
                d.as_str()
                    .or_else(|| d.get("name").and_then(|n| n.as_str()))
                    .map(|s| s.to_string())
            })
            .collect()
    }

    #[test]
    fn decimal_to_wire_normalizes_like_the_sdk() {
        // The golden vector's strings ("90000", not "90000.0") must
        // be the ones this encoder emits, or the vector proves
        // nothing about the production path.
        assert_eq!(decimal_to_wire(90000.0).unwrap(), "90000");
        assert_eq!(decimal_to_wire(0.01).unwrap(), "0.01");
        assert_eq!(decimal_to_wire(90000.5).unwrap(), "90000.5");
    }

    #[test]
    fn open_orders_parse_trigger_orders() {
        // A position TP/SL resting on the book: the frontend shows
        // it as the position's protection and the protect flow
        // cancels it by oid. The second row is what plain
        // openOrders reports for a trigger ("Trigger Market" carries
        // no tp/sl) — tpsl stays None and the frontend derives it.
        let v = serde_json::json!([
            {
                "coin": "BTC", "side": "A", "limitPx": "91000.0",
                "sz": "0.01", "oid": 7, "timestamp": 1724361546645i64,
                "triggerCondition": "Mark price >= 91000.0",
                "isTrigger": true, "triggerPx": "91000.0",
                "children": [], "isPositionTpsl": true,
                "reduceOnly": true, "orderType": "Take Profit Market",
                "cloid": "0x1234567890abcdef1234567890abcdef"
            },
            {
                "coin": "BTC", "side": "A", "limitPx": "89000.0",
                "sz": "0.01", "oid": 8, "timestamp": 1724361546645i64,
                "triggerCondition": "Mark price <= 89000.0",
                "isTrigger": true, "triggerPx": "89000.0",
                "children": [], "isPositionTpsl": true,
                "reduceOnly": true, "orderType": "Trigger Market",
                "cloid": null
            }
        ]);
        let orders = parse_open_orders(&v, "hyperliquid", "acc-1").unwrap();
        assert_eq!(orders.len(), 2);
        assert_eq!(orders[0].order_type, "trigger");
        assert_eq!(orders[0].trigger_px, Some(91000.0));
        assert_eq!(orders[0].tpsl.as_deref(), Some("tp"));
        assert_eq!(orders[1].order_type, "trigger");
        assert_eq!(orders[1].trigger_px, Some(89000.0));
        assert_eq!(orders[1].tpsl, None);
    }

    #[test]
    fn order_status_mapping_never_guesses_a_fill() {
        assert_eq!(map_order_status("open"), OrderStatus::Open);
        assert_eq!(map_order_status("filled"), OrderStatus::Filled);
        assert_eq!(map_order_status("canceled"), OrderStatus::Canceled);
        assert_eq!(map_order_status("marginCanceled"), OrderStatus::Canceled);
        assert_eq!(map_order_status("selfTradeCanceled"), OrderStatus::Canceled);
        assert_eq!(map_order_status("rejected"), OrderStatus::Rejected);
        assert_eq!(map_order_status("tickRejected"), OrderStatus::Rejected);
        assert_eq!(map_order_status("badAloPxRejected"), OrderStatus::Rejected);
        assert_eq!(map_order_status("triggered"), OrderStatus::Open);
        assert_eq!(map_order_status("somethingNew"), OrderStatus::Unresolved);
    }

    #[test]
    fn order_status_response_parses_the_docs_example() {
        // The docs' orderStatus example: a market order, fully filled
        // (sz 0.0 of origSz 0.0076), cloid null.
        let v = serde_json::json!({
            "status": "order",
            "order": {
                "order": {
                    "coin": "ETH", "side": "A", "limitPx": "2412.7",
                    "sz": "0.0", "oid": 1, "timestamp": 1724361546645i64,
                    "triggerCondition": "N/A", "isTrigger": false,
                    "triggerPx": "0.0", "children": [],
                    "isPositionTpsl": false, "reduceOnly": true,
                    "orderType": "Market", "origSz": "0.0076",
                    "tif": "FrontendMarket", "cloid": null
                },
                "status": "filled",
                "statusTimestamp": 1724361546645i64
            }
        });
        let info =
            parse_order_status_response(&v, "hyperliquid", "acc-1", "0xabc", Some(2410.0)).unwrap();
        assert_eq!(info.status, OrderStatus::Filled);
        assert_eq!(info.order_id, "1");
        assert_eq!(info.client_order_id, "0xabc");
        assert_eq!(info.symbol, "ETH");
        assert_eq!(info.side, "sell");
        assert!((info.quantity - 0.0076).abs() < 1e-9);
        assert!((info.filled_quantity - 0.0076).abs() < 1e-9);
        assert!((info.remaining_quantity - 0.0).abs() < 1e-9);
        assert_eq!(info.average_fill_price, Some(2410.0));
        assert_eq!(info.created_at, 1724361546645i64);
    }

    #[test]
    fn order_status_unknown_oid_is_an_error_not_a_state() {
        let v = serde_json::json!({"status": "unknownOid"});
        let err =
            parse_order_status_response(&v, "hyperliquid", "acc-1", "0xabc", None).unwrap_err();
        assert_eq!(
            err,
            VenueError::rejected(crate::core::error::UNKNOWN_OID.to_string())
        );
    }

    #[test]
    fn order_status_partial_fill_becomes_partially_filled() {
        let v = serde_json::json!({
            "status": "order",
            "order": {
                "order": {
                    "coin": "io:BTC", "side": "B", "limitPx": "90000.0",
                    "sz": "0.004", "oid": 42, "timestamp": 1724361546645i64,
                    "triggerCondition": "N/A", "isTrigger": false,
                    "triggerPx": "0.0", "children": [],
                    "isPositionTpsl": false, "reduceOnly": false,
                    "orderType": "Limit", "origSz": "0.01",
                    "tif": "Gtc", "cloid": "0x1234567890abcdef1234567890abcdef"
                },
                "status": "open",
                "statusTimestamp": 1724361546700i64
            }
        });
        let info = parse_order_status_response(
            &v,
            "entropy",
            "acc-1",
            "0x1234567890abcdef1234567890abcdef",
            Some(90100.0),
        )
        .unwrap();
        assert_eq!(info.status, OrderStatus::PartiallyFilled);
        assert_eq!(info.symbol, "io:BTC", "the exchange coin is kept verbatim");
        assert_eq!(info.side, "buy");
        assert!((info.filled_quantity - 0.006).abs() < 1e-9);
        assert!((info.remaining_quantity - 0.004).abs() < 1e-9);
        assert_eq!(info.average_fill_price, Some(90100.0));
        assert_eq!(info.order_type, "limit");
    }

    #[test]
    fn open_orders_parse_the_docs_example() {
        let v = serde_json::json!([{
            "coin": "BTC", "limitPx": "29792.0", "oid": 91490942,
            "side": "A", "sz": "0.0", "timestamp": 1681247412573i64
        }]);
        let orders = parse_open_orders(&v, "hyperliquid", "acc-1").unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].order_id, "91490942");
        assert_eq!(orders[0].side, "sell");
        assert_eq!(orders[0].status, OrderStatus::Open);
        assert!((orders[0].price.unwrap() - 29792.0).abs() < 1e-9);
    }

    #[test]
    fn fills_parse_and_match_by_oid() {
        let v = serde_json::json!([
            {"coin": "BTC", "px": "90000.0", "sz": "0.004", "side": "B",
             "time": 1724361546700i64, "oid": 42, "fee": "0.01",
             "feeToken": "USDC", "tid": 111, "hash": "0x00"},
            {"coin": "BTC", "px": "90100.0", "sz": "0.006", "side": "B",
             "time": 1724361546800i64, "oid": 43, "fee": "0.02",
             "feeToken": "USDC", "tid": 112, "hash": "0x00"}
        ]);
        let fills = parse_fills(&v, "hyperliquid", "acc-1", "0xabc", 42);
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].trade_id, "111");
        assert_eq!(fills[0].order_id, "42");
        assert_eq!(fills[0].client_order_id, "0xabc");
        assert!((fills[0].price - 90000.0).abs() < 1e-9);
        assert!((fills[0].fee.unwrap() - 0.01).abs() < 1e-9);
        assert_eq!(fills[0].fee_currency.as_deref(), Some("USDC"));
    }

    #[test]
    fn wire_strings_are_decimal_exact() {
        assert_eq!(decimal_to_wire(90000.0).unwrap(), "90000");
        assert_eq!(decimal_to_wire(0.01).unwrap(), "0.01");
        assert_eq!(decimal_to_wire(100.50).unwrap(), "100.5");
        assert!(decimal_to_wire(0.0000000001).is_err());
    }

    /// `openOrders` rows carry the cloid when the order was placed
    /// with one (null for website orders). The parser must keep it:
    /// without it a website / restarted-session order can only be
    /// cancelled by oid, and its post-cancel reconcile has no cloid
    /// to query by.
    #[test]
    fn parse_open_orders_keeps_the_cloid() {
        let v = serde_json::json!([
            {"coin": "io:NVDA", "side": "B", "limitPx": "90000.0", "sz": "0.01",
             "oid": 77_738_308, "timestamp": 1724361546700i64,
             "cloid": "0x1234567890abcdef1234567890abcdef"},
            {"coin": "ETH", "side": "A", "limitPx": "3000.0", "sz": "0.5",
             "oid": 77_738_309, "timestamp": 1724361546700i64, "cloid": null}
        ]);
        let orders = parse_open_orders(&v, "hyperliquid", "acc-1").expect("parse");
        assert_eq!(orders.len(), 2);
        assert_eq!(orders[0].order_id, "77738308");
        assert_eq!(
            orders[0].client_order_id,
            "0x1234567890abcdef1234567890abcdef"
        );
        // Rule 2.2: the exchange coin keeps its dex prefix.
        assert_eq!(orders[0].symbol, "io:NVDA");
        assert_eq!(orders[1].order_id, "77738309");
        assert_eq!(orders[1].client_order_id, "");
    }

    #[test]
    fn dex_offsets_match_the_official_sdk() {
        let names = perp_dex_names(PERP_DEXS_MAINNET_JSON);
        assert_eq!(names.len(), 10);
        assert_eq!(names.first().unwrap(), "xyz");
        assert_eq!(names.last().unwrap(), "io");
        assert_eq!(dex_offset_for(&names, "xyz"), Some(110_000));
        assert_eq!(dex_offset_for(&names, "io"), Some(200_000));
        // The old formula, for the record: io at 190000 (wrong).
        let old_offset = |pos: usize| 110_000 + (pos.saturating_sub(1) as u32) * 10_000;
        let io_pos = names.iter().position(|n| n == "io").unwrap();
        assert_eq!(old_offset(io_pos), 190_000);
        // Testnet: 289 raw entries, the single null at [0].
        let testnet = perp_dex_names(PERP_DEXS_TESTNET_JSON);
        assert_eq!(testnet.len(), 288);
        assert_eq!(testnet.last().unwrap(), "div");
        let div_pos = testnet.len() - 1;
        assert_eq!(
            dex_offset_for(&testnet, "div"),
            Some(110_000 + div_pos as u32 * 10_000)
        );
        // Every dex past the first was exactly 10000 short.
        for (pos, name) in testnet.iter().enumerate().skip(1) {
            assert_eq!(
                dex_offset_for(&testnet, name).unwrap() - old_offset(pos),
                10_000
            );
        }
    }

    /// D10 §1 + (e): the three `statuses` branches and the unknown
    /// shape. A partial IOC reports only what filled, never the
    /// requested qty; an error is the exchange's own message,
    /// verbatim; an unknown shape is UnknownOutcome, never guessed.
    #[test]
    fn place_status_parses_filled_resting_error_and_unknown() {
        let filled =
            serde_json::json!({"filled": {"totalSz": "0.01", "avgPx": "90000.0", "oid": 1001}});
        let (oid, status, qty, px) = parse_place_status(&filled).expect("filled");
        assert_eq!(oid, "1001");
        assert_eq!(status, OrderStatus::Filled);
        assert!((qty - 0.01).abs() < 1e-12);
        assert!((px - 90000.0).abs() < 1e-12);
        let partial =
            serde_json::json!({"filled": {"totalSz": "0.004", "avgPx": "90100.0", "oid": 1002}});
        let (_, status, qty, _) = parse_place_status(&partial).expect("partial");
        assert_eq!(status, OrderStatus::Filled);
        assert!((qty - 0.004).abs() < 1e-12);
        let resting = serde_json::json!({"resting": {"oid": 1003}});
        let (oid, status, qty, px) = parse_place_status(&resting).expect("resting");
        assert_eq!(oid, "1003");
        assert_eq!(status, OrderStatus::Open);
        assert_eq!(qty, 0.0);
        assert_eq!(px, 0.0);
        let err = serde_json::json!({"error": "Order must have a valid price"});
        let e = parse_place_status(&err).unwrap_err();
        assert!(
            matches!(e, VenueError::Rejected { ref msg, .. } if msg == "Order must have a valid price"),
            "{e:?}"
        );
        let unknown = serde_json::json!({"weird": 1});
        let e = parse_place_status(&unknown).unwrap_err();
        assert!(matches!(e, VenueError::UnknownOutcome(_)), "{e:?}");
    }

    mod prop_tests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #[test]
            fn prop_hl_price_alignment_respects_decimals_and_direction(
                price in 1.0f64..100_000.0f64,
                sz_decimals in 0u8..=5u8,
                is_buy in any::<bool>(),
                is_taker in any::<bool>(),
            ) {
                let s = align_hl_price(price, sz_decimals, is_buy, is_taker).unwrap();
                prop_assert!(!s.contains('e') && !s.contains('E'));
                let decimals = s.split('.').nth(1).map(|f| f.len()).unwrap_or(0);
                prop_assert!(decimals <= (6 - sz_decimals as usize));
                let out: f64 = s.parse().unwrap();
                prop_assert!(out > 0.0);
                let expected_up = (is_taker && is_buy) || (!is_taker && !is_buy);
                if expected_up {
                    prop_assert!(out + 1e-9 >= price);
                } else {
                    prop_assert!(out <= price + 1e-9);
                }
            }

            #[test]
            fn prop_hl_adapter_normalizes_address_lowercase(
                hex_part in "[0-9a-fA-F]{40}"
            ) {
                let raw = format!("0x{hex_part}");
                let sync = std::sync::Arc::new(crate::market::sync::SyncManager::new());
                let adapter = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-prop".to_string(), crate::bus::EventBus::new(4), sync.live_map(), std::sync::Arc::new(crate::store::orders::OrderStore::new()), sync.reconcile_state()),
            None,
            raw.clone(),
            None,
            sync,
        );
                prop_assert_eq!(adapter.address.clone(), raw.to_lowercase());
            }
        }
    }

    #[tokio::test]
    async fn hl_stale_asset_meta_swr_returns_zero_blocking_rest_and_refreshes_bg() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;
        let stale_at = Instant::now() - ASSET_META_TTL - Duration::from_secs(60);
        let slot = Arc::new(Mutex::new(Some(AssetMeta {
            fetched_at: stale_at,
            universe: vec!["io:BTC".to_string()],
            sz_decimals: vec![4],
            only_isolated: vec![true],
            dex_offset: 110_000,
        })));
        let refreshing = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_bg = Arc::clone(&calls);

        let t0 = Instant::now();
        let res = resolve_asset_info_swr(&slot, &refreshing, "io:BTC", "io", true, move |body| {
            let calls_bg = Arc::clone(&calls_bg);
            async move {
                calls_bg.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(60)).await;
                if body["type"] == "perpDexs" {
                    Ok(serde_json::json!([null, {"name": "io"}]))
                } else {
                    Ok(serde_json::json!({
                        "universe": [{"name": "io:BTC", "szDecimals": 4, "onlyIsolated": true}]
                    }))
                }
            }
        })
        .await
        .unwrap();
        let hot_ms = t0.elapsed().as_millis();
        assert_eq!(res, (110_000, 4, true));
        // Hot path must return immediately without awaiting the 60ms REST calls.
        assert!(hot_ms < 20, "expected <20ms hot-path return, got {hot_ms}ms");

        // Wait for single-flight background refresh to complete and update fetched_at.
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        let updated_elapsed = slot.lock().unwrap().as_ref().unwrap().fetched_at.elapsed();
        assert!(updated_elapsed < Duration::from_secs(5));
        assert!(!refreshing.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn hl_cold_start_fetches_meta_and_perp_dexs_concurrently() {
        use std::time::Duration;
        let slot = Arc::new(Mutex::new(None));
        let refreshing = Arc::new(AtomicBool::new(false));
        let t0 = Instant::now();
        let res = resolve_asset_info_swr(&slot, &refreshing, "io:BTC", "io", true, |body| async move {
            tokio::time::sleep(Duration::from_millis(60)).await;
            if body["type"] == "perpDexs" {
                Ok(serde_json::json!([null, {"name": "io"}]))
            } else {
                Ok(serde_json::json!({
                    "universe": [{"name": "io:BTC", "szDecimals": 4, "onlyIsolated": true}]
                }))
            }
        })
        .await
        .unwrap();
        let elapsed_ms = t0.elapsed().as_millis();
        assert_eq!(res, (110_000, 4, true));
        // Two 60ms REST calls run concurrently via tokio::join! -> ~60ms, well below serial 120ms.
        assert!(elapsed_ms < 105, "expected concurrent join <105ms, got {elapsed_ms}ms");
    }

    #[test]
    fn order_status_does_not_fabricate_avg_price_from_limit_px() {
        let v = serde_json::json!({
            "status": "order",
            "order": {
                "order": {
                    "coin": "ETH", "side": "B", "limitPx": "2500.0",
                    "sz": "0.0", "oid": 77, "timestamp": 1724361546645i64,
                    "isTrigger": false, "triggerPx": "0.0", "origSz": "0.1",
                    "tif": "Ioc", "cloid": "0xabc"
                },
                "status": "filled",
                "statusTimestamp": 1724361546650i64
            }
        });
        let info = parse_order_status_response(&v, "hyperliquid", "acc-1", "0xabc", None).unwrap();
        assert_eq!(info.status, OrderStatus::Filled);
        assert!((info.filled_quantity - 0.1).abs() < 1e-12);
        assert_eq!(info.average_fill_price, None);
    }

    #[test]
    fn finalize_place_order_status_marks_partial_ioc_as_canceled() {
        let (st, filled) = finalize_place_order_status(OrderStatus::Filled, true, 1.0, 0.4);
        assert_eq!(st, OrderStatus::Canceled);
        assert!((filled - 0.4).abs() < 1e-12);

        let (st_full, filled_full) =
            finalize_place_order_status(OrderStatus::Filled, true, 1.0, 1.0);
        assert_eq!(st_full, OrderStatus::Filled);
        assert!((filled_full - 1.0).abs() < 1e-12);

        let (st_limit, filled_limit) =
            finalize_place_order_status(OrderStatus::Filled, false, 1.0, 0.4);
        assert_eq!(st_limit, OrderStatus::Filled);
        assert!((filled_limit - 0.4).abs() < 1e-12);
    }

    #[tokio::test]
    async fn entropy_is_isolated_symbol_checks_colon_for_main_dex_symbols() {
        use crate::bus::EventBus;
        use crate::reconcile::ReconcileState;
        use crate::venues::hyperliquid::AssetMeta;
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};

        let adapter = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("entropy", "acc-io-iso-test".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(crate::store::orders::OrderStore::new()), Arc::new(ReconcileState::new())),
            Some("io"),
            "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a".to_string(),
            None,
            Arc::new(crate::market::sync::SyncManager::new()),
        );
        *adapter.main_asset_meta.lock().unwrap() = Some(AssetMeta {
            fetched_at: Instant::now(),
            universe: vec!["BTC".to_string(), "ISO_ONLY".to_string()],
            sz_decimals: vec![5, 2],
            only_isolated: vec![false, true],
            dex_offset: 0,
        });

        assert!(!adapter.is_isolated_symbol("BTC").await);
        assert!(adapter.is_isolated_symbol("ISO_ONLY").await);
        assert!(adapter.is_isolated_symbol("io:NVDA").await);
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{align_hl_price, is_ioc_no_match_error};

    proptest! {
        #[test]
        fn prop_taker_price_alignment_direction(
            price in 0.5f64..100_000.0,
            sz_dec in 0u8..5,
        ) {
            let buy_s = align_hl_price(price, sz_dec, true, true).unwrap();
            let sell_s = align_hl_price(price, sz_dec, false, true).unwrap();
            let buy_p: f64 = buy_s.parse().unwrap();
            let sell_p: f64 = sell_s.parse().unwrap();
            prop_assert!(buy_p + 1e-12 >= price, "buy {buy_p} < {price}");
            prop_assert!(sell_p <= price + 1e-12, "sell {sell_p} > {price}");
        }

        #[test]
        fn prop_hl_ioc_no_match_classified_as_cancel(asset_id in 0u32..500_000) {
            let msg = format!(
                "Order could not immediately match against any resting orders. asset={asset_id}"
            );
            prop_assert!(is_ioc_no_match_error(&msg));
            prop_assert!(!is_ioc_no_match_error("Insufficient margin to place order."));
            prop_assert!(!is_ioc_no_match_error("Invalid signature"));
        }
    }

    #[tokio::test]
    async fn resolve_asset_info_swr_stale_cache_miss_refreshes_synchronously() {
        use crate::venues::hyperliquid::{AssetMeta, ASSET_META_TTL};
        use super::resolve_asset_info_swr;
        use std::sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex};
        use std::time::Instant;
        let slot = Arc::new(Mutex::new(Some(AssetMeta {
            universe: vec!["BTC".to_string()],
            sz_decimals: vec![5],
            only_isolated: vec![false],
            dex_offset: 0,
            fetched_at: Instant::now() - ASSET_META_TTL - std::time::Duration::from_secs(5),
        })));
        let refreshing = Arc::new(AtomicBool::new(false));
        let fetches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fetches_clone = fetches.clone();

        let res = resolve_asset_info_swr(&slot, &refreshing, "NEWCOIN", "", false, move |_body| {
            let f = fetches_clone.clone();
            async move {
                f.fetch_add(1, Ordering::SeqCst);
                Ok(serde_json::json!({
                    "universe": [
                        {"name": "BTC", "szDecimals": 5},
                        {"name": "NEWCOIN", "szDecimals": 2}
                    ]
                }))
            }
        })
        .await
        .expect("stale cache miss must synchronously refresh newly listed coin");

        assert_eq!(res, (1, 2, false));
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn fetch_asset_meta_with_saturates_huge_sz_decimals_instead_of_wrapping() {
        use super::fetch_asset_meta_with;
        let meta = fetch_asset_meta_with("", false, |_body| async {
            Ok(serde_json::json!({
                "universe": [
                    {"name": "BAD256", "szDecimals": 256},
                    {"name": "BAD30", "szDecimals": 30},
                    {"name": "BTC", "szDecimals": 5}
                ]
            }))
        })
        .await
        .expect("meta parses");
        assert_eq!(meta.sz_decimals, vec![u8::MAX, 30, 5]);
        assert!(rust_decimal::Decimal::try_new(1, u32::from(meta.sz_decimals[0])).is_err());
        assert!(rust_decimal::Decimal::try_new(1, u32::from(meta.sz_decimals[1])).is_err());
        assert!(rust_decimal::Decimal::try_new(1, u32::from(meta.sz_decimals[2])).is_ok());
    }

    #[test]
    fn parse_hl_user_funding_filters_symbol_dex_prefix_time_and_non_finite() {
        let payload = serde_json::json!([
            {
                "time": 1_700_000_000_000i64,
                "delta": {"type": "funding", "coin": "BTC", "usdc": "1.25"}
            },
            {
                "time": 1_700_003_600_000i64,
                "delta": {"type": "funding", "coin": "btc", "usdc": -0.50}
            },
            {
                "time": 1_700_003_600_000i64,
                "delta": {"type": "funding", "coin": "io:BTC", "usdc": "9.99"}
            },
            {
                "time": 1_699_999_000_000i64,
                "delta": {"type": "funding", "coin": "BTC", "usdc": "100.0"}
            },
            {
                "time": 1_700_003_600_000i64,
                "delta": {"type": "funding", "coin": "BTC", "usdc": "NaN"}
            },
            {
                "time": 1_700_003_600_000i64,
                "delta": {"type": "deposit", "coin": "BTC", "usdc": "50.0"}
            }
        ]);
        let main = super::parse_hl_user_funding(&payload, "BTC", 1_700_000_000_000);
        assert_eq!(main.len(), 2);
        assert!((main.iter().map(|p| p.amount_usd).sum::<f64>() - 0.75).abs() < 1e-12);

        let hip3 = super::parse_hl_user_funding(&payload, "io:BTC", 1_700_000_000_000);
        assert_eq!(hip3.len(), 1);
        assert!((hip3[0].amount_usd - 9.99).abs() < 1e-12);
    }

    #[test]
    fn validate_hl_cloid_requires_0x_and_32_hex_chars() {
        let good = "0x0123456789abcdefABCDEF0123456789";
        let lower = "0x0123456789abcdefabcdef0123456789";
        assert_eq!(super::validate_hl_cloid(good).as_deref(), Ok(lower));
        assert!(super::validate_hl_cloid("0X0123456789abcdefABCDEF0123456789").is_err());
        assert!(super::validate_hl_cloid("0123456789abcdefABCDEF0123456789").is_err());
        assert!(super::validate_hl_cloid("0x1234").is_err());
        assert!(super::validate_hl_cloid("0x0123456789abcdefABCDEF012345678z").is_err());
        assert!(super::validate_hl_cloid("0x0123456789abcdefABCDEF01234567890").is_err());
    }
    #[test]
    fn find_trigger_order_oid_recovers_by_cloid_or_trigger_px() {
        use crate::core::types::{Order, OrderStatus};
        use crate::venues::hyperliquid::order::find_trigger_order_oid_in_open;
        let mk = |oid: &str, cloid: &str, sym: &str, side: &str, trig: Option<f64>| Order {
            order_id: oid.to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: sym.to_string(),
            side: side.to_string(),
            order_type: "trigger".to_string(),
            quantity: 1.0,
            price: Some(90_000.0),
            status: OrderStatus::Open,
            ts: 0,
            trigger_px: trig,
            tpsl: Some("sl".to_string()),
            filled_quantity: 0.0,
            average_fill_price: None,
            reduce_only: true,
            is_position_tpsl: true,
        };
        let open = vec![
            mk("111", "0xcloid1", "BTC", "sell", Some(88_000.0)),
            mk("222", "", "ETH", "buy", Some(3_500.5)),
        ];
        assert_eq!(
            find_trigger_order_oid_in_open(&open, "0xcloid1", "BTC", "sell", 88_000.0).as_deref(),
            Some("111")
        );
        assert_eq!(
            find_trigger_order_oid_in_open(&open, "0xmissing", "ETH", "buy", 3_500.5).as_deref(),
            Some("222")
        );
        assert!(find_trigger_order_oid_in_open(&open, "0xnone", "SOL", "buy", 100.0).is_none());
    }

    #[test]
    fn compute_fills_vwap_ignores_non_positive_and_non_finite_entries() {
        let arr = vec![
            serde_json::json!({"oid": 42, "sz": "2.0", "px": "100.0"}),
            serde_json::json!({"oid": 42, "sz": "-1.0", "px": "999.0"}),
            serde_json::json!({"oid": 42, "sz": "1.0", "px": "-50.0"}),
            serde_json::json!({"oid": 42, "sz": "NaN", "px": "200.0"}),
            serde_json::json!({"oid": 42, "sz": "3.0", "px": "110.0"}),
            serde_json::json!({"oid": 99, "sz": "5.0", "px": "500.0"}),
        ];
        let vwap = super::compute_fills_vwap(&arr, 42).expect("valid fills produce finite VWAP");
        assert!((vwap - 106.0).abs() < 1e-9, "expected 106.0, got {vwap}");

        let bad_only = vec![
            serde_json::json!({"oid": 7, "sz": "-2.0", "px": "100.0"}),
            serde_json::json!({"oid": 7, "sz": "0", "px": "100.0"}),
        ];
        assert!(super::compute_fills_vwap(&bad_only, 7).is_none());
    }

}
