//! Hyperliquid / Entropy orders: placement, cancel, status/fill queries,
//! leverage, isolated margin, and the [`PrivateVenue`] implementation.

use std::sync::atomic::Ordering;
use std::time::Instant;

use async_trait::async_trait;
use deun_core::precision::{align_down, align_price_for_side, align_up, to_decimal};
use deun_core::{
    LivePosition, Order, OrderInfo, OrderRequest, OrderStatus, PrivateVenue, RejectReason,
    TradeInfo, UNKNOWN_OID, VenueError, VenueResult,
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::eip712::{self, Mp, NonceAllocator};
use super::sign::{
    cancel_action_json, cancel_action_mp, cancel_by_cloid_action_json, cancel_by_cloid_action_mp,
    update_isolated_margin_action_json, update_isolated_margin_action_mp,
    update_leverage_action_json, update_leverage_action_mp, usd_to_ntli,
};
use super::{ASSET_META_TTL, AssetMeta, HyperliquidAdapter};
use crate::common::{f64_from, format_decimal, now_ms};

pub(crate) fn align_hl_price(
    price: f64,
    sz_decimals: u8,
    is_buy: bool,
    is_taker: bool,
) -> Result<String, String> {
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
    Ok(format_decimal(aligned))
}

fn decimal_to_wire(v: f64) -> Result<String, String> {
    let d = to_decimal(v);
    if d.scale() > 8 {
        return Err("价格/数量精度超过 8 位小数".to_string());
    }
    Ok(d.normalize().to_string())
}

pub(crate) fn hl_side_to_side(s: &str) -> String {
    if s == "A" {
        "sell".to_string()
    } else {
        "buy".to_string()
    }
}

fn map_order_status(s: &str) -> OrderStatus {
    match s {
        "open" | "triggered" => OrderStatus::Open,
        "filled" => OrderStatus::Filled,
        s if s == "canceled" || s.ends_with("Canceled") => OrderStatus::Canceled,
        s if s == "rejected" || s.ends_with("Rejected") => OrderStatus::Rejected,
        _ => OrderStatus::Unresolved,
    }
}

fn tpsl_from_order_type(order_type: &str) -> Option<String> {
    if order_type.contains("Take Profit") {
        Some("tp".to_string())
    } else if order_type.contains("Stop") {
        Some("sl".to_string())
    } else {
        None
    }
}

/// Classify a Hyperliquid / Entropy rejection message into a strongly-typed [`RejectReason`].
///
/// Follows strict priority: verified official error phrases first, then conservative
/// English fallbacks (never broad words like `"exceed"`), with anything unrecognized
/// falling into [`RejectReason::Unknown`].
pub fn classify_hl_error(msg: &str) -> RejectReason {
    let low = msg.trim().to_ascii_lowercase();
    if low.is_empty() {
        return RejectReason::Unknown;
    }
    if low.contains("too many") || low.contains("rate limit") || low.contains("429") {
        return RejectReason::RateLimited;
    }
    if low == UNKNOWN_OID.to_ascii_lowercase()
        || low.contains("order was never placed")
        || low.contains("already canceled")
    {
        return RejectReason::OrderNotFound;
    }
    if low.contains("insufficient margin")
        || low.contains("not enough margin")
        || low.contains("insufficient balance")
        || low.contains("perpmargin")
    {
        return RejectReason::InsufficientMargin;
    }
    if low.contains("order must have minimum")
        || low.contains("minimum value of")
        || low.contains("minimum notional")
        || low.contains("min notional")
        || low.contains("mintradentl")
        || low.contains("mintradespotntl")
    {
        return RejectReason::MinNotional;
    }
    if low.contains("post only") || low.contains("badalopx") {
        return RejectReason::PostOnlyCrossed;
    }
    if low.contains("reduce only") || low.contains("reduceonly") {
        return RejectReason::ReduceOnlyRejected;
    }
    if low.contains("too far from oracle")
        || low.contains("open interest is capped")
        || low.contains("at open interest cap")
        || low.contains("openinterestcap")
        || low.contains("exceed margin tier limit")
        || low.contains("perpmaxposition")
        || low.contains("badtriggerpx")
        || low.contains("oracle")
    {
        return RejectReason::SymbolRestricted;
    }
    RejectReason::Unknown
}

pub(crate) fn hl_rejection(raw_err: &str, display_msg: String) -> VenueError {
    let reason = classify_hl_error(raw_err);
    if reason == RejectReason::RateLimited {
        VenueError::RateLimited {
            code: Some(429),
            msg: display_msg,
        }
    } else {
        VenueError::rejected_with(None, reason, display_msg)
    }
}

pub(crate) fn parse_order_status_response(
    v: &Value,
    exchange_id: &str,
    account_id: &str,
    cloid: &str,
    fills_avg: Option<f64>,
) -> Result<OrderInfo, VenueError> {
    if v["status"].as_str() == Some(UNKNOWN_OID) {
        return Err(VenueError::rejected_with(None, RejectReason::OrderNotFound, UNKNOWN_OID));
    }
    let inner = &v["order"];
    let o = &inner["order"];
    if o.is_null() {
        return Err(VenueError::transport("订单状态响应无法解析"));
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
    let avg = if filled > 0.0 {
        fills_avg.or(Some(limit_px))
    } else {
        None
    };
    let tif = o["tif"].as_str().unwrap_or("Gtc");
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
            .map(str::to_string)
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
        origin: "manual".to_string(),
        created_at: o["timestamp"].as_i64().unwrap_or(0),
        updated_at: inner["statusTimestamp"].as_i64().unwrap_or(0),
    })
}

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
            })
        })
        .collect())
}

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
            timestamp: f["time"].as_i64().unwrap_or(0),
        })
        .collect()
}

pub(crate) fn dex_offset_for(names: &[String], dex: &str) -> Option<u32> {
    names
        .iter()
        .position(|n| n == dex)
        .map(|pos| 110_000 + pos as u32 * 10_000)
}

pub(crate) enum OrderTypeWire<'a> {
    Limit(&'a str),
    Trigger {
        is_market: bool,
        trigger_px: &'a str,
        tpsl: &'a str,
    },
}

pub(crate) fn build_order_action<'a>(
    asset: u32,
    is_buy: bool,
    price: &'a str,
    qty: &'a str,
    reduce_only: bool,
    order_type: OrderTypeWire<'a>,
    cloid: &'a str,
) -> (Mp<'a>, Value) {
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

pub(crate) fn is_ioc_no_match_error(err: &str) -> bool {
    err.to_ascii_lowercase()
        .contains("order could not immediately match")
}

fn parse_place_status(first: &Value) -> VenueResult<(String, OrderStatus, f64, f64)> {
    if let Some(resting) = first.get("resting") {
        Ok((
            resting["oid"].as_u64().unwrap_or(0).to_string(),
            OrderStatus::Open,
            0.0,
            0.0,
        ))
    } else if let Some(filled) = first.get("filled") {
        Ok((
            filled["oid"].as_u64().unwrap_or(0).to_string(),
            OrderStatus::Filled,
            f64_from(&filled["totalSz"]),
            f64_from(&filled["avgPx"]),
        ))
    } else if let Some(err) = first.get("error").and_then(|e| e.as_str()) {
        if is_ioc_no_match_error(err) {
            Ok((String::new(), OrderStatus::Canceled, 0.0, 0.0))
        } else {
            Err(hl_rejection(err, err.to_string()))
        }
    } else {
        Err(VenueError::UnknownOutcome(
            "下单响应状态无法识别，订单状态未知".to_string(),
        ))
    }
}

impl HyperliquidAdapter {
    async fn resolve_asset_info(&self, symbol: &str) -> Result<(u32, u8, bool), VenueError> {
        let primary_dex = self.dex_name();
        let use_main_fallback = !primary_dex.is_empty() && !symbol.contains(':');
        let dex = if use_main_fallback { "" } else { primary_dex };
        let dex_is_isolated = !dex.is_empty();
        let meta_slot = if use_main_fallback {
            &self.main_asset_meta
        } else {
            &self.asset_meta
        };
        {
            let cache = meta_slot.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(m) = cache.as_ref()
                && m.fetched_at.elapsed() < ASSET_META_TTL
            {
                return m
                    .universe
                    .iter()
                    .position(|n| n == symbol)
                    .map(|i| {
                        (
                            m.dex_offset + i as u32,
                            m.sz_decimals.get(i).copied().unwrap_or(0),
                            dex_is_isolated || m.only_isolated.get(i).copied().unwrap_or(false),
                        )
                    })
                    .ok_or_else(|| {
                        VenueError::invalid_params(format!("{symbol} 不在该交易所的标的列表中"))
                    });
            }
        }
        let mut meta_body = serde_json::json!({"type": "meta"});
        if !dex.is_empty() {
            meta_body["dex"] = Value::String(dex.to_string());
        }
        let meta = self.post_info(meta_body).await?;
        let universe: Vec<String> = meta["universe"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|u| u["name"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let sz_decimals: Vec<u8> = meta["universe"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .map(|u| u["szDecimals"].as_u64().unwrap_or(0) as u8)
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
            return Err(VenueError::invalid_params(
                "Hyperliquid 标的列表为空，无法解析标的",
            ));
        }
        let mut dex_offset = 0u32;
        if !dex.is_empty() {
            let dexs = self
                .post_info(serde_json::json!({"type": "perpDexs"}))
                .await?;
            let names: Vec<String> = dexs
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .skip(1)
                        .map(|d| d["name"].as_str().unwrap_or("").to_string())
                        .collect()
                })
                .unwrap_or_default();
            dex_offset = dex_offset_for(&names, dex).ok_or_else(|| {
                VenueError::invalid_params(format!("交易所未返回 {dex} dex，无法解析标的"))
            })?;
        }
        let (asset, sz_dec, iso) = universe
            .iter()
            .position(|n| n == symbol)
            .map(|i| {
                (
                    dex_offset + i as u32,
                    sz_decimals.get(i).copied().unwrap_or(0),
                    only_isolated.get(i).copied().unwrap_or(dex_is_isolated),
                )
            })
            .ok_or_else(|| VenueError::invalid_params(format!("{symbol} 不在该交易所的标的列表中")))?;
        *meta_slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(AssetMeta {
            fetched_at: Instant::now(),
            universe,
            sz_decimals,
            only_isolated,
            dex_offset,
        });
        Ok((asset, sz_dec, iso))
    }

    async fn query_order(&self, id: &str, numeric: bool) -> VenueResult<OrderInfo> {
        let oid_json = if numeric {
            let n: u64 = id
                .parse()
                .map_err(|_| VenueError::invalid_params("订单号无法解析"))?;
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
        let mut fills_avg = None;
        if let Some(o) = v["order"]["order"].as_object() {
            let oid = o["oid"].as_u64().unwrap_or(0);
            let ts = o["timestamp"].as_i64().unwrap_or(0);
            if oid != 0 && ts > 0 {
                fills_avg = self.fills_avg(oid, ts).await;
            }
        }
        parse_order_status_response(&v, &self.id, &self.account_id, id, fills_avg)
    }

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
        let mut qty = 0.0f64;
        let mut notional = 0.0f64;
        for f in arr {
            if f["oid"].as_u64() != Some(oid) {
                continue;
            }
            let sz = f64_from(&f["sz"]);
            let px = f64_from(&f["px"]);
            qty += sz;
            notional += sz * px;
        }
        if qty > 0.0 {
            Some(notional / qty)
        } else {
            None
        }
    }
}

#[async_trait]
impl PrivateVenue for HyperliquidAdapter {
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
        self.running.store(true, Ordering::SeqCst);
        self.spawn_agent_expiry_preflight();
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        self.running.store(false, Ordering::SeqCst);
        self.stop.notify_waiters();
        self.wake.notify_waiters();
        Ok(())
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        let dex = self.dex_name();
        if dex.is_empty() {
            let body = serde_json::json!({
                "type": "frontendOpenOrders",
                "user": self.address,
            });
            let v = self.post_info(body).await?;
            return parse_open_orders(&v, &self.id, &self.account_id)
                .map_err(VenueError::transport);
        }
        let body_io = serde_json::json!({
            "type": "frontendOpenOrders",
            "user": self.address,
            "dex": dex,
        });
        let body_main = serde_json::json!({
            "type": "frontendOpenOrders",
            "user": self.address,
        });
        let (res_io, res_main) = tokio::join!(self.post_info(body_io), self.post_info(body_main));
        let mut merged = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut any_ok = false;
        let mut last_err = None;
        for res in [res_io, res_main] {
            match res {
                Ok(v) => {
                    any_ok = true;
                    if let Ok(orders) = parse_open_orders(&v, &self.id, &self.account_id) {
                        for o in orders {
                            if seen.insert(o.order_id.clone()) {
                                merged.push(o);
                            }
                        }
                    }
                }
                Err(e) => last_err = Some(e),
            }
        }
        if !any_ok {
            return Err(last_err.unwrap_or_else(|| VenueError::transport("拉取挂单失败")));
        }
        Ok(merged)
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        let (_secret, agent_addr) = self.signing_key()?;
        let (asset, sz_decimals, _) = self.resolve_asset_info(&req.symbol).await?;
        let price = req
            .price
            .filter(|p| *p > 0.0)
            .ok_or_else(|| VenueError::invalid_params("限价单必须有大于 0 的价格"))?;
        if req.quantity <= 0.0 {
            return Err(VenueError::invalid_params("下单数量必须大于 0"));
        }
        let trigger_is_market = req.trigger_is_market.or(req.is_market).unwrap_or(true);
        let is_taker = (req.trigger_px.is_some() && trigger_is_market)
            || matches!(req.order_type.as_str(), "ioc" | "market");
        let price_wire = align_hl_price(price, sz_decimals, req.side == "buy", is_taker)
            .map_err(VenueError::invalid_params)?;
        let qty_wire = decimal_to_wire(req.quantity).map_err(VenueError::invalid_params)?;
        let cloid = req
            .client_order_id
            .clone()
            .filter(|c| !c.is_empty())
            .unwrap_or_else(eip712::generate_cloid);
        let trigger_px_wire: String;
        let order_type = if let Some(tp) = req.trigger_px {
            if !tp.is_finite() || tp <= 0.0 {
                return Err(VenueError::invalid_params("触发价必须大于 0"));
            }
            let tpsl = match req.tpsl.as_deref() {
                Some("tp") => "tp",
                Some("sl") => "sl",
                _ => return Err(VenueError::invalid_params("触发单必须指定 tpsl 为 tp 或 sl")),
            };
            trigger_px_wire = align_hl_price(tp, sz_decimals, req.side == "buy", false)
                .map_err(VenueError::invalid_params)?;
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
                    return Err(VenueError::invalid_params(format!(
                        "不支持的订单类型：{other}（仅支持 limit / post_only / ioc / market）"
                    )));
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
        let v = self.post_exchange(action_json, &action_mp, nonce).await?;
        if v["status"].as_str() == Some("err") {
            let raw = v["response"].as_str().unwrap_or("未知原因");
            return Err(hl_rejection(raw, format!("交易所拒绝下单：{raw}")));
        }
        let first = v["response"]["data"]["statuses"]
            .as_array()
            .and_then(|a| a.first())
            .ok_or_else(|| {
                VenueError::UnknownOutcome("下单响应中没有订单状态，订单状态未知".to_string())
            })?;
        let (oid, status, fill_qty, fill_px) = parse_place_status(first)?;
        Ok(Order {
            order_id: oid,
            client_order_id: cloid,
            exchange_id: self.id.clone(),
            account_id: req.account_id,
            symbol: req.symbol,
            side: req.side,
            order_type: req.order_type,
            quantity: if status == OrderStatus::Filled {
                fill_qty
            } else {
                req.quantity
            },
            price: Some(if status == OrderStatus::Filled {
                fill_px
            } else {
                price
            }),
            status,
            ts: now_ms(),
            trigger_px: req.trigger_px,
            tpsl: req.tpsl,
            filled_quantity: if matches!(
                status,
                OrderStatus::Filled | OrderStatus::PartiallyFilled
            ) {
                fill_qty
            } else {
                0.0
            },
            average_fill_price: if fill_qty > 0.0 && fill_px > 0.0 {
                Some(fill_px)
            } else {
                None
            },
        })
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        let (_secret, agent_addr) = self.signing_key()?;
        let (asset, _, _) = self.resolve_asset_info(symbol).await?;
        let (action_mp, action_json) = if order_id.starts_with("0x") {
            (
                cancel_by_cloid_action_mp(asset, order_id),
                cancel_by_cloid_action_json(asset, order_id),
            )
        } else {
            let oid: u64 = order_id
                .parse()
                .map_err(|_| VenueError::invalid_params(format!("订单号格式不正确：{order_id}")))?;
            (cancel_action_mp(asset, oid), cancel_action_json(asset, oid))
        };
        let nonce = NonceAllocator::next(&agent_addr);
        let v = self.post_exchange(action_json, &action_mp, nonce).await?;
        if v["status"].as_str() == Some("err") {
            let raw = v["response"].as_str().unwrap_or("未知原因");
            return Err(hl_rejection(raw, format!("交易所拒绝撤单：{raw}")));
        }
        let first = v["response"]["data"]["statuses"]
            .as_array()
            .and_then(|a| a.first())
            .ok_or_else(|| {
                VenueError::UnknownOutcome("撤单响应中没有撤单状态，撤单结果未知".to_string())
            })?;
        if first.as_str() == Some("success") {
            Ok(())
        } else if let Some(err) = first.get("error").and_then(|e| e.as_str()) {
            Err(hl_rejection(err, format!("交易所拒绝撤单：{err}")))
        } else {
            Err(VenueError::UnknownOutcome(
                "撤单响应状态无法识别，撤单结果未知".to_string(),
            ))
        }
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        if !cloid.starts_with("0x")
            && let Ok(oid) = cloid.parse::<u64>()
        {
            return self.query_order_by_oid(_account_id, oid).await;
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
            .map_err(|_| VenueError::invalid_params("订单号无法解析，无法查询成交"))?;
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
            return Err(VenueError::invalid_params("杠杆倍数必须大于 0"));
        }
        let (_secret, agent_addr) = self.signing_key()?;
        let (asset, _, only_isolated) = self.resolve_asset_info(symbol).await?;
        let is_cross = !only_isolated;
        let nonce = NonceAllocator::next(&agent_addr);
        let action_mp = update_leverage_action_mp(asset, is_cross, leverage);
        let action_json = update_leverage_action_json(asset, is_cross, leverage);
        let v = self.post_exchange(action_json, &action_mp, nonce).await?;
        match v["status"].as_str() {
            Some("ok") => Ok(()),
            Some("err") => {
                let raw = v["response"].as_str().unwrap_or("未知原因");
                Err(hl_rejection(raw, format!("交易所拒绝设置杠杆：{raw}")))
            }
            _ => Err(VenueError::UnknownOutcome(
                "设置杠杆响应状态无法识别".to_string(),
            )),
        }
    }

    async fn is_isolated_symbol(&self, symbol: &str) -> bool {
        if !self.dex_name().is_empty() {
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
        let ntli = usd_to_ntli(delta_usd).map_err(VenueError::invalid_params)?;
        if ntli == 0 {
            return Ok(());
        }
        let (_secret, agent_addr) = self.signing_key()?;
        let (asset, _, _) = self.resolve_asset_info(symbol).await?;
        let nonce = NonceAllocator::next(&agent_addr);
        let action_mp = update_isolated_margin_action_mp(asset, is_buy, ntli);
        let action_json = update_isolated_margin_action_json(asset, is_buy, ntli);
        let v = self.post_exchange(action_json, &action_mp, nonce).await?;
        match v["status"].as_str() {
            Some("ok") => Ok(()),
            Some("err") => {
                let raw = v["response"].as_str().unwrap_or("未知原因");
                Err(hl_rejection(raw, format!("交易所拒绝划转逐仓保证金：{raw}")))
            }
            _ => Err(VenueError::UnknownOutcome(
                "划转逐仓保证金响应状态无法识别".to_string(),
            )),
        }
    }

    async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
        let snap = self
            .fetch_account_state_with_force(true)
            .await
            .map_err(VenueError::transport)?;
        Ok(Some(snap.positions))
    }

    fn supports_ws_trading(&self) -> bool {
        true
    }

    fn ws_healthy(&self) -> bool {
        self.ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_healthy()
    }

    fn ws_degraded(&self) -> bool {
        self.ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .degraded
    }

    fn wake_sync(&self) {
        self.wake.notify_one();
    }

    async fn run(&self) {
        tokio::join!(self.ws_loop(), self.rest_poll_loop());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dex_offset_matches_sdk_rule() {
        let names = vec!["xyz".into(), "flx".into(), "io".into()];
        assert_eq!(dex_offset_for(&names, "xyz"), Some(110_000));
        assert_eq!(dex_offset_for(&names, "io"), Some(130_000));
        assert_eq!(dex_offset_for(&names, "missing"), None);
    }

    #[test]
    fn ioc_no_match_maps_to_canceled_not_rejected() {
        let v = serde_json::json!({"error": "Order could not immediately match against any resting orders."});
        let (_, status, qty, _) = parse_place_status(&v).expect("ioc cancel");
        assert_eq!(status, OrderStatus::Canceled);
        assert_eq!(qty, 0.0);
    }

    #[test]
    fn classify_hl_error_maps_official_messages_conservatively() {
        assert_eq!(
            classify_hl_error("Too many requests"),
            RejectReason::RateLimited
        );
        assert_eq!(
            classify_hl_error("Order was never placed, already canceled, or filled."),
            RejectReason::OrderNotFound
        );
        assert_eq!(classify_hl_error(UNKNOWN_OID), RejectReason::OrderNotFound);
        assert_eq!(
            classify_hl_error("Insufficient margin to place order."),
            RejectReason::InsufficientMargin
        );
        assert_eq!(
            classify_hl_error("Order must have minimum value of $10."),
            RejectReason::MinNotional
        );
        assert_eq!(
            classify_hl_error("Post only order would have immediately matched, bbo was 100."),
            RejectReason::PostOnlyCrossed
        );
        assert_eq!(
            classify_hl_error("Reduce only order would increase position."),
            RejectReason::ReduceOnlyRejected
        );
        assert_eq!(
            classify_hl_error("Order price is too far from oracle"),
            RejectReason::SymbolRestricted
        );
        assert_eq!(
            classify_hl_error("Open interest is capped."),
            RejectReason::SymbolRestricted
        );
        assert_eq!(
            classify_hl_error("Cannot exceed margin tier limit."),
            RejectReason::SymbolRestricted
        );
        // Must NOT match broad "exceed" word!
        assert_eq!(
            classify_hl_error("Something exceed unknown limit"),
            RejectReason::Unknown
        );
    }

    #[test]
    fn ws_post_error_classifies_rate_limit_and_reject_reason() {
        let rl = super::super::sign::classify_ws_post_error(
            "Too many cumulative requests sent".to_string(),
        );
        assert!(matches!(rl, VenueError::RateLimited { code: Some(429), .. }));
        assert_eq!(rl.reject_reason(), Some(RejectReason::RateLimited));

        let margin = super::super::sign::classify_ws_post_error(
            "Insufficient margin to place order.".to_string(),
        );
        assert_eq!(margin.reject_reason(), Some(RejectReason::InsufficientMargin));
    }

    #[test]
    fn parse_place_status_bad_alo_unknown_and_trigger_grouping() {
        let alo = serde_json::json!({"error": "Post only order would have immediately matched, bbo was 90000."});
        let err = parse_place_status(&alo).unwrap_err();
        assert_eq!(err.reject_reason(), Some(RejectReason::PostOnlyCrossed));

        let unk = serde_json::json!({});
        assert!(matches!(parse_place_status(&unk), Err(VenueError::UnknownOutcome(_))));

        let (_mp, j) = build_order_action(
            1,
            false,
            "85000",
            "0.5",
            true,
            OrderTypeWire::Trigger {
                is_market: true,
                trigger_px: "85500",
                tpsl: "sl",
            },
            "0x0123456789abcdef0123456789abcdef",
        );
        assert_eq!(j["grouping"], "positionTpsl");
        assert_eq!(j["orders"][0]["t"]["trigger"]["tpsl"], "sl");
        assert_eq!(j["orders"][0]["t"]["trigger"]["isMarket"], true);
        assert_eq!(j["orders"][0]["t"]["trigger"]["triggerPx"], "85500");
    }
}
