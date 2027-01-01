//! Arch `ExchangeAdapter` implementation (REST order placement, cancel, leverage, margin).

use std::sync::atomic::Ordering;

use async_trait::async_trait;
use serde_json::Value;

use super::catalog::{
    atoms_per_lot_to_usd, lots_to_qty, qty_to_lots, usd_to_atoms,
    usd_to_atoms_per_lot_directional, ArchMarketSpec,
};
use super::sign::{
    digest_tagged, encode_cancel_v1, encode_leverage_v1, encode_margin_v1, encode_order_v1,
    ArchOrderKind, ArchOrderPayload,
};
use super::{ArchAdapter, ARCH_REST_URL};
use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};
use crate::core::types::{
    FundingPayment, LivePosition, Order, OrderInfo, OrderRequest, OrderStatus, TradeInfo,
};
use crate::core::util::now_ms;
use crate::venues::ExchangeAdapter;

const MARKET_EXPIRY_MS: i64 = 60_000;
const LIMIT_EXPIRY_MS: i64 = 24 * 3600 * 1000;
const TRIGGER_EXPIRY_MS: i64 = 30 * 24 * 3600 * 1000;

/// Compute Arch `above` flag for a trigger order from `tpsl` and `is_buy`.
/// - `TakeProfit` for sell (closing long) -> `above: true`
/// - `TakeProfit` for buy (closing short) -> `above: false`
/// - `StopLoss` for sell (closing long) -> `above: false`
/// - `StopLoss` for buy (closing short) -> `above: true`
pub(crate) fn trigger_above_direction(tpsl: Option<&str>, is_buy: bool) -> Result<bool, String> {
    match tpsl.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        Some("tp") | Some("take_profit") | Some("takeprofit") => Ok(!is_buy),
        Some("sl") | Some("stop_loss") | Some("stoploss") => Ok(is_buy),
        Some(other) => Err(format!("不支持的 Arch 触发单类型：{other}")),
        None => Err("Arch 触发单必须指定 tpsl（tp / sl）".to_string()),
    }
}

/// Build the official Arch `POST /v2/orders` JSON request body.
pub(crate) fn build_order_request_body(
    account_hex: &str,
    signer_hex: &str,
    sig: &str,
    payload: &ArchOrderPayload,
) -> Value {
    let kind = match payload.kind {
        ArchOrderKind::Market => serde_json::json!({ "type": "market" }),
        ArchOrderKind::Rfq { rfq_id } => serde_json::json!({ "type": "rfq", "rfq_id": rfq_id }),
        ArchOrderKind::Limit => serde_json::json!({ "type": "limit" }),
        ArchOrderKind::Trigger {
            trigger_price,
            above,
        } => serde_json::json!({
            "type": "trigger",
            "trigger_price": trigger_price,
            "above": above,
        }),
    };
    serde_json::json!({
        "account": account_hex,
        "market": payload.market,
        "side": if payload.is_buy { "buy" } else { "sell" },
        "lots": payload.lots,
        "kind": kind,
        "limit_price": payload.limit_price,
        "reduce_only": payload.reduce_only,
        "expires_at_ms": payload.expires_at_ms,
        "nonce": payload.nonce,
        "isolated_margin": payload.isolated_margin,
        "signer": signer_hex,
        "signature": sig,
    })
}

/// Build the official Arch `POST /v2/orders/cancel` JSON request body (no `nonce`).
pub(crate) fn build_cancel_request_body(
    account_hex: &str,
    signer_hex: &str,
    sig: &str,
    order_id: u64,
) -> Value {
    serde_json::json!({
        "account": account_hex,
        "order_id": order_id,
        "signer": signer_hex,
        "signature": sig,
    })
}

/// Merge a post-cancel `/v2/orders/by-nonce` refresh into the simulated-IOC
/// [`Order`] without ever regressing `filled_quantity` on a lagging read.
fn merge_ioc_cancel_refresh(order: &mut Order, latest: &OrderInfo) {
    let prev_filled = order.filled_quantity;
    if latest.filled_quantity.is_finite() {
        order.filled_quantity = order.filled_quantity.max(latest.filled_quantity);
    }
    let fill_advanced_or_matched =
        latest.filled_quantity.is_finite() && latest.filled_quantity >= prev_filled;
    if latest
        .average_fill_price
        .is_some_and(|p| p.is_finite() && p > 0.0)
        && (order.average_fill_price.is_none() || fill_advanced_or_matched)
    {
        order.average_fill_price = latest.average_fill_price;
    }
    order.status = match latest.status {
        OrderStatus::Filled | OrderStatus::Canceled => latest.status,
        OrderStatus::Rejected if order.filled_quantity <= 0.0 => OrderStatus::Rejected,
        _ => OrderStatus::Unresolved,
    };
}

/// Map an Arch HTTP refusal response (422 / 429 / 503 / 5xx) to `VenueError`.
pub(crate) fn map_arch_http_error(status: reqwest::StatusCode, body: &str) -> VenueError {
    let code = status.as_u16();
    let lower = body.to_ascii_lowercase();
    let label = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| {
            v.get("error")
                .or_else(|| v.get("code"))
                .or_else(|| v.get("reason"))
                .and_then(|x| x.as_str())
                .map(|s| crate::venues::common::sanitize_http_error_body(s, 200))
        })
        .unwrap_or_else(|| crate::venues::common::sanitize_http_error_body(body, 200));

    if matches!(code, 418 | 429) {
        return VenueError::RateLimited {
            code: Some(code as i64),
            msg: format!("Arch 触发限流：{label}"),
        };
    }
    if code == 503 {
        return VenueError::UnknownOutcome(format!("Arch 服务暂时不可用（503）：{label}"));
    }
    if code >= 500 {
        return VenueError::UnknownOutcome(format!("Arch 服务异常（HTTP {code}）：{label}"));
    }
    if matches!(code, 408 | 409 | 425) {
        return VenueError::UnknownOutcome(format!("Arch 请求结果未知（HTTP {code}）：{label}"));
    }

    let refusal_labels = [
        "insufficient_margin",
        "position_limit",
        "bad_size",
        "bad_order",
        "reduce_only",
        "price_limit",
        "no_quote",
        "maker_capacity",
        "halted",
        "market_closed",
        "nonce_used",
        "too_many_nonces",
        "too_many_orders",
        "bad_signature",
        "not_authorized",
        "unknown_order",
    ];
    for r in refusal_labels {
        if lower.contains(r) {
            return VenueError::Rejected {
                code: Some(code as i64),
                msg: format!("Arch 拒单（{r}）：{label}"),
            };
        }
    }
    if code == 422 || code == 400 || code == 401 || code == 403 || code == 404 {
        return VenueError::Rejected {
            code: Some(code as i64),
            msg: format!("Arch 拒单（HTTP {code}）：{label}"),
        };
    }
    VenueError::UnknownOutcome(format!("Arch 请求异常（HTTP {code}）：{label}"))
}

pub(crate) fn check_arch_http_200_error(v: &Value, path: &str) -> VenueResult<()> {
    for key in ["error", "reason", "code"] {
        if let Some(val) = v.get(key).filter(|x| !x.is_null()) {
            let msg = match val {
                Value::String(s) => s.trim().to_string(),
                Value::Number(n) => {
                    if n.as_i64() == Some(0) || n.as_u64() == Some(0) {
                        continue;
                    }
                    n.to_string()
                }
                Value::Bool(false) => continue,
                other => other.to_string(),
            };
            if msg.is_empty() {
                continue;
            }
            if key == "code" && msg == "0" {
                continue;
            }
            let safe_msg = crate::venues::common::sanitize_http_error_body(&msg, 200);
            let lower_msg = msg.to_ascii_lowercase();
            let is_rate_limited = matches!(msg.as_str(), "429" | "418" | "50009" | "50011")
                || lower_msg.contains("rate limit")
                || lower_msg.contains("rate_limit")
                || lower_msg.contains("too many requests")
                || lower_msg.contains("throttl");
            if is_rate_limited {
                return Err(VenueError::rate_limited(
                    msg.parse::<i64>().ok(),
                    format!("Arch {path} 触发限流（{key}）：{safe_msg}"),
                ));
            }
            if key == "reason" {
                let status_lower = v
                    .get("status")
                    .and_then(|s| s.as_str())
                    .map(|s| s.trim().to_ascii_lowercase());
                let is_active_or_filled_status = status_lower.as_deref().is_some_and(|st| {
                    matches!(
                        st,
                        "filled"
                            | "partially_filled"
                            | "resting"
                            | "open"
                            | "placed"
                            | "accepted"
                            | "triggered"
                    )
                });
                let is_cancel_status = status_lower
                    .as_deref()
                    .is_some_and(|st| matches!(st, "cancelled" | "canceled" | "expired"));
                let is_informational_cancel_reason = matches!(
                    lower_msg.as_str(),
                    "immediate_or_cancel"
                        | "ioc"
                        | "fill_or_kill"
                        | "fok"
                        | "time_in_force_expired"
                        | "tif_expired"
                        | "user_cancelled"
                        | "user_canceled"
                        | "client_cancelled"
                        | "client_canceled"
                        | "cancelled_by_user"
                        | "canceled_by_user"
                        | "post_only"
                        | "post_only_cancelled"
                        | "post_only_canceled"
                        | "self_trade_prevention"
                        | "stp"
                        | "no_liquidity"
                        | "unfilled"
                );
                let has_fills = v
                    .get("filled_lots")
                    .and_then(|x| x.as_u64().or_else(|| x.as_str().and_then(|s| s.parse().ok())))
                    .is_some_and(|n| n > 0)
                    || v.get("fills")
                        .and_then(|x| x.as_array())
                        .is_some_and(|a| !a.is_empty());
                if is_active_or_filled_status
                    || (is_cancel_status && (is_informational_cancel_reason || has_fills))
                    || matches!(
                        lower_msg.as_str(),
                        "filled"
                            | "ok"
                            | "accepted"
                            | "success"
                            | "open"
                            | "resting"
                            | "placed"
                            | "triggered"
                            | "partially_filled"
                            | "cancelled"
                            | "canceled"
                            | "expired"
                    )
                {
                    continue;
                }
            }
            return Err(VenueError::rejected(format!(
                "Arch {path} 拒单（{key}）：{safe_msg}"
            )));
        }
    }
    Ok(())
}

fn validate_arch_order_type(order_type: &str) -> Result<String, String> {
    let ot = order_type.trim().to_ascii_lowercase();
    match ot.as_str() {
        "limit" | "market" | "ioc" | "trigger" => Ok(ot),
        "post_only" => Err("Arch 不支持 post_only 挂单".to_string()),
        "fok" => Err("Arch 不支持 FOK 订单".to_string()),
        other => Err(format!("Arch 不支持的订单类型：{other}")),
    }
}

fn validate_arch_lots(lots: u64, max_order_lots: u64) -> Result<(), String> {
    if lots == 0 {
        return Err("下单数量折算 lots 为 0".to_string());
    }
    if max_order_lots > 0 && lots > max_order_lots {
        return Err(format!(
            "下单数量折算 {lots} lots 超过最大单笔限制 {max_order_lots}"
        ));
    }
    Ok(())
}

fn validate_arch_leverage(leverage: u32) -> Result<u32, String> {
    if leverage == 0 {
        return Err("杠杆倍数必须大于 0".to_string());
    }
    Ok(leverage.saturating_mul(100))
}

fn resolve_arch_trigger_limit_price(trig_is_mkt: bool, limit_px_atoms: u64) -> Result<u64, String> {
    if trig_is_mkt {
        return Ok(0);
    }
    if limit_px_atoms == 0 {
        return Err("Arch 限价触发单必须指定大于 0 的执行价格".to_string());
    }
    Ok(limit_px_atoms)
}

fn validate_arch_limit_price(price: Option<f64>) -> Result<Option<f64>, String> {
    let Some(p) = price else {
        return Ok(None);
    };
    if !p.is_finite() || p <= 0.0 {
        return Err(format!("下单价格必须为大于 0 的有限数：{p}"));
    }
    Ok(Some(p))
}

/// Parse Arch `POST /v2/orders` JSON response into `Order`.
pub(crate) fn parse_place_order_response(
    v: &Value,
    req: &OrderRequest,
    cloid: String,
    account_id: &str,
    exchange_id: &str,
    spec: &ArchMarketSpec,
    collateral_decimals: u32,
) -> VenueResult<Order> {
    use super::rest::parse_u64_value;

    let status_str = v["status"].as_str().unwrap_or("").trim().to_ascii_lowercase();
    let oid = v["order_id"]
        .as_u64()
        .map(|n| n.to_string())
        .or_else(|| v["order_id"].as_str().map(|s| s.trim().to_string()))
        .unwrap_or_default();

    let mut filled_lots: u64 = 0;
    let mut priced_qty: f64 = 0.0;
    let mut notional_sum: f64 = 0.0;
    if let Some(fills) = v["fills"].as_array() {
        for f in fills {
            let lots = parse_u64_value(&f["size"])
                .or_else(|| parse_u64_value(&f["lots"]))
                .unwrap_or(0);
            let px_atoms = parse_u64_value(&f["price"]).unwrap_or(0);
            if lots > 0 {
                filled_lots = filled_lots.checked_add(lots).ok_or_else(|| {
                    VenueError::UnknownOutcome(format!("Arch 累计成交 lots 溢出：{filled_lots} + {lots}"))
                })?;
                if px_atoms > 0 {
                    let lots_i64 = i64::try_from(lots).map_err(|_| {
                        VenueError::UnknownOutcome(format!("Arch 成交 lots 超出 i64 范围：{lots}"))
                    })?;
                    let qty = lots_to_qty(lots_i64, spec.lots_per_unit);
                    let px = atoms_per_lot_to_usd(px_atoms, spec.lots_per_unit, collateral_decimals);
                    if qty.is_finite() && qty > 0.0 && px.is_finite() && px > 0.0 {
                        let prod = qty * px;
                        if prod.is_finite() {
                            notional_sum += prod;
                            priced_qty += qty;
                        }
                    }
                }
            }
        }
    }

    let filled_lots_i64 = i64::try_from(filled_lots).map_err(|_| {
        VenueError::UnknownOutcome(format!("Arch 累计成交 lots 超出 i64 范围：{filled_lots}"))
    })?;
    let filled_quantity = lots_to_qty(filled_lots_i64, spec.lots_per_unit);
    let average_fill_price = (priced_qty > 0.0)
        .then_some(notional_sum / priced_qty)
        .filter(|p| p.is_finite() && *p > 0.0);
    let req_ot = req.order_type.trim().to_ascii_lowercase();
    let is_immediate_req = matches!(req_ot.as_str(), "ioc" | "market");
    let status = match status_str.as_str() {
        "filled" => OrderStatus::Filled,
        "resting" | "open" => {
            if filled_quantity > 0.0 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Open
            }
        }
        "partially_filled" => OrderStatus::PartiallyFilled,
        "cancelled" | "canceled" | "expired" => {
            if filled_quantity > 0.0 || is_immediate_req {
                if status_str == "expired" {
                    OrderStatus::Expired
                } else {
                    OrderStatus::Canceled
                }
            } else {
                let reason = crate::venues::common::sanitize_http_error_body(
                    v["reason"]
                        .as_str()
                        .or_else(|| v["error"].as_str())
                        .unwrap_or(&status_str),
                    200,
                );
                return Err(VenueError::rejected(format!(
                    "Arch 下单被拒绝（status={status_str}）：{reason}"
                )));
            }
        }
        "rejected" | "failed" | "error" => {
            let reason = crate::venues::common::sanitize_http_error_body(
                v["reason"]
                    .as_str()
                    .or_else(|| v["error"].as_str())
                    .unwrap_or(&status_str),
                200,
            );
            return Err(VenueError::rejected(format!(
                "Arch 下单被拒绝（status={status_str}）：{reason}"
            )));
        }
        "" => {
            if filled_quantity >= req.quantity && req.quantity > 0.0 {
                OrderStatus::Filled
            } else if filled_quantity > 0.0 {
                OrderStatus::PartiallyFilled
            } else {
                return Err(VenueError::UnknownOutcome(
                    "Arch 下单响应缺少 status 字段且无成交".to_string(),
                ));
            }
        }
        other => {
            if filled_quantity >= req.quantity && req.quantity > 0.0 {
                OrderStatus::Filled
            } else if filled_quantity > 0.0 {
                OrderStatus::PartiallyFilled
            } else {
                return Err(VenueError::UnknownOutcome(format!(
                    "Arch 下单返回未知状态：{other}"
                )));
            }
        }
    };
    let allow_empty_oid = matches!(status, OrderStatus::Filled)
        || (matches!(status, OrderStatus::Canceled | OrderStatus::Expired)
            && (filled_quantity > 0.0 || is_immediate_req));
    if oid.is_empty() && !allow_empty_oid {
        return Err(VenueError::UnknownOutcome(format!(
            "Arch 下单响应缺少 order_id（status={status_str}）"
        )));
    }

    Ok(Order {
        order_id: oid,
        client_order_id: cloid,
        exchange_id: exchange_id.to_string(),
        account_id: account_id.to_string(),
        symbol: req.symbol.clone(),
        side: req.side.to_ascii_lowercase(),
        order_type: req.order_type.to_ascii_lowercase(),
        quantity: req.quantity,
        price: req.price,
        status,
        ts: now_ms(),
        trigger_px: req.trigger_px,
        tpsl: req.tpsl.clone(),
        filled_quantity,
        average_fill_price,
        reduce_only: req.reduce_only,
        is_position_tpsl: false,
    })
}

impl ArchAdapter {
    async fn resolve_market(&self, symbol: &str) -> VenueResult<ArchMarketSpec> {
        let _ = self.ensure_markets().await;
        let key = symbol.trim();
        let cached = self
            .markets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned();
        if let Some(s) = cached {
            return Ok(s);
        }
        self.refresh_markets()
            .await
            .map_err(|e| VenueError::rejected(format!("Arch 刷新市场元数据失败：{e}")))?;
        self.markets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
            .ok_or_else(|| VenueError::rejected(format!("Arch 未找到交易对：{key}")))
    }

    async fn send_cancel_locked(
        &self,
        exchange_bytes: &[u8; 32],
        oid_u64: u64,
    ) -> VenueResult<()> {
        let (tag, borsh) = encode_cancel_v1(&self.account_bytes, oid_u64);
        let digest = digest_tagged(exchange_bytes, tag, &borsh);
        let sig = self.signer.try_sign_digest(&digest).map_err(VenueError::rejected)?;
        let body = build_cancel_request_body(
            &self.account_hex,
            &self.signer.public_key_hex(),
            &sig,
            oid_u64,
        );
        let _ = self
            .post_signed_json("/v2/orders/cancel", &body, true)
            .await?;
        Ok(())
    }

    async fn post_signed_json(
        &self,
        path: &str,
        body: &Value,
        risk_reducing: bool,
    ) -> VenueResult<Value> {
        if risk_reducing {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        let url = format!("{ARCH_REST_URL}{path}");
        let payload_str = body.to_string();
        let req = self
            .http()
            .post(&url)
            .header("Content-Type", "application/json")
            .body(payload_str);
        let resp = crate::net::send_write(req)
            .await
            .map_err(|e| VenueError::UnknownOutcome(format!("Arch {path} 发送失败：{e}")))?;
        let status = resp.status();
        if !status.is_success() {
            self.cool_down.note_http_status(status, true);
        }
        let text = resp
            .text()
            .await
            .map_err(|e| VenueError::UnknownOutcome(format!("Arch {path} 读取响应失败：{e}")))?;
        if !status.is_success() {
            return Err(map_arch_http_error(status, &text));
        }
        let v: Value = serde_json::from_str(&text)
            .map_err(|e| VenueError::UnknownOutcome(format!("Arch {path} JSON 解析失败：{e}")))?;
        if let Err(err) = check_arch_http_200_error(&v, path) {
            if let VenueError::RateLimited { code, .. } = &err {
                let status = if *code == Some(418) {
                    reqwest::StatusCode::IM_A_TEAPOT
                } else {
                    reqwest::StatusCode::TOO_MANY_REQUESTS
                };
                self.cool_down.note_http_status(status, true);
            }
            return Err(err);
        }
        Ok(v)
    }
}

#[async_trait]
impl ExchangeAdapter for ArchAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "Arch"
    }

    fn ws_pushes_position_snapshots(&self) -> bool {
        false
    }

    async fn connect(&self) -> VenueResult<()> {
        let _ = self
            .ensure_info()
            .await
            .map_err(|e| VenueError::transport(format!("Arch /v2/info 失败：{e}")))?;
        self.refresh_markets()
            .await
            .map_err(|e| VenueError::transport(format!("Arch /v2/markets 失败：{e}")))?;
        self.running.store(true, Ordering::SeqCst);
        self.fetch_and_publish_account(true).await;
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        self.running.store(false, Ordering::SeqCst);
        crate::venues::common::rest_poll_clear(&format!("{}:{}", self.id, self.account_id));
        self.stop.notify_waiters();
        self.wake.notify_waiters();
        Ok(())
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        self.check_cool()?;
        let (_, orders) = self
            .fetch_account_state()
            .await
            .map_err(VenueError::transport)?;
        Ok(orders)
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        if req.reduce_only {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        let info = self
            .ensure_info()
            .await
            .map_err(|e| VenueError::rejected(format!("Arch 获取 info 失败：{e}")))?;
        let spec = self.resolve_market(&req.symbol).await?;
        let is_buy = match req.side.to_ascii_lowercase().as_str() {
            "buy" | "long" | "bid" => true,
            "sell" | "short" | "ask" => false,
            other => return Err(VenueError::rejected(format!("不支持的下单方向：{other}"))),
        };
        let ot = validate_arch_order_type(&req.order_type).map_err(VenueError::rejected)?;
        let lots = qty_to_lots(req.quantity, spec.lots_per_unit).map_err(VenueError::rejected)?;
        validate_arch_lots(lots, spec.max_order_lots).map_err(VenueError::rejected)?;
        let decimals = info.collateral_decimals;
        let round_up = if ot == "market" || ot == "ioc" {
            is_buy
        } else {
            !is_buy
        };
        let limit_px_atoms = match validate_arch_limit_price(req.price).map_err(VenueError::rejected)? {
            Some(p) => {
                let atoms =
                    usd_to_atoms_per_lot_directional(p, spec.lots_per_unit, decimals, round_up)
                        .map_err(VenueError::rejected)?;
                if atoms == 0 {
                    return Err(VenueError::rejected(
                        "订单价格低于 Arch 最小原子刻度（向下取整为 0），已拒绝防误发无保护市价单"
                            .to_string(),
                    ));
                }
                atoms
            }
            None => 0,
        };

        let now = now_ms();
        let (kind, limit_price, expires_at_ms) = if let Some(trig_usd) = req.trigger_px {
            if !trig_usd.is_finite() || trig_usd <= 0.0 {
                return Err(VenueError::rejected(
                    "触发价必须为大于 0 的有限数".to_string(),
                ));
            }
            let above = trigger_above_direction(req.tpsl.as_deref(), is_buy)
                .map_err(VenueError::rejected)?;
            // Round conservatively toward earlier protection trigger:
            // when triggering on price rising (`above == true`), floor; when falling (`above == false`), ceil.
            let trigger_price = usd_to_atoms_per_lot_directional(
                trig_usd,
                spec.lots_per_unit,
                decimals,
                !above,
            )
            .map_err(VenueError::rejected)?;
            if trigger_price == 0 {
                return Err(VenueError::rejected(
                    "触发价低于 Arch 最小原子刻度（取整为 0），已拒绝".to_string(),
                ));
            }
            let trig_is_mkt = req.trigger_is_market.or(req.is_market).unwrap_or(true);
            let trig_limit_px = resolve_arch_trigger_limit_price(trig_is_mkt, limit_px_atoms)
                .map_err(VenueError::rejected)?;
            (
                ArchOrderKind::Trigger {
                    trigger_price,
                    above,
                },
                trig_limit_px,
                now + TRIGGER_EXPIRY_MS,
            )
        } else {
            match ot.as_str() {
                "market" | "ioc" => (
                    ArchOrderKind::Market,
                    limit_px_atoms,
                    now + MARKET_EXPIRY_MS,
                ),
                "limit" => {
                    if limit_px_atoms == 0 {
                        return Err(VenueError::rejected(
                            "限价单必须指定大于 0 的价格".to_string(),
                        ));
                    }
                    (ArchOrderKind::Limit, limit_px_atoms, now + LIMIT_EXPIRY_MS)
                }
                "trigger" => {
                    return Err(VenueError::rejected(
                        "Arch 触发单缺少 trigger_px".to_string(),
                    ));
                }
                other => {
                    return Err(VenueError::rejected(format!(
                        "Arch 不支持的订单类型：{other}"
                    )));
                }
            }
        };

        let _guard = self.write_lock.lock().await;
        let nonce = self.next_order_nonce();

        let cloid = req
            .client_order_id
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("arch-{now}-{nonce}"));

        let payload = ArchOrderPayload {
            account: self.account_bytes,
            market: spec.market_id,
            is_buy,
            lots,
            kind,
            limit_price,
            reduce_only: req.reduce_only,
            expires_at_ms: expires_at_ms as u64,
            nonce,
            isolated_margin: 0,
        };
        let (tag, borsh) = encode_order_v1(&payload);
        let digest = digest_tagged(&info.exchange_bytes, tag, &borsh);
        let sig = self.signer.try_sign_digest(&digest).map_err(VenueError::rejected)?;

        let body = build_order_request_body(
            &self.account_hex,
            &self.signer.public_key_hex(),
            &sig,
            &payload,
        );

        let res = self
            .post_signed_json("/v2/orders", &body, req.reduce_only)
            .await;
        if matches!(res, Ok(_) | Err(VenueError::UnknownOutcome(_))) {
            self.cloid_to_nonce
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(cloid.clone(), nonce);
        }
        let v = match res {
            Ok(v) => v,
            Err(e) => {
                drop(_guard);
                return Err(e);
            }
        };
        let mut order = match parse_place_order_response(
            &v,
            &req,
            cloid.clone(),
            &self.account_id,
            &self.id,
            &spec,
            decimals,
        ) {
            Ok(o) => o,
            Err(e) => {
                drop(_guard);
                return Err(e);
            }
        };
        if limit_price > 0 {
            order.price = Some(atoms_per_lot_to_usd(limit_price, spec.lots_per_unit, decimals));
        }
        if let ArchOrderKind::Trigger { trigger_price, .. } = kind {
            order.trigger_px = Some(atoms_per_lot_to_usd(
                trigger_price,
                spec.lots_per_unit,
                decimals,
            ));
        }
        let needs_ioc_cancel = ot == "ioc"
            && matches!(order.status, OrderStatus::Open | OrderStatus::PartiallyFilled)
            && !order.order_id.is_empty();
        drop(_guard);
        if needs_ioc_cancel {
            match order.order_id.trim().parse::<u64>() {
                Ok(oid_u64) => {
                    if let Err(e) = self.send_cancel_locked(&info.exchange_bytes, oid_u64).await {
                        tracing::warn!(
                            account_id = %self.account_id,
                            order_id = %order.order_id,
                            symbol = %req.symbol,
                            "Arch 模拟 IOC 下单后撤单失败（订单最长 60s 自动过期，复查权威态交对账收敛）：{e}"
                        );
                    }
                }
                Err(_) => {
                    tracing::warn!(
                        account_id = %self.account_id,
                        order_id = %order.order_id,
                        "Arch 模拟 IOC 订单号无法解析为 u64，跳过即时撤单并复查权威态"
                    );
                }
            }
            match self
                .fetch_order_by_nonce(nonce, Some(&cloid), req.reduce_only)
                .await
            {
                Ok(latest) => merge_ioc_cancel_refresh(&mut order, &latest),
                Err(e) => {
                    tracing::warn!(
                        account_id = %self.account_id,
                        order_id = %order.order_id,
                        "Arch 模拟 IOC 撤单后复查成交量失败，标记 Unresolved 交对账收敛：{e}"
                    );
                    order.status = OrderStatus::Unresolved;
                }
            }
        }
        self.wake_sync();
        Ok(order)
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        _symbol: &str,
    ) -> VenueResult<()> {
        self.check_cool_risk_reducing()?;
        let info = self
            .ensure_info()
            .await
            .map_err(|e| VenueError::rejected(format!("Arch 获取 info 失败：{e}")))?;
        let trimmed = order_id.trim();
        // Prefer locally cached exchange order_id (or numeric oid) before
        // falling back to `fetch_order_by_nonce` so risk-reducing cancels are
        // never blocked by a read-poll 429 or transient 5xx cooldown.
        let oid_u64 = if let Some(oid) = self.resolve_stored_oid(trimmed) {
            oid
        } else if let Ok(n) = trimmed.parse::<u64>() {
            n
        } else if let Some(nonce) = self.resolve_nonce(trimmed) {
            let ord_info = self.fetch_order_by_nonce(nonce, Some(trimmed), true).await?;
            ord_info.order_id.parse::<u64>().map_err(|_| {
                VenueError::rejected(format!("无法解析订单号：{}", ord_info.order_id))
            })?
        } else {
            return Err(VenueError::rejected(format!("未知订单 ID：{order_id}")));
        };

        self.send_cancel_locked(&info.exchange_bytes, oid_u64).await?;
        self.wake_sync();
        Ok(())
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        let cloid = cloid.trim();
        if cloid.is_empty() {
            return Err(VenueError::rejected(UNKNOWN_OID));
        }
        if let Some(nonce) = self.resolve_nonce(cloid) {
            return self.fetch_order_by_nonce(nonce, Some(cloid), false).await;
        }
        let stored_oid_str = self.resolve_stored_oid(cloid).map(|oid| oid.to_string());
        let history = self.fetch_order_history().await?;
        history
            .into_iter()
            .find(|o| {
                o.client_order_id == cloid
                    || o.order_id == cloid
                    || stored_oid_str.as_deref() == Some(o.order_id.as_str())
            })
            .ok_or_else(|| VenueError::rejected(UNKNOWN_OID))
    }

    async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
        let oid_str = oid.to_string();
        let history = self.fetch_order_history().await?;
        history
            .into_iter()
            .find(|o| o.order_id == oid_str)
            .ok_or_else(|| VenueError::rejected(UNKNOWN_OID))
    }

    async fn query_fills(&self, _account_id: &str, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        let cloid = cloid.trim();
        if cloid.is_empty() {
            return Ok(Vec::new());
        }
        let mut resolved_oid = self.resolve_stored_oid(cloid).map(|o| o.to_string());
        if resolved_oid.is_none() {
            if let Some(nonce) = self.resolve_nonce(cloid) {
                if let Ok(ord) = self.fetch_order_by_nonce(nonce, Some(cloid), false).await {
                    if !ord.order_id.is_empty() {
                        resolved_oid = Some(ord.order_id);
                    }
                }
            }
        }
        let fills = self.fetch_fills_all().await?;
        Ok(fills
            .into_iter()
            .filter(|f| {
                f.client_order_id == cloid
                    || f.order_id == cloid
                    || resolved_oid
                        .as_deref()
                        .is_some_and(|oid| !oid.is_empty() && f.order_id == oid)
            })
            .map(|mut f| {
                f.client_order_id = cloid.to_string();
                f
            })
            .collect())
    }

    async fn query_funding_payments(
        &self,
        _account_id: &str,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<FundingPayment>> {
        self.fetch_funding_payments_rest(symbol, since_ms).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.check_cool()?;
        let leverage_x100 = validate_arch_leverage(leverage).map_err(VenueError::rejected)?;
        let info = self
            .ensure_info()
            .await
            .map_err(|e| VenueError::rejected(format!("Arch 获取 info 失败：{e}")))?;
        let spec = self.resolve_market(symbol).await?;
        let _guard = self.write_lock.lock().await;
        let nonce = self.next_mgmt_nonce();
        let (tag, borsh) =
            encode_leverage_v1(&self.account_bytes, spec.market_id, leverage_x100, nonce);
        let digest = digest_tagged(&info.exchange_bytes, tag, &borsh);
        let sig = self.signer.try_sign_digest(&digest).map_err(VenueError::rejected)?;
        let body = serde_json::json!({
            "account": self.account_hex,
            "signer": self.signer.public_key_hex(),
            "signature": sig,
            "market": spec.market_id,
            "leverage_x100": leverage_x100,
            "nonce": nonce,
        });
        self.post_signed_json("/v2/leverage", &body, false).await?;
        Ok(())
    }

    async fn update_isolated_margin(
        &self,
        symbol: &str,
        _is_buy: bool,
        delta_usd: f64,
    ) -> VenueResult<()> {
        let risk_reducing = delta_usd > 0.0;
        if risk_reducing {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        let info = self
            .ensure_info()
            .await
            .map_err(|e| VenueError::rejected(format!("Arch 获取 info 失败：{e}")))?;
        let spec = self.resolve_market(symbol).await?;
        let delta =
            usd_to_atoms(delta_usd, info.collateral_decimals).map_err(VenueError::rejected)?;
        let _guard = self.write_lock.lock().await;
        let nonce = self.next_mgmt_nonce();
        let (tag, borsh) = encode_margin_v1(&self.account_bytes, spec.market_id, delta, nonce);
        let digest = digest_tagged(&info.exchange_bytes, tag, &borsh);
        let sig = self.signer.try_sign_digest(&digest).map_err(VenueError::rejected)?;
        let body = serde_json::json!({
            "account": self.account_hex,
            "signer": self.signer.public_key_hex(),
            "signature": sig,
            "market": spec.market_id,
            "delta": delta,
            "nonce": nonce,
        });
        let _ = self
            .post_signed_json("/v2/margin", &body, risk_reducing)
            .await?;
        Ok(())
    }

    async fn run(&self) {
        self.running.store(true, Ordering::SeqCst);
        tokio::join!(self.rest_loop(), self.ws_loop());
    }

    fn ws_healthy(&self) -> bool {
        self.base.ws_healthy()
    }

    fn ws_degraded(&self) -> bool {
        self.base.ws_degraded()
    }

    fn wake_sync(&self) {
        self.wake.notify_one();
    }

    fn trigger_ws_reconnect(&self) {
        self.base.trigger_ws_reconnect();
    }

    async fn fetch_positions_rest(&self) -> Result<Option<Vec<LivePosition>>, String> {
        let (snap, _) = self.fetch_account_state().await?;
        Ok(Some(snap.positions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trigger_above_direction_matches_tp_sl_rules() {
        assert_eq!(trigger_above_direction(Some("tp"), false), Ok(true)); // short close (sell) TP -> above
        assert_eq!(trigger_above_direction(Some("tp"), true), Ok(false)); // buy close short TP -> below
        assert_eq!(trigger_above_direction(Some("sl"), false), Ok(false)); // sell close long SL -> below
        assert_eq!(trigger_above_direction(Some("sl"), true), Ok(true)); // buy close short SL -> above
        assert!(trigger_above_direction(None, true).is_err());
        assert!(trigger_above_direction(None, false).is_err());
        assert!(trigger_above_direction(Some("unknown"), true).is_err());
    }

    #[test]
    fn build_order_request_body_matches_official_wire_schema() {
        let base = ArchOrderPayload {
            account: [0x11; 32],
            market: 2,
            is_buy: true,
            lots: 12_345,
            kind: ArchOrderKind::Market,
            limit_price: 0,
            reduce_only: false,
            expires_at_ms: 1_800_000_060_000,
            nonce: 1_800_000_000_000_123,
            isolated_margin: 0,
        };

        let mkt = build_order_request_body("aa", "bb", "cc", &base);
        assert_eq!(mkt["lots"], 12_345);
        assert!(mkt.get("size").is_none());
        assert_eq!(mkt["kind"], serde_json::json!({ "type": "market" }));
        assert_eq!(mkt["isolated_margin"], 0);
        assert_eq!(mkt["side"], "buy");
        assert_eq!(mkt["market"], 2);
        assert_eq!(mkt["nonce"], 1_800_000_000_000_123u64);
        assert_eq!(mkt["expires_at_ms"], 1_800_000_060_000u64);

        let lim = ArchOrderPayload {
            kind: ArchOrderKind::Limit,
            limit_price: 60_000_000,
            is_buy: false,
            reduce_only: true,
            isolated_margin: 500,
            ..base
        };
        let lim_body = build_order_request_body("aa", "bb", "cc", &lim);
        assert_eq!(lim_body["kind"], serde_json::json!({ "type": "limit" }));
        assert_eq!(lim_body["lots"], 12_345);
        assert_eq!(lim_body["side"], "sell");
        assert_eq!(lim_body["limit_price"], 60_000_000);
        assert_eq!(lim_body["reduce_only"], true);
        assert_eq!(lim_body["isolated_margin"], 500);

        let trig_above = ArchOrderPayload {
            kind: ArchOrderKind::Trigger {
                trigger_price: 70_000_000,
                above: true,
            },
            ..base
        };
        assert_eq!(
            build_order_request_body("aa", "bb", "cc", &trig_above)["kind"],
            serde_json::json!({
                "type": "trigger",
                "trigger_price": 70_000_000,
                "above": true,
            })
        );

        let trig_below = ArchOrderPayload {
            kind: ArchOrderKind::Trigger {
                trigger_price: 50_000_000,
                above: false,
            },
            ..base
        };
        assert_eq!(
            build_order_request_body("aa", "bb", "cc", &trig_below)["kind"],
            serde_json::json!({
                "type": "trigger",
                "trigger_price": 50_000_000,
                "above": false,
            })
        );
    }

    #[test]
    fn build_cancel_request_body_has_no_nonce() {
        let body = build_cancel_request_body("acct-hex", "signer-hex", "sig-hex", 812);
        assert_eq!(body["account"], "acct-hex");
        assert_eq!(body["order_id"], 812);
        assert_eq!(body["signer"], "signer-hex");
        assert_eq!(body["signature"], "sig-hex");
        assert!(body.get("nonce").is_none());
        assert_eq!(body.as_object().unwrap().len(), 4);
    }

    #[test]
    fn cloid_nonce_cache_evicts_fifo_at_capacity() {
        let mut cache = super::super::CloidNonceCache::new(3);
        cache.insert("c1".to_string(), 1);
        cache.insert("c2".to_string(), 2);
        cache.insert("c3".to_string(), 3);
        assert_eq!(cache.get("c1"), Some(&1));

        // Updating an existing key must not evict another entry.
        cache.insert("c2".to_string(), 20);
        assert_eq!(cache.get("c1"), Some(&1));
        assert_eq!(cache.get("c2"), Some(&20));

        // Inserting a 4th distinct key evicts the oldest ("c1").
        cache.insert("c4".to_string(), 4);
        assert_eq!(cache.get("c1"), None);
        assert_eq!(cache.get("c2"), Some(&20));
        assert_eq!(cache.get("c3"), Some(&3));
        assert_eq!(cache.get("c4"), Some(&4));

        // Removing frees a slot so next insert does not evict "c2".
        assert_eq!(cache.remove("c3"), Some(3));
        cache.insert("c5".to_string(), 5);
        assert_eq!(cache.get("c2"), Some(&20));
        assert_eq!(cache.get("c4"), Some(&4));
        assert_eq!(cache.get("c5"), Some(&5));
    }

    #[test]
    fn map_arch_http_error_classifies_refusals_and_503() {
        let e1 = map_arch_http_error(
            reqwest::StatusCode::UNPROCESSABLE_ENTITY,
            r#"{"error":"insufficient_margin"}"#,
        );
        assert!(matches!(e1, VenueError::Rejected { .. }));
        assert!(e1.pre_send());

        let e2 = map_arch_http_error(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            r#"{"error":"rate_limit"}"#,
        );
        assert!(matches!(e2, VenueError::RateLimited { .. }));

        let e3 = map_arch_http_error(
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            r#"{"error":"busy"}"#,
        );
        assert!(matches!(e3, VenueError::UnknownOutcome(_)));
        assert!(!e3.pre_send());
    }

    #[test]
    fn parse_place_order_response_computes_vwap_from_fills() {
        let spec = ArchMarketSpec {
            market_id: 1,
            symbol: "BTC-USD".to_string(),
            lots_per_unit: 1000,
            ..Default::default()
        };
        let req = OrderRequest {
            exchange_id: "arch".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC-USD".to_string(),
            side: "buy".to_string(),
            order_type: "market".to_string(),
            quantity: 0.3,
            price: Some(61_000.0),
            client_order_id: Some("cl-99".to_string()),
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: Some(true),
            trigger_is_market: None,
            trigger_slippage_bps: None,
            expires_after_ms: None,
        };
        let resp = serde_json::json!({
            "status": "filled",
            "order_id": 12345,
            "fills": [
                { "size": 100, "price": 60_000_000u64 },
                { "size": 200, "price": 60_300_000u64 }
            ]
        });
        let order =
            parse_place_order_response(&resp, &req, "cl-99".to_string(), "acc-1", "arch", &spec, 6)
                .expect("ok");
        assert_eq!(order.order_id, "12345");
        assert_eq!(order.status, OrderStatus::Filled);
        assert!((order.filled_quantity - 0.3).abs() < 1e-6);
        assert!((order.average_fill_price.unwrap() - 60_200.0).abs() < 1e-3);
    }

    #[test]
    fn arch_http_200_error_and_strict_status_parsing() {
        assert!(check_arch_http_200_error(&serde_json::json!({"status": "resting"}), "/v2/orders").is_ok());
        assert!(check_arch_http_200_error(&serde_json::json!({"error": "bad_order"}), "/v2/orders").is_err());
        assert!(check_arch_http_200_error(&serde_json::json!({"reason": "halted"}), "/v2/orders").is_err());
        assert!(check_arch_http_200_error(&serde_json::json!({"code": 422}), "/v2/orders").is_err());
        assert!(check_arch_http_200_error(&serde_json::json!({"code": 0}), "/v2/orders").is_ok());
        assert!(check_arch_http_200_error(&serde_json::json!({"code": "0"}), "/v2/orders").is_ok());
        assert!(check_arch_http_200_error(&serde_json::json!({"code": " 0 "}), "/v2/orders").is_ok());
        assert!(check_arch_http_200_error(&serde_json::json!({"code": "422"}), "/v2/orders").is_err());
        for benign in [
            "filled",
            "ok",
            "accepted",
            "success",
            "open",
            "resting",
            "placed",
            "triggered",
            "FILLED",
        ] {
            assert!(
                check_arch_http_200_error(&serde_json::json!({"reason": benign}), "/v2/orders")
                    .is_ok(),
                "expected Ok for benign reason={benign}"
            );
        }

        let spec = ArchMarketSpec {
            market_id: 1,
            symbol: "BTC-USD".to_string(),
            lots_per_unit: 1000,
            ..Default::default()
        };
        let req = OrderRequest {
            exchange_id: "arch".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC-USD".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 0.3,
            price: Some(60_000.0),
            client_order_id: Some("cl-100".to_string()),
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            trigger_slippage_bps: None,
            expires_after_ms: None,
        };

        for rej_status in ["rejected", "cancelled", "expired"] {
            let resp = serde_json::json!({ "status": rej_status, "order_id": 123 });
            assert!(
                matches!(
                    parse_place_order_response(&resp, &req, "cl-100".to_string(), "acc-1", "arch", &spec, 6),
                    Err(VenueError::Rejected { .. })
                ),
                "expected Rejected for status={rej_status}"
            );
        }

        for unknown_status in ["mystery", ""] {
            let resp = serde_json::json!({ "status": unknown_status, "order_id": 123 });
            assert!(
                matches!(
                    parse_place_order_response(&resp, &req, "cl-100".to_string(), "acc-1", "arch", &spec, 6),
                    Err(VenueError::UnknownOutcome(_))
                ),
                "expected UnknownOutcome for status={unknown_status}"
            );
        }

        // Missing order_id on non-filled status must return UnknownOutcome.
        let no_oid = serde_json::json!({ "status": "resting" });
        assert!(matches!(
            parse_place_order_response(&no_oid, &req, "cl-100".to_string(), "acc-1", "arch", &spec, 6),
            Err(VenueError::UnknownOutcome(_))
        ));

        // Lots overflowing i64 must return UnknownOutcome instead of wrapping negative.
        let overflow_lots = serde_json::json!({
            "status": "filled",
            "order_id": "1000",
            "fills": [{ "size": (i64::MAX as u64) + 1, "price": 60_000_000u64 }]
        });
        assert!(matches!(
            parse_place_order_response(&overflow_lots, &req, "cl-100".to_string(), "acc-1", "arch", &spec, 6),
            Err(VenueError::UnknownOutcome(_))
        ));

        // String-encoded fills must parse properly.
        let str_fills = serde_json::json!({
            "status": "filled",
            "order_id": "999",
            "fills": [
                { "size": "100", "price": "60000000" },
                { "lots": "200", "price": "60300000" }
            ]
        });
        let order =
            parse_place_order_response(&str_fills, &req, "cl-100".to_string(), "acc-1", "arch", &spec, 6)
                .expect("ok");
        assert_eq!(order.order_id, "999");
        assert_eq!(order.status, OrderStatus::Filled);
        assert!((order.filled_quantity - 0.3).abs() < 1e-6);
        assert!((order.average_fill_price.unwrap() - 60_200.0).abs() < 1e-3);
    }

    #[test]
    fn arch_order_type_lots_and_leverage_guards() {
        for ok_ty in ["limit", "MARKET", "ioc", "IOC", "trigger"] {
            assert!(validate_arch_order_type(ok_ty).is_ok(), "{ok_ty}");
        }
        for bad_ty in ["post_only", "fok", "alo", ""] {
            assert!(validate_arch_order_type(bad_ty).is_err(), "{bad_ty}");
        }

        assert!(validate_arch_lots(0, 100).is_err());
        assert!(validate_arch_lots(101, 100).is_err());
        assert!(validate_arch_lots(100, 100).is_ok());
        assert!(validate_arch_lots(500, 0).is_ok());

        assert!(validate_arch_leverage(0).is_err());
        assert_eq!(validate_arch_leverage(10).unwrap(), 1000);

        assert_eq!(resolve_arch_trigger_limit_price(true, 0).unwrap(), 0);
        assert!(resolve_arch_trigger_limit_price(false, 0).is_err());
        assert_eq!(resolve_arch_trigger_limit_price(false, 60_000_000).unwrap(), 60_000_000);
    }

    #[test]
    fn resolve_nonce_does_not_confuse_order_id_with_nonce() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};

        let orders = Arc::new(crate::store::orders::OrderStore::new());
        orders.apply_query(&OrderInfo {
            order_id: "778899".to_string(),
            client_order_id: "arch-cloid-1".to_string(),
            account_id: "acc-1".to_string(),
            exchange_id: "arch".to_string(),
            symbol: "BTC-PERP".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Open,
            price: Some(95_000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: "manual".to_string(),
            created_at: 1000,
            updated_at: 1000,
        });

        let base = crate::venues::common::VenueBase::new(
            "arch",
            "acc-1".to_string(),
            crate::bus::EventBus::new(16),
            Arc::new(RwLock::new(HashMap::new())),
            orders,
            Arc::new(crate::reconcile::ReconcileState::new()),
        );
        let signer =
            Arc::new(super::super::sign::ArchSigner::from_secret_hex(&"01".repeat(32)).unwrap());
        let adapter = ArchAdapter::new(base, "aa".repeat(32), [0xaa; 32], signer);

        // Cache starts empty (simulating app restart or FIFO eviction).
        assert!(adapter
            .cloid_to_nonce
            .lock()
            .unwrap()
            .get("arch-cloid-1")
            .is_none());

        // resolve_nonce must return None and must NOT poison cloid_to_nonce with order_id.
        assert_eq!(adapter.resolve_nonce("arch-cloid-1"), None);
        assert!(adapter
            .cloid_to_nonce
            .lock()
            .unwrap()
            .get("arch-cloid-1")
            .is_none());

        // resolve_stored_oid reads the persisted exchange order_id without mutating cache.
        assert_eq!(adapter.resolve_stored_oid("arch-cloid-1"), Some(778_899));
        assert!(adapter
            .cloid_to_nonce
            .lock()
            .unwrap()
            .get("arch-cloid-1")
            .is_none());
        assert_eq!(adapter.resolve_stored_oid("missing-cloid"), None);
    }

    #[test]
    fn validate_arch_limit_price_rejects_non_positive_and_non_finite() {
        assert_eq!(validate_arch_limit_price(None), Ok(None));
        assert_eq!(validate_arch_limit_price(Some(123.45)), Ok(Some(123.45)));
        assert!(validate_arch_limit_price(Some(0.0)).is_err());
        assert!(validate_arch_limit_price(Some(-1.0)).is_err());
        assert!(validate_arch_limit_price(Some(f64::NAN)).is_err());
        assert!(validate_arch_limit_price(Some(f64::INFINITY)).is_err());
        assert!(validate_arch_limit_price(Some(f64::NEG_INFINITY)).is_err());
    }

    #[test]
    fn arch_error_helpers_redact_query_secrets() {
        let http_err = map_arch_http_error(
            reqwest::StatusCode::UNPROCESSABLE_ENTITY,
            r#"{"error":"bad_order https://perps.arch.network/v2/orders?signature=SECRET999"}"#,
        )
        .to_string();
        assert!(!http_err.contains("SECRET999"), "leaked secret: {http_err}");

        let ok_err = check_arch_http_200_error(
            &serde_json::json!({
                "error": "failed https://perps.arch.network/v2/orders?token=TOK123"
            }),
            "/v2/orders",
        )
        .expect_err("expected rejected")
        .to_string();
        assert!(!ok_err.contains("TOK123"), "leaked secret: {ok_err}");
    }

    #[test]
    fn map_arch_http_error_treats_http_418_as_rate_limited() {
        let err = map_arch_http_error(
            reqwest::StatusCode::IM_A_TEAPOT,
            r#"{"error":"rate_limited"}"#,
        );
        assert!(matches!(
            err,
            VenueError::RateLimited {
                code: Some(418),
                msg
            } if msg.contains("rate_limited")
        ));
    }

    #[test]
    fn ioc_cancel_refresh_never_regresses_filled_quantity() {
        let mut order = Order {
            order_id: "1001".into(),
            client_order_id: "cloid-arch-ioc-1".into(),
            exchange_id: "arch".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status: OrderStatus::PartiallyFilled,
            price: Some(90_000.0),
            quantity: 1.0,
            filled_quantity: 0.4,
            average_fill_price: Some(89_950.0),
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            ts: 1000,
        };

        let make_info = |filled_quantity: f64, avg_px: Option<f64>, status: OrderStatus| OrderInfo {
            order_id: "1001".into(),
            client_order_id: "cloid-arch-ioc-1".into(),
            exchange_id: "arch".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status,
            price: Some(90_000.0),
            quantity: 1.0,
            filled_quantity,
            remaining_quantity: (1.0 - filled_quantity).max(0.0),
            average_fill_price: avg_px,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            created_at: 1000,
            updated_at: 1000,
            origin: "manual".into(),
            error: None,
        };

        // Lagging by-nonce response reports 0.2 filled with a stale avg_px: must NOT regress filled_quantity or average_fill_price,
        // and non-terminal status stays Unresolved for reconciliation instead of fabricating Canceled.
        let lagging_stale_px = make_info(0.2, Some(88_000.0), OrderStatus::PartiallyFilled);
        merge_ioc_cancel_refresh(&mut order, &lagging_stale_px);
        assert!((order.filled_quantity - 0.4).abs() < 1e-9);
        assert_eq!(order.average_fill_price, Some(89_950.0));
        assert_eq!(order.status, OrderStatus::Unresolved);

        // Lagging by-nonce response reports 0.0 filled and Open: must NOT regress filled_quantity or average_fill_price.
        let lagging = make_info(0.0, None, OrderStatus::Open);
        merge_ioc_cancel_refresh(&mut order, &lagging);
        assert!((order.filled_quantity - 0.4).abs() < 1e-9);
        assert_eq!(order.average_fill_price, Some(89_950.0));
        assert_eq!(order.status, OrderStatus::Unresolved);

        // Inconsistent Rejected status with existing partial fill must stay Unresolved, never Rejected.
        let bad_rejected = make_info(0.0, None, OrderStatus::Rejected);
        merge_ioc_cancel_refresh(&mut order, &bad_rejected);
        assert!((order.filled_quantity - 0.4).abs() < 1e-9);
        assert_eq!(order.status, OrderStatus::Unresolved);

        // Newer by-nonce response advances to full fill: must advance filled_quantity and adopt Filled.
        let filled = make_info(1.0, Some(89_980.0), OrderStatus::Filled);
        merge_ioc_cancel_refresh(&mut order, &filled);
        assert!((order.filled_quantity - 1.0).abs() < 1e-9);
        assert_eq!(order.average_fill_price, Some(89_980.0));
        assert_eq!(order.status, OrderStatus::Filled);
    }

    #[test]
    fn v2_audit_a6_2_and_a8_2_arch_http_200_cancel_reason_and_409_unknown_outcome() {
        // A6-2: Valid cancelled/expired order responses carrying informational cancel `reason`
        // must pass `check_arch_http_200_error` so `parse_place_order_response` / order queries
        // can preserve IOC partial fills or cancelled status.
        let ioc_partial = serde_json::json!({
            "status": "cancelled",
            "reason": "immediate_or_cancel",
            "filled": "0.5"
        });
        assert!(check_arch_http_200_error(&ioc_partial, "/v2/orders").is_ok());

        let expired = serde_json::json!({
            "status": "expired",
            "reason": "time_in_force_expired"
        });
        assert!(check_arch_http_200_error(&expired, "/v2/orders/by-nonce").is_ok());

        // Real rejections (without valid order status or with status="rejected") must still fail.
        let rejected = serde_json::json!({
            "status": "rejected",
            "reason": "insufficient_margin"
        });
        assert!(matches!(
            check_arch_http_200_error(&rejected, "/v2/orders"),
            Err(VenueError::Rejected { .. })
        ));
        let bare_err = serde_json::json!({ "reason": "insufficient_margin" });
        assert!(matches!(
            check_arch_http_200_error(&bare_err, "/v2/orders"),
            Err(VenueError::Rejected { .. })
        ));

        // A8-2: HTTP 408/409/425 must stay UnknownOutcome even if body matches a refusal label.
        for status in [
            reqwest::StatusCode::REQUEST_TIMEOUT,
            reqwest::StatusCode::CONFLICT,
            reqwest::StatusCode::TOO_EARLY,
        ] {
            let err = map_arch_http_error(status, r#"{"reason":"insufficient_margin"}"#);
            assert!(
                matches!(err, VenueError::UnknownOutcome(_)),
                "HTTP {status} must map to UnknownOutcome, got {err:?}"
            );
        }
    }
}
