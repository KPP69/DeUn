//! PopDEX `ExchangeAdapter` implementation: on-chain precompile order/cancel/leverage via Web3 RPC.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value;

use super::catalog::PopdexMarketSpec;
use super::sign::{
    encode_cancel_order_calldata, encode_cancel_trigger_order_calldata, encode_client_order_id,
    encode_order_params, encode_place_order_calldata, encode_place_trigger_order_calldata,
    encode_update_leverage_calldata, f64_to_u256_18, generate_popdex_cloid,
    sanitize_client_order_id, OrderParamsInput,
    DEFAULT_GAS_LIMIT, EXEC_ORDER_LIMIT, EXEC_ORDER_MARKET, MARGIN_MODE_NONE, ORDER_PRECOMPILE,
    ORDER_TYPE_LIMIT, ORDER_TYPE_MARKET, ORDER_TYPE_PLAN, POPDEX_CHAIN_ID, POSITION_SIDE_LONG,
    POSITION_SIDE_NONE, POSITION_SIDE_SHORT, SIDE_BUY, SIDE_SELL, TIF_GTC, TIF_IOC, TIF_POST_ONLY,
    TRIGGER_PRICE_MARK, USER_CONFIG_PRECOMPILE,
};
use super::{PopdexAdapter, POPDEX_RPC_URL};
use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};
use crate::core::precision::{align_down, to_decimal};
use crate::core::types::{
    FundingPayment, LivePosition, Order, OrderInfo, OrderRequest, OrderStatus, TradeInfo,
};
use crate::core::util::now_ms;
use crate::venues::common::align_price_directional;
use crate::venues::ExchangeAdapter;

/// Default market-order slippage tolerance (1% = 0.01 * 1e18).
const DEFAULT_MARKET_SLIPPAGE: f64 = 0.01;
const RECEIPT_POLL_TIMEOUT: Duration = Duration::from_secs(6);
const RECEIPT_POLL_INTERVAL: Duration = Duration::from_millis(150);

/// Map PopDEX JSON-RPC / Core engine error codes to structured `VenueError`.
pub fn map_popdex_rpc_error(code: i64, message: &str) -> VenueError {
    let lower = message.to_ascii_lowercase();
    let safe_msg = crate::venues::common::sanitize_http_error_body(message, 200);
    if matches!(
        code,
        418 | 429 | -32001 | -32002 | 50009 | 50011 | 10800 | 10801 | 10802
    ) || lower.contains("rate limit")
        || lower.contains("too many requests")
        || lower.contains("quota exhausted")
    {
        return VenueError::RateLimited {
            code: Some(code),
            msg: format!("PopDEX 限流（{code}）：{safe_msg}"),
        };
    }
    if code == 13100 || lower.contains("order not found") {
        return VenueError::rejected(UNKNOWN_OID);
    }
    if matches!(code, 11305 | 12300 | 12301 | 13211)
        || lower.contains("insufficient margin")
        || lower.contains("insufficient balance")
    {
        return VenueError::rejected(format!("PopDEX 保证金/余额不足（{code}）：{safe_msg}"));
    }
    VenueError::rejected(format!("PopDEX RPC 错误（{code}）：{safe_msg}"))
}

/// Extract the PopDEX precompile (`0x...1000` / `0x...1009`) numeric revert code from the trailing
/// 32-byte word of `receipt.logs[*].data` when a transaction reverts (`status == "0x0"`).
pub(crate) fn extract_popdex_revert_code(receipt: &serde_json::Value) -> Option<u64> {
    let logs = receipt.get("logs")?.as_array()?;
    let order_precompile_hex = format!("0x{}", hex::encode(ORDER_PRECOMPILE));
    let user_config_precompile_hex = format!("0x{}", hex::encode(USER_CONFIG_PRECOMPILE));
    for log in logs {
        let Some(addr) = log.get("address").and_then(|v| v.as_str()) else {
            continue;
        };
        if !addr.eq_ignore_ascii_case(&order_precompile_hex)
            && !addr.eq_ignore_ascii_case(&user_config_precompile_hex)
        {
            continue;
        }
        let data = log.get("data").and_then(|v| v.as_str()).unwrap_or("");
        let hex = data
            .strip_prefix("0x")
            .or_else(|| data.strip_prefix("0X"))
            .unwrap_or(data);
        if !hex.is_ascii() || hex.len() < 64 * 8 || hex.len() % 64 != 0 {
            continue;
        }
        let tail = &hex[hex.len() - 64..];
        if let Ok(code) = u128::from_str_radix(tail, 16) {
            if code > 0 && code <= 999_999 {
                return Some(code as u64);
            }
        }
    }
    None
}

fn resolve_position_side(is_hedge: bool, is_buy: bool, reduce_only: bool) -> u8 {
    if !is_hedge {
        return POSITION_SIDE_NONE;
    }
    match (is_buy, reduce_only) {
        (true, false) | (false, true) => POSITION_SIDE_LONG,
        (false, false) | (true, true) => POSITION_SIDE_SHORT,
    }
}

/// Strict whitelist of supported PopDEX `order_type` values.
fn validate_popdex_order_type(order_type: &str) -> Result<String, String> {
    let ot = order_type.trim().to_ascii_lowercase();
    match ot.as_str() {
        "limit" | "post_only" | "ioc" | "market" | "trigger" => Ok(ot),
        other => Err(format!("PopDEX 不支持的订单类型：{other}")),
    }
}

fn resolve_tif_strict(order_type_lower: &str) -> Result<u8, String> {
    match order_type_lower {
        "limit" => Ok(TIF_GTC),
        "post_only" => Ok(TIF_POST_ONLY),
        "ioc" | "market" => Ok(TIF_IOC),
        other => Err(format!("PopDEX 不支持的非触发订单类型：{other}")),
    }
}

fn validate_popdex_trigger_inputs(
    trigger_px: Option<f64>,
    order_type_lower: &str,
) -> Result<Option<f64>, String> {
    let Some(p) = trigger_px else {
        return Ok(None);
    };
    if !p.is_finite() || p <= 0.0 {
        return Err(format!("触发价必须为大于 0 的有限数：{p}"));
    }
    if matches!(order_type_lower, "post_only" | "ioc" | "fok") {
        return Err(format!(
            "PopDEX 触发单不支持订单类型：{order_type_lower}"
        ));
    }
    Ok(Some(p))
}

fn align_popdex_qty(raw_qty: f64, step_size: f64) -> Result<f64, String> {
    if !raw_qty.is_finite() || raw_qty <= 0.0 {
        return Err(format!("非法下单数量：{raw_qty}"));
    }
    let aligned = align_down(to_decimal(raw_qty), to_decimal(step_size));
    let qty = aligned
        .to_f64()
        .ok_or_else(|| format!("无法转换对齐后数量：{aligned}"))?;
    if !qty.is_finite() || qty <= 0.0 {
        return Err(format!("数量按步长 {step_size} 对齐后为 0（原始 {raw_qty}）"));
    }
    Ok(qty)
}

fn align_popdex_trigger_price(
    raw_px: f64,
    tick_size: f64,
    is_buy: bool,
    tpsl: Option<&str>,
) -> Result<f64, String> {
    if !raw_px.is_finite() || raw_px <= 0.0 {
        return Err(format!("非法触发价格：{raw_px}"));
    }
    let tick = crate::core::precision::to_decimal(tick_size);
    let aligned = if tick.is_sign_positive() && !tick.is_zero() {
        crate::core::precision::align_trigger_price(
            crate::core::precision::to_decimal(raw_px),
            tick,
            is_buy,
            tpsl.unwrap_or("sl"),
        )
    } else {
        crate::core::precision::to_decimal(raw_px)
    };
    let px = aligned
        .to_f64()
        .ok_or_else(|| format!("无法转换对齐后触发价格：{aligned}"))?;
    if !px.is_finite() || px <= 0.0 {
        return Err(format!(
            "触发价格按最小变动 {tick_size} 对齐后无效（原始 {raw_px}）"
        ));
    }
    Ok(px)
}

fn align_popdex_price(
    raw_px: f64,
    tick_size: f64,
    is_buy: bool,
    is_taker: bool,
) -> Result<f64, String> {
    if !raw_px.is_finite() || raw_px <= 0.0 {
        return Err(format!("非法价格：{raw_px}"));
    }
    let aligned = align_price_directional(raw_px, tick_size, is_buy, is_taker);
    let px = aligned
        .to_f64()
        .ok_or_else(|| format!("无法转换对齐后价格：{aligned}"))?;
    if !px.is_finite() || px <= 0.0 {
        return Err(format!(
            "价格按最小变动 {tick_size} 对齐后无效（原始 {raw_px}）"
        ));
    }
    Ok(px)
}

fn validate_popdex_order_constraints(
    aligned_qty: f64,
    ref_px: f64,
    reduce_only: bool,
    spec: &PopdexMarketSpec,
) -> Result<(), String> {
    if !aligned_qty.is_finite() || aligned_qty <= 0.0 {
        return Err("对齐后下单数量必须大于 0".to_string());
    }
    if !reduce_only {
        if spec.min_qty > 0.0 && aligned_qty < spec.min_qty {
            return Err(format!(
                "下单数量 {aligned_qty} 小于最小数量 {}",
                spec.min_qty
            ));
        }
        if spec.min_notional > 0.0 && aligned_qty * ref_px < spec.min_notional {
            return Err(format!(
                "下单名义价值 {:.6} 小于最小名义价值 {}",
                aligned_qty * ref_px,
                spec.min_notional
            ));
        }
    }
    Ok(())
}

fn sanitize_and_validate_cloid(
    user_cloid: Option<&str>,
    fallback_cloid: &str,
) -> Result<String, String> {
    let trimmed = user_cloid.map(str::trim).filter(|s| !s.is_empty());
    let raw = trimmed.unwrap_or(fallback_cloid);
    let clean = sanitize_client_order_id(raw);
    if trimmed.is_some() && clean.is_empty() {
        return Err("client_order_id 清洗后为空，请仅使用 ASCII 字母、数字或连字符".to_string());
    }
    Ok(clean)
}

fn validate_popdex_leverage(leverage: u32) -> Result<u8, String> {
    if leverage == 0 {
        return Err("杠杆倍数必须大于 0".to_string());
    }
    Ok(u8::try_from(leverage.min(200)).unwrap_or(200))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RpcCallKind {
    Write,
    PostSendReceipt,
    Read,
}

impl PopdexAdapter {
    async fn send_rpc_single(
        &self,
        method: &str,
        params: Value,
        kind: RpcCallKind,
    ) -> VenueResult<Value> {
        let is_write = kind == RpcCallKind::Write;
        let is_post_send = kind == RpcCallKind::PostSendReceipt;
        if kind == RpcCallKind::Read {
            self.check_cool()?;
        }
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });
        let (status, text) = if is_write {
            let resp = crate::net::send_write(self.http().post(POPDEX_RPC_URL).json(&body))
                .await
                .map_err(|e| VenueError::UnknownOutcome(format!("PopDEX RPC 网络异常：{e}")))?;
            let status = resp.status();
            self.cool_down.note_http_status(status, true);
            let text = resp
                .text()
                .await
                .map_err(|e| VenueError::UnknownOutcome(format!("读取 PopDEX RPC 响应失败：{e}")))?;
            (status, text)
        } else {
            crate::net::send_read_text(|| self.http().post(POPDEX_RPC_URL).json(&body))
                .await
                .map_err(|e| {
                    let msg = format!("PopDEX RPC 网络异常：{e}");
                    if is_post_send {
                        VenueError::UnknownOutcome(msg)
                    } else {
                        VenueError::transport(msg)
                    }
                })?
        };
        if !is_write {
            self.cool_down.note_read_http_status(status);
        }
        if matches!(status.as_u16(), 418 | 429) {
            let msg = format!(
                "PopDEX RPC {}：{}",
                status.as_u16(),
                crate::venues::common::sanitize_http_error_body(&text, 200)
            );
            if is_post_send {
                return Err(VenueError::UnknownOutcome(msg));
            }
            return Err(VenueError::RateLimited {
                code: Some(status.as_u16() as i64),
                msg,
            });
        }
        if !status.is_success() {
            let msg = format!(
                "PopDEX RPC HTTP {}: {}",
                status.as_u16(),
                crate::venues::common::sanitize_http_error_body(&text, 200)
            );
            return Err(if is_write || is_post_send {
                VenueError::UnknownOutcome(msg)
            } else {
                VenueError::transport(msg)
            });
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            let msg = format!("PopDEX RPC JSON 解析失败：{e}");
            if is_write || is_post_send {
                VenueError::UnknownOutcome(msg)
            } else {
                VenueError::transport(msg)
            }
        })?;
        if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
            let code = err["code"].as_i64().unwrap_or(-32000);
            let msg = err["message"].as_str().unwrap_or("unknown rpc error");
            let mapped = map_popdex_rpc_error(code, msg);
            if let VenueError::RateLimited { code: rl_code, .. } = &mapped {
                let status = if *rl_code == Some(418) {
                    reqwest::StatusCode::IM_A_TEAPOT
                } else {
                    reqwest::StatusCode::TOO_MANY_REQUESTS
                };
                if is_write {
                    self.cool_down.note_http_status(status, true);
                } else {
                    self.cool_down.note_read_http_status(status);
                }
            }
            if is_post_send {
                return Err(VenueError::UnknownOutcome(mapped.to_string()));
            }
            return Err(mapped);
        }
        Ok(v["result"].clone())
    }

    async fn sign_and_broadcast(
        &self,
        to: [u8; 20],
        calldata: &[u8],
        risk_reducing: bool,
    ) -> VenueResult<String> {
        if risk_reducing {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        let _guard = self.write_lock.lock().await;
        let nonce = self.next_tx_nonce();
        let (raw_tx, _local_hash) = self
            .signer
            .sign_legacy_tx(nonce, to, calldata, DEFAULT_GAS_LIMIT, POPDEX_CHAIN_ID)
            .map_err(VenueError::rejected)?;
        let res = self
            .send_rpc_single(
                "eth_sendRawTransaction",
                serde_json::json!([raw_tx]),
                RpcCallKind::Write,
            )
            .await?;
        let tx_hash = res
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| VenueError::UnknownOutcome("PopDEX RPC 未返回 txHash".to_string()))?;
        Ok(tx_hash.to_string())
    }

    /// Poll a single on-chain receipt. Returns `ReceiptPollStep::Confirmed` on
    /// confirmed `0x1`, `Err(...)` on on-chain revert `0x0`, `RateLimited` on
    /// HTTP 418/429 (so callers back off instead of hammering ~40x/6s), and
    /// `Pending` while unmined or on transient RPC errors.
    async fn poll_receipt_once(&self, tx_hash: &str) -> VenueResult<ReceiptPollStep> {
        let res = self
            .send_rpc_single(
                "eth_getTransactionReceipt",
                serde_json::json!([tx_hash]),
                RpcCallKind::PostSendReceipt,
            )
            .await;
        classify_receipt_poll_result(tx_hash, res)
    }

    /// Wait briefly for on-chain receipt (`status == "0x1"`), waking early when
    /// private WS pushes an authoritative order status for `cloid`.
    async fn wait_receipt_or_ws(&self, tx_hash: &str, cloid: &str) -> VenueResult<bool> {
        if !self.ws_healthy() {
            return self.wait_receipt(tx_hash).await;
        }
        let notifier = self.orders.notifier_for(cloid);
        let ws_fut = async {
            loop {
                let notified = notifier.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if let Some(o) = self.orders.get_for_account(&self.account_id, cloid) {
                    if o.status.is_terminal()
                        || (!o.order_id.is_empty() && o.status == OrderStatus::Open)
                    {
                        return;
                    }
                }
                notified.await;
            }
        };
        tokio::select! {
            _ = ws_fut => Ok(true),
            res = self.wait_receipt(tx_hash) => res,
        }
    }

    /// Wait briefly for on-chain receipt (`status == "0x1"`).
    /// W3-2: Race on-chain cancel receipt against private WS terminal confirmation (0ms fast return).
    async fn wait_cancel_receipt_or_ws(&self, tx_hash: &str, target_cloid: Option<&str>) -> VenueResult<bool> {
        let Some(cloid) = target_cloid.filter(|c| !c.is_empty()) else {
            return self.wait_receipt(tx_hash).await;
        };
        if !self.ws_healthy() {
            return self.wait_receipt(tx_hash).await;
        }
        let notifier = self.orders.notifier_for(cloid);
        let ws_fut = async {
            loop {
                let notified = notifier.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.orders.get_for_account(&self.account_id, cloid).is_some_and(|o| o.status.is_terminal()) {
                    return;
                }
                notified.await;
            }
        };
        tokio::select! {
            _ = ws_fut => Ok(true),
            res = self.wait_receipt(tx_hash) => res,
        }
    }

    async fn wait_receipt(&self, tx_hash: &str) -> VenueResult<bool> {
        let deadline = Instant::now() + RECEIPT_POLL_TIMEOUT;
        let mut consecutive_rate_limits: u32 = 0;
        while Instant::now() < deadline {
            let wait_dur = match self.poll_receipt_once(tx_hash).await? {
                ReceiptPollStep::Confirmed => return Ok(true),
                ReceiptPollStep::Pending => {
                    consecutive_rate_limits = 0;
                    RECEIPT_POLL_INTERVAL
                }
                ReceiptPollStep::RateLimited => {
                    consecutive_rate_limits = consecutive_rate_limits.saturating_add(1);
                    if consecutive_rate_limits >= RECEIPT_RATE_LIMIT_MAX_ATTEMPTS {
                        return Ok(false);
                    }
                    receipt_rate_limit_backoff(consecutive_rate_limits)
                }
            };
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            tokio::time::sleep(wait_dur.min(rem)).await;
        }
        Ok(false)
    }
}

const RECEIPT_RATE_LIMIT_MAX_ATTEMPTS: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReceiptPollStep {
    Confirmed,
    Pending,
    RateLimited,
}

fn receipt_rate_limit_backoff(attempt: u32) -> Duration {
    match attempt {
        0 | 1 => Duration::from_millis(500),
        2 => Duration::from_secs(1),
        _ => Duration::from_secs(2),
    }
}

pub fn is_receipt_rate_limit_error(err: &VenueError) -> bool {
    match err {
        VenueError::RateLimited { .. } => true,
        VenueError::UnknownOutcome(msg) => {
            let lower = msg.to_ascii_lowercase();
            msg.contains("PopDEX RPC 418")
                || msg.contains("PopDEX RPC 429")
                || msg.contains("限流")
                || lower.contains("rate limit")
                || lower.contains("quota exhausted")
        }
        _ => false,
    }
}

fn classify_receipt_poll_result(
    tx_hash: &str,
    res: VenueResult<Value>,
) -> VenueResult<ReceiptPollStep> {
    match res {
        Ok(val) => {
            if val.is_object() {
                let status = val["status"].as_str().unwrap_or("");
                if status.eq_ignore_ascii_case("0x1") {
                    return Ok(ReceiptPollStep::Confirmed);
                }
                if status.eq_ignore_ascii_case("0x0") {
                    if let Some(code) = extract_popdex_revert_code(&val) {
                        let code_i64 = code as i64;
                        if matches!(
                            code_i64,
                            50009 | 50011 | 10800 | 10801 | 10802 | 13100 | 11305
                                | 12300 | 12301 | 13211
                        ) {
                            return Err(map_popdex_rpc_error(
                                code_i64,
                                &format!("链上交易回滚（tx={tx_hash}）"),
                            ));
                        }
                        return Err(VenueError::rejected(format!(
                            "PopDEX 链上交易回滚（code={code}，tx={tx_hash}）"
                        )));
                    }
                    return Err(VenueError::rejected(format!(
                        "PopDEX 链上交易回滚（tx={tx_hash}）"
                    )));
                }
            }
            Ok(ReceiptPollStep::Pending)
        }
        Err(e) => {
            if is_receipt_rate_limit_error(&e) {
                tracing::warn!("[PopDEX] receipt poll rate-limited for {tx_hash}: {e}");
                return Ok(ReceiptPollStep::RateLimited);
            }
            tracing::debug!("[PopDEX] receipt poll transient error for {tx_hash}: {e}");
            Ok(ReceiptPollStep::Pending)
        }
    }
}

fn resolve_market_slippage(trigger_slippage_bps: Option<i64>) -> f64 {
    trigger_slippage_bps
        .filter(|&bps| bps > 0)
        .map(|bps| bps.clamp(1, 9_999) as f64 / 10_000.0)
        .unwrap_or(DEFAULT_MARKET_SLIPPAGE)
}

fn resolve_cancel_target_with_known(
    orders: &crate::store::orders::OrderStore,
    account_id: &str,
    order_id: &str,
) -> (u128, [u8; 32], bool, bool) {
    let trimmed = order_id.trim();
    let clean = sanitize_client_order_id(trimmed);
    let matched = orders
        .get_by_account_oid(account_id, trimmed)
        .or_else(|| orders.get(trimmed).filter(|o| o.account_id == account_id))
        .or_else(|| orders.get(&clean).filter(|o| o.account_id == account_id));

    if let Some(o) = matched {
        let is_trigger = o.trigger_px.is_some() || o.order_type == "trigger";
        if let Ok(n) = o.order_id.trim().parse::<u128>() {
            return (n, [0u8; 32], is_trigger, true);
        }
        let cloid = if !clean.is_empty() {
            clean
        } else {
            sanitize_client_order_id(&o.client_order_id)
        };
        return (0u128, encode_client_order_id(&cloid), is_trigger, true);
    }

    if let Ok(n) = trimmed.parse::<u128>() {
        (n, [0u8; 32], false, false)
    } else {
        (0u128, encode_client_order_id(&clean), false, false)
    }
}

#[cfg(test)]
fn resolve_cancel_target(
    orders: &crate::store::orders::OrderStore,
    account_id: &str,
    order_id: &str,
) -> (u128, [u8; 32], bool) {
    let (oid, cloid, is_trigger, _) = resolve_cancel_target_with_known(orders, account_id, order_id);
    (oid, cloid, is_trigger)
}

fn is_popdex_unknown_order_err(err: &VenueError) -> bool {
    match err {
        VenueError::Rejected { msg, .. } => {
            let lower = msg.to_ascii_lowercase();
            msg.contains(UNKNOWN_OID)
                || lower.contains("order not found")
                || lower.contains("unknown_oid")
                || lower.contains("code=13100")
        }
        _ => false,
    }
}

fn should_retry_cancel_as_trigger(
    found_in_store: bool,
    attempted_is_trigger: bool,
    err: &VenueError,
) -> bool {
    !found_in_store && !attempted_is_trigger && is_popdex_unknown_order_err(err)
}

#[async_trait]
impl ExchangeAdapter for PopdexAdapter {
    fn id(&self) -> &str {
        "popdex"
    }

    fn name(&self) -> &str {
        "PopDEX"
    }

    async fn connect(&self) -> VenueResult<()> {
        self.refresh_markets()
            .await
            .map_err(|e| VenueError::transport(format!("PopDEX 市场列表加载失败：{e}")))?;
        let _ = self.ensure_account_settings().await;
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
        self.get_open_orders_rest().await
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        if req.reduce_only {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        self.ensure_account_settings_with_priority(req.reduce_only).await?;
        let spec = self
            .resolve_market(&req.symbol)
            .await
            .map_err(VenueError::rejected)?;

        let is_buy = match req.side.to_ascii_lowercase().as_str() {
            "buy" | "long" | "bid" => true,
            "sell" | "short" | "ask" => false,
            other => return Err(VenueError::rejected(format!("不支持的下单方向：{other}"))),
        };
        let order_type_lower =
            validate_popdex_order_type(&req.order_type).map_err(VenueError::rejected)?;
        let side_byte = if is_buy { SIDE_BUY } else { SIDE_SELL };
        let is_hedge = self.is_hedge_mode.load(Ordering::Relaxed);
        let pos_side = resolve_position_side(is_hedge, is_buy, req.reduce_only);

        let fallback_cloid = generate_popdex_cloid();
        let clean_cloid =
            sanitize_and_validate_cloid(req.client_order_id.as_deref(), &fallback_cloid)
                .map_err(VenueError::rejected)?;
        let cloid_bytes = encode_client_order_id(&clean_cloid);

        let aligned_qty =
            align_popdex_qty(req.quantity, spec.step_size).map_err(VenueError::rejected)?;
        let qty_u256 = f64_to_u256_18(aligned_qty).map_err(VenueError::rejected)?;

        let mut aligned_trigger_px_opt: Option<f64> = None;
        let (calldata, aligned_px_opt) = if let Some(raw_trigger_px) =
            validate_popdex_trigger_inputs(req.trigger_px, &order_type_lower)
                .map_err(VenueError::rejected)?
        {
            let is_market_exec = req.trigger_is_market.or(req.is_market).unwrap_or(true);
            let aligned_trigger_px = align_popdex_trigger_price(
                raw_trigger_px,
                spec.tick_size,
                is_buy,
                req.tpsl.as_deref(),
            )
            .map_err(VenueError::rejected)?;
            aligned_trigger_px_opt = Some(aligned_trigger_px);
            let (exec_px, ref_px) = if is_market_exec {
                (0.0, aligned_trigger_px)
            } else {
                let raw_exec_px = req.price.unwrap_or(raw_trigger_px);
                if !raw_exec_px.is_finite() || raw_exec_px <= 0.0 {
                    return Err(VenueError::rejected(
                        "限价触发单执行价格必须为大于 0 的有限数".to_string(),
                    ));
                }
                let aligned_exec =
                    align_popdex_price(raw_exec_px, spec.tick_size, is_buy, false)
                        .map_err(VenueError::rejected)?;
                (aligned_exec, aligned_exec)
            };
            validate_popdex_order_constraints(aligned_qty, ref_px, req.reduce_only, &spec)
                .map_err(VenueError::rejected)?;
            let trig_u256 = f64_to_u256_18(aligned_trigger_px).map_err(VenueError::rejected)?;
            let exec_u256 = f64_to_u256_18(exec_px).map_err(VenueError::rejected)?;
            let params = encode_order_params(OrderParamsInput {
                order_type: ORDER_TYPE_PLAN,
                side: side_byte,
                time_in_force: 0,
                reduce_only: req.reduce_only,
                position_side: pos_side,
                margin_mode: MARGIN_MODE_NONE,
                plan_trigger_price_type: TRIGGER_PRICE_MARK,
                plan_execute_order_type: if is_market_exec {
                    EXEC_ORDER_MARKET
                } else {
                    EXEC_ORDER_LIMIT
                },
            });
            (
                encode_place_trigger_order_calldata(
                    self.wallet_bytes,
                    cloid_bytes,
                    spec.symbol_id,
                    params,
                    qty_u256,
                    trig_u256,
                    exec_u256,
                ),
                if is_market_exec {
                    None
                } else {
                    Some(exec_px)
                },
            )
        } else {
            if order_type_lower == "trigger" {
                return Err(VenueError::rejected(
                    "PopDEX 触发单缺少合法 trigger_px".to_string(),
                ));
            }
            let is_market = order_type_lower == "market";
            let is_taker = matches!(order_type_lower.as_str(), "market" | "ioc");
            let order_type_byte = if is_market {
                ORDER_TYPE_MARKET
            } else {
                ORDER_TYPE_LIMIT
            };
            let tif_byte = resolve_tif_strict(&order_type_lower).map_err(VenueError::rejected)?;
            let raw_px = if is_market {
                req.price
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .ok_or_else(|| VenueError::rejected("市价单缺少合法参考价格"))?
            } else {
                req.price
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .ok_or_else(|| VenueError::rejected("限价单缺少合法价格"))?
            };
            let px_val = align_popdex_price(raw_px, spec.tick_size, is_buy, is_taker)
                .map_err(VenueError::rejected)?;
            validate_popdex_order_constraints(aligned_qty, px_val, req.reduce_only, &spec)
                .map_err(VenueError::rejected)?;
            let slippage_val = if is_market {
                resolve_market_slippage(req.trigger_slippage_bps)
            } else {
                0.0
            };
            let px_u256 = f64_to_u256_18(px_val).map_err(VenueError::rejected)?;
            let slip_u256 = f64_to_u256_18(slippage_val).map_err(VenueError::rejected)?;
            let params = encode_order_params(OrderParamsInput {
                order_type: order_type_byte,
                side: side_byte,
                time_in_force: tif_byte,
                reduce_only: req.reduce_only,
                position_side: pos_side,
                margin_mode: MARGIN_MODE_NONE,
                plan_trigger_price_type: 0,
                plan_execute_order_type: 0,
            });
            (
                encode_place_order_calldata(
                    self.wallet_bytes,
                    cloid_bytes,
                    spec.symbol_id,
                    params,
                    px_u256,
                    qty_u256,
                    slip_u256,
                ),
                Some(px_val),
            )
        };

        let tx_hash = self
            .sign_and_broadcast(ORDER_PRECOMPILE, &calldata, req.reduce_only)
            .await?;
        self.invalidate_plan_orders_cache();
        let mined = match self.wait_receipt_or_ws(&tx_hash, &clean_cloid).await {
            Ok(v) => v,
            Err(err @ VenueError::Rejected { .. }) => {
                // Invalidate cached position mode so the next order re-checks hedge/oneway.
                self.invalidate_account_settings();
                return Err(err);
            }
            Err(err) => return Err(err),
        };
        if !mined {
            return Err(VenueError::UnknownOutcome(format!(
                "PopDEX 链上回执超时（tx={tx_hash}）"
            )));
        }

        // W3-2: If private WS already delivered a terminal state or an Open order with
        // exchange `order_id`, return in 0ms without an extra REST query.
        if let Some(info) = self.orders.get_for_account(&self.account_id, &clean_cloid) {
            if info.status.is_terminal()
                || (matches!(info.status, OrderStatus::Open | OrderStatus::PartiallyFilled)
                    && !info.order_id.is_empty())
            {
                return Ok(Order {
                    order_id: info.order_id,
                    client_order_id: clean_cloid,
                    account_id: self.account_id.clone(),
                    exchange_id: "popdex".to_string(),
                    symbol: spec.symbol,
                    side: req.side,
                    order_type: order_type_lower,
                    price: info.price.or(aligned_px_opt).or(req.price),
                    quantity: aligned_qty,
                    filled_quantity: info.filled_quantity,
                    average_fill_price: info.average_fill_price,
                    status: info.status,
                    reduce_only: req.reduce_only,
                    ts: info.updated_at,
                    trigger_px: aligned_trigger_px_opt.or(req.trigger_px),
                    tpsl: req.tpsl,
                    is_position_tpsl: false,
                });
            }
        }

        match self.query_order_by_cloid_rest(&clean_cloid).await {
            Ok(info) => Ok(Order {
                order_id: info.order_id,
                client_order_id: clean_cloid,
                account_id: self.account_id.clone(),
                exchange_id: "popdex".to_string(),
                symbol: spec.symbol,
                side: req.side,
                order_type: order_type_lower,
                price: info.price.or(aligned_px_opt).or(req.price),
                quantity: aligned_qty,
                filled_quantity: info.filled_quantity,
                average_fill_price: info.average_fill_price,
                status: info.status,
                reduce_only: req.reduce_only,
                ts: info.updated_at,
                trigger_px: aligned_trigger_px_opt.or(req.trigger_px),
                tpsl: req.tpsl,
                is_position_tpsl: false,
            }),
            Err(e) => {
                tracing::warn!(
                    account_id = %self.account_id,
                    cloid = %clean_cloid,
                    tx = %tx_hash,
                    "PopDEX post-mine REST order query failed: {e}"
                );
                self.wake_sync();
                Ok(Order {
                    order_id: String::new(),
                    client_order_id: clean_cloid,
                    account_id: self.account_id.clone(),
                    exchange_id: "popdex".to_string(),
                    symbol: spec.symbol,
                    side: req.side,
                    order_type: order_type_lower,
                    price: aligned_px_opt.or(req.price),
                    quantity: aligned_qty,
                    filled_quantity: 0.0,
                    average_fill_price: None,
                    status: OrderStatus::Unresolved,
                    reduce_only: req.reduce_only,
                    ts: now_ms(),
                    trigger_px: aligned_trigger_px_opt.or(req.trigger_px),
                    tpsl: req.tpsl,
                    is_position_tpsl: false,
                })
            }
        }
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        _symbol: &str,
    ) -> VenueResult<()> {
        self.check_cool_risk_reducing()?;
        let (oid_u128, cloid_bytes, is_trigger, found_in_store) =
            resolve_cancel_target_with_known(&self.orders, &self.account_id, order_id);
        let trimmed_id = order_id.trim();
        let cloid_key = sanitize_client_order_id(trimmed_id);
        let target_cloid = self
            .orders
            .get_by_account_oid(&self.account_id, trimmed_id)
            .or_else(|| self.orders.get_for_account(&self.account_id, trimmed_id))
            .or_else(|| {
                if !cloid_key.is_empty() && cloid_key != trimmed_id {
                    self.orders.get_for_account(&self.account_id, &cloid_key)
                } else {
                    None
                }
            })
            .map(|o| o.client_order_id);

        let calldata = if is_trigger {
            encode_cancel_trigger_order_calldata(self.wallet_bytes, oid_u128, cloid_bytes)
        } else {
            encode_cancel_order_calldata(self.wallet_bytes, oid_u128, cloid_bytes)
        };

        let first_res = async {
            let tx_hash = self
                .sign_and_broadcast(ORDER_PRECOMPILE, &calldata, true)
                .await?;
            self.invalidate_plan_orders_cache();
            let confirmed = self
                .wait_cancel_receipt_or_ws(&tx_hash, target_cloid.as_deref())
                .await?;
            if !confirmed {
                return Err(VenueError::UnknownOutcome(format!(
                    "PopDEX 链上回执超时（tx={tx_hash}）"
                )));
            }
            Ok(())
        }
        .await;

        match first_res {
            Ok(()) => Ok(()),
            Err(ref err) if should_retry_cancel_as_trigger(found_in_store, is_trigger, err) => {
                let trigger_calldata =
                    encode_cancel_trigger_order_calldata(self.wallet_bytes, oid_u128, cloid_bytes);
                let tx_hash = self
                    .sign_and_broadcast(ORDER_PRECOMPILE, &trigger_calldata, true)
                    .await?;
                self.invalidate_plan_orders_cache();
                let confirmed = self.wait_cancel_receipt_or_ws(&tx_hash, target_cloid.as_deref()).await?;
                if !confirmed {
                    return Err(VenueError::UnknownOutcome(format!(
                        "PopDEX 链上回执超时（tx={tx_hash}）"
                    )));
                }
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        self.query_order_by_cloid_rest(cloid).await
    }

    async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_oid_rest(oid).await
    }

    async fn query_fills(&self, _account_id: &str, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.fetch_fills_for_cloid(cloid).await
    }

    async fn query_funding_payments(
        &self,
        _account_id: &str,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<FundingPayment>> {
        self.get_funding_payments_rest(symbol, since_ms).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.check_cool()?;
        let lev_u8 = validate_popdex_leverage(leverage).map_err(VenueError::rejected)?;
        let spec = self
            .resolve_market(symbol)
            .await
            .map_err(VenueError::rejected)?;
        let calldata = encode_update_leverage_calldata(self.wallet_bytes, lev_u8, spec.symbol_id);
        let tx_hash = self
            .sign_and_broadcast(USER_CONFIG_PRECOMPILE, &calldata, false)
            .await?;
        let confirmed = self.wait_receipt(&tx_hash).await?;
        if !confirmed {
            return Err(VenueError::UnknownOutcome(format!(
                "PopDEX 链上回执超时（tx={tx_hash}）"
            )));
        }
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

    fn ws_pushes_position_snapshots(&self) -> bool {
        false
    }

    fn wake_sync(&self) {
        self.wake.notify_one();
    }

    fn trigger_ws_reconnect(&self) {
        self.base.trigger_ws_reconnect();
    }

    async fn fetch_positions_rest(&self) -> Result<Option<Vec<LivePosition>>, String> {
        let snap = self.fetch_account_state().await?;
        Ok(Some(snap.positions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::orders::OrderStore;
    use crate::venues::common::CoolDown;
    use crate::venues::popdex::rest::parse_open_orders_responses;

    #[test]
    fn map_popdex_rpc_error_classifies_rate_limit_margin_and_unknown_oid() {
        assert!(matches!(
            map_popdex_rpc_error(-32001, "quota exhausted"),
            VenueError::RateLimited { .. }
        ));
        assert!(matches!(
            map_popdex_rpc_error(10801, "order rate limit"),
            VenueError::RateLimited { .. }
        ));
        match map_popdex_rpc_error(13100, "order not found") {
            VenueError::Rejected { msg, .. } => assert_eq!(msg, UNKNOWN_OID),
            other => panic!("unexpected: {other:?}"),
        }
        assert!(matches!(
            map_popdex_rpc_error(12301, "insufficient margin"),
            VenueError::Rejected { .. }
        ));
    }

    #[test]
    fn resolve_position_side_handles_oneway_and_hedge() {
        assert_eq!(
            resolve_position_side(false, true, false),
            POSITION_SIDE_NONE
        );
        assert_eq!(
            resolve_position_side(false, false, true),
            POSITION_SIDE_NONE
        );
        assert_eq!(resolve_position_side(true, true, false), POSITION_SIDE_LONG);
        assert_eq!(resolve_position_side(true, false, true), POSITION_SIDE_LONG);
        assert_eq!(
            resolve_position_side(true, false, false),
            POSITION_SIDE_SHORT
        );
        assert_eq!(resolve_position_side(true, true, true), POSITION_SIDE_SHORT);
    }

    #[test]
    fn cancel_target_resolves_all_digit_cloid_without_misreading_as_oid() {
        let store = OrderStore::new();
        // Order has all-digit client_order_id and no exchange order_id yet.
        store.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: "123456789".to_string(),
            exchange_id: "popdex".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "ETHUSDT".to_string(),
            side: "buy".to_string(),
            order_type: "trigger".to_string(),
            status: OrderStatus::Submitted,
            price: None,
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            trigger_px: Some(2900.0),
            tpsl: Some("sl".to_string()),
            reduce_only: true,
            is_position_tpsl: false,
            error: None,
            origin: "manual".to_string(),
            created_at: 1000,
            updated_at: 1000,
        });
        let (oid, cloid_bytes, is_trigger) = resolve_cancel_target(&store, "acc-1", "123456789");
        assert_eq!(oid, 0u128);
        assert_eq!(cloid_bytes, encode_client_order_id("123456789"));
        assert!(is_trigger);

        // Order has all-digit client_order_id AND a known exchange order_id: prefer exchange oid.
        store.insert(OrderInfo {
            order_id: "998877".to_string(),
            client_order_id: "55555".to_string(),
            exchange_id: "popdex".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTCUSDT".to_string(),
            side: "sell".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Open,
            price: Some(96000.0),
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
        let (oid2, cloid_bytes2, is_trigger2) = resolve_cancel_target(&store, "acc-1", "55555");
        assert_eq!(oid2, 998877u128);
        assert_eq!(cloid_bytes2, [0u8; 32]);
        assert!(!is_trigger2);
    }

    #[test]
    fn open_orders_propagates_plan_orders_transport_and_envelope_errors() {
        let ok_orders = serde_json::json!({ "code": "200", "data": [] });
        let err_plan_envelope = serde_json::json!({ "code": "500", "msg": "internal error" });

        assert!(parse_open_orders_responses(
            Ok(&ok_orders),
            Err("plan timeout"),
            "acc-1",
            "popdex",
        )
        .is_err());

        assert!(parse_open_orders_responses(
            Ok(&ok_orders),
            Ok(&err_plan_envelope),
            "acc-1",
            "popdex",
        )
        .is_err());
    }

    #[test]
    fn cooldown_handles_http_418_as_rate_limited() {
        let cool = CoolDown::new();
        assert!(cool.note_http_status(reqwest::StatusCode::IM_A_TEAPOT, true));
        match cool.check("PopDEX") {
            Err(VenueError::RateLimited {
                code: Some(418), ..
            }) => {}
            other => panic!("expected RateLimited(418), got {other:?}"),
        }
    }

    #[test]
    fn resolve_market_slippage_never_returns_zero() {
        assert_eq!(resolve_market_slippage(None), DEFAULT_MARKET_SLIPPAGE);
        assert_eq!(resolve_market_slippage(Some(0)), DEFAULT_MARKET_SLIPPAGE);
        assert_eq!(resolve_market_slippage(Some(-10)), DEFAULT_MARKET_SLIPPAGE);
        assert!((resolve_market_slippage(Some(50)) - 0.005).abs() < 1e-12);
    }

    #[test]
    fn extract_popdex_revert_code_decodes_precompile_log_tail() {
        let receipt = serde_json::json!({
            "status": "0x0",
            "logs": [{
                "address": "0x0000000000000000000000000000000000001000",
                "data": "0x0000000000000000000000000000000000000000000000000ef2cb0db1c00005307836636234653035653162343032666136336566633435333634623365323100000000000000000000000000000000000000000000003015990878fb7c0000000000000000000000000000000000000000000000000000013fbe85edc8fffc000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000271c"
            }]
        });
        assert_eq!(extract_popdex_revert_code(&receipt), Some(10012));
        assert_eq!(
            extract_popdex_revert_code(&serde_json::json!({"status": "0x0", "logs": []})),
            None
        );
        // Log from an unrelated contract address must be ignored.
        let other_addr_receipt = serde_json::json!({
            "status": "0x0",
            "logs": [{
                "address": "0x000000000000000000000000000000000000dead",
                "data": receipt["logs"][0]["data"],
            }]
        });
        assert_eq!(extract_popdex_revert_code(&other_addr_receipt), None);
        // Log missing address or non-string address must be ignored.
        let missing_addr_receipt = serde_json::json!({
            "status": "0x0",
            "logs": [{
                "data": receipt["logs"][0]["data"],
            }]
        });
        assert_eq!(extract_popdex_revert_code(&missing_addr_receipt), None);
        let non_str_addr_receipt = serde_json::json!({
            "status": "0x0",
            "logs": [{
                "address": 12345,
                "data": receipt["logs"][0]["data"],
            }]
        });
        assert_eq!(extract_popdex_revert_code(&non_str_addr_receipt), None);
        // Log from USER_CONFIG_PRECOMPILE (0x...1009) must be decoded.
        let user_cfg_receipt = serde_json::json!({
            "status": "0x0",
            "logs": [{
                "address": "0x0000000000000000000000000000000000001009",
                "data": receipt["logs"][0]["data"],
            }]
        });
        assert_eq!(extract_popdex_revert_code(&user_cfg_receipt), Some(10012));
    }

    #[test]
    fn popdex_trigger_inputs_reject_invalid_price_and_unsupported_order_type() {
        assert_eq!(validate_popdex_trigger_inputs(None, "post_only").unwrap(), None);
        assert!(validate_popdex_trigger_inputs(Some(0.0), "trigger").is_err());
        assert!(validate_popdex_trigger_inputs(Some(-1.0), "trigger").is_err());
        assert!(validate_popdex_trigger_inputs(Some(f64::NAN), "trigger").is_err());
        assert!(validate_popdex_trigger_inputs(Some(f64::INFINITY), "trigger").is_err());
        assert!(validate_popdex_trigger_inputs(Some(3000.0), "post_only").is_err());
        assert!(validate_popdex_trigger_inputs(Some(3000.0), "ioc").is_err());
        assert!(validate_popdex_trigger_inputs(Some(3000.0), "fok").is_err());
        assert_eq!(
            validate_popdex_trigger_inputs(Some(3000.0), "trigger").unwrap(),
            Some(3000.0)
        );
        assert_eq!(
            validate_popdex_trigger_inputs(Some(3000.0), "limit").unwrap(),
            Some(3000.0)
        );
        assert_eq!(
            validate_popdex_trigger_inputs(Some(3000.0), "market").unwrap(),
            Some(3000.0)
        );
    }

    #[test]
    fn popdex_tick_step_min_qty_and_min_notional_validation() {
        let spec = PopdexMarketSpec {
            symbol_id: 2,
            symbol: "ETHUSDT".to_string(),
            tick_size: 0.1,
            step_size: 0.01,
            min_qty: 0.02,
            min_notional: 50.0,
        };
        assert_eq!(align_popdex_qty(0.029, spec.step_size).unwrap(), 0.02);
        assert!(align_popdex_qty(0.005, spec.step_size).is_err());

        assert_eq!(align_popdex_price(3000.19, spec.tick_size, true, false).unwrap(), 3000.1);
        assert_eq!(align_popdex_price(3000.11, spec.tick_size, false, false).unwrap(), 3000.2);
        assert_eq!(align_popdex_price(3000.11, spec.tick_size, true, true).unwrap(), 3000.2);
        assert_eq!(align_popdex_price(3000.19, spec.tick_size, false, true).unwrap(), 3000.1);

        // Below min_qty rejected when !reduce_only, allowed when reduce_only.
        assert!(validate_popdex_order_constraints(0.01, 6000.0, false, &spec).is_err());
        assert!(validate_popdex_order_constraints(0.01, 6000.0, true, &spec).is_ok());

        // Below min_notional rejected when !reduce_only, allowed when reduce_only.
        assert!(validate_popdex_order_constraints(0.02, 2000.0, false, &spec).is_err());
        assert!(validate_popdex_order_constraints(0.02, 2000.0, true, &spec).is_ok());

        assert!(validate_popdex_order_constraints(0.02, 3000.0, false, &spec).is_ok());
    }

    #[test]
    fn popdex_order_type_whitelist_rejects_unsupported() {
        for ok_ty in ["limit", "LIMIT", "post_only", "ioc", "market", "trigger"] {
            assert!(validate_popdex_order_type(ok_ty).is_ok(), "{ok_ty}");
        }
        for bad_ty in ["fok", "alo", "gtx", "stop_limit", ""] {
            assert!(validate_popdex_order_type(bad_ty).is_err(), "{bad_ty}");
        }
        assert_eq!(resolve_tif_strict("limit").unwrap(), TIF_GTC);
        assert_eq!(resolve_tif_strict("post_only").unwrap(), TIF_POST_ONLY);
        assert_eq!(resolve_tif_strict("ioc").unwrap(), TIF_IOC);
        assert_eq!(resolve_tif_strict("market").unwrap(), TIF_IOC);
        assert!(resolve_tif_strict("trigger").is_err());
    }

    #[test]
    fn popdex_leverage_and_cloid_guards() {
        assert!(validate_popdex_leverage(0).is_err());
        assert_eq!(validate_popdex_leverage(10).unwrap(), 10);
        assert_eq!(validate_popdex_leverage(250).unwrap(), 200);

        // User-supplied cloid that sanitizes to empty must be rejected.
        assert!(sanitize_and_validate_cloid(Some("!!!@@@###"), "deun-1").is_err());
        assert_eq!(
            sanitize_and_validate_cloid(Some("abc_1.2"), "deun-1").unwrap(),
            "abc-1-2"
        );
        // None / whitespace uses fallback.
        assert_eq!(
            sanitize_and_validate_cloid(None, "deun-1").unwrap(),
            "deun-1"
        );
    }

    #[test]
    fn popdex_unknown_order_cancel_retries_as_trigger_only_when_absent_from_store() {
        let store = crate::store::orders::OrderStore::new();

        // Unknown order absent from OrderStore defaults to non-trigger with found_in_store=false.
        let (oid, cloid_bytes, is_trigger, found) =
            resolve_cancel_target_with_known(&store, "acc-1", "987654");
        assert_eq!(oid, 987654u128);
        assert_eq!(cloid_bytes, [0u8; 32]);
        assert!(!is_trigger);
        assert!(!found);

        let unknown_err = VenueError::rejected(UNKNOWN_OID);
        let code_13100_err = VenueError::rejected("PopDEX 链上交易回滚（code=13100）");
        let other_err = VenueError::rejected("PopDEX 保证金不足");

        assert!(should_retry_cancel_as_trigger(found, is_trigger, &unknown_err));
        assert!(should_retry_cancel_as_trigger(found, is_trigger, &code_13100_err));
        assert!(!should_retry_cancel_as_trigger(found, is_trigger, &other_err));
        // Must not retry if order was found in OrderStore or already attempted as trigger.
        assert!(!should_retry_cancel_as_trigger(true, false, &unknown_err));
        assert!(!should_retry_cancel_as_trigger(false, true, &unknown_err));
    }

    #[test]
    fn map_popdex_rpc_error_redacts_query_secrets() {
        let rate_err = map_popdex_rpc_error(
            -32001,
            "rate limit https://rpc.popdex.io/v1?api_key=SECRET123&sig=DEAD",
        )
        .to_string();
        assert!(!rate_err.contains("SECRET123"), "leaked secret: {rate_err}");
        assert!(!rate_err.contains("DEAD"), "leaked secret: {rate_err}");

        let margin_err = map_popdex_rpc_error(
            11305,
            "insufficient margin https://rpc.popdex.io/v1?token=TOK999",
        )
        .to_string();
        assert!(!margin_err.contains("TOK999"), "leaked secret: {margin_err}");

        let generic_err = map_popdex_rpc_error(
            -32000,
            "rpc failure https://rpc.popdex.io/v1?secret=XYZ",
        )
        .to_string();
        assert!(!generic_err.contains("XYZ"), "leaked secret: {generic_err}");
    }

    #[test]
    fn popdex_receipt_poll_classifies_confirmed_revert_pending_and_rate_limit() {
        assert_eq!(
            classify_receipt_poll_result("0xabc", Ok(serde_json::json!({ "status": "0x1" }))).unwrap(),
            ReceiptPollStep::Confirmed
        );
        assert_eq!(
            classify_receipt_poll_result("0xabc", Ok(Value::Null)).unwrap(),
            ReceiptPollStep::Pending
        );
        assert!(
            classify_receipt_poll_result("0xabc", Ok(serde_json::json!({ "status": "0x0" }))).is_err()
        );
        assert_eq!(
            classify_receipt_poll_result(
                "0xabc",
                Err(VenueError::UnknownOutcome("PopDEX RPC 429：too many requests".into()))
            )
            .unwrap(),
            ReceiptPollStep::RateLimited
        );
        assert_eq!(
            classify_receipt_poll_result(
                "0xabc",
                Err(VenueError::UnknownOutcome("PopDEX RPC 418：banned".into()))
            )
            .unwrap(),
            ReceiptPollStep::RateLimited
        );
        assert_eq!(
            classify_receipt_poll_result(
                "0xabc",
                Err(VenueError::UnknownOutcome("PopDEX RPC 网络异常：timeout".into()))
            )
            .unwrap(),
            ReceiptPollStep::Pending
        );
        assert!(receipt_rate_limit_backoff(1) < receipt_rate_limit_backoff(2));
        assert!(receipt_rate_limit_backoff(2) < receipt_rate_limit_backoff(3));
    }
}
