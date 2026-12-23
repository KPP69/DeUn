//! PopDEX `ExchangeAdapter` implementation: on-chain precompile order/cancel/leverage via Web3 RPC.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;

use super::sign::{
    encode_cancel_order_calldata, encode_cancel_trigger_order_calldata, encode_client_order_id,
    encode_order_params, encode_place_order_calldata, encode_place_trigger_order_calldata,
    encode_update_leverage_calldata, f64_to_u256_18, sanitize_client_order_id, OrderParamsInput,
    DEFAULT_GAS_LIMIT, EXEC_ORDER_LIMIT, EXEC_ORDER_MARKET, MARGIN_MODE_NONE, ORDER_PRECOMPILE,
    ORDER_TYPE_LIMIT, ORDER_TYPE_MARKET, ORDER_TYPE_PLAN, POPDEX_CHAIN_ID, POSITION_SIDE_LONG,
    POSITION_SIDE_NONE, POSITION_SIDE_SHORT, SIDE_BUY, SIDE_SELL, TIF_GTC, TIF_IOC, TIF_POST_ONLY,
    TRIGGER_PRICE_MARK, USER_CONFIG_PRECOMPILE,
};
use super::{PopdexAdapter, POPDEX_RPC_URL};
use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};
use crate::core::types::{
    FundingPayment, LivePosition, Order, OrderInfo, OrderRequest, OrderStatus, TradeInfo,
};
use crate::core::util::now_ms;
use crate::venues::common::body_snippet;
use crate::venues::ExchangeAdapter;

/// Default market-order slippage tolerance (1% = 0.01 * 1e18).
const DEFAULT_MARKET_SLIPPAGE: f64 = 0.01;
const RECEIPT_POLL_TIMEOUT: Duration = Duration::from_secs(6);
const RECEIPT_POLL_INTERVAL: Duration = Duration::from_millis(150);

/// Map PopDEX JSON-RPC / Core engine error codes to structured `VenueError`.
pub(crate) fn map_popdex_rpc_error(code: i64, message: &str) -> VenueError {
    let lower = message.to_ascii_lowercase();
    if matches!(
        code,
        -32001 | -32002 | 50009 | 50011 | 10800 | 10801 | 10802
    ) || lower.contains("rate limit")
        || lower.contains("quota exhausted")
    {
        return VenueError::RateLimited {
            code: Some(code),
            msg: format!("PopDEX 限流（{code}）：{message}"),
        };
    }
    if code == 13100 || lower.contains("order not found") {
        return VenueError::rejected(UNKNOWN_OID);
    }
    if matches!(code, 11305 | 12300 | 12301 | 13211)
        || lower.contains("insufficient margin")
        || lower.contains("insufficient balance")
    {
        return VenueError::rejected(format!("PopDEX 保证金/余额不足（{code}）：{message}"));
    }
    VenueError::rejected(format!("PopDEX RPC 错误（{code}）：{message}"))
}

/// Extract the PopDEX precompile (`0x...1000`) numeric revert code from the trailing
/// 32-byte word of `receipt.logs[*].data` when a transaction reverts (`status == "0x0"`).
pub(crate) fn extract_popdex_revert_code(receipt: &serde_json::Value) -> Option<u64> {
    let logs = receipt.get("logs")?.as_array()?;
    for log in logs {
        let data = log.get("data").and_then(|v| v.as_str()).unwrap_or("");
        let hex = data.strip_prefix("0x").or_else(|| data.strip_prefix("0X")).unwrap_or(data);
        if hex.len() < 64 * 8 || hex.len() % 64 != 0 {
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

fn resolve_tif(req: &OrderRequest) -> u8 {
    let ot = req.order_type.to_ascii_lowercase();
    if ot.contains("post") || ot == "alo" || ot == "gtx" || ot == "post_only" {
        return TIF_POST_ONLY;
    }
    if ot == "ioc" || ot == "market" {
        return TIF_IOC;
    }
    TIF_GTC
}

impl PopdexAdapter {
    async fn send_rpc_single(
        &self,
        method: &str,
        params: Value,
        check_cool: bool,
    ) -> VenueResult<Value> {
        if check_cool {
            self.check_cool()?;
        }
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });
        let resp = self
            .http()
            .post(POPDEX_RPC_URL)
            .json(&body)
            .send()
            .await
            .map_err(|e| VenueError::UnknownOutcome(format!("PopDEX RPC 网络异常：{e}")))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| VenueError::UnknownOutcome(format!("读取 PopDEX RPC 响应失败：{e}")))?;
        self.cool_down.note_http_status(status, true);
        if matches!(status.as_u16(), 418 | 429) {
            return Err(VenueError::RateLimited {
                code: Some(status.as_u16() as i64),
                msg: format!(
                    "PopDEX RPC {}：{}",
                    status.as_u16(),
                    body_snippet(&text, 200)
                ),
            });
        }
        if !status.is_success() {
            return Err(VenueError::UnknownOutcome(format!(
                "PopDEX RPC HTTP {}: {}",
                status.as_u16(),
                body_snippet(&text, 200)
            )));
        }
        let v: Value = serde_json::from_str(&text)
            .map_err(|e| VenueError::UnknownOutcome(format!("PopDEX RPC JSON 解析失败：{e}")))?;
        if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
            let code = err["code"].as_i64().unwrap_or(-32000);
            let msg = err["message"].as_str().unwrap_or("unknown rpc error");
            return Err(map_popdex_rpc_error(code, msg));
        }
        Ok(v["result"].clone())
    }

    async fn sign_and_broadcast(&self, to: [u8; 20], calldata: &[u8]) -> VenueResult<String> {
        let _guard = self.write_lock.lock().await;
        let nonce = self.next_tx_nonce();
        let (raw_tx, _local_hash) = self
            .signer
            .sign_legacy_tx(nonce, to, calldata, DEFAULT_GAS_LIMIT, POPDEX_CHAIN_ID)
            .map_err(VenueError::rejected)?;
        let res = self
            .send_rpc_single("eth_sendRawTransaction", serde_json::json!([raw_tx]), true)
            .await?;
        let tx_hash = res
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| VenueError::UnknownOutcome("PopDEX RPC 未返回 txHash".to_string()))?;
        Ok(tx_hash.to_string())
    }

    /// Wait briefly for on-chain receipt (`status == "0x1"`).
    async fn wait_receipt(&self, tx_hash: &str) -> VenueResult<bool> {
        let deadline = Instant::now() + RECEIPT_POLL_TIMEOUT;
        while Instant::now() < deadline {
            if let Ok(res) = self
                .send_rpc_single(
                    "eth_getTransactionReceipt",
                    serde_json::json!([tx_hash]),
                    false,
                )
                .await
            {
                if res.is_object() {
                    let status = res["status"].as_str().unwrap_or("");
                    if status.eq_ignore_ascii_case("0x1") {
                        return Ok(true);
                    }
                    if status.eq_ignore_ascii_case("0x0") {
                        if let Some(code) = extract_popdex_revert_code(&res) {
                            let code_i64 = code as i64;
                            if matches!(
                                code_i64,
                                -32001 | -32002 | 50009 | 50011 | 10800 | 10801 | 10802
                                    | 13100 | 11305 | 12300 | 12301 | 13211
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
            }
            tokio::time::sleep(RECEIPT_POLL_INTERVAL).await;
        }
        Ok(false)
    }
}

fn resolve_market_slippage(trigger_slippage_bps: Option<i64>) -> f64 {
    trigger_slippage_bps
        .filter(|&bps| bps > 0)
        .map(|bps| (bps as f64 / 10_000.0).max(0.0001))
        .unwrap_or(DEFAULT_MARKET_SLIPPAGE)
}

fn resolve_cancel_target(
    orders: &crate::store::orders::OrderStore,
    account_id: &str,
    order_id: &str,
) -> (u128, [u8; 32], bool) {
    let trimmed = order_id.trim();
    let clean = sanitize_client_order_id(trimmed);
    let matched = orders
        .get_by_account_oid(account_id, trimmed)
        .or_else(|| orders.get(trimmed))
        .or_else(|| orders.get(&clean));

    if let Some(o) = matched {
        let is_trigger = o.trigger_px.is_some() || o.order_type == "trigger";
        if let Ok(n) = o.order_id.trim().parse::<u128>() {
            return (n, [0u8; 32], is_trigger);
        }
        let cloid = if !clean.is_empty() {
            clean
        } else {
            sanitize_client_order_id(&o.client_order_id)
        };
        return (0u128, encode_client_order_id(&cloid), is_trigger);
    }

    if let Ok(n) = trimmed.parse::<u128>() {
        (n, [0u8; 32], false)
    } else {
        (0u128, encode_client_order_id(&clean), false)
    }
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
        self.ensure_account_settings().await;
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
        self.check_cool()?;
        self.ensure_account_settings().await;
        let spec = self
            .resolve_market(&req.symbol)
            .await
            .map_err(VenueError::rejected)?;

        let is_buy = match req.side.to_ascii_lowercase().as_str() {
            "buy" | "long" | "bid" => true,
            "sell" | "short" | "ask" => false,
            other => return Err(VenueError::rejected(format!("不支持的下单方向：{other}"))),
        };
        let side_byte = if is_buy { SIDE_BUY } else { SIDE_SELL };
        let is_hedge = self.is_hedge_mode.load(Ordering::Relaxed);
        let pos_side = resolve_position_side(is_hedge, is_buy, req.reduce_only);

        let raw_cloid = req
            .client_order_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("deun-{}", now_ms()));
        let clean_cloid = sanitize_client_order_id(&raw_cloid);
        let cloid_bytes = encode_client_order_id(&clean_cloid);

        let qty_u256 = f64_to_u256_18(req.quantity).map_err(VenueError::rejected)?;

        let calldata = if let Some(trigger_px) = req.trigger_px.filter(|p| *p > 0.0) {
            let is_market_exec = req.trigger_is_market.or(req.is_market).unwrap_or(true);
            let exec_px = if is_market_exec {
                0.0
            } else {
                req.price.unwrap_or(trigger_px)
            };
            let trig_u256 = f64_to_u256_18(trigger_px).map_err(VenueError::rejected)?;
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
            encode_place_trigger_order_calldata(
                self.wallet_bytes,
                cloid_bytes,
                spec.symbol_id,
                params,
                qty_u256,
                trig_u256,
                exec_u256,
            )
        } else {
            let is_market = req.order_type.eq_ignore_ascii_case("market");
            let order_type_byte = if is_market {
                ORDER_TYPE_MARKET
            } else {
                ORDER_TYPE_LIMIT
            };
            let tif_byte = resolve_tif(&req);
            let px_val = if is_market {
                req.price
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .ok_or_else(|| VenueError::rejected("市价单缺少合法参考价格"))?
            } else {
                req.price
                    .filter(|p| p.is_finite() && *p > 0.0)
                    .ok_or_else(|| VenueError::rejected("限价单缺少合法价格"))?
            };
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
            encode_place_order_calldata(
                self.wallet_bytes,
                cloid_bytes,
                spec.symbol_id,
                params,
                px_u256,
                qty_u256,
                slip_u256,
            )
        };

        let tx_hash = self.sign_and_broadcast(ORDER_PRECOMPILE, &calldata).await?;
        let mined = self.wait_receipt(&tx_hash).await?;

        if mined {
            match self.query_order_by_cloid_rest(&clean_cloid).await {
                Ok(info) => {
                    return Ok(Order {
                        order_id: info.order_id,
                        client_order_id: clean_cloid,
                        account_id: self.account_id.clone(),
                        exchange_id: "popdex".to_string(),
                        symbol: spec.symbol,
                        side: req.side,
                        order_type: req.order_type,
                        price: info.price.or(req.price),
                        quantity: req.quantity,
                        filled_quantity: info.filled_quantity,
                        average_fill_price: info.average_fill_price,
                        status: info.status,
                        reduce_only: req.reduce_only,
                        ts: info.updated_at,
                        trigger_px: req.trigger_px,
                        tpsl: req.tpsl,
                        is_position_tpsl: false,
                    });
                }
                Err(_) => {
                    self.wake_sync();
                }
            }
        }

        Ok(Order {
            order_id: String::new(),
            client_order_id: clean_cloid,
            account_id: self.account_id.clone(),
            exchange_id: "popdex".to_string(),
            symbol: spec.symbol,
            side: req.side,
            order_type: req.order_type,
            price: req.price,
            quantity: req.quantity,
            filled_quantity: 0.0,
            average_fill_price: None,
            status: OrderStatus::Submitted,
            reduce_only: req.reduce_only,
            ts: now_ms(),
            trigger_px: req.trigger_px,
            tpsl: req.tpsl,
            is_position_tpsl: false,
        })
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        _symbol: &str,
    ) -> VenueResult<()> {
        self.check_cool()?;
        let (oid_u128, cloid_bytes, is_trigger) =
            resolve_cancel_target(&self.orders, &self.account_id, order_id);

        let calldata = if is_trigger {
            encode_cancel_trigger_order_calldata(self.wallet_bytes, oid_u128, cloid_bytes)
        } else {
            encode_cancel_order_calldata(self.wallet_bytes, oid_u128, cloid_bytes)
        };

        let tx_hash = self.sign_and_broadcast(ORDER_PRECOMPILE, &calldata).await?;
        let confirmed = self.wait_receipt(&tx_hash).await?;
        if !confirmed {
            return Err(VenueError::UnknownOutcome(format!(
                "PopDEX 链上回执超时（tx={tx_hash}）"
            )));
        }
        Ok(())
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
        let spec = self
            .resolve_market(symbol)
            .await
            .map_err(VenueError::rejected)?;
        let lev_u8 = u8::try_from(leverage.clamp(1, 200)).unwrap_or(1);
        let calldata = encode_update_leverage_calldata(self.wallet_bytes, lev_u8, spec.symbol_id);
        let tx_hash = self
            .sign_and_broadcast(USER_CONFIG_PRECOMPILE, &calldata)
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
        assert_eq!(extract_popdex_revert_code(&serde_json::json!({"status": "0x0", "logs": []})), None);
    }
}
