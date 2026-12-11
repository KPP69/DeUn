//! Lighter / RH Lighter account REST sync, balance/position parsing, `sendTx`
//! (WS-RPC primary with one-shot REST fallback), and `PrivateVenue` impl.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use deun_core::{
    LivePosition, Order, OrderInfo, OrderRequest, PrivateVenue, TradeInfo, VenueError, VenueResult,
};
use serde_json::Value;

use super::{LighterAdapter, LighterNetwork, Snapshot};
use crate::common::{WsRpcErr, emit_account_live, f64_from};

const POLL_INTERVAL: Duration = Duration::from_millis(1_050);
const HEALTHY_RECONCILE_INTERVAL: Duration = Duration::from_secs(20);

fn u64_from(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

fn parse_order_books(v: &Value) -> Result<Vec<(String, u64)>, String> {
    let list = v
        .get("order_books")
        .or_else(|| v.get("orderBooks"))
        .and_then(|l| l.as_array())
        .ok_or_else(|| "orderBooks 响应缺少数组字段".to_string())?;
    let mut out = Vec::new();
    for m in list {
        if let Some(t) = m.get("market_type").and_then(|t| t.as_str())
            && t != "perp"
        {
            continue;
        }
        if let Some(s) = m.get("status").and_then(|s| s.as_str())
            && s != "active"
        {
            continue;
        }
        let Some(sym) = m.get("symbol").and_then(|s| s.as_str()) else {
            continue;
        };
        let Some(mid) = m.get("market_id").and_then(u64_from) else {
            continue;
        };
        out.push((sym.to_string(), mid));
    }
    Ok(out)
}

impl LighterAdapter {
    pub(crate) fn publish_live(&self) {
        let snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner()).clone();
        emit_account_live(
            &self.events_tx,
            &self.ws_state,
            &self.rest_ok,
            &self.last_error,
            &self.last_rest_rtt,
            &self.account_id,
            &self.id,
            None,
            snap.equity,
            Some(snap.available),
            snap.pnl,
            self.network.currency().to_string(),
            snap.positions,
        );
    }

    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        self.rest_ok.store(ok, Ordering::SeqCst);
        *self.last_rest_rtt.lock().unwrap_or_else(|e| e.into_inner()) = rtt;
        self.publish_live();
    }

    pub(crate) fn symbol_for(&self, market_id: u64) -> String {
        self.symbols
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&market_id)
            .cloned()
            .unwrap_or_else(|| format!("market-{market_id}"))
    }

    fn has_market_mapping(&self) -> bool {
        !self
            .symbols
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    pub(crate) async fn fetch_markets(&self) -> Result<(), String> {
        let url = format!("{}/api/v1/orderBooks", self.network.rest_base());
        let resp = crate::transport::send_read(|| self.http.get(&url))
            .await
            .map_err(|e| format!("Lighter 盘口请求失败：{e}"))?;
        if !resp.status().is_success() {
            return Err(format!("lighter orderBooks returned HTTP {}", resp.status()));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("Lighter 盘口响应解析失败：{e}"))?;
        let parsed = parse_order_books(&v)?;
        let mut names = HashMap::new();
        for (sym, mid) in parsed {
            names.entry(mid).or_insert(sym);
        }
        if names.is_empty() {
            return Err("lighter market list has no active perps".to_string());
        }
        *self.symbols.lock().unwrap_or_else(|e| e.into_inner()) = names;
        Ok(())
    }

    pub(crate) async fn fetch_account(&self) -> Result<Snapshot, String> {
        let url = format!(
            "{}/api/v1/account?by=index&value={}",
            self.network.rest_base(),
            self.account_index
        );
        let resp = crate::transport::send_read(|| self.http.get(&url))
            .await
            .map_err(|e| format!("Lighter 账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            return Err(format!("lighter account returned HTTP {}", resp.status()));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("账户响应解析失败：{e}"))?;
        let Some(acc) = v["accounts"].as_array().and_then(|a| a.first()) else {
            return Err(format!("Lighter 账户 {} 不存在", self.account_index));
        };
        let (equity, available, pnl, positions) = self.parse_account(acc);
        Ok(Snapshot {
            equity,
            available,
            pnl,
            positions,
        })
    }

    pub(crate) fn parse_account(&self, acc: &Value) -> (f64, f64, Option<f64>, Vec<LivePosition>) {
        let equity = f64_from(&acc["total_asset_value"]);
        let available = f64_from(&acc["available_balance"]);
        let mut positions = Vec::new();
        let mut pnl_sum = 0.0;
        let mut pnl_known = true;
        if let Some(list) = acc["positions"].as_array() {
            for p in list {
                let qty_raw = f64_from(&p["position"]);
                if qty_raw == 0.0 {
                    continue;
                }
                let symbol = p["symbol"]
                    .as_str()
                    .map(|s| s.to_string())
                    .or_else(|| u64_from(&p["market_id"]).map(|id| self.symbol_for(id)))
                    .unwrap_or_default();
                let sign = p["sign"]
                    .as_i64()
                    .unwrap_or(if qty_raw >= 0.0 { 1 } else { -1 });
                let qty = qty_raw.abs();
                let entry = f64_from(&p["avg_entry_price"]);
                let value = f64_from(&p["position_value"]);
                let mark = if qty > 0.0 && value != 0.0 {
                    value / qty
                } else {
                    entry
                };
                let upnl = f64_from(&p["unrealized_pnl"]);
                if p["unrealized_pnl"].is_number()
                    || p["unrealized_pnl"]
                        .as_str()
                        .is_some_and(|s| s.trim().parse::<f64>().is_ok())
                {
                    pnl_sum += upnl;
                } else {
                    pnl_known = false;
                }
                positions.push(LivePosition {
                    symbol,
                    side: if sign >= 0 {
                        "long".to_string()
                    } else {
                        "short".to_string()
                    },
                    qty,
                    entry_price: entry,
                    mark_price: mark,
                    unrealized_pnl: upnl,
                });
            }
        }
        (equity, available, pnl_known.then_some(pnl_sum), positions)
    }

    pub(crate) async fn poll_account_force(&self) {
        if self.check_cool().is_err() {
            return;
        }
        *self.last_poll.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        let started = Instant::now();
        match self.fetch_account().await {
            Ok(mut snap) => {
                {
                    let mut cur = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                    let mut streak = self.empty_pos_streak.lock().unwrap_or_else(|e| e.into_inner());
                    if !snap.positions.is_empty() {
                        *streak = 0;
                    } else if !cur.positions.is_empty() {
                        *streak = streak.saturating_add(1);
                        if *streak < 2 {
                            snap.positions = cur.positions.clone();
                        }
                    } else {
                        *streak = 0;
                    }
                    *cur = snap;
                }
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
                self.set_rest(true, Some(started.elapsed()));
            }
            Err(e) => {
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(e.clone());
                tracing::warn!(account = %self.account_id, err = %e, "Lighter REST account poll failed");
                self.set_rest(false, None);
            }
        }
    }

    pub(crate) async fn rest_loop(&self) {
        if !self.has_market_mapping() {
            let _ = self.fetch_markets().await;
        }
        while self.running.load(Ordering::SeqCst) {
            if !self.has_market_mapping() {
                let _ = self.fetch_markets().await;
            }
            let ws_healthy = self
                .ws_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_healthy();
            let should_poll = if !ws_healthy {
                true
            } else {
                let last = *self.last_poll.lock().unwrap_or_else(|e| e.into_inner());
                last.is_none_or(|t| t.elapsed() >= HEALTHY_RECONCILE_INTERVAL)
            };
            if should_poll {
                self.poll_account_force().await;
            }
            tokio::select! {
                _ = tokio::time::sleep(POLL_INTERVAL) => {}
                _ = self.wake.notified() => {
                    self.poll_account_force().await;
                }
                _ = self.stop.notified() => break,
            }
        }
    }

    pub(crate) fn check_cool(&self) -> VenueResult<()> {
        self.cool_down.check("Lighter")
    }

    fn note_cool(&self, code: i64) {
        self.cool_down.note(Some(code), super::order::COOL_DOWN_SECS);
    }

    fn ensure_code_ok(v: &Value) -> VenueResult<()> {
        match v.get("code").and_then(|c| c.as_i64()) {
            Some(200) | None => Ok(()),
            Some(code) => {
                let msg = v["message"]
                    .as_str()
                    .unwrap_or("Lighter 接口返回错误")
                    .to_string();
                Err(super::order::lighter_rejection(Some(code), msg))
            }
        }
    }

    async fn json_body(&self, resp: reqwest::Response) -> VenueResult<Value> {
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| crate::transport::http_error(&e))
            .map_err(VenueError::transport)?;
        if status.as_u16() == 429 || status.is_server_error() {
            self.note_cool(status.as_u16() as i64);
        }
        if !status.is_success() {
            return Err(super::order::map_order_error(status, &text));
        }
        let v: Value = serde_json::from_str(&text)
            .map_err(|e| VenueError::transport(format!("Lighter 响应不是有效 JSON（{e}）")))?;
        Self::ensure_code_ok(&v)?;
        Ok(v)
    }

    pub(crate) async fn authed_get(&self, path: &str) -> VenueResult<Value> {
        let token = self
            .signer
            .auth_token_async()
            .await
            .map_err(VenueError::invalid_params)?;
        let url = format!("{}{}", self.network.rest_base(), path);
        let resp =
            crate::transport::send_read(|| self.http.get(&url).header("Authorization", token.clone()))
                .await
                .map_err(VenueError::transport)?;
        self.json_body(resp).await
    }

    pub(crate) async fn get_json_read(&self, path: &str) -> VenueResult<Value> {
        let url = format!("{}{}", self.network.rest_base(), path);
        let resp = crate::transport::send_read(|| self.http.get(&url))
            .await
            .map_err(VenueError::transport)?;
        self.json_body(resp).await
    }

    /// Submit one signed transaction: WS `jsonapi/sendtx` primary, one-shot REST fallback.
    pub(crate) async fn post_send_tx(&self, tx_type: u8, tx_info: &str) -> VenueResult<String> {
        if self.ws_rpc.is_connected() {
            let tx_info_val: Value = serde_json::from_str(tx_info)
                .unwrap_or_else(|_| Value::String(tx_info.to_string()));
            let req_id = self.ws_rpc_seq.fetch_add(1, Ordering::Relaxed).to_string();
            let frame = serde_json::json!({
                "type": "jsonapi/sendtx",
                "data": {
                    "id": req_id,
                    "tx_type": tx_type,
                    "tx_info": tx_info_val,
                },
            })
            .to_string();
            match self
                .ws_rpc
                .call(req_id, frame, Duration::from_secs(3))
                .await
            {
                Ok(v) => {
                    if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
                        let code = err["code"].as_i64();
                        let msg = err["message"]
                            .as_str()
                            .unwrap_or(&err.to_string())
                            .to_string();
                        return Err(super::order::lighter_rejection(code, msg));
                    }
                    Self::ensure_code_ok(&v)?;
                    if let Some(hash) = v.get("tx_hash").and_then(|h| h.as_str()) {
                        return Ok(hash.to_string());
                    }
                    return Err(VenueError::UnknownOutcome(
                        "Lighter WS sendtx 响应缺少 tx_hash，订单状态未知".to_string(),
                    ));
                }
                Err(WsRpcErr::NotConnected) => {}
                Err(WsRpcErr::Timeout) => {
                    return Err(VenueError::UnknownOutcome(
                        "Lighter 账户 WS sendtx 3s 超时，订单状态未知".to_string(),
                    ));
                }
                Err(WsRpcErr::Disconnected(reason)) => {
                    return Err(VenueError::UnknownOutcome(format!(
                        "Lighter 账户 WS sendtx 期间断开（{reason}），订单状态未知"
                    )));
                }
            }
        }
        let url = format!("{}/api/v1/sendTx", self.network.rest_base());
        let req = self
            .http
            .post(&url)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .form(&[
                ("tx_type", tx_type.to_string()),
                ("tx_info", tx_info.to_string()),
            ]);
        let resp = crate::transport::send_write(req).await.map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Lighter sendTx 发送失败：{}",
                crate::transport::http_error(&e)
            ))
        })?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Lighter sendTx 响应读取失败，订单状态未知：{}",
                crate::transport::http_error(&e)
            ))
        })?;
        if status.as_u16() == 429 {
            self.note_cool(429);
            return Err(super::order::map_order_error(status, &text));
        }
        if status.is_server_error() {
            self.note_cool(status.as_u16() as i64);
            return Err(VenueError::UnknownOutcome(format!(
                "Lighter sendTx 返回 HTTP {status}，订单状态未知"
            )));
        }
        if !status.is_success() {
            return Err(super::order::map_order_error(status, &text));
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Lighter sendTx 响应不是有效 JSON（{e}），订单状态未知"
            ))
        })?;
        Self::ensure_code_ok(&v)?;
        v.get("tx_hash")
            .and_then(|h| h.as_str())
            .map(|h| h.to_string())
            .ok_or_else(|| {
                VenueError::UnknownOutcome("Lighter sendTx 响应缺少 tx_hash".to_string())
            })
    }
}

#[async_trait]
impl PrivateVenue for LighterAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        if self.network == LighterNetwork::Robinhood {
            "RH Lighter"
        } else {
            "Lighter"
        }
    }

    async fn connect(&self) -> VenueResult<()> {
        self.running.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        self.running.store(false, Ordering::SeqCst);
        self.wake.notify_waiters();
        self.stop.notify_waiters();
        Ok(())
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        self.open_orders_lighter().await
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        self.place_order_lighter(req).await
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        self.cancel_order_lighter(order_id, symbol).await
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        self.query_order_by_cloid_lighter(cloid).await
    }

    async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_oid_lighter(oid).await
    }

    async fn query_fills(&self, _account_id: &str, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.query_fills_lighter(cloid).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.set_leverage_lighter(symbol, leverage).await
    }

    async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
        let snap = self.fetch_account().await.map_err(VenueError::transport)?;
        Ok(Some(snap.positions))
    }

    fn wake_sync(&self) {
        self.wake.notify_one();
    }

    async fn run(&self) {
        tokio::join!(self.ws_loop(), self.rest_loop());
    }
}
