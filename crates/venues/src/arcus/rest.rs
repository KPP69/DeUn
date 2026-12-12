//! Arcus account REST sync, position parsing, signed WS-RPC/REST write router,
//! and `PrivateVenue` implementation.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use deun_core::{
    LivePosition, Order, OrderInfo, OrderRequest, PrivateVenue, TradeInfo, VenueError, VenueResult,
};
use serde_json::Value;

use super::order::map_order_error;
use super::{ARCUS_REST_URL, ArcusAdapter, Snapshot};
use crate::common::{WsRpcErr, emit_account_live, f64_from};

const POLL_INTERVAL: Duration = Duration::from_secs(1);
const HEALTHY_RECONCILE_INTERVAL: Duration = Duration::from_secs(20);

fn parse_side(side: &Value, size: f64) -> &'static str {
    match side.as_str().map(|s| s.to_ascii_lowercase()) {
        Some(s) if s == "long" => "long",
        Some(s) if s == "short" => "short",
        _ => {
            if size >= 0.0 {
                "long"
            } else {
                "short"
            }
        }
    }
}

pub(crate) fn parse_position(p: &Value) -> Option<LivePosition> {
    let size = f64_from(&p["size"]);
    if size == 0.0 {
        return None;
    }
    Some(LivePosition {
        symbol: p["marketDisplayName"].as_str().unwrap_or("").to_string(),
        side: parse_side(&p["side"], size).to_string(),
        qty: size.abs(),
        entry_price: f64_from(&p["averageEntryPrice"]),
        mark_price: f64_from(&p["markPx"]),
        unrealized_pnl: f64_from(&p["unrealizedPnl"]),
    })
}

fn parse_account(v: &Value) -> Result<(f64, f64, f64, Vec<LivePosition>), String> {
    if v.get("equity").is_none() {
        return Err("账户数据格式异常（缺少 equity）".to_string());
    }
    let equity = f64_from(&v["equity"]);
    let available = f64_from(&v["freeCollateral"]);
    let pnl = equity - f64_from(&v["netDeposits"]);
    let mut positions = Vec::new();
    if let Some(map) = v["positions"].as_object() {
        for p in map.values() {
            if let Some(pos) = parse_position(p) {
                positions.push(pos);
            }
        }
    }
    Ok((equity, available, pnl, positions))
}

impl ArcusAdapter {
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
            snap.equity_usd,
            Some(snap.available_usd),
            Some(snap.pnl_usd),
            "USDG".to_string(),
            snap.positions,
        );
    }

    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        self.rest_ok.store(ok, Ordering::SeqCst);
        *self.last_rest_rtt.lock().unwrap_or_else(|e| e.into_inner()) = rtt;
        self.publish_live();
    }

    pub(crate) fn check_cool(&self) -> VenueResult<()> {
        self.cool_down.check("Arcus")
    }

    async fn fetch_account_state(&self) -> Result<Snapshot, String> {
        let url = format!(
            "{ARCUS_REST_URL}/v1/account?address={}&accountIndex=0",
            self.address
        );
        let resp = crate::transport::send_read(|| self.http.get(&url))
            .await
            .map_err(|e| format!("Arcus 账户请求失败：{e}"))?;
        if let Some(d) = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
        {
            super::sign::sync_clock_from_http_date(d);
        }
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            let snippet: String = body.chars().take(200).collect();
            return Err(format!("Arcus 账户接口返回 HTTP {status}：{snippet}"));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("账户响应解析失败：{e}"))?;
        let (equity_usd, available_usd, pnl_usd, positions) = parse_account(&v)?;
        Ok(Snapshot {
            equity_usd,
            available_usd,
            pnl_usd,
            positions,
        })
    }

    pub(crate) async fn poll_account_force(&self) {
        if self.check_cool().is_err() {
            return;
        }
        *self.last_poll.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        let started = Instant::now();
        match self.fetch_account_state().await {
            Ok(snap) => {
                *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = snap;
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
                self.set_rest(true, Some(started.elapsed()));
            }
            Err(e) => {
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(e.clone());
                tracing::warn!(account = %self.account_id, err = %e, "Arcus REST account poll failed");
                self.set_rest(false, None);
            }
        }
    }

    pub(crate) async fn rest_loop(&self) {
        while self.running.load(Ordering::SeqCst) {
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

    pub(crate) async fn unsigned_get(&self, path_and_query: &str) -> VenueResult<Value> {
        let url = format!("{ARCUS_REST_URL}{path_and_query}");
        let resp = crate::transport::send_read(|| self.http.get(&url))
            .await
            .map_err(VenueError::transport)?;
        if let Some(d) = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
        {
            super::sign::sync_clock_from_http_date(d);
        }
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| VenueError::transport(crate::transport::http_error(&e)))?;
        if status.as_u16() == 429 || status.is_server_error() {
            self.cool_down.note(Some(status.as_u16() as i64), 120);
        }
        if !status.is_success() {
            return Err(map_order_error(status, &text));
        }
        serde_json::from_str(&text)
            .map_err(|e| VenueError::transport(format!("Arcus 响应解析失败：{e}")))
    }

    async fn try_ws_post(
        &self,
        action_type: &str,
        payload_json: &str,
        ts_ns: i64,
        signature: &str,
    ) -> VenueResult<Option<Value>> {
        if !self.ws_rpc.is_connected() {
            return Ok(None);
        }
        let payload: Value = serde_json::from_str(payload_json)
            .map_err(|e| VenueError::invalid_params(format!("Arcus WS 请求体构造失败：{e}")))?;
        let req_id = self.ws_rpc_seq.fetch_add(1, Ordering::Relaxed);
        let frame = serde_json::json!({
            "type": "post",
            "id": req_id,
            "request": {
                "type": action_type,
                "payload": payload,
                "apiKey": self.signer.public_key_hex(),
                "timestamp": ts_ns.to_string(),
                "signature": signature,
            },
        })
        .to_string();
        match self
            .ws_rpc
            .call(req_id.to_string(), frame, Duration::from_secs(3))
            .await
        {
            Ok(v) => {
                let code = v["status"].as_u64().unwrap_or(200) as u16;
                if v["type"].as_str() == Some("error") || code >= 400 {
                    let st = reqwest::StatusCode::from_u16(code)
                        .unwrap_or(reqwest::StatusCode::BAD_REQUEST);
                    let raw = v.to_string();
                    return Err(match map_order_error(st, &raw) {
                        VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                        other => other,
                    });
                }
                let result = v.get("result").cloned().unwrap_or(v);
                if matches!(
                    result["status"].as_str(),
                    Some("REJECTED" | "ERROR" | "MARGIN_CANCELED")
                ) {
                    return Err(map_order_error(reqwest::StatusCode::OK, &result.to_string()));
                }
                Ok(Some(result))
            }
            Err(WsRpcErr::NotConnected) => Ok(None),
            Err(WsRpcErr::Timeout) => Err(VenueError::UnknownOutcome(format!(
                "Arcus 账户 WS {action_type} 3s 超时，状态未知"
            ))),
            Err(WsRpcErr::Disconnected(reason)) => Err(VenueError::UnknownOutcome(format!(
                "Arcus 账户 WS {action_type} 期间断开（{reason}），状态未知"
            ))),
        }
    }

    async fn signed_request(
        &self,
        path: &str,
        signature: &str,
        http_body: &str,
        ts_ns: i64,
    ) -> Result<(reqwest::StatusCode, String), String> {
        let url = format!("{ARCUS_REST_URL}{path}?address={}", self.address);
        let req = self
            .http
            .post(&url)
            .header("X-API-Key", self.signer.public_key_hex())
            .header("X-Timestamp", ts_ns.to_string())
            .header("X-Signature", signature)
            .header("Content-Type", "application/json")
            .body(http_body.to_string());
        let resp = crate::transport::send_write(req)
            .await
            .map_err(|e| format!("Arcus {path} 请求失败：{}", crate::transport::http_error(&e)))?;
        if let Some(d) = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
        {
            super::sign::sync_clock_from_http_date(d);
        }
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if status.as_u16() == 429 || status.is_server_error() {
            self.cool_down.note(Some(status.as_u16() as i64), 120);
        }
        Ok((status, body))
    }

    pub(crate) async fn signed_post(
        &self,
        path: &str,
        canonical_msg: &str,
        http_body: &str,
        ts_ns: i64,
    ) -> VenueResult<Value> {
        let signature = self.signer.sign_hex(canonical_msg.as_bytes());
        let ws_action = match path {
            "/v1/placeOrder" => Some("placeOrder"),
            "/v1/cancelOrder" => Some("cancelOrder"),
            _ => None,
        };
        if let Some(action) = ws_action
            && let Some(val) = self.try_ws_post(action, http_body, ts_ns, &signature).await?
        {
            return Ok(val);
        }
        let (status, body) = self
            .signed_request(path, &signature, http_body, ts_ns)
            .await
            .map_err(VenueError::UnknownOutcome)?;
        if !status.is_success() {
            return Err(match map_order_error(status, &body) {
                VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                other => other,
            });
        }
        let v: Value = serde_json::from_str(&body)
            .map_err(|e| VenueError::UnknownOutcome(format!("Arcus {path} 响应解析失败：{e}")))?;
        if matches!(
            v["status"].as_str(),
            Some("REJECTED" | "ERROR" | "MARGIN_CANCELED")
        ) {
            return Err(map_order_error(status, &body));
        }
        Ok(v)
    }

    pub(crate) async fn signed_legacy_post(
        &self,
        path: &str,
        action: &str,
        body_json: &str,
        ts_ns: i64,
    ) -> VenueResult<Value> {
        let signature = self.signer.sign_legacy_action(ts_ns, action, body_json);
        if path == "/v1/setLeverage"
            && let Some(val) = self
                .try_ws_post("setLeverage", body_json, ts_ns, &signature)
                .await?
        {
            return Ok(val);
        }
        let (status, body) = self
            .signed_request(path, &signature, body_json, ts_ns)
            .await
            .map_err(VenueError::UnknownOutcome)?;
        if !status.is_success() {
            return Err(match map_order_error(status, &body) {
                VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                other => other,
            });
        }
        if body.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&body)
            .map_err(|e| VenueError::UnknownOutcome(format!("Arcus {path} 响应解析失败：{e}")))
    }
}

#[async_trait]
impl PrivateVenue for ArcusAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "Arcus"
    }

    async fn connect(&self) -> VenueResult<()> {
        self.running.store(true, Ordering::SeqCst);
        if tokio::runtime::Handle::try_current().is_ok() {
            let client = self.http.clone();
            let account_id = self.account_id.clone();
            tokio::spawn(async move {
                let url = format!("{ARCUS_REST_URL}/v1/time");
                let Ok(resp) = client.get(&url).timeout(Duration::from_secs(5)).send().await else {
                    return;
                };
                if let Some(date_hdr) = resp.headers().get("date").and_then(|v| v.to_str().ok()) {
                    super::sign::sync_clock_from_http_date(date_hdr);
                    let local_ns = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_nanos() as i64)
                        .unwrap_or(0);
                    if let Some(offset_ns) =
                        super::sign::compute_http_date_offset_ns(date_hdr, local_ns)
                    {
                        let offset_ms = offset_ns / 1_000_000;
                        if offset_ms.abs() > 30_000 {
                            tracing::warn!(
                                "[Arcus] 账户 {} 检测到本机系统时间与服务器偏差 {}ms（超过 30 秒），已自动校准签名偏移，建议同步系统时钟",
                                account_id,
                                offset_ms
                            );
                        }
                    }
                }
            });
        }
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        self.running.store(false, Ordering::SeqCst);
        self.wake.notify_waiters();
        self.stop.notify_waiters();
        Ok(())
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        self.open_orders_arcus().await
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        self.place_order_arcus(req).await
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        self.cancel_order_arcus(order_id, symbol).await
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        self.query_order_by_cloid_arcus(cloid).await
    }

    async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_oid_arcus(oid).await
    }

    async fn query_fills(&self, _account_id: &str, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.query_fills_arcus(cloid).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.set_leverage_arcus(symbol, leverage).await
    }

    async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
        let snap = self
            .fetch_account_state()
            .await
            .map_err(VenueError::transport)?;
        Ok(Some(snap.positions))
    }

    fn wake_sync(&self) {
        self.wake.notify_one();
    }

    async fn run(&self) {
        tokio::join!(self.ws_loop(), self.rest_loop());
    }
}
