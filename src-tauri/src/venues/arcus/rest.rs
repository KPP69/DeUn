//! Arcus account REST sync, balance/position parsing, and fallback polling
//! (private account WS and WS trading live in `account_ws.rs` / `order.rs`).

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;

use super::order::{map_order_error, map_place_order_error};
use super::{ArcusAdapter, Snapshot, ARCUS_REST_URL};
use crate::core::error::{VenueError, VenueResult};
use crate::core::types::{LivePosition, Order, OrderInfo, OrderRequest, TradeInfo};
use crate::core::util::{f64_from, now_ms, parse_finite_f64};
use crate::venues::ExchangeAdapter;

const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Side of one position: the `side` literal when it parses
/// (case-insensitive `LONG` / `SHORT`), else the sign of `size`.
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

/// Strictly parse one `Position` object: returns `Err` when `size` is
/// non-finite or unparseable so a corrupt payload never silently drops a live position.
pub(crate) fn try_parse_position(p: &Value) -> Result<Option<LivePosition>, String> {
    let Some(size) = parse_finite_f64(&p["size"]) else {
        return Err(format!("Arcus 持仓数量格式异常：size={}", p["size"]));
    };
    if size == 0.0 {
        return Ok(None);
    }
    let liq = crate::core::market::opt_f64(&p["liquidationPrice"]).filter(|v| *v > 0.0);
    let margin_used = crate::core::market::opt_f64(&p["marginUsed"]).filter(|v| *v >= 0.0);
    let is_isolated = p["marginMode"]
        .as_str()
        .map(|m| m.eq_ignore_ascii_case("ISOLATED"));
    let leverage = crate::core::market::opt_f64(&p["leverage"]).filter(|v| *v > 0.0);
    let symbol = p["marketDisplayName"]
        .as_str()
        .or_else(|| p["market"].as_str())
        .unwrap_or("")
        .to_string();
    if symbol.trim().is_empty() {
        return Err(format!(
            "Arcus 非零持仓缺少有效 symbol 字段：size={size}"
        ));
    }
    Ok(Some(LivePosition {
        symbol,
        side: parse_side(&p["side"], size).to_string(),
        qty: size.abs(),
        entry_price: f64_from(&p["averageEntryPrice"]),
        mark_price: f64_from(&p["markPx"]),
        unrealized_pnl: f64_from(&p["unrealizedPnl"]),
        liquidation_price: liq,
        margin_used,
        is_isolated,
        leverage,
        cum_funding_usd: None,
    }))
}

/// Parse one `Position` object (shared by `/v1/account`,
/// `/v1/positions` and the WS `positions` snapshot).
pub(crate) fn parse_position(p: &Value) -> Option<LivePosition> {
    try_parse_position(p).ok().flatten()
}

/// Parse a `/v1/account` payload into
/// (equity, available, pnl, positions). PnL is the sum of position
/// `unrealizedPnl` (`0.0` when flat), matching OndoPerps & Lighter.
fn parse_account(v: &Value) -> Result<(f64, f64, f64, Vec<LivePosition>), String> {
    let equity = parse_finite_f64(&v["equity"])
        .ok_or_else(|| format!("账户数据格式异常（equity={}）", v["equity"]))?;
    let available = parse_finite_f64(&v["freeCollateral"])
        .ok_or_else(|| format!("账户数据格式异常（freeCollateral={}）", v["freeCollateral"]))?;
    let mut positions = Vec::new();
    let mut pnl = 0.0;
    let pos_items: Vec<&Value> = if let Some(map) = v["positions"].as_object() {
        map.values().collect()
    } else if let Some(arr) = v["positions"].as_array() {
        arr.iter().collect()
    } else {
        return Err(format!("账户数据缺少有效 positions 字段（positions={}）", v["positions"]));
    };
    for p in pos_items {
        if let Some(pos) = try_parse_position(p)? {
            pnl += pos.unrealized_pnl;
            positions.push(pos);
        }
    }
    Ok((equity, available, pnl, positions))
}

impl ArcusAdapter {
    pub(crate) fn publish_live(&self, _source: &str) {
        let snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner()).clone();
        self.base.publish_ws_or_rest_live(crate::venues::common::LiveSnapshotPayload {
            equity_usd: snap.equity_usd,
            available_usd: snap.available_usd,
            pnl_usd: Some(snap.pnl_usd),
            currency: "USDG".to_string(),
            positions: snap.positions,
        });
    }

    pub(crate) fn patch_live_status(&self, source: Option<&'static str>) {
        if !self.base.patch_live_status_in_place(source) {
            self.publish_live(source.unwrap_or("rest"));
        }
    }

    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        crate::venues::common::record_rest_state(&self.rest_ok, &self.last_rest_rtt, ok, rtt);
        if !ok {
            self.patch_live_status(None);
            return;
        }
        self.publish_live("rest");
    }
    /// One REST read of the account (no auth — address only).
    async fn fetch_account_state(&self) -> Result<Snapshot, String> {
        let url = format!(
            "{ARCUS_REST_URL}/v1/account?address={}&accountIndex=0",
            self.address
        );
        let resp = crate::net::send_read(|| self.http().get(&url))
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
            if status.as_u16() == 429 || status.is_server_error() {
                self.cool_down.note(Some(status.as_u16() as i64), 120);
            }
            let body = resp.text().await.unwrap_or_default();
            let snippet = crate::venues::common::body_snippet(&body, 200);
            return Err(format!("Arcus 账户接口返回 HTTP {status}：{snippet}"));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("账户响应解析失败：{e}"))?;
        let (equity, available, pnl, positions) = parse_account(&v)?;
        Ok(Snapshot {
            equity_usd: equity,
            available_usd: Some(available),
            pnl_usd: pnl,
            positions,
        })
    }
    pub(crate) async fn poll_account_force(&self) {
        self.poll_account_inner(true).await;
    }
    fn flash0_streaks() -> &'static std::sync::Mutex<std::collections::HashMap<String, u8>> {
        static STREAKS: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<String, u8>>,
        > = std::sync::OnceLock::new();
        STREAKS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
    }

    fn apply_polled_snapshot(&self, mut snap: Snapshot, force: bool, started: Instant) -> bool {
        if !force && self.reconcile.in_grace(&self.account_id) {
            return false;
        }
        let rtt = started.elapsed();
        let (ws_healthy, degraded) = {
            let st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            (st.is_healthy(), st.degraded)
        };
        let (live, held_sticky) = {
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(Ordering::Acquire) {
                return false;
            }
            if !self.reconcile.accept_snapshot(&self.account_id, started) {
                drop(map);
                crate::venues::common::record_rest_state(
                    &self.rest_ok,
                    &self.last_rest_rtt,
                    true,
                    Some(rtt),
                );
                return false;
            }
            let (prev_positions, prev_pnl) = {
                let prev = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                (prev.positions.clone(), prev.pnl_usd)
            };
            let live_is_empty = map
                .get(&self.account_id)
                .map(|l| l.positions.is_empty())
                .unwrap_or(false);
            let streak_key = format!("{}:{}", self.id, self.account_id);
            let held_sticky = {
                let mut streaks = Self::flash0_streaks()
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let streak = streaks.entry(streak_key).or_insert(0);
                crate::venues::common::apply_flash0_stickiness(
                    &prev_positions,
                    &mut snap.positions,
                    streak,
                    live_is_empty,
                    force,
                )
            };
            if held_sticky {
                snap.pnl_usd = prev_pnl;
            }
            let live = crate::core::types::AccountLive {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                wallet_key: None,
                status: crate::core::util::live_status(true, false).to_string(),
                latency_ms: Some(rtt.as_millis() as u64),
                equity_usd: snap.equity_usd,
                available_usd: snap.available_usd,
                pnl_usd: Some(snap.pnl_usd),
                currency: "USDG".to_string(),
                positions: snap.positions.clone(),
                source: if ws_healthy { "ws" } else { "rest" }.to_string(),
                degraded,
                error: None,
                ts: now_ms(),
            };
            map.insert(self.account_id.clone(), live.clone());
            *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = snap;
            *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            (live, held_sticky)
        };
        crate::venues::common::record_rest_state(
            &self.rest_ok,
            &self.last_rest_rtt,
            true,
            Some(rtt),
        );
        self.orders.note_snapshot(&self.account_id, started);
        self.bus.publish(crate::bus::AppEvent::AccountLive(live));
        if held_sticky && tokio::runtime::Handle::try_current().is_ok() {
            let wake = std::sync::Arc::clone(&self.wake);
            let running = std::sync::Arc::clone(&self.running);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if running.load(Ordering::Acquire) {
                    wake.notify_one();
                }
            });
        }
        true
    }

    async fn poll_account_inner(&self, force: bool) {
        if !force && self.reconcile.in_grace(&self.account_id) {
            return;
        }
        if self.check_cool().is_err() {
            return;
        }
        let backoff_key = format!("{}:{}", self.id, self.account_id);
        if !force && !crate::venues::common::rest_poll_backoff_allows(&backoff_key) {
            return;
        }
        *self.last_poll.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        let started = Instant::now();
        let res = self.fetch_account_state().await;
        if !self.running.load(Ordering::Acquire) {
            return;
        }
        match res {
            Ok(snap) => {
                crate::venues::common::rest_poll_record_ok(&backoff_key);
                self.apply_polled_snapshot(snap, force, started);
            }
            Err(e) => {
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(e.clone());
                if let Some(suffix) =
                    crate::venues::common::rest_poll_record_err(&backoff_key, &e)
                {
                    self.log(
                        "error",
                        format!("[REST] {} 账户轮询失败：{e}{suffix}", self.account_tag()),
                    );
                }
                self.set_rest(false, None);
            }
        }
    }
    /// Unified REST reconciliation loop (`reconcile/`): healthy WS → 20s full reconcile,
    /// degraded WS → 1s takeover + open orders every 5 ticks (~5s).
    async fn rest_loop(&self) {
        crate::reconcile::run_account_reconcile_loop(
            crate::reconcile::AccountReconcileLoop::from_base(&self.base, POLL_INTERVAL),
            || self.ws_healthy(),
            |force| self.poll_account_inner(force),
            || async {
                if self.check_cool().is_err() {
                    return;
                }
                let _ = crate::reconcile::sync_open_orders_for_adapter(
                    self,
                    &self.orders,
                    self.sync.as_deref(),
                    &self.bus,
                    &self.account_id,
                )
                .await;
            },
        )
        .await;
    }
}

impl ArcusAdapter {
    /// One signed Arcus request (place/cancel are POST): the
    /// canonical JSON is signed, the HTTP body is a separate JSON.
    /// `ts_ns` is the ONE timestamp — it must equal the `ct` in the
    /// canonical message and the `X-Timestamp` header. A 429 or 5xx
    /// records the 2-minute cool-down but is still returned, so the
    /// caller maps it. Transport failures are `Err(String)`.
    async fn signed_request(
        &self,
        method: reqwest::Method,
        path: &str,
        canonical_msg: &str,
        http_body: &str,
        ts_ns: i64,
    ) -> Result<(reqwest::StatusCode, String), String> {
        let signature = self.signer.sign_hex(canonical_msg.as_bytes());
        let url = format!("{ARCUS_REST_URL}{path}?address={}", self.address);
        let req = if method == reqwest::Method::POST {
            self.http().post(&url)
        } else {
            self.http().delete(&url)
        }
        .header("X-API-Key", self.signer.public_key_hex())
        .header("X-Timestamp", ts_ns.to_string())
        .header("X-Signature", signature)
        .header("Content-Type", "application/json")
        .body(http_body.to_string());
        let resp = crate::net::send_write(req)
            .await
            .map_err(|e| format!("Arcus {path} 请求失败：{}", crate::net::http_error(&e)))?;
        if let Some(d) = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
        {
            super::sign::sync_clock_from_http_date(d);
        }
        let status = resp.status();
        let body = resp.text().await.map_err(|e| {
            format!("Arcus {path} 读取响应体失败：{}", crate::net::http_error(&e))
        })?;
        if status.as_u16() == 429 || status.is_server_error() {
            self.cool_down.note(Some(status.as_u16() as i64), 120);
            let msg = if status.as_u16() == 429 {
                "Arcus 触发限流（429），已冷却 2 分钟".to_string()
            } else {
                format!("Arcus 服务异常（HTTP {}），已冷却 2 分钟", status.as_u16())
            };
            self.log("error", msg);
        }
        Ok((status, body))
    }

    /// One signed POST order request: errors map to `VenueError`;
    /// transport / 5xx / unparseable body → UnknownOutcome.
    /// Also inspects HTTP 200 JSON responses for REJECTED / ERROR /
    /// MARGIN_CANCELED statuses.
    /// Attempt a signed Arcus write over the live private WS (`type: "post"`).
    /// Returns `Ok(Some(value))` when handled by WS, `Ok(None)` when WS is not
    /// connected (caller falls back to REST), or `Err(VenueError)` on rejection/timeout.
    /// Synchronously sign and enqueue a private WS RPC frame onto the FIFO
    /// outbound channel (called under `write_lock` so timestamps stay strictly
    /// monotonic without holding `write_lock` across the network RTT).
    pub(crate) fn try_enqueue_ws_post(
        &self,
        action_type: &str,
        canonical_msg: &str,
        payload_json: &str,
        ts_ns: i64,
    ) -> VenueResult<Option<crate::venues::common::WsRpcWaiter>> {
        if !self.ws_rpc.is_connected() {
            return Ok(None);
        }
        let signature = self.signer.sign_hex(canonical_msg.as_bytes());
        self.try_enqueue_ws_post_signed(action_type, payload_json, ts_ns, &signature)
    }

    pub(crate) fn try_enqueue_ws_post_signed(
        &self,
        action_type: &str,
        payload_json: &str,
        ts_ns: i64,
        signature: &str,
    ) -> VenueResult<Option<crate::venues::common::WsRpcWaiter>> {
        if !self.ws_rpc.is_connected() {
            return Ok(None);
        }
        let payload: Value = serde_json::from_str(payload_json).map_err(|e| {
            VenueError::rejected(format!("Arcus WS 请求体构造失败：{e}"))
        })?;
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
        match self.ws_rpc.enqueue(req_id.to_string(), frame) {
            Ok(waiter) => Ok(Some(waiter)),
            Err(crate::venues::common::WsRpcErr::NotConnected) => Ok(None),
            Err(crate::venues::common::WsRpcErr::Timeout) => Err(VenueError::UnknownOutcome(
                format!("Arcus 私有 WS {action_type} 3s 超时，状态未知"),
            )),
            Err(crate::venues::common::WsRpcErr::Disconnected(reason)) => {
                Err(VenueError::UnknownOutcome(format!(
                    "Arcus 私有 WS {action_type} 期间断开（{reason}），状态未知"
                )))
            }
        }
    }

    /// Await an already-enqueued WS RPC waiter outside `write_lock`.
    pub(crate) async fn await_ws_post(
        &self,
        action_type: &str,
        waiter: crate::venues::common::WsRpcWaiter,
    ) -> VenueResult<Value> {
        let is_cancel = action_type == "cancelOrder";
        match waiter.wait(Duration::from_secs(3)).await {
            Ok(v) => {
                let code = v["status"].as_u64().unwrap_or(200) as u16;
                if v["type"].as_str() == Some("error") || code >= 400 {
                    if code == 429 {
                        self.cool_down.note(Some(429), 120);
                        let msg = v["error"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .unwrap_or("请求过于频繁")
                            .to_string();
                        return Err(VenueError::RateLimited {
                            code: Some(429),
                            msg,
                        });
                    }
                    if code >= 500 {
                        self.cool_down.note(Some(code as i64), 120);
                        return Err(VenueError::UnknownOutcome(format!(
                            "Arcus 私有 WS {action_type} 服务异常（HTTP {code}）"
                        )));
                    }
                    let st = reqwest::StatusCode::from_u16(code)
                        .unwrap_or(reqwest::StatusCode::BAD_REQUEST);
                    let raw = v.to_string();
                    if is_timestamp_error(&raw) {
                        self.spawn_authoritative_clock_sync();
                    }
                    let err = if is_cancel {
                        map_order_error(st, &raw)
                    } else {
                        map_place_order_error(st, &raw)
                    };
                    return Err(match err {
                        VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                        other => other,
                    });
                }
                let result = v.get("result").cloned().unwrap_or(v);
                let inner_status = result.get("order").unwrap_or(&result)["status"].as_str();
                if matches!(
                    inner_status,
                    Some("REJECTED" | "ERROR" | "MARGIN_CANCELED")
                ) {
                    let raw = result.to_string();
                    if is_timestamp_error(&raw) {
                        self.spawn_authoritative_clock_sync();
                    }
                    let err = if is_cancel {
                        map_order_error(reqwest::StatusCode::OK, &raw)
                    } else {
                        map_place_order_error(reqwest::StatusCode::OK, &raw)
                    };
                    return Err(err);
                }
                Ok(result)
            }
            Err(crate::venues::common::WsRpcErr::NotConnected) => Err(VenueError::UnknownOutcome(
                format!("Arcus 私有 WS {action_type} 未连接，状态未知"),
            )),
            Err(crate::venues::common::WsRpcErr::Timeout) => Err(VenueError::UnknownOutcome(
                format!("Arcus 私有 WS {action_type} 3s 超时，状态未知"),
            )),
            Err(crate::venues::common::WsRpcErr::Disconnected(reason)) => {
                Err(VenueError::UnknownOutcome(format!(
                    "Arcus 私有 WS {action_type} 期间断开（{reason}），状态未知"
                )))
            }
        }
    }

    pub(crate) async fn signed_post(
        &self,
        path: &str,
        canonical_msg: &str,
        http_body: &str,
        ts_ns: i64,
    ) -> VenueResult<Value> {
        let (status, body) = self
            .signed_request(reqwest::Method::POST, path, canonical_msg, http_body, ts_ns)
            .await
            .map_err(VenueError::UnknownOutcome)?;
        let is_cancel = path == "/v1/cancelOrder";
        if !status.is_success() {
            if is_timestamp_error(&body) {
                self.spawn_authoritative_clock_sync();
            }
            let err = if is_cancel {
                map_order_error(status, &body)
            } else {
                map_place_order_error(status, &body)
            };
            return Err(match err {
                VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                other => other,
            });
        }
        let v: Value = serde_json::from_str(&body)
            .map_err(|e| VenueError::UnknownOutcome(format!("Arcus {path} 响应解析失败：{e}")))?;
        if matches!(
            v.get("order").unwrap_or(&v)["status"].as_str(),
            Some("REJECTED" | "ERROR" | "MARGIN_CANCELED")
        ) {
            if is_timestamp_error(&body) {
                self.spawn_authoritative_clock_sync();
            }
            return Err(if is_cancel {
                map_order_error(status, &body)
            } else {
                map_place_order_error(status, &body)
            });
        }
        Ok(v)
    }

    /// One Scheme 2 legacy signed POST (e.g. `/v1/setLeverage`): signs
    /// `"{ts_ns}{action}{body_json}"` and posts with `?address=<lower>`.
    pub(crate) async fn signed_legacy_post(
        &self,
        path: &str,
        action: &str,
        body_json: &str,
        ts_ns: i64,
    ) -> VenueResult<Value> {
        let signature = self.signer.sign_legacy_action(ts_ns, action, body_json);

        let url = format!(
            "{ARCUS_REST_URL}{path}?address={}",
            self.address.to_lowercase()
        );
        let req = self
            .http()
            .post(&url)
            .header("X-API-Key", self.signer.public_key_hex())
            .header("X-Timestamp", ts_ns.to_string())
            .header("X-Signature", signature)
            .header("Content-Type", "application/json")
            .body(body_json.to_string());
        let resp = crate::net::send_write(req)
            .await
            .map_err(|e| {
                VenueError::UnknownOutcome(format!(
                    "Arcus {path} 请求失败：{}",
                    crate::net::http_error(&e)
                ))
            })?;
        if let Some(d) = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
        {
            super::sign::sync_clock_from_http_date(d);
        }
        let status = resp.status();
        let body = resp.text().await.map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Arcus {path} 读取响应体失败：{}",
                crate::net::http_error(&e)
            ))
        })?;
        if status.as_u16() == 429 || status.is_server_error() {
            self.cool_down.note(Some(status.as_u16() as i64), 120);
            let msg = if status.as_u16() == 429 {
                "Arcus 触发限流（429），已冷却 2 分钟".to_string()
            } else {
                format!("Arcus 服务异常（HTTP {}），已冷却 2 分钟", status.as_u16())
            };
            self.log("error", msg);
        }
        if !status.is_success() {
            if is_timestamp_error(&body) {
                self.spawn_authoritative_clock_sync();
            }
            return Err(match map_place_order_error(status, &body) {
                VenueError::Transport(m) => VenueError::UnknownOutcome(m),
                other => other,
            });
        }
        if body.trim().is_empty() {
            return Ok(Value::Null);
        }
        let v: Value = serde_json::from_str(&body)
            .map_err(|e| VenueError::UnknownOutcome(format!("Arcus {path} 响应解析失败：{e}")))?;
        if matches!(
            v.get("order").unwrap_or(&v)["status"].as_str(),
            Some("REJECTED" | "ERROR" | "MARGIN_CANCELED")
        ) {
            if is_timestamp_error(&body) {
                self.spawn_authoritative_clock_sync();
            }
            return Err(map_place_order_error(status, &body));
        }
        Ok(v)
    }

    /// One unsigned read (openOrders / order / fills): `?address=`
    /// only, no signature. Errors map to `VenueError`.
    pub(crate) async fn unsigned_get(&self, path: &str) -> VenueResult<Value> {
        let url = format!("{ARCUS_REST_URL}{path}");
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(|e| VenueError::transport(format!("Arcus {path} 请求失败：{e}")))?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        if status.as_u16() == 429 || status.is_server_error() {
            self.cool_down.note(Some(status.as_u16() as i64), 120);
        }
        if !status.is_success() {
            return Err(map_order_error(status, &body));
        }
        serde_json::from_str(&body)
            .map_err(|e| VenueError::transport(format!("Arcus {path} 响应解析失败：{e}")))
    }

    /// 429/5xx cool-down: the venue is unavailable for 2 minutes;
    /// order calls fail fast until it lapses.
    pub(crate) fn check_cool(&self) -> VenueResult<()> {
        self.cool_down.check("Arcus")
    }

    /// Spawn a background `GET /v1/time` call to recalibrate `CLOCK_OFFSET_NS`
    /// authoritatively (allowing bounded `LAST_NS` rewind recovery).
    pub(crate) fn spawn_authoritative_clock_sync(&self) {
        let http = self.http();
        let bus = self.bus.clone();
        tokio::spawn(async move {
            let url = format!("{ARCUS_REST_URL}/v1/time");
            if let Ok(v) = crate::core::market::get_json(&http, &url).await {
                let raw_ts = v
                    .get("timestampMs")
                    .or_else(|| v.get("serverTime"))
                    .or_else(|| v.get("timestamp"))
                    .or_else(|| v.get("time"))
                    .and_then(|n| n.as_i64())
                    .unwrap_or(0);
                if raw_ts > 0 {
                    let server_ms = crate::venues::common::to_ms(raw_ts);
                    super::sign::sync_clock_from_server_ms(server_ms);
                    let skew_ms = (server_ms - now_ms()).abs();
                    if skew_ms > 30_000 {
                        bus.log(
                            "warn",
                            "账户",
                            format!(
                                "[REST] Arcus 时钟偏差过大（{skew_ms}ms > 30000ms），签名请求可能被拒，请校准系统时间"
                            ),
                        );
                    }
                }
            }
        });
    }
}

pub(crate) fn is_timestamp_error(body: &str) -> bool {
    let lower = body.to_ascii_lowercase();
    lower.contains("timestampexpired")
        || lower.contains("timestamp_expired")
        || lower.contains("timestamp expired")
        || lower.contains("invalid timestamp")
        || lower.contains("invalid_timestamp")
        || lower.contains("signature expired")
        || lower.contains("signature_expired")
        || lower.contains("stale timestamp")
        || lower.contains("clock skew")
        || lower.contains("out of window")
}

#[async_trait]
impl ExchangeAdapter for ArcusAdapter {
    fn id(&self) -> &str {
        &self.id
    }
    fn name(&self) -> &str {
        "Arcus"
    }

    async fn connect(&self) -> VenueResult<()> {
        self.running.store(true, Ordering::SeqCst);
        let http = self.http();
        let markets_cache = Arc::clone(&self.markets);
        let prewarm_http = http.clone();
        tokio::spawn(async move {
            let url = format!("{ARCUS_REST_URL}/v1/markets");
            if let Ok(v) = crate::core::market::get_json(&prewarm_http, &url).await {
                let rows = super::order::parse_all_market_rows(&v);
                if !rows.is_empty() {
                    let now = Instant::now();
                    let mut cache = markets_cache.lock().unwrap_or_else(|e| e.into_inner());
                    for (sym, row) in rows {
                        cache.insert(sym, (Arc::new(row), now));
                    }
                }
            }
        });
        self.spawn_authoritative_clock_sync();
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        crate::venues::common::rest_poll_clear(&format!("{}:{}", self.id, self.account_id));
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

    async fn place_tpsl_pair(
        &self,
        sl: OrderRequest,
        tp: OrderRequest,
    ) -> VenueResult<(Order, Order)> {
        self.place_tpsl_pair_arcus(sl, tp).await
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

    async fn query_funding_payments(
        &self,
        _account_id: &str,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<crate::core::types::FundingPayment>> {
        self.query_funding_payments_arcus(symbol, since_ms).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.set_leverage_arcus(symbol, leverage).await
    }

    async fn run(&self) {
        tokio::join!(self.rest_loop(), self.ws_loop());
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

    fn trigger_ws_reconnect(&self) {
        let notify = self
            .ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reconnect_notify();
        notify.notify_one();
    }

    async fn fetch_positions_rest(&self) -> Result<Option<Vec<crate::core::types::LivePosition>>, String> {
        self.fetch_account_state().await.map(|s| Some(s.positions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_parse_derives_pnl_and_positions() {
        let v = serde_json::json!({
            "accountIndex": 0,
            "address": "0x0000000000000000000000000000000000000001",
            "equity": "101000",
            "freeCollateral": "90000",
            "netDeposits": "100000",
            "positions": {
                "1": {"marketDisplayName": "BTC-USD", "side": "LONG", "size": "0.5",
                      "averageEntryPrice": "60000", "markPx": "61000",
                      "unrealizedPnl": "500"},
                "2": {"marketDisplayName": "ETH-USD", "side": "short", "size": "-2",
                      "averageEntryPrice": "3000", "markPx": "2900",
                      "unrealizedPnl": "200"}
            }
        });
        let (equity, available, pnl, positions) = parse_account(&v).expect("parse");
        assert!((equity - 101000.0).abs() < 1e-9);
        assert!((available - 90000.0).abs() < 1e-9);
        assert!((pnl - 700.0).abs() < 1e-9);
        assert_eq!(positions.len(), 2);
        assert_eq!(positions[0].side, "long");
        assert_eq!(positions[1].side, "short");
        assert!((positions[1].qty - 2.0).abs() < 1e-9);

        let flat = serde_json::json!({
            "equity": "101000",
            "freeCollateral": "101000",
            "netDeposits": "100000",
            "positions": {}
        });
        assert!(matches!(
            parse_account(&flat),
            Ok((_, _, flat_pnl, flat_pos)) if flat_pnl == 0.0 && flat_pos.is_empty()
        ));
    }

    #[test]
    fn account_parse_rejects_unexpected_shape() {
        let v = serde_json::json!({"code": 403, "msg": "forbidden"});
        assert!(parse_account(&v).is_err());
    }

    #[test]
    fn account_parse_rejects_null_or_non_finite_balances() {
        for bad in [
            serde_json::Value::Null,
            serde_json::json!("NaN"),
            serde_json::json!("Infinity"),
            serde_json::json!("bad"),
        ] {
            let bad_eq = serde_json::json!({
                "equity": bad.clone(),
                "freeCollateral": "900",
                "positions": {}
            });
            assert!(
                parse_account(&bad_eq).is_err(),
                "bad equity must return Err: {bad}"
            );
            let bad_avail = serde_json::json!({
                "equity": "1000",
                "freeCollateral": bad.clone(),
                "positions": {}
            });
            assert!(
                parse_account(&bad_avail).is_err(),
                "bad freeCollateral must return Err: {bad}"
            );
        }
    }

    #[test]
    fn try_parse_position_falls_back_to_market_field() {
        let p = serde_json::json!({
            "market": "SOL-USD",
            "side": "LONG",
            "size": "1.5",
            "averageEntryPrice": "150",
            "markPx": "155",
            "unrealizedPnl": "7.5"
        });
        let pos = try_parse_position(&p).expect("parse").expect("some");
        assert_eq!(pos.symbol, "SOL-USD");
    }

    #[test]
    fn account_parse_rejects_unparseable_or_non_finite_position_size() {
        for bad_size in [
            serde_json::json!("NaN"),
            serde_json::json!("Infinity"),
            serde_json::json!("1,000"),
            serde_json::Value::Null,
        ] {
            let v = serde_json::json!({
                "equity": "1000",
                "freeCollateral": "900",
                "netDeposits": "1000",
                "positions": {
                    "1": {"marketDisplayName": "BTC-USD", "side": "LONG", "size": bad_size}
                }
            });
            assert!(
                parse_account(&v).is_err(),
                "bad position size must error instead of silently dropping position"
            );
        }
    }

    #[test]
    fn side_falls_back_to_size_sign() {
        assert_eq!(parse_side(&Value::Null, 1.5), "long");
        assert_eq!(parse_side(&Value::Null, -1.5), "short");
        assert_eq!(parse_side(&serde_json::json!("weird"), -1.0), "short");
    }

    use crate::bus::EventBus;
    use crate::reconcile::ReconcileState;
    use crate::store::orders::OrderStore;
    use crate::venues::arcus::sign::ArcusSigner;
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    #[test]
    fn cool_down_gate_blocks_then_lapses() {
        let a = ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-1".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(OrderStore::new()), Arc::new(ReconcileState::new())),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
        );
        assert!(a.check_cool().is_ok());
        a.cool_down
            .set_for_test(Some(Instant::now() + Duration::from_secs(120)), Some(429));
        let e = a.check_cool().unwrap_err();
        assert!(matches!(
            e,
            VenueError::RateLimited {
                code: Some(429),
                ..
            }
        ));
        assert!(e.to_string().contains("冷却"));
        a.cool_down
            .set_for_test(Some(Instant::now() + Duration::from_secs(120)), Some(503));
        let e5 = a.check_cool().unwrap_err();
        assert!(matches!(
            e5,
            VenueError::Rejected {
                code: Some(503),
                ..
            }
        ));
        assert!(e5.to_string().contains("服务异常"));
        a.cool_down
            .set_for_test(Some(Instant::now() - Duration::from_secs(1)), Some(429));
        assert!(a.check_cool().is_ok());
    }

    #[tokio::test]
    async fn await_ws_post_notes_cooldown_on_429_and_5xx() {
        let a = ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-ws-cd".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(OrderStore::new()), Arc::new(ReconcileState::new())),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
        );
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        a.ws_rpc.attach(tx);
        let waiter_429 = a.ws_rpc.enqueue("req-429".into(), "{}".into()).expect("enqueue");
        a.ws_rpc.resolve("req-429", serde_json::json!({"type": "error", "status": 429, "error": "rate limited"}));
        let err_429 = a.await_ws_post("placeOrder", waiter_429).await.unwrap_err();
        assert!(matches!(err_429, VenueError::RateLimited { code: Some(429), .. }));
        assert!(a.check_cool().is_err());

        a.cool_down
            .set_for_test(Some(Instant::now() - Duration::from_secs(1)), Some(429));
        let waiter_503 = a.ws_rpc.enqueue("req-503".into(), "{}".into()).expect("enqueue");
        a.ws_rpc.resolve("req-503", serde_json::json!({"type": "error", "status": 503, "error": "down"}));
        let err_503 = a.await_ws_post("placeOrder", waiter_503).await.unwrap_err();
        assert!(matches!(err_503, VenueError::UnknownOutcome(_)));
        assert!(a.check_cool().is_err());
    }

    #[test]
    fn rejected_snapshot_preserves_fill_derived_live_positions() {
        let live = Arc::new(RwLock::new(HashMap::new()));
        let reconcile = Arc::new(ReconcileState::new());
        let a = ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-arcus-stale".to_string(), EventBus::new(16), live.clone(), Arc::new(OrderStore::new()), reconcile.clone()),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
        );
        let fill_pos = LivePosition {
            symbol: "BTC-USD".into(),
            side: "long".into(),
            qty: 0.3,
            entry_price: 90000.0,
            mark_price: 90500.0,
            unrealized_pnl: 150.0,
            liquidation_price: None,
            margin_used: None,
            is_isolated: Some(false),
            leverage: Some(10.0),
            cum_funding_usd: None,
        };
        live.write().unwrap().insert(
            "acc-arcus-stale".to_string(),
            crate::core::types::AccountLive {
                account_id: "acc-arcus-stale".to_string(),
                adapter_id: "arcus".to_string(),
                wallet_key: None,
                status: "connected".to_string(),
                latency_ms: None,
                equity_usd: 10150.0,
                available_usd: Some(8000.0),
                pnl_usd: Some(150.0),
                currency: "USDG".to_string(),
                positions: vec![fill_pos],
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: now_ms(),
            },
        );
        let older = Instant::now();
        let newer = older + Duration::from_millis(50);
        reconcile.note_ws_position_snapshot("acc-arcus-stale", newer);

        let stale_snap = Snapshot {
            equity_usd: 10000.0,
            available_usd: Some(10000.0),
            pnl_usd: 0.0,
            positions: vec![],
        };
        a.running.store(true, Ordering::SeqCst);
        assert!(!a.apply_polled_snapshot(stale_snap, false, older));
        assert!(a.rest_ok.load(Ordering::SeqCst));
        assert!(a.last_rest_rtt.lock().unwrap().is_some());
        let map = live.read().unwrap();
        let entry = map.get("acc-arcus-stale").unwrap();
        assert_eq!(entry.positions.len(), 1);
        assert_eq!(entry.positions[0].symbol, "BTC-USD");
        assert!((entry.positions[0].qty - 0.3).abs() < 1e-12);
    }

    #[test]
    fn set_rest_error_and_ws_degraded_preserve_fill_derived_live_positions() {
        use crate::venues::common::AccountWsLifecycle as _;
        let live = Arc::new(RwLock::new(HashMap::new()));
        let a = ArcusAdapter::new(
            crate::venues::common::VenueBase::new("arcus", "acc-arcus-patch".to_string(), EventBus::new(16), live.clone(), Arc::new(OrderStore::new()), Arc::new(ReconcileState::new())),
            "0x1111111111111111111111111111111111111111".to_string(),
            Arc::new(ArcusSigner::from_seed(&[0x11; 32]).expect("keypair")),
        );
        a.running.store(true, Ordering::SeqCst);
        {
            let mut st = a.ws_state.lock().unwrap();
            st.on_connect(Instant::now());
            st.degraded = false;
        }
        live.write().unwrap().insert(
            "acc-arcus-patch".to_string(),
            crate::core::types::AccountLive {
                account_id: "acc-arcus-patch".to_string(),
                adapter_id: "arcus".to_string(),
                wallet_key: None,
                status: "connected".to_string(),
                latency_ms: Some(10),
                equity_usd: 10000.0,
                available_usd: Some(8000.0),
                pnl_usd: Some(50.0),
                currency: "USDG".to_string(),
                positions: vec![LivePosition {
                    symbol: "BTC-USD".into(),
                    side: "long".into(),
                    qty: 0.3,
                    entry_price: 90000.0,
                    mark_price: 90166.0,
                    unrealized_pnl: 50.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: Some(false),
                    leverage: Some(10.0),
                    cum_funding_usd: None,
                }],
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: now_ms(),
            },
        );
        *a.last_error.lock().unwrap() = Some("timeout".to_string());
        a.set_rest(false, None);
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-arcus-patch").unwrap();
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 0.3).abs() < 1e-12);
            assert_eq!(entry.error.as_deref(), Some("timeout"));
        }
        a.set_ws_degraded("WS 已断开");
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-arcus-patch").unwrap();
            assert!(entry.degraded);
            assert_eq!(entry.source, "rest");
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 0.3).abs() < 1e-12);
        }
    }

    #[test]
    fn is_timestamp_error_matches_expiry_and_skew_messages() {
        assert!(is_timestamp_error(r#"{"error":"TimestampExpired"}"#));
        assert!(is_timestamp_error(r#"{"error":"timestamp_expired"}"#));
        assert!(is_timestamp_error(r#"{"message":"Signature expired for request"}"#));
        assert!(is_timestamp_error(r#"{"error":"invalid timestamp"}"#));
        assert!(is_timestamp_error(r#"{"error":"clock skew too large"}"#));
        assert!(!is_timestamp_error(r#"{"error":"insufficient margin"}"#));
        assert!(!is_timestamp_error(r#"{"error":"ORDER_NOT_FOUND"}"#));
    }
}
