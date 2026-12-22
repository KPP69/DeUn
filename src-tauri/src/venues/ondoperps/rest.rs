//! Ondo Perps authenticated REST client, balance/position parsers, fallback
//! reconciliation loop, and `ExchangeAdapter` implementation.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;

use super::order::map_read_error;
use super::{OndoPerpsAdapter, Snapshot, ONDOPERPS_REST_URL};
use crate::core::error::{VenueError, VenueResult};
use crate::core::types::{LivePosition, Order, OrderInfo, OrderRequest, TradeInfo};
use crate::core::util::{f64_from, parse_finite_f64};
use crate::venues::ExchangeAdapter;

const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Parse an Ondo Perps balance object (shared by `GET /v1/perps/balance` and WS `balancePerps`).
/// Returns `(equity_usd, available_usd, pnl_usd)`.
pub(crate) fn parse_balance(v: &Value) -> Result<(f64, f64, f64), String> {
    let parse_opt_finite = |field: &str| -> Result<Option<f64>, String> {
        match v.get(field) {
            Some(val) if !val.is_null() => parse_finite_f64(val)
                .map(Some)
                .ok_or_else(|| format!("Ondo Perps 账户余额字段格式异常：{field}={val}")),
            _ => Ok(None),
        }
    };
    let margin_balance = parse_opt_finite("marginBalance")?;
    let wallet_balance = parse_opt_finite("walletBalance")?;
    if margin_balance.is_none() && wallet_balance.is_none() {
        return Err("账户余额格式异常（缺少 marginBalance / walletBalance）".to_string());
    }
    let wallet = wallet_balance.unwrap_or(0.0);
    let unrealized = parse_opt_finite("unrealizedPnl")?.unwrap_or(0.0);
    let equity = margin_balance.unwrap_or(wallet + unrealized);
    let used_margin = match parse_opt_finite("usedMargin")? {
        Some(v) => v,
        None => parse_opt_finite("marginUsed")?.unwrap_or(0.0),
    };
    let available =
        parse_opt_finite("availableMargin")?.unwrap_or_else(|| (equity - used_margin).max(0.0));
    // AccountPage aggregates unrealized PnL across venues (never historical realizedPnl).
    Ok((equity, available, unrealized))
}

/// Strictly parse one Ondo Perps position object: returns `Err` when `netQuantity`
/// is non-finite or unparseable so a corrupt payload never silently drops a live position.
pub(crate) fn try_parse_position(p: &Value) -> Result<Option<LivePosition>, String> {
    let Some(raw_qty) = parse_finite_f64(&p["netQuantity"]) else {
        return Err(format!(
            "Ondo Perps 持仓数量格式异常：netQuantity={}",
            p["netQuantity"]
        ));
    };
    if raw_qty == 0.0 {
        return Ok(None);
    }
    let symbol = p["market"].as_str().unwrap_or("").to_string();
    if symbol.trim().is_empty() {
        return Err(format!(
            "Ondo Perps 非零持仓缺少有效 market 字段：netQuantity={raw_qty} market={}",
            p["market"]
        ));
    }
    let side = match p["direction"].as_str().map(|s| s.to_ascii_lowercase()) {
        Some(s) if s == "long" => "long",
        Some(s) if s == "short" => "short",
        _ => {
            if raw_qty >= 0.0 {
                "long"
            } else {
                "short"
            }
        }
    };
    let liq_px = crate::core::market::opt_f64(&p["liquidationPrice"]).filter(|v| *v > 0.0);
    let margin_used = crate::core::market::opt_f64(&p["marginUsed"])
        .or_else(|| crate::core::market::opt_f64(&p["usedMargin"]))
        .or_else(|| crate::core::market::opt_f64(&p["initialMargin"]))
        .filter(|v| *v >= 0.0);
    let is_isolated = p["marginMode"]
        .as_str()
        .map(|m| m.eq_ignore_ascii_case("ISOLATED"));
    let leverage = crate::core::market::opt_f64(&p["leverage"]).filter(|v| *v > 0.0);
    let cum_funding_usd = crate::core::market::opt_f64(&p["netFundingSinceNeutral"]);
    Ok(Some(LivePosition {
        symbol,
        side: side.to_string(),
        qty: raw_qty.abs(),
        entry_price: f64_from(&p["averageEntryPrice"]),
        mark_price: f64_from(&p["markPrice"]),
        unrealized_pnl: f64_from(&p["unrealizedPnl"]),
        liquidation_price: liq_px,
        margin_used,
        is_isolated,
        leverage,
        cum_funding_usd,
    }))
}

/// Parse one Ondo Perps position object (shared by `GET /v1/perps/positions` and WS `positionsPerps`).
pub(crate) fn parse_position(p: &Value) -> Option<LivePosition> {
    try_parse_position(p).ok().flatten()
}

/// Strictly parse `/v1/perps/positions` JSON: requires a JSON array and valid finite position sizes.
pub(crate) fn parse_positions_response(v: &Value) -> Result<Vec<LivePosition>, String> {
    let arr = v
        .as_array()
        .ok_or_else(|| "Ondo Perps 持仓响应格式异常（非数组）".to_string())?;
    let mut out = Vec::with_capacity(arr.len());
    for p in arr {
        if let Some(pos) = try_parse_position(p)? {
            out.push(pos);
        }
    }
    Ok(out)
}

/// Parse an array of Ondo Perps positions.
#[cfg(test)]
pub(crate) fn parse_positions(arr: &[Value]) -> Vec<LivePosition> {
    arr.iter().filter_map(parse_position).collect()
}

impl OndoPerpsAdapter {
    pub(crate) fn publish_live(&self, _source: &str) {
        let snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner()).clone();
        self.base.publish_ws_or_rest_live(crate::venues::common::LiveSnapshotPayload {
            equity_usd: snap.equity_usd,
            available_usd: Some(snap.available_usd),
            pnl_usd: Some(snap.pnl_usd),
            currency: "USD".to_string(),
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

    pub(crate) fn check_cool(&self) -> VenueResult<()> {
        self.cool_down.check("Ondo Perps")
    }

    fn maybe_note_cooldown(&self, status: reqwest::StatusCode) {
        if status.as_u16() == 429 || status.is_server_error() {
            self.cool_down.note(Some(status.as_u16() as i64), 120);
            let msg = if status.as_u16() == 429 {
                "Ondo Perps 触发限流（429），已冷却 2 分钟".to_string()
            } else {
                format!(
                    "Ondo Perps 服务异常（HTTP {}），已冷却 2 分钟",
                    status.as_u16()
                )
            };
            self.log("error", msg);
        }
    }

    /// Execute one signed GET request against Ondo Perps REST API.
    /// Automatically calibrates clock offset from HTTP `Date` or `timestamp_too_far`
    /// error payloads and retries once on clock skew.
    pub(crate) async fn signed_get_raw(
        &self,
        path_and_query: &str,
    ) -> Result<(reqwest::StatusCode, String), String> {
        let url = format!("{ONDOPERPS_REST_URL}{path_and_query}");
        for attempt in 0..2 {
            let signer = self.signer.clone();
            let pq = path_and_query.to_string();
            let resp = crate::net::send_read(|| {
                let (ts, sig) = signer.sign_rest(super::sign::adjusted_now_ms(), "GET", &pq, "");
                self.http()
                    .get(&url)
                    .header("ONDO-KEY-ID", signer.api_key_id())
                    .header("ONDO-TIMESTAMP", ts)
                    .header("ONDO-SIGN", sig)
            })
            .await
            .map_err(|e| format!("Ondo Perps {path_and_query} 请求失败：{e}"))?;
            let date_hdr = resp
                .headers()
                .get(reqwest::header::DATE)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            let synced = super::sign::sync_clock_from_error_msg(&body);
            if synced && attempt == 0 {
                continue;
            }
            if !synced {
                if let Some(d) = date_hdr {
                    super::sign::sync_clock_from_http_date(&d);
                }
            }
            self.maybe_note_cooldown(status);
            return Ok((status, body));
        }
        Err(format!("Ondo Perps {path_and_query} 时钟同步重试后仍失败"))
    }

    /// Execute one signed GET and unwrap `{"success": true, "result": ...}`.
    pub(crate) async fn signed_get_result(&self, path_and_query: &str) -> VenueResult<Value> {
        let (status, body) = self
            .signed_get_raw(path_and_query)
            .await
            .map_err(VenueError::transport)?;
        if !status.is_success() {
            return Err(map_read_error(status, &body));
        }
        let v: Value = serde_json::from_str(&body).map_err(|e| {
            VenueError::transport(format!("Ondo Perps {path_and_query} 响应解析失败：{e}"))
        })?;
        if v.get("success").and_then(|s| s.as_bool()) == Some(false) {
            return Err(map_read_error(status, &body));
        }
        Ok(v.get("result").cloned().unwrap_or(Value::Null))
    }

    /// Execute one signed POST / DELETE request against Ondo Perps REST API.
    /// Core Rule #1: strictly ONE-SHOT (never retries writes). If the venue
    /// returns a clock-skew error, calibrates `CLOCK_OFFSET_MS` for subsequent
    /// requests and returns the raw response for `execution/` to handle.
    pub(crate) async fn signed_write_raw(
        &self,
        method: reqwest::Method,
        path_and_query: &str,
        body: &str,
    ) -> Result<(reqwest::StatusCode, String), String> {
        let url = format!("{ONDOPERPS_REST_URL}{path_and_query}");
        let method_str = method.as_str();
        let (ts, sig) = self.signer.sign_rest(
            super::sign::adjusted_now_ms(),
            method_str,
            path_and_query,
            body,
        );
        let mut req = match method {
            reqwest::Method::POST => self.http().post(&url),
            reqwest::Method::DELETE => self.http().delete(&url),
            _ => self.http().request(method, &url),
        }
        .header("ONDO-KEY-ID", self.signer.api_key_id())
        .header("ONDO-TIMESTAMP", ts)
        .header("ONDO-SIGN", sig);
        if !body.is_empty() {
            req = req
                .header("Content-Type", "application/json")
                .body(body.to_string());
        }
        let resp = crate::net::send_write(req)
            .await
            .map_err(|e| format!("Ondo Perps {path_and_query} 请求失败：{}", crate::net::http_error(&e)))?;
        let date_hdr = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let status = resp.status();
        let resp_body = resp.text().await.map_err(|e| {
            format!(
                "Ondo Perps {path_and_query} 读取响应体失败：{}",
                crate::net::http_error(&e)
            )
        })?;
        let synced_from_err = super::sign::sync_clock_from_error_msg(&resp_body);
        if !synced_from_err {
            if let Some(d) = date_hdr {
                super::sign::sync_clock_from_http_date(&d);
            }
        }
        self.maybe_note_cooldown(status);
        Ok((status, resp_body))
    }

    /// Fetch authoritative account balance + positions via REST concurrently.
    pub(crate) async fn fetch_account_state(&self) -> Result<Snapshot, String> {
        let (bal_res, pos_res) = tokio::try_join!(
            self.signed_get_result("/v1/perps/balance"),
            self.signed_get_result("/v1/perps/positions"),
        )
        .map_err(|e| e.to_string())?;
        let (equity_usd, available_usd, pnl_usd) = parse_balance(&bal_res)?;
        let positions = parse_positions_response(&pos_res)?;
        Ok(Snapshot {
            equity_usd,
            available_usd,
            pnl_usd,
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
                available_usd: Some(snap.available_usd),
                pnl_usd: Some(snap.pnl_usd),
                currency: "USD".to_string(),
                positions: snap.positions.clone(),
                source: if ws_healthy { "ws" } else { "rest" }.to_string(),
                degraded,
                error: None,
                ts: crate::core::util::now_ms(),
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

#[async_trait]
impl ExchangeAdapter for OndoPerpsAdapter {
    fn id(&self) -> &str {
        &self.id
    }

    fn name(&self) -> &str {
        "Ondo Perps"
    }

    async fn connect(&self) -> VenueResult<()> {
        self.running.store(true, Ordering::SeqCst);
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
        self.open_orders_ondoperps().await
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        self.place_order_ondoperps(req).await
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        self.cancel_order_ondoperps(order_id, symbol).await
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        self.query_order_by_cloid_ondoperps(cloid).await
    }

    async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_id_ondoperps(&oid.to_string()).await
    }

    async fn query_fills(&self, _account_id: &str, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.query_fills_ondoperps(cloid).await
    }

    async fn query_funding_payments(
        &self,
        _account_id: &str,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<crate::core::types::FundingPayment>> {
        self.query_funding_payments_ondoperps(symbol, since_ms).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.set_leverage_ondoperps(symbol, leverage).await
    }

    async fn run(&self) {
        tokio::join!(self.rest_loop(), self.ws_loop());
    }

    fn supports_ws_trading(&self) -> bool {
        false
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

    async fn fetch_positions_rest(&self) -> Result<Option<Vec<LivePosition>>, String> {
        self.fetch_account_state().await.map(|s| Some(s.positions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_balance_rest_and_ws_shapes() {
        let rest_bal = serde_json::json!({
            "walletBalance": "5000.00",
            "realizedPnl": "250.00",
            "unrealizedPnl": "-50.00",
            "marginBalance": "4950.00",
            "usedMargin": "1125.00",
            "availableMargin": "3825.00",
            "totalPnL": "200.00"
        });
        assert_eq!(parse_balance(&rest_bal).unwrap(), (4950.0, 3825.0, -50.0));

        // WS balancePerps may omit availableMargin & totalPnL.
        let ws_bal = serde_json::json!({
            "walletBalance": "5000.00",
            "realizedPnl": "250.00",
            "unrealizedPnl": "-50.00",
            "marginBalance": "4950.00",
            "usedMargin": "1125.00"
        });
        assert_eq!(parse_balance(&ws_bal).unwrap(), (4950.0, 3825.0, -50.0));
    }

    #[test]
    fn parse_balance_rejects_non_finite_and_malformed_fields() {
        let fields = [
            "marginBalance",
            "walletBalance",
            "availableMargin",
            "unrealizedPnl",
            "usedMargin",
        ];
        for field in fields {
            for bad in [
                serde_json::json!("NaN"),
                serde_json::json!("Infinity"),
                serde_json::json!("-Infinity"),
                serde_json::json!("inf"),
                serde_json::json!("not-a-number"),
                serde_json::json!("1,000"),
            ] {
                let mut obj = serde_json::json!({
                    "walletBalance": "5000.00",
                    "unrealizedPnl": "-50.00",
                    "marginBalance": "4950.00",
                    "usedMargin": "1125.00",
                    "availableMargin": "3825.00",
                });
                obj[field] = bad.clone();
                assert!(
                    parse_balance(&obj).is_err(),
                    "expected Err for {field}={bad}"
                );
            }
        }
        // Valid fallback when optional fields are missing or null.
        let fallback = serde_json::json!({
            "walletBalance": "5000.00",
            "marginBalance": null,
            "availableMargin": null,
            "unrealizedPnl": null,
            "usedMargin": null,
        });
        assert_eq!(parse_balance(&fallback).unwrap(), (5000.0, 5000.0, 0.0));
        // Both marginBalance and walletBalance missing/null -> Err.
        let both_missing = serde_json::json!({
            "marginBalance": null,
            "walletBalance": null,
        });
        assert!(parse_balance(&both_missing).is_err());
    }

    #[test]
    fn parses_positions_and_filters_zero() {
        let arr = vec![
            serde_json::json!({
                "market": "AAPL-USD.P",
                "direction": "long",
                "netQuantity": "10.00",
                "averageEntryPrice": "225.00",
                "markPrice": "227.50",
                "unrealizedPnl": "25.00"
            }),
            serde_json::json!({
                "market": "NVDA-USD.P",
                "direction": "short",
                "netQuantity": "0.00",
                "averageEntryPrice": "130.00",
                "markPrice": "130.00",
                "unrealizedPnl": "0.00"
            }),
        ];
        let pos = parse_positions(&arr);
        assert_eq!(pos.len(), 1);
        assert_eq!(pos[0].symbol, "AAPL-USD.P");
        assert_eq!(pos[0].side, "long");
        assert_eq!(pos[0].qty, 10.0);
        assert_eq!(pos[0].entry_price, 225.0);
        assert_eq!(pos[0].mark_price, 227.5);
        assert_eq!(pos[0].unrealized_pnl, 25.0);
    }

    #[test]
    fn positions_response_rejects_non_array_and_bad_sizes() {
        assert!(parse_positions_response(&serde_json::json!({"error": "bad"})).is_err());
        assert!(parse_positions_response(&serde_json::Value::Null).is_err());
        for bad_qty in [
            serde_json::json!("NaN"),
            serde_json::json!("Infinity"),
            serde_json::json!("1,000"),
            serde_json::Value::Null,
        ] {
            let arr = serde_json::json!([{
                "market": "AAPL-USD.P",
                "direction": "long",
                "netQuantity": bad_qty
            }]);
            assert!(
                parse_positions_response(&arr).is_err(),
                "invalid netQuantity must return Err instead of dropping position"
            );
        }
    }

    #[test]
    fn rejected_snapshot_preserves_fill_derived_live_positions() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        let signer = Arc::new(
            super::super::sign::OndoPerpsSigner::new("ondoKeyId_t", "ondoApiSecret_s").unwrap(),
        );
        let live = Arc::new(RwLock::new(HashMap::new()));
        let reconcile = Arc::new(crate::reconcile::ReconcileState::new());
        let adapter = OndoPerpsAdapter::new(
            crate::venues::common::VenueBase::new("ondoperps", "acc-ondo-stale".into(), crate::bus::EventBus::new(16), live.clone(), Arc::new(crate::store::orders::OrderStore::new()), reconcile.clone()),
            signer,
        );
        live.write().unwrap().insert(
            "acc-ondo-stale".to_string(),
            crate::core::types::AccountLive {
                available_usd: Some(4000.0),
                pnl_usd: Some(50.0),
                source: "ws".to_string(),
                ts: crate::core::util::now_ms(),
                ..crate::venues::common::test_support::test_live(
                    "acc-ondo-stale",
                    "ondoperps",
                    "USD",
                    5000.0,
                    vec![LivePosition {
                        is_isolated: Some(false),
                        leverage: Some(5.0),
                        ..crate::venues::common::test_support::test_pos(
                            "AAPL-USD.P", "long", 4.0, 225.0, 227.5,
                        )
                    }],
                )
            },
        );
        let older = Instant::now();
        let newer = older + Duration::from_millis(50);
        reconcile.note_ws_position_snapshot("acc-ondo-stale", newer);

        let stale_snap = Snapshot {
            equity_usd: 4950.0,
            available_usd: 4950.0,
            pnl_usd: 0.0,
            positions: vec![],
        };
        adapter.running.store(true, Ordering::SeqCst);
        assert!(!adapter.apply_polled_snapshot(stale_snap, false, older));
        assert!(adapter.rest_ok.load(Ordering::SeqCst));
        assert!(adapter.last_rest_rtt.lock().unwrap().is_some());
        let map = live.read().unwrap();
        let entry = map.get("acc-ondo-stale").unwrap();
        assert_eq!(entry.positions.len(), 1);
        assert_eq!(entry.positions[0].symbol, "AAPL-USD.P");
        assert!((entry.positions[0].qty - 4.0).abs() < 1e-12);
    }

    #[test]
    fn set_rest_error_and_ws_degraded_preserve_fill_derived_live_positions() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::venues::common::AccountWsLifecycle as _;
        let signer = Arc::new(
            super::super::sign::OndoPerpsSigner::new("ondoKeyId_t", "ondoApiSecret_s").unwrap(),
        );
        let live = Arc::new(RwLock::new(HashMap::new()));
        let adapter = OndoPerpsAdapter::new(
            crate::venues::common::VenueBase::new("ondoperps", "acc-ondo-patch".into(), crate::venues::common::test_support::test_bus(), live.clone(), crate::venues::common::test_support::test_orders(), Arc::new(crate::reconcile::ReconcileState::new())),
            signer,
        );
        adapter.running.store(true, Ordering::SeqCst);
        {
            let mut st = adapter.ws_state.lock().unwrap();
            st.on_connect(Instant::now());
            st.degraded = false;
        }
        live.write().unwrap().insert(
            "acc-ondo-patch".to_string(),
            crate::core::types::AccountLive {
                latency_ms: Some(15),
                available_usd: Some(4000.0),
                pnl_usd: Some(50.0),
                source: "ws".to_string(),
                ts: crate::core::util::now_ms(),
                ..crate::venues::common::test_support::test_live(
                    "acc-ondo-patch",
                    "ondoperps",
                    "USD",
                    5000.0,
                    vec![LivePosition {
                        is_isolated: Some(false),
                        leverage: Some(5.0),
                        ..crate::venues::common::test_support::test_pos(
                            "AAPL-USD.P", "long", 4.0, 225.0, 227.5,
                        )
                    }],
                )
            },
        );
        *adapter.last_error.lock().unwrap() = Some("timeout".to_string());
        adapter.set_rest(false, None);
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-ondo-patch").unwrap();
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 4.0).abs() < 1e-12);
            assert_eq!(entry.error.as_deref(), Some("timeout"));
        }
        adapter.set_ws_degraded("WS 已断开");
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-ondo-patch").unwrap();
            assert!(entry.degraded);
            assert_eq!(entry.source, "rest");
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 4.0).abs() < 1e-12);
        }
    }
}
