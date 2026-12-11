//! Ondo Perps authenticated REST client, balance/position parsers, fallback
//! reconciliation loop, and `PrivateVenue` implementation.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use deun_core::{
    LivePosition, Order, OrderInfo, OrderRequest, PrivateVenue, TradeInfo, VenueError, VenueResult,
};
use serde_json::Value;

use super::order::map_read_error;
use super::{ONDOPERPS_REST_URL, OndoPerpsAdapter, Snapshot};
use crate::common::{emit_account_live, f64_from};
use crate::transport::{http_error, send_read, send_write};

const POLL_INTERVAL: Duration = Duration::from_secs(1);
const HEALTHY_RECONCILE_INTERVAL: Duration = Duration::from_secs(20);

/// Parse an Ondo Perps balance object (shared by `GET /v1/perps/balance` and WS `balancePerps`).
/// Returns `(equity_usd, available_usd, pnl_usd)`.
pub(crate) fn parse_balance(v: &Value) -> Result<(f64, f64, f64), String> {
    if v.get("marginBalance").is_none() && v.get("walletBalance").is_none() {
        return Err("账户余额格式异常（缺少 marginBalance / walletBalance）".to_string());
    }
    let wallet = f64_from(&v["walletBalance"]);
    let unrealized = f64_from(&v["unrealizedPnl"]);
    let equity = if v.get("marginBalance").is_some() && !v["marginBalance"].is_null() {
        f64_from(&v["marginBalance"])
    } else {
        wallet + unrealized
    };
    let used_margin = f64_from(&v["usedMargin"]);
    let available = if v.get("availableMargin").is_some() && !v["availableMargin"].is_null() {
        f64_from(&v["availableMargin"])
    } else {
        (equity - used_margin).max(0.0)
    };
    Ok((equity, available, unrealized))
}

/// Parse one Ondo Perps position object (shared by `GET /v1/perps/positions` and WS `positionsPerps`).
pub(crate) fn parse_position(p: &Value) -> Option<LivePosition> {
    let raw_qty = f64_from(&p["netQuantity"]);
    if raw_qty == 0.0 {
        return None;
    }
    let symbol = p["market"].as_str().unwrap_or("").to_string();
    if symbol.is_empty() {
        return None;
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
    Some(LivePosition {
        symbol,
        side: side.to_string(),
        qty: raw_qty.abs(),
        entry_price: f64_from(&p["averageEntryPrice"]),
        mark_price: f64_from(&p["markPrice"]),
        unrealized_pnl: f64_from(&p["unrealizedPnl"]),
    })
}

/// Parse an array of Ondo Perps positions.
pub(crate) fn parse_positions(arr: &[Value]) -> Vec<LivePosition> {
    arr.iter().filter_map(parse_position).collect()
}

impl OndoPerpsAdapter {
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
            "USD".to_string(),
            snap.positions,
        );
    }

    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        self.rest_ok.store(ok, Ordering::SeqCst);
        *self.last_rest_rtt.lock().unwrap_or_else(|e| e.into_inner()) = rtt;
        self.publish_live();
    }

    pub(crate) fn check_cool(&self) -> VenueResult<()> {
        self.cool_down.check("Ondo Perps")
    }

    fn maybe_note_cooldown(&self, status: reqwest::StatusCode) {
        if status.as_u16() == 429 || status.is_server_error() {
            self.cool_down.note(Some(status.as_u16() as i64), 120);
            tracing::warn!(
                account = %self.account_id,
                status = status.as_u16(),
                "Ondo Perps cooldown triggered (120s)"
            );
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
            let resp = send_read(|| {
                let (ts, sig) = signer.sign_rest(super::sign::adjusted_now_ms(), "GET", &pq, "");
                self.http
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
            if !synced
                && let Some(d) = date_hdr {
                    super::sign::sync_clock_from_http_date(&d);
                }
            self.maybe_note_cooldown(status);
            return Ok((status, body));
        }
        unreachable!()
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
            reqwest::Method::POST => self.http.post(&url),
            reqwest::Method::DELETE => self.http.delete(&url),
            _ => self.http.request(method, &url),
        }
        .header("ONDO-KEY-ID", self.signer.api_key_id())
        .header("ONDO-TIMESTAMP", ts)
        .header("ONDO-SIGN", sig);
        if !body.is_empty() {
            req = req
                .header("Content-Type", "application/json")
                .body(body.to_string());
        }
        let resp = send_write(req)
            .await
            .map_err(|e| format!("Ondo Perps {path_and_query} 请求失败：{}", http_error(&e)))?;
        let date_hdr = resp
            .headers()
            .get(reqwest::header::DATE)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let status = resp.status();
        let resp_body = resp.text().await.unwrap_or_default();
        if !super::sign::sync_clock_from_error_msg(&resp_body)
            && let Some(d) = date_hdr {
                super::sign::sync_clock_from_http_date(&d);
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
        let positions = pos_res
            .as_array()
            .map(|arr| parse_positions(arr))
            .unwrap_or_default();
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
                tracing::warn!(account = %self.account_id, err = %e, "Ondo Perps REST account poll failed");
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
}

#[async_trait]
impl PrivateVenue for OndoPerpsAdapter {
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
        self.running.store(false, Ordering::SeqCst);
        self.wake.notify_waiters();
        self.stop.notify_waiters();
        Ok(())
    }

    async fn run(&self) {
        tokio::join!(self.rest_loop(), self.ws_loop());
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

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        self.open_orders_ondoperps().await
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

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.set_leverage_ondoperps(symbol, leverage).await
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

    async fn fetch_positions_rest(&self) -> VenueResult<Option<Vec<LivePosition>>> {
        self.fetch_account_state()
            .await
            .map(|s| Some(s.positions))
            .map_err(VenueError::transport)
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
}
