//! Shared venue formatting, timestamp, cool-down, private-WS health, and
//! outbound WS-RPC correlation helpers.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use deun_core::{AccountLive, LivePosition, PrivateEvent, VenueError, VenueResult};
use rust_decimal::Decimal;
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use crate::transport::ws::{WS_DEGRADED_AFTER, WS_SILENCE_DISCONNECT};

/// Current UTC unix timestamp in milliseconds.
pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Canonical account connection status string for `AccountLive::status`.
pub fn live_status(ok: bool, has_error: bool) -> &'static str {
    if ok {
        "connected"
    } else if has_error {
        "error"
    } else {
        "connecting"
    }
}

/// Format a `Decimal` without trailing zeros, `-0`, or scientific notation.
pub fn format_decimal(d: Decimal) -> String {
    let n = d.normalize();
    if n.is_zero() {
        return "0".to_string();
    }
    n.to_string()
}

/// Format a finite `f64` via `Decimal`, rejecting `NaN` and infinities.
pub fn format_f64_decimal(v: f64) -> Result<String, String> {
    if !v.is_finite() {
        return Err("数值必须为有限实数".to_string());
    }
    let d = Decimal::try_from(v).map_err(|e| format!("数值无法转换为十进制：{e}"))?;
    Ok(format_decimal(d))
}

/// Extract an id field that may be a JSON number or string without quotes.
pub fn id_str(v: &Value) -> String {
    v.as_u64()
        .map(|n| n.to_string())
        .or_else(|| v.as_i64().map(|n| n.to_string()))
        .unwrap_or_else(|| v.as_str().unwrap_or("").to_string())
}

/// Normalize a Unix timestamp (seconds, milliseconds, or microseconds) to ms.
pub fn to_ms(ts: i64) -> i64 {
    if ts > 100_000_000_000_000 {
        ts / 1000
    } else if ts > 100_000_000_000 {
        ts
    } else {
        ts * 1000
    }
}

/// Shared 418/429/5xx cool-down gate for REST-polled venues.
#[derive(Default)]
pub struct CoolDown {
    state: Mutex<Option<(Instant, Option<i64>)>>,
}

impl CoolDown {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn note(&self, code: Option<i64>, secs: u64) {
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) =
            Some((Instant::now() + Duration::from_secs(secs), code));
    }

    pub fn check(&self, venue_name: &str) -> VenueResult<()> {
        let entry = *self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((until, code)) = entry
            && Instant::now() < until
        {
            let msg = match code {
                Some(418) => format!("{venue_name} 触发 IP 限流（418），冷却中，请 2 分钟后再试"),
                Some(429) => format!("{venue_name} 触发限流，冷却中，请 2 分钟后再试"),
                _ => format!("{venue_name} 服务异常，冷却中，请 2 分钟后再试"),
            };
            if matches!(code, Some(418) | Some(429)) {
                return Err(VenueError::RateLimited { code, msg });
            }
            return Err(VenueError::rejected_with(code, deun_core::RejectReason::Unknown, msg));
        }
        Ok(())
    }
}

/// Per-connection timestamps for private account WebSockets.
#[derive(Clone, Copy, Debug)]
pub struct AccountWsSession {
    pub connected_at: Instant,
    pub last_frame: Option<Instant>,
    pub first_frame_ms: Option<u128>,
}

/// Shared private account WebSocket health state machine.
pub struct AccountWsState {
    pub session: Option<AccountWsSession>,
    pub degraded: bool,
    pub degraded_after: Duration,
    pub silence_disconnect: Duration,
}

impl Default for AccountWsState {
    fn default() -> Self {
        Self::new(WS_DEGRADED_AFTER, WS_SILENCE_DISCONNECT)
    }
}

impl AccountWsState {
    pub fn new(degraded_after: Duration, silence_disconnect: Duration) -> Self {
        Self {
            session: None,
            degraded: true,
            degraded_after,
            silence_disconnect,
        }
    }

    pub fn on_connect(&mut self, now: Instant) {
        self.session = Some(AccountWsSession {
            connected_at: now,
            last_frame: None,
            first_frame_ms: None,
        });
    }

    pub fn on_frame(&mut self, now: Instant) {
        match &mut self.session {
            Some(s) => s.last_frame = Some(now),
            None => {
                self.session = Some(AccountWsSession {
                    connected_at: now,
                    last_frame: Some(now),
                    first_frame_ms: None,
                });
            }
        }
        self.degraded = false;
    }

    pub fn on_disconnect(&mut self) {
        self.session = None;
        self.degraded = true;
    }

    pub fn is_degraded_at(&self, now: Instant) -> bool {
        let Some(s) = self.session else {
            return true;
        };
        match s.last_frame {
            Some(t) => now.saturating_duration_since(t) >= self.degraded_after,
            None => true,
        }
    }

    pub fn is_zombie_at(&self, now: Instant) -> bool {
        let Some(s) = self.session else {
            return false;
        };
        let anchor = s.last_frame.unwrap_or(s.connected_at);
        now.saturating_duration_since(anchor) >= self.silence_disconnect
    }

    pub fn is_healthy(&self) -> bool {
        !self.degraded && self.session.is_some()
    }
}

/// Shared outbound RPC hub for sending signed write frames over a private WS
/// and awaiting correlated responses by request `id`.
#[derive(Default)]
pub struct WsRpcHub {
    tx: Mutex<Option<mpsc::UnboundedSender<String>>>,
    pending: Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>,
}

#[derive(Debug, Clone)]
pub enum WsRpcErr {
    NotConnected,
    Timeout,
    Disconnected(String),
}

impl WsRpcHub {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn attach(&self, tx: mpsc::UnboundedSender<String>) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
    }

    pub fn detach(&self, reason: &str) {
        *self.tx.lock().unwrap_or_else(|e| e.into_inner()) = None;
        let mut map = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        for (_, waiter) in map.drain() {
            let _ = waiter.send(Err(reason.to_string()));
        }
    }

    pub fn is_connected(&self) -> bool {
        self.tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|t| !t.is_closed())
    }

    pub fn resolve(&self, id: &str, payload: Value) -> bool {
        let waiter = self
            .pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
        if let Some(w) = waiter {
            let _ = w.send(Ok(payload));
            true
        } else {
            false
        }
    }

    pub async fn call(
        &self,
        id: String,
        frame: String,
        timeout: Duration,
    ) -> Result<Value, WsRpcErr> {
        let tx = {
            let guard = self.tx.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        let Some(tx) = tx else {
            return Err(WsRpcErr::NotConnected);
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id.clone(), resp_tx);
        if tx.send(frame).is_err() {
            self.pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&id);
            return Err(WsRpcErr::NotConnected);
        }
        match tokio::time::timeout(timeout, resp_rx).await {
            Ok(Ok(Ok(val))) => Ok(val),
            Ok(Ok(Err(reason))) => Err(WsRpcErr::Disconnected(reason)),
            Ok(Err(_)) => Err(WsRpcErr::Disconnected("WS RPC 通道已关闭".to_string())),
            Err(_) => {
                self.pending
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&id);
                Err(WsRpcErr::Timeout)
            }
        }
    }
}

/// Measured REST round-trip latency in milliseconds.
pub fn latency_ms_from(last_rest_rtt: &Mutex<Option<Duration>>) -> Option<u64> {
    last_rest_rtt
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .map(|r| r.as_millis() as u64)
}

/// Record REST health + optional RTT measurement.
pub fn record_rest_state(
    rest_ok: &AtomicBool,
    last_rest_rtt: &Mutex<Option<Duration>>,
    ok: bool,
    rtt: Option<Duration>,
) {
    rest_ok.store(ok, Ordering::SeqCst);
    if let Some(r) = rtt {
        *last_rest_rtt.lock().unwrap_or_else(|e| e.into_inner()) = Some(r);
    }
}

/// Assemble and emit a standard [`PrivateEvent::AccountUpdated`] snapshot
/// without depending on any upper-layer `EventBus` or store.
#[allow(clippy::too_many_arguments)]
pub fn emit_account_live(
    events_tx: &mpsc::UnboundedSender<PrivateEvent>,
    ws_state: &Mutex<AccountWsState>,
    rest_ok: &AtomicBool,
    last_error: &Mutex<Option<String>>,
    last_rest_rtt: &Mutex<Option<Duration>>,
    account_id: &str,
    adapter_id: &str,
    wallet_key: Option<String>,
    equity_usd: f64,
    available_usd: Option<f64>,
    pnl_usd: Option<f64>,
    currency: String,
    positions: Vec<LivePosition>,
) -> AccountLive {
    let (ws_healthy, degraded) = {
        let st = ws_state.lock().unwrap_or_else(|e| e.into_inner());
        (st.is_healthy(), st.degraded)
    };
    let ok = rest_ok.load(Ordering::SeqCst) || ws_healthy;
    let error = last_error.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let live = AccountLive {
        account_id: account_id.to_string(),
        adapter_id: adapter_id.to_string(),
        wallet_key,
        status: live_status(ok, error.is_some()).to_string(),
        latency_ms: latency_ms_from(last_rest_rtt),
        equity_usd,
        available_usd,
        pnl_usd,
        currency,
        positions,
        error,
        source: if ws_healthy { "ws" } else { "rest" }.to_string(),
        degraded,
        ts: now_ms(),
    };
    let _ = events_tx.send(PrivateEvent::AccountUpdated(live.clone()));
    live
}

/// Parse a JSON number or numeric string as `f64`, defaulting to `0.0`.
pub fn f64_from(v: &Value) -> f64 {
    match v {
        Value::Number(n) => n.as_f64().unwrap_or(0.0),
        Value::String(s) => s.trim().parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    }
}

/// Extract a required non-empty string field from a credential JSON map.
pub fn require_str(
    creds: &serde_json::Map<String, Value>,
    key: &str,
    label: &str,
) -> Result<String, String> {
    creds
        .get(key)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("缺少必填项：{label}"))
}

/// Mask a wallet address or API key for display (first 6 + `...` + last 4).
pub fn mask_address(raw: &str) -> String {
    let s = raw.trim();
    let chars: Vec<char> = s.chars().collect();
    if chars.len() <= 12 {
        return s.to_string();
    }
    let head: String = chars[..6].iter().collect();
    let tail: String = chars[chars.len() - 4..].iter().collect();
    format!("{head}...{tail}")
}

/// Validate a 0x-prefixed 40-hex-char EVM address from a credential JSON value.
pub fn valid_evm_address(creds: &Value, key: &str, label: &str) -> Result<String, String> {
    let raw = creds
        .get(key)
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("缺少必填项：{label}"))?;
    let hex_part = raw
        .strip_prefix("0x")
        .or_else(|| raw.strip_prefix("0X"))
        .ok_or_else(|| format!("{label}须以 0x 开头"))?;
    if hex_part.len() != 40 || !hex_part.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(format!("{label}格式无效（应为 42 位 0x 十六进制地址）"));
    }
    Ok(raw.to_lowercase())
}

/// Parse an optional JSON number or numeric string as finite `f64`.
pub fn opt_f64(v: &Value) -> Option<f64> {
    let x = match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }?;
    x.is_finite().then_some(x)
}

/// Extract a finite `f64` field from a JSON object.
pub fn num_field(v: &Value, key: &str) -> Option<f64> {
    v.get(key).and_then(opt_f64)
}

/// Extract a non-empty `&str` field from a JSON object.
pub fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key)
        .and_then(|s| s.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::dec;

    #[test]
    fn format_decimal_and_f64_are_clean() {
        assert_eq!(format_decimal(dec!(90000.000)), "90000");
        assert_eq!(format_decimal(dec!(-0.000)), "0");
        assert_eq!(format_f64_decimal(0.00001).unwrap(), "0.00001");
        assert!(format_f64_decimal(f64::NAN).is_err());
    }

    #[test]
    fn account_ws_state_tracks_degraded_and_zombie() {
        let mut st = AccountWsState::new(Duration::from_secs(10), Duration::from_secs(60));
        let t0 = Instant::now();
        assert!(st.degraded);
        assert!(st.is_degraded_at(t0));

        st.on_connect(t0);
        assert!(st.degraded, "awaiting first frame stays degraded");

        let was_degraded_first = st.degraded;
        st.on_frame(t0 + Duration::from_secs(1));
        assert!(was_degraded_first, "first frame triggers recovery once");
        assert!(!st.degraded);
        assert!(st.is_healthy());

        let was_degraded_second = st.degraded;
        st.on_frame(t0 + Duration::from_secs(2));
        assert!(!was_degraded_second, "subsequent frames must not re-trigger recovery");
        assert!(st.is_healthy());

        assert!(!st.is_degraded_at(t0 + Duration::from_secs(11)));
        assert!(st.is_degraded_at(t0 + Duration::from_secs(12)));
        assert!(st.is_zombie_at(t0 + Duration::from_secs(62)));

        st.on_disconnect();
        assert!(st.degraded);
        assert!(!st.is_healthy());
    }

    #[tokio::test]
    async fn ws_rpc_hub_resolves_and_detaches() {
        let hub = WsRpcHub::new();
        assert!(matches!(
            hub.call("1".into(), "{}".into(), Duration::from_millis(20))
                .await,
            Err(WsRpcErr::NotConnected)
        ));
        let (tx, mut rx) = mpsc::unbounded_channel();
        hub.attach(tx);
        let reader = tokio::spawn(async move {
            let sent = rx.recv().await.unwrap();
            assert_eq!(sent, r#"{"id":1}"#);
        });
        let call_fut = hub.call("1".into(), r#"{"id":1}"#.into(), Duration::from_secs(1));
        let resolve_fut = async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(hub.resolve("1", serde_json::json!({"ok": true})));
        };
        let (res, _) = tokio::join!(call_fut, resolve_fut);
        reader.await.unwrap();
        assert_eq!(res.unwrap()["ok"], true);
        hub.detach("closed");
        assert!(!hub.is_connected());
    }
}
