//! Shared venue formatting, parsing, and cool-down helpers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};

use rust_decimal::Decimal;
use serde_json::Value;

use crate::core::error::{VenueError, VenueResult};

/// Format a `Decimal` as a plain decimal string: strips trailing zeros,
/// normalizes `-0` to `"0"`, and never emits scientific notation.
pub fn format_decimal(d: Decimal) -> String {
    let n = d.normalize();
    if n.is_zero() {
        return "0".to_string();
    }
    n.to_string()
}

/// An id field that may be a JSON number or string on the wire (`orderId`,
/// `order_index`, `tradeId`, `id`): render without quotes.
pub(crate) fn id_str(v: &Value) -> String {
    v.as_u64()
        .map(|n| n.to_string())
        .or_else(|| v.as_i64().map(|n| n.to_string()))
        .unwrap_or_else(|| v.as_str().unwrap_or("").to_string())
}

/// Normalize a Unix timestamp (seconds, milliseconds, microseconds, or nanoseconds) to ms.
pub(crate) fn to_ms(ts: i64) -> i64 {
    if ts > 100_000_000_000_000_000 {
        ts / 1_000_000
    } else if ts > 100_000_000_000_000 {
        ts / 1_000
    } else if ts > 100_000_000_000 {
        ts
    } else {
        ts * 1_000
    }
}

/// First `max_chars` characters of a response body (UTF-8 char-boundary safe, zero allocation).
pub(crate) fn body_snippet(text: &str, max_chars: usize) -> &str {
    match text.char_indices().nth(max_chars) {
        Some((i, _)) => &text[..i],
        None => text,
    }
}

/// Sanitize an HTTP error response body for logs and error messages:
/// - If trimmed body starts with `<` (HTML error page), strip HTML tags and collapse whitespace.
/// - Always redact URL query strings/credentials via `crate::net::redact_url_query`.
/// - Truncate cleanly to `max_chars` Unicode scalar values.
pub(crate) fn sanitize_http_error_body(body: &str, max_chars: usize) -> String {
    let trimmed = body.trim();
    if trimmed.is_empty() || max_chars == 0 {
        return String::new();
    }
    let cleaned = if trimmed.starts_with('<') {
        let mut stripped = String::with_capacity(trimmed.len());
        let mut in_tag = false;
        let mut pending_space = false;
        for ch in trimmed.chars() {
            match ch {
                '<' => {
                    in_tag = true;
                    if !stripped.is_empty() {
                        pending_space = true;
                    }
                }
                '>' => {
                    in_tag = false;
                }
                _ if in_tag => {}
                c if c.is_whitespace() => {
                    if !stripped.is_empty() {
                        pending_space = true;
                    }
                }
                c => {
                    if pending_space {
                        stripped.push(' ');
                        pending_space = false;
                    }
                    stripped.push(c);
                }
            }
        }
        stripped
    } else {
        trimmed.to_string()
    };
    let redacted = crate::net::redact_url_query(&cleaned);
    body_snippet(&redacted, max_chars).to_string()
}

/// Tracks WebSocket disconnects within a 30s window to prevent warn-log spam
/// while keeping the first drop immediately visible and emitting one summary
/// warn at the 30s boundary or on reconnect recovery when `drop_count > 1`.
#[derive(Debug, Default)]
pub(crate) struct WsDropTracker {
    window_start: Option<Instant>,
    drop_count: u32,
    last_warn_at: Option<Instant>,
}

impl WsDropTracker {
    pub(crate) const WINDOW: Duration = Duration::from_secs(30);

    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Record a disconnect at `now`.
    /// - Returns `Some(1)` on drop #1 (log immediately).
    /// - Returns `None` while `now - last_warn_at < 30s` (suppress duplicate warn).
    /// - Returns `Some(count)` when `now - last_warn_at >= 30s` (emit summary and reset window).
    pub(crate) fn on_drop(&mut self, now: Instant) -> Option<u32> {
        self.drop_count = self.drop_count.saturating_add(1);
        match self.last_warn_at {
            None => {
                self.window_start = Some(now);
                self.last_warn_at = Some(now);
                Some(self.drop_count)
            }
            Some(last) if now.saturating_duration_since(last) >= Self::WINDOW => {
                let count = self.drop_count;
                let _ = self.window_start;
                self.window_start = Some(now);
                self.last_warn_at = Some(now);
                self.drop_count = 0;
                Some(count)
            }
            Some(_) => None,
        }
    }

    /// Record reconnect recovery. Returns `Some(count)` when `drop_count > 1` so the
    /// caller can emit a single summary warn, and always resets the window.
    pub(crate) fn on_recover(&mut self) -> Option<u32> {
        let count = self.drop_count;
        self.window_start = None;
        self.last_warn_at = None;
        self.drop_count = 0;
        (count > 1).then_some(count)
    }
}

/// Compute market-trigger protection execution price from `trigger_px` and
/// optional `slippage_bps` (default 500 bps = ±5%, clamped to `0..=9_999`).
pub(crate) fn market_trigger_exec_price(
    trigger_px: f64,
    is_buy: bool,
    slippage_bps: Option<i64>,
) -> f64 {
    let bps = slippage_bps.unwrap_or(500).clamp(0, 9_999) as f64;
    let factor = if is_buy {
        1.0 + bps / 10_000.0
    } else {
        1.0 - bps / 10_000.0
    };
    trigger_px * factor
}

/// Directional price alignment shared across venue adapters:
/// taker buy / passive sell round up; passive buy / taker sell round down.
pub fn align_price_directional(
    price: f64,
    tick: f64,
    is_buy: bool,
    is_taker: bool,
) -> rust_decimal::Decimal {
    let p = crate::core::precision::to_decimal(price);
    let t = crate::core::precision::to_decimal(tick);
    if t <= rust_decimal::Decimal::ZERO {
        return p;
    }
    if is_taker {
        if is_buy {
            crate::core::precision::align_up(p, t)
        } else {
            crate::core::precision::align_down(p, t)
        }
    } else {
        crate::core::precision::align_price_for_side(p, t, is_buy)
    }
}

/// Flash-0 position stickiness: require 2 consecutive empty snapshots before
/// clearing a previously non-zero position list — unless `live_is_empty` or `force`.
/// Returns `true` when `prev` was held sticky for this poll.
pub fn apply_flash0_stickiness<T: Clone>(
    prev: &[T],
    next: &mut Vec<T>,
    empty_streak: &mut u8,
    live_is_empty: bool,
    force: bool,
) -> bool {
    if force || !next.is_empty() || live_is_empty {
        *empty_streak = 0;
        false
    } else if !prev.is_empty() {
        *empty_streak = empty_streak.saturating_add(1);
        if *empty_streak < 2 {
            next.extend_from_slice(prev);
            true
        } else {
            false
        }
    } else {
        *empty_streak = 0;
        false
    }
}

#[derive(Clone, Copy, Default)]
struct CoolDownBucket {
    until: Option<Instant>,
    code: Option<i64>,
    streak: u32,
    last_hit: Option<Instant>,
}

impl CoolDownBucket {
    fn note_explicit(&mut self, code: Option<i64>, secs: u64, now: Instant) {
        let new_until = now + Duration::from_secs(secs);
        let (until, effective_code) = match (self.until, self.code) {
            (Some(prev_until), prev_code) if now < prev_until => {
                let prev_rl = matches!(prev_code, Some(418) | Some(429));
                let new_rl = matches!(code, Some(418) | Some(429));
                let kept_code = if prev_code == Some(418) {
                    Some(418)
                } else if prev_rl && !new_rl {
                    prev_code
                } else {
                    code
                };
                (prev_until.max(new_until), kept_code)
            }
            _ => (new_until, code),
        };
        self.until = Some(until);
        self.code = effective_code;
        self.last_hit = Some(now);
    }

    fn note_escalating(&mut self, code: i64, now: Instant) {
        let reset = self
            .last_hit
            .is_none_or(|prev| now.saturating_duration_since(prev) > Duration::from_secs(180));
        self.streak = if reset { 1 } else { self.streak.saturating_add(1) };
        let secs = match code {
            418 => 120,
            429 => match self.streak {
                1 => 10,
                2 => 20,
                3 => 45,
                4 => 90,
                _ => 120,
            },
            _ => match self.streak {
                1 => 5,
                2 => 15,
                _ => 30,
            },
        };
        self.note_explicit(Some(code), secs, now);
    }

    fn active(&self, now: Instant) -> Option<(Instant, Option<i64>)> {
        let until = self.until?;
        (now < until).then_some((until, self.code))
    }
}

#[derive(Clone, Copy, Default)]
struct CoolDownPair {
    read: CoolDownBucket,
    write: CoolDownBucket,
}

/// Domain-scoped 418/429/5xx cool-down gate across REST-polled venues.
///
/// Read-poll 429s isolate to `read` (escalating 10s->20s->45s->90s->120s) and
/// never block risk-reducing writes (`cancel_order`, `reduce_only` closes/TP-SL).
/// Read-poll 5xx responses never trigger a cool-down.
#[derive(Clone, Default)]
pub(crate) struct CoolDown {
    state: Arc<Mutex<CoolDownPair>>,
}

impl CoolDown {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn note(&self, code: Option<i64>, secs: u64) {
        let now = Instant::now();
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.write.note_explicit(code, secs, now);
        if matches!(code, Some(418) | Some(429)) {
            guard.read.note_explicit(code, secs, now);
        }
    }

    fn format_err(venue_name: &str, until: Instant, code: Option<i64>, now: Instant) -> VenueError {
        let rem = until.saturating_duration_since(now).as_secs().max(1);
        let msg = match code {
            Some(418) => format!("{venue_name} 触发 IP 限流（418），冷却中，请 {rem} 秒后再试"),
            Some(429) => format!("{venue_name} 触发限流，冷却中，请 {rem} 秒后再试"),
            _ => format!("{venue_name} 服务异常，冷却中，请 {rem} 秒后再试"),
        };
        if matches!(code, Some(418) | Some(429)) {
            return VenueError::RateLimited { code, msg };
        }
        VenueError::Rejected { code, msg }
    }

    pub(crate) fn check(&self, venue_name: &str) -> VenueResult<()> {
        let now = Instant::now();
        let pair = *self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((until, code)) = pair.write.active(now) {
            return Err(Self::format_err(venue_name, until, code, now));
        }
        if let Some((until, code)) = pair.read.active(now) {
            return Err(Self::format_err(venue_name, until, code, now));
        }
        Ok(())
    }

    /// Risk-reducing operations (`cancel_order`, `reduce_only` closes/protect orders)
    /// are exempt from read-poll cooldowns and transient 5xx cooldowns; only an active
    /// HTTP 418 IP ban on the write path halts them.
    pub(crate) fn check_risk_reducing(&self, venue_name: &str) -> VenueResult<()> {
        let now = Instant::now();
        let pair = *self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((until, code)) = pair.write.active(now) {
            if code == Some(418) {
                return Err(Self::format_err(venue_name, until, code, now));
            }
        }
        Ok(())
    }

    /// Record a read-endpoint HTTP status: ignores 5xx, isolates 429 to the read
    /// bucket with escalating backoff, and escalates 418 (IP ban) to both buckets.
    pub(crate) fn note_read_http_status(&self, status: reqwest::StatusCode) -> bool {
        let code = status.as_u16();
        if code != 418 && code != 429 {
            return false;
        }
        let now = Instant::now();
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.read.note_escalating(code as i64, now);
        if code == 418 {
            guard.write.note_escalating(418, now);
        }
        true
    }

    pub(crate) fn note_http_status(&self, status: reqwest::StatusCode, include_5xx: bool) -> bool {
        let code = status.as_u16();
        let should_cool = code == 418 || code == 429 || (include_5xx && status.is_server_error());
        if should_cool {
            let now = Instant::now();
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            guard.write.note_escalating(code as i64, now);
            if code == 418 || code == 429 {
                guard.read.note_escalating(code as i64, now);
            }
        }
        should_cool
    }

    #[cfg(test)]
    pub(crate) fn set_for_test(&self, until: Option<Instant>, code: Option<i64>) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.write = CoolDownBucket {
            until,
            code,
            streak: 0,
            last_hit: None,
        };
        guard.read = CoolDownBucket {
            until,
            code,
            streak: 0,
            last_hit: None,
        };
    }
}

pub(crate) async fn get_json_with_cooldown(
    http: &reqwest::Client,
    url: &str,
    cool_down: &CoolDown,
    venue_name: &str,
    include_5xx: bool,
) -> VenueResult<serde_json::Value> {
    get_json_with_cooldown_priority(http, url, cool_down, venue_name, include_5xx, false).await
}

pub(crate) async fn get_json_with_cooldown_priority(
    http: &reqwest::Client,
    url: &str,
    cool_down: &CoolDown,
    venue_name: &str,
    include_5xx: bool,
    risk_reducing: bool,
) -> VenueResult<serde_json::Value> {
    if risk_reducing {
        cool_down.check_risk_reducing(venue_name)?;
    } else {
        cool_down.check(venue_name)?;
    }
    let (status, text) = crate::net::send_read_text(|| http.get(url))
        .await
        .map_err(|e| VenueError::transport(format!("{venue_name} GET failed: {e}")))?;
    if !status.is_success() {
        if include_5xx { cool_down.note_http_status(status, true); } else { cool_down.note_read_http_status(status); }
        let code = status.as_u16();
        let snippet = sanitize_http_error_body(&text, 200);
        let msg = format!("{venue_name} HTTP {code}: {snippet}");
        if code == 418 || code == 429 {
            return Err(VenueError::rate_limited(Some(code as i64), msg));
        }
        return Err(VenueError::transport(msg));
    }
    serde_json::from_str::<serde_json::Value>(&text).map_err(|e| {
        let snippet = sanitize_http_error_body(&text, 200);
        VenueError::transport(format!("{venue_name} JSON decode failed: {e} ({snippet})"))
    })
}

pub(crate) async fn post_json_with_cooldown(
    http: &reqwest::Client,
    url: &str,
    body: &serde_json::Value,
    cool_down: &CoolDown,
    venue_name: &str,
    include_5xx: bool,
) -> VenueResult<serde_json::Value> {
    cool_down.check(venue_name)?;
    let (status, text) = crate::net::send_read_text(|| http.post(url).json(body))
        .await
        .map_err(|e| VenueError::transport(format!("{venue_name} POST failed: {e}")))?;
    if !status.is_success() {
        if include_5xx { cool_down.note_http_status(status, true); } else { cool_down.note_read_http_status(status); }
        let code = status.as_u16();
        let snippet = sanitize_http_error_body(&text, 200);
        let msg = format!("{venue_name} HTTP {code}: {snippet}");
        if code == 418 || code == 429 {
            return Err(VenueError::rate_limited(Some(code as i64), msg));
        }
        return Err(VenueError::transport(msg));
    }
    serde_json::from_str::<serde_json::Value>(&text).map_err(|e| {
        let snippet = sanitize_http_error_body(&text, 200);
        VenueError::transport(format!("{venue_name} JSON decode failed: {e} ({snippet})"))
    })
}


/// Per-connection session timestamps for private account WebSockets.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AccountWsSession {
    pub(crate) connected_at: Instant,
    pub(crate) last_frame: Option<Instant>,
    pub(crate) first_frame_ms: Option<u128>,
}

/// Shared private account WebSocket health state machine.
/// Unified private WS + REST takeover transport profile.
///
/// Venues meeting the platform baseline inherit [`WsTransportProfile::STANDARD`]
/// with zero boilerplate. Venues with tighter protocol ping requirements (e.g. PopDEX 18s)
/// or slower rate-limited REST takeover (e.g. Lighter 1.05s, Arch/PopDEX 2s) declare
/// an explicit profile validated by [`WsTransportProfile::validate`], enforcing coupled
/// safety invariants so a single loose constant can never cause false degradation or 429s.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WsTransportProfile {
    pub ping_interval: Duration,
    pub health_tick: Duration,
    pub degraded_after: Duration,
    pub silence_disconnect: Duration,
    pub degraded_poll_interval: Duration,
    pub degraded_poll_label: &'static str,
    pub healthy_active_poll: Duration,
    pub healthy_idle_poll: Duration,
}

impl WsTransportProfile {
    /// Platform standard transport profile: 20s ping, 30s degraded (>=10s headroom),
    /// 50s zombie disconnect (>=2 pings + 10s), 1s degraded REST takeover, 30s/120s healthy reconcile.
    pub const STANDARD: Self = Self {
        ping_interval: Duration::from_secs(20),
        health_tick: Duration::from_secs(1),
        degraded_after: crate::net::ws::WS_DEGRADED_AFTER,
        silence_disconnect: crate::net::ws::WS_SILENCE_DISCONNECT,
        degraded_poll_interval: Duration::from_secs(1),
        degraded_poll_label: "1s",
        healthy_active_poll: Duration::from_secs(30),
        healthy_idle_poll: Duration::from_secs(120),
    };

    /// Minimum headroom between `ping_interval` and `degraded_after` to avoid false-degraded jitter.
    pub const MIN_PING_HEADROOM: Duration = Duration::from_secs(10);

    /// Minimum gap between `degraded_after` and `silence_disconnect`.
    pub const MIN_ZOMBIE_EXTRA: Duration = Duration::from_secs(15);

    /// Verify all coupled timing invariants. Returns `Err(reason)` if any threshold is unsafe.
    pub fn validate(&self) -> Result<(), String> {
        if self.ping_interval < Duration::from_secs(5) {
            return Err(format!(
                "ping_interval ({:?}) must be >= 5s",
                self.ping_interval
            ));
        }
        if self.health_tick.is_zero() || self.health_tick > Duration::from_secs(5) {
            return Err(format!(
                "health_tick ({:?}) must be in (0s, 5s]",
                self.health_tick
            ));
        }
        let min_degraded = self.ping_interval + Self::MIN_PING_HEADROOM;
        if self.degraded_after < min_degraded {
            return Err(format!(
                "degraded_after ({:?}) must be >= ping_interval + 10s ({:?})",
                self.degraded_after, min_degraded
            ));
        }
        let min_zombie_from_degraded = self.degraded_after + Self::MIN_ZOMBIE_EXTRA;
        let min_zombie_from_ping = self.ping_interval * 2 + Self::MIN_PING_HEADROOM;
        let min_zombie = min_zombie_from_degraded.max(min_zombie_from_ping);
        if self.silence_disconnect < min_zombie {
            return Err(format!(
                "silence_disconnect ({:?}) must be >= max(degraded_after+15s, 2*ping+10s) ({:?})",
                self.silence_disconnect, min_zombie
            ));
        }
        if self.degraded_poll_interval < Duration::from_secs(1)
            || self.degraded_poll_interval > Duration::from_secs(10)
        {
            return Err(format!(
                "degraded_poll_interval ({:?}) must be in [1s, 10s]",
                self.degraded_poll_interval
            ));
        }
        if self.healthy_active_poll < Duration::from_secs(10)
            || self.healthy_idle_poll < self.healthy_active_poll
        {
            return Err(format!(
                "healthy polls ({:?} / {:?}) must satisfy 10s <= active <= idle",
                self.healthy_active_poll, self.healthy_idle_poll
            ));
        }
        Ok(())
    }
}

/// Starts degraded until the first live frame arrives; degrades when
/// disconnected or silent past `degraded_after`; flags zombie sockets
/// silent past `silence_disconnect`.
pub(crate) struct AccountWsState {
    pub(crate) session: Option<AccountWsSession>,
    pub(crate) degraded: bool,
    /// True once this account WS has achieved healthy state at least once.
    /// Prevents noisy `"数据已恢复"` logs on initial connect while keeping startup fail-closed.
    pub(crate) ever_healthy: bool,
    /// True only after an event-driven private WS receives its subscribe ack.
    /// Snapshot-on-subscribe venues leave this `false` and recover on position frames.
    pub(crate) subscribed: bool,
    pub(crate) degraded_after: Duration,
    pub(crate) silence_disconnect: Duration,
    pub(crate) reconnect_notify: Arc<tokio::sync::Notify>,
}

impl Default for AccountWsState {
    fn default() -> Self {
        Self::new(
            crate::net::ws::WS_DEGRADED_AFTER,
            crate::net::ws::WS_SILENCE_DISCONNECT,
        )
    }
}

impl AccountWsState {
    pub(crate) fn new(degraded_after: Duration, silence_disconnect: Duration) -> Self {
        Self {
            session: None,
            degraded: true,
            ever_healthy: false,
            subscribed: false,
            degraded_after,
            silence_disconnect,
            reconnect_notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Clear `degraded` and mark the socket as having been healthy at least once.
    /// Returns `(was_degraded, should_log_recovery)`, where `should_log_recovery` is
    /// `true` only when recovering from a real post-healthy degradation (not initial connect).
    pub(crate) fn clear_degraded_and_check_recovery(&mut self) -> (bool, bool) {
        let was_degraded = self.degraded;
        let should_log = was_degraded && self.ever_healthy;
        self.degraded = false;
        self.ever_healthy = true;
        (was_degraded, should_log)
    }

    pub(crate) fn reconnect_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.reconnect_notify)
    }

    pub(crate) fn on_connect(&mut self, now: Instant) {
        self.subscribed = false;
        self.session = Some(AccountWsSession {
            connected_at: now,
            last_frame: None,
            first_frame_ms: None,
        });
    }

    pub(crate) fn on_frame(&mut self, now: Instant) {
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
    }

    pub(crate) fn on_disconnect(&mut self) {
        self.session = None;
        self.subscribed = false;
    }

    pub(crate) fn is_degraded_at(&self, now: Instant) -> bool {
        let Some(s) = self.session else {
            return true;
        };
        match s.last_frame {
            Some(t) => now.saturating_duration_since(t) >= self.degraded_after,
            None => true,
        }
    }

    pub(crate) fn is_zombie_at(&self, now: Instant) -> bool {
        let Some(s) = self.session else {
            return false;
        };
        let anchor = s.last_frame.unwrap_or(s.connected_at);
        now.saturating_duration_since(anchor) >= self.silence_disconnect
    }

    pub(crate) fn is_healthy(&self) -> bool {
        !self.degraded && self.session.is_some()
    }

    /// Only disconnect a degraded private WS after the initial connect grace window
    /// (`degraded_after`) has elapsed, preventing 1-second self-disconnect reconnect loops
    /// when the first account snapshot takes >1s to arrive.
    pub(crate) fn should_disconnect_degraded_at(&self, now: Instant) -> bool {
        self.degraded
            && self.session.is_some_and(|s| {
                now.saturating_duration_since(s.connected_at) >= self.degraded_after
            })
    }
}

/// Shared outbound RPC hub for sending signed write frames (place/cancel/leverage)
/// over an active private WebSocket and awaiting correlated responses by `id`
/// with a bounded timeout (default 3s) before falling back to REST.
type PendingRpcMap = HashMap<String, oneshot::Sender<Result<Value, String>>>;

#[derive(Default)]
struct WsRpcInner {
    tx: Option<mpsc::UnboundedSender<String>>,
    urgent_tx: Option<mpsc::UnboundedSender<String>>,
    pending: PendingRpcMap,
}

#[derive(Default)]
pub(crate) struct WsRpcHub {
    inner: Arc<Mutex<WsRpcInner>>,
}

/// Handle returned by [`WsRpcHub::enqueue`] after a signed frame is placed into
/// the FIFO outbound WS channel, allowing callers to release any ordering mutex
/// before awaiting the network round-trip.
pub(crate) struct WsRpcWaiter {
    id: String,
    resp_rx: oneshot::Receiver<Result<Value, String>>,
    inner: Arc<Mutex<WsRpcInner>>,
}

impl Drop for WsRpcWaiter {
    fn drop(&mut self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending
            .remove(&self.id);
    }
}

impl WsRpcWaiter {
    pub(crate) async fn wait(mut self, timeout: Duration) -> Result<Value, WsRpcErr> {
        match tokio::time::timeout(timeout, &mut self.resp_rx).await {
            Ok(Ok(Ok(val))) => Ok(val),
            Ok(Ok(Err(reason))) => Err(WsRpcErr::Disconnected(reason)),
            Ok(Err(_)) => Err(WsRpcErr::Disconnected("WS RPC 通道已关闭".to_string())),
            Err(_) => Err(WsRpcErr::Timeout),
        }
    }
}

impl WsRpcHub {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Attach a fresh WS outbound channel when a private WS session connects.
    #[allow(dead_code)]
    pub(crate) fn attach(&self, tx: mpsc::UnboundedSender<String>) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.tx = Some(tx);
        guard.urgent_tx = None;
    }

    /// Attach both normal and urgent (cancel / reduce-only) outbound WS channels.
    pub(crate) fn attach_with_priority(
        &self,
        normal_tx: mpsc::UnboundedSender<String>,
        urgent_tx: mpsc::UnboundedSender<String>,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.tx = Some(normal_tx);
        guard.urgent_tx = Some(urgent_tx);
    }

    /// Detach on disconnect and fail all in-flight RPC waiters immediately so
    /// callers can fall back or reconcile without waiting for timeout.
    pub(crate) fn detach(&self, reason: &str) {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        guard.tx = None;
        guard.urgent_tx = None;
        for (_, waiter) in guard.pending.drain() {
            let _ = waiter.send(Err(reason.to_string()));
        }
    }

    /// True when an outbound WS channel is currently attached.
    pub(crate) fn is_connected(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .tx
            .as_ref()
            .is_some_and(|t| !t.is_closed())
    }

    /// Resolve a pending RPC waiter by stringified request `id`.
    /// Returns `true` if a waiter matched.
    pub(crate) fn resolve(&self, id: &str, payload: Value) -> bool {
        let waiter = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending
            .remove(id);
        if let Some(w) = waiter {
            let _ = w.send(Ok(payload));
            true
        } else {
            false
        }
    }

    /// Synchronously enqueue one JSON frame onto the FIFO WS outbound channel
    /// and register its response waiter atomically under one lock so `detach()`
    /// cannot interleave and strand a waiter until timeout.
    pub(crate) fn enqueue(&self, id: String, frame: String) -> Result<WsRpcWaiter, WsRpcErr> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tx) = guard.tx.as_ref() else {
            return Err(WsRpcErr::NotConnected);
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        if tx.send(frame).is_err() {
            return Err(WsRpcErr::NotConnected);
        }
        guard.pending.insert(id.clone(), resp_tx);
        Ok(WsRpcWaiter {
            id,
            resp_rx,
            inner: Arc::clone(&self.inner),
        })
    }

    /// Send one JSON frame over the attached WS and wait up to `timeout` for
    /// the matching `id` response. Returns `Err(WsRpcErr::NotConnected)` if no
    /// WS is attached (safe to fall back to REST before any wire send), or
    /// `Err(WsRpcErr::Timeout)` / `Err(WsRpcErr::Disconnected(_))` after send.
    pub(crate) async fn call(
        &self,
        id: String,
        frame: String,
        timeout: Duration,
    ) -> Result<Value, WsRpcErr> {
        self.enqueue(id, frame)?.wait(timeout).await
    }

    /// Enqueue a high-priority frame (cancel / reduce-only) onto the urgent lane
    /// when attached, falling back seamlessly to the normal lane otherwise.
    pub(crate) fn enqueue_urgent(
        &self,
        id: String,
        frame: String,
    ) -> Result<WsRpcWaiter, WsRpcErr> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Some(tx) = guard.urgent_tx.as_ref().or(guard.tx.as_ref()) else {
            return Err(WsRpcErr::NotConnected);
        };
        let (resp_tx, resp_rx) = oneshot::channel();
        if tx.send(frame).is_err() {
            return Err(WsRpcErr::NotConnected);
        }
        guard.pending.insert(id.clone(), resp_tx);
        Ok(WsRpcWaiter {
            id,
            resp_rx,
            inner: Arc::clone(&self.inner),
        })
    }

    pub(crate) async fn call_urgent(
        &self,
        id: String,
        frame: String,
        timeout: Duration,
    ) -> Result<Value, WsRpcErr> {
        self.enqueue_urgent(id, frame)?.wait(timeout).await
    }
}

#[derive(Debug, Clone)]
pub(crate) enum WsRpcErr {
    /// WS was not connected — frame was never sent, safe to fall back to REST.
    NotConnected,
    /// Frame was sent on the wire, but no response arrived within timeout.
    Timeout,
    /// Socket dropped while awaiting response.
    Disconnected(String),
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use rust_decimal::dec;

    #[test]
    fn format_decimal_strips_trailing_zeros_and_negative_zero() {
        assert_eq!(format_decimal(dec!(90000.000)), "90000");
        assert_eq!(format_decimal(dec!(0.0100)), "0.01");
        assert_eq!(format_decimal(dec!(-0.000)), "0");
        assert_eq!(format_decimal(dec!(0.00000001)), "0.00000001");
        assert_eq!(format_decimal(dec!(-12.3400)), "-12.34");
    }

    #[test]
    fn sanitize_http_error_body_strips_html_redacts_query_and_truncates_utf8() {
        let html = "  <html><head><title>502 Bad Gateway</title></head>\n<body><h1>502 Bad Gateway</h1>\t<p>nginx</p></body></html>  ";
        assert_eq!(
            sanitize_http_error_body(html, 200),
            "502 Bad Gateway 502 Bad Gateway nginx"
        );

        let with_secret = "request failed for https://api.example.com/v1/orders?api_key=SECRET123&sig=DEAD";
        let redacted = sanitize_http_error_body(with_secret, 200);
        assert!(
            !redacted.contains("SECRET123") && !redacted.contains("DEAD"),
            "query credentials must be redacted: {redacted}"
        );

        let utf8 = "错误消息你好世界";
        assert_eq!(sanitize_http_error_body(utf8, 4), "错误消息");
        assert_eq!(sanitize_http_error_body("   ", 20), "");
        assert_eq!(sanitize_http_error_body("abc", 0), "");
    }

    #[test]
    fn ws_drop_tracker_immediate_first_suppresses_30s_and_summarizes() {
        let t0 = Instant::now();
        let mut tracker = WsDropTracker::new();

        // Drop #1 logs immediately.
        assert_eq!(tracker.on_drop(t0), Some(1));
        // Drops #2 and #3 within 30s are suppressed.
        assert_eq!(tracker.on_drop(t0 + Duration::from_secs(5)), None);
        assert_eq!(tracker.on_drop(t0 + Duration::from_secs(29)), None);
        // Drop #4 at >= 30s emits summary count and resets window.
        assert_eq!(tracker.on_drop(t0 + Duration::from_secs(30)), Some(4));

        // Drops in the new window suppress until recovery or next 30s mark.
        assert_eq!(tracker.on_drop(t0 + Duration::from_secs(35)), None);
        assert_eq!(tracker.on_drop(t0 + Duration::from_secs(40)), None);
        assert_eq!(tracker.on_recover(), Some(2));

        // Single drop followed by recovery does not emit an extra summary.
        let t1 = t0 + Duration::from_secs(100);
        assert_eq!(tracker.on_drop(t1), Some(1));
        assert_eq!(tracker.on_recover(), None);

        // After recovery following long uptime, a subsequent single drop starts fresh at Some(1)
        // and the next drop within 30s is suppressed rather than misreporting count 2.
        let t2 = t1 + Duration::from_secs(3600);
        assert_eq!(tracker.on_drop(t2), Some(1));
        assert_eq!(tracker.on_drop(t2 + Duration::from_secs(5)), None);
    }

    #[tokio::test]
    async fn get_json_with_cooldown_fails_fast_when_active() {
        let cool_down = CoolDown::new();
        cool_down.set_for_test(Some(Instant::now() + Duration::from_secs(60)), Some(429));
        let http = reqwest::Client::new();
        // Unreachable local URL: must fail fast with RateLimited from CoolDown without sending HTTP.
        let err = get_json_with_cooldown(&http, "http://127.0.0.1:1/never", &cool_down, "MockVenue", false)
            .await
            .expect_err("expected cooldown error");
        assert!(
            matches!(err, VenueError::RateLimited { code: Some(429), .. }),
            "expected RateLimited(429), got {err:?}"
        );
    }

    #[test]
    fn account_ws_state_tracks_degraded_and_zombie_thresholds() {
        let mut st = AccountWsState::new(Duration::from_secs(10), Duration::from_secs(60));
        let t0 = Instant::now();
        assert!(st.is_degraded_at(t0));
        assert!(!st.is_zombie_at(t0));
        st.on_connect(t0);
        assert!(st.is_degraded_at(t0));
        st.on_frame(t0 + Duration::from_secs(1));
        st.degraded = false;
        assert!(st.is_healthy());
        assert!(!st.is_degraded_at(t0 + Duration::from_secs(10)));
        assert!(st.is_degraded_at(t0 + Duration::from_secs(11)));
        assert!(!st.is_zombie_at(t0 + Duration::from_secs(60)));
        assert!(st.is_zombie_at(t0 + Duration::from_secs(61)));
        st.on_disconnect();
        assert!(!st.is_healthy());
        assert!(st.is_degraded_at(t0 + Duration::from_secs(2)));
    }

    #[test]
    fn account_ws_state_suppresses_initial_connect_recovery_log_only() {
        let mut st = AccountWsState::default();
        assert!(st.degraded);
        assert!(!st.ever_healthy);
        // Initial connect transitions degraded -> healthy without claiming recovery.
        let (was_degraded, should_log) = st.clear_degraded_and_check_recovery();
        assert!(was_degraded);
        assert!(!should_log);
        assert!(!st.degraded);
        assert!(st.ever_healthy);
        // Subsequent real degradation followed by recovery must log recovery.
        st.degraded = true;
        let (was_degraded_2, should_log_2) = st.clear_degraded_and_check_recovery();
        assert!(was_degraded_2);
        assert!(should_log_2);
        // Already healthy -> no duplicate recovery log.
        let (was_degraded_3, should_log_3) = st.clear_degraded_and_check_recovery();
        assert!(!was_degraded_3);
        assert!(!should_log_3);
    }

    #[test]
    fn ws_transport_profile_validate_enforces_coupled_invariants() {
        assert!(WsTransportProfile::STANDARD.validate().is_ok());

        // Regression guard for Arch 25s ping vs 30s degraded_after (<10s headroom).
        let tight_ping = WsTransportProfile {
            ping_interval: Duration::from_secs(25),
            ..WsTransportProfile::STANDARD
        };
        assert!(tight_ping.validate().is_err());

        // Slower venue (e.g. 25s ping) is legal when degraded_after & silence_disconnect scale together.
        let relaxed_venue = WsTransportProfile {
            ping_interval: Duration::from_secs(25),
            degraded_after: Duration::from_secs(35),
            silence_disconnect: Duration::from_secs(60),
            ..WsTransportProfile::STANDARD
        };
        assert!(relaxed_venue.validate().is_ok());

        // Tight zombie threshold (< 2*ping + 10s) rejected.
        let tight_zombie = WsTransportProfile {
            silence_disconnect: Duration::from_secs(45),
            ..WsTransportProfile::STANDARD
        };
        assert!(tight_zombie.validate().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn ws_rpc_hub_resolves_and_detaches_cleanly() {
        let hub = WsRpcHub::new();
        assert!(!hub.is_connected());
        assert!(matches!(
            hub.call("1".into(), "{}".into(), Duration::from_millis(50)).await,
            Err(WsRpcErr::NotConnected)
        ));
        let (tx, mut rx) = mpsc::unbounded_channel();
        hub.attach(tx);
        assert!(hub.is_connected());
        let h_task = tokio::spawn(async move {
            let sent = rx.recv().await.unwrap();
            assert_eq!(sent, r#"{"id":1}"#);
        });
        let call_fut = hub.call("1".into(), r#"{"id":1}"#.into(), Duration::from_secs(1));
        let resolve_fut = async {
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(hub.resolve("1", serde_json::json!({"ok": true})));
        };
        let (res, _) = tokio::join!(call_fut, resolve_fut);
        h_task.await.unwrap();
        assert_eq!(res.unwrap()["ok"], true);
        hub.detach("closed");
        assert!(!hub.is_connected());
    }

    /// C6 / D2 / P5: verify `run_rest_poll_loop` runs an initial poll, coalesces
    /// wakes arriving during post-fill grace into 1 poll after grace ends, and
    /// aborts immediately on `stop.notify_waiters()`.
    #[tokio::test]
    async fn rest_poll_loop_coalesces_wakes_and_stops_cleanly() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use std::sync::Arc;

        let running = Arc::new(AtomicBool::new(true));
        let wake = Arc::new(tokio::sync::Notify::new());
        let stop = Arc::new(tokio::sync::Notify::new());
        let last_poll = Arc::new(Mutex::new(None));
        let reconcile = Arc::new(crate::reconcile::ReconcileState::new());
        let polls = Arc::new(AtomicUsize::new(0));

        // Put `acc-1` near the end of its 5s grace (4.92s ago => ~80ms left).
        reconcile.note_fill_at("acc-1", Instant::now() - Duration::from_millis(4920));

        let r2 = Arc::clone(&running);
        let w2 = Arc::clone(&wake);
        let s2 = Arc::clone(&stop);
        let lp2 = Arc::clone(&last_poll);
        let rec2 = Arc::clone(&reconcile);
        let p2 = Arc::clone(&polls);
        let handle = tokio::spawn(async move {
            crate::reconcile::run_account_reconcile_loop(
                crate::reconcile::AccountReconcileLoop {
                    account_id: "acc-1",
                    poll_interval: Duration::from_millis(20),
                    healthy_active_poll: Duration::from_secs(30),
                    healthy_idle_poll: Duration::from_secs(120),
                    running: &r2,
                    wake: &w2,
                    stop: &s2,
                    last_poll: &lp2,
                    reconcile: &rec2,
                    live: None,
                    orders: None,
                    rest_ok: None,
                    ws_pushes_positions: true,
                },
                || true, // healthy WS: 30s cadence won't fire on its own
                |_force| {
                    let lp = Arc::clone(&lp2);
                    let p = Arc::clone(&p2);
                    async move {
                        *lp.lock().unwrap() = Some(Instant::now());
                        p.fetch_add(1, Ordering::SeqCst);
                    }
                },
                || async {},
            )
            .await;
        });

        // Wait for initial poll, then fire multiple wakes inside grace.
        tokio::time::sleep(Duration::from_millis(15)).await;
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        wake.notify_one();
        tokio::time::sleep(Duration::from_millis(10)).await;
        wake.notify_one();

        // Wait past WAKE_COALESCE (350ms) + 20ms min-gap (still well inside 5s grace).
        tokio::time::sleep(Duration::from_millis(420)).await;
        assert_eq!(
            polls.load(Ordering::SeqCst),
            2,
            "multiple wakes during grace must coalesce into exactly 1 post-grace poll"
        );

        // Stop must exit the loop promptly.
        running.store(false, Ordering::SeqCst);
        stop.notify_waiters();
        tokio::time::timeout(Duration::from_millis(200), handle)
            .await
            .expect("loop exits promptly on stop")
            .expect("task clean");
    }

    #[test]
    fn apply_ws_trade_fills_skips_invalid_before_watermark_and_distinguishes_anon_fills() {
        let orders = Arc::new(crate::store::orders::OrderStore::new());
        let reconcile = Arc::new(crate::reconcile::ReconcileState::new());
        let bus = crate::bus::EventBus::new(16);
        let live = Arc::new(std::sync::RwLock::new(HashMap::new()));
        let base = VenueBase::new(
            "lighter",
            "acc-1".to_string(),
            bus,
            live,
            orders.clone(),
            reconcile,
        );
        let recv = Instant::now();

        let mk = |trade_id: &str, order_id: &str, side: &str, price: f64, qty: f64, ts: i64| {
            crate::core::types::TradeInfo {
                trade_id: trade_id.into(),
                exchange_id: "lighter".into(),
                order_id: order_id.into(),
                client_order_id: String::new(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: side.into(),
                price,
                quantity: qty,
                fee: None,
                fee_currency: None,
                timestamp: ts,
            }
        };

        // Invalid price (0.0) and invalid side must NOT advance watermark
        let bad_fills = vec![
            mk("t-bad-px", "o1", "buy", 0.0, 1.0, 1000),
            mk("t-bad-side", "o1", "unknown", 50_000.0, 1.0, 1000),
        ];
        base.apply_ws_trade_fills(&bad_fills, None, false, false, recv, |_, _| {});
        assert!(
            (orders.note_applied_cum_fill("acc-1", "o1", 1.0) - 1.0).abs() < 1e-12,
            "invalid WS fills must not advance watermark"
        );

        // Two equal-size same-ms fills with empty/"0" trade_id must both apply (no key collision)
        let anon_fills = vec![
            mk("", "o2", "buy", 50_000.0, 0.25, 2000),
            mk("0", "o2", "buy", 50_000.0, 0.25, 2000),
        ];
        base.apply_ws_trade_fills(&anon_fills, None, false, false, recv, |_, _| {});
        assert!(
            orders.note_applied_cum_fill("acc-1", "o2", 0.50).abs() < 1e-12,
            "both anonymous equal-size same-ms fills must be counted (total 0.50)"
        );

        // Re-delivering the same anonymous fills in reversed order or shifted indices
        // must produce 0.0 extra delta.
        let mut applied_count = 0usize;
        let shifted_reversed = vec![
            mk("t-other", "o-other", "buy", 50_000.0, 0.1, 2001),
            mk("0", "o2", "buy", 50_000.0, 0.25, 2000),
            mk("", "o2", "buy", 50_000.0, 0.25, 2000),
        ];
        base.apply_ws_trade_fills(&shifted_reversed, None, false, false, recv, |f, _| {
            if f.order_id == "o2" {
                applied_count += 1;
            }
        });
        assert_eq!(applied_count, 0, "reversed/shifted anon fills must not re-apply");
        assert!(
            orders.note_applied_cum_fill("acc-1", "o2", 0.50).abs() < 1e-12,
            "re-delivering anonymous fills in reversed/shifted order must produce 0.0 extra delta"
        );
    }

    #[test]
    fn cooldown_never_shortens_or_downgrades_active_429() {
        let cd = CoolDown::new();
        cd.note(Some(429), 120);
        let until_429 = cd.state.lock().unwrap().write.until.unwrap();

        // A shorter 500 must neither shorten the window nor downgrade 429 -> Rejected.
        cd.note(Some(500), 10);
        let (until_after, code_after) = {
            let st = cd.state.lock().unwrap();
            (st.write.until.unwrap(), st.write.code)
        };
        assert!(until_after >= until_429, "cooldown must not be shortened");
        assert_eq!(code_after, Some(429), "active 429 must not downgrade to 500");
        assert!(matches!(
            cd.check("TestVenue"),
            Err(VenueError::RateLimited { code: Some(429), .. })
        ));

        // A longer 500 extends the window while still preserving RateLimited (429).
        cd.note(Some(500), 180);
        let (until_ext, code_ext) = {
            let st = cd.state.lock().unwrap();
            (st.write.until.unwrap(), st.write.code)
        };
        assert!(until_ext > until_429, "longer cooldown must extend until");
        assert_eq!(code_ext, Some(429));
    }

    #[test]
    fn read_5xx_and_429_never_block_cancel_or_reduce_only_and_escalate_read_backoff() {
        let cd = CoolDown::new();
        // Read 502 must be ignored completely (no cooldown on read or write).
        cd.note_read_http_status(reqwest::StatusCode::BAD_GATEWAY);
        assert!(cd.check("TestVenue").is_ok());
        assert!(cd.check_risk_reducing("TestVenue").is_ok());

        // Read 429 trips read cooldown with escalating backoff, but never blocks risk-reducing writes.
        cd.note_read_http_status(reqwest::StatusCode::TOO_MANY_REQUESTS);
        assert!(matches!(
            cd.check("TestVenue"),
            Err(VenueError::RateLimited { code: Some(429), .. })
        ));
        assert!(
            cd.check_risk_reducing("TestVenue").is_ok(),
            "read-poll 429 must NEVER block cancel_order or reduce_only close"
        );
        let first_until = cd.state.lock().unwrap().read.until.unwrap();
        cd.note_read_http_status(reqwest::StatusCode::TOO_MANY_REQUESTS);
        let second_until = cd.state.lock().unwrap().read.until.unwrap();
        assert!(
            second_until > first_until,
            "consecutive read 429s must escalate backoff window"
        );

        // Write 5xx must not block risk-reducing writes either.
        cd.note_http_status(reqwest::StatusCode::BAD_GATEWAY, true);
        assert!(cd.check_risk_reducing("TestVenue").is_ok());

        // Hard IP ban (418) on write MUST block even risk-reducing calls.
        cd.note_http_status(reqwest::StatusCode::IM_A_TEAPOT, true);
        assert!(matches!(
            cd.check_risk_reducing("TestVenue"),
            Err(VenueError::RateLimited { code: Some(418), .. })
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ws_rpc_hub_enqueue_and_detach_never_strand_waiter() {
        for i in 0..64 {
            let hub = Arc::new(WsRpcHub::new());
            let (tx, _rx) = mpsc::unbounded_channel();
            hub.attach(tx);
            let h1 = Arc::clone(&hub);
            let h2 = Arc::clone(&hub);
            let id = format!("req-{i}");
            let t_enq = tokio::spawn(async move {
                match h1.enqueue(id, "{}".into()) {
                    Ok(waiter) => waiter.wait(Duration::from_secs(2)).await,
                    Err(e) => Err(e),
                }
            });
            let t_det = tokio::spawn(async move {
                h2.detach("disconnect");
            });
            let (res, _) = tokio::join!(t_enq, t_det);
            let err = res.unwrap().unwrap_err();
            assert!(
                matches!(err, WsRpcErr::NotConnected | WsRpcErr::Disconnected(_)),
                "waiter must never be stranded until timeout, got {err:?}"
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn prop_to_ms_normalizes_all_four_unix_units_2020_to_2100(
            secs in 1_577_836_800i64..4_102_444_800i64,
            sub_ms in 0i64..1_000i64,
        ) {
            let expected_ms = secs * 1_000 + sub_ms;
            proptest::prop_assert_eq!(to_ms(secs), secs * 1_000);
            proptest::prop_assert_eq!(to_ms(expected_ms), expected_ms);
            proptest::prop_assert_eq!(to_ms(expected_ms * 1_000), expected_ms);
            proptest::prop_assert_eq!(to_ms(expected_ms * 1_000_000), expected_ms);
        }
    }
}


/// Outcome returned by a `AccountWsLifecycle::patch_ws_balance_live` closure.
pub(crate) enum WsLivePatch {
    /// Publish the patched live snapshot directly.
    Publish(Box<crate::core::types::AccountLive>),
    /// No existing live entry was present; fall back to `ws_publish_live`.
    FallbackPublish,
    /// Frame was intentionally skipped (e.g. stale watermark); do not publish.
    Skip,
}

/// Metadata computed by `AccountWsLifecycle::patch_ws_balance_live` for balance-only WS frames.
/// Preserves `degraded` and `last_error` instead of falsely declaring full WS recovery.
#[derive(Clone, Debug)]
pub(crate) struct WsBalanceLiveMeta {
    pub(crate) status: String,
    pub(crate) source: String,
    pub(crate) degraded: bool,
    pub(crate) error: Option<String>,
    pub(crate) ts: i64,
}

impl WsBalanceLiveMeta {
    pub(crate) fn apply_to(
        self,
        entry: &mut crate::core::types::AccountLive,
        latency_ms: Option<u64>,
    ) {
        entry.status = self.status;
        entry.latency_ms = latency_ms;
        entry.source = self.source;
        entry.degraded = self.degraded;
        entry.error = self.error;
        entry.ts = self.ts;
    }
}

/// Shared private-WS disconnect / degrade / health-tick / heartbeat lifecycle
/// across all 5 venue `account_ws` modules (7 canonical venues).
pub(crate) trait AccountWsLifecycle {
    fn ws_state_lock(&self) -> &Mutex<AccountWsState>;
    fn live_map_ref(&self) -> &std::sync::RwLock<HashMap<String, crate::core::types::AccountLive>>;
    fn last_error_lock(&self) -> &Mutex<Option<String>>;
    fn ws_running_flag(&self) -> &AtomicBool;
    fn ws_bus_ref(&self) -> &crate::bus::EventBus;
    fn ws_account_id(&self) -> &str;
    fn ws_account_tag(&self) -> String;
    fn ws_log(&self, level: &str, msg: String);
    fn ws_publish_live(&self, source: &'static str);

    fn ws_reconnect_notify(&self) -> Option<Arc<tokio::sync::Notify>> {
        None
    }

    fn ws_patch_live_status(&self, source: &'static str) {
        self.ws_publish_live(source);
    }

    /// Log first-frame latency (`connect -> frame`, `frame -> published`) once per WS session.
    fn maybe_log_first_frame(&self, recv: Instant) {
        let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
        if let Some(sess) = st.session.as_mut() {
            if sess.first_frame_ms.is_none() {
                let connect_ms = recv.saturating_duration_since(sess.connected_at).as_millis();
                sess.first_frame_ms = Some(connect_ms);
                let apply_ms = recv.elapsed().as_millis();
                drop(st);
                self.ws_log(
                    "debug",
                    format!(
                        "[私有 WS] {} 首帧：连接后 {connect_ms}ms，帧到持仓 {apply_ms}ms",
                        self.ws_account_tag()
                    ),
                );
            }
        }
    }

    /// A heartbeat/pong frame arrived: refresh monotonic last-frame time
    /// without clearing `degraded`, `last_error`, or flipping `source` to `"ws"`.
    fn note_ws_heartbeat(&self) {
        if !self.ws_running_flag().load(Ordering::Acquire) {
            return;
        }
        let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
        st.on_frame(Instant::now());
    }

    /// For event-driven private WS venues (Arch, PopDEX) that do not push an initial
    /// position snapshot while flat/idle: record subscribe confirmation, and once REST
    /// baseline sync has succeeded (`rest_ok == true`), clear `degraded`, mark `source = "ws"`,
    /// and publish the recovered `AccountLive` entry exactly once.
    fn mark_ws_subscribed_if_rest_ok(&self, rest_ok: bool) {
        if !self.ws_running_flag().load(Ordering::Acquire) {
            return;
        }
        let now = Instant::now();
        if !rest_ok {
            let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
            st.on_frame(now);
            st.subscribed = true;
            return;
        }
        let status = crate::core::util::live_status(true, false).to_string();
        let (should_log_recovery, published) = {
            let mut map = crate::core::util::write_recover(self.live_map_ref());
            if !self.ws_running_flag().load(Ordering::Acquire) {
                return;
            }
            let Some(entry) = map.get_mut(self.ws_account_id()) else {
                let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
                st.on_frame(now);
                st.subscribed = true;
                return;
            };
            let (was_degraded, should_log_recovery) = {
                let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
                st.on_frame(now);
                st.subscribed = true;
                st.clear_degraded_and_check_recovery()
            };
            let changed = was_degraded
                || entry.degraded
                || entry.error.is_some()
                || entry.status != status
                || entry.source != "ws";
            if !changed {
                return;
            }
            *self.last_error_lock().lock().unwrap_or_else(|e| e.into_inner()) = None;
            entry.status = status;
            entry.source = "ws".to_string();
            entry.degraded = false;
            entry.error = None;
            (should_log_recovery, entry.clone())
        };
        if should_log_recovery {
            self.ws_bus_ref().log(
                "info",
                "账户",
                format!("[私有 WS] {} 数据已恢复", self.ws_account_tag()),
            );
        }
        self.ws_bus_ref().publish(crate::bus::AppEvent::AccountLive(published));
    }

    /// Complete a full account/positions WS frame: mark the socket healthy, clear
    /// `degraded` (logging recovery once), and publish `live` **exactly once**.
    /// Eliminates the double-publish race where callers called both `note_ws_frame()`
    /// and `self.bus.publish(AppEvent::AccountLive(live))`.
    fn publish_ws_recovered_live(&self, mut live: crate::core::types::AccountLive) {
        if !self.ws_running_flag().load(Ordering::Acquire) {
            return;
        }
        let (was_degraded, should_log_recovery) = {
            let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
            st.on_frame(Instant::now());
            st.clear_degraded_and_check_recovery()
        };
        let status = crate::core::util::live_status(true, false).to_string();
        let had_stale_live = live.degraded
            || live.error.is_some()
            || live.status != status
            || live.source != "ws";
        let has_last_error = self
            .last_error_lock()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        live.status = status.clone();
        live.source = "ws".to_string();
        live.degraded = false;
        live.error = None;
        if was_degraded || had_stale_live || has_last_error {
            let mut map = crate::core::util::write_recover(self.live_map_ref());
            if !self.ws_running_flag().load(Ordering::Acquire) {
                return;
            }
            *self.last_error_lock().lock().unwrap_or_else(|e| e.into_inner()) = None;
            if let Some(entry) = map.get_mut(self.ws_account_id()) {
                entry.status = status;
                entry.source = "ws".to_string();
                entry.degraded = false;
                entry.error = None;
            }
        }
        self.ws_bus_ref().publish(crate::bus::AppEvent::AccountLive(live));
        if should_log_recovery {
            self.ws_log("info", format!("[私有 WS] {} 数据已恢复", self.ws_account_tag()));
        }
    }

    /// Publish a locally-estimated fill delta `AccountLive` without clearing
    /// `degraded` or `last_error`. Fill-only WS frames are not full account/position
    /// snapshots and must not suppress degraded REST takeover polling.
    fn publish_ws_estimated_live(&self, live: crate::core::types::AccountLive) {
        if !self.ws_running_flag().load(Ordering::Acquire) {
            return;
        }
        self.note_ws_heartbeat();
        self.ws_bus_ref().publish(crate::bus::AppEvent::AccountLive(live));
    }

    /// Apply a balance-only WS frame without clearing `degraded` or `last_error`.
    /// Refreshes heartbeat timestamp, derives `(status, source, degraded, prev_err)`
    /// under strict acyclic lock order (`live -> last_error`), invokes `patch` to
    /// update the venue's snapshot & live entry, and publishes once.
    fn patch_ws_balance_live<F>(&self, rest_ok: bool, patch: F)
    where
        F: FnOnce(
            &mut HashMap<String, crate::core::types::AccountLive>,
            WsBalanceLiveMeta,
        ) -> WsLivePatch,
    {
        if !self.ws_running_flag().load(Ordering::Acquire) {
            return;
        }
        self.note_ws_heartbeat();
        let (ws_healthy, degraded) = {
            let st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
            (st.is_healthy(), st.degraded)
        };
        let source_static: &'static str = if ws_healthy { "ws" } else { "rest" };
        let published = {
            let mut map = crate::core::util::write_recover(self.live_map_ref());
            if !self.ws_running_flag().load(Ordering::Acquire) {
                return;
            }
            let baseline_ok = rest_ok
                || map
                    .get(self.ws_account_id())
                    .is_some_and(|e| e.status == "connected" && !e.degraded && e.ts > 0);
            let ok = (rest_ok || ws_healthy) && baseline_ok;
            let prev_err = self
                .last_error_lock()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let status = crate::core::util::live_status(ok, prev_err.is_some()).to_string();
            let meta = WsBalanceLiveMeta {
                status,
                source: source_static.to_string(),
                degraded,
                error: prev_err,
                ts: crate::core::util::now_ms(),
            };
            patch(&mut map, meta)
        };
        match published {
            WsLivePatch::Publish(live) => {
                self.ws_bus_ref().publish(crate::bus::AppEvent::AccountLive(*live));
            }
            WsLivePatch::FallbackPublish => {
                self.ws_publish_live(source_static);
            }
            WsLivePatch::Skip => {}
        }
    }

    fn mark_ws_disconnected(&self) {
        {
            let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
            st.on_disconnect();
        }
        self.set_ws_degraded("WS 已断开");
    }

    fn set_ws_degraded(&self, reason: &str) {
        let mut st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
        if st.degraded {
            return;
        }
        st.degraded = true;
        drop(st);
        self.ws_log(
            "warn",
            format!(
                "[私有 WS] {} 数据降级：{reason}，切换 REST 兜底",
                self.ws_account_tag()
            ),
        );
        self.ws_patch_live_status("rest");
    }

    fn ws_health_tick(&self) {
        let now = Instant::now();
        let (degraded_now, degraded_secs) = {
            let st = self.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
            (st.is_degraded_at(now), st.degraded_after.as_secs())
        };
        if degraded_now {
            self.set_ws_degraded(&format!("WS {degraded_secs} 秒无帧"));
        } else {
            self.touch_live_ts();
        }
    }

    fn touch_live_ts(&self) {
        if !self.ws_running_flag().load(Ordering::Acquire) {
            return;
        }
        let mut map = crate::core::util::write_recover(self.live_map_ref());
        if !self.ws_running_flag().load(Ordering::Acquire) {
            return;
        }
        if let Some(entry) = map.get_mut(self.ws_account_id()) {
            entry.ts = crate::core::util::now_ms();
        }
    }
}

/// Shared post-poll open-order reconciliation for private WS reconnects (`attempt > 0`).
pub(crate) async fn sync_orders_on_reconnect(
    adapter: &dyn crate::venues::ExchangeAdapter,
    orders: &crate::store::orders::OrderStore,
    sync: Option<&crate::market::sync::SyncManager>,
    bus: &crate::bus::EventBus,
    account_id: &str,
    attempt: u32,
    can_sync_orders: bool,
) {
    if attempt > 0 && can_sync_orders {
        let _ = crate::reconcile::sync_open_orders_for_adapter(
            adapter, orders, sync, bus, account_id,
        )
        .await;
    }
}

/// Measured REST round-trip latency in milliseconds (never wall-clock frame age).
pub(crate) fn latency_ms_from(last_rest_rtt: &Mutex<Option<Duration>>) -> Option<u64> {
    last_rest_rtt
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .map(|r| r.as_millis() as u64)
}

/// Record REST health + optional RTT measurement before republishing `AccountLive`.
pub(crate) fn record_rest_state(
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

/// Snapshot fields shared by [`VenueBase::publish_ws_or_rest_live`].
pub(crate) struct LiveSnapshotPayload {
    pub(crate) equity_usd: f64,
    pub(crate) available_usd: Option<f64>,
    pub(crate) pnl_usd: Option<f64>,
    pub(crate) currency: String,
    pub(crate) positions: Vec<crate::core::types::LivePosition>,
}

/// Implement [`AccountWsLifecycle`] for any venue adapter that dereferences to
/// [`VenueBase`] and exposes `account_tag`, `log`, `publish_live`, and `patch_live_status`.
macro_rules! impl_account_ws_lifecycle {
    ($adapter:ty) => {
        impl $crate::venues::common::AccountWsLifecycle for $adapter {
            fn ws_state_lock(&self) -> &std::sync::Mutex<$crate::venues::common::AccountWsState> {
                &self.ws_state
            }
            fn live_map_ref(
                &self,
            ) -> &std::sync::RwLock<
                std::collections::HashMap<String, $crate::core::types::AccountLive>,
            > {
                &self.live
            }
            fn last_error_lock(&self) -> &std::sync::Mutex<Option<String>> {
                &self.last_error
            }
            fn ws_running_flag(&self) -> &std::sync::atomic::AtomicBool {
                &self.running
            }
            fn ws_bus_ref(&self) -> &$crate::bus::EventBus {
                &self.bus
            }
            fn ws_account_id(&self) -> &str {
                &self.account_id
            }
            fn ws_account_tag(&self) -> String {
                self.account_tag()
            }
            fn ws_log(&self, level: &str, msg: String) {
                self.log(level, msg);
            }
            fn ws_publish_live(&self, source: &'static str) {
                self.publish_live(source);
            }
            fn ws_reconnect_notify(&self) -> Option<std::sync::Arc<tokio::sync::Notify>> {
                Some($crate::core::util::lock_recover(&self.ws_state).reconnect_notify())
            }
            fn ws_patch_live_status(&self, source: &'static str) {
                self.patch_live_status(Some(source));
            }
        }
    };
}
pub(crate) use impl_account_ws_lifecycle;

/// Shared runtime state embedded in all venue adapters (7 canonical venues) via `Deref<Target = VenueBase>`.
/// Public so `pub struct *Adapter` can expose `impl Deref<Target = VenueBase>` without `E0446`;
/// all fields remain crate-private.
pub struct VenueBase {
    pub(crate) id: String,
    pub(crate) venue_label: &'static str,
    pub(crate) transport: WsTransportProfile,
    pub(crate) account_id: String,
    pub(crate) bus: crate::bus::EventBus,
    pub(crate) live: Arc<std::sync::RwLock<HashMap<String, crate::core::types::AccountLive>>>,
    pub(crate) running: Arc<AtomicBool>,
    pub(crate) rest_ok: AtomicBool,
    pub(crate) last_error: Mutex<Option<String>>,
    pub(crate) last_rest_rtt: Mutex<Option<Duration>>,
    pub(crate) cool_down: CoolDown,
    pub(crate) orders: Arc<crate::store::orders::OrderStore>,
    pub(crate) reconcile: Arc<crate::reconcile::ReconcileState>,
    pub(crate) wake: Arc<tokio::sync::Notify>,
    pub(crate) ws_state: Mutex<AccountWsState>,
    pub(crate) last_poll: Mutex<Option<Instant>>,
    pub(crate) stop: Arc<tokio::sync::Notify>,
    /// Flash-0 position stickiness: consecutive empty REST snapshots while a previous
    /// non-zero position snapshot existed (require 2 consecutive empties before clearing).
    pub(crate) empty_pos_streak: Mutex<u8>,
}

impl VenueBase {
    pub fn new(
        id: &str,
        account_id: String,
        bus: crate::bus::EventBus,
        live: Arc<std::sync::RwLock<HashMap<String, crate::core::types::AccountLive>>>,
        orders: Arc<crate::store::orders::OrderStore>,
        reconcile: Arc<crate::reconcile::ReconcileState>,
    ) -> Self {
        Self {
            id: id.to_string(),
            venue_label: "",
            transport: WsTransportProfile::STANDARD,
            account_id,
            bus,
            live,
            running: Arc::new(AtomicBool::new(false)),
            rest_ok: AtomicBool::new(false),
            last_error: Mutex::new(None),
            last_rest_rtt: Mutex::new(None),
            cool_down: CoolDown::new(),
            orders,
            reconcile,
            wake: Arc::new(tokio::sync::Notify::new()),
            ws_state: Mutex::new(AccountWsState::default()),
            last_poll: Mutex::new(None),
            stop: Arc::new(tokio::sync::Notify::new()),
            empty_pos_streak: Mutex::new(0),
        }
    }

    pub fn from_venue(venue: &dyn crate::venues::Venue, ctx: &crate::venues::VenueCtx) -> Self {
        let profile = venue.transport_profile();
        let mut base = Self::new(
            venue.id(),
            ctx.account_id.clone(),
            ctx.bus.clone(),
            ctx.live.clone(),
            ctx.orders.clone(),
            ctx.reconcile.clone(),
        );
        base.venue_label = venue.display_name();
        base.transport = profile;
        base.ws_state = Mutex::new(AccountWsState::new(
            profile.degraded_after,
            profile.silence_disconnect,
        ));
        base
    }

    #[cfg(test)]
    pub fn from_ctx(id: &str, ctx: &crate::venues::VenueCtx) -> Self {
        Self::new(
            id,
            ctx.account_id.clone(),
            ctx.bus.clone(),
            ctx.live.clone(),
            ctx.orders.clone(),
            ctx.reconcile.clone(),
        )
    }

    #[cfg(test)]
    pub fn with_ws_thresholds(
        mut self,
        degraded_after: Duration,
        silence_disconnect: Duration,
    ) -> Self {
        self.ws_state = Mutex::new(AccountWsState::new(degraded_after, silence_disconnect));
        self
    }

    pub(crate) fn check_cool(&self) -> VenueResult<()> {
        let label = if self.venue_label.is_empty() {
            self.id.as_str()
        } else {
            self.venue_label
        };
        self.cool_down.check(label)
    }

    pub(crate) fn check_cool_risk_reducing(&self) -> VenueResult<()> {
        let label = if self.venue_label.is_empty() {
            self.id.as_str()
        } else {
            self.venue_label
        };
        self.cool_down.check_risk_reducing(label)
    }

    #[cfg(test)]
    pub(crate) fn note_cool(&self, code: i64) {
        self.cool_down.note(Some(code), 120);
    }

    pub(crate) fn http(&self) -> reqwest::Client {
        crate::net::shared_http_client()
    }

    pub(crate) fn account_tag(&self) -> String {
        self.bus.account_tag_with_exchange(&self.account_id, &self.id)
    }

    pub(crate) fn log(&self, level: &str, message: String) {
        self.bus.log(level, "账户", message);
    }

    /// Shared `AccountLive` assembly & publication for venues whose connectivity is
    /// `rest_ok || ws_healthy` (Arcus, Lighter, RH Lighter, Arch, PopDEX).
    pub(crate) fn publish_ws_or_rest_live(&self, payload: LiveSnapshotPayload) {
        let (ws_healthy, degraded) = {
            let st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            (st.is_healthy(), st.degraded)
        };
        let rest_ok = self.rest_ok.load(Ordering::SeqCst);
        let baseline_ok = rest_ok || crate::core::util::lock_recover(&self.last_poll).is_some();
        let ok = (rest_ok || ws_healthy) && baseline_ok;
        let error = self.last_error.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let status = crate::core::util::live_status(ok, error.is_some()).to_string();
        let live = crate::core::types::AccountLive {
            account_id: self.account_id.clone(),
            adapter_id: self.id.clone(),
            wallet_key: None,
            status,
            latency_ms: latency_ms_from(&self.last_rest_rtt),
            equity_usd: payload.equity_usd,
            available_usd: payload.available_usd,
            pnl_usd: payload.pnl_usd,
            currency: payload.currency,
            positions: payload.positions,
            source: if ws_healthy { "ws" } else { "rest" }.to_string(),
            degraded,
            error,
            ts: crate::core::util::now_ms(),
        };
        {
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(Ordering::Acquire) {
                return;
            }
            map.insert(self.account_id.clone(), live.clone());
        }
        self.bus.publish(crate::bus::AppEvent::AccountLive(live));
    }

    /// Patch ONLY connectivity/status/degraded/error/source/latency_ms/ts in-place
    /// on an existing `AccountLive` entry without overwriting `entry.positions`.
    /// Returns `true` if an existing entry was patched and published, or `false`
    /// if the adapter is stopped or no entry exists yet.
    pub(crate) fn patch_live_status_in_place(&self, source_override: Option<&'static str>) -> bool {
        let (ws_healthy, degraded) = {
            let st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            (st.is_healthy(), st.degraded)
        };
        let rest_ok = self.rest_ok.load(Ordering::SeqCst);
        let baseline_ok = rest_ok || crate::core::util::lock_recover(&self.last_poll).is_some();
        let ok = (rest_ok || ws_healthy) && baseline_ok;
        let error = self.last_error.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let status = crate::core::util::live_status(ok, error.is_some()).to_string();
        let latency_ms = latency_ms_from(&self.last_rest_rtt);
        let source = source_override
            .unwrap_or(if ws_healthy { "ws" } else { "rest" })
            .to_string();
        let patched = {
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(Ordering::Acquire) {
                return false;
            }
            if let Some(entry) = map.get_mut(&self.account_id) {
                entry.status = status;
                entry.degraded = degraded;
                entry.error = error;
                entry.source = source;
                entry.latency_ms = latency_ms;
                entry.ts = crate::core::util::now_ms();
                Some(entry.clone())
            } else {
                None
            }
        };
        if let Some(live) = patched {
            self.bus.publish(crate::bus::AppEvent::AccountLive(live));
            true
        } else {
            false
        }
    }

    pub(crate) fn patch_live_status_with<F: FnOnce(&'static str)>(
        &self,
        source: Option<&'static str>,
        fallback_publish: F,
    ) {
        if !self.patch_live_status_in_place(source) {
            fallback_publish(source.unwrap_or("rest"));
        }
    }

    pub(crate) fn set_rest_with<F: FnOnce(&'static str)>(
        &self,
        ok: bool,
        rtt: Option<Duration>,
        publish: F,
    ) {
        record_rest_state(&self.rest_ok, &self.last_rest_rtt, ok, rtt);
        if !ok {
            if !self.patch_live_status_in_place(None) {
                publish("rest");
            }
            return;
        }
        publish("rest");
    }
    /// Apply flash-0 stickiness to `next_positions`, preserve `next_pnl` from `prev_pnl`
    /// when held sticky, and schedule a 1s delayed re-poll wake on `self.wake`.
    /// Must be called under `self.live.write()` (`live -> empty_pos_streak`).
    pub(crate) fn apply_flash0_and_schedule_repoll<P: Copy>(
        &self,
        prev_positions: &[crate::core::types::LivePosition],
        prev_pnl: P,
        next_positions: &mut Vec<crate::core::types::LivePosition>,
        next_pnl: &mut P,
        live_is_empty: bool,
        force: bool,
    ) -> bool {
        let held_sticky = {
            let mut streak = crate::core::util::lock_recover(&self.empty_pos_streak);
            apply_flash0_stickiness(
                prev_positions,
                next_positions,
                &mut streak,
                live_is_empty,
                force,
            )
        };
        if held_sticky {
            *next_pnl = prev_pnl;
            if tokio::runtime::Handle::try_current().is_ok() {
                let wake = Arc::clone(&self.wake);
                let running = Arc::clone(&self.running);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if running.load(Ordering::Acquire) {
                        wake.notify_one();
                    }
                });
            }
        }
        held_sticky
    }

    /// Unified REST polled-snapshot pipeline shared by `arcus` and `lighter`.
    /// Preserves strict acyclic lock order `live -> {reconcile, empty_pos_streak, snapshot, last_error}`
    /// and schedules any 1s Flash-0 re-poll outside the `live` write lock.
    pub(crate) fn apply_polled_snapshot<S, FPrev, FCommit>(
        &self,
        snapshot_lock: &Mutex<S>,
        mut payload: LiveSnapshotPayload,
        force: bool,
        started: Instant,
        prev_extract: FPrev,
        commit_snapshot: FCommit,
    ) -> bool
    where
        FPrev: FnOnce(&S) -> (Vec<crate::core::types::LivePosition>, Option<f64>),
        FCommit: FnOnce(&mut S, &[crate::core::types::LivePosition], Option<f64>, bool),
    {
        if !force && self.reconcile.in_grace(&self.account_id) {
            return false;
        }
        let rtt = started.elapsed();
        let (live, held_sticky, recovered_by_rest) = {
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(Ordering::Acquire) {
                return false;
            }
            if !self.reconcile.accept_snapshot(&self.account_id, started) {
                drop(map);
                record_rest_state(&self.rest_ok, &self.last_rest_rtt, true, Some(rtt));
                return false;
            }
            let (ws_healthy, degraded, recovered_by_rest) = {
                let mut st = crate::core::util::lock_recover(&self.ws_state);
                let recovered = if st.subscribed && st.degraded && !st.is_degraded_at(Instant::now())
                {
                    st.clear_degraded_and_check_recovery().1
                } else {
                    false
                };
                (st.is_healthy(), st.degraded, recovered)
            };
            let (prev_positions, prev_pnl) = {
                let prev = crate::core::util::lock_recover(snapshot_lock);
                prev_extract(&prev)
            };
            let live_is_empty = map
                .get(&self.account_id)
                .map(|l| l.positions.is_empty())
                .unwrap_or(false);
            let held_sticky = {
                let mut streak = crate::core::util::lock_recover(&self.empty_pos_streak);
                apply_flash0_stickiness(
                    &prev_positions,
                    &mut payload.positions,
                    &mut streak,
                    live_is_empty,
                    force,
                )
            };
            if held_sticky {
                payload.pnl_usd = prev_pnl;
            }
            let live = crate::core::types::AccountLive {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                wallet_key: None,
                status: crate::core::util::live_status(true, false).to_string(),
                latency_ms: Some(rtt.as_millis() as u64),
                equity_usd: payload.equity_usd,
                available_usd: payload.available_usd,
                pnl_usd: payload.pnl_usd,
                currency: payload.currency,
                positions: payload.positions.clone(),
                source: if ws_healthy { "ws" } else { "rest" }.to_string(),
                degraded,
                error: None,
                ts: crate::core::util::now_ms(),
            };
            map.insert(self.account_id.clone(), live.clone());
            {
                let mut snap_guard = crate::core::util::lock_recover(snapshot_lock);
                commit_snapshot(&mut snap_guard, &payload.positions, payload.pnl_usd, held_sticky);
            }
            *crate::core::util::lock_recover(&self.last_error) = None;
            // Lock order: `SyncManager.live -> ReconcileState -> OrderStore (ephemeral leaf)`.
            self.orders.note_snapshot(&self.account_id, started);
            (live, held_sticky, recovered_by_rest)
        };
        if recovered_by_rest {
            self.bus.log(
                "info",
                "账户",
                format!("[私有 WS] {} 数据已恢复", self.account_tag()),
            );
        }
        if held_sticky {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let running = Arc::clone(&self.running);
                let wake = Arc::clone(&self.wake);
                handle.spawn(async move {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if running.load(Ordering::Acquire) {
                        wake.notify_one();
                    }
                });
            }
        }
        record_rest_state(&self.rest_ok, &self.last_rest_rtt, true, Some(rtt));
        self.bus.publish(crate::bus::AppEvent::AccountLive(live));
        true
    }

    pub(crate) fn ws_healthy(&self) -> bool {
        let ws = crate::core::util::lock_recover(&self.ws_state);
        !ws.degraded && ws.session.is_some()
    }

    pub(crate) fn ws_degraded(&self) -> bool {
        crate::core::util::lock_recover(&self.ws_state).degraded
    }

    pub(crate) fn trigger_ws_reconnect(&self) {
        let notify = crate::core::util::lock_recover(&self.ws_state).reconnect_notify();
        notify.notify_one();
    }

    pub(crate) async fn poll_account_with<T, FFetch, FFut, FOk, FErr>(
        &self,
        venue_name: &str,
        force: bool,
        fetch: FFetch,
        on_ok: FOk,
        on_err: FErr,
    ) where
        FFetch: FnOnce() -> FFut,
        FFut: std::future::Future<Output = Result<T, String>>,
        FOk: FnOnce(T, Instant),
        FErr: FnOnce(),
    {
        if !force && self.reconcile.in_grace(&self.account_id) {
            return;
        }
        if self.cool_down.check(venue_name).is_err() {
            return;
        }
        let backoff_key = format!("{}:{}", self.id, self.account_id);
        if !force && !rest_poll_backoff_allows(&backoff_key) {
            return;
        }
        let started = Instant::now();
        let res = fetch().await;
        if !self.running.load(Ordering::Acquire) {
            return;
        }
        match res {
            Ok(val) => {
                *crate::core::util::lock_recover(&self.last_poll) = Some(Instant::now());
                rest_poll_record_ok(&backoff_key);
                on_ok(val, started);
            }
            Err(e) => {
                if let Some(suffix) = rest_poll_record_err(&backoff_key, &e) {
                    self.log(
                        "error",
                        format!("[REST] {} 账户轮询失败：{e}{suffix}", self.account_tag()),
                    );
                }
                *crate::core::util::lock_recover(&self.last_error) = Some(e);
                on_err();
            }
        }
    }

    pub(crate) fn group_and_append_fills(&self, fills: Vec<crate::core::types::TradeInfo>) {
        let mut by_cloid: Vec<(String, Vec<crate::core::types::TradeInfo>)> = Vec::new();
        for f in fills {
            match by_cloid.iter_mut().find(|(c, _)| *c == f.client_order_id) {
                Some((_, v)) => v.push(f),
                None => by_cloid.push((f.client_order_id.clone(), vec![f])),
            }
        }
        for (cloid, v) in by_cloid {
            self.orders.append_fills(&cloid, v);
        }
    }

    pub(crate) fn apply_ws_trade_fills<F>(
        &self,
        fills: &[crate::core::types::TradeInfo],
        sync: Option<&crate::market::sync::SyncManager>,
        is_snapshot: bool,
        note_reconcile: bool,
        recv: Instant,
        mut on_applied: F,
    ) -> Option<crate::core::types::AccountLive>
    where
        F: FnMut(&crate::core::types::TradeInfo, Instant),
    {
        let ws_healthy = self.ws_healthy();
        let ws_pushes_positions = sync
            .and_then(|s| s.adapter(&self.account_id))
            .is_none_or(|a| a.ws_pushes_position_snapshots());
        // Intentionally scoped per call / per WS frame (not persistent on self):
        // reconnecting replays the same anonymous fills in the same frame order,
        // so resetting occurrences per frame preserves reconnect replay idempotency
        // while still disambiguating identical fills inside a single frame.
        let mut anon_occ: Option<std::collections::HashMap<String, u32>> = None;
        let mut any_applied = false;
        let mut latest_live = None;
        for f in fills.iter() {
            if !f.quantity.is_finite()
                || f.quantity <= 0.0
                || !f.price.is_finite()
                || f.price <= 0.0
                || (!f.side.eq_ignore_ascii_case("buy") && !f.side.eq_ignore_ascii_case("sell"))
            {
                continue;
            }
            let (order_key, alias_key) = if !f.order_id.is_empty() {
                let alias = (!f.client_order_id.is_empty() && f.client_order_id != f.order_id)
                    .then_some(f.client_order_id.as_str());
                (f.order_id.as_str(), alias)
            } else {
                (f.client_order_id.as_str(), None)
            };
            let trade_key = if !f.trade_id.is_empty() && f.trade_id != "0" {
                f.trade_id.clone()
            } else {
                let base = format!(
                    "anon:{}:{}:{}:{}:{}:{}",
                    order_key,
                    f.symbol,
                    f.side.to_ascii_lowercase(),
                    f.timestamp,
                    f.quantity.to_bits(),
                    f.price.to_bits()
                );
                let occ = anon_occ
                    .get_or_insert_with(std::collections::HashMap::new)
                    .entry(base.clone())
                    .or_insert(0);
                *occ += 1;
                format!("{base}#{occ}")
            };
            let delta = self.orders.note_applied_trade_fill_with_alias(
                &self.account_id,
                order_key,
                alias_key,
                &trade_key,
                f.quantity,
            );
            if !is_snapshot && delta > 1e-12 && self.orders.fill_fresh(&self.account_id, recv) {
                any_applied = true;
                on_applied(f, recv);
                if !(ws_healthy && ws_pushes_positions) {
                    if let Some(sync) = sync {
                        if let Some(live) =
                            sync.apply_fill(&self.account_id, &f.symbol, &f.side, delta, f.price)
                        {
                            latest_live = Some(live);
                        }
                    }
                }
            }
        }
        if note_reconcile && !is_snapshot && any_applied {
            self.reconcile.note_fill_at(&self.account_id, recv);
        }
        latest_live
    }
}

/// Outbound heartbeat frame format for a private account WebSocket.
#[derive(Clone, Copy, Debug)]
pub(crate) enum PrivateWsPing {
    Protocol,
    Text(&'static str),
}

/// Unified private account WebSocket driver contract implemented by all 4
/// venue `account_ws` modules (eliminates duplicate reconnect / select /
/// heartbeat / zombie / RPC-hub loops).
#[async_trait::async_trait]
pub(crate) trait PrivateWsHandler:
    AccountWsLifecycle + crate::venues::ExchangeAdapter + std::ops::Deref<Target = VenueBase> + Sync
{
    fn ws_url(&self) -> &str;
    fn running_flag(&self) -> &AtomicBool {
        &self.running
    }
    fn stop_notify(&self) -> &tokio::sync::Notify {
        &self.stop
    }
    fn ws_bus(&self) -> &crate::bus::EventBus {
        &self.bus
    }
    fn ws_venue_label(&self) -> &'static str;
    fn ws_rpc_hub(&self) -> Option<&WsRpcHub> {
        None
    }
    fn rest_takeover_label(&self) -> &'static str {
        self.transport.degraded_poll_label
    }
    fn ping_mode(&self) -> PrivateWsPing {
        PrivateWsPing::Protocol
    }
    fn ping_interval(&self) -> Duration {
        self.transport.ping_interval
    }
    fn health_tick_interval(&self) -> Duration {
        self.transport.health_tick
    }
    fn auth_refresh_interval(&self) -> Option<Duration> {
        None
    }
    fn ws_sync_manager(&self) -> Option<&crate::market::sync::SyncManager> {
        None
    }
    fn ws_can_sync_orders(&self) -> bool {
        self.check_cool().is_ok()
    }
    async fn ws_poll_account_force(&self);
    /// Optional post-connect handshake (e.g. signed WS login).
    /// Returns `Ok(true)` to continue, `Ok(false)` on clean stop, or `Err((reason, fast))`.
    async fn on_ws_connected(
        &self,
        _ws: &mut crate::net::ws::WsStream,
    ) -> Result<bool, (String, bool)> {
        Ok(true)
    }
    async fn baseline_sync(&self, attempt: u32)
    where
        Self: Sized,
    {
        self.ws_poll_account_force().await;
        sync_orders_on_reconnect(
            self,
            &self.orders,
            self.ws_sync_manager(),
            &self.bus,
            &self.account_id,
            attempt,
            self.ws_can_sync_orders(),
        )
        .await;
    }
    async fn build_subscriptions(&self) -> Result<Vec<String>, String>;
    fn on_ws_text_frame(&self, text: &str) -> Result<Option<String>, (String, bool)>;
    fn on_ws_control_frame(&self) {
        self.note_ws_heartbeat();
    }
}

/// Shared outer reconnect loop + inner session select loop for private account WS.
pub(crate) async fn run_private_ws_loop<H: PrivateWsHandler>(h: &H) {
    let mut backoff = crate::net::ws::WsBackoff::new();
    let mut attempt = 0u32;
    let mut consecutive_fast = 0u32;
    let mut drop_tracker = WsDropTracker::new();
    let venue = h.ws_venue_label();
    while h.running_flag().load(Ordering::SeqCst) {
        let started = Instant::now();
        let outcome = {
            let session = run_private_ws_once(h, attempt);
            tokio::pin!(session);
            let recover_sleep = tokio::time::sleep(WsDropTracker::WINDOW);
            tokio::pin!(recover_sleep);
            let mut recover_armed = true;
            loop {
                tokio::select! {
                    res = &mut session => break res,
                    _ = &mut recover_sleep, if recover_armed => {
                        recover_armed = false;
                        consecutive_fast = 0;
                        backoff.reset();
                        if let Some(suppressed) = drop_tracker.on_recover() {
                            h.ws_log(
                                "info",
                                format!(
                                    "[私有 WS] {} [断线] 已重连恢复（近 30s 内共断线 {suppressed} 次）",
                                    h.ws_account_tag()
                                ),
                            );
                        }
                    }
                }
            }
        };
        if let Some(rpc) = h.ws_rpc_hub() {
            rpc.detach(&format!("{venue} 私有 WS 已断开"));
        }
        if !h.running_flag().load(Ordering::SeqCst) {
            break;
        }
        let elapsed = started.elapsed();
        backoff.maybe_reset(elapsed);
        let (reason, fast_reconnect) = match outcome {
            Ok(()) => ("连接结束".to_string(), false),
            Err((e, fast)) => (e, fast),
        };
        let wait = if fast_reconnect {
            consecutive_fast = consecutive_fast.saturating_add(1);
            if consecutive_fast > 3 {
                backoff.next_delay()
            } else {
                Duration::from_millis(500)
            }
        } else {
            consecutive_fast = 0;
            backoff.next_delay()
        };
        if let Some(count) = drop_tracker.on_drop(Instant::now()) {
            let summary_suffix = if count > 1 {
                format!("（近 30s 内共断线 {count} 次）")
            } else {
                String::new()
            };
            h.ws_log(
                "warn",
                format!(
                    "[私有 WS] {} [断线] {}{}，切换 {} REST 接管，{} 后重连",
                    h.ws_account_tag(),
                    crate::core::util::sanitize_error(&reason),
                    summary_suffix,
                    h.rest_takeover_label(),
                    crate::net::ws::format_delay(wait)
                ),
            );
        }
        h.mark_ws_disconnected();
        attempt += 1;
        let reconnect = h.ws_reconnect_notify();
        tokio::select! {
            _ = tokio::time::sleep(wait) => {}
            _ = async {
                match reconnect.as_ref() {
                    Some(n) => n.notified().await,
                    None => std::future::pending().await,
                }
            } => {
                backoff.reset();
            }
            _ = h.stop_notify().notified() => break,
        }
    }
}

async fn run_private_ws_once<H: PrivateWsHandler>(
    h: &H,
    attempt: u32,
) -> Result<(), (String, bool)> {
    use futures_util::StreamExt as _;
    use tokio_tungstenite::tungstenite::Message;

    let venue = h.ws_venue_label();
    let (mut ws, _) = crate::net::ws::connect_ws_tagged(
        h.ws_url(),
        crate::net::ws::WS_CONNECT_TIMEOUT,
        h.ws_bus(),
        "账户",
        "私有 WS",
    )
    .await
    .map_err(|e| (format!("账户 WS 连接失败：{e}"), false))?;

    if !h.on_ws_connected(&mut ws).await? {
        return Ok(());
    }
    let subs = h
        .build_subscriptions()
        .await
        .map_err(|e| (format!("账户 WS 构建订阅失败：{e}"), false))?;
    {
        let mut st = h.ws_state_lock().lock().unwrap_or_else(|e| e.into_inner());
        st.on_connect(Instant::now());
    }
    for sub in subs {
        crate::net::ws::ws_send_timeout(&mut ws, Message::Text(sub.into()))
            .await
            .map_err(|e| (format!("账户 WS 订阅失败：{e}"), false))?;
    }
    let (mut rpc_rx, mut urgent_rx) = if let Some(rpc) = h.ws_rpc_hub() {
        let (tx, rx) = mpsc::unbounded_channel::<String>();
        let (utx, urx) = mpsc::unbounded_channel::<String>();
        rpc.attach_with_priority(tx, utx);
        (Some(rx), Some(urx))
    } else {
        (None, None)
    };
    if attempt == 0 {
        h.ws_log("info", format!("[私有 WS] {} 已连接", h.ws_account_tag()));
    } else {
        h.ws_log(
            "info",
            format!(
                "[私有 WS] {} [已恢复] 重连成功（第 {attempt} 次），后台同步持仓与挂单",
                h.ws_account_tag()
            ),
        );
    }
    let mut baseline_fut = Some(Box::pin(tokio::time::timeout(
        Duration::from_secs(5),
        h.baseline_sync(attempt),
    )));

    let mut health_tick = tokio::time::interval(h.health_tick_interval());
    health_tick.tick().await;
    let mut ping_tick = tokio::time::interval(h.ping_interval());
    ping_tick.tick().await;
    let mut auth_refresh = h.auth_refresh_interval().map(tokio::time::interval);
    if let Some(ref mut t) = auth_refresh {
        t.tick().await;
    }

    let detach = |reason: &str| {
        if let Some(rpc) = h.ws_rpc_hub() {
            rpc.detach(reason);
        }
    };
    let reconnect = h.ws_reconnect_notify();

    loop {
        tokio::select! {
            sync_res = async {
                match baseline_fut.as_mut() {
                    Some(fut) => fut.await,
                    None => std::future::pending().await,
                }
            } => {
                baseline_fut = None;
                if sync_res.is_err() {
                    h.ws_log(
                        "warn",
                        format!(
                            "[私有 WS] {} 基线 REST 同步超过 5s，继续运行 WS 读取循环",
                            h.ws_account_tag()
                        ),
                    );
                }
            }
            msg = ws.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        if let Some(reply) = h.on_ws_text_frame(&text)? {
                            if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Text(reply.into())).await {
                                detach(&format!("{venue} 私有 WS 心跳回复超时"));
                                return Err((format!("账户 WS 心跳回复发送失败：{e}"), false));
                            }
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        h.on_ws_control_frame();
                        if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Pong(payload)).await {
                            detach(&format!("{venue} 私有 WS Pong 发送超时"));
                            return Err((format!("账户 WS Pong 发送失败：{e}"), false));
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {
                        h.on_ws_control_frame();
                    }
                    Some(Ok(Message::Close(_))) => {
                        return Err(("账户 WS 收到关闭帧".to_string(), false));
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => return Err((format!("账户 WS 读取失败：{e}"), false)),
                    None => return Err(("账户 WS 已关闭".to_string(), false)),
                }
            }
            outbound = async {
                match urgent_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                if let Some(frame) = outbound {
                    if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Text(frame.into())).await {
                        detach(&format!("{venue} 私有 WS 紧急 RPC 发送超时"));
                        return Err((format!("账户 WS 紧急 RPC 发送失败：{e}"), false));
                    }
                } else {
                    urgent_rx = None;
                }
            }
            outbound = async {
                match rpc_rx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                // Always prioritize any queued urgent frame before sending a normal frame.
                if let Some(urx) = urgent_rx.as_mut() {
                    while let Ok(uframe) = urx.try_recv() {
                        if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Text(uframe.into())).await {
                            detach(&format!("{venue} 私有 WS 紧急 RPC 发送超时"));
                            return Err((format!("账户 WS 紧急 RPC 发送失败：{e}"), false));
                        }
                    }
                }
                if let Some(frame) = outbound {
                    if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, Message::Text(frame.into())).await {
                        detach(&format!("{venue} 私有 WS RPC 发送超时"));
                        return Err((format!("账户 WS RPC 发送失败：{e}"), false));
                    }
                } else {
                    rpc_rx = None;
                }
            }
            _ = ping_tick.tick() => {
                let frame = match h.ping_mode() {
                    PrivateWsPing::Protocol => Message::Ping(Vec::new().into()),
                    PrivateWsPing::Text(txt) => Message::Text(txt.to_string().into()),
                };
                if let Err(e) = crate::net::ws::ws_send_timeout(&mut ws, frame).await {
                    detach(&format!("{venue} 私有 WS 心跳发送超时"));
                    return Err((format!("账户 WS 心跳发送失败：{e}"), false));
                }
            }
            _ = async {
                match auth_refresh.as_mut() {
                    Some(t) => { t.tick().await; }
                    None => std::future::pending().await,
                }
            } => {
                detach(&format!("{venue} 认证令牌满 6 小时轮换"));
                crate::net::ws::ws_close_timeout(&mut ws).await;
                return Err(("认证令牌满 6 小时，主动无缝重连续签".to_string(), true));
            }
            _ = health_tick.tick() => {
                h.ws_health_tick();
                let now = Instant::now();
                let (zombie, degraded_past_grace, silence_secs) = {
                    let st = h
                        .ws_state_lock()
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    (
                        st.is_zombie_at(now),
                        st.should_disconnect_degraded_at(now),
                        st.silence_disconnect.as_secs(),
                    )
                };
                if zombie {
                    detach(&format!("{venue} 私有 WS 僵尸连接重连"));
                    crate::net::ws::ws_close_timeout(&mut ws).await;
                    return Err((format!("账户 WS {silence_secs} 秒无帧，主动重连"), false));
                }
                if degraded_past_grace && h.ws_rpc_hub().is_some_and(|r| r.is_connected()) {
                    detach(&format!("{venue} 私有 WS 已降级，释放写通道并切换 REST"));
                    crate::net::ws::ws_close_timeout(&mut ws).await;
                    return Err(("账户 WS 降级，主动重连恢复写通道".to_string(), false));
                }
            }
            _ = async {
                match reconnect.as_ref() {
                    Some(n) => n.notified().await,
                    None => std::future::pending().await,
                }
            } => {
                detach(&format!("{venue} 代理配置变更，主动重连"));
                crate::net::ws::ws_close_timeout(&mut ws).await;
                return Err(("代理配置变更，主动重连".to_string(), true));
            }
            _ = h.stop_notify().notified() => {
                detach(&format!("{venue} 私有 WS 已停止"));
                crate::net::ws::ws_close_timeout(&mut ws).await;
                return Ok(());
            }
        }
        if !h.running_flag().load(Ordering::SeqCst) {
            detach(&format!("{venue} 私有 WS 已停止"));
            crate::net::ws::ws_close_timeout(&mut ws).await;
            return Ok(());
        }
    }
}

#[cfg(test)]
mod ws_rpc_waiter_tests {
    use super::*;

    #[test]
    fn ws_rpc_waiter_drop_cleans_pending_map() {
        let hub = WsRpcHub::new();
        let (tx, _rx) = mpsc::unbounded_channel();
        hub.attach(tx);
        {
            let _waiter = hub
                .enqueue("req-drop-1".to_string(), "{}".to_string())
                .expect("enqueue ok");
            assert_eq!(hub.inner.lock().unwrap().pending.len(), 1);
        }
        assert!(
            hub.inner.lock().unwrap().pending.is_empty(),
            "dropping WsRpcWaiter must remove its entry from pending"
        );
    }
}


/// Fetch server epoch milliseconds from an HTTP `Date` response header via `HEAD` (fallback `GET`).
pub(crate) async fn fetch_http_date_ms(http: &reqwest::Client, url: &str) -> Result<i64, String> {
    let resp = crate::net::send_read(|| http.head(url))
        .await
        .map_err(|_| "HEAD failed".to_string());
    let resp = match resp {
        Ok(r) => r,
        Err(_) => crate::net::send_read(|| http.get(url)).await?,
    };
    let date_str = resp
        .headers()
        .get(reqwest::header::DATE)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| "响应缺少 HTTP Date 头".to_string())?;
    let dt = chrono::DateTime::parse_from_rfc2822(date_str)
        .map_err(|e| format!("解析 HTTP Date 失败：{e}"))?;
    Ok(dt.timestamp_millis())
}

const REST_POLL_LOG_THROTTLE: Duration = Duration::from_secs(30);

#[derive(Default)]
struct RestPollErrorState {
    consecutive_failures: u32,
    last_error: Option<String>,
    last_logged_at: Option<Instant>,
    next_allowed_at: Option<Instant>,
    suppressed_since_log: u32,
}

static REST_POLL_BACKOFF: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<String, RestPollErrorState>>,
> = std::sync::OnceLock::new();

fn rest_poll_backoff_map(
) -> &'static std::sync::Mutex<std::collections::HashMap<String, RestPollErrorState>> {
    REST_POLL_BACKOFF.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn rest_poll_backoff_delay(consecutive_failures: u32) -> Duration {
    let shift = consecutive_failures.saturating_sub(1).min(3);
    Duration::from_secs(1u64 << shift)
}

/// Returns `true` when the adapter's REST fallback poll backoff window has elapsed.
pub(crate) fn rest_poll_backoff_allows(key: &str) -> bool {
    let map = rest_poll_backoff_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    match map.get(key).and_then(|s| s.next_allowed_at) {
        Some(until) => Instant::now() >= until,
        None => true,
    }
}

/// Reset consecutive REST poll failure backoff and log throttle on success.
pub(crate) fn rest_poll_record_ok(key: &str) {
    let mut map = rest_poll_backoff_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.remove(key);
}

/// Remove any cached REST poll backoff state for a disconnected/deleted account.
pub fn rest_poll_clear(key: &str) {
    let mut map = rest_poll_backoff_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.remove(key);
}

/// Record a REST poll failure: advances exponential backoff (`1s -> 2s -> 4s -> 8s`)
/// and returns `Some(suffix)` only when the error should be logged (first failure,
/// error message change, or after 30s throttle interval).
pub(crate) fn rest_poll_record_err(key: &str, err: &str) -> Option<String> {
    rest_poll_record_err_at(key, err, Instant::now())
}

fn rest_poll_record_err_at(key: &str, err: &str, now: Instant) -> Option<String> {
    let mut map = rest_poll_backoff_map()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let st = map.entry(key.to_string()).or_default();
    st.consecutive_failures = st.consecutive_failures.saturating_add(1);
    let delay = rest_poll_backoff_delay(st.consecutive_failures);
    st.next_allowed_at = Some(now + delay);

    let msg_changed = st.last_error.as_deref() != Some(err);
    let throttle_elapsed = st
        .last_logged_at
        .is_none_or(|t| now.saturating_duration_since(t) >= REST_POLL_LOG_THROTTLE);
    if st.consecutive_failures == 1 || msg_changed || throttle_elapsed {
        let suppressed = st.suppressed_since_log;
        st.suppressed_since_log = 0;
        st.last_error = Some(err.to_string());
        st.last_logged_at = Some(now);
        let suffix = if suppressed > 0 {
            format!("（已抑制 {suppressed} 次重复错误，退避 {}s）", delay.as_secs())
        } else if st.consecutive_failures > 1 {
            format!("（连续失败 {} 次，退避 {}s）", st.consecutive_failures, delay.as_secs())
        } else {
            String::new()
        };
        Some(suffix)
    } else {
        st.suppressed_since_log = st.suppressed_since_log.saturating_add(1);
        None
    }
}

#[cfg(test)]
mod rest_poll_backoff_tests {
    use super::*;

    #[test]
    fn backoff_scales_1_2_4_8_dedups_and_resets_on_ok() {
        let key = "test_adapter:acc_backoff_1";
        let t0 = Instant::now();
        assert_eq!(rest_poll_backoff_delay(1), Duration::from_secs(1));
        assert_eq!(rest_poll_backoff_delay(2), Duration::from_secs(2));
        assert_eq!(rest_poll_backoff_delay(3), Duration::from_secs(4));
        assert_eq!(rest_poll_backoff_delay(4), Duration::from_secs(8));
        assert_eq!(rest_poll_backoff_delay(9), Duration::from_secs(8));

        // First error logs immediately.
        assert_eq!(rest_poll_record_err_at(key, "HTTP 502", t0), Some(String::new()));
        // Duplicate error inside throttle window is suppressed.
        assert_eq!(
            rest_poll_record_err_at(key, "HTTP 502", t0 + Duration::from_secs(1)),
            None
        );
        // Error message change logs immediately with suppressed count.
        let changed = rest_poll_record_err_at(key, "HTTP 503", t0 + Duration::from_secs(3));
        assert!(changed.as_deref().is_some_and(|s| s.contains("已抑制 1 次")));
        // Same error after 30s throttle logs again.
        let periodic = rest_poll_record_err_at(key, "HTTP 503", t0 + Duration::from_secs(35));
        assert!(periodic.is_some());
        // Recovery resets state.
        rest_poll_record_ok(key);
        assert!(rest_poll_backoff_allows(key));
        assert_eq!(
            rest_poll_record_err_at(key, "HTTP 503", t0 + Duration::from_secs(36)),
            Some(String::new())
        );
        rest_poll_record_ok(key);
    }

    #[test]
    fn rest_poll_clear_removes_backoff_state() {
        let key = "test_adapter:acc_clear_1";
        let t0 = Instant::now();
        let _ = rest_poll_record_err_at(key, "HTTP 500", t0);
        assert!(!rest_poll_backoff_allows(key));
        rest_poll_clear(key);
        assert!(rest_poll_backoff_allows(key));
        assert_eq!(
            rest_poll_record_err_at(key, "HTTP 500", t0 + Duration::from_millis(10)),
            Some(String::new())
        );
        rest_poll_clear(key);
    }

    struct DummyWsLifecycle {
        ws_state: Mutex<AccountWsState>,
        live: std::sync::RwLock<HashMap<String, crate::core::types::AccountLive>>,
        last_error: Mutex<Option<String>>,
        running: AtomicBool,
        bus: crate::bus::EventBus,
        logs: Mutex<Vec<(String, String)>>,
    }

    impl DummyWsLifecycle {
        fn new() -> Self {
            Self {
                ws_state: Mutex::new(AccountWsState::new(Duration::from_secs(30), Duration::from_secs(90))),
                live: std::sync::RwLock::new(HashMap::new()),
                last_error: Mutex::new(None),
                running: AtomicBool::new(true),
                bus: crate::bus::EventBus::new(16),
                logs: Mutex::new(Vec::new()),
            }
        }
    }

    impl AccountWsLifecycle for DummyWsLifecycle {
        fn ws_state_lock(&self) -> &Mutex<AccountWsState> {
            &self.ws_state
        }
        fn live_map_ref(&self) -> &std::sync::RwLock<HashMap<String, crate::core::types::AccountLive>> {
            &self.live
        }
        fn last_error_lock(&self) -> &Mutex<Option<String>> {
            &self.last_error
        }
        fn ws_running_flag(&self) -> &AtomicBool {
            &self.running
        }
        fn ws_bus_ref(&self) -> &crate::bus::EventBus {
            &self.bus
        }
        fn ws_account_id(&self) -> &str {
            "acc-contract"
        }
        fn ws_account_tag(&self) -> String {
            "dummy:acc-contract".to_string()
        }
        fn ws_log(&self, level: &str, msg: String) {
            self.logs.lock().unwrap().push((level.to_string(), msg));
        }
        fn ws_publish_live(&self, _source: &'static str) {}
    }

    #[test]
    fn account_ws_lifecycle_publish_recovered_emits_single_event_and_clears_degraded() {
        let ws = DummyWsLifecycle::new();
        {
            let mut st = ws.ws_state.lock().unwrap();
            st.ever_healthy = true;
            st.degraded = true;
        }
        *ws.last_error.lock().unwrap() = Some("stale ws error".to_string());
        let mut seed = test_support::test_live("acc-contract", "dummy", "USDC", 1200.0, vec![]);
        seed.degraded = true;
        seed.error = Some("stale ws error".to_string());
        ws.live.write().unwrap().insert("acc-contract".to_string(), seed);
        let mut rx = ws.bus.subscribe();
        let live = test_support::test_live("acc-contract", "dummy", "USDC", 1200.0, vec![]);

        ws.publish_ws_recovered_live(live);

        assert!(!ws.ws_state.lock().unwrap().degraded);
        assert!(ws.last_error.lock().unwrap().is_none());
        let stored = ws.live.read().unwrap().get("acc-contract").cloned().unwrap();
        assert!(!stored.degraded);
        assert_eq!(stored.source, "ws");
        assert!(stored.error.is_none());
        let ev1 = rx.try_recv().expect("must emit exactly one AccountLive event");
        match ev1 {
            crate::bus::AppEvent::AccountLive(a) => {
                assert_eq!(a.account_id, "acc-contract");
                assert!(!a.degraded);
                assert_eq!(a.source, "ws");
            }
            other => panic!("unexpected event: {other:?}"),
        }
        assert!(
            rx.try_recv().is_err(),
            "publish_ws_recovered_live must never double-publish AccountLive"
        );
        assert_eq!(ws.logs.lock().unwrap().len(), 1);
    }

    #[test]
    fn account_ws_lifecycle_publish_estimated_preserves_degraded_and_error() {
        let ws = DummyWsLifecycle::new();
        {
            let mut st = ws.ws_state.lock().unwrap();
            st.ever_healthy = true;
            st.degraded = true;
        }
        *ws.last_error.lock().unwrap() = Some("degraded ws".to_string());
        let mut seed = test_support::test_live("acc-contract", "dummy", "USDC", 1200.0, vec![]);
        seed.degraded = true;
        seed.source = "rest".to_string();
        seed.error = Some("degraded ws".to_string());
        ws.live.write().unwrap().insert("acc-contract".to_string(), seed.clone());
        let mut rx = ws.bus.subscribe();

        ws.publish_ws_estimated_live(seed);

        assert!(ws.ws_state.lock().unwrap().degraded, "fill-only estimate must not clear degraded");
        assert_eq!(ws.last_error.lock().unwrap().as_deref(), Some("degraded ws"));
        let stored = ws.live.read().unwrap().get("acc-contract").cloned().unwrap();
        assert!(stored.degraded);
        assert_eq!(stored.source, "rest");
        assert_eq!(stored.error.as_deref(), Some("degraded ws"));
        let ev = rx.try_recv().expect("must publish estimated AccountLive once");
        match ev {
            crate::bus::AppEvent::AccountLive(a) => {
                assert!(a.degraded);
                assert_eq!(a.source, "rest");
            }
            other => panic!("unexpected event: {other:?}"),
        }
        assert!(rx.try_recv().is_err());
        assert!(ws.logs.lock().unwrap().is_empty(), "must not log false recovery");
    }

    #[test]
    fn account_ws_lifecycle_publish_recovered_clears_rest_error_even_when_ws_not_degraded() {
        let ws = DummyWsLifecycle::new();
        ws.ws_state.lock().unwrap().degraded = false;
        *ws.last_error.lock().unwrap() = Some("REST timeout".to_string());
        let mut seed = test_support::test_live("acc-contract", "dummy", "USDC", 1000.0, vec![]);
        seed.status = "error".to_string();
        seed.error = Some("REST timeout".to_string());
        ws.live.write().unwrap().insert("acc-contract".to_string(), seed.clone());

        let mut rx = ws.bus.subscribe();
        ws.publish_ws_recovered_live(seed);

        let ev = rx.try_recv().expect("must publish AccountLive once");
        match ev {
            crate::bus::AppEvent::AccountLive(l) => {
                assert_eq!(l.status, "connected");
                assert_eq!(l.source, "ws");
                assert!(!l.degraded);
                assert_eq!(l.error, None);
            }
            other => panic!("unexpected event: {other:?}"),
        }
        assert!(rx.try_recv().is_err(), "must publish exactly once");
        assert_eq!(*ws.last_error.lock().unwrap(), None);
        let stored = ws.live.read().unwrap().get("acc-contract").unwrap().clone();
        assert_eq!(stored.status, "connected");
        assert_eq!(stored.source, "ws");
        assert!(!stored.degraded);
        assert_eq!(stored.error, None);
    }

    #[test]
    fn account_ws_lifecycle_balance_patch_preserves_degraded_and_error() {
        let ws = DummyWsLifecycle::new();
        ws.ws_state.lock().unwrap().degraded = true;
        *ws.last_error.lock().unwrap() = Some("REST timeout".to_string());
        let seed = test_support::test_live("acc-contract", "dummy", "USDC", 1000.0, vec![]);
        ws.live.write().unwrap().insert("acc-contract".to_string(), seed);
        let mut rx = ws.bus.subscribe();

        ws.patch_ws_balance_live(false, |map, meta| {
            let Some(entry) = map.get_mut("acc-contract") else {
                return WsLivePatch::Skip;
            };
            entry.equity_usd = 1050.0;
            meta.apply_to(entry, Some(42));
            WsLivePatch::Publish(Box::new(entry.clone()))
        });

        assert!(ws.ws_state.lock().unwrap().degraded, "balance-only frame must not clear degraded");
        assert_eq!(
            ws.last_error.lock().unwrap().as_deref(),
            Some("REST timeout"),
            "balance-only frame must not clear last_error"
        );
        let ev = rx.try_recv().expect("must publish patched AccountLive");
        match ev {
            crate::bus::AppEvent::AccountLive(a) => {
                assert_eq!(a.equity_usd, 1050.0);
                assert!(a.degraded);
                assert_eq!(a.source, "rest");
                assert_eq!(a.status, "error");
                assert_eq!(a.error.as_deref(), Some("REST timeout"));
                assert_eq!(a.latency_ms, Some(42));
            }
            other => panic!("unexpected event: {other:?}"),
        }
        assert!(rx.try_recv().is_err());
    }
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) mod test_support {
    use std::sync::Arc;

    use crate::bus::EventBus;
    use crate::core::types::{AccountLive, LivePosition, OrderInfo, OrderStatus};
    use crate::store::orders::OrderStore;

    pub(crate) fn test_bus() -> EventBus {
        EventBus::new(64)
    }

    pub(crate) fn test_orders() -> Arc<OrderStore> {
        Arc::new(OrderStore::new())
    }

    pub(crate) fn test_pos(symbol: &str, side: &str, qty: f64, entry: f64, mark: f64) -> LivePosition {
        let upnl = if side == "long" {
            (mark - entry) * qty
        } else {
            (entry - mark) * qty
        };
        LivePosition {
            symbol: symbol.to_string(),
            side: side.to_string(),
            qty,
            entry_price: entry,
            mark_price: mark,
            unrealized_pnl: upnl,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
            cum_funding_usd: None,
        }
    }

    pub(crate) fn test_live(
        account_id: &str,
        adapter_id: &str,
        currency: &str,
        equity_usd: f64,
        positions: Vec<LivePosition>,
    ) -> AccountLive {
        AccountLive {
            account_id: account_id.to_string(),
            adapter_id: adapter_id.to_string(),
            wallet_key: None,
            status: "connected".to_string(),
            latency_ms: None,
            equity_usd,
            available_usd: Some(equity_usd),
            pnl_usd: Some(0.0),
            currency: currency.to_string(),
            positions,
            source: "rest".to_string(),
            degraded: false,
            error: None,
            ts: 0,
        }
    }

    pub(crate) fn test_order(
        exchange_id: &str,
        account_id: &str,
        cloid: &str,
        symbol: &str,
        side: &str,
        qty: f64,
        status: OrderStatus,
    ) -> OrderInfo {
        OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.to_string(),
            exchange_id: exchange_id.to_string(),
            account_id: account_id.to_string(),
            symbol: symbol.to_string(),
            side: side.to_string(),
            order_type: "limit".to_string(),
            status,
            price: None,
            quantity: qty,
            filled_quantity: 0.0,
            remaining_quantity: qty,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: String::new(),
            created_at: 0,
            updated_at: 0,
        }
    }
    #[test]
    fn f1_private_ws_degraded_disconnect_respects_connect_grace_window() {
        use super::AccountWsState;
        use std::time::{Duration, Instant};
        let mut state = AccountWsState::new(Duration::from_secs(30), Duration::from_secs(50));
        let t0 = Instant::now();
        state.on_connect(t0);
        // Immediately after connect (still degraded waiting for first snapshot):
        // must NOT self-disconnect at 1s or 29s.
        assert!(state.degraded);
        assert!(!state.should_disconnect_degraded_at(t0 + Duration::from_secs(1)));
        assert!(!state.should_disconnect_degraded_at(t0 + Duration::from_secs(29)));
        // Once degraded_after (30s) elapses without clearing degraded, self-disconnect triggers.
        assert!(state.should_disconnect_degraded_at(t0 + Duration::from_secs(30)));
        // Once healthy, never self-disconnect.
        state.on_frame(t0 + Duration::from_secs(5));
        state.clear_degraded_and_check_recovery();
        assert!(!state.should_disconnect_degraded_at(t0 + Duration::from_secs(35)));
        // If degraded again after being connected >= degraded_after, self-disconnect triggers.
        state.degraded = true;
        assert!(state.should_disconnect_degraded_at(t0 + Duration::from_secs(35)));
    }

}

