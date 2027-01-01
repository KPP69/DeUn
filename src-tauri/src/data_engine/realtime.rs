//! On-demand per-exchange multiplexed WebSocket streams (`RealtimeEngine`).
//!
//! Rules:
//! - **Per-exchange multiplexing**: Each active `exchange_id` maintains at most
//!   **one** TCP+TLS+WebSocket connection that dynamically sends `subscribe` /
//!   `unsubscribe` frames as symbols enter or leave `pinned` (reducing
//!   connection count and reconnect storms by 90%+).
//! - **No demand, no connection**: When the last symbol for an `exchange_id`
//!   leaves `pinned`, that exchange's multiplexed task is aborted at once
//!   and no socket lingers.
//! - **Single-lock atomic registry (`Mutex<StreamRegistry>`)**: owner-scoped
//!   `pinned` keys and `mux` handles live under one lock, eliminating
//!   cross-lock races (N6).
//! - **Unified 20s keepalive**: Responds passively to Lighter / Arcus
//!   `{"type":"ping"}` with `{"type":"pong"}`, handles `{"type":"shutdown"}`
//!   with instant reconnect, sends a single 20s heartbeat (Hyperliquid JSON
//!   `{"method":"ping"}`; Lighter / Arcus protocol `Ping`), and
//!   detects half-open sockets via a 45s read silence timeout.
//! - **Single reconnect reconciliation**: On reconnect after a drop, triggers
//!   `SyncManager::reconcile_exchange(&exchange_id)` once per exchange.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use futures_util::StreamExt;
use tauri::async_runtime::JoinHandle;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

#[cfg(test)]
use crate::bus::AppEvent;
use crate::bus::EventBus;
use crate::core::book::BookState;
use crate::core::stream_kind::StreamKind;
use crate::core::types::OrderBook;
use crate::core::util::now_ms;
use crate::market::catalog::MarketCatalog;
use crate::market::sync::SyncManager;
use crate::net::ws::{connect_ws_tagged, WsBackoff, WS_CONNECT_TIMEOUT};

/// Milliseconds without a per-symbol frame after which a book relies on socket liveness (10s).
pub const STREAM_STALE_MS: i64 = 10_000;
/// Maximum age of an exchange socket heartbeat before the connection is treated as silent (25s).
pub const SOCKET_ALIVE_MS: i64 = 25_000;
/// Hard ceiling on how long a quiet symbol can remain fresh via shared-socket traffic (60s).
pub const SYMBOL_QUIET_MAX_MS: i64 = 60_000;

/// Maximum tolerated future clock skew for venue orderbook timestamps (5 seconds).
const MAX_FUTURE_CLOCK_SKEW_MS: i64 = 5_000;

/// Pure two-tier freshness predicate:
/// - Tier 1: the symbol's own book timestamp is within [`STREAM_STALE_MS`] (10s).
/// - Tier 2: the symbol is quiet (`<= SYMBOL_QUIET_MAX_MS`, 60s) AND the shared
///   exchange socket has received traffic within [`SOCKET_ALIVE_MS`] (25s).
///
/// Timestamps implausibly far in the future beyond `MAX_FUTURE_CLOCK_SKEW_MS` are rejected.
pub fn is_fresh_timestamps(book_ts: i64, socket_alive_ts: Option<i64>, now_ms: i64) -> bool {
    if book_ts <= 0 {
        return false;
    }
    let book_age = now_ms.saturating_sub(book_ts);
    if book_age < -MAX_FUTURE_CLOCK_SKEW_MS {
        return false;
    }
    if book_age <= STREAM_STALE_MS {
        return true;
    }
    if book_age <= SYMBOL_QUIET_MAX_MS {
        if let Some(alive_ts) = socket_alive_ts {
            if alive_ts > 0 {
                let alive_age = now_ms.saturating_sub(alive_ts);
                if (-MAX_FUTURE_CLOCK_SKEW_MS..=SOCKET_ALIVE_MS).contains(&alive_age) {
                    return true;
                }
            }
        }
    }
    false
}

/// Strict entry-only per-symbol freshness predicate (10s):
/// drops the 60s quiet-symbol socket-heartbeat bypass so new entries never fire on stale books,
/// and rejects timestamps implausibly far in the future beyond `MAX_FUTURE_CLOCK_SKEW_MS`.
pub fn is_entry_fresh_timestamps(book_ts: i64, now_ms: i64) -> bool {
    if book_ts <= 0 {
        return false;
    }
    let age = now_ms.saturating_sub(book_ts);
    (-MAX_FUTURE_CLOCK_SKEW_MS..=STREAM_STALE_MS).contains(&age)
}

/// One subscribed market: `(exchange_id, symbol)`.
pub type StreamKey = (String, String);

/// Control messages sent from `StreamRegistry` mutations to a running
/// per-exchange multiplexed WebSocket task.
#[derive(Debug, Clone)]
enum MuxCmd {
    Subscribe(String),
    Unsubscribe(String),
    Reconnect,
}

/// Running per-exchange multiplexed task handle.
struct MuxHandle {
    tx: mpsc::UnboundedSender<MuxCmd>,
    task: JoinHandle<()>,
}

/// What one parsed data frame asks the stream loop to do.
enum FrameAction {
    /// Publish this book.
    Publish(OrderBook),
    /// The local book has a gap (Lighter nonce): clear it and subscribe
    /// again for a fresh snapshot.
    Resubscribe,
    /// Control / error / unrelated frame: nothing to publish.
    None,
}

/// Application-level control frames handled before orderbook parsing.
/// Resolve the subscribed symbol referenced by a venue WS error frame without allowing
/// a non-symbol `id` (e.g. RPC request ID) to short-circuit `market` or `channel` fallbacks.
pub fn resolve_subscribed_err_sym(
    v: &serde_json::Value,
    subscribed: &HashSet<String>,
    arch_id_to_sym: &HashMap<u16, (String, f64)>,
    lighter_id_to_sym: &HashMap<u64, String>,
) -> Option<String> {
    v.get("symbol")
        .and_then(|s| s.as_str())
        .filter(|s| !s.is_empty() && subscribed.contains(*s))
        .map(|s| s.to_string())
        .or_else(|| {
            v.get("id")
                .and_then(|s| s.as_str())
                .filter(|s| !s.is_empty() && subscribed.contains(*s))
                .map(|s| s.to_string())
        })
        .or_else(|| {
            v.get("market")
                .and_then(|m| {
                    m.as_u64()
                        .or_else(|| m.as_str().and_then(|s| s.parse().ok()))
                })
                .and_then(|mid| u16::try_from(mid).ok())
                .and_then(|mid| arch_id_to_sym.get(&mid).map(|(s, _)| s.clone()))
                .filter(|s| subscribed.contains(s))
        })
        .or_else(|| {
            v.get("channel")
                .and_then(|c| c.as_str())
                .and_then(|ch| {
                    ch.strip_prefix("order_book:")
                        .or_else(|| ch.strip_prefix("order_book/"))
                })
                .and_then(|id_str| id_str.parse::<u64>().ok())
                .and_then(|mid| lighter_id_to_sym.get(&mid).cloned())
                .filter(|s| subscribed.contains(s))
        })
}

#[derive(Debug, PartialEq, Eq)]
enum ControlAction {
    /// Reply immediately with this JSON text frame (e.g. Lighter `{"type":"pong"}`).
    ReplyText(&'static str),
    /// Server announced graceful shutdown / cutover: reconnect immediately.
    ReconnectNow,
    /// Benign ack / pong / connected frame: ignore.
    Ignore,
    /// Regular data frame: proceed to symbol routing and orderbook parsing.
    Data,
}

/// One `(exchange_id, symbol)` pair from the `set_stream_symbols`
/// command, exactly as the frontend sends it (`src/lib/tauri.ts`).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamKeyInput {
    pub exchange_id: String,
    pub symbol: String,
}

/// Atomic registry holding owner-scoped pinned keys and active per-exchange
/// multiplexed tasks under one mutex (N6).
#[derive(Default)]
struct StreamRegistry {
    pinned: HashMap<StreamKey, HashSet<String>>,
    mux: HashMap<String, MuxHandle>,
}

impl StreamRegistry {
    fn is_wanted(&self, key: &StreamKey) -> bool {
        self.pinned.contains_key(key)
    }

    fn wanted_symbols_for(&self, exchange_id: &str) -> HashSet<String> {
        let mut syms = HashSet::new();
        for (ex, sym) in self.pinned.keys() {
            if ex == exchange_id {
                syms.insert(sym.clone());
            }
        }
        syms
    }

    fn has_any_wanted_for(&self, exchange_id: &str) -> bool {
        self.pinned.keys().any(|(ex, _)| ex == exchange_id)
    }

    fn has_live_mux(&self, exchange_id: &str) -> bool {
        self.mux
            .get(exchange_id)
            .is_some_and(|h| !h.tx.is_closed())
    }
}

/// Resolve the shared multiplexed WebSocket endpoint for an exchange (capability-driven via `Venue`).
pub(crate) fn exchange_mux_endpoint(exchange_id: &str) -> Option<(StreamKind, &'static str)> {
    crate::venues::by_id(exchange_id).and_then(|v| v.mux_endpoint())
}

/// Build the per-venue 20s public WS heartbeat frame:
/// - Hyperliquid/Entropy: JSON `{"method":"ping"}` (official app-level keepalive).
/// - Lighter/RH Lighter, Arcus: WS protocol `Message::Ping` (0 rate-limit cost;
///   Lighter server sends `{"type":"ping"}` and client passively replies `{"type":"pong"}`).
pub(crate) fn public_heartbeat_frame(kind: StreamKind) -> Message {
    match kind {
        StreamKind::Hyperliquid => Message::Text(r#"{"method":"ping"}"#.to_string().into()),
        StreamKind::Lighter | StreamKind::Arcus | StreamKind::Arch => {
            Message::Ping(Default::default())
        }
        StreamKind::Popdex => Message::Text("ping".to_string().into()),
    }
}

/// Build the per-symbol subscribe JSON payload for a multiplexed socket.
pub(crate) fn build_subscribe_msg(
    kind: StreamKind,
    symbol: &str,
    market_id: Option<u64>,
    _req_id: u64,
) -> Option<String> {
    match kind {
        StreamKind::Hyperliquid => Some(
            serde_json::json!({
                "method": "subscribe",
                "subscription": { "type": "l2Book", "coin": symbol, "fast": true }
            })
            .to_string(),
        ),
        StreamKind::Lighter => market_id.map(|id| {
            serde_json::json!({
                "type": "subscribe",
                "channel": format!("order_book/{id}")
            })
            .to_string()
        }),
        StreamKind::Arcus => Some(
            serde_json::json!({
                "type": "subscribe",
                "channel": "l2Orderbook",
                "id": symbol,
                "nLevels": 20
            })
            .to_string(),
        ),
        StreamKind::Arch => None,
        StreamKind::Popdex => Some(
            serde_json::json!({
                "op": "subscribe",
                "args": [{ "category": "Futures", "topic": "books50", "symbol": symbol }]
            })
            .to_string(),
        ),
    }
}

/// Build the per-symbol unsubscribe JSON payload for a multiplexed socket.
pub(crate) fn build_unsubscribe_msg(
    kind: StreamKind,
    symbol: &str,
    market_id: Option<u64>,
    _req_id: u64,
) -> Option<String> {
    match kind {
        StreamKind::Hyperliquid => Some(
            serde_json::json!({
                "method": "unsubscribe",
                "subscription": { "type": "l2Book", "coin": symbol, "fast": true }
            })
            .to_string(),
        ),
        StreamKind::Lighter => market_id.map(|id| {
            serde_json::json!({
                "type": "unsubscribe",
                "channel": format!("order_book/{id}")
            })
            .to_string()
        }),
        StreamKind::Arcus => Some(
            serde_json::json!({
                "type": "unsubscribe",
                "channel": "l2Orderbook",
                "id": symbol
            })
            .to_string(),
        ),
        StreamKind::Arch => None,
        StreamKind::Popdex => Some(
            serde_json::json!({
                "op": "unsubscribe",
                "args": [{ "category": "Futures", "topic": "books50", "symbol": symbol }]
            })
            .to_string(),
        ),
    }
}

/// Classify application-level control frames (e.g. Lighter `ping`/`shutdown`).
fn classify_control_frame(kind: StreamKind, v: &serde_json::Value) -> ControlAction {
    match kind {
        StreamKind::Lighter => match v.get("type").and_then(|t| t.as_str()) {
            Some("ping") => ControlAction::ReplyText(r#"{"type":"pong"}"#),
            Some("shutdown") => ControlAction::ReconnectNow,
            Some("pong") | Some("connected") => ControlAction::Ignore,
            _ => ControlAction::Data,
        },
        StreamKind::Hyperliquid => match v.get("channel").and_then(|c| c.as_str()) {
            Some("pong") | Some("subscriptionResponse") => ControlAction::Ignore,
            _ => ControlAction::Data,
        },
        StreamKind::Arcus => match v.get("type").and_then(|t| t.as_str()) {
            Some("ping") => ControlAction::ReplyText(r#"{"type":"pong"}"#),
            Some("pong") | Some("subscribed") | Some("unsubscribed") => ControlAction::Ignore,
            _ => ControlAction::Data,
        },
        StreamKind::Arch => match v.get("type").and_then(|t| t.as_str()) {
            Some("subscribed") | Some("settled") | Some("trade") => ControlAction::Ignore,
            Some("halted") | Some("lagged") => ControlAction::ReconnectNow,
            _ => ControlAction::Data,
        },
        StreamKind::Popdex => match v.get("event").and_then(|t| t.as_str()) {
            Some("subscribe") | Some("unsubscribe") => {
                let has_failed = v.get("success").and_then(|b| b.as_bool()) == Some(false);
                let has_error = v
                    .get("error")
                    .is_some_and(|e| !e.is_null() && *e != serde_json::Value::Bool(false));
                let has_ret_msg = v
                    .get("ret_msg")
                    .is_some_and(|m| !m.is_null() && m.as_str() != Some(""));
                if !has_failed && !has_error && !has_ret_msg {
                    ControlAction::Ignore
                } else {
                    ControlAction::Data
                }
            }
            _ => ControlAction::Data,
        },
    }
}

/// Extract an error message from a venue WS control/error frame, if present.
fn extract_ws_error(v: &serde_json::Value) -> Option<String> {
    v.get("error")
        .filter(|e| !e.is_null() && **e != serde_json::Value::Bool(false))
        .map(|e| e.to_string())
        .or_else(|| {
            let is_error = v.get("type").and_then(|t| t.as_str()) == Some("error")
                || v.get("event").and_then(|e| e.as_str()) == Some("error")
                || v.get("success").and_then(|b| b.as_bool()) == Some(false);
            is_error.then(|| {
                v.get("ret_msg")
                    .or_else(|| v.get("msg"))
                    .or_else(|| v.get("message"))
                    .and_then(|m| m.as_str())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| v.to_string())
            })
        })
}

/// Reconcile local `subscribed` set against venue `Already subscribed` /
/// `Not subscribed` error frames (e.g. Arcus reconnect/unsub races).
/// Returns `true` when the error was handled as a benign state-sync event.
fn is_non_symbol_token(token: &str) -> bool {
    let lower = token.to_ascii_lowercase();
    if lower.starts_with("order_book/") || lower.starts_with("order_book:") {
        return true;
    }
    if token.chars().all(|c| c.is_ascii_digit()) {
        return true;
    }
    matches!(
        lower.as_str(),
        "l2orderbook"
            | "orderbook"
            | "order_book"
            | "l2book"
            | "depthbooksperps"
            | "trades"
            | "ticker"
            | "channel"
            | "stream"
            | "subscribed"
            | "subscription"
    )
}

fn is_request_id_prefix(id: &str) -> bool {
    let lower = id.to_ascii_lowercase();
    lower.starts_with("sub-")
        || lower.starts_with("sub_")
        || lower.starts_with("req-")
        || lower.starts_with("req_")
        || lower.starts_with("unsub-")
        || lower.starts_with("unsub_")
}

fn apply_sub_error_sync(
    v: &serde_json::Value,
    err: &str,
    subscribed: &mut HashSet<String>,
) -> bool {
    let lower = err.to_ascii_lowercase();
    let is_already = lower.contains("already subscribed");
    let is_not = lower.contains("not subscribed");
    if !is_already && !is_not {
        return false;
    }
    let sym = v
        .get("symbol")
        .and_then(|s| s.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or_else(|| {
            v.get("id")
                .and_then(|s| s.as_str())
                .filter(|id| !id.is_empty() && subscribed.contains(*id))
                .map(|s| s.to_string())
        })
        .or_else(|| {
            // Fallback: extract trailing token like "Already subscribed to l2Orderbook BTC-USD".
            err.split_whitespace()
                .last()
                .map(|s| {
                    s.trim_matches(|c: char| !c.is_alphanumeric() && c != '-' && c != '_' && c != '/')
                })
                .filter(|s| {
                    !s.is_empty()
                        && !is_non_symbol_token(s)
                        && s.contains(|c: char| c.is_ascii_uppercase() || c.is_ascii_digit())
                })
                .map(|s| s.to_string())
        })
        .or_else(|| {
            if !is_already {
                return None;
            }
            v.get("id")
                .and_then(|s| s.as_str())
                .filter(|id| {
                    !id.is_empty()
                        && !is_request_id_prefix(id)
                        && !is_non_symbol_token(id)
                        && (id.contains(|c: char| c.is_ascii_uppercase())
                            || id.contains(['-', '_', '/']))
                })
                .map(|s| s.to_string())
        });
    if let Some(s) = sym {
        if is_already {
            subscribed.insert(s);
        } else {
            subscribed.remove(&s);
        }
    }
    true
}

/// Extract the catalog symbol from an incoming multiplexed data frame.
fn route_mux_symbol(
    kind: StreamKind,
    v: &serde_json::Value,
    lighter_id_to_sym: &HashMap<u64, String>,
    arch_id_to_sym: &HashMap<u16, (String, f64)>,
) -> Option<String> {
    match kind {
        StreamKind::Hyperliquid => v
            .get("data")
            .and_then(|d| d.get("coin"))
            .and_then(|c| c.as_str())
            .map(|s| s.to_string()),
        StreamKind::Lighter => {
            let ch = v.get("channel").and_then(|c| c.as_str())?;
            let id_str = ch
                .strip_prefix("order_book:")
                .or_else(|| ch.strip_prefix("order_book/"))?;
            let id = id_str.parse::<u64>().ok()?;
            lighter_id_to_sym.get(&id).cloned()
        }
        StreamKind::Arcus => v.get("id").and_then(|s| s.as_str()).map(|s| s.to_string()),
        StreamKind::Arch => crate::venues::arch::stream::parse_arch_quote(v)
            .and_then(|q| arch_id_to_sym.get(&q.market).map(|(sym, _)| sym.clone())),
        StreamKind::Popdex => v
            .get("arg")
            .and_then(|a| a.get("symbol"))
            .and_then(|s| s.as_str())
            .map(|s| s.to_string()),
    }
}

pub struct RealtimeEngine {
    bus: EventBus,
    catalog: Arc<MarketCatalog>,
    registry: Mutex<StreamRegistry>,
    /// Last accepted frame per key, in wall-clock ms (also acts as the per-symbol
    /// `primed` set: absent until a valid snapshot/frame lands, removed on disconnect /
    /// unsubscribe / Lighter nonce gap).
    last_update: RwLock<HashMap<StreamKey, i64>>,
    /// P2: lock-free per-exchange WS socket heartbeat timestamp (ms). Updated on
    /// every inbound frame with 0 locks and 0 heap allocations; reset to 0 on disconnect.
    /// Combined with `last_update` (per-symbol primed) so a dead/gapped symbol can
    /// NEVER appear fresh via another symbol's traffic.
    exchange_alive: RwLock<HashMap<String, Arc<AtomicI64>>>,
    /// Position reconciliation hook (spec §3): when an exchange mux drops and
    /// later reconnects, the accounts of that exchange are reconciled once.
    sync: Option<Arc<SyncManager>>,
    /// Exchanges whose mux socket ended at least once: on the next successful
    /// dial they trigger a single exchange-wide reconciliation.
    dropped_exchanges: Mutex<HashSet<String>>,
    /// Last `failed:` log per exchange (F4.4): a dial that keeps failing
    /// with the same error logs once, not on every retry.
    last_failed: Mutex<HashMap<String, String>>,
    /// B9: instant wakeup for `wait_for_first_frame` when any frame lands.
    first_frame_notify: tokio::sync::Notify,
    /// P1 #4: set once in `shutdown()` so late `ensure_wanted_for` / `replace_wanted_for`
    /// calls cannot spawn orphan mux tasks after shutdown begins.
    shutting_down: AtomicBool,
    #[cfg(test)]
    offline: AtomicBool,
}

impl RealtimeEngine {
    pub fn new(bus: EventBus, catalog: Arc<MarketCatalog>, sync: Option<Arc<SyncManager>>) -> Self {
        Self {
            bus,
            catalog,
            registry: Mutex::new(StreamRegistry::default()),
            last_update: RwLock::new(HashMap::new()),
            exchange_alive: RwLock::new(HashMap::new()),
            sync,
            dropped_exchanges: Mutex::new(HashSet::new()),
            last_failed: Mutex::new(HashMap::new()),
            first_frame_notify: tokio::sync::Notify::new(),
            shutting_down: AtomicBool::new(false),
            #[cfg(test)]
            offline: AtomicBool::new(false),
        }
    }

    /// Synchronize one exchange's multiplexed task with newly added/removed
    /// symbols while holding `registry`.
    fn sync_exchange_locked(
        self: &Arc<Self>,
        reg: &mut StreamRegistry,
        exchange_id: &str,
        added: &[String],
        removed: &[String],
    ) {
        if !reg.has_any_wanted_for(exchange_id) {
            if let Some(handle) = reg.mux.remove(exchange_id) {
                handle.task.abort();
            }
            return;
        }
        if let Some(handle) = reg.mux.get(exchange_id) {
            let mut send_ok = true;
            for sym in removed {
                if handle.tx.send(MuxCmd::Unsubscribe(sym.clone())).is_err() {
                    send_ok = false;
                }
            }
            for sym in added {
                if handle.tx.send(MuxCmd::Subscribe(sym.clone())).is_err() {
                    send_ok = false;
                }
            }
            if send_ok {
                return;
            }
            // Channel closed (task exited unexpectedly) — respawn cleanly below.
            if let Some(old) = reg.mux.remove(exchange_id) {
                old.task.abort();
            }
        }
        let (tx, rx) = mpsc::unbounded_channel();
        let this = Arc::clone(self);
        let ex = exchange_id.to_string();
        let task = tauri::async_runtime::spawn(async move {
            this.run_exchange_mux(ex, rx).await;
        });
        reg.mux.insert(exchange_id.to_string(), MuxHandle { tx, task });
    }

    /// True when at least one owner currently pins `key`.
    pub fn is_wanted(&self, key: &StreamKey) -> bool {
        crate::core::util::lock_recover(&self.registry).is_wanted(key)
    }

    /// True when `owner` currently pins `key`.
    pub fn is_wanted_by(&self, owner: &str, key: &StreamKey) -> bool {
        let reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        reg.pinned.get(key).is_some_and(|s| s.contains(owner))
    }

    /// Trigger an immediate reconnect on all active exchange muxes.
    pub fn reconnect_all(&self) {
        let reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        for handle in reg.mux.values() {
            let _ = handle.tx.send(MuxCmd::Reconnect);
        }
    }

    /// Abort all active exchange mux tasks, clear registry state, and clear cached EventBus books.
    pub fn shutdown(&self) {
        self.shutting_down.store(true, Ordering::Release);
        let mut exchanges: HashSet<String> = crate::venues::all()
            .iter()
            .map(|v| v.id().to_string())
            .collect();
        {
            let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
            for (ex, handle) in reg.mux.drain() {
                handle.task.abort();
                exchanges.insert(ex);
            }
            for ((ex, sym), _) in reg.pinned.drain() {
                self.bus
                    .get_or_register_slot(&ex, &sym)
                    .wanted
                    .store(false, Ordering::Release);
                exchanges.insert(ex);
            }
            let mut lu = crate::core::util::write_recover(&self.last_update);
            for (ex, _) in lu.drain() {
                exchanges.insert(ex.0);
            }
        }
        {
            let alive = crate::core::util::read_recover(&self.exchange_alive);
            for (ex, atom) in alive.iter() {
                atom.store(0, Ordering::Release);
                exchanges.insert(ex.clone());
            }
        }
        for ex in exchanges {
            self.bus.clear_exchange_books(&ex);
        }
    }

    /// Pin `keys` for `owner` (idempotent per owner): repeating the same
    /// `(owner, key)` never leaks a refcount.
    pub fn ensure_wanted_for(self: &Arc<Self>, owner: &str, keys: Vec<StreamKey>) {
        if self.shutting_down.load(Ordering::Acquire) {
            return;
        }
        let mut reg = crate::core::util::lock_recover(&self.registry);
        if self.shutting_down.load(Ordering::Acquire) {
            return;
        }
        let mut by_ex_added: HashMap<String, Vec<String>> = HashMap::new();
        for key in keys {
            let was_wanted = reg.is_wanted(&key);
            reg.pinned
                .entry(key.clone())
                .or_default()
                .insert(owner.to_string());
            self.bus
                .get_or_register_slot(&key.0, &key.1)
                .wanted
                .store(true, Ordering::Release);
            if !was_wanted || !reg.has_live_mux(&key.0) {
                by_ex_added.entry(key.0).or_default().push(key.1);
            }
        }
        for (ex, add) in by_ex_added {
            self.sync_exchange_locked(&mut reg, &ex, &add, &[]);
        }
    }

    /// Replace the entire pinned set owned by `owner` with `keys` atomically (N34).
    pub fn replace_wanted_for(self: &Arc<Self>, owner: &str, keys: Vec<StreamKey>) {
        if self.shutting_down.load(Ordering::Acquire) {
            return;
        }
        let new_set: HashSet<StreamKey> = keys.into_iter().collect();
        let mut reg = crate::core::util::lock_recover(&self.registry);
        if self.shutting_down.load(Ordering::Acquire) {
            return;
        }
        let old_keys: Vec<StreamKey> = reg
            .pinned
            .iter()
            .filter(|(_, owners)| owners.contains(owner))
            .map(|(k, _)| k.clone())
            .collect();
        // Short-circuit when owner's pinned set is unchanged and all mux tasks are running.
        if old_keys.len() == new_set.len()
            && old_keys
                .iter()
                .all(|k| new_set.contains(k) && reg.has_live_mux(&k.0))
        {
            return;
        }
        let mut by_ex_removed: HashMap<String, Vec<String>> = HashMap::new();
        let mut by_ex_added: HashMap<String, Vec<String>> = HashMap::new();
        for key in old_keys {
            if new_set.contains(&key) {
                continue;
            }
            let empty = if let Some(owners) = reg.pinned.get_mut(&key) {
                owners.remove(owner);
                owners.is_empty()
            } else {
                false
            };
            if empty {
                reg.pinned.remove(&key);
                self.bus
                    .get_or_register_slot(&key.0, &key.1)
                    .wanted
                    .store(false, Ordering::Release);
                self.clear_stream_state(&key);
                by_ex_removed.entry(key.0).or_default().push(key.1);
            }
        }
        for key in new_set {
            let was_wanted = reg.is_wanted(&key);
            reg.pinned
                .entry(key.clone())
                .or_default()
                .insert(owner.to_string());
            self.bus
                .get_or_register_slot(&key.0, &key.1)
                .wanted
                .store(true, Ordering::Release);
            if !was_wanted || !reg.has_live_mux(&key.0) {
                by_ex_added.entry(key.0).or_default().push(key.1);
            }
        }
        let affected: HashSet<String> = by_ex_removed
            .keys()
            .chain(by_ex_added.keys())
            .cloned()
            .collect();
        for ex in affected {
            let add = by_ex_added.get(&ex).map(|v| v.as_slice()).unwrap_or(&[]);
            let rem = by_ex_removed.get(&ex).map(|v| v.as_slice()).unwrap_or(&[]);
            self.sync_exchange_locked(&mut reg, &ex, add, rem);
        }
    }

    /// Release `keys` pinned by `owner`. If no other owner holds a key,
    /// unsubscribe it (and abort the exchange mux if empty).
    /// Truly unsubscribed keys are aggregated into at most one `"debug"` log line.
    pub fn release_pinned_for(&self, owner: &str, keys: &[StreamKey], reason: &str) {
        let mut reg = crate::core::util::lock_recover(&self.registry);
        let mut by_ex_removed: HashMap<String, Vec<String>> = HashMap::new();
        for key in keys {
            let Some(owners) = reg.pinned.get_mut(key) else {
                continue;
            };
            if !owners.remove(owner) {
                continue;
            }
            if !owners.is_empty() {
                continue;
            }
            reg.pinned.remove(key);
            self.bus
                .get_or_register_slot(&key.0, &key.1)
                .wanted
                .store(false, Ordering::Release);
            self.clear_stream_state(key);
            by_ex_removed.entry(key.0.clone()).or_default().push(key.1.clone());
        }
        let total_removed: usize = by_ex_removed.values().map(|v| v.len()).sum();
        let log_line = if total_removed == 1 {
            by_ex_removed.iter().next().and_then(|(ex, syms)| {
                syms.first().map(|sym| {
                    format!(
                        "[行情退订] {} {}（原因：{reason}）",
                        crate::core::util::exchange_label(ex),
                        sym
                    )
                })
            })
        } else if total_removed > 1 {
            let mut per_ex: Vec<(String, usize)> = by_ex_removed
                .iter()
                .map(|(ex, syms)| (crate::core::util::exchange_label(ex).to_string(), syms.len()))
                .collect();
            per_ex.sort_by(|a, b| a.0.cmp(&b.0));
            let detail = per_ex
                .into_iter()
                .map(|(lbl, n)| format!("{lbl} {n}"))
                .collect::<Vec<_>>()
                .join("、");
            Some(format!(
                "[行情退订] 释放 {total_removed} 个订阅（{detail}；原因：{reason}）"
            ))
        } else {
            None
        };
        for (ex, rem) in by_ex_removed {
            if !reg.has_any_wanted_for(&ex) {
                if let Some(handle) = reg.mux.remove(&ex) {
                    handle.task.abort();
                }
            } else if let Some(handle) = reg.mux.get(&ex) {
                for sym in rem {
                    let _ = handle.tx.send(MuxCmd::Unsubscribe(sym));
                }
            }
        }
        drop(reg);
        if let Some(msg) = log_line {
            self.bus.log("debug", "行情", msg);
        }
    }

    /// Release every key currently pinned by `owner`.
    pub fn release_all_for(&self, owner: &str, reason: &str) {
        let keys: Vec<StreamKey> = {
            let reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
            reg.pinned
                .iter()
                .filter(|(_, owners)| owners.contains(owner))
                .map(|(k, _)| k.clone())
                .collect()
        };
        if !keys.is_empty() {
            self.release_pinned_for(owner, &keys, reason);
        }
    }

    /// Log one line to the app log (same channel as the stream
    /// lifecycle lines) — for callers that own no bus handle.
    pub fn log(&self, level: &str, source: &str, message: String) {
        self.bus.log(level, source, message);
    }

    /// Last accepted per-symbol frame timestamp (ms), without socket heartbeat extension.
    pub fn symbol_last_update_at(&self, key: &StreamKey) -> Option<i64> {
        let primed_ts = crate::core::util::read_recover(&self.last_update)
            .get(key)
            .copied()?;
        Some(
            self.bus
                .slot_last_update_ms(&key.0, &key.1)
                .map_or(primed_ts, |slot_ts| slot_ts.max(primed_ts)),
        )
    }

    /// Last inbound frame timestamp (ms) on the exchange's shared WS socket,
    /// or `None` if never received or cleared on disconnect.
    pub fn exchange_alive_at(&self, exchange_id: &str) -> Option<i64> {
        crate::core::util::read_recover(&self.exchange_alive)
            .get(exchange_id)
            .map(|a| a.load(Ordering::Relaxed))
            .filter(|&ts| ts > 0)
    }

    /// Associated alias for [`is_fresh_timestamps`].
    pub fn is_fresh_timestamps(book_ts: i64, socket_alive_ts: Option<i64>, now_ms: i64) -> bool {
        is_fresh_timestamps(book_ts, socket_alive_ts, now_ms)
    }

    /// Two-tier freshness check for `key` at `now_ms`.
    /// When `book_ts_override` is `Some(ts)`, evaluates freshness against that
    /// book's timestamp; only primed symbols may inherit the shared socket heartbeat (C9).
    pub fn is_fresh_at(
        &self,
        key: &StreamKey,
        book_ts_override: Option<i64>,
        now_ms: i64,
    ) -> bool {
        let Some(primed) = self.symbol_last_update_at(key) else {
            return false;
        };
        let book_ts = book_ts_override.unwrap_or(primed);
        let socket_alive = self.exchange_alive_at(&key.0);
        is_fresh_timestamps(book_ts, socket_alive, now_ms)
    }

    /// Strict entry-only freshness check for `key` at `now_ms` (10s per-symbol book age, no 60s bypass).
    pub fn is_entry_fresh_at(
        &self,
        key: &StreamKey,
        book_ts_override: Option<i64>,
        now_ms: i64,
    ) -> bool {
        let Some(primed) = self.symbol_last_update_at(key) else {
            return false;
        };
        let book_ts = book_ts_override.unwrap_or(primed);
        is_entry_fresh_timestamps(book_ts, now_ms)
    }

    /// True when the key has no fresh stream under the two-tier freshness policy.
    pub fn is_stale(&self, key: &StreamKey) -> bool {
        !self.is_fresh_at(key, None, now_ms())
    }

    pub fn last_update_at(&self, key: &StreamKey) -> Option<i64> {
        // P2 + C9: return `None` unless this specific symbol is currently primed
        // in `last_update`. Only primed symbols inherit the exchange socket heartbeat,
        // and only while the symbol itself is within `SYMBOL_QUIET_MAX_MS` and the
        // socket heartbeat is within `SOCKET_ALIVE_MS`.
        let book_ts = self.symbol_last_update_at(key)?;
        let now = now_ms();
        if let Some(alive_ts) = self.exchange_alive_at(&key.0) {
            if now.saturating_sub(book_ts) <= SYMBOL_QUIET_MAX_MS
                && now.saturating_sub(alive_ts) <= SOCKET_ALIVE_MS
            {
                return Some(book_ts.max(alive_ts));
            }
        }
        Some(book_ts)
    }

    fn exchange_alive_handle(&self, exchange_id: &str) -> Arc<AtomicI64> {
        {
            let r = crate::core::util::read_recover(&self.exchange_alive);
            if let Some(a) = r.get(exchange_id) {
                return Arc::clone(a);
            }
        }
        let mut w = self
            .exchange_alive
            .write()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            w.entry(exchange_id.to_string())
                .or_insert_with(|| Arc::new(AtomicI64::new(0))),
        )
    }

    /// Wait for the first frame of `key`, up to `timeout` (F6/B9:
    /// event-driven via `Notify`, <1ms wakeup instead of 100ms polling).
    pub async fn wait_for_first_frame(&self, key: &StreamKey, timeout: Duration) -> bool {
        tokio::time::timeout(timeout, async {
            loop {
                let notified = self.first_frame_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.last_update_at(key).is_some() {
                    return;
                }
                notified.await;
            }
        })
        .await
        .is_ok()
    }

    /// Main reconnect loop for one exchange's multiplexed WebSocket connection.
    async fn run_exchange_mux(
        self: Arc<Self>,
        exchange_id: String,
        mut cmd_rx: mpsc::UnboundedReceiver<MuxCmd>,
    ) {
        #[cfg(test)]
        if self.offline.load(Ordering::Acquire) {
            // Keep mux handle alive without dialing live external WebSockets
            // so test-injected mock books are never overwritten or cleared.
            while cmd_rx.recv().await.is_some() {}
            return;
        }
        let Some((kind, url)) = exchange_mux_endpoint(&exchange_id) else {
            self.log_failed(&exchange_id, &format!("不支持的交易所 {exchange_id}"));
            return;
        };

        let mut backoff = WsBackoff::new();
        let mut drop_tracker = crate::venues::common::WsDropTracker::new();
        loop {
            let has_demand = crate::core::util::lock_recover(&self.registry)
                .has_any_wanted_for(&exchange_id);
            if !has_demand {
                return;
            }
            let started = std::time::Instant::now();
            match self
                .mux_once(&exchange_id, kind, url, &mut cmd_rx, &mut drop_tracker)
                .await
            {
                Ok(()) => return,
                Err((err, fast_reconnect)) => {
                    backoff.maybe_reset(started.elapsed());
                    // C9: drop cached books and primed timestamps for this exchange immediately
                    // on disconnect so neither strategies nor `place_order` trade on a dead book.
                    self.clear_exchange_state(&exchange_id);
                    crate::core::util::lock_recover(&self.dropped_exchanges)
                        .insert(exchange_id.clone());
                    let has_demand = crate::core::util::lock_recover(&self.registry)
                        .has_any_wanted_for(&exchange_id);
                    if !has_demand {
                        return;
                    }
                    let wait = if fast_reconnect {
                        Duration::from_millis(500)
                    } else {
                        backoff.next_delay()
                    };
                    if let Some(count) = drop_tracker.on_drop(std::time::Instant::now()) {
                        let summary_suffix = if count > 1 {
                            format!("（近 30s 内共断线 {count} 次）")
                        } else {
                            String::new()
                        };
                        self.bus.log(
                            "warn",
                            "行情",
                            format!(
                                "[公共 WS] {} [断线] {}{}，{} 后重连",
                                crate::core::util::exchange_label(&exchange_id),
                                crate::core::util::sanitize_error(&err),
                                summary_suffix,
                                crate::net::ws::format_delay(wait)
                            ),
                        );
                    }
                    // Drain queued commands while sleeping so channel doesn't grow unbounded
                    // (fresh wanted set is re-read from `registry` right after reconnect).
                    let sleep = tokio::time::sleep(wait);
                    tokio::pin!(sleep);
                    loop {
                        tokio::select! {
                            _ = &mut sleep => break,
                            msg = cmd_rx.recv() => {
                                match msg {
                                    None => return,
                                    Some(MuxCmd::Reconnect) => {
                                        backoff.reset();
                                        break;
                                    }
                                    Some(_) => {}
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /// Run one live multiplexed WebSocket session for `exchange_id`.
    /// Returns `Ok(())` when demand drops to zero, or `Err((reason, fast_reconnect))`.
    async fn mux_once(
        &self,
        exchange_id: &str,
        kind: StreamKind,
        url: &str,
        cmd_rx: &mut mpsc::UnboundedReceiver<MuxCmd>,
        drop_tracker: &mut crate::venues::common::WsDropTracker,
    ) -> Result<(), (String, bool)> {
        let (stream, _resp) = match connect_ws_tagged(url, WS_CONNECT_TIMEOUT, &self.bus, "行情", "公共 WS").await {
            Ok(v) => v,
            Err(e) => {
                self.log_failed(exchange_id, &e);
                return Err((e, false));
            }
        };

        // Reconnected after a drop: reconcile this exchange's accounts ONCE.
        let was_dropped = self
            .dropped_exchanges
            .lock()
            .map(|mut d| d.remove(exchange_id))
            .unwrap_or(false);
        if was_dropped {
            if let Some(sync) = &self.sync {
                sync.reconcile_exchange(exchange_id);
            }
        }

        let (mut write, mut read) = stream.split();
        let alive_handle = self.exchange_alive_handle(exchange_id);
        fn arch_collateral_scale_from_instrument(ins: &crate::core::market::Instrument) -> Option<f64> {
            let tick = ins.tick_size.filter(|t| t.is_finite() && *t > 0.0)?;
            let step = ins.step_size.filter(|s| s.is_finite() && *s > 0.0)?;
            let raw = 1.0 / (tick * step);
            let decimals = raw.log10().round();
            if decimals.is_finite() && (0.0..=18.0).contains(&decimals) {
                let scale = 10f64.powi(decimals as i32);
                if (raw / scale - 1.0).abs() < 1e-3 {
                    return Some(scale);
                }
            }
            None
        }

        struct MuxSubCtx<'a> {
            kind: StreamKind,
            exchange_id: &'a str,
            catalog: &'a MarketCatalog,
            req_id: u64,
            subscribed: HashSet<String>,
            pending_lighter: std::collections::VecDeque<String>,
            pending_lighter_set: HashSet<String>,
            lighter_id_to_sym: HashMap<u64, String>,
            lighter_sym_to_id: HashMap<String, u64>,
            arch_id_to_sym: HashMap<u16, (String, f64)>,
            arch_sym_to_id: HashMap<String, u16>,
            arch_pending_lot_updates: HashMap<u16, u64>,
        }
        impl<'a> MuxSubCtx<'a> {
            fn enqueue_pending_lighter(&mut self, sym: &str) {
                if self.pending_lighter_set.insert(sym.to_string()) {
                    self.pending_lighter.push_back(sym.to_string());
                }
            }

            fn remove_pending_lighter(&mut self, sym: &str) {
                if self.pending_lighter_set.remove(sym) {
                    self.pending_lighter.retain(|s| s != sym);
                }
            }

            fn build_sub(&mut self, sym: &str) -> Option<String> {
                let market_id = if self.kind == StreamKind::Lighter {
                    let mid = self
                        .catalog
                        .get_exact(self.exchange_id, sym)
                        .and_then(|r| r.market_id);
                    if let Some(id) = mid {
                        self.lighter_id_to_sym.insert(id, sym.to_string());
                        self.lighter_sym_to_id.insert(sym.to_string(), id);
                        self.remove_pending_lighter(sym);
                    } else {
                        self.enqueue_pending_lighter(sym);
                        return None;
                    }
                    mid
                } else {
                    None
                };
                let id = self.req_id;
                self.req_id += 1;
                build_subscribe_msg(self.kind, sym, market_id, id)
            }

            async fn try_subscribe<S>(
                &mut self,
                write: &mut S,
                sym: &str,
                err_prefix: &str,
            ) -> Result<bool, (String, bool)>
            where
                S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
                    + Unpin,
            {
                if self.kind == StreamKind::Arch {
                    let info = self.catalog.get_exact(self.exchange_id, sym);
                    let scale_opt = info
                        .as_ref()
                        .and_then(arch_collateral_scale_from_instrument);
                    let mid = info
                        .as_ref()
                        .and_then(|r| r.market_id)
                        .and_then(|id| u16::try_from(id).ok());
                    let tick = info
                        .as_ref()
                        .and_then(|r| r.tick_size)
                        .filter(|t| t.is_finite() && *t > 0.0);
                    if let (Some(id), Some(mut tick_size)) = (mid, tick) {
                        if let Some(scale) = scale_opt {
                            if let Some(pending_lots) = self.arch_pending_lot_updates.remove(&id) {
                                let pending_tick = pending_lots as f64 / scale;
                                let pending_step = (pending_lots > 0)
                                    .then_some(1.0 / pending_lots as f64)
                                    .filter(|s| s.is_finite() && *s > 0.0);
                                if pending_tick.is_finite() && pending_tick > 0.0 {
                                    tick_size = pending_tick;
                                    self.catalog.update_tick_and_step_by_market_id(
                                        self.exchange_id,
                                        id as u64,
                                        pending_tick,
                                        pending_step,
                                    );
                                }
                            }
                        }
                        self.arch_id_to_sym.insert(id, (sym.to_string(), tick_size));
                        self.arch_sym_to_id.insert(sym.to_string(), id);
                        self.remove_pending_lighter(sym);
                        self.subscribed.insert(sym.to_string());
                        return Ok(true);
                    }
                    self.enqueue_pending_lighter(sym);
                    return Ok(false);
                }
                let Some(msg) = self.build_sub(sym) else {
                    return Ok(false);
                };
                crate::net::ws::ws_send_timeout(write, Message::Text(msg.into()))
                    .await
                    .map_err(|e| (format!("{err_prefix}：{e}"), false))?;
                self.subscribed.insert(sym.to_string());
                Ok(true)
            }

            async fn resubscribe<S>(
                &mut self,
                write: &mut S,
                sym: &str,
            ) -> Result<(), (String, bool)>
            where
                S: futures_util::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
                    + Unpin,
            {
                let mid = self.lighter_sym_to_id.get(sym).copied();
                let unsub_id = self.req_id;
                self.req_id += 1;
                if let Some(unsub) = build_unsubscribe_msg(self.kind, sym, mid, unsub_id) {
                    crate::net::ws::ws_send_timeout(write, Message::Text(unsub.into()))
                        .await
                        .map_err(|e| (format!("重订阅退订发送失败：{e}"), false))?;
                }
                let sub_id = self.req_id;
                self.req_id += 1;
                if let Some(sub) = build_subscribe_msg(self.kind, sym, mid, sub_id) {
                    crate::net::ws::ws_send_timeout(write, Message::Text(sub.into()))
                        .await
                        .map_err(|e| (format!("重订阅发送失败：{e}"), false))?;
                }
                Ok(())
            }
        }

        let mut sub_ctx = MuxSubCtx {
            kind,
            exchange_id,
            catalog: &self.catalog,
            req_id: 1,
            subscribed: HashSet::new(),
            pending_lighter: std::collections::VecDeque::new(),
            pending_lighter_set: HashSet::new(),
            lighter_id_to_sym: HashMap::new(),
            lighter_sym_to_id: HashMap::new(),
            arch_id_to_sym: HashMap::new(),
            arch_sym_to_id: HashMap::new(),
            arch_pending_lot_updates: HashMap::new(),
        };
        let mut books: HashMap<String, BookState> = HashMap::new();
        let mut slots: HashMap<String, Arc<crate::bus::BookSlot>> = HashMap::new();

        // Drain stale Subscribe/Unsubscribe commands queued before reconnect so
        // the fresh connection strictly reflects the current registry wanted set.
        // If a Reconnect command was queued, honor it by restarting the session.
        while let Ok(cmd) = cmd_rx.try_recv() {
            if matches!(cmd, MuxCmd::Reconnect) {
                return Err(("主动触发重连".to_string(), true));
            }
        }

        // Snapshot current wanted symbols for this exchange and subscribe all of them.
        let initial_syms: Vec<String> = crate::core::util::lock_recover(&self.registry)
            .wanted_symbols_for(exchange_id)
            .into_iter()
            .collect();
        if initial_syms.is_empty() {
            return Ok(());
        }

        // Arch's WS accepts ONLY ONE subscribe message per connection, streaming quotes for ALL markets.
        if kind == StreamKind::Arch {
            crate::net::ws::ws_send_timeout(
                &mut write,
                Message::Text(r#"{"subscribe":"public"}"#.to_string().into()),
            )
            .await
            .map_err(|e| (format!("订阅发送失败：{e}"), false))?;
        }

        // Smooth initial subscription in chunks of 5 with 50ms pacing to avoid burst disconnects.
        let mut sent_in_chunk = 0usize;
        for sym in &initial_syms {
            if sent_in_chunk >= 5 {
                tokio::time::sleep(Duration::from_millis(50)).await;
                sent_in_chunk = 0;
            }
            if sub_ctx.try_subscribe(&mut write, sym, "订阅发送失败").await? {
                slots
                    .entry(sym.clone())
                    .or_insert_with(|| self.bus.get_or_register_slot(exchange_id, sym));
                sent_in_chunk += 1;
            }
        }

        self.bus.log(
            "debug",
            "行情",
            format!(
                "[公共 WS] {} 复用流已连接（{} 个标的）",
                crate::core::util::exchange_label(exchange_id),
                sub_ctx.subscribed.len()
            ),
        );
        crate::core::util::lock_recover(&self.last_failed).remove(exchange_id);

        // Keepalive & silence guard (unified 20s heartbeat / 45s silence):
        // - Hyperliquid/Entropy: 20s JSON `{"method":"ping"}` (no redundant 5s Ping).
        // - Lighter/RH Lighter, Arcus: 20s WS protocol Ping (0 rate-limit cost;
        //   Lighter never receives client-initiated JSON ping, only passive `{"type":"pong"}`).
        // - 45s silence guard (2×20s + 5s buffer against transient proxy jitter).
        // - Pending Lighter market_id retry every 2s until catalog loads.
        const PUBLIC_WS_HEARTBEAT: Duration = Duration::from_secs(20);
        const READ_SILENCE_TIMEOUT: Duration = Duration::from_secs(45);
        let mut heartbeat_tick = tokio::time::interval(PUBLIC_WS_HEARTBEAT);
        heartbeat_tick.tick().await;
        let mut pending_tick = tokio::time::interval(Duration::from_secs(2));
        pending_tick.tick().await;
        let silence_sleep = tokio::time::sleep(READ_SILENCE_TIMEOUT);
        tokio::pin!(silence_sleep);
        let recover_sleep = tokio::time::sleep(crate::venues::common::WsDropTracker::WINDOW);
        tokio::pin!(recover_sleep);
        let mut pending_recover_log = was_dropped;
        let mut pending_dynamic_subs: std::collections::VecDeque<String> =
            std::collections::VecDeque::new();
        let mut pending_dynamic_set: HashSet<String> = HashSet::new();
        let mut sub_err_backoff: HashMap<String, (u32, std::time::Instant)> = HashMap::new();
        let dynamic_sub_sleep = tokio::time::sleep(Duration::from_millis(50));
        tokio::pin!(dynamic_sub_sleep);
        let mut scratch_bids: Vec<(f64, f64)> = Vec::with_capacity(32);
        let mut scratch_asks: Vec<(f64, f64)> = Vec::with_capacity(32);
        let mut arcus_last_seq: HashMap<String, u64> = HashMap::new();
        let mut last_resubscribe_at: HashMap<String, std::time::Instant> = HashMap::new();
        let mut pending_resubscribe: HashSet<String> = HashSet::new();
        const RESUBSCRIBE_COOLDOWN: Duration = Duration::from_millis(1500);
        let resubscribe_sleep = tokio::time::sleep(RESUBSCRIBE_COOLDOWN);
        tokio::pin!(resubscribe_sleep);

        loop {
            tokio::select! {
                _ = &mut recover_sleep, if pending_recover_log => {
                    pending_recover_log = false;
                    if let Some(count) = drop_tracker.on_recover() {
                        self.bus.log(
                            "warn",
                            "行情",
                            format!(
                                "[公共 WS] {} [断线] 已重连恢复（近 30s 内共断线 {count} 次）",
                                crate::core::util::exchange_label(exchange_id)
                            ),
                        );
                    }
                }
                _ = &mut silence_sleep => {
                    return Err(("公共行情流 45 秒无收包（半开连接），主动重连".to_string(), false));
                }
                _ = heartbeat_tick.tick() => {
                    if let Err(e) = crate::net::ws::ws_send_timeout(&mut write, public_heartbeat_frame(kind)).await {
                        return Err((format!("心跳发送失败：{e}"), false));
                    }
                }
                _ = pending_tick.tick(), if !sub_ctx.pending_lighter.is_empty() => {
                    // Round-robin FIFO retry so unresolvable symbols can never starve valid symbols.
                    let batch = sub_ctx.pending_lighter.len().min(5);
                    let mut retries = Vec::with_capacity(batch);
                    for _ in 0..batch {
                        if let Some(sym) = sub_ctx.pending_lighter.pop_front() {
                            sub_ctx.pending_lighter_set.remove(&sym);
                            retries.push(sym);
                        }
                    }
                    for sym in retries {
                        let key = (exchange_id.to_string(), sym.clone());
                        if !self.is_wanted(&key) {
                            continue;
                        }
                        if sub_ctx.try_subscribe(&mut write, &sym, "补订阅发送失败").await? {
                            slots
                                .entry(sym.clone())
                                .or_insert_with(|| self.bus.get_or_register_slot(exchange_id, &sym));
                        }
                    }
                }
                _ = &mut dynamic_sub_sleep, if !pending_dynamic_subs.is_empty() => {
                    let now_inst = std::time::Instant::now();
                    let queue_len = pending_dynamic_subs.len();
                    for _ in 0..queue_len {
                        let Some(sym) = pending_dynamic_subs.pop_front() else {
                            break;
                        };
                        if let Some((_, retry_at)) = sub_err_backoff.get(&sym) {
                            if now_inst < *retry_at {
                                pending_dynamic_subs.push_back(sym);
                                continue;
                            }
                        }
                        pending_dynamic_set.remove(&sym);
                        if sub_ctx.subscribed.contains(&sym) {
                            sub_err_backoff.remove(&sym);
                            continue;
                        }
                        let key = (exchange_id.to_string(), sym.clone());
                        if !self.is_wanted(&key) {
                            sub_err_backoff.remove(&sym);
                            continue;
                        }
                        if sub_ctx.try_subscribe(&mut write, &sym, "动态订阅发送失败").await? {
                            slots
                                .entry(sym.clone())
                                .or_insert_with(|| self.bus.get_or_register_slot(exchange_id, &sym));
                            break;
                        }
                    }
                    if !pending_dynamic_subs.is_empty() {
                        let now_after = std::time::Instant::now();
                        let next_delay = pending_dynamic_subs
                            .iter()
                            .map(|s| {
                                sub_err_backoff
                                    .get(s)
                                    .map(|(_, at)| at.saturating_duration_since(now_after))
                                    .unwrap_or(Duration::ZERO)
                            })
                            .min()
                            .unwrap_or(Duration::ZERO)
                            .max(Duration::from_millis(50));
                        dynamic_sub_sleep
                            .as_mut()
                            .reset(tokio::time::Instant::now() + next_delay);
                    }
                }
                _ = &mut resubscribe_sleep, if !pending_resubscribe.is_empty() => {
                    let due: Vec<String> = pending_resubscribe
                        .iter()
                        .filter(|sym| {
                            last_resubscribe_at
                                .get(*sym)
                                .is_none_or(|t| t.elapsed() >= RESUBSCRIBE_COOLDOWN)
                        })
                        .cloned()
                        .collect();
                    for sym in due {
                        pending_resubscribe.remove(&sym);
                        let key = (exchange_id.to_string(), sym.clone());
                        if !self.is_wanted(&key) {
                            continue;
                        }
                        last_resubscribe_at.insert(sym.clone(), std::time::Instant::now());
                        sub_ctx.resubscribe(&mut write, &sym).await?;
                    }
                    if !pending_resubscribe.is_empty() {
                        let next_delay = pending_resubscribe
                            .iter()
                            .map(|sym| {
                                last_resubscribe_at
                                    .get(sym)
                                    .map(|t| RESUBSCRIBE_COOLDOWN.saturating_sub(t.elapsed()))
                                    .unwrap_or(Duration::ZERO)
                            })
                            .min()
                            .unwrap_or(Duration::ZERO)
                            .max(Duration::from_millis(50));
                        resubscribe_sleep
                            .as_mut()
                            .reset(tokio::time::Instant::now() + next_delay);
                    }
                }
                cmd = cmd_rx.recv() => {
                    let Some(cmd) = cmd else {
                        return Ok(());
                    };
                    match cmd {
                        MuxCmd::Subscribe(sym) => {
                            if sub_ctx.subscribed.contains(&sym) || pending_dynamic_set.contains(&sym) {
                                continue;
                            }
                            pending_dynamic_set.insert(sym.clone());
                            pending_dynamic_subs.push_back(sym);
                            dynamic_sub_sleep
                                .as_mut()
                                .reset(tokio::time::Instant::now() + Duration::from_millis(50));
                        }
                        MuxCmd::Unsubscribe(sym) => {
                            sub_err_backoff.remove(&sym);
                            last_resubscribe_at.remove(&sym);
                            pending_resubscribe.remove(&sym);
                            if pending_dynamic_set.remove(&sym) {
                                pending_dynamic_subs.retain(|s| s != &sym);
                            }
                            sub_ctx.remove_pending_lighter(&sym);
                            books.remove(&sym);
                            slots.remove(&sym);
                            arcus_last_seq.remove(&sym);
                            if sub_ctx.subscribed.remove(&sym) {
                                let mid = sub_ctx.lighter_sym_to_id.remove(&sym);
                                if let Some(id) = mid {
                                    sub_ctx.lighter_id_to_sym.remove(&id);
                                }
                                if let Some(arch_id) = sub_ctx.arch_sym_to_id.remove(&sym) {
                                    sub_ctx.arch_id_to_sym.remove(&arch_id);
                                }
                                let id = sub_ctx.req_id;
                                sub_ctx.req_id += 1;
                                if let Some(unsub) = build_unsubscribe_msg(kind, &sym, mid, id) {
                                    if let Err(e) = crate::net::ws::ws_send_timeout(&mut write, Message::Text(unsub.into())).await {
                                        return Err((format!("退订发送失败：{e}"), false));
                                    }
                                }
                            }
                        }
                        MuxCmd::Reconnect => {
                            return Err(("主动触发重连".to_string(), true));
                        }
                    }
                }
                msg = read.next() => {
                    silence_sleep
                        .as_mut()
                        .reset(tokio::time::Instant::now() + READ_SILENCE_TIMEOUT);
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            alive_handle.store(now_ms(), Ordering::Relaxed);
                            // Hot-path zero-copy typed parser for high-frequency L2 frames
                            // (Hyperliquid l2Book / Lighter order_book): skips serde_json::Value
                            // tree allocation and reuses per-connection scratch Vecs.
                            if kind == StreamKind::Hyperliquid {
                                if let Some(sym) =
                                    crate::venues::hyperliquid::stream::try_parse_hl_l2book_str(
                                        text.as_str(),
                                        &mut scratch_bids,
                                        &mut scratch_asks,
                                    )
                                {
                                    if sub_ctx.subscribed.contains(sym) {
                                        let key = (exchange_id.to_string(), sym.to_string());
                                        let book = books.entry(key.1.clone()).or_default();
                                        if let Err(gap) =
                                            book.apply_snapshot(&scratch_bids, &scratch_asks)
                                        {
                                            book.clear();
                                            self.clear_stream_state(&key);
                                            self.bus.log(
                                                "warn",
                                                "行情",
                                                format!(
                                                    "[公共 WS] {} {} 快照异常（{gap}），已清空盘口等待重连/新快照",
                                                    crate::core::util::exchange_label(&key.0),
                                                    key.1
                                                ),
                                            );
                                        } else {
                                            let slot = Arc::clone(
                                                slots.entry(key.1.clone()).or_insert_with(|| {
                                                    self.bus.get_or_register_slot(&key.0, &key.1)
                                                }),
                                            );
                                            self.publish_slot_if_wanted(
                                                &key,
                                                &slot,
                                                book.to_book(&key.0, &key.1, 10, now_ms()),
                                            );
                                            sub_err_backoff.remove(&key.1);
                                        }
                                    }
                                    continue;
                                }
                            } else if kind == StreamKind::Arcus {
                                if let Some(ev) =
                                    crate::venues::arcus::stream::try_parse_arcus_l2_str(
                                        text.as_str(),
                                        &mut scratch_bids,
                                        &mut scratch_asks,
                                    )
                                {
                                    match ev {
                                        crate::venues::arcus::stream::ArcusL2FastEvent::Degraded {
                                            symbol: sym,
                                        } => {
                                            if sub_ctx.subscribed.contains(sym) {
                                                let key =
                                                    (exchange_id.to_string(), sym.to_string());
                                                let book = books.entry(key.1.clone()).or_default();
                                                book.clear();
                                                self.clear_stream_state(&key);
                                                arcus_last_seq.remove(sym);
                                                self.bus.log(
                                                    "warn",
                                                    "行情",
                                                    format!(
                                                        "[公共 WS] {} {} 盘口降级，已清空盘口等待新快照",
                                                        crate::core::util::exchange_label(&key.0),
                                                        key.1
                                                    ),
                                                );
                                            }
                                        }
                                        crate::venues::arcus::stream::ArcusL2FastEvent::Snapshot {
                                            symbol: sym,
                                            seq,
                                        } => {
                                            if sub_ctx.subscribed.contains(sym) {
                                                if !should_accept_arcus_seq(
                                                    &arcus_last_seq,
                                                    sym,
                                                    seq,
                                                ) {
                                                    continue;
                                                }
                                                let key =
                                                    (exchange_id.to_string(), sym.to_string());
                                                let book = books.entry(key.1.clone()).or_default();
                                                if let Err(gap) =
                                                    book.apply_snapshot(&scratch_bids, &scratch_asks)
                                                {
                                                    book.clear();
                                                    self.clear_stream_state(&key);
                                                    arcus_last_seq.remove(sym);
                                                    self.bus.log(
                                                        "warn",
                                                        "行情",
                                                        format!(
                                                            "[公共 WS] {} {} 快照异常（{gap}），已清空盘口等待重连/新快照",
                                                            crate::core::util::exchange_label(&key.0),
                                                            key.1
                                                        ),
                                                    );
                                                } else {
                                                    if let Some(s) = seq {
                                                        arcus_last_seq.insert(sym.to_string(), s);
                                                    }
                                                    let slot = Arc::clone(
                                                        slots.entry(key.1.clone()).or_insert_with(
                                                            || {
                                                                self.bus.get_or_register_slot(
                                                                    &key.0, &key.1,
                                                                )
                                                            },
                                                        ),
                                                    );
                                                    self.publish_slot_if_wanted(
                                                        &key,
                                                        &slot,
                                                        book.to_book(&key.0, &key.1, 10, now_ms()),
                                                    );
                                                    sub_err_backoff.remove(&key.1);
                                                }
                                            }
                                        }
                                    }
                                    continue;
                                }
                            } else if kind == StreamKind::Lighter {
                                if let Some((ch, fast_kind)) = crate::venues::lighter::stream::try_parse_lighter_book_str(
                                    text.as_str(),
                                    &mut scratch_bids,
                                    &mut scratch_asks,
                                ) {
                                    let sym = ch
                                        .strip_prefix("order_book:")
                                        .or_else(|| ch.strip_prefix("order_book/"))
                                        .and_then(|id_str| id_str.parse::<u64>().ok())
                                        .and_then(|id| sub_ctx.lighter_id_to_sym.get(&id))
                                        .cloned();
                                    if let Some(sym) = sym {
                                        if sub_ctx.subscribed.contains(&sym) {
                                            let key = (exchange_id.to_string(), sym.clone());
                                            let book = books.entry(sym.clone()).or_default();
                                            let action = match fast_kind {
                                                crate::venues::lighter::stream::LighterFastKind::Snapshot { nonce } => {
                                                    if let Err(gap) = book.apply_snapshot_with_nonce(Some(nonce), &scratch_bids, &scratch_asks) {
                                                        self.bus.log(
                                                            "warn",
                                                            "行情",
                                                            format!(
                                                                "[公共 WS] {} {} 快照异常（{gap}），重新订阅",
                                                                crate::core::util::exchange_label(&key.0),
                                                                key.1
                                                            ),
                                                        );
                                                        FrameAction::Resubscribe
                                                    } else {
                                                        FrameAction::Publish(book.to_book(&key.0, &key.1, 10, now_ms()))
                                                    }
                                                }
                                                crate::venues::lighter::stream::LighterFastKind::Delta { begin_nonce, nonce } => {
                                                    if !book.is_synced() {
                                                        FrameAction::None
                                                    } else {
                                                        match book.apply_delta(&scratch_bids, &scratch_asks, Some(begin_nonce), Some(nonce)) {
                                                            Ok(()) => FrameAction::Publish(book.to_book(&key.0, &key.1, 10, now_ms())),
                                                            Err(gap) => {
                                                                let label = crate::core::util::exchange_label(&key.0);
                                                                let msg = match gap {
                                                                    crate::core::book::BookGap::NonceGap { expected, got } => format!(
                                                                        "[公共 WS] {label} {} 盘口跳号（期望 {expected}，收到 {got}），重新订阅",
                                                                        key.1
                                                                    ),
                                                                    crate::core::book::BookGap::Crossed { best_bid, best_ask } => format!(
                                                                        "[公共 WS] {label} {} 盘口交叉（买一 {best_bid} >= 卖一 {best_ask}），重新订阅",
                                                                        key.1
                                                                    ),
                                                                };
                                                                self.bus.log("warn", "行情", msg);
                                                                FrameAction::Resubscribe
                                                            }
                                                        }
                                                    }
                                                }
                                            };
                                            match action {
                                                FrameAction::Publish(b) => {
                                                    let slot = Arc::clone(
                                                        slots
                                                            .entry(sym.clone())
                                                            .or_insert_with(|| self.bus.get_or_register_slot(&key.0, &key.1)),
                                                    );
                                                    self.publish_slot_if_wanted(&key, &slot, b);
                                                    sub_err_backoff.remove(&key.1);
                                                    pending_resubscribe.remove(&sym);
                                                }
                                                FrameAction::Resubscribe => {
                                                    book.clear();
                                                    self.clear_stream_state(&key);
                                                    if last_resubscribe_at
                                                        .get(&sym)
                                                        .is_none_or(|t| t.elapsed() >= RESUBSCRIBE_COOLDOWN)
                                                    {
                                                        pending_resubscribe.remove(&sym);
                                                        last_resubscribe_at.insert(sym.clone(), std::time::Instant::now());
                                                        sub_ctx.resubscribe(&mut write, &sym).await?;
                                                    } else {
                                                        let was_empty = pending_resubscribe.is_empty();
                                                        if pending_resubscribe.insert(sym.clone()) {
                                                            let rem = last_resubscribe_at
                                                                .get(&sym)
                                                                .map(|t| RESUBSCRIBE_COOLDOWN.saturating_sub(t.elapsed()))
                                                                .unwrap_or(RESUBSCRIBE_COOLDOWN)
                                                                .max(Duration::from_millis(50));
                                                            let target = tokio::time::Instant::now() + rem;
                                                            if was_empty || target < resubscribe_sleep.as_ref().deadline() {
                                                                resubscribe_sleep.as_mut().reset(target);
                                                            }
                                                        }
                                                    }
                                                }
                                                FrameAction::None => {}
                                            }
                                        }
                                    }
                                    continue;
                                }
                            } else if kind == StreamKind::Arch {
                                if let Some(q) = crate::venues::arch::stream::try_parse_arch_quote_str(text.as_str()) {
                                    if let Some((sym, tick_size)) = sub_ctx.arch_id_to_sym.get(&q.market) {
                                        if sub_ctx.subscribed.contains(sym) {
                                            let bid_usd = q.bid_atoms as f64 * *tick_size;
                                            let ask_usd = q.ask_atoms as f64 * *tick_size;
                                            let key = (exchange_id.to_string(), sym.clone());
                                            let book = books.entry(sym.clone()).or_default();
                                            if !bid_usd.is_finite()
                                                || !ask_usd.is_finite()
                                                || bid_usd <= 0.0
                                                || ask_usd <= 0.0
                                                || bid_usd >= ask_usd
                                            {
                                                book.clear();
                                                self.clear_stream_state(&key);
                                                self.bus.log(
                                                    "warn",
                                                    "行情",
                                                    format!(
                                                        "[公共 WS] {} {} 报价异常（bid={bid_usd} ask={ask_usd}），已清空盘口等待新报价",
                                                        crate::core::util::exchange_label(&key.0),
                                                        key.1
                                                    ),
                                                );
                                            } else {
                                                scratch_bids.clear();
                                                scratch_bids.push((bid_usd, 1.0));
                                                scratch_asks.clear();
                                                scratch_asks.push((ask_usd, 1.0));
                                                if let Err(gap) = book.apply_snapshot(&scratch_bids, &scratch_asks) {
                                                    book.clear();
                                                    self.clear_stream_state(&key);
                                                    self.bus.log(
                                                        "warn",
                                                        "行情",
                                                        format!(
                                                            "[公共 WS] {} {} 快照异常（{gap}），已清空盘口等待重连/新快照",
                                                            crate::core::util::exchange_label(&key.0),
                                                            key.1
                                                        ),
                                                    );
                                                } else {
                                                    let slot = Arc::clone(
                                                        slots
                                                            .entry(sym.clone())
                                                            .or_insert_with(|| self.bus.get_or_register_slot(&key.0, &key.1)),
                                                    );
                                                    self.publish_slot_if_wanted(
                                                        &key,
                                                        &slot,
                                                        book.to_book(&key.0, &key.1, 10, now_ms()),
                                                    );
                                                    sub_err_backoff.remove(&key.1);
                                                }
                                            }
                                        }
                                    }
                                    continue;
                                }
                            }
                            if kind == StreamKind::Popdex {
                                let trimmed = text.trim();
                                if trimmed.eq_ignore_ascii_case("pong") {
                                    continue;
                                }
                                if trimmed.eq_ignore_ascii_case("ping") {
                                    if let Err(e) = crate::net::ws::ws_send_timeout(
                                        &mut write,
                                        Message::Text("pong".into()),
                                    )
                                    .await
                                    {
                                        return Err((format!("心跳回复发送失败：{e}"), false));
                                    }
                                    continue;
                                }
                            }
                            let v: serde_json::Value = match serde_json::from_str(text.as_str()) {
                                Ok(v) => v,
                                Err(_) => continue,
                            };
                            match classify_control_frame(kind, &v) {
                                ControlAction::ReplyText(reply) => {
                                    if let Err(e) = crate::net::ws::ws_send_timeout(&mut write, Message::Text(reply.into())).await {
                                        return Err((format!("心跳回复发送失败：{e}"), false));
                                    }
                                    continue;
                                }
                                ControlAction::ReconnectNow => {
                                    let reason = if kind == StreamKind::Arch {
                                        "服务端通知暂停或滞后（halted/lagged）"
                                    } else {
                                        "服务端通知切流（shutdown）"
                                    };
                                    return Err((reason.to_string(), true));
                                }
                                ControlAction::Ignore => continue,
                                ControlAction::Data => {}
                            }
                            if let Some(err) = extract_ws_error(&v) {
                                if apply_sub_error_sync(&v, &err, &mut sub_ctx.subscribed) {
                                    self.bus.log(
                                        "debug",
                                        "行情",
                                        format!(
                                            "[公共 WS] {} 订阅状态已按服务端响应同步：{err}",
                                            crate::core::util::exchange_label(exchange_id)
                                        ),
                                    );
                                } else {
                                    let resolved_err_sym = resolve_subscribed_err_sym(
                                        &v,
                                        &sub_ctx.subscribed,
                                        &sub_ctx.arch_id_to_sym,
                                        &sub_ctx.lighter_id_to_sym,
                                    );
                                    if let Some(failed_sym) = resolved_err_sym {
                                        sub_ctx.subscribed.remove(&failed_sym);
                                        books.remove(&failed_sym);
                                        slots.remove(&failed_sym);
                                        arcus_last_seq.remove(&failed_sym);
                                        let key = (exchange_id.to_string(), failed_sym.clone());
                                        self.clear_stream_state(&key);
                                        let err_lower = err.to_ascii_lowercase();
                                        let permanent_invalid = err_lower.contains("invalid symbol")
                                            || err_lower.contains("unknown symbol")
                                            || err_lower.contains("not found");
                                        if !permanent_invalid && self.is_wanted(&key) {
                                            let prev_attempts = sub_err_backoff
                                                .get(&failed_sym)
                                                .map(|(n, _)| *n)
                                                .unwrap_or(0);
                                            let attempts = prev_attempts.saturating_add(1);
                                            let delay_ms = 500u64
                                                .saturating_mul(1u64 << (attempts.saturating_sub(1).min(6)))
                                                .min(30_000);
                                            sub_err_backoff.insert(
                                                failed_sym.clone(),
                                                (attempts, std::time::Instant::now() + Duration::from_millis(delay_ms)),
                                            );
                                            if pending_dynamic_set.insert(failed_sym.clone()) {
                                                let was_empty = pending_dynamic_subs.is_empty();
                                                pending_dynamic_subs.push_back(failed_sym);
                                                let target = tokio::time::Instant::now()
                                                    + Duration::from_millis(delay_ms);
                                                if was_empty || target < dynamic_sub_sleep.as_ref().deadline() {
                                                    dynamic_sub_sleep.as_mut().reset(target);
                                                }
                                            }
                                        }
                                    }
                                    self.bus.log(
                                        "warn",
                                        "行情",
                                        format!(
                                            "[公共 WS] {} 实时流错误：{err}",
                                            crate::core::util::exchange_label(exchange_id)
                                        ),
                                    );
                                }
                                continue;
                            }
                            if kind == StreamKind::Arch {
                                if let Some((market_id, lots_per_unit)) =
                                    crate::venues::arch::stream::parse_arch_lot_update(&v)
                                {
                                    if let Some(scale) = self
                                        .catalog
                                        .symbol_for_market_id(exchange_id, market_id as u64)
                                        .and_then(|sym| self.catalog.get_exact(exchange_id, &sym))
                                        .and_then(|ins| arch_collateral_scale_from_instrument(&ins))
                                    {
                                        let new_tick = lots_per_unit as f64 / scale;
                                        if new_tick.is_finite() && new_tick > 0.0 {
                                            if let Some((_, tick_size)) =
                                                sub_ctx.arch_id_to_sym.get_mut(&market_id)
                                            {
                                                *tick_size = new_tick;
                                            } else if sub_ctx.arch_pending_lot_updates.len() < 4096
                                                || sub_ctx.arch_pending_lot_updates.contains_key(&market_id)
                                            {
                                                sub_ctx
                                                    .arch_pending_lot_updates
                                                    .insert(market_id, lots_per_unit);
                                            }
                                            let new_step = (lots_per_unit > 0)
                                                .then_some(1.0 / lots_per_unit as f64);
                                            self.catalog.update_tick_and_step_by_market_id(
                                                exchange_id,
                                                market_id as u64,
                                                new_tick,
                                                new_step,
                                            );
                                        }
                                    } else if sub_ctx.arch_pending_lot_updates.len() < 4096
                                        || sub_ctx.arch_pending_lot_updates.contains_key(&market_id)
                                    {
                                        sub_ctx
                                            .arch_pending_lot_updates
                                            .insert(market_id, lots_per_unit);
                                    }
                                    continue;
                                }
                            }
                            let Some(sym) = route_mux_symbol(
                                kind,
                                &v,
                                &sub_ctx.lighter_id_to_sym,
                                &sub_ctx.arch_id_to_sym,
                            ) else {
                                continue;
                            };
                            if !sub_ctx.subscribed.contains(&sym) {
                                continue;
                            }
                            let key = (exchange_id.to_string(), sym.clone());
                            let book = books.entry(sym.clone()).or_default();
                            match self.handle_frame_value(&key, kind, book, &v, Some(&mut arcus_last_seq)) {
                                FrameAction::Publish(b) => {
                                    let slot = Arc::clone(
                                        slots
                                            .entry(sym.clone())
                                            .or_insert_with(|| self.bus.get_or_register_slot(&key.0, &key.1)),
                                    );
                                    self.publish_slot_if_wanted(&key, &slot, b);
                                    sub_err_backoff.remove(&key.1);
                                    pending_resubscribe.remove(&sym);
                                }
                                FrameAction::Resubscribe => {
                                    book.clear();
                                    // C9: clear primed state + cached book on nonce gap / crossed book so
                                    // `exchange_alive` cannot keep a corrupted book "fresh".
                                    self.clear_stream_state(&key);
                                    if last_resubscribe_at
                                        .get(&sym)
                                        .is_none_or(|t| t.elapsed() >= RESUBSCRIBE_COOLDOWN)
                                    {
                                        pending_resubscribe.remove(&sym);
                                        last_resubscribe_at.insert(sym.clone(), std::time::Instant::now());
                                        sub_ctx.resubscribe(&mut write, &sym).await?;
                                    } else {
                                        let was_empty = pending_resubscribe.is_empty();
                                        if pending_resubscribe.insert(sym.clone()) {
                                            let rem = last_resubscribe_at
                                                .get(&sym)
                                                .map(|t| RESUBSCRIBE_COOLDOWN.saturating_sub(t.elapsed()))
                                                .unwrap_or(RESUBSCRIBE_COOLDOWN)
                                                .max(Duration::from_millis(50));
                                            let target = tokio::time::Instant::now() + rem;
                                            if was_empty || target < resubscribe_sleep.as_ref().deadline() {
                                                resubscribe_sleep.as_mut().reset(target);
                                            }
                                        }
                                    }
                                }
                                FrameAction::None => {}
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            alive_handle.store(now_ms(), Ordering::Relaxed);
                            if let Err(e) = crate::net::ws::ws_send_timeout(&mut write, Message::Pong(payload)).await {
                                return Err((format!("Pong 发送失败：{e}"), false));
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            alive_handle.store(now_ms(), Ordering::Relaxed);
                        }
                        Some(Ok(Message::Close(_))) => {
                            return Err(("服务器关闭连接".to_string(), false));
                        }
                        Some(Ok(_)) => {}
                        Some(Err(e)) => return Err((format!("读取失败：{e}"), false)),
                        None => return Err(("连接已关闭".to_string(), false)),
                    }
                }
            }
        }
    }

    /// C9: clear one stream's primed timestamp and cached EventBus book.
    #[cfg(test)]
    pub(crate) fn seed_primed_for_test(&self, key: &StreamKey, ts: i64) {
        crate::core::util::write_recover(&self.last_update).insert(key.clone(), ts);
    }

    pub fn clear_stream_state(&self, key: &StreamKey) {
        self.bus.remove_book(&key.0, &key.1);
        crate::core::util::write_recover(&self.last_update).remove(key);
    }

    /// C9 + P2: clear all primed timestamps, socket heartbeat, and cached EventBus books for an exchange.
    pub fn clear_exchange_state(&self, exchange_id: &str) {
        if let Some(a) = crate::core::util::read_recover(&self.exchange_alive).get(exchange_id) {
            a.store(0, Ordering::Release);
        }
        self.bus.clear_exchange_books(exchange_id);
        crate::core::util::write_recover(&self.last_update).retain(|(ex, _), _| ex != exchange_id);
    }

    /// P2: lock-free O(1) connection heartbeat refresh (only primed symbols inherit it).
    #[cfg(test)]
    pub(crate) fn touch_alive_all(&self, exchange_id: &str, _subscribed: &HashSet<String>) {
        self.exchange_alive_handle(exchange_id)
            .store(now_ms(), Ordering::Relaxed);
    }

    /// Log a dial failure once per `(exchange_id, error)`. A later success
    /// clears the entry, so a new failure after recovery logs again.
    fn log_failed(&self, exchange_id: &str, err: &str) {
        let mut last = self.last_failed.lock().unwrap_or_else(|e| e.into_inner());
        if last.get(exchange_id).map(|s| s.as_str()) == Some(err) {
            return;
        }
        last.insert(exchange_id.to_string(), err.to_string());
        self.bus.log(
            "warn",
            "行情",
            format!("[公共 WS] {} 复用流连接失败：{err}", crate::core::util::exchange_label(exchange_id)),
        );
    }

    #[cfg(test)]
    fn publish_raw(&self, key: &StreamKey, book: OrderBook) {
        let has_both_sides = !book.bids.is_empty() && !book.asks.is_empty();
        if has_both_sides {
            let book_ts = book.ts;
            // Publish to EventBus BEFORE marking `last_update` so any waiter unblocked by
            // `last_update_at(key).is_some()` or `first_frame_notify` always sees the book.
            self.bus.publish(AppEvent::Book(book));
            let was_unprimed = {
                let mut lu = crate::core::util::write_recover(&self.last_update);
                if let Some(slot) = lu.get_mut(key) {
                    *slot = book_ts;
                    false
                } else {
                    lu.insert(key.clone(), book_ts);
                    true
                }
            };
            if was_unprimed {
                self.first_frame_notify.notify_waiters();
            }
        } else {
            crate::core::util::write_recover(&self.last_update).remove(key);
            self.bus.publish(AppEvent::Book(book));
        }
    }

    /// Publish a live WS book only while `key` is still wanted under `registry`.
    /// Holds `registry` while delegating to `publish_raw` (which publishes to
    /// `bus` then updates `last_update` on two-sided books) so an in-flight frame
    /// cannot resurrect a zombie book.
    #[cfg(test)]
    pub(crate) fn publish_if_wanted(&self, key: &StreamKey, book: OrderBook) -> bool {
        let reg = crate::core::util::lock_recover(&self.registry);
        if !reg.is_wanted(key) {
            return false;
        }
        self.publish_raw(key, book);
        true
    }

    /// Hot-path WS book publish using a cached `BookSlot`: checks
    /// `slot.wanted` atomically and publishes via `EventBus::publish_slot`
    /// without locking `registry`, the global slot map, or `last_update` on
    /// steady-state two-sided ticks.
    pub(crate) fn publish_slot_if_wanted(
        &self,
        key: &StreamKey,
        slot: &crate::bus::BookSlot,
        book: OrderBook,
    ) -> bool {
        if !slot.wanted.load(Ordering::Acquire) {
            return false;
        }
        let has_both_sides = !book.bids.is_empty() && !book.asks.is_empty();
        let book_ts = book.ts;
        let Some(was_unprimed) =
            self.bus
                .publish_slot_if_wanted(slot, Arc::new(book), has_both_sides)
        else {
            return false;
        };
        if has_both_sides {
            if was_unprimed {
                let mut lu = crate::core::util::write_recover(&self.last_update);
                if slot.last_update_ms.load(Ordering::Acquire) > 0
                    && slot.wanted.load(Ordering::Acquire)
                {
                    lu.insert(key.clone(), book_ts);
                    drop(lu);
                    self.first_frame_notify.notify_waiters();
                }
            }
        } else {
            crate::core::util::write_recover(&self.last_update).remove(key);
        }
        true
    }

    /// Test helper: inject a book directly so strategy tests can feed
    /// live bids/asks without dialing a WebSocket.
    #[cfg(test)]
    pub fn inject_book(&self, key: &StreamKey, book: OrderBook) {
        self.offline.store(true, Ordering::Release);
        self.publish_raw(key, book);
    }

    /// Test helper: true when `key` is wanted AND its exchange mux task exists.
    #[cfg(test)]
    fn has_task(&self, key: &StreamKey) -> bool {
        self.registry
            .lock()
            .map(|r| r.is_wanted(key) && r.mux.contains_key(&key.0))
            .unwrap_or(false)
    }

    /// Test helper: number of active per-exchange multiplexed WS tasks.
    #[cfg(test)]
    pub(crate) fn mux_count(&self) -> usize {
        self.registry.lock().map(|r| r.mux.len()).unwrap_or(0)
    }

    #[cfg(test)]
    fn handle_frame(
        &self,
        key: &StreamKey,
        kind: StreamKind,
        book: &mut BookState,
        text: &str,
    ) -> FrameAction {
        let v: serde_json::Value = match serde_json::from_str(text) {
            Ok(v) => v,
            Err(_) => return FrameAction::None,
        };
        self.handle_frame_value(key, kind, book, &v, None)
    }

    fn handle_frame_value(
        &self,
        key: &StreamKey,
        kind: StreamKind,
        book: &mut BookState,
        v: &serde_json::Value,
        arcus_last_seq: Option<&mut HashMap<String, u64>>,
    ) -> FrameAction {
        match kind {
            StreamKind::Hyperliquid => {
                if v.get("channel").and_then(|c| c.as_str()) != Some("l2Book") {
                    return FrameAction::None;
                }
                let Some((bids, asks)) = crate::venues::hyperliquid::stream::parse_hl_l2book(v)
                else {
                    return FrameAction::None;
                };
                if let Err(gap) = book.apply_snapshot(&bids, &asks) {
                    book.clear();
                    self.clear_stream_state(key);
                    self.bus.log(
                        "warn",
                        "行情",
                        format!(
                            "[公共 WS] {} {} 快照异常（{gap}），已清空盘口等待重连/新快照",
                            crate::core::util::exchange_label(&key.0),
                            key.1
                        ),
                    );
                    return FrameAction::None;
                }
                FrameAction::Publish(book.to_book(&key.0, &key.1, 10, now_ms()))
            }
            StreamKind::Lighter => {
                let Some(frame) = crate::venues::lighter::stream::parse_lighter_book_frame(v)
                else {
                    if let Some(err) = v.get("error") {
                        self.bus.log(
                            "warn",
                            "行情",
                            format!("[公共 WS] {} {} 实时流错误：{err}", crate::core::util::exchange_label(&key.0), key.1),
                        );
                    }
                    return FrameAction::None;
                };
                match frame {
                    crate::venues::lighter::stream::LighterFrame::Snapshot {
                        nonce,
                        bids,
                        asks,
                    } => {
                        if let Err(gap) = book.apply_snapshot_with_nonce(Some(nonce), &bids, &asks) {
                            self.bus.log(
                                "warn",
                                "行情",
                                format!(
                                    "[公共 WS] {} {} 快照异常（{gap}），重新订阅",
                                    crate::core::util::exchange_label(&key.0),
                                    key.1
                                ),
                            );
                            return FrameAction::Resubscribe;
                        }
                        FrameAction::Publish(book.to_book(&key.0, &key.1, 10, now_ms()))
                    }
                    crate::venues::lighter::stream::LighterFrame::Delta {
                        begin_nonce,
                        nonce,
                        bids,
                        asks,
                    } => {
                        if !book.is_synced() {
                            return FrameAction::None;
                        }
                        match book.apply_delta(&bids, &asks, Some(begin_nonce), Some(nonce)) {
                            Ok(()) => {
                                FrameAction::Publish(book.to_book(&key.0, &key.1, 10, now_ms()))
                            }
                            Err(gap) => {
                                let label = crate::core::util::exchange_label(&key.0);
                                let msg = match gap {
                                    crate::core::book::BookGap::NonceGap { expected, got } => format!(
                                        "[公共 WS] {label} {} 盘口跳号（期望 {expected}，收到 {got}），重新订阅",
                                        key.1
                                    ),
                                    crate::core::book::BookGap::Crossed { best_bid, best_ask } => format!(
                                        "[公共 WS] {label} {} 盘口交叉（买一 {best_bid} >= 卖一 {best_ask}），重新订阅",
                                        key.1
                                    ),
                                };
                                self.bus.log("warn", "行情", msg);
                                FrameAction::Resubscribe
                            }
                        }
                    }
                }
            }
            StreamKind::Arcus => {
                let Some(ev) = crate::venues::arcus::stream::parse_arcus_l2(v) else {
                    return FrameAction::None;
                };
                match ev {
                    crate::venues::arcus::stream::ArcusL2Event::Degraded { .. } => {
                        book.clear();
                        self.clear_stream_state(key);
                        if let Some(seq_map) = arcus_last_seq {
                            seq_map.remove(&key.1);
                        }
                        self.bus.log(
                            "warn",
                            "行情",
                            format!(
                                "[公共 WS] {} {} 盘口降级，已清空盘口等待新快照",
                                crate::core::util::exchange_label(&key.0),
                                key.1
                            ),
                        );
                        FrameAction::None
                    }
                    crate::venues::arcus::stream::ArcusL2Event::Snapshot { bids, asks, seq, .. } => {
                        if let Some(seq_map) = arcus_last_seq.as_deref() {
                            if !should_accept_arcus_seq(seq_map, &key.1, seq) {
                                return FrameAction::None;
                            }
                        }
                        if let Err(gap) = book.apply_snapshot(&bids, &asks) {
                            book.clear();
                            self.clear_stream_state(key);
                            if let Some(seq_map) = arcus_last_seq {
                                seq_map.remove(&key.1);
                            }
                            self.bus.log(
                                "warn",
                                "行情",
                                format!(
                                    "[公共 WS] {} {} 快照异常（{gap}），已清空盘口等待重连/新快照",
                                    crate::core::util::exchange_label(&key.0),
                                    key.1
                                ),
                            );
                            return FrameAction::None;
                        }
                        if let (Some(seq_map), Some(s)) = (arcus_last_seq, seq) {
                            seq_map.insert(key.1.clone(), s);
                        }
                        FrameAction::Publish(book.to_book(&key.0, &key.1, 10, now_ms()))
                    }
                }
            }
            StreamKind::Arch => {
                let Some(q) = crate::venues::arch::stream::parse_arch_quote(v) else {
                    return FrameAction::None;
                };
                let Some(tick_size) = self
                    .catalog
                    .get_exact(&key.0, &key.1)
                    .and_then(|r| r.tick_size)
                    .filter(|t| t.is_finite() && *t > 0.0)
                else {
                    return FrameAction::None;
                };
                let bid_usd = q.bid_atoms as f64 * tick_size;
                let ask_usd = q.ask_atoms as f64 * tick_size;
                if !bid_usd.is_finite()
                    || !ask_usd.is_finite()
                    || bid_usd <= 0.0
                    || ask_usd <= 0.0
                    || bid_usd >= ask_usd
                {
                    book.clear();
                    self.clear_stream_state(key);
                    self.bus.log(
                        "warn",
                        "行情",
                        format!(
                            "[公共 WS] {} {} 报价异常（bid={bid_usd} ask={ask_usd}），已清空盘口等待新报价",
                            crate::core::util::exchange_label(&key.0),
                            key.1
                        ),
                    );
                    return FrameAction::None;
                }
                let bids = [(bid_usd, 1.0)];
                let asks = [(ask_usd, 1.0)];
                if let Err(gap) = book.apply_snapshot(&bids, &asks) {
                    book.clear();
                    self.clear_stream_state(key);
                    self.bus.log(
                        "warn",
                        "行情",
                        format!(
                            "[公共 WS] {} {} 快照异常（{gap}），已清空盘口等待重连/新快照",
                            crate::core::util::exchange_label(&key.0),
                            key.1
                        ),
                    );
                    return FrameAction::None;
                }
                FrameAction::Publish(book.to_book(&key.0, &key.1, 10, now_ms()))
            }
            StreamKind::Popdex => {
                let Some((_, bids, asks)) = crate::venues::popdex::stream::parse_popdex_book(v) else {
                    return FrameAction::None;
                };
                if let Err(gap) = book.apply_snapshot(&bids, &asks) {
                    book.clear();
                    self.clear_stream_state(key);
                    self.bus.log(
                        "warn",
                        "行情",
                        format!(
                            "[公共 WS] {} {} 快照异常（{gap}），已清空盘口等待重连/新快照",
                            crate::core::util::exchange_label(&key.0),
                            key.1
                        ),
                    );
                    return FrameAction::None;
                }
                FrameAction::Publish(book.to_book(&key.0, &key.1, 10, now_ms()))
            }
        }
    }
}

/// Returns `false` when an Arcus snapshot's sequence ID regresses below the
/// last accepted sequence ID for `sym` on the current connection.
fn should_accept_arcus_seq(last_seq: &HashMap<String, u64>, sym: &str, seq: Option<u64>) -> bool {
    !matches!((seq, last_seq.get(sym)), (Some(s), Some(&prev)) if s < prev)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn val(s: &str) -> serde_json::Value {
        serde_json::from_str(s).expect("fixture")
    }

    #[test]
    fn hl_l2book_parses_levels() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let mut book = BookState::new();
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());
        let raw = r#"{"channel":"l2Book","data":{"coin":"BTC","time":1,"levels":[[{"px":"100.5","sz":"2","n":1}],[{"px":"101.0","sz":"3","n":1}]]}}"#;
        match engine.handle_frame(&key, StreamKind::Hyperliquid, &mut book, raw) {
            FrameAction::Publish(b) => {
                assert_eq!(b.bids[0].0, 100.5);
                assert_eq!(b.asks[0].0, 101.0);
            }
            _ => panic!("expected publish"),
        }
    }

    #[test]
    fn hl_ignores_other_channels() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let mut book = BookState::new();
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());
        let raw = r#"{"channel":"subscriptionResponse","data":{}}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Hyperliquid, &mut book, raw),
            FrameAction::None
        ));
    }

    #[test]
    fn lighter_delta_applies_and_gap_resubscribes() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let mut book = BookState::new();
        let key: StreamKey = ("lighter".to_string(), "BTC".to_string());
        let snap = r#"{"type":"subscribed/order_book","channel":"order_book:1","order_book":{"bids":[{"price":"100","size":"1"}],"asks":[{"price":"101","size":"2"}],"nonce":10,"begin_nonce":9}}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Lighter, &mut book, snap),
            FrameAction::Publish(_)
        ));
        let gap = r#"{"type":"update/order_book","channel":"order_book:1","order_book":{"bids":[],"asks":[],"nonce":15,"begin_nonce":12}}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Lighter, &mut book, gap),
            FrameAction::Resubscribe
        ));
    }

    #[test]
    fn lighter_control_frames_reply_pong_and_reconnect_on_shutdown() {
        assert_eq!(
            classify_control_frame(StreamKind::Lighter, &val(r#"{"type":"ping"}"#)),
            ControlAction::ReplyText(r#"{"type":"pong"}"#)
        );
        assert_eq!(
            classify_control_frame(StreamKind::Lighter, &val(r#"{"type":"shutdown"}"#)),
            ControlAction::ReconnectNow
        );
        assert_eq!(
            classify_control_frame(StreamKind::Lighter, &val(r#"{"type":"connected"}"#)),
            ControlAction::Ignore
        );
        assert_eq!(
            classify_control_frame(
                StreamKind::Lighter,
                &val(r#"{"type":"update/order_book","channel":"order_book:5"}"#)
            ),
            ControlAction::Data
        );
    }

    #[test]
    fn mux_routes_all_exchange_kinds() {
        let mut lighter_map = HashMap::new();
        lighter_map.insert(42u64, "SOXL".to_string());
        let mut arch_map = HashMap::new();
        arch_map.insert(7u16, ("AAPL".to_string(), 0.01));

        assert_eq!(
            route_mux_symbol(
                StreamKind::Hyperliquid,
                &val(r#"{"channel":"l2Book","data":{"coin":"io:NVDA"}}"#),
                &lighter_map,
                &arch_map,
            )
            .as_deref(),
            Some("io:NVDA")
        );
        assert_eq!(
            route_mux_symbol(
                StreamKind::Lighter,
                &val(r#"{"type":"update/order_book","channel":"order_book:42"}"#),
                &lighter_map,
                &arch_map,
            )
            .as_deref(),
            Some("SOXL")
        );
        assert_eq!(
            route_mux_symbol(
                StreamKind::Arcus,
                &val(r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD"}"#),
                &lighter_map,
                &arch_map,
            )
            .as_deref(),
            Some("BTC-USD")
        );
        assert_eq!(
            route_mux_symbol(
                StreamKind::Arch,
                &val(r#"{"type":"quote","market":7,"bid":10000,"ask":10005}"#),
                &lighter_map,
                &arch_map,
            )
            .as_deref(),
            Some("AAPL")
        );
    }

    #[test]
    fn arch_control_frames_and_subscribe_helpers() {
        assert_eq!(
            build_subscribe_msg(StreamKind::Arch, "AAPL", Some(7), 1),
            None
        );
        assert_eq!(
            build_unsubscribe_msg(StreamKind::Arch, "AAPL", Some(7), 1),
            None
        );
        assert_eq!(
            classify_control_frame(StreamKind::Arch, &val(r#"{"type":"subscribed"}"#)),
            ControlAction::Ignore
        );
        assert_eq!(
            classify_control_frame(StreamKind::Arch, &val(r#"{"type":"settled"}"#)),
            ControlAction::Ignore
        );
        assert_eq!(
            classify_control_frame(StreamKind::Arch, &val(r#"{"type":"trade"}"#)),
            ControlAction::Ignore
        );
        assert_eq!(
            classify_control_frame(StreamKind::Arch, &val(r#"{"type":"halted"}"#)),
            ControlAction::ReconnectNow
        );
        assert_eq!(
            classify_control_frame(StreamKind::Arch, &val(r#"{"type":"lagged"}"#)),
            ControlAction::ReconnectNow
        );
        assert_eq!(
            classify_control_frame(
                StreamKind::Arch,
                &val(r#"{"type":"quote","market":7,"bid":100,"ask":101}"#)
            ),
            ControlAction::Data
        );
    }

    #[test]
    fn arcus_degraded_is_not_a_book() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let mut book = BookState::new();
        let key: StreamKey = ("arcus".to_string(), "BTC-USD".to_string());
        // First prime the book with a valid snapshot and primed timestamp.
        let snap = r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","contents":{"bids":[["64822.9","0.85"]],"asks":[["64826.9","0.85"]],"lastSequenceId":10}}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Arcus, &mut book, snap),
            FrameAction::Publish(_)
        ));
        assert!(book.is_synced());
        engine.seed_primed_for_test(&key, now_ms());
        assert!(!engine.is_stale(&key));

        // Degraded frame (without contents) clears book and stream state.
        let raw = r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","status":"degraded"}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Arcus, &mut book, raw),
            FrameAction::None
        ));
        assert!(!book.is_synced());
        assert!(engine.is_stale(&key));

        // Also clears when degraded frame carries contents.
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Arcus, &mut book, snap),
            FrameAction::Publish(_)
        ));
        engine.seed_primed_for_test(&key, now_ms());
        let raw_with_contents = r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","status":"degraded","contents":{"bids":[["64822.9","0.85"]],"asks":[["64826.9","0.85"]],"lastSequenceId":11}}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Arcus, &mut book, raw_with_contents),
            FrameAction::None
        ));
        assert!(!book.is_synced());
        assert!(engine.is_stale(&key));
    }

    #[test]
    fn arcus_seq_regression_dropped() {
        let mut last_seq = HashMap::new();
        assert!(should_accept_arcus_seq(&last_seq, "BTC-USD", Some(10)));
        last_seq.insert("BTC-USD".to_string(), 10);
        // Regressed sequence is dropped.
        assert!(!should_accept_arcus_seq(&last_seq, "BTC-USD", Some(9)));
        // Equal or advancing sequence is accepted.
        assert!(should_accept_arcus_seq(&last_seq, "BTC-USD", Some(10)));
        assert!(should_accept_arcus_seq(&last_seq, "BTC-USD", Some(11)));
        // Frames without sequence ID are accepted.
        assert!(should_accept_arcus_seq(&last_seq, "BTC-USD", None));
        // Clearing on degraded allows a fresh lower sequence ID.
        last_seq.remove("BTC-USD");
        assert!(should_accept_arcus_seq(&last_seq, "BTC-USD", Some(1)));
    }

    #[test]
    fn arcus_slow_path_enforces_seq_and_clears_on_degraded() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let mut book = BookState::new();
        let mut seq_map: HashMap<String, u64> = HashMap::new();
        let key: StreamKey = ("arcus".to_string(), "BTC-USD".to_string());

        let snap10: serde_json::Value = serde_json::from_str(
            r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","contents":{"bids":[["64822.9","0.85"]],"asks":[["64826.9","0.85"]],"lastSequenceId":10}}"#,
        )
        .unwrap();
        assert!(matches!(
            engine.handle_frame_value(&key, StreamKind::Arcus, &mut book, &snap10, Some(&mut seq_map)),
            FrameAction::Publish(_)
        ));
        assert_eq!(seq_map.get("BTC-USD"), Some(&10));

        // Regressed sequence on slow path must be dropped.
        let snap9: serde_json::Value = serde_json::from_str(
            r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","contents":{"bids":[["64820.0","0.5"]],"asks":[["64825.0","0.5"]],"lastSequenceId":9}}"#,
        )
        .unwrap();
        assert!(matches!(
            engine.handle_frame_value(&key, StreamKind::Arcus, &mut book, &snap9, Some(&mut seq_map)),
            FrameAction::None
        ));
        assert_eq!(seq_map.get("BTC-USD"), Some(&10));

        // Degraded frame on slow path must clear both book and seq_map entry.
        let degraded: serde_json::Value = serde_json::from_str(
            r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","status":"degraded"}"#,
        )
        .unwrap();
        assert!(matches!(
            engine.handle_frame_value(&key, StreamKind::Arcus, &mut book, &degraded, Some(&mut seq_map)),
            FrameAction::None
        ));
        assert!(!book.is_synced());
        assert_eq!(seq_map.get("BTC-USD"), None);

        // Post-degraded snapshot with lower sequence ID must be accepted again.
        let snap1: serde_json::Value = serde_json::from_str(
            r#"{"type":"channel_data","channel":"l2Orderbook","id":"BTC-USD","contents":{"bids":[["64822.9","0.85"]],"asks":[["64826.9","0.85"]],"lastSequenceId":1}}"#,
        )
        .unwrap();
        assert!(matches!(
            engine.handle_frame_value(&key, StreamKind::Arcus, &mut book, &snap1, Some(&mut seq_map)),
            FrameAction::Publish(_)
        ));
        assert_eq!(seq_map.get("BTC-USD"), Some(&1));
    }

    #[test]
    fn arch_crossed_quote_clears_book() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let info = crate::core::market::MarketInfo {
            exchange_id: "arch".to_string(),
            symbol: "BTC-USD".to_string(),
            base_symbol: "BTC".to_string(),
            market_id: Some(7),
            mark_px: None,
            bid_px: None,
            ask_px: None,
            mid_px: None,
            index_px: None,
            funding_rate_raw: None,
            funding_1h: None,
            funding_apr: None,
            next_funding_rate: None,
            next_funding_time: None,
            funding_interval_hours: Some(1.0),
            tick_size: Some(0.1),
            step_size: Some(0.001),
            min_notional: None,
            max_leverage: None,
            maintenance_margin_fraction: None,
            settlement_currency: "USDC".to_string(),
            open_interest_usd: None,
            volume_24h_usd: None,
            change_24h: None,
            updated_at: 1,
            quote_at: None,
        };
        catalog.store("arch", vec![info]);
        let engine = RealtimeEngine::new(bus, catalog, None);
        let mut book = BookState::new();
        let key: StreamKey = ("arch".to_string(), "BTC-USD".to_string());

        // Valid quote primes the book.
        let ok = r#"{"type":"quote","market":7,"bid":1000,"ask":1010}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Arch, &mut book, ok),
            FrameAction::Publish(_)
        ));
        assert!(book.is_synced());
        engine.seed_primed_for_test(&key, now_ms());
        assert!(!engine.is_stale(&key));

        // Crossed quote clears book and stream state.
        let crossed = r#"{"type":"quote","market":7,"bid":1020,"ask":1010}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Arch, &mut book, crossed),
            FrameAction::None
        ));
        assert!(!book.is_synced());
        assert!(engine.is_stale(&key));
    }

    #[test]
    fn popdex_empty_snapshot_clears_book() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let mut book = BookState::new();
        let key: StreamKey = ("popdex".to_string(), "BTCUSDT".to_string());

        // Valid snapshot primes the book.
        let full = r#"{"arg":{"category":"Futures","topic":"books50","symbol":"BTCUSDT"},"action":"snapshot","data":{"b":[["95000.5","1.2"]],"a":[["95001.0","0.8"]],"ts":"1"}}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Popdex, &mut book, full),
            FrameAction::Publish(_)
        ));
        assert!(book.is_synced());
        engine.seed_primed_for_test(&key, now_ms());
        assert!(!engine.is_stale(&key));

        // Empty snapshot must clear the stale book.
        let empty = r#"{"arg":{"category":"Futures","topic":"books50","symbol":"BTCUSDT"},"action":"snapshot","data":{"b":[],"a":[],"ts":"2"}}"#;
        match engine.handle_frame(&key, StreamKind::Popdex, &mut book, empty) {
            FrameAction::Publish(b) => {
                assert!(b.bids.is_empty());
                assert!(b.asks.is_empty());
            }
            _ => panic!("expected empty snapshot publish"),
        }
    }

    #[test]
    fn stale_without_any_frame() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());
        assert!(engine.is_stale(&key));
    }

    #[tokio::test]
    async fn replace_wanted_only_replaces_owner_other_pins_survive() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));
        let leg: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());
        let row: StreamKey = ("entropy".to_string(), "ETH".to_string());
        engine.ensure_wanted_for("test", vec![leg.clone()]);
        engine.replace_wanted_for("page:data", vec![row.clone()]);
        assert!(engine.is_wanted(&leg));
        assert!(engine.is_wanted(&row));
        assert_eq!(engine.mux_count(), 2);
        engine.replace_wanted_for("page:data", vec![]);
        assert!(engine.is_wanted(&leg), "other owner's pinned leg survives clear");
        assert!(!engine.is_wanted(&row), "cleared owner's row is gone");
        assert_eq!(engine.mux_count(), 1, "entropy mux aborted when empty");
    }

    #[tokio::test]
    async fn multiplex_shares_one_connection_per_exchange() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));
        let syms = ["SOXL", "MU", "INTC", "NVDA", "SNDK"];
        let rh_keys: Vec<StreamKey> = syms
            .iter()
            .map(|s| ("lighter_robinhood".to_string(), s.to_string()))
            .collect();
        let ent_keys: Vec<StreamKey> = syms
            .iter()
            .map(|s| ("entropy".to_string(), format!("io:{s}")))
            .collect();
        engine.ensure_wanted_for("strategy:1", rh_keys.clone());
        assert_eq!(engine.mux_count(), 1, "5 RH symbols share 1 WS connection");
        engine.ensure_wanted_for("strategy:1", ent_keys.clone());
        assert_eq!(engine.mux_count(), 2, "10 symbols across 2 exchanges = 2 WS connections");
        engine.release_pinned_for("strategy:1", &rh_keys, "测试释放");
        assert_eq!(engine.mux_count(), 1, "releasing all RH symbols drops RH mux");
        engine.release_all_for("strategy:1", "测试释放");
        assert_eq!(engine.mux_count(), 0, "no demand -> zero WS connections");
    }

    #[tokio::test]
    async fn mux_once_logs_failed_once_per_error() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus.clone(), catalog, None));
        let (_tx, mut rx) = mpsc::unbounded_channel();
        assert!(engine
            .mux_once("hyperliquid", StreamKind::Hyperliquid, "wss://127.0.0.1:1", &mut rx, &mut crate::venues::common::WsDropTracker::default())
            .await
            .is_err());
        assert!(engine
            .mux_once("hyperliquid", StreamKind::Hyperliquid, "wss://127.0.0.1:1", &mut rx, &mut crate::venues::common::WsDropTracker::default())
            .await
            .is_err());
        let failed: Vec<String> = bus
            .snapshot_logs()
            .into_iter()
            .map(|l| l.message)
            .filter(|m| m.contains("复用流连接失败："))
            .collect();
        assert_eq!(
            failed.len(),
            1,
            "same exchange + same error logs once: {failed:?}"
        );
        assert!(failed[0].starts_with("[公共 WS] Hyperliquid 复用流连接失败："));
    }

    #[tokio::test]
    async fn release_pinned_aborts_only_when_no_other_owner() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus.clone(), catalog, None));
        let leg: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());
        let row: StreamKey = ("entropy".to_string(), "ETH".to_string());
        engine.ensure_wanted_for("test", vec![leg.clone()]);
        engine.ensure_wanted_for("page:data", vec![row.clone()]);
        engine.ensure_wanted_for("test", vec![row.clone()]);
        assert!(engine.has_task(&leg) && engine.has_task(&row));
        engine.release_pinned_for("test", &[leg.clone(), row.clone()], "策略已停用");
        assert!(!engine.is_wanted(&leg), "released pin is gone");
        assert!(engine.is_wanted(&row), "ui key survives the release");
        assert!(!engine.has_task(&leg), "pinned-only stream is aborted");
        assert!(engine.has_task(&row), "ui stream is kept");
        let logs = bus.snapshot_logs();
        let unsub_logs: Vec<_> = logs
            .iter()
            .filter(|l| l.message.starts_with("[行情退订]"))
            .collect();
        assert_eq!(unsub_logs.len(), 1, "only truly unsubscribed leg logs once: {unsub_logs:?}");
        assert_eq!(unsub_logs[0].level, "debug");
        assert_eq!(unsub_logs[0].message, "[行情退订] Hyperliquid BTC（原因：策略已停用）");
        assert!(
            !unsub_logs[0].message.contains("Entropy"),
            "ui-held stream must not be reported as unsubscribed: {unsub_logs:?}"
        );
        // Batch release of multiple pinned-only streams must emit strictly 1 aggregated debug line.
        let batch_a = ("hyperliquid".to_string(), "SOL".to_string());
        let batch_b = ("arcus".to_string(), "ETH-USD".to_string());
        engine.ensure_wanted_for("batch", vec![batch_a.clone(), batch_b.clone()]);
        engine.release_all_for("batch", "行情页清空/离开");
        let batch_logs: Vec<_> = bus
            .snapshot_logs()
            .into_iter()
            .filter(|l| l.message.contains("行情页清空/离开"))
            .collect();
        assert_eq!(batch_logs.len(), 1, "batch release must aggregate into 1 log: {batch_logs:?}");
        assert_eq!(batch_logs[0].level, "debug");
        assert_eq!(
            batch_logs[0].message,
            "[行情退订] 释放 2 个订阅（Arcus 1、Hyperliquid 1；原因：行情页清空/离开）"
        );
        engine.release_pinned_for("test", &[("arcus".to_string(), "BTC-USD".to_string())], "测试释放");
        assert!(!bus
            .snapshot_logs()
            .into_iter()
            .any(|l| l.message.contains("Arcus BTC-USD")));
    }

    #[tokio::test]
    async fn pinned_owners_are_idempotent_and_keep_stream_until_last_owner_releases() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));
        let leg: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());
        engine.ensure_wanted_for("strategy:a", vec![leg.clone()]);
        engine.ensure_wanted_for("strategy:a", vec![leg.clone()]);
        engine.ensure_wanted_for("strategy:b", vec![leg.clone()]);
        engine.release_all_for("strategy:a", "测试释放");
        assert!(engine.is_wanted(&leg), "strategy:b still holds pin");
        assert!(engine.has_task(&leg), "task stays alive while strategy:b holds pin");
        engine.release_pinned_for("strategy:b", std::slice::from_ref(&leg), "测试释放");
        assert!(!engine.is_wanted(&leg), "released once last owner drops");
        assert!(!engine.has_task(&leg), "task aborted once last owner drops");
    }

    #[test]
    fn stream_key_input_matches_frontend_payload() {
        let keys: Vec<StreamKeyInput> = serde_json::from_str(
            r#"[{"exchangeId":"hyperliquid","symbol":"BTC"},{"exchangeId":"entropy","symbol":"ETH"}]"#,
        )
        .expect("frontend payload must deserialize");
        assert_eq!(keys.len(), 2);
        assert_eq!(keys[0].exchange_id, "hyperliquid");
        assert_eq!(keys[0].symbol, "BTC");
        assert_eq!(keys[1].exchange_id, "entropy");
    }

    #[tokio::test]
    async fn wait_for_first_frame_waits_then_returns() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());
        let eng2 = Arc::clone(&engine);
        let k2 = key.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            eng2.inject_book(
                &k2,
                OrderBook {
                    adapter_id: "hyperliquid".to_string(),
                    symbol: "BTC".to_string(),
                    bids: vec![crate::core::types::PriceLevel(100.0, 1.0)],
                    asks: vec![crate::core::types::PriceLevel(101.0, 1.0)],
                    ts: now_ms(),
                },
            );
        });
        assert!(engine.wait_for_first_frame(&key, Duration::from_secs(1)).await);
    }

    #[test]
    fn public_heartbeat_matches_venue_contracts_without_lighter_json_ping() {
        match public_heartbeat_frame(StreamKind::Hyperliquid) {
            Message::Text(txt) => assert_eq!(txt.as_str(), r#"{"method":"ping"}"#),
            other => panic!("Hyperliquid must send JSON ping, got {other:?}"),
        }
        for kind in [StreamKind::Lighter, StreamKind::Arcus, StreamKind::Arch] {
            assert!(
                matches!(public_heartbeat_frame(kind), Message::Ping(_)),
                "{kind:?} must use WS protocol Ping, never JSON ping"
            );
        }
    }

    #[test]
    fn lighter_nonce_gap_triggers_resubscribe() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let key: StreamKey = ("lighter".to_string(), "BTC".to_string());
        let mut book = BookState::default();
        let snap = r#"{"type":"subscribed/order_book","channel":"order_book:1","order_book":{"asks":[{"price":"101","size":"1"}],"bids":[{"price":"100","size":"1"}],"nonce":10}}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Lighter, &mut book, snap),
            FrameAction::Publish(_)
        ));
        let gap = r#"{"type":"update/order_book","channel":"order_book:1","order_book":{"asks":[],"bids":[{"price":"100","size":"2"}],"begin_nonce":12,"nonce":13}}"#;
        assert!(matches!(
            engine.handle_frame(&key, StreamKind::Lighter, &mut book, gap),
            FrameAction::Resubscribe
        ));
    }

    #[test]
    fn is_fresh_timestamps_enforces_two_tier_bounds() {
        let now = 1_000_000i64;
        // Invalid / zero timestamp is never fresh.
        assert!(!is_fresh_timestamps(0, Some(now), now));
        assert!(!is_fresh_timestamps(-1, Some(now), now));

        // Tier 1: book within 10s is fresh even without a socket heartbeat.
        assert!(is_fresh_timestamps(now - STREAM_STALE_MS, None, now));
        assert!(is_fresh_timestamps(now - 5_000, Some(now - 90_000), now));

        // Tier 2: quiet symbol (10s < age <= 60s) requires alive socket (<= 25s).
        assert!(!is_fresh_timestamps(now - 10_001, None, now));
        assert!(is_fresh_timestamps(now - 30_000, Some(now - SOCKET_ALIVE_MS), now));
        assert!(!is_fresh_timestamps(now - 30_000, Some(now - SOCKET_ALIVE_MS - 1), now));
        assert!(is_fresh_timestamps(now - SYMBOL_QUIET_MAX_MS, Some(now), now));

        // Hard 60s ceiling: stalled > 60s is stale even when shared socket is active.
        assert!(!is_fresh_timestamps(now - SYMBOL_QUIET_MAX_MS - 1, Some(now), now));
    }

    #[test]
    fn shared_socket_alive_cannot_keep_quiet_symbol_fresh_past_60s() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let now = now_ms();
        let key_stale: StreamKey = ("hyperliquid".to_string(), "QUIET".to_string());
        let key_quiet_ok: StreamKey = ("hyperliquid".to_string(), "ACTIVE".to_string());

        let mk = |sym: &str, ts: i64| OrderBook {
            adapter_id: "hyperliquid".to_string(),
            symbol: sym.to_string(),
            bids: vec![crate::core::types::PriceLevel(100.0, 1.0)],
            asks: vec![crate::core::types::PriceLevel(101.0, 1.0)],
            ts,
        };

        let stale_ts = now - SYMBOL_QUIET_MAX_MS - 5_000;
        let quiet_ts = now - 20_000;
        engine.inject_book(&key_stale, mk("QUIET", stale_ts));
        engine.inject_book(&key_quiet_ok, mk("ACTIVE", quiet_ts));
        engine.touch_alive_all("hyperliquid", &HashSet::new());

        assert!(engine.is_stale(&key_stale));
        assert!(!engine.is_fresh_at(&key_stale, None, now));
        assert_eq!(engine.last_update_at(&key_stale), Some(stale_ts));

        assert!(!engine.is_stale(&key_quiet_ok));
        assert!(engine.is_fresh_at(&key_quiet_ok, None, now));
        assert!(engine.last_update_at(&key_quiet_ok).is_some_and(|ts| ts >= now - 1_000));
    }

    #[tokio::test]
    async fn publish_if_wanted_prevents_zombie_book_after_unsubscribe() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus.clone(), catalog, None));
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());
        let book = OrderBook {
            adapter_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            bids: vec![crate::core::types::PriceLevel(100.0, 1.0)],
            asks: vec![crate::core::types::PriceLevel(101.0, 1.0)],
            ts: now_ms(),
        };

        // Unwanted key cannot publish a zombie book.
        assert!(!engine.publish_if_wanted(&key, book.clone()));
        assert!(bus.get_book("hyperliquid", "BTC").is_none());
        assert!(engine.symbol_last_update_at(&key).is_none());

        // Wanted key publishes normally.
        engine.ensure_wanted_for("strategy:1", vec![key.clone()]);
        assert!(engine.publish_if_wanted(&key, book.clone()));
        assert!(bus.get_book("hyperliquid", "BTC").is_some());
        assert!(engine.symbol_last_update_at(&key).is_some());

        // After unsubscribe, an in-flight frame must not resurrect the book.
        engine.release_pinned_for("strategy:1", std::slice::from_ref(&key), "test");
        assert!(bus.get_book("hyperliquid", "BTC").is_none());
        assert!(!engine.publish_if_wanted(&key, book));
        assert!(bus.get_book("hyperliquid", "BTC").is_none());
        assert!(engine.symbol_last_update_at(&key).is_none());
    }

    #[tokio::test]
    async fn is_wanted_by_tracks_per_owner_pins() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());

        assert!(!engine.is_wanted_by("owner:a", &key));
        assert!(!engine.is_wanted_by("owner:b", &key));

        engine.ensure_wanted_for("owner:a", vec![key.clone()]);
        assert!(engine.is_wanted_by("owner:a", &key));
        assert!(!engine.is_wanted_by("owner:b", &key));

        engine.ensure_wanted_for("owner:b", vec![key.clone()]);
        assert!(engine.is_wanted_by("owner:a", &key));
        assert!(engine.is_wanted_by("owner:b", &key));

        engine.release_pinned_for("owner:a", std::slice::from_ref(&key), "test");
        assert!(!engine.is_wanted_by("owner:a", &key));
        assert!(engine.is_wanted_by("owner:b", &key));

        engine.release_all_for("owner:b", "test");
        assert!(!engine.is_wanted_by("owner:b", &key));
    }

    #[tokio::test]
    async fn empty_depth_frame_does_not_prime_or_notify_first_frame() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());

        let cases = [
            (vec![], vec![]),
            (vec![crate::core::types::PriceLevel(100.0, 1.0)], vec![]),
            (vec![], vec![crate::core::types::PriceLevel(101.0, 1.0)]),
        ];
        for (bids, asks) in cases {
            let eng2 = Arc::clone(&engine);
            let k2 = key.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                eng2.inject_book(
                    &k2,
                    OrderBook {
                        adapter_id: "hyperliquid".to_string(),
                        symbol: "BTC".to_string(),
                        bids,
                        asks,
                        ts: now_ms(),
                    },
                );
            });
            assert!(
                !engine
                    .wait_for_first_frame(&key, Duration::from_millis(40))
                    .await
            );
            assert!(engine.symbol_last_update_at(&key).is_none());
        }

        // A valid two-sided frame primes `last_update` and wakes `wait_for_first_frame`.
        let eng2 = Arc::clone(&engine);
        let k2 = key.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10)).await;
            eng2.inject_book(
                &k2,
                OrderBook {
                    adapter_id: "hyperliquid".to_string(),
                    symbol: "BTC".to_string(),
                    bids: vec![crate::core::types::PriceLevel(100.0, 1.0)],
                    asks: vec![crate::core::types::PriceLevel(101.0, 1.0)],
                    ts: now_ms(),
                },
            );
        });
        assert!(engine.wait_for_first_frame(&key, Duration::from_secs(1)).await);
        assert!(engine.symbol_last_update_at(&key).is_some());
    }

    #[test]
    fn primed_then_empty_or_one_sided_book_clears_last_update_and_marks_stale() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = RealtimeEngine::new(bus, catalog, None);
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());

        let mk_book = |bids: Vec<crate::core::types::PriceLevel>,
                       asks: Vec<crate::core::types::PriceLevel>| OrderBook {
            adapter_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            bids,
            asks,
            ts: now_ms(),
        };

        let cases = [
            (vec![], vec![]),
            (vec![crate::core::types::PriceLevel(100.0, 1.0)], vec![]),
            (vec![], vec![crate::core::types::PriceLevel(101.0, 1.0)]),
        ];

        for (bids, asks) in cases {
            engine.inject_book(
                &key,
                mk_book(
                    vec![crate::core::types::PriceLevel(100.0, 1.0)],
                    vec![crate::core::types::PriceLevel(101.0, 1.0)],
                ),
            );
            engine.touch_alive_all("hyperliquid", &HashSet::new());
            assert!(engine.symbol_last_update_at(&key).is_some());
            assert!(!engine.is_stale(&key));

            engine.inject_book(&key, mk_book(bids, asks));
            assert!(engine.symbol_last_update_at(&key).is_none());
            assert!(engine.is_stale(&key));
        }
    }

    #[tokio::test]
    async fn shutdown_prevents_late_ensure_and_replace_from_spawning_mux() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());

        engine.ensure_wanted_for("strategy:1", vec![key.clone()]);
        assert_eq!(engine.mux_count(), 1);

        engine.shutdown();
        assert_eq!(engine.mux_count(), 0);
        assert!(!engine.is_wanted(&key));

        engine.ensure_wanted_for("strategy:1", vec![key.clone()]);
        assert_eq!(engine.mux_count(), 0);
        assert!(!engine.is_wanted(&key));

        engine.replace_wanted_for("page:data", vec![key.clone()]);
        assert_eq!(engine.mux_count(), 0);
        assert!(!engine.is_wanted(&key));
    }

    #[tokio::test]
    async fn dead_mux_is_detected_and_respawned_by_ensure_and_replace() {
        let bus = EventBus::new(16);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));
        let key: StreamKey = ("hyperliquid".to_string(), "BTC".to_string());

        // Helper: insert a pinned key with a dead MuxHandle (rx dropped immediately).
        let insert_dead = |eng: &RealtimeEngine| {
            let (tx, rx) = mpsc::unbounded_channel();
            drop(rx);
            assert!(tx.is_closed());
            let task = tauri::async_runtime::spawn(async {});
            let mut reg = eng.registry.lock().unwrap_or_else(|e| e.into_inner());
            reg.pinned
                .entry(key.clone())
                .or_default()
                .insert("strategy:1".to_string());
            reg.mux.insert("hyperliquid".to_string(), MuxHandle { tx, task });
            assert!(!reg.has_live_mux("hyperliquid"));
        };

        insert_dead(&engine);
        engine.ensure_wanted_for("strategy:1", vec![key.clone()]);
        {
            let reg = engine.registry.lock().unwrap_or_else(|e| e.into_inner());
            assert!(reg.has_live_mux("hyperliquid"));
        }

        insert_dead(&engine);
        engine.replace_wanted_for("strategy:1", vec![key.clone()]);
        {
            let reg = engine.registry.lock().unwrap_or_else(|e| e.into_inner());
            assert!(reg.has_live_mux("hyperliquid"));
        }

        engine.shutdown();
    }
}


#[cfg(test)]
mod prop_tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    use proptest::prelude::*;

    use super::{RealtimeEngine, StreamKey};
    use crate::bus::EventBus;
    use crate::core::types::{OrderBook, PriceLevel};
    use crate::market::catalog::MarketCatalog;

    #[derive(Clone, Debug)]
    enum StreamOp {
        Replace(usize, Vec<usize>),
        Pin(usize, Vec<usize>),
        Release(usize, Vec<usize>),
        ReleaseAll(usize),
    }

    fn stream_op_strategy() -> impl Strategy<Value = StreamOp> {
        prop_oneof![
            (0usize..3, prop::collection::vec(0usize..4, 0..=4))
                .prop_map(|(o, ks)| StreamOp::Replace(o, ks)),
            (0usize..3, prop::collection::vec(0usize..4, 1..=3))
                .prop_map(|(o, ks)| StreamOp::Pin(o, ks)),
            (0usize..3, prop::collection::vec(0usize..4, 1..=3))
                .prop_map(|(o, ks)| StreamOp::Release(o, ks)),
            (0usize..3).prop_map(StreamOp::ReleaseAll),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]

        #[test]
        fn p5_realtime_owner_pinned_state_machine(
            ops in prop::collection::vec(stream_op_strategy(), 1..25)
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("rt");
            rt.block_on(async {
                let universe: Vec<StreamKey> = vec![
                    ("hyperliquid".into(), "BTC".into()),
                    ("hyperliquid".into(), "ETH".into()),
                    ("entropy".into(), "io:NVDA".into()),
                    ("arcus".into(), "SOL-USD".into()),
                ];
                let owners = ["strategy:a", "strategy:b", "order:1"];
                let bus = EventBus::new(64);
                let catalog = Arc::new(MarketCatalog::new(bus.clone()));
                let engine = Arc::new(RealtimeEngine::new(bus, catalog, None));

                let mut model_pinned: HashMap<StreamKey, HashSet<String>> = HashMap::new();

                for op in ops {
                    match op {
                        StreamOp::Replace(o_idx, idxs) => {
                            let owner = owners[o_idx];
                            let ks: Vec<StreamKey> = idxs.into_iter().map(|i| universe[i].clone()).collect();
                            engine.replace_wanted_for(owner, ks.clone());
                            model_pinned.retain(|_, set| {
                                set.remove(owner);
                                !set.is_empty()
                            });
                            for k in ks {
                                model_pinned.entry(k).or_default().insert(owner.to_string());
                            }
                        }
                        StreamOp::Pin(o_idx, idxs) => {
                            let owner = owners[o_idx];
                            let ks: Vec<StreamKey> = idxs.into_iter().map(|i| universe[i].clone()).collect();
                            engine.ensure_wanted_for(owner, ks.clone());
                            for k in ks {
                                model_pinned.entry(k).or_default().insert(owner.to_string());
                            }
                        }
                        StreamOp::Release(o_idx, idxs) => {
                            let owner = owners[o_idx];
                            let ks: Vec<StreamKey> = idxs.into_iter().map(|i| universe[i].clone()).collect();
                            engine.release_pinned_for(owner, &ks, "测试释放");
                            for k in ks {
                                if let Some(set) = model_pinned.get_mut(&k) {
                                    set.remove(owner);
                                    if set.is_empty() {
                                        model_pinned.remove(&k);
                                    }
                                }
                            }
                        }
                        StreamOp::ReleaseAll(o_idx) => {
                            let owner = owners[o_idx];
                            engine.release_all_for(owner, "测试释放");
                            model_pinned.retain(|_, set| {
                                set.remove(owner);
                                !set.is_empty()
                            });
                        }
                    }
                    for k in &universe {
                        let expected = model_pinned.get(k).map(|s| !s.is_empty()).unwrap_or(false);
                        assert_eq!(engine.is_wanted(k), expected, "mismatch for {k:?}");
                    }
                }
                for owner in owners {
                    engine.release_all_for(owner, "测试释放");
                }
            });
        }

        #[test]
        fn p23_ws_disconnect_and_nonce_gap_clear_book_and_primed(
            sym_a in "[A-Z]{2,6}",
            sym_b in "[A-Z]{2,6}",
            bid in 10.0f64..1000.0,
        ) {
            prop_assume!(sym_a != sym_b);
            let bus = EventBus::new(64);
            let catalog = Arc::new(MarketCatalog::new(bus.clone()));
            let rt = RealtimeEngine::new(bus.clone(), catalog, None);
            let key_a = ("lighter".to_string(), sym_a.clone());
            let key_b = ("lighter".to_string(), sym_b.clone());
            let mk_book = |sym: &str| OrderBook {
                adapter_id: "lighter".to_string(),
                symbol: sym.to_string(),
                bids: vec![PriceLevel(bid, 5.0)],
                asks: vec![PriceLevel(bid + 1.0, 5.0)],
                ts: crate::core::util::now_ms(),
            };
            rt.inject_book(&key_a, mk_book(&sym_a));
            rt.inject_book(&key_b, mk_book(&sym_b));
            prop_assert!(bus.get_book("lighter", &sym_a).is_some());
            prop_assert!(rt.last_update_at(&key_a).is_some());

            rt.clear_stream_state(&key_a);
            prop_assert!(bus.get_book("lighter", &sym_a).is_none());
            prop_assert!(rt.last_update_at(&key_a).is_none());
            prop_assert!(bus.get_book("lighter", &sym_b).is_some());

            let mut sub = HashSet::new();
            sub.insert(sym_a.clone());
            sub.insert(sym_b.clone());
            rt.touch_alive_all("lighter", &sub);
            prop_assert!(rt.last_update_at(&key_a).is_none());
            prop_assert!(bus.get_book("lighter", &sym_a).is_none());
            prop_assert!(rt.last_update_at(&key_b).is_some());

            rt.clear_exchange_state("lighter");
            prop_assert!(bus.get_book("lighter", &sym_b).is_none());
            prop_assert!(rt.last_update_at(&key_b).is_none());
        }

        #[test]
        fn p7_16_realtime_engine_page_owner_isolation(
            ops in prop::collection::vec(
                (
                    prop::bool::ANY,
                    prop::collection::hash_set(
                        prop::sample::select(vec!["BTC", "ETH", "SOL", "ARB", "DOGE"]),
                        0..4,
                    ),
                ),
                2..20,
            )
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _guard = rt.enter();
            let bus = EventBus::new(16);
            let catalog = Arc::new(MarketCatalog::new(bus.clone()));
            let streams = Arc::new(RealtimeEngine::new(bus, catalog, None));

            let ex = "test_owner_iso";
            let mut model: HashMap<&'static str, HashSet<&'static str>> = HashMap::new();

            for (is_data, syms) in ops {
                let owner = if is_data { "page:data" } else { "page:trading" };
                let other = if is_data { "page:trading" } else { "page:data" };
                let other_before: HashSet<&'static str> =
                    model.get(other).cloned().unwrap_or_default();

                if syms.is_empty() {
                    streams.release_all_for(owner, "测试释放");
                    model.remove(owner);
                } else {
                    let keys: Vec<(String, String)> =
                        syms.iter().map(|s| (ex.to_string(), (*s).to_string())).collect();
                    streams.replace_wanted_for(owner, keys);
                    model.insert(owner, syms);
                }

                for s in &other_before {
                    let key = (ex.to_string(), (*s).to_string());
                    prop_assert!(
                        streams.is_wanted(&key),
                        "updating {owner} must never drop {s} still owned by {other}"
                    );
                }
                for s in ["BTC", "ETH", "SOL", "ARB", "DOGE"] {
                    let key = (ex.to_string(), s.to_string());
                    let expected = model.values().any(|set| set.contains(s));
                    prop_assert_eq!(streams.is_wanted(&key), expected);
                }
            }
        }
    }

    #[tokio::test]
    async fn p_realtime_owner_isolation_and_replace_idempotence() {
        let bus = EventBus::new(64);
        let catalog = Arc::new(MarketCatalog::new(bus.clone()));
        let rt = Arc::new(RealtimeEngine::new(bus, catalog, None));

        let k1 = ("hyperliquid".to_string(), "BTC".to_string());
        let k2 = ("hyperliquid".to_string(), "ETH".to_string());
        let k3 = ("entropy".to_string(), "io:SOL".to_string());

        rt.replace_wanted_for("strategy:a", vec![k1.clone(), k2.clone()]);
        rt.replace_wanted_for("strategy:b", vec![k2.clone(), k3.clone()]);
        assert!(rt.is_wanted(&k1) && rt.is_wanted(&k2) && rt.is_wanted(&k3));

        rt.replace_wanted_for("strategy:a", vec![k2.clone(), k1.clone()]);
        assert!(rt.is_wanted(&k1) && rt.is_wanted(&k2) && rt.is_wanted(&k3));

        rt.release_all_for("strategy:a", "测试释放");
        assert!(!rt.is_wanted(&k1));
        assert!(rt.is_wanted(&k2));
        assert!(rt.is_wanted(&k3));

        rt.release_all_for("strategy:b", "测试释放");
        assert!(!rt.is_wanted(&k2));
        assert!(!rt.is_wanted(&k3));
    }

    proptest! {
        #[test]
        fn p_is_fresh_timestamps_two_tier_invariants(
            book_age in 0i64..120_000,
            alive_age in prop::option::of(0i64..60_000),
        ) {
            let now = 10_000_000i64;
            let book_ts = now - book_age;
            let alive_ts = alive_age.map(|a| now - a);
            let fresh = super::is_fresh_timestamps(book_ts, alive_ts, now);
            let expected = if book_age <= super::STREAM_STALE_MS {
                true
            } else if book_age <= super::SYMBOL_QUIET_MAX_MS {
                alive_age.is_some_and(|a| a <= super::SOCKET_ALIVE_MS)
            } else {
                false
            };
            prop_assert_eq!(fresh, expected);
        }
    }

    #[test]
    fn sub_error_sync_handles_already_and_not_subscribed() {
        let mut subscribed = HashSet::new();
        let already = serde_json::json!({
            "type": "error",
            "message": "Already subscribed to l2Orderbook BTC-USD"
        });
        let err = super::extract_ws_error(&already).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&already, &err, &mut subscribed));
        assert!(subscribed.contains("BTC-USD"));

        let not_sub = serde_json::json!({
            "type": "error",
            "id": "ETH-USD",
            "message": "Not subscribed"
        });
        subscribed.insert("ETH-USD".to_string());
        let err2 = super::extract_ws_error(&not_sub).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&not_sub, &err2, &mut subscribed));
        assert!(!subscribed.contains("ETH-USD"));

        let other = serde_json::json!({ "type": "error", "message": "rate limit" });
        let err3 = super::extract_ws_error(&other).unwrap_or_default();
        assert!(!super::apply_sub_error_sync(&other, &err3, &mut subscribed));

        // Arbitrary request "id" like "sub-1" must NOT override the symbol parsed from message.
        let req_id_err = serde_json::json!({
            "type": "error",
            "id": "sub-1",
            "message": "Not subscribed to ETH-USD"
        });
        subscribed.insert("ETH-USD".to_string());
        subscribed.insert("BTC-USD".to_string());
        let err4 = super::extract_ws_error(&req_id_err).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&req_id_err, &err4, &mut subscribed));
        assert!(!subscribed.contains("ETH-USD"));
        assert!(subscribed.contains("BTC-USD"));

        // "error": null and "error": false must be ignored by extract_ws_error.
        assert_eq!(
            super::extract_ws_error(&serde_json::json!({ "error": null, "data": {} })),
            None
        );
        assert_eq!(
            super::extract_ws_error(&serde_json::json!({ "error": false, "data": {} })),
            None
        );
    }

    #[test]
    fn is_fresh_at_requires_primed_even_with_book_ts_override() {
        let bus = EventBus::new(16);
        let rt = RealtimeEngine::new(
            bus.clone(),
            Arc::new(MarketCatalog::new(bus)),
            None,
        );
        let key = ("hyperliquid".to_string(), "BTC".to_string());
        let now = 1_700_000_000_000i64;
        // Unprimed stream must return false even when book_ts_override is fresh.
        assert!(!rt.is_fresh_at(&key, Some(now), now));
        // After priming, is_fresh_at returns true.
        crate::core::util::write_recover(&rt.last_update).insert(key.clone(), now);
        assert!(rt.is_fresh_at(&key, Some(now), now));
        // After clear_stream_state, stale book_ts_override must NOT bypass primed gate.
        rt.clear_stream_state(&key);
        assert!(!rt.is_fresh_at(&key, Some(now), now));
    }

    #[test]
    fn sub_error_sync_already_subscribed_uses_symbol_id_when_untracked() {
        let mut subscribed = HashSet::new();
        let already_id = serde_json::json!({
            "type": "error",
            "id": "ETH-USD",
            "message": "Already subscribed"
        });
        let err = super::extract_ws_error(&already_id).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&already_id, &err, &mut subscribed));
        assert!(subscribed.contains("ETH-USD"));

        // Pure-lowercase request id noise must not be inserted into subscribed.
        let req_id_noise = serde_json::json!({
            "type": "error",
            "id": "sub-1",
            "message": "Already subscribed"
        });
        let err2 = super::extract_ws_error(&req_id_noise).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&req_id_noise, &err2, &mut subscribed));
        assert!(!subscribed.contains("sub-1"));
        assert_eq!(subscribed.len(), 1);
    }

    #[test]
    fn sub_error_sync_prefers_subscribed_id_over_channel_trailing_token() {
        let mut subscribed = HashSet::new();
        subscribed.insert("BTC-USD".to_string());
        let frame = serde_json::json!({
            "type": "error",
            "id": "BTC-USD",
            "message": "Not subscribed to l2Orderbook"
        });
        let err = super::extract_ws_error(&frame).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&frame, &err, &mut subscribed));
        assert!(!subscribed.contains("BTC-USD"));
        assert!(subscribed.is_empty());
    }

    #[test]
    fn sub_error_sync_rejects_uppercase_request_id_prefix() {
        let mut subscribed = HashSet::new();
        let frame = serde_json::json!({
            "type": "error",
            "id": "REQ-1",
            "message": "Already subscribed"
        });
        let err = super::extract_ws_error(&frame).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&frame, &err, &mut subscribed));
        assert!(!subscribed.contains("REQ-1"));
        assert!(subscribed.is_empty());
    }

    #[test]
    fn sub_error_sync_ignores_empty_symbol_and_falls_back_to_id() {
        let mut subscribed = HashSet::new();
        let frame = serde_json::json!({
            "type": "error",
            "symbol": "",
            "id": "ETH-USD",
            "message": "Already subscribed"
        });
        let err = super::extract_ws_error(&frame).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&frame, &err, &mut subscribed));
        assert!(!subscribed.contains(""));
        assert!(subscribed.contains("ETH-USD"));
        assert_eq!(subscribed.len(), 1);
    }

    #[test]
    fn sub_error_sync_rejects_numeric_and_order_book_channel_tokens() {
        let mut subscribed = HashSet::new();
        subscribed.insert("BTC-USD".to_string());

        let ch_slash = serde_json::json!({
            "type": "error",
            "message": "Already subscribed to channel order_book/42"
        });
        let err1 = super::extract_ws_error(&ch_slash).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&ch_slash, &err1, &mut subscribed));
        assert!(!subscribed.contains("order_book/42"));

        let ch_colon = serde_json::json!({
            "type": "error",
            "message": "Already subscribed to channel order_book:42"
        });
        let err2 = super::extract_ws_error(&ch_colon).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&ch_colon, &err2, &mut subscribed));
        assert!(!subscribed.contains("order_book:42"));

        let numeric_code = serde_json::json!({
            "type": "error",
            "message": "Already subscribed (code 4001)"
        });
        let err3 = super::extract_ws_error(&numeric_code).unwrap_or_default();
        assert!(super::apply_sub_error_sync(&numeric_code, &err3, &mut subscribed));
        assert!(!subscribed.contains("4001"));

        assert_eq!(subscribed.len(), 1);
        assert!(subscribed.contains("BTC-USD"));
    }

    #[test]
    fn popdex_control_frame_and_error_extraction() {
        use super::{classify_control_frame, ControlAction, StreamKind};
        let val = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
        assert_eq!(
            classify_control_frame(StreamKind::Popdex, &val(r#"{"event":"subscribe","success":true}"#)),
            ControlAction::Ignore
        );
        assert_eq!(
            classify_control_frame(StreamKind::Popdex, &val(r#"{"event":"unsubscribe"}"#)),
            ControlAction::Ignore
        );
        assert_eq!(
            classify_control_frame(
                StreamKind::Popdex,
                &val(r#"{"event":"subscribe","success":true,"error":null,"ret_msg":""}"#)
            ),
            ControlAction::Ignore
        );

        let failed_sub = val(r#"{"event":"subscribe","success":false,"ret_msg":"invalid symbol"}"#);
        assert_eq!(
            classify_control_frame(StreamKind::Popdex, &failed_sub),
            ControlAction::Data
        );
        assert_eq!(
            super::extract_ws_error(&failed_sub).as_deref(),
            Some("invalid symbol")
        );

        let with_error = val(r#"{"event":"subscribe","error":"bad arg"}"#);
        assert_eq!(
            classify_control_frame(StreamKind::Popdex, &with_error),
            ControlAction::Data
        );
        assert_eq!(
            super::extract_ws_error(&with_error).as_deref(),
            Some("\"bad arg\"")
        );

        let with_ret_msg = val(r#"{"event":"subscribe","ret_msg":"rate limited"}"#);
        assert_eq!(
            classify_control_frame(StreamKind::Popdex, &with_ret_msg),
            ControlAction::Data
        );

        let event_err = val(r#"{"event":"error","msg":"bad channel"}"#);
        assert_eq!(
            super::extract_ws_error(&event_err).as_deref(),
            Some("bad channel")
        );

        let msg_fallback = val(r#"{"success":false,"message":"denied"}"#);
        assert_eq!(
            super::extract_ws_error(&msg_fallback).as_deref(),
            Some("denied")
        );

        let raw_fallback = val(r#"{"success":false,"code":1001}"#);
        assert_eq!(
            super::extract_ws_error(&raw_fallback),
            Some(raw_fallback.to_string())
        );

        let priority = val(r#"{"event":"error","ret_msg":"primary","msg":"secondary","message":"tertiary"}"#);
        assert_eq!(
            super::extract_ws_error(&priority).as_deref(),
            Some("primary")
        );
    }

    #[test]
    fn entry_freshness_enforces_strict_10s_without_60s_quiet_bypass() {
        let now = 1_700_000_000_000i64;
        assert!(crate::data_engine::realtime::is_entry_fresh_timestamps(now - 10_000, now));
        assert!(!crate::data_engine::realtime::is_entry_fresh_timestamps(now - 10_001, now));
        assert!(!crate::data_engine::realtime::is_entry_fresh_timestamps(0, now));
        // Contrast: two-tier display/close freshness still allows 10s..60s with fresh heartbeat.
        assert!(crate::data_engine::realtime::is_fresh_timestamps(now - 20_000, Some(now), now));
    }

}
