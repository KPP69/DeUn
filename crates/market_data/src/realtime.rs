//! On-demand per-exchange multiplexed public WebSocket order-book engine (`RealtimeEngine`).
//!
//! Design invariants:
//! - **Per-exchange multiplexing**: Each active `exchange_id` holds at most one
//!   TCP+TLS+WebSocket connection, dynamically sending `subscribe`/`unsubscribe`.
//! - **No demand, no connection**: When `ui ∪ pinned` for an exchange becomes
//!   empty, its multiplexed task is aborted immediately.
//! - **Single-lock atomic registry**: `ui`, owner-scoped `pinned`, and `mux`
//!   handles share one `Mutex<StreamRegistry>`.
//! - **Unified 20s keepalive + 45s read silence timeout**: Passive pong replies
//!   for Lighter/Arcus, graceful `shutdown` instant reconnect, and Lighter
//!   nonce-gap resubscribe.
//! - **Unidirectional events**: Publishes live [`OrderBook`] snapshots into
//!   memory, writes BBO back to [`MarketCatalog`], and broadcasts [`MarketEvent`].

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use deun_core::{BookState, OrderBook, StreamKind};
use deun_venues::common::now_ms;
use deun_venues::lighter::stream::LighterFrame;
use deun_venues::transport::ws::{
    WS_CONNECT_TIMEOUT, WsBackoff, connect_ws, format_delay, ws_send_timeout,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

use crate::catalog::MarketCatalog;
use crate::{MarketEvent, MarketEventTx};

/// Milliseconds without a frame after which a streamed book counts as stale (10s).
pub const STREAM_STALE_MS: i64 = 10_000;

/// Alias for [`STREAM_STALE_MS`] used by strategy freshness guards.
pub const BOOK_STALE_MS: i64 = STREAM_STALE_MS;

/// One subscribed market: `(exchange_id, symbol)`.
pub type StreamKey = (String, String);

/// Frontend-compatible `(exchange_id, symbol)` subscription item.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamKeyInput {
    pub exchange_id: String,
    pub symbol: String,
}

#[derive(Debug, Clone)]
enum MuxCmd {
    Subscribe(String),
    Unsubscribe(String),
}

struct MuxHandle {
    tx: mpsc::UnboundedSender<MuxCmd>,
    task: JoinHandle<()>,
}

enum FrameAction {
    Publish(OrderBook),
    Resubscribe,
    None,
}

#[derive(Debug, PartialEq, Eq)]
enum ControlAction {
    ReplyText(&'static str),
    ReconnectNow,
    Ignore,
    Data,
}

#[derive(Default)]
struct StreamRegistry {
    ui: HashSet<StreamKey>,
    pinned: HashMap<StreamKey, HashSet<String>>,
    mux: HashMap<String, MuxHandle>,
}

impl StreamRegistry {
    fn is_wanted(&self, key: &StreamKey) -> bool {
        self.ui.contains(key) || self.pinned.contains_key(key)
    }

    fn wanted_symbols_for(&self, exchange_id: &str) -> HashSet<String> {
        let mut syms = HashSet::new();
        for (ex, sym) in self.ui.iter().chain(self.pinned.keys()) {
            if ex == exchange_id {
                syms.insert(sym.clone());
            }
        }
        syms
    }

    fn has_any_wanted_for(&self, exchange_id: &str) -> bool {
        self.ui
            .iter()
            .chain(self.pinned.keys())
            .any(|(ex, _)| ex == exchange_id)
    }
}

/// Resolve the shared multiplexed public WebSocket endpoint for an exchange.
pub fn exchange_mux_endpoint(exchange_id: &str) -> Option<(StreamKind, &'static str)> {
    match exchange_id {
        "hyperliquid" | "entropy" => {
            Some((StreamKind::Hyperliquid, "wss://api.hyperliquid.xyz/ws"))
        }
        "lighter" => Some((
            StreamKind::Lighter,
            "wss://mainnet.zklighter.elliot.ai/stream?readonly=true",
        )),
        "lighter_robinhood" => Some((
            StreamKind::Lighter,
            "wss://api.rh.lighter.xyz/stream?readonly=true",
        )),
        "arcus" => Some((StreamKind::Arcus, "wss://api.arcus.xyz/v1/ws")),
        "ondoperps" => Some((StreamKind::OndoPerps, "wss://api.ondoperps.xyz/ws")),
        _ => None,
    }
}

pub(crate) fn public_heartbeat_frame(kind: StreamKind) -> Message {
    match kind {
        StreamKind::Hyperliquid => Message::Text(r#"{"method":"ping"}"#.to_string().into()),
        StreamKind::OndoPerps => Message::Text(r#"{"op":"ping"}"#.to_string().into()),
        StreamKind::Lighter | StreamKind::Arcus => Message::Ping(Default::default()),
    }
}

pub(crate) fn build_subscribe_msg(
    kind: StreamKind,
    symbol: &str,
    market_id: Option<u64>,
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
        StreamKind::OndoPerps => Some(
            serde_json::json!({
                "op": "subscribe",
                "channel": "depthBooksPerps",
                "markets": [symbol],
                "limit": 20
            })
            .to_string(),
        ),
    }
}

pub(crate) fn build_unsubscribe_msg(
    kind: StreamKind,
    symbol: &str,
    market_id: Option<u64>,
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
        StreamKind::OndoPerps => Some(
            serde_json::json!({
                "op": "unsubscribe",
                "channel": "depthBooksPerps",
                "markets": [symbol]
            })
            .to_string(),
        ),
    }
}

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
        StreamKind::OndoPerps => match v.get("type").and_then(|t| t.as_str()) {
            Some("pong") | Some("subscribed") | Some("unsubscribed") | Some("loggedIn") => {
                ControlAction::Ignore
            }
            _ => ControlAction::Data,
        },
    }
}

fn route_mux_symbol(
    kind: StreamKind,
    v: &serde_json::Value,
    lighter_id_to_sym: &HashMap<u64, String>,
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
        StreamKind::OndoPerps => v
            .get("data")
            .and_then(|d| d.as_array())
            .and_then(|a| a.first())
            .and_then(|item| item.get("market"))
            .and_then(|m| m.as_str())
            .map(|s| s.to_string()),
    }
}

/// On-demand multiplexed public WebSocket engine for all 6 venues.
pub struct RealtimeEngine {
    catalog: Arc<MarketCatalog>,
    events_tx: MarketEventTx,
    registry: Mutex<StreamRegistry>,
    books: RwLock<HashMap<StreamKey, (Arc<OrderBook>, i64)>>,
    exchange_alive: Mutex<HashMap<String, Arc<AtomicI64>>>,
    dropped_exchanges: Mutex<HashSet<String>>,
    first_frame_notify: Mutex<HashMap<StreamKey, Arc<Notify>>>,
    runtime_handle: RwLock<Option<tokio::runtime::Handle>>,
}

impl RealtimeEngine {
    pub fn new(catalog: Arc<MarketCatalog>) -> Arc<Self> {
        let events_tx = catalog.events_tx();
        Arc::new(Self {
            catalog,
            events_tx,
            registry: Mutex::new(StreamRegistry::default()),
            books: RwLock::new(HashMap::new()),
            exchange_alive: Mutex::new(HashMap::new()),
            dropped_exchanges: Mutex::new(HashSet::new()),
            first_frame_notify: Mutex::new(HashMap::new()),
            runtime_handle: RwLock::new(None),
        })
    }

    /// Bind a Tokio runtime handle used as fallback when callers invoke subscription
    /// APIs from outside a Tokio context.
    pub fn set_runtime_handle(&self, handle: tokio::runtime::Handle) {
        *self
            .runtime_handle
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(handle);
    }

    fn resolve_runtime_handle(&self) -> Option<tokio::runtime::Handle> {
        tokio::runtime::Handle::try_current().ok().or_else(|| {
            self.runtime_handle
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        })
    }

    pub fn subscribe_events(&self) -> tokio::sync::broadcast::Receiver<MarketEvent> {
        self.events_tx.subscribe()
    }

    /// Replace the UI's currently visible symbol set.
    pub fn set_wanted(self: &Arc<Self>, keys: Vec<StreamKey>) {
        let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        let old_ui = std::mem::replace(&mut reg.ui, keys.into_iter().collect());
        let mut touched_exchanges: HashSet<String> = HashSet::new();
        for key in old_ui.difference(&reg.ui) {
            if !reg.is_wanted(key) {
                touched_exchanges.insert(key.0.clone());
                if let Some(h) = reg.mux.get(&key.0) {
                    let _ = h.tx.send(MuxCmd::Unsubscribe(key.1.clone()));
                }
                self.clear_stream_state(key);
            }
        }
        for key in reg.ui.difference(&old_ui) {
            touched_exchanges.insert(key.0.clone());
            if let Some(h) = reg.mux.get(&key.0) {
                let _ = h.tx.send(MuxCmd::Subscribe(key.1.clone()));
            }
        }
        self.reconcile_mux_locked(&mut reg, touched_exchanges);
    }

    pub fn is_wanted(&self, key: &StreamKey) -> bool {
        self.registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_wanted(key)
    }

    /// Returns `true` when at least one UI subscriber (default `ui` set or a pinned owner
    /// that does not start with `"strategy:"` or `"order:"`, e.g. `"page:data"` / `"page:trading"`)
    /// is actively viewing `(exchange_id, symbol)`.
    pub fn is_ui_wanted(&self, exchange_id: &str, symbol: &str) -> bool {
        let key = (exchange_id.to_string(), symbol.to_string());
        let reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        if reg.ui.contains(&key) {
            return true;
        }
        reg.pinned.get(&key).is_some_and(|owners| {
            owners
                .iter()
                .any(|o| !o.starts_with("strategy:") && !o.starts_with("order:"))
        })
    }

    /// Pin keys on behalf of an owner (e.g. a running strategy instance).
    pub fn ensure_wanted_for(self: &Arc<Self>, owner: &str, keys: Vec<StreamKey>) {
        let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        let mut touched = HashSet::new();
        for key in keys {
            let was_wanted = reg.is_wanted(&key);
            reg.pinned
                .entry(key.clone())
                .or_default()
                .insert(owner.to_string());
            if !was_wanted {
                touched.insert(key.0.clone());
                if let Some(h) = reg.mux.get(&key.0) {
                    let _ = h.tx.send(MuxCmd::Subscribe(key.1.clone()));
                }
            }
        }
        self.reconcile_mux_locked(&mut reg, touched);
    }

    /// Atomically replace all pinned keys for `owner`.
    pub fn replace_wanted_for(self: &Arc<Self>, owner: &str, keys: Vec<StreamKey>) {
        let next_set: HashSet<StreamKey> = keys.into_iter().collect();
        let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        let mut touched = HashSet::new();

        // Remove stale pins for this owner.
        let mut to_remove_keys = Vec::new();
        for (k, owners) in reg.pinned.iter_mut() {
            if owners.contains(owner) && !next_set.contains(k) {
                owners.remove(owner);
                if owners.is_empty() {
                    to_remove_keys.push(k.clone());
                }
            }
        }
        for k in to_remove_keys {
            reg.pinned.remove(&k);
            if !reg.is_wanted(&k) {
                touched.insert(k.0.clone());
                if let Some(h) = reg.mux.get(&k.0) {
                    let _ = h.tx.send(MuxCmd::Unsubscribe(k.1.clone()));
                }
                self.clear_stream_state(&k);
            }
        }

        // Insert newly pinned keys.
        for k in next_set {
            let was_wanted = reg.is_wanted(&k);
            reg.pinned
                .entry(k.clone())
                .or_default()
                .insert(owner.to_string());
            if !was_wanted {
                touched.insert(k.0.clone());
                if let Some(h) = reg.mux.get(&k.0) {
                    let _ = h.tx.send(MuxCmd::Subscribe(k.1.clone()));
                }
            }
        }
        self.reconcile_mux_locked(&mut reg, touched);
    }

    /// Release specific pinned keys for `owner`.
    pub fn release_pinned_for(&self, owner: &str, keys: &[StreamKey]) {
        let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        let mut touched = HashSet::new();
        for k in keys {
            let empty_after = if let Some(owners) = reg.pinned.get_mut(k) {
                owners.remove(owner);
                owners.is_empty()
            } else {
                false
            };
            if empty_after {
                reg.pinned.remove(k);
                if !reg.is_wanted(k) {
                    touched.insert(k.0.clone());
                    if let Some(h) = reg.mux.get(&k.0) {
                        let _ = h.tx.send(MuxCmd::Unsubscribe(k.1.clone()));
                    }
                    self.clear_stream_state(k);
                }
            }
        }
        self.stop_idle_mux_locked(&mut reg, touched);
    }

    /// Release all keys pinned by `owner`.
    pub fn release_all_for(&self, owner: &str) {
        let keys: Vec<StreamKey> = {
            let reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
            reg.pinned
                .iter()
                .filter(|(_, owners)| owners.contains(owner))
                .map(|(k, _)| k.clone())
                .collect()
        };
        self.release_pinned_for(owner, &keys);
    }

    /// Active multiplexed exchange count (for diagnostics & tests).
    pub fn active_exchange_count(&self) -> usize {
        self.registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .mux
            .len()
    }

    fn stop_idle_mux_locked(&self, reg: &mut StreamRegistry, touched: HashSet<String>) {
        for ex in touched {
            if !reg.has_any_wanted_for(&ex)
                && let Some(h) = reg.mux.remove(&ex)
            {
                h.task.abort();
                self.clear_exchange_state(&ex);
            }
        }
    }

    fn reconcile_mux_locked(
        self: &Arc<Self>,
        reg: &mut StreamRegistry,
        touched: HashSet<String>,
    ) {
        for ex in touched {
            let has_demand = reg.has_any_wanted_for(&ex);
            if has_demand {
                if !reg.mux.contains_key(&ex)
                    && let Some(handle) = self.resolve_runtime_handle()
                {
                    let (tx, rx) = mpsc::unbounded_channel();
                    let engine = Arc::clone(self);
                    let ex_id = ex.clone();
                    let task = handle.spawn(async move {
                        engine.run_mux_exchange(ex_id, rx).await;
                    });
                    reg.mux.insert(ex, MuxHandle { tx, task });
                }
            } else if let Some(h) = reg.mux.remove(&ex) {
                h.task.abort();
                self.clear_exchange_state(&ex);
            }
        }
    }

    /// Zero-deep-copy handle to the latest cached L2 order book for `(exchange_id, symbol)`.
    pub fn get_book_arc(&self, key: &StreamKey) -> Option<Arc<OrderBook>> {
        self.books
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .map(|(b, _)| Arc::clone(b))
    }

    /// Latest cached L2 order book for `(exchange_id, symbol)`.
    pub fn get_book(&self, key: &StreamKey) -> Option<OrderBook> {
        self.get_book_arc(key).map(|b| (*b).clone())
    }

    /// Snapshot of all currently cached L2 order books.
    pub fn all_books(&self) -> Vec<OrderBook> {
        self.books
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(|(b, _)| (**b).clone())
            .collect()
    }

    /// Timestamp of the last received book update for `key`.
    pub fn last_update_at(&self, key: &StreamKey) -> Option<i64> {
        self.books
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .map(|(_, ts)| *ts)
    }

    /// Effective freshness timestamp for `key`: `max(book.ts, last_ws_frame_at)`.
    ///
    /// Returns `None` if no book snapshot has ever been received for `key`.
    /// Taking the maximum with the exchange mux socket's `last_ws_frame_at`
    /// prevents quiet symbols with a primed book from being falsely marked stale.
    pub fn effective_book_ts(&self, key: &StreamKey) -> Option<i64> {
        let book_ts = self.last_update_at(key)?;
        let ex_alive = self
            .exchange_alive
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key.0)
            .map(|a| a.load(Ordering::Relaxed))
            .unwrap_or(0);
        Some(book_ts.max(ex_alive))
    }

    /// True if `key` has no effective book or mux frame within [`BOOK_STALE_MS`] (10s).
    pub fn is_stale(&self, key: &StreamKey) -> bool {
        let Some(ts) = self.effective_book_ts(key) else {
            return true;
        };
        now_ms().saturating_sub(ts) > BOOK_STALE_MS
    }

    /// Gracefully tear down and recreate all active public market-data WS mux
    /// connections (e.g. after a hot proxy change), automatically re-subscribing
    /// every currently wanted (`ui ∪ pinned`) symbol.
    pub fn reconnect_all(self: &Arc<Self>) -> usize {
        let mut reg = self.registry.lock().unwrap_or_else(|e| e.into_inner());
        let active_exchanges: HashSet<String> = reg
            .ui
            .iter()
            .chain(reg.pinned.keys())
            .map(|(ex, _)| ex.clone())
            .collect();

        for (ex, handle) in reg.mux.drain() {
            handle.task.abort();
            if let Ok(map) = self.exchange_alive.lock()
                && let Some(a) = map.get(&ex)
            {
                a.store(0, Ordering::Relaxed);
            }
        }

        let count = active_exchanges.len();
        self.reconcile_mux_locked(&mut reg, active_exchanges);
        count
    }

    /// Wait up to `timeout` until a live book is available for `key`.
    pub async fn wait_for_first_frame(&self, key: &StreamKey, timeout: Duration) -> bool {
        if !self.is_stale(key) {
            return true;
        }
        let notify = {
            let mut map = self
                .first_frame_notify
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            Arc::clone(map.entry(key.clone()).or_insert_with(|| Arc::new(Notify::new())))
        };
        if !self.is_stale(key) {
            return true;
        }
        let _ = tokio::time::timeout(timeout, notify.notified()).await;
        !self.is_stale(key)
    }

    pub fn clear_stream_state(&self, key: &StreamKey) {
        if let Ok(mut b) = self.books.write() {
            b.remove(key);
        }
    }

    pub fn clear_exchange_state(&self, exchange_id: &str) {
        if let Ok(mut b) = self.books.write() {
            b.retain(|(ex, _), _| ex != exchange_id);
        }
        if let Ok(map) = self.exchange_alive.lock()
            && let Some(a) = map.get(exchange_id)
        {
            a.store(0, Ordering::Relaxed);
        }
    }

    /// Directly inject an order book (for tests or external feeds).
    pub fn inject_book(&self, key: &StreamKey, book: OrderBook) {
        self.publish(key, book);
    }

    fn exchange_alive_handle(&self, exchange_id: &str) -> Arc<AtomicI64> {
        let mut map = self
            .exchange_alive
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            map.entry(exchange_id.to_string())
                .or_insert_with(|| Arc::new(AtomicI64::new(0))),
        )
    }

    fn publish(&self, key: &StreamKey, book: OrderBook) {
        let ts = now_ms();
        let bid = book.bids.first().map(|l| l.0);
        let ask = book.asks.first().map(|l| l.0);
        let book_arc = Arc::new(book);
        let bbo_changed = if let Ok(mut b) = self.books.write() {
            let prev_bbo = b.get(key).map(|(prev, _)| {
                (
                    prev.bids.first().map(|l| l.0),
                    prev.asks.first().map(|l| l.0),
                )
            });
            b.insert(key.clone(), (Arc::clone(&book_arc), ts));
            prev_bbo != Some((bid, ask))
        } else {
            true
        };
        if bbo_changed {
            self.catalog.apply_bbo(&key.0, &key.1, bid, ask);
        }
        if let Ok(mut map) = self.first_frame_notify.lock()
            && let Some(n) = map.remove(key)
        {
            n.notify_waiters();
        }
        if self.events_tx.receiver_count() > 0 {
            let _ = self.events_tx.send(MarketEvent::OrderBookUpdated {
                exchange_id: key.0.clone(),
                symbol: key.1.clone(),
                book: (*book_arc).clone(),
            });
        }
    }

    fn handle_frame_value(
        &self,
        key: &StreamKey,
        kind: StreamKind,
        book: &mut BookState,
        v: &serde_json::Value,
    ) -> FrameAction {
        match kind {
            StreamKind::Hyperliquid => {
                let Some((bids, asks)) = deun_venues::hyperliquid::stream::parse_hl_l2book(v)
                else {
                    return FrameAction::None;
                };
                book.apply_snapshot(&bids, &asks);
                FrameAction::Publish(book.to_book(&key.0, &key.1, 20, now_ms()))
            }
            StreamKind::Arcus => {
                let Some((bids, asks)) = deun_venues::arcus::stream::parse_arcus_l2(v) else {
                    return FrameAction::None;
                };
                book.apply_snapshot(&bids, &asks);
                FrameAction::Publish(book.to_book(&key.0, &key.1, 20, now_ms()))
            }
            StreamKind::Lighter => {
                let Some(frame) = deun_venues::lighter::stream::parse_lighter_book_frame(v) else {
                    return FrameAction::None;
                };
                match frame {
                    LighterFrame::Snapshot { nonce, bids, asks } => {
                        book.apply_snapshot_with_nonce(Some(nonce), &bids, &asks);
                        FrameAction::Publish(book.to_book(&key.0, &key.1, 20, now_ms()))
                    }
                    LighterFrame::Delta {
                        begin_nonce,
                        nonce,
                        bids,
                        asks,
                    } => match book.apply_delta(&bids, &asks, Some(begin_nonce), Some(nonce)) {
                        Ok(()) => {
                            if book.is_synced() {
                                FrameAction::Publish(book.to_book(&key.0, &key.1, 20, now_ms()))
                            } else {
                                FrameAction::None
                            }
                        }
                        Err(gap) => {
                            tracing::warn!(
                                exchange = %key.0,
                                symbol = %key.1,
                                gap = %gap,
                                "Lighter book gap detected, resubscribing"
                            );
                            FrameAction::Resubscribe
                        }
                    },
                }
            }
            StreamKind::OndoPerps => FrameAction::None,
        }
    }

    async fn run_mux_exchange(
        self: Arc<Self>,
        exchange_id: String,
        mut cmd_rx: mpsc::UnboundedReceiver<MuxCmd>,
    ) {
        let Some((kind, url)) = exchange_mux_endpoint(&exchange_id) else {
            tracing::warn!(exchange = %exchange_id, "unsupported public WS exchange");
            return;
        };

        let mut backoff = WsBackoff::new();
        loop {
            let has_demand = self
                .registry
                .lock()
                .map(|r| r.has_any_wanted_for(&exchange_id))
                .unwrap_or(false);
            if !has_demand {
                return;
            }
            let started = std::time::Instant::now();
            match self.mux_once(&exchange_id, kind, url, &mut cmd_rx).await {
                Ok(()) => return,
                Err((err, fast_reconnect)) => {
                    backoff.maybe_reset(started.elapsed());
                    self.clear_exchange_state(&exchange_id);
                    if let Ok(mut d) = self.dropped_exchanges.lock() {
                        d.insert(exchange_id.clone());
                    }
                    let has_demand = self
                        .registry
                        .lock()
                        .map(|r| r.has_any_wanted_for(&exchange_id))
                        .unwrap_or(false);
                    if !has_demand {
                        return;
                    }
                    let wait = if fast_reconnect {
                        Duration::from_millis(500)
                    } else {
                        backoff.next_delay()
                    };
                    tracing::warn!(
                        exchange = %exchange_id,
                        err = %err,
                        retry_in = %format_delay(wait),
                        "public WS disconnected, scheduling reconnect"
                    );
                    let sleep = tokio::time::sleep(wait);
                    tokio::pin!(sleep);
                    loop {
                        tokio::select! {
                            _ = &mut sleep => break,
                            msg = cmd_rx.recv() => {
                                if msg.is_none() {
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    async fn mux_once(
        &self,
        exchange_id: &str,
        kind: StreamKind,
        url: &str,
        cmd_rx: &mut mpsc::UnboundedReceiver<MuxCmd>,
    ) -> Result<(), (String, bool)> {
        let tag = format!("{exchange_id}-public-ws");
        let (stream, _resp) = connect_ws(url, WS_CONNECT_TIMEOUT, &tag)
            .await
            .map_err(|e| (e, false))?;

        let was_dropped = self
            .dropped_exchanges
            .lock()
            .map(|mut d| d.remove(exchange_id))
            .unwrap_or(false);
        if was_dropped {
            let _ = self.events_tx.send(MarketEvent::StreamReconnected {
                exchange_id: exchange_id.to_string(),
                ts: now_ms(),
            });
        }

        let (mut write, mut read) = stream.split();
        let alive_handle = self.exchange_alive_handle(exchange_id);

        struct MuxSubCtx<'a> {
            kind: StreamKind,
            exchange_id: &'a str,
            catalog: &'a MarketCatalog,
            subscribed: HashSet<String>,
            pending_lighter: HashSet<String>,
            lighter_id_to_sym: HashMap<u64, String>,
            lighter_sym_to_id: HashMap<String, u64>,
        }
        impl<'a> MuxSubCtx<'a> {
            fn build_sub(&mut self, sym: &str) -> Option<String> {
                let market_id = if self.kind == StreamKind::Lighter {
                    let mid = self.catalog.market_id(self.exchange_id, sym);
                    if let Some(id) = mid {
                        self.lighter_id_to_sym.insert(id, sym.to_string());
                        self.lighter_sym_to_id.insert(sym.to_string(), id);
                        self.pending_lighter.remove(sym);
                    } else {
                        self.pending_lighter.insert(sym.to_string());
                        return None;
                    }
                    mid
                } else {
                    None
                };
                build_subscribe_msg(self.kind, sym, market_id)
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
                let Some(msg) = self.build_sub(sym) else {
                    return Ok(false);
                };
                ws_send_timeout(write, Message::Text(msg.into()))
                    .await
                    .map_err(|e| (format!("{err_prefix}：{e}"), false))?;
                self.subscribed.insert(sym.to_string());
                Ok(true)
            }
        }

        let mut sub_ctx = MuxSubCtx {
            kind,
            exchange_id,
            catalog: &self.catalog,
            subscribed: HashSet::new(),
            pending_lighter: HashSet::new(),
            lighter_id_to_sym: HashMap::new(),
            lighter_sym_to_id: HashMap::new(),
        };
        let mut books: HashMap<String, BookState> = HashMap::new();

        let initial_syms: Vec<String> = self
            .registry
            .lock()
            .map(|r| r.wanted_symbols_for(exchange_id).into_iter().collect())
            .unwrap_or_default();
        if initial_syms.is_empty() {
            return Ok(());
        }

        let mut sent_in_chunk = 0usize;
        for sym in &initial_syms {
            if sent_in_chunk >= 15 {
                tokio::time::sleep(Duration::from_millis(60)).await;
                sent_in_chunk = 0;
            }
            if sub_ctx.try_subscribe(&mut write, sym, "订阅发送失败").await? {
                sent_in_chunk += 1;
            }
        }

        const PUBLIC_WS_HEARTBEAT: Duration = Duration::from_secs(20);
        const READ_SILENCE_TIMEOUT: Duration = Duration::from_secs(45);
        let mut heartbeat_tick = tokio::time::interval(PUBLIC_WS_HEARTBEAT);
        heartbeat_tick.tick().await;
        let mut pending_tick = tokio::time::interval(Duration::from_secs(2));
        pending_tick.tick().await;
        let mut last_rx = std::time::Instant::now();

        loop {
            tokio::select! {
                _ = heartbeat_tick.tick() => {
                    if last_rx.elapsed() >= READ_SILENCE_TIMEOUT {
                        return Err(("公共行情流 45 秒无收包（半开连接），主动重连".to_string(), false));
                    }
                    if let Err(e) = ws_send_timeout(&mut write, public_heartbeat_frame(kind)).await {
                        return Err((format!("心跳发送失败：{e}"), false));
                    }
                }
                _ = pending_tick.tick(), if !sub_ctx.pending_lighter.is_empty() => {
                    let retries: Vec<String> = sub_ctx.pending_lighter.iter().cloned().collect();
                    for sym in retries {
                        sub_ctx.try_subscribe(&mut write, &sym, "补订阅发送失败").await?;
                    }
                }
                cmd = cmd_rx.recv() => {
                    let Some(cmd) = cmd else {
                        return Ok(());
                    };
                    match cmd {
                        MuxCmd::Subscribe(sym) => {
                            if sub_ctx.subscribed.contains(&sym) {
                                continue;
                            }
                            sub_ctx.try_subscribe(&mut write, &sym, "动态订阅发送失败").await?;
                        }
                        MuxCmd::Unsubscribe(sym) => {
                            sub_ctx.pending_lighter.remove(&sym);
                            books.remove(&sym);
                            if sub_ctx.subscribed.remove(&sym) {
                                let mid = sub_ctx.lighter_sym_to_id.remove(&sym);
                                if let Some(id) = mid {
                                    sub_ctx.lighter_id_to_sym.remove(&id);
                                }
                                if let Some(unsub) = build_unsubscribe_msg(kind, &sym, mid)
                                    && let Err(e) = ws_send_timeout(&mut write, Message::Text(unsub.into())).await
                                {
                                    return Err((format!("退订发送失败：{e}"), false));
                                }
                            }
                        }
                    }
                }
                msg = read.next() => {
                    last_rx = std::time::Instant::now();
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            alive_handle.store(now_ms(), Ordering::Relaxed);
                            let Ok(v) = serde_json::from_str::<serde_json::Value>(text.as_str()) else {
                                continue;
                            };
                            match classify_control_frame(kind, &v) {
                                ControlAction::ReplyText(reply) => {
                                    if let Err(e) = ws_send_timeout(&mut write, Message::Text(reply.into())).await {
                                        return Err((format!("心跳回复发送失败：{e}"), false));
                                    }
                                    continue;
                                }
                                ControlAction::ReconnectNow => {
                                    return Err(("服务端通知切流（shutdown）".to_string(), true));
                                }
                                ControlAction::Ignore => continue,
                                ControlAction::Data => {}
                            }
                            if kind == StreamKind::OndoPerps {
                                let updates = deun_venues::ondoperps::stream::parse_ondoperps_depth_all(&v);
                                if !updates.is_empty() {
                                    for (mkt, (bids, asks)) in updates {
                                        let key = (exchange_id.to_string(), mkt.clone());
                                        let book = books.entry(mkt).or_default();
                                        book.apply_snapshot(&bids, &asks);
                                        self.publish(&key, book.to_book(&key.0, &key.1, 20, now_ms()));
                                    }
                                    continue;
                                }
                            }
                            let Some(sym) = route_mux_symbol(kind, &v, &sub_ctx.lighter_id_to_sym) else {
                                continue;
                            };
                            let key = (exchange_id.to_string(), sym.clone());
                            let book = books.entry(sym.clone()).or_default();
                            match self.handle_frame_value(&key, kind, book, &v) {
                                FrameAction::Publish(b) => self.publish(&key, b),
                                FrameAction::Resubscribe => {
                                    book.clear();
                                    self.clear_stream_state(&key);
                                    let mid = sub_ctx.lighter_sym_to_id.get(&sym).copied();
                                    if let Some(sub) = build_subscribe_msg(kind, &sym, mid)
                                        && let Err(e) = ws_send_timeout(&mut write, Message::Text(sub.into())).await
                                    {
                                        return Err((format!("重订阅发送失败：{e}"), false));
                                    }
                                }
                                FrameAction::None => {}
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            alive_handle.store(now_ms(), Ordering::Relaxed);
                            if let Err(e) = ws_send_timeout(&mut write, Message::Pong(payload)).await {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use deun_core::PriceLevel;

    #[test]
    fn mux_endpoints_and_control_frames_cover_all_venues() {
        for ex in [
            "hyperliquid",
            "entropy",
            "lighter",
            "lighter_robinhood",
            "arcus",
            "ondoperps",
        ] {
            assert!(exchange_mux_endpoint(ex).is_some(), "missing mux for {ex}");
        }
        assert_eq!(
            classify_control_frame(StreamKind::Lighter, &serde_json::json!({"type": "ping"})),
            ControlAction::ReplyText(r#"{"type":"pong"}"#)
        );
        assert_eq!(
            classify_control_frame(
                StreamKind::Lighter,
                &serde_json::json!({"type": "shutdown"})
            ),
            ControlAction::ReconnectNow
        );
        assert_eq!(
            classify_control_frame(
                StreamKind::OndoPerps,
                &serde_json::json!({"type": "pong"})
            ),
            ControlAction::Ignore
        );
    }

    #[test]
    fn owner_scoped_pinning_and_book_injection_work() {
        let cat = Arc::new(MarketCatalog::new());
        let rt = RealtimeEngine::new(cat);
        let key: StreamKey = ("hyperliquid".into(), "BTC".into());

        rt.ensure_wanted_for("strat-1", vec![key.clone()]);
        rt.ensure_wanted_for("strat-2", vec![key.clone()]);
        assert!(rt.is_wanted(&key));

        rt.release_all_for("strat-1");
        assert!(rt.is_wanted(&key));

        rt.release_all_for("strat-2");
        assert!(!rt.is_wanted(&key));

        assert!(rt.is_stale(&key));
        rt.inject_book(
            &key,
            OrderBook {
                adapter_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                bids: vec![PriceLevel(95_000.0, 1.5)],
                asks: vec![PriceLevel(95_001.0, 2.0)],
                ts: now_ms(),
            },
        );
        assert!(!rt.is_stale(&key));
        assert_eq!(rt.get_book(&key).unwrap().bids[0].0, 95_000.0);
    }

    #[test]
    fn route_mux_symbol_extracts_all_formats() {
        let mut lmap = HashMap::new();
        lmap.insert(42u64, "BTC".to_string());
        assert_eq!(
            route_mux_symbol(
                StreamKind::Hyperliquid,
                &serde_json::json!({"channel":"l2Book","data":{"coin":"io:NVDA"}}),
                &lmap
            )
            .as_deref(),
            Some("io:NVDA")
        );
        assert_eq!(
            route_mux_symbol(
                StreamKind::Lighter,
                &serde_json::json!({"channel":"order_book:42"}),
                &lmap
            )
            .as_deref(),
            Some("BTC")
        );
        assert_eq!(
            route_mux_symbol(
                StreamKind::Arcus,
                &serde_json::json!({"channel":"l2Orderbook","id":"BTC-USD"}),
                &lmap
            )
            .as_deref(),
            Some("BTC-USD")
        );
    }

    #[test]
    fn realtime_engine_spawns_mux_via_injected_runtime_handle() {
        let rt_tokio = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .expect("build tokio runtime");
        let cat = Arc::new(MarketCatalog::new());
        let engine = RealtimeEngine::new(cat);
        engine.set_runtime_handle(rt_tokio.handle().clone());

        // Call from a plain OS thread with NO Tokio reactor in TLS.
        let eng_clone = Arc::clone(&engine);
        std::thread::spawn(move || {
            eng_clone.set_wanted(vec![("hyperliquid".into(), "BTC".into())]);
        })
        .join()
        .expect("join thread");

        assert_eq!(engine.active_exchange_count(), 1);
        engine.set_wanted(vec![]);
        assert_eq!(engine.active_exchange_count(), 0);
    }

    #[test]
    fn ui_set_wanted_empty_never_kills_strategy_or_order_pins() {
        let cat = Arc::new(MarketCatalog::new());
        let rt = RealtimeEngine::new(cat);
        let key: StreamKey = ("hyperliquid".into(), "ETH".into());

        rt.set_wanted(vec![key.clone()]);
        rt.ensure_wanted_for("strat-1", vec![key.clone()]);
        rt.ensure_wanted_for("order-1", vec![key.clone()]);
        assert!(rt.is_wanted(&key));

        // UI clears its own subscription -> strategy & order pins must keep stream alive.
        rt.set_wanted(vec![]);
        assert!(rt.is_wanted(&key));

        rt.release_all_for("strat-1");
        assert!(rt.is_wanted(&key));

        rt.release_all_for("order-1");
        assert!(!rt.is_wanted(&key));
    }

    #[test]
    fn lighter_nonce_gap_triggers_resubscribe_and_arcus_degraded_preserves_book() {
        let cat = Arc::new(MarketCatalog::new());
        let rt = RealtimeEngine::new(cat);

        // Lighter snapshot + nonce gap delta -> FrameAction::Resubscribe
        let lkey: StreamKey = ("lighter".into(), "BTC".into());
        let mut lbook = BookState::default();
        let snap = serde_json::json!({
            "type": "subscribed/order_book",
            "channel": "order_book:1",
            "order_book": {
                "nonce": 10,
                "bids": [{"price": "90000", "size": "1.0"}],
                "asks": [{"price": "90001", "size": "1.0"}]
            }
        });
        assert!(matches!(
            rt.handle_frame_value(&lkey, StreamKind::Lighter, &mut lbook, &snap),
            FrameAction::Publish(_)
        ));
        let gap_delta = serde_json::json!({
            "type": "update/order_book",
            "channel": "order_book:1",
            "order_book": {
                "begin_nonce": 12,
                "nonce": 13,
                "bids": [{"price": "90000", "size": "2.0"}],
                "asks": []
            }
        });
        assert!(matches!(
            rt.handle_frame_value(&lkey, StreamKind::Lighter, &mut lbook, &gap_delta),
            FrameAction::Resubscribe
        ));

        // Arcus valid frame followed by degraded/empty frame must NOT wipe valid book.
        let akey: StreamKey = ("arcus".into(), "BTC-USD".into());
        let mut abook = BookState::default();
        let valid_arcus = serde_json::json!({
            "channel": "l2Orderbook",
            "id": "BTC-USD",
            "contents": {
                "bids": [["90000", "1.5"]],
                "asks": [["90005", "2.0"]]
            }
        });
        assert!(matches!(
            rt.handle_frame_value(&akey, StreamKind::Arcus, &mut abook, &valid_arcus),
            FrameAction::Publish(_)
        ));
        let degraded = serde_json::json!({"channel": "l2Orderbook", "id": "BTC-USD", "contents": {}});
        assert!(matches!(
            rt.handle_frame_value(&akey, StreamKind::Arcus, &mut abook, &degraded),
            FrameAction::None
        ));
        let snapshot_after = abook.to_book("arcus", "BTC-USD", 5, now_ms());
        assert_eq!(snapshot_after.bids.first().map(|l| l.0), Some(90_000.0));
        assert_eq!(snapshot_after.asks.first().map(|l| l.0), Some(90_005.0));
    }

    #[tokio::test]
    async fn wait_for_first_frame_wakes_on_publish_and_times_out_when_missing() {
        let cat = Arc::new(MarketCatalog::new());
        let rt = RealtimeEngine::new(cat);

        let missing: StreamKey = ("hyperliquid".into(), "MISSING".into());
        assert!(
            !rt.wait_for_first_frame(&missing, Duration::from_millis(30))
                .await
        );

        let key: StreamKey = ("hyperliquid".into(), "SOL".into());
        let rt_bg = Arc::clone(&rt);
        let key_bg = key.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            rt_bg.inject_book(
                &key_bg,
                OrderBook {
                    adapter_id: "hyperliquid".into(),
                    symbol: "SOL".into(),
                    bids: vec![PriceLevel(200.0, 5.0)],
                    asks: vec![PriceLevel(200.1, 5.0)],
                    ts: now_ms(),
                },
            );
        });
        assert!(
            rt.wait_for_first_frame(&key, Duration::from_millis(500))
                .await
        );
    }

    #[test]
    fn is_ui_wanted_distinguishes_page_owners_from_strategy_and_order_pins() {
        let catalog = Arc::new(MarketCatalog::new());
        let rt = RealtimeEngine::new(catalog);

        // Strategy-only pin -> NOT UI wanted.
        rt.ensure_wanted_for("strategy:auto-1", vec![("hyperliquid".into(), "ETH".into())]);
        assert!(!rt.is_ui_wanted("hyperliquid", "ETH"));

        // Order-only pin -> NOT UI wanted.
        rt.ensure_wanted_for("order:cloid-1", vec![("lighter".into(), "SOL".into())]);
        assert!(!rt.is_ui_wanted("lighter", "SOL"));

        // Page owner pin -> UI wanted even alongside strategy pin.
        rt.replace_wanted_for("page:data", vec![("hyperliquid".into(), "ETH".into())]);
        assert!(rt.is_ui_wanted("hyperliquid", "ETH"));

        // Releasing page:data returns false while strategy pin still keeps WS alive.
        rt.replace_wanted_for("page:data", vec![]);
        assert!(!rt.is_ui_wanted("hyperliquid", "ETH"));
        assert!(rt.is_wanted(&("hyperliquid".into(), "ETH".into())));

        // Default UI set_wanted -> UI wanted.
        rt.set_wanted(vec![("arcus".into(), "BTC".into())]);
        assert!(rt.is_ui_wanted("arcus", "BTC"));
        rt.set_wanted(vec![]);
        assert!(!rt.is_ui_wanted("arcus", "BTC"));
    }
}