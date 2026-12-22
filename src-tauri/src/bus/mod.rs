use crate::core::types::{AccountLive, OrderBook, OrderInfo};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::{broadcast, Notify};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum AppEvent {
    Book(OrderBook),
    AccountLive(AccountLive),
    OrderUpdate(OrderInfo),
    Log(LogEntry),
    /// The market catalog stored new rows (background refresh or
    /// staleness fallback): the Data page re-searches once.
    CatalogUpdated,
}

/// One runtime log line (console drawer). Kept in the bus so a refresh
/// can restore the recent console via the runtime snapshot.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LogEntry {
    pub level: String,
    pub source: String,
    pub message: String,
    pub ts: i64,
}

type BookMap = HashMap<String, HashMap<String, Arc<OrderBook>>>;
type NotifyMap = HashMap<String, HashMap<String, Arc<Notify>>>;

/// Dual-channel EventBus (v4.0):
/// - Control events (`OrderUpdate`, `AccountLive`, `Log`, `CatalogUpdated`) flow
///   on `control_tx` so high-frequency orderbook traffic can never lag or drop
///   critical order/account updates.
/// - OrderBook snapshots are stored in a two-level `HashMap` for zero-allocation
///   `get_book(exchange, symbol)` reads, broadcast on `book_tx` for UI forwarding,
///   and wake per-key `Notify` handles in `<1ms` for event-driven strategy actors.
#[derive(Clone)]
pub struct EventBus {
    control_tx: broadcast::Sender<AppEvent>,
    book_tx: broadcast::Sender<Arc<OrderBook>>,
    latest_books: Arc<RwLock<BookMap>>,
    book_notifiers: Arc<RwLock<NotifyMap>>,
    exchange_notifiers: Arc<RwLock<HashMap<String, Arc<Notify>>>>,
    recent_logs: Arc<Mutex<VecDeque<LogEntry>>>,
    /// Cached human-readable account labels (`account_id` -> `名称 · 交易所`) for console logs.
    account_labels: Arc<RwLock<HashMap<String, String>>>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(16);
        let (control_tx, _) = broadcast::channel(cap);
        let (book_tx, _) = broadcast::channel(cap);
        Self {
            control_tx,
            book_tx,
            latest_books: Default::default(),
            book_notifiers: Default::default(),
            exchange_notifiers: Default::default(),
            recent_logs: Default::default(),
            account_labels: Default::default(),
        }
    }

    pub fn publish(&self, e: AppEvent) {
        if let AppEvent::Book(b) = e {
            // P8: wrap once in Arc and avoid String allocations on cache hits.
            let arc_book = Arc::new(b);
            {
                let mut m = crate::core::util::write_recover(&self.latest_books);
                if let Some(by_sym) = m.get_mut(&arc_book.adapter_id) {
                    if let Some(slot) = by_sym.get_mut(&arc_book.symbol) {
                        *slot = Arc::clone(&arc_book);
                    } else {
                        by_sym.insert(arc_book.symbol.clone(), Arc::clone(&arc_book));
                    }
                } else {
                    let mut by_sym = HashMap::new();
                    by_sym.insert(arc_book.symbol.clone(), Arc::clone(&arc_book));
                    m.insert(arc_book.adapter_id.clone(), by_sym);
                }
            }
            {
                let n = crate::core::util::read_recover(&self.book_notifiers);
                if let Some(notify) = n
                    .get(&arc_book.adapter_id)
                    .and_then(|s| s.get(&arc_book.symbol))
                {
                    notify.notify_waiters();
                }
            }
            {
                let en = crate::core::util::read_recover(&self.exchange_notifiers);
                if let Some(notify) = en.get(&arc_book.adapter_id) {
                    notify.notify_waiters();
                }
            }
            let _ = self.book_tx.send(arc_book);
            return;
        }
        let _ = self.control_tx.send(e);
    }

    /// Subscribe to control events (`AccountLive`, `OrderUpdate`, `Log`, `CatalogUpdated`).
    pub fn subscribe(&self) -> broadcast::Receiver<AppEvent> {
        self.control_tx.subscribe()
    }

    /// Subscribe to orderbook frames (separate channel so book floods never lag control events).
    pub fn subscribe_books(&self) -> broadcast::Receiver<Arc<OrderBook>> {
        self.book_tx.subscribe()
    }

    /// Per-`(adapter_id, symbol)` wakeup notifier for event-driven strategy actors (`<1ms`).
    pub fn book_notify(&self, adapter_id: &str, symbol: &str) -> Arc<Notify> {
        {
            let r = crate::core::util::read_recover(&self.book_notifiers);
            if let Some(n) = r.get(adapter_id).and_then(|s| s.get(symbol)) {
                return Arc::clone(n);
            }
        }
        let mut w = crate::core::util::write_recover(&self.book_notifiers);
        Arc::clone(
            w.entry(adapter_id.to_string())
                .or_default()
                .entry(symbol.to_string())
                .or_insert_with(|| Arc::new(Notify::new())),
        )
    }

    /// Per-exchange wakeup notifier for Auto-mode flat strategy actors (`<1ms`).
    pub fn exchange_book_notify(&self, adapter_id: &str) -> Arc<Notify> {
        {
            let r = crate::core::util::read_recover(&self.exchange_notifiers);
            if let Some(n) = r.get(adapter_id) {
                return Arc::clone(n);
            }
        }
        let mut w = crate::core::util::write_recover(&self.exchange_notifiers);
        Arc::clone(
            w.entry(adapter_id.to_string())
                .or_insert_with(|| Arc::new(Notify::new())),
        )
    }

    /// Zero-allocation O(1) lookup of the latest cached book for `(adapter_id, symbol)`.
    pub fn get_book(&self, adapter_id: &str, symbol: &str) -> Option<Arc<OrderBook>> {
        let m = crate::core::util::read_recover(&self.latest_books);
        m.get(adapter_id)?.get(symbol).cloned()
    }

    /// C9: Remove one cached orderbook (used on unsubscribe or nonce-gap
    /// resubscribe so stale/corrupted books are never served to execution).
    pub fn remove_book(&self, adapter_id: &str, symbol: &str) {
        {
            let mut m = crate::core::util::write_recover(&self.latest_books);
            if let Some(by_sym) = m.get_mut(adapter_id) {
                by_sym.remove(symbol);
            }
        }
        {
            let mut n_map = crate::core::util::write_recover(&self.book_notifiers);
            if let Some(by_sym) = n_map.get_mut(adapter_id) {
                if by_sym
                    .get(symbol)
                    .is_some_and(|n| Arc::strong_count(n) == 1)
                {
                    by_sym.remove(symbol);
                }
                if by_sym.is_empty() {
                    n_map.remove(adapter_id);
                }
            }
        }
    }

    /// C9: Clear every cached orderbook for an exchange (used on public WS
    /// disconnect so strategies and `place_order` cannot trade on a dead book).
    pub fn clear_exchange_books(&self, adapter_id: &str) {
        {
            let mut m = crate::core::util::write_recover(&self.latest_books);
            m.remove(adapter_id);
        }
        {
            let mut n_map = crate::core::util::write_recover(&self.book_notifiers);
            if let Some(by_sym) = n_map.get_mut(adapter_id) {
                by_sym.retain(|_, n| Arc::strong_count(n) > 1);
                if by_sym.is_empty() {
                    n_map.remove(adapter_id);
                }
            }
        }
    }

    /// Register a human-readable console label (`名称 · 交易所`) for `account_id`.
    pub fn register_account_label(&self, account_id: &str, label: String) {
        crate::core::util::write_recover(&self.account_labels)
            .insert(account_id.to_string(), label);
    }

    pub fn remove_account_label(&self, account_id: &str) {
        crate::core::util::write_recover(&self.account_labels).remove(account_id);
    }

    /// Resolve a console-friendly account tag (registered `名称 · 交易所`, or `#前8位`).
    pub fn account_tag(&self, account_id: &str) -> String {
        if let Some(label) = crate::core::util::read_recover(&self.account_labels).get(account_id) {
            return label.clone();
        }
        crate::core::util::short_id(account_id)
    }

    /// Resolve a console-friendly account tag with an exchange fallback when not registered.
    pub fn account_tag_with_exchange(&self, account_id: &str, exchange_id: &str) -> String {
        if let Some(label) = crate::core::util::read_recover(&self.account_labels).get(account_id) {
            return label.clone();
        }
        format!(
            "{} · {}",
            crate::core::util::short_id(account_id),
            crate::core::util::exchange_label(exchange_id)
        )
    }

    /// One runtime log line for the in-app console drawer (level:
    /// "debug" | "info" | "warn" | "error"). Retained (newest 500) so a refresh
    /// restores the console, and published so the drawer sees it live.
    /// When the buffer is full, oldest "debug" entries are evicted first so
    /// low-level telemetry never crowds out business/error logs.
    pub fn log(&self, level: &str, source: &str, message: String) {
        const MAX_RECENT_LOGS: usize = 500;
        let message = crate::core::util::sanitize_console_message(&crate::net::redact_url_query(&message));
        let line = LogEntry {
            level: level.to_string(),
            source: source.to_string(),
            message,
            ts: chrono::Utc::now().timestamp_millis(),
        };
        {
            let mut logs = crate::core::util::lock_recover(&self.recent_logs);
            logs.push_back(line.clone());
            while logs.len() > MAX_RECENT_LOGS {
                if let Some(pos) = logs.iter().position(|e| e.level == "debug") {
                    logs.remove(pos);
                } else {
                    logs.pop_front();
                }
            }
        }
        self.publish(AppEvent::Log(line));
    }

    /// Latest book per market, for the runtime snapshot after a refresh.
    pub fn snapshot_books(&self) -> Vec<OrderBook> {
        crate::core::util::read_recover(&self.latest_books)
            .values()
            .flat_map(|by_sym| by_sym.values().map(|b| (**b).clone()))
            .collect()
    }

    /// Latest book per market as cloned `Arc<OrderBook>` handles without deep-copying levels.
    pub fn snapshot_books_arc(&self) -> Vec<Arc<OrderBook>> {
        crate::core::util::read_recover(&self.latest_books)
            .values()
            .flat_map(|by_sym| by_sym.values().cloned())
            .collect()
    }

    /// Recent log lines, newest first, for the runtime snapshot.
    pub fn snapshot_logs(&self) -> Vec<LogEntry> {
        crate::core::util::lock_recover(&self.recent_logs)
            .iter()
            .rev()
            .cloned()
            .collect()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new(4096)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recent_logs_evicts_debug_before_business_logs() {
        let bus = EventBus::new(64);
        for i in 0..10 {
            bus.log("info", "策略", format!("biz-{i}"));
        }
        for i in 0..600 {
            bus.log("debug", "行情", format!("dbg-{i}"));
        }
        let snap = bus.snapshot_logs();
        assert_eq!(snap.len(), 500);
        let biz: Vec<_> = snap.iter().filter(|l| l.level == "info").collect();
        assert_eq!(biz.len(), 10, "all 10 business logs must survive debug flood");
        assert!(snap.iter().any(|l| l.message == "dbg-599"));
        assert!(!snap.iter().any(|l| l.message == "dbg-0"));
    }

    #[test]
    fn recent_logs_evicts_oldest_business_when_no_debug_remains() {
        let bus = EventBus::new(64);
        for i in 0..550 {
            bus.log("error", "账户", format!("err-{i}"));
        }
        let snap = bus.snapshot_logs();
        assert_eq!(snap.len(), 500);
        assert!(snap.iter().any(|l| l.message == "err-549"));
        assert!(!snap.iter().any(|l| l.message == "err-0"));
    }
}
