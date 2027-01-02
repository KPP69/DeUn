pub mod bbo_table;
pub mod dirty_bitmap;

use arc_swap::{ArcSwap, ArcSwapOption};
use bbo_table::BboTable;
use dirty_bitmap::DirtyBitmap;
use crate::core::types::{AccountLive, OrderBook, OrderInfo, PriceLevel};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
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
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
#[serde(rename_all = "camelCase")]
pub struct LogEntry {
    pub level: String,
    pub source: String,
    pub message: String,
    #[cfg_attr(test, ts(type = "number"))]
    pub ts: i64,
}

/// Pre-registered per-`(adapter_id, symbol)` orderbook slot enabling
/// zero-global-lock hot-path publishing and O(1) reads.
pub struct BookSlot {
    pub slot_id: Option<u32>,
    pub adapter_id: Arc<str>,
    pub symbol: Arc<str>,
    book: ArcSwapOption<OrderBook>,
    write_gate: Mutex<()>,
    pub last_update_ms: AtomicI64,
    pub wanted: AtomicBool,
    pub notify: Arc<Notify>,
}

impl BookSlot {
    pub fn new(adapter_id: &str, symbol: &str) -> Self {
        Self::with_slot_id(adapter_id, symbol, None)
    }

    pub fn with_slot_id(adapter_id: &str, symbol: &str, slot_id: Option<u32>) -> Self {
        Self {
            slot_id,
            adapter_id: Arc::from(adapter_id),
            symbol: Arc::from(symbol),
            book: ArcSwapOption::empty(),
            write_gate: Mutex::new(()),
            last_update_ms: AtomicI64::new(0),
            wanted: AtomicBool::new(false),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Wait-free read of the latest cached orderbook snapshot in this slot.
    pub fn get(&self) -> Option<Arc<OrderBook>> {
        self.book.load_full()
    }

    /// Store a new orderbook snapshot, update `last_update_ms`, and wake waiters.
    pub fn store(&self, book: Arc<OrderBook>) {
        let ts = book.ts;
        let _w = crate::core::util::lock_recover(&self.write_gate);
        self.book.store(Some(book));
        self.last_update_ms.store(ts, Ordering::Release);
        drop(_w);
        self.notify.notify_waiters();
    }

    /// Atomically store an orderbook snapshot only while `self.wanted` is true.
    /// Serializes writers via `write_gate` before re-checking `wanted` so a concurrent
    /// `clear()` after `wanted.store(false)` cannot be resurrected, while readers
    /// remain completely wait-free via `ArcSwapOption`.
    pub fn store_if_wanted(&self, book: Arc<OrderBook>, has_both_sides: bool) -> Option<bool> {
        let _w = crate::core::util::lock_recover(&self.write_gate);
        if !self.wanted.load(Ordering::Acquire) {
            return None;
        }
        let was_unprimed = self.last_update_ms.load(Ordering::Acquire) == 0;
        let ts = if has_both_sides { book.ts } else { 0 };
        self.book.store(Some(book));
        self.last_update_ms.store(ts, Ordering::Release);
        drop(_w);
        self.notify.notify_waiters();
        Some(was_unprimed)
    }

    /// Clear the cached orderbook snapshot and reset `last_update_ms` to 0.
    pub fn clear(&self) {
        let _w = crate::core::util::lock_recover(&self.write_gate);
        self.book.store(None);
        self.last_update_ms.store(0, Ordering::Release);
    }
}

type BookSlotMap = HashMap<(String, String), Arc<BookSlot>>;
type ExchangeDirtyMap = HashMap<String, Arc<ArcSwap<DirtyBitmap>>>;

/// L1d BboTable + SeqCst DirtyBitmap EventBus (v4.1 PR-4):
/// - Control events (`OrderUpdate`, `AccountLive`, `Log`, `CatalogUpdated`) flow
///   on `control_tx`.
/// - OrderBook hot path writes into 64B zero-unsafe `BboTable` slots + cold `DepthTable`,
///   sets `ui_dirty_bitmap` + `ui_wake_armed`, and wakes per-slot `BookSlot::notify` and
///   per-exchange `ArcSwap<DirtyBitmap>` without global `book_notifiers`/`exchange_notifiers`/`book_tx`.
#[derive(Clone)]
pub struct EventBus {
    control_tx: broadcast::Sender<AppEvent>,
    pub bbo: Arc<BboTable>,
    ui_paused: Arc<AtomicBool>,
    dirty: Arc<ArcSwap<DirtyBitmap>>,
    exchange_dirty: Arc<RwLock<ExchangeDirtyMap>>,
    slots: Arc<RwLock<BookSlotMap>>,
    recent_logs: Arc<Mutex<VecDeque<LogEntry>>>,
    /// Cached human-readable account labels (`account_id` -> `名称 · 交易所`) for console logs.
    account_labels: Arc<RwLock<HashMap<String, String>>>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let cap = capacity.max(16);
        let (control_tx, _) = broadcast::channel(cap);
        Self {
            control_tx,
            bbo: Arc::new(BboTable::new()),
            ui_paused: Arc::new(AtomicBool::new(false)),
            dirty: Arc::new(ArcSwap::from_pointee(DirtyBitmap::new())),
            exchange_dirty: Default::default(),
            slots: Default::default(),
            recent_logs: Default::default(),
            account_labels: Default::default(),
        }
    }

    fn exchange_dirty_bitmap(&self, adapter_id: &str) -> Arc<ArcSwap<DirtyBitmap>> {
        {
            let r = crate::core::util::read_recover(&self.exchange_dirty);
            if let Some(bm) = r.get(adapter_id) {
                return Arc::clone(bm);
            }
        }
        let mut w = crate::core::util::write_recover(&self.exchange_dirty);
        Arc::clone(
            w.entry(adapter_id.to_string())
                .or_insert_with(|| Arc::new(ArcSwap::from_pointee(DirtyBitmap::new()))),
        )
    }

    /// Look up or register the `Arc<BookSlot>` for `(adapter_id, symbol)`.
    pub fn get_or_register_slot(&self, adapter_id: &str, symbol: &str) -> Arc<BookSlot> {
        {
            let r = crate::core::util::read_recover(&self.slots);
            if let Some(slot) = r.get(&(adapter_id.to_string(), symbol.to_string())) {
                return Arc::clone(slot);
            }
        }
        let slot_id = self.bbo.get_or_register(adapter_id, symbol);
        let mut w = crate::core::util::write_recover(&self.slots);
        let key = (adapter_id.to_string(), symbol.to_string());
        Arc::clone(
            w.entry(key)
                .or_insert_with(|| Arc::new(BookSlot::with_slot_id(adapter_id, symbol, slot_id))),
        )
    }

    /// Hot-path orderbook publish directly into a pre-registered `BookSlot` + `BboTable`
    /// without acquiring the global `slots` map lock.
    pub fn publish_slot(&self, slot: &BookSlot, arc_book: Arc<OrderBook>) {
        let has_both = !arc_book.bids.is_empty() && !arc_book.asks.is_empty();
        if let Some(slot_id) = slot.slot_id {
            self.bbo.write_book(
                slot_id,
                slot.adapter_id.as_ref(),
                &arc_book,
                has_both,
                slot.wanted.load(Ordering::Acquire),
            );
        }
        slot.store(arc_book);
        self.mark_slot_dirty(slot);
    }

    /// Atomic wanted-checked hot-path orderbook publish into a `BookSlot` + `BboTable`.
    /// Returns `Some(was_unprimed)` if stored, or `None` if the slot is no longer wanted.
    pub fn publish_slot_if_wanted(
        &self,
        slot: &BookSlot,
        arc_book: Arc<OrderBook>,
        has_both_sides: bool,
    ) -> Option<bool> {
        let was_unprimed = slot.store_if_wanted(Arc::clone(&arc_book), has_both_sides)?;
        if let Some(slot_id) = slot.slot_id {
            self.bbo.write_book(
                slot_id,
                slot.adapter_id.as_ref(),
                &arc_book,
                has_both_sides,
                true,
            );
        }
        self.mark_slot_dirty(slot);
        Some(was_unprimed)
    }

    fn mark_slot_dirty(&self, slot: &BookSlot) {
        let sid = slot.slot_id.unwrap_or(0);
        self.dirty.load().mark_dirty(sid);
        let ex_bm = {
            let r = crate::core::util::read_recover(&self.exchange_dirty);
            r.get(slot.adapter_id.as_ref()).cloned()
        };
        if let Some(bm) = ex_bm {
            bm.load().mark_dirty(sid);
        }
    }

    pub fn publish(&self, e: AppEvent) {
        if let AppEvent::Book(b) = e {
            let slot = self.get_or_register_slot(&b.adapter_id, &b.symbol);
            self.publish_slot(&slot, Arc::new(b));
            return;
        }
        let _ = self.control_tx.send(e);
    }

    /// Subscribe to control events (`AccountLive`, `OrderUpdate`, `Log`, `CatalogUpdated`).
    pub fn subscribe(&self) -> broadcast::Receiver<AppEvent> {
        self.control_tx.subscribe()
    }

    /// Wakeup handle signaled whenever any `BboTable` slot becomes dirty for UI drain.
    pub fn ui_wake_notify(&self) -> Arc<Notify> {
        self.bbo.ui_wake_notify()
    }

    pub fn is_ui_paused(&self) -> bool {
        self.ui_paused.load(Ordering::Acquire)
    }

    /// Update UI minimized/hidden pause state. On transition from paused -> visible,
    /// marks all registered BBO slots dirty so the UI performs a full binary resync.
    pub fn set_ui_paused(&self, paused: bool) -> bool {
        let prev = self.ui_paused.swap(paused, Ordering::AcqRel);
        if prev && !paused {
            self.bbo.mark_all_ui_dirty();
            return true;
        }
        false
    }

    /// Drain dirty BBO slots as 1-level `OrderBook` summaries (zero `book_tx` broadcast).
    pub fn drain_ui_dirty_books(&self) -> Vec<OrderBook> {
        let snaps = self.bbo.drain_ui_dirty_snapshots();
        let mut out = Vec::with_capacity(snaps.len());
        for snap in snaps {
            let Some(meta) = self.bbo.slot_meta(snap.slot_id) else {
                continue;
            };
            let bids = if snap.bid_px > 0.0 && snap.bid_qty > 0.0 {
                vec![PriceLevel(snap.bid_px, snap.bid_qty)]
            } else {
                Vec::new()
            };
            let asks = if snap.ask_px > 0.0 && snap.ask_qty > 0.0 {
                vec![PriceLevel(snap.ask_px, snap.ask_qty)]
            } else {
                Vec::new()
            };
            out.push(OrderBook {
                adapter_id: meta.adapter_id.to_string(),
                symbol: meta.symbol.to_string(),
                bids,
                asks,
                ts: snap.ts_ms,
            });
        }
        out
    }

    /// Per-`(adapter_id, symbol)` wakeup notifier directly from `BookSlot::notify` (`<1ms`).
    pub fn book_notify(&self, adapter_id: &str, symbol: &str) -> Arc<Notify> {
        let slot = self.get_or_register_slot(adapter_id, symbol);
        Arc::clone(&slot.notify)
    }

    /// Per-exchange wakeup notifier backed by `ArcSwap<DirtyBitmap>` (`<1ms`).
    pub fn exchange_book_notify(&self, adapter_id: &str) -> Arc<Notify> {
        self.exchange_dirty_bitmap(adapter_id).load().notify_handle()
    }

    /// Zero-allocation O(1) lookup of the latest cached book for `(adapter_id, symbol)`.
    pub fn get_book(&self, adapter_id: &str, symbol: &str) -> Option<Arc<OrderBook>> {
        let s = crate::core::util::read_recover(&self.slots);
        s.get(&(adapter_id.to_string(), symbol.to_string()))?.get()
    }

    /// Return the latest `last_update_ms` recorded on a registered `BookSlot`
    /// if non-zero.
    pub fn slot_last_update_ms(&self, adapter_id: &str, symbol: &str) -> Option<i64> {
        let s = crate::core::util::read_recover(&self.slots);
        let ts = s
            .get(&(adapter_id.to_string(), symbol.to_string()))?
            .last_update_ms
            .load(Ordering::Acquire);
        (ts > 0).then_some(ts)
    }

    /// C9: Remove one cached orderbook (used on unsubscribe or nonce-gap
    /// resubscribe so stale/corrupted books are never served to execution).
    pub fn remove_book(&self, adapter_id: &str, symbol: &str) {
        let mut s = crate::core::util::write_recover(&self.slots);
        let key = (adapter_id.to_string(), symbol.to_string());
        if let Some(slot) = s.get(&key) {
            slot.clear();
            if let Some(sid) = slot.slot_id {
                self.bbo.clear_slot(sid, adapter_id, slot.wanted.load(Ordering::Acquire));
            }
            if Arc::strong_count(slot) == 1 && Arc::strong_count(&slot.notify) == 1 {
                s.remove(&key);
            }
        }
    }

    /// C9: Clear every cached orderbook for an exchange (used on public WS
    /// disconnect so strategies and `place_order` cannot trade on a dead book).
    pub fn clear_exchange_books(&self, adapter_id: &str) {
        let mut s = crate::core::util::write_recover(&self.slots);
        s.retain(|(ex, _), slot| {
            if ex == adapter_id {
                slot.clear();
                if let Some(sid) = slot.slot_id {
                    self.bbo.clear_slot(sid, adapter_id, slot.wanted.load(Ordering::Acquire));
                }
                Arc::strong_count(slot) > 1 || Arc::strong_count(&slot.notify) > 1
            } else {
                true
            }
        });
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
        match line.level.as_str() {
            "error" => tracing::error!(target: "deun_lib::bus", "[{}] {}", line.source, line.message),
            "warn" => tracing::warn!(target: "deun_lib::bus", "[{}] {}", line.source, line.message),
            "info" => tracing::info!(target: "deun_lib::bus", "[{}] {}", line.source, line.message),
            _ => {}
        }
        self.publish(AppEvent::Log(line));
    }

    /// Latest book per market, for the runtime snapshot after a refresh.
    pub fn snapshot_books(&self) -> Vec<OrderBook> {
        crate::core::util::read_recover(&self.slots)
            .values()
            .filter_map(|slot| slot.get().map(|b| (*b).clone()))
            .collect()
    }

    /// Latest book per market as cloned `Arc<OrderBook>` handles without deep-copying levels.
    pub fn snapshot_books_arc(&self) -> Vec<Arc<OrderBook>> {
        crate::core::util::read_recover(&self.slots)
            .values()
            .filter_map(|slot| slot.get())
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
    use crate::core::types::PriceLevel;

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

    #[test]
    fn book_slot_store_get_clear_and_publish_slot() {
        let bus = EventBus::new(64);
        let slot1 = bus.get_or_register_slot("test_ex", "BTC");
        let slot2 = bus.get_or_register_slot("test_ex", "BTC");
        assert!(Arc::ptr_eq(&slot1, &slot2));
        assert!(slot1.get().is_none());
        assert_eq!(slot1.last_update_ms.load(Ordering::Acquire), 0);
        assert!(!slot1.wanted.load(Ordering::Acquire));

        let book = Arc::new(OrderBook {
            adapter_id: "test_ex".to_string(),
            symbol: "BTC".to_string(),
            bids: vec![PriceLevel(100.0, 1.0)],
            asks: vec![PriceLevel(101.0, 2.0)],
            ts: 12345,
        });
        slot1.wanted.store(true, Ordering::Release);
        bus.publish_slot(&slot1, Arc::clone(&book));
        assert!(slot1.wanted.load(Ordering::Acquire));
        assert_eq!(slot1.last_update_ms.load(Ordering::Acquire), 12345);
        assert_eq!(bus.get_book("test_ex", "BTC").map(|b| b.ts), Some(12345));
        assert_eq!(bus.snapshot_books_arc().len(), 1);

        slot1.clear();
        assert!(slot1.get().is_none());
        assert_eq!(slot1.last_update_ms.load(Ordering::Acquire), 0);
        assert!(bus.get_book("test_ex", "BTC").is_none());
        assert!(bus.snapshot_books_arc().is_empty());

        bus.publish(AppEvent::Book((*book).clone()));
        assert_eq!(slot2.last_update_ms.load(Ordering::Acquire), 12345);
        assert_eq!(bus.get_book("test_ex", "BTC").map(|b| b.ts), Some(12345));
    }
}
