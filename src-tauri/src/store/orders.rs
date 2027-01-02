//! Order records + fills: in-memory cache with optional SQLite persistence
//! for terminal orders (`order_history`) and live `AppEvent::OrderUpdate`
//! push over the `EventBus`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use crate::bus::{AppEvent, EventBus};
use crate::core::types::{Order, OrderInfo, OrderStatus, TradeInfo};
use crate::data_engine::DataEngine;

/// Maximum number of terminal orders retained in RAM before evicting oldest.
const MAX_TERMINAL_ORDERS: usize = 500;

/// Maximum number of per-order fill watermarks retained in RAM so WS-only
/// operation without local terminal orders stays bounded.
const MAX_FILL_WATERMARKS: usize = 2048;

/// Maximum fill buckets / total trade fill rows retained in RAM so external or
/// WS-only fills without local terminal orders never grow without bound.
const MAX_FILL_BUCKETS: usize = 2048;
const MAX_FILL_ROWS: usize = 4096;

/// Dust epsilon for cumulative fill watermark comparisons (prevents IEEE 754
/// `0.1 + 0.2 - 0.3` phantom deltas).
const FILL_WATERMARK_EPS: f64 = 1e-12;

/// Unified per-`(account_id, order_key)` fill deduplication ledger covering
/// both cumulative REST/HTTP fill totals (`note_applied_cum_fill`) and
/// individual WS trade executions (`note_applied_trade_fill`).
#[derive(Debug, Clone, Default)]
struct OrderFillWatermark {
    applied_cum_qty: f64,
    ws_fill_sum: f64,
    /// Per-trade applied quantity keyed by trade_id so partial-overlap alias
    /// merges compute the exact union sum without losing disjoint volume.
    seen_trade_ids: HashMap<String, f64>,
    last_seq: u64,
}

/// RAII guard marking a `client_order_id` as having an in-flight `place_order`
/// network call so background reconciliation does not strike `UNKNOWN_OID`
/// before the exchange responds.
pub struct InFlightGuard<'a> {
    store: &'a OrderStore,
    cloid: String,
}

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        crate::core::util::lock_recover(&self.store.ephemeral)
            .in_flight_writes
            .remove(&self.cloid);
    }
}

/// Zero-dependency slot for `(account_id, order_id) -> client_order_id(s)` index:
/// avoids `Vec` heap allocation in the 99.99% single-cloid case while supporting
/// O(1) removal without O(N) full-store scans when multiple cloids alias one oid.
#[derive(Debug, Clone)]
enum CloidSlot {
    One(String),
    Many(Vec<String>),
}

impl CloidSlot {
    #[inline]
    fn insert(&mut self, cloid: String) {
        match self {
            Self::One(existing) => {
                if existing != &cloid {
                    let prev = std::mem::take(existing);
                    *self = Self::Many(vec![prev, cloid]);
                }
            }
            Self::Many(list) => {
                if let Some(pos) = list.iter().position(|c| c == &cloid) {
                    if pos + 1 != list.len() {
                        list.remove(pos);
                        list.push(cloid);
                    }
                } else {
                    list.push(cloid);
                }
            }
        }
    }

    #[inline]
    fn remove(&mut self, cloid: &str) -> bool {
        match self {
            Self::One(existing) => existing == cloid,
            Self::Many(list) => {
                list.retain(|c| c != cloid);
                match list.len() {
                    0 => true,
                    1 => {
                        if let Some(only) = list.pop() {
                            *self = Self::One(only);
                        }
                        false
                    }
                    _ => false,
                }
            }
        }
    }

    #[inline]
    fn latest(&self) -> Option<&str> {
        match self {
            Self::One(c) => Some(c.as_str()),
            Self::Many(list) => list.last().map(String::as_str),
        }
    }

    #[inline]
    fn for_each<F: FnMut(&str)>(&self, mut f: F) {
        match self {
            Self::One(c) => f(c.as_str()),
            Self::Many(list) => {
                for c in list {
                    f(c.as_str());
                }
            }
        }
    }
}

/// Cohesive primary order map + O(1) secondary indexes + active set + terminal FIFO queue.
/// All five structures mutate atomically under one `RwLock` (lock order #1).
#[derive(Default)]
struct OrderCore {
    orders: HashMap<String, OrderInfo>,
    oid_to_cloid: HashMap<(String, String), CloidSlot>,
    oid_owners: HashMap<(String, String), Vec<String>>,
    active_unresolved: HashSet<String>,
    terminal_queue: VecDeque<String>,
}

#[inline]
fn oid_namespace(exchange_id: &str) -> &str {
    crate::venues::oid_namespace(exchange_id)
}

impl OrderCore {
    #[inline]
    fn sync_active(&mut self, cloid: &str, is_terminal: bool) {
        if is_terminal {
            self.active_unresolved.remove(cloid);
        } else {
            self.active_unresolved.insert(cloid.to_string());
        }
    }

    #[inline]
    fn index_oid(&mut self, exchange_id: &str, account_id: &str, order_id: &str, cloid: &str) {
        if order_id.is_empty() {
            return;
        }
        let key = (account_id.to_string(), order_id.to_string());
        match self.oid_to_cloid.get_mut(&key) {
            Some(slot) => slot.insert(cloid.to_string()),
            None => {
                self.oid_to_cloid.insert(key, CloidSlot::One(cloid.to_string()));
            }
        }
        let ns = oid_namespace(exchange_id).to_string();
        let owners = self.oid_owners.entry((ns, order_id.to_string())).or_default();
        if !owners.iter().any(|a| a == account_id) {
            owners.push(account_id.to_string());
        }
    }

    #[inline]
    fn unindex_oid_for_cloid(
        &mut self,
        exchange_id: &str,
        account_id: &str,
        order_id: &str,
        cloid: &str,
    ) {
        if order_id.is_empty() {
            return;
        }
        let key = (account_id.to_string(), order_id.to_string());
        let slot_empty = match self.oid_to_cloid.get_mut(&key) {
            Some(slot) => slot.remove(cloid),
            None => true,
        };
        if slot_empty {
            self.oid_to_cloid.remove(&key);
            let owner_key = (oid_namespace(exchange_id).to_string(), order_id.to_string());
            if let Some(owners) = self.oid_owners.get_mut(&owner_key) {
                owners.retain(|a| a != account_id);
                if owners.is_empty() {
                    self.oid_owners.remove(&owner_key);
                }
            }
        }
    }
}

/// Cohesive trade fills + per-order cumulative fill deduplication watermarks (lock order #2).
#[derive(Default)]
struct FillLedger {
    fills: HashMap<String, Vec<TradeInfo>>,
    /// Unified per-`(account_id, order_key)` fill-dedup ledger. Preserved across
    /// `note_snapshot` so partial fills spanning a snapshot never double-count
    /// pre-snapshot volume; pruned boundedly (`MAX_FILL_WATERMARKS`) and on
    /// terminal order eviction.
    watermarks: HashMap<(String, String), OrderFillWatermark>,
}

/// Ephemeral runtime bookkeeping: retry counters, in-flight markers, snapshot timestamps,
/// and per-cloid wakeups (lock order #3).
#[derive(Default)]
struct EphemeralState {
    /// `unknownOid` strikes per cloid (F4): (count, last strike ms).
    unresolved_attempts: HashMap<String, (u32, i64)>,
    /// Per-cloid VWAP fill-backfill retry counter (scoped to this store, no global static).
    vwap_backfill_attempts: HashMap<String, u32>,
    /// Client order IDs currently inside an in-flight `adapter.place_order` call.
    in_flight_writes: HashSet<String>,
    /// D10 §4/§5: local receipt time of the latest snapshot, per account.
    last_snapshot_at: HashMap<String, Instant>,
    /// B1: per-cloid wakeups for maker-then-hedge / fill waiters.
    order_notifiers: HashMap<String, Arc<tokio::sync::Notify>>,
}

/// Order store: the execution engine owns it. Orders are keyed by client
/// order id (cloid); fills are kept per cloid. When constructed with
/// [`OrderStore::with_runtime`], terminal orders are persisted to SQLite
/// `order_history` (hydrated up to 500 on startup) and every order mutation
/// emits `AppEvent::OrderUpdate` on the bus.
///
/// Strict acyclic lock order across the 3 cohesive locks: `core` -> `fills` -> `ephemeral`.
pub struct OrderStore {
    core: RwLock<OrderCore>,
    fills: RwLock<FillLedger>,
    ephemeral: std::sync::Mutex<EphemeralState>,
    /// Monotonic touch counter for bounded LRU/FIFO pruning of `fill_watermarks`.
    fill_watermark_seq: std::sync::atomic::AtomicU64,
    /// Total trade fill row count across all buckets in `self.fills` (updated
    /// while holding `self.fills` write lock) for O(1) eviction checks.
    total_fill_rows: std::sync::atomic::AtomicUsize,
    /// B6: count of terminal orders in `self.core` so eviction only runs
    /// when `> MAX_TERMINAL_ORDERS`.
    terminal_count: std::sync::atomic::AtomicUsize,
    /// Lock-free emptiness hints to skip side-map locks on hot insert/eviction paths.
    has_fills: std::sync::atomic::AtomicBool,
    has_notifiers: std::sync::atomic::AtomicBool,
    has_watermarks: std::sync::atomic::AtomicBool,
    has_unresolved_attempts: std::sync::atomic::AtomicBool,
    db: Option<Arc<DataEngine>>,
    bus: Option<EventBus>,
}

impl Default for OrderStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Query key for duplicate unresolved/in-flight order detection.
pub struct DuplicateOrderQuery<'a> {
    pub account_id: &'a str,
    pub symbol: &'a str,
    pub side: &'a str,
    pub reduce_only: bool,
    pub order_type: &'a str,
    pub qty: f64,
    pub price: f64,
    pub tpsl: Option<&'a str>,
    pub trigger_px: Option<f64>,
}

impl OrderStore {
    pub fn new() -> Self {
        Self {
            core: RwLock::new(OrderCore::default()),
            fills: RwLock::new(FillLedger::default()),
            ephemeral: std::sync::Mutex::new(EphemeralState::default()),
            fill_watermark_seq: std::sync::atomic::AtomicU64::new(0),
            total_fill_rows: std::sync::atomic::AtomicUsize::new(0),
            terminal_count: std::sync::atomic::AtomicUsize::new(0),
            has_fills: std::sync::atomic::AtomicBool::new(false),
            has_notifiers: std::sync::atomic::AtomicBool::new(false),
            has_watermarks: std::sync::atomic::AtomicBool::new(false),
            has_unresolved_attempts: std::sync::atomic::AtomicBool::new(false),
            db: None,
            bus: None,
        }
    }

    /// Runtime constructor: hydrates up to 500 recent terminal orders from
    /// SQLite `order_history` and enables persistence + `OrderUpdate` push.
    pub fn with_runtime(db: Arc<DataEngine>, bus: EventBus) -> Self {
        let mut initial = HashMap::new();
        let mut oid_idx: HashMap<(String, String), CloidSlot> = HashMap::new();
        let mut oid_owners: HashMap<(String, String), Vec<String>> = HashMap::new();
        let mut active_unresolved: HashSet<String> = HashSet::new();
        let mut hydrated_terminal: Vec<(i64, String)> = Vec::new();
        for o in db.load_order_history(MAX_TERMINAL_ORDERS) {
            if o.status.is_terminal() {
                hydrated_terminal.push((o.updated_at, o.client_order_id.clone()));
            } else {
                active_unresolved.insert(o.client_order_id.clone());
            }
            if !o.order_id.is_empty() {
                let key = (o.account_id.clone(), o.order_id.clone());
                match oid_idx.get_mut(&key) {
                    Some(slot) => slot.insert(o.client_order_id.clone()),
                    None => {
                        oid_idx.insert(key, CloidSlot::One(o.client_order_id.clone()));
                    }
                }
                let owners = oid_owners
                    .entry((oid_namespace(&o.exchange_id).to_string(), o.order_id.clone()))
                    .or_default();
                if !owners.iter().any(|a| a == &o.account_id) {
                    owners.push(o.account_id.clone());
                }
            }
            initial.insert(o.client_order_id.clone(), o);
        }
        hydrated_terminal.sort_by_key(|(ts, _)| *ts);
        let term_count = hydrated_terminal.len();
        let terminal_queue: VecDeque<String> = hydrated_terminal
            .into_iter()
            .map(|(_, cloid)| cloid)
            .collect();
        let mut initial_fills: HashMap<String, Vec<TradeInfo>> = HashMap::new();
        let mut initial_fill_rows = 0usize;
        for f in db.load_trade_fills(1000) {
            let key = if f.client_order_id.is_empty() {
                if !f.account_id.is_empty() && !f.order_id.is_empty() {
                    format!("{}:oid:{}", f.account_id, f.order_id)
                } else {
                    f.order_id.clone()
                }
            } else {
                f.client_order_id.clone()
            };
            let entry = initial_fills.entry(key).or_default();
            if !entry
                .iter()
                .any(|e| e.account_id == f.account_id && e.trade_id == f.trade_id && e.side == f.side)
            {
                entry.push(f);
                initial_fill_rows += 1;
            }
        }
        let has_fills = !initial_fills.is_empty();
        Self {
            core: RwLock::new(OrderCore {
                orders: initial,
                oid_to_cloid: oid_idx,
                oid_owners,
                active_unresolved,
                terminal_queue,
            }),
            fills: RwLock::new(FillLedger {
                fills: initial_fills,
                watermarks: HashMap::new(),
            }),
            ephemeral: std::sync::Mutex::new(EphemeralState::default()),
            fill_watermark_seq: std::sync::atomic::AtomicU64::new(0),
            total_fill_rows: std::sync::atomic::AtomicUsize::new(initial_fill_rows),
            terminal_count: std::sync::atomic::AtomicUsize::new(term_count),
            has_fills: std::sync::atomic::AtomicBool::new(has_fills),
            has_notifiers: std::sync::atomic::AtomicBool::new(false),
            has_watermarks: std::sync::atomic::AtomicBool::new(false),
            has_unresolved_attempts: std::sync::atomic::AtomicBool::new(false),
            db: Some(db),
            bus: Some(bus),
        }
    }

    /// B1: return (or create) a `Notify` for `cloid`. Call BEFORE checking
    /// `get(cloid)` so no update between check and `.notified().await` is lost.
    pub fn notifier_for(&self, cloid: &str) -> Arc<tokio::sync::Notify> {
        let notify = {
            let mut e = crate::core::util::lock_recover(&self.ephemeral);
            self.has_notifiers
                .store(true, std::sync::atomic::Ordering::Release);
            e.order_notifiers
                .entry(cloid.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Notify::new()))
                .clone()
        };
        // Drop `ephemeral` before reading `self.core` (preserves strict lock order).
        let already_terminal = crate::core::util::read_recover(&self.core)
            .orders
            .get(cloid)
            .map(|o| o.status.is_terminal())
            .unwrap_or(false);
        if already_terminal {
            let removed = {
                let mut e = crate::core::util::lock_recover(&self.ephemeral);
                let r = e.order_notifiers.remove(cloid);
                if e.order_notifiers.is_empty() {
                    self.has_notifiers
                        .store(false, std::sync::atomic::Ordering::Release);
                }
                r
            };
            if let Some(n) = removed {
                n.notify_waiters();
            }
            notify.notify_waiters();
        }
        notify
    }

    /// Emit `OrderUpdate` on the bus, wake any `notifier_for(cloid)` waiters,
    /// persist terminal orders to SQLite, and cap terminal orders in RAM.
    /// Must be called without holding `self.core` lock.
    fn after_order_change(&self, order: &OrderInfo) {
        let mut effective_order = order.clone();
        if !effective_order.order_id.is_empty() {
            self.migrate_fill_watermark(
                &effective_order.account_id,
                &effective_order.client_order_id,
                &effective_order.order_id,
            );
            if effective_order.client_order_id != effective_order.order_id {
                if let Some(vwap) = self.migrate_early_fills(
                    &effective_order.account_id,
                    &effective_order.client_order_id,
                    &effective_order.order_id,
                ) {
                    if effective_order.average_fill_price.is_none() {
                        let mut core = crate::core::util::write_recover(&self.core);
                        if let Some(stored) = core.orders.get_mut(&effective_order.client_order_id) {
                            if stored.average_fill_price.is_none() {
                                stored.average_fill_price = Some(vwap);
                                effective_order.average_fill_price = Some(vwap);
                            } else {
                                effective_order.average_fill_price = stored.average_fill_price;
                            }
                        } else {
                            effective_order.average_fill_price = Some(vwap);
                        }
                    }
                }
            }
        }
        let order = &effective_order;
        if self.has_notifiers.load(std::sync::atomic::Ordering::Acquire) {
            let to_wake: Option<Arc<tokio::sync::Notify>> = {
                let mut e = crate::core::util::lock_recover(&self.ephemeral);
                if order.status.is_terminal() {
                    let removed = e.order_notifiers.remove(&order.client_order_id);
                    if e.order_notifiers.is_empty() {
                        self.has_notifiers
                            .store(false, std::sync::atomic::Ordering::Release);
                    }
                    removed
                } else {
                    e.order_notifiers.get(&order.client_order_id).cloned()
                }
            };
            if let Some(n) = to_wake {
                n.notify_waiters();
            }
        }
        if let Some(bus) = &self.bus {
            bus.publish(AppEvent::OrderUpdate(order.clone()));
        }
        if order.status.is_terminal() {
            if let Some(db) = &self.db {
                db.save_order_history(order);
            }
            if self.terminal_count.load(std::sync::atomic::Ordering::Acquire) > MAX_TERMINAL_ORDERS
            {
                self.evict_old_terminal_orders();
            }
        }
    }

    /// Push a newly terminal order's `client_order_id` onto the bounded FIFO
    /// queue and update `terminal_count` under the caller's `OrderCore` write guard.
    #[inline]
    fn push_terminal_order_locked(&self, core: &mut OrderCore, cloid: &str) {
        core.active_unresolved.remove(cloid);
        core.terminal_queue.push_back(cloid.to_string());
        self.terminal_count
            .store(core.terminal_queue.len(), std::sync::atomic::Ordering::Release);
    }

    fn remove_order_fills_locked(
        ledger: &mut FillLedger,
        cloid: &str,
        oid: &str,
        account_id: &str,
    ) -> usize {
        let mut removed = ledger.fills.remove(cloid).map(|v| v.len()).unwrap_or(0);
        if !oid.is_empty() {
            if !account_id.is_empty() {
                let ns_key = format!("{account_id}:oid:{oid}");
                if let Some(ns_trades) = ledger.fills.remove(&ns_key) {
                    removed = removed.saturating_add(ns_trades.len());
                }
            }
            if let Some(trades) = ledger.fills.get_mut(oid) {
                let before = trades.len();
                trades.retain(|t| t.account_id != account_id);
                removed = removed.saturating_add(before - trades.len());
                if trades.is_empty() {
                    ledger.fills.remove(oid);
                }
            }
        }
        removed
    }

    fn sync_fill_counters_locked(&self, ledger: &FillLedger, removed_rows: usize) {
        if ledger.fills.is_empty() {
            self.total_fill_rows
                .store(0, std::sync::atomic::Ordering::Release);
            self.has_fills
                .store(false, std::sync::atomic::Ordering::Release);
        } else if removed_rows > 0 {
            let cur = self
                .total_fill_rows
                .load(std::sync::atomic::Ordering::Relaxed);
            self.total_fill_rows.store(
                cur.saturating_sub(removed_rows),
                std::sync::atomic::Ordering::Release,
            );
        }
    }

    fn evict_old_terminal_orders(&self) {
        let evicted: Vec<(String, String, String)> = {
            let mut core = crate::core::util::write_recover(&self.core);
            let total_terminal = core.terminal_queue.len();
            if total_terminal <= MAX_TERMINAL_ORDERS {
                self.terminal_count
                    .store(total_terminal, std::sync::atomic::Ordering::Release);
                return;
            }
            let to_drop = total_terminal - MAX_TERMINAL_ORDERS;
            let mut dropped = Vec::with_capacity(to_drop);
            while core.terminal_queue.len() > MAX_TERMINAL_ORDERS {
                let Some(key) = core.terminal_queue.pop_front() else {
                    break;
                };
                if let Some(removed) = core.orders.remove(&key) {
                    core.active_unresolved.remove(&key);
                    core.unindex_oid_for_cloid(
                        &removed.exchange_id,
                        &removed.account_id,
                        &removed.order_id,
                        &key,
                    );
                    dropped.push((key, removed.order_id, removed.account_id));
                }
            }
            self.terminal_count
                .store(core.terminal_queue.len(), std::sync::atomic::Ordering::Release);
            dropped
        };
        if !evicted.is_empty() {
            let clean_fills = self.has_fills.load(std::sync::atomic::Ordering::Acquire);
            let clean_wm = self.has_watermarks.load(std::sync::atomic::Ordering::Acquire);
            if clean_fills || clean_wm {
                let mut ledger = crate::core::util::write_recover(&self.fills);
                if clean_fills {
                    let removed_rows = evicted.iter().fold(0usize, |acc, (cloid, oid, a)| {
                        acc.saturating_add(Self::remove_order_fills_locked(&mut ledger, cloid, oid, a))
                    });
                    self.sync_fill_counters_locked(&ledger, removed_rows);
                }
                if clean_wm {
                    for (cloid, oid, acc) in &evicted {
                        ledger.watermarks.remove(&(acc.clone(), cloid.clone()));
                        if !oid.is_empty() {
                            ledger.watermarks.remove(&(acc.clone(), oid.clone()));
                        }
                    }
                    Self::prune_fill_watermarks_locked(&mut ledger.watermarks, None);
                    if ledger.watermarks.is_empty() {
                        self.has_watermarks
                            .store(false, std::sync::atomic::Ordering::Release);
                    }
                }
            }
            if self.has_notifiers.load(std::sync::atomic::Ordering::Acquire) {
                let mut e = crate::core::util::lock_recover(&self.ephemeral);
                for (cloid, _, _) in &evicted {
                    e.order_notifiers.remove(cloid);
                }
                if e.order_notifiers.is_empty() {
                    self.has_notifiers
                        .store(false, std::sync::atomic::Ordering::Release);
                }
            }
        }
    }

    fn prune_fill_watermarks_locked(
        map: &mut HashMap<(String, String), OrderFillWatermark>,
        keep_key: Option<&(String, String)>,
    ) {
        if map.len() <= MAX_FILL_WATERMARKS {
            return;
        }
        let target = MAX_FILL_WATERMARKS / 2;
        let drop_count = map.len().saturating_sub(target);
        let mut ordered: Vec<(u64, (String, String))> = map
            .iter()
            .map(|(k, v)| (v.last_seq, k.clone()))
            .collect();
        ordered.sort_by_key(|(seq, _)| *seq);
        for (_, k) in ordered.into_iter().take(drop_count) {
            if keep_key != Some(&k) {
                map.remove(&k);
            }
        }
    }

    /// Mark `cloid` as having an in-flight `place_order` network call.
    /// Automatically cleared when the returned [`InFlightGuard`] drops.
    pub fn mark_in_flight(&self, cloid: String) -> InFlightGuard<'_> {
        crate::core::util::lock_recover(&self.ephemeral)
            .in_flight_writes
            .insert(cloid.clone());
        InFlightGuard { store: self, cloid }
    }

    /// True while `cloid` currently has an in-flight `place_order` network call.
    pub fn is_in_flight(&self, cloid: &str) -> bool {
        crate::core::util::lock_recover(&self.ephemeral)
            .in_flight_writes
            .contains(cloid)
    }

    /// Resolve a watermark lookup key `(account_id, order_key)` (plus an optional
    /// caller-supplied alias such as `client_order_id` or `order_id` when known
    /// before `OrderStore` binding finishes) to its canonical key (`order_id`
    /// when bound, otherwise `order_key`) plus all alias keys whose pre-binding
    /// watermarks should be merged before computing delta.
    /// Acquires `core` read lock and drops it BEFORE callers lock `fills`.
    fn resolve_watermark_keys_with_alias(
        &self,
        account_id: &str,
        order_key: &str,
        extra_alias: Option<&str>,
    ) -> (String, Vec<String>) {
        let core = crate::core::util::read_recover(&self.core);
        let mut canonical = order_key.to_string();
        let mut aliases: Vec<String> = Vec::new();
        let mut push_alias = |k: &str, canon: &str| {
            if !k.is_empty() && k != canon && !aliases.iter().any(|a| a == k) {
                aliases.push(k.to_string());
            }
        };

        let candidates = [Some(order_key), extra_alias.filter(|a| !a.is_empty())];
        for cand in candidates.into_iter().flatten() {
            if let Some(o) = core.orders.get(cand) {
                if o.account_id == account_id && !o.order_id.is_empty() {
                    if o.order_id != canonical {
                        let prev = std::mem::replace(&mut canonical, o.order_id.clone());
                        push_alias(&prev, &canonical);
                    }
                    push_alias(cand, &canonical);
                }
            }
            if let Some(slot) = core
                .oid_to_cloid
                .get(&(account_id.to_string(), cand.to_string()))
            {
                if cand != canonical {
                    let prev = std::mem::replace(&mut canonical, cand.to_string());
                    push_alias(&prev, &canonical);
                }
                slot.for_each(|cloid| push_alias(cloid, &canonical));
            }
        }
        for cand in candidates.into_iter().flatten() {
            push_alias(cand, &canonical);
        }
        aliases.retain(|a| a != &canonical);
        (canonical, aliases)
    }

    fn merge_watermark_alias_locked(
        m: &mut HashMap<(String, String), OrderFillWatermark>,
        account_id: &str,
        canonical_key: &str,
        alias: Option<&str>,
    ) {
        if let Some(from_key) = alias {
            if !from_key.is_empty() && from_key != canonical_key {
                if let Some(old) = m.remove(&(account_id.to_string(), from_key.to_string())) {
                    let dst = m
                        .entry((account_id.to_string(), canonical_key.to_string()))
                        .or_default();
                    for (tid, qty) in old.seen_trade_ids {
                        dst.seen_trade_ids
                            .entry(tid)
                            .and_modify(|v| *v = v.max(qty))
                            .or_insert(qty);
                    }
                    let union_ws_sum: f64 = dst.seen_trade_ids.values().copied().sum();
                    dst.ws_fill_sum = dst.ws_fill_sum.max(old.ws_fill_sum).max(union_ws_sum);
                    dst.applied_cum_qty = dst
                        .applied_cum_qty
                        .max(old.applied_cum_qty)
                        .max(dst.ws_fill_sum);
                    dst.last_seq = dst.last_seq.max(old.last_seq);
                }
            }
        }
    }

    /// Track monotonic cumulative filled qty per `(account_id, order_key)` and
    /// return the newly filled increment `(cum_qty - prev).max(0.0)`.
    /// Preserved across `note_snapshot`; pruned boundedly (`MAX_FILL_WATERMARKS`)
    /// and when terminal orders are evicted.
    pub fn note_applied_cum_fill(&self, account_id: &str, order_key: &str, cum_qty: f64) -> f64 {
        self.note_applied_cum_fill_with_alias(account_id, order_key, None, cum_qty)
    }

    /// Same as [`note_applied_cum_fill`], also merging any watermark recorded
    /// under `alias_key` (e.g. `cloid` when reconciling by `order_id` or vice versa)
    /// even before the binding is persisted in `OrderStore`.
    pub fn note_applied_cum_fill_with_alias(
        &self,
        account_id: &str,
        order_key: &str,
        alias_key: Option<&str>,
        cum_qty: f64,
    ) -> f64 {
        if !cum_qty.is_finite() || cum_qty <= 0.0 || order_key.is_empty() {
            return 0.0;
        }
        let (canonical, aliases) =
            self.resolve_watermark_keys_with_alias(account_id, order_key, alias_key);
        let seq = self
            .fill_watermark_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let key = (account_id.to_string(), canonical.clone());
        let mut ledger = crate::core::util::write_recover(&self.fills);
        self.has_watermarks
            .store(true, std::sync::atomic::Ordering::Release);
        for alias in &aliases {
            Self::merge_watermark_alias_locked(
                &mut ledger.watermarks,
                account_id,
                &canonical,
                Some(alias.as_str()),
            );
        }
        let delta = {
            let entry = ledger.watermarks.entry(key.clone()).or_default();
            entry.last_seq = seq;
            let d = cum_qty - entry.applied_cum_qty;
            if d > FILL_WATERMARK_EPS {
                entry.applied_cum_qty = cum_qty;
                d
            } else {
                0.0
            }
        };
        if ledger.watermarks.len() > MAX_FILL_WATERMARKS {
            Self::prune_fill_watermarks_locked(&mut ledger.watermarks, Some(&key));
        }
        delta
    }

    /// Record an individual trade execution (e.g. from private WS `userFills`)
    /// against the unified per-order watermark. Deduplicates by `trade_key` and
    /// reconciles against `applied_cum_qty` so multi-fill IOC sweeps and HTTP
    /// `place_order` / REST `query_order` totals never double-count.
    pub fn note_applied_trade_fill(
        &self,
        account_id: &str,
        order_key: &str,
        trade_key: &str,
        fill_qty: f64,
    ) -> f64 {
        self.note_applied_trade_fill_with_alias(account_id, order_key, None, trade_key, fill_qty)
    }

    /// Same as [`note_applied_trade_fill`], also merging any watermark recorded
    /// under `alias_key` (e.g. `client_order_id` when `order_id` is passed) even
    /// before `OrderStore` binds `order_id <-> client_order_id`.
    pub fn note_applied_trade_fill_with_alias(
        &self,
        account_id: &str,
        order_key: &str,
        alias_key: Option<&str>,
        trade_key: &str,
        fill_qty: f64,
    ) -> f64 {
        if !fill_qty.is_finite() || fill_qty <= 0.0 || order_key.is_empty() {
            return 0.0;
        }
        let (canonical, aliases) =
            self.resolve_watermark_keys_with_alias(account_id, order_key, alias_key);
        let seq = self
            .fill_watermark_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let key = (account_id.to_string(), canonical.clone());
        let mut ledger = crate::core::util::write_recover(&self.fills);
        self.has_watermarks
            .store(true, std::sync::atomic::Ordering::Release);
        for alias in &aliases {
            Self::merge_watermark_alias_locked(
                &mut ledger.watermarks,
                account_id,
                &canonical,
                Some(alias.as_str()),
            );
        }
        let delta = {
            let entry = ledger.watermarks.entry(key.clone()).or_default();
            entry.last_seq = seq;
            if !trade_key.is_empty() && entry.seen_trade_ids.contains_key(trade_key) {
                0.0
            } else {
                if !trade_key.is_empty() {
                    entry.seen_trade_ids.insert(trade_key.to_string(), fill_qty);
                }
                entry.ws_fill_sum += fill_qty;
                let d = entry.ws_fill_sum - entry.applied_cum_qty;
                if d > FILL_WATERMARK_EPS {
                    entry.applied_cum_qty = entry.ws_fill_sum;
                    d
                } else {
                    0.0
                }
            }
        };
        if ledger.watermarks.len() > MAX_FILL_WATERMARKS {
            Self::prune_fill_watermarks_locked(&mut ledger.watermarks, Some(&key));
        }
        delta
    }

    /// Migrate any fill watermark recorded under `cloid` to `order_id` once the
    /// exchange assigns an `order_id`, merging monotonic state cleanly.
    pub fn migrate_fill_watermark(&self, account_id: &str, cloid: &str, order_id: &str) {
        if cloid.is_empty() || order_id.is_empty() || cloid == order_id {
            return;
        }
        if !self.has_watermarks.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let mut ledger = crate::core::util::write_recover(&self.fills);
        Self::merge_watermark_alias_locked(&mut ledger.watermarks, account_id, order_id, Some(cloid));
    }

    /// D10 §4: only apply fills received after the latest snapshot.
    /// A fill received before it is already inside it.
    pub fn fill_fresh(&self, account_id: &str, now: Instant) -> bool {
        let e = crate::core::util::lock_recover(&self.ephemeral);
        e.last_snapshot_at.get(account_id).is_none_or(|&t| now > t)
    }

    /// D10 §5: stamp the local receipt time of the latest snapshot while
    /// PRESERVING `fill_watermarks` so partial fills spanning a snapshot never
    /// double-count pre-snapshot volume.
    pub fn note_snapshot(&self, account_id: &str, now: Instant) {
        let mut e = crate::core::util::lock_recover(&self.ephemeral);
        match e.last_snapshot_at.get_mut(account_id) {
            Some(prev) if now > *prev => *prev = now,
            Some(_) => {}
            None => {
                e.last_snapshot_at.insert(account_id.to_string(), now);
            }
        }
    }

    pub fn insert(&self, mut info: OrderInfo) {
        let mut post_insert_info: Option<OrderInfo> = None;
        let need_evict = {
            let mut core = crate::core::util::write_recover(&self.core);
            let existing = core.orders.get(&info.client_order_id);
            if let Some(prev) = existing {
                if !prev.account_id.is_empty()
                    && !info.account_id.is_empty()
                    && prev.account_id != info.account_id
                {
                    tracing::warn!(
                        cloid = %info.client_order_id,
                        existing_account = %prev.account_id,
                        incoming_account = %info.account_id,
                        "OrderStore::insert rejected cross-account cloid collision"
                    );
                    return;
                }
            }
            let was_terminal = existing
                .map(|e| e.status.is_terminal())
                .unwrap_or(false);
            if !was_terminal {
                sanitize_order_fields(&mut info);
                if let Some(prev) = existing {
                    merge_order_monotonic(&mut info, prev, false);
                }
                let is_term = info.status.is_terminal();
                if is_term {
                    self.clear_unknown_oid(&info.client_order_id);
                    self.push_terminal_order_locked(&mut core, &info.client_order_id);
                }
                let need_clone = self.bus.is_some()
                    || (is_term && self.db.is_some())
                    || self.has_notifiers.load(std::sync::atomic::Ordering::Acquire)
                    || (!info.order_id.is_empty()
                        && (self.has_watermarks.load(std::sync::atomic::Ordering::Acquire)
                            || self.has_fills.load(std::sync::atomic::Ordering::Acquire)));
                let prev_owner = core
                    .orders
                    .get(&info.client_order_id)
                    .filter(|p| {
                        !p.order_id.is_empty()
                            && (p.account_id != info.account_id || p.order_id != info.order_id)
                    })
                    .map(|p| (p.exchange_id.clone(), p.account_id.clone(), p.order_id.clone()));
                let cloid_key = info.client_order_id.clone();
                if !info.order_id.is_empty() {
                    core.index_oid(&info.exchange_id, &info.account_id, &info.order_id, &cloid_key);
                }
                if need_clone {
                    post_insert_info = Some(info.clone());
                }
                core.sync_active(&cloid_key, is_term);
                if let Some((old_ex, old_acc, old_oid)) = prev_owner {
                    core.unindex_oid_for_cloid(&old_ex, &old_acc, &old_oid, &cloid_key);
                }
                core.orders.insert(cloid_key, info);
                is_term && self.terminal_count.load(std::sync::atomic::Ordering::Acquire) > MAX_TERMINAL_ORDERS
            } else {
                false
            }
        };
        if let Some(updated_info) = post_insert_info {
            self.after_order_change(&updated_info);
        } else if need_evict {
            self.evict_old_terminal_orders();
        }
    }

    /// Atomically transition an order to `Failed` ONLY if its current status is in
    /// `allowed` (never overwriting concurrent WS transitions outside `allowed`),
    /// not currently `in_flight`, and (when `min_age_ms > 0`) older than `min_age_ms`
    /// since `updated_at`.
    pub fn fail_if_still_in(
        &self,
        client_order_id: &str,
        allowed: &[OrderStatus],
        min_age_ms: u64,
        error: String,
    ) -> Option<OrderInfo> {
        let min_age_i64 = i64::try_from(min_age_ms).unwrap_or(i64::MAX);
        self.fail_if_still_in_at(
            client_order_id,
            allowed,
            crate::core::util::now_ms(),
            min_age_i64,
            error,
        )
    }

    fn fail_if_still_in_at(
        &self,
        client_order_id: &str,
        allowed: &[OrderStatus],
        now_ts: i64,
        min_age_ms: i64,
        error_message: String,
    ) -> Option<OrderInfo> {
        let transitioned = {
            let mut core = crate::core::util::write_recover(&self.core);
            if crate::core::util::lock_recover(&self.ephemeral)
                .in_flight_writes
                .contains(client_order_id)
            {
                return None;
            }
            let cur = core.orders.get_mut(client_order_id)?;
            if !allowed.contains(&cur.status) {
                return None;
            }
            if min_age_ms > 0 && now_ts.saturating_sub(cur.updated_at) <= min_age_ms {
                return None;
            }
            if cur.filled_quantity > 0.0 || cur.average_fill_price.is_some() {
                return None;
            }
            let has_real_fill = {
                let ledger = crate::core::util::read_recover(&self.fills);
                ledger
                    .fills
                    .get(client_order_id)
                    .is_some_and(|trades| {
                        trades.iter().any(|t| {
                            !t.trade_id.starts_with("local:")
                                && (cur.account_id.is_empty()
                                    || t.account_id.is_empty()
                                    || t.account_id == cur.account_id)
                        })
                    })
            };
            if has_real_fill {
                return None;
            }
            cur.transition(OrderStatus::Failed, now_ts).ok()?;
            cur.error = Some(error_message);
            let out = cur.clone();
            self.push_terminal_order_locked(&mut core, &out.client_order_id);
            out
        };
        self.after_order_change(&transitioned);
        Some(transitioned)
    }

    /// Atomically transition a stale `Submitted` order to `Failed` ONLY if it is
    /// still `Submitted` (never overwriting live `Open`/`PartiallyFilled`/`Filled`
    /// transitions that raced in over WS), not currently `in_flight`, and older
    /// than `min_age_ms` since `updated_at`.
    pub fn fail_if_still_submitted(
        &self,
        client_order_id: &str,
        now_ts: i64,
        min_age_ms: i64,
        error_message: String,
    ) -> Option<OrderInfo> {
        self.fail_if_still_in_at(
            client_order_id,
            &[OrderStatus::Submitted],
            now_ts,
            min_age_ms,
            error_message,
        )
    }

    /// Atomically converge a confirmed `UNKNOWN_OID` zombie order out of active
    /// status: `Submitted | Unresolved` (with zero fills) transition to `Failed`,
    /// while `Open | PartiallyFilled` (already missing from `get_open_orders`)
    /// transition to `Canceled` while preserving any recorded `filled_quantity`.
    pub fn converge_zombie_order(
        &self,
        client_order_id: &str,
        now_ts: i64,
        min_age_ms: i64,
        reason: String,
    ) -> Option<OrderInfo> {
        let transitioned = {
            let mut core = crate::core::util::write_recover(&self.core);
            if crate::core::util::lock_recover(&self.ephemeral)
                .in_flight_writes
                .contains(client_order_id)
            {
                return None;
            }
            let cur = core.orders.get_mut(client_order_id)?;
            if cur.status.is_terminal() || cur.status == OrderStatus::Pending {
                return None;
            }
            if min_age_ms > 0 && now_ts.saturating_sub(cur.updated_at) <= min_age_ms {
                return None;
            }
            let target = match cur.status {
                OrderStatus::Submitted | OrderStatus::Unresolved => {
                    if cur.filled_quantity > 0.0 || cur.average_fill_price.is_some() {
                        OrderStatus::Canceled
                    } else {
                        let has_real_fill = {
                            let ledger = crate::core::util::read_recover(&self.fills);
                            ledger
                                .fills
                                .get(client_order_id)
                                .is_some_and(|trades| {
                                    trades.iter().any(|t| {
                                        !t.trade_id.starts_with("local:")
                                            && (cur.account_id.is_empty()
                                                || t.account_id.is_empty()
                                                || t.account_id == cur.account_id)
                                    })
                                })
                        };
                        if has_real_fill {
                            OrderStatus::Canceled
                        } else {
                            OrderStatus::Failed
                        }
                    }
                }
                OrderStatus::Open | OrderStatus::PartiallyFilled => OrderStatus::Canceled,
                _ => return None,
            };
            cur.transition(target, now_ts).ok()?;
            cur.error = Some(reason);
            let out = cur.clone();
            self.push_terminal_order_locked(&mut core, &out.client_order_id);
            out
        };
        self.after_order_change(&transitioned);
        Some(transitioned)
    }

    #[cfg(test)]
    pub(crate) fn test_overwrite_order(&self, info: OrderInfo) {
        let mut core = crate::core::util::write_recover(&self.core);
        let is_term = info.status.is_terminal();
        let cloid = info.client_order_id.clone();
        if !info.order_id.is_empty() {
            core.index_oid(&info.exchange_id, &info.account_id, &info.order_id, &cloid);
        }
        core.sync_active(&cloid, is_term);
        core.orders.insert(cloid, info);
    }

    /// Remove `cloid` ONLY if it is still in `OrderStatus::Pending` (used by
    /// cancel-safety RAII guards before a request is submitted to the exchange).
    pub fn remove_if_pending(&self, cloid: &str) {
        let mut core = crate::core::util::write_recover(&self.core);
        if core
            .orders
            .get(cloid)
            .is_some_and(|o| o.status == OrderStatus::Pending)
        {
            if let Some(removed) = core.orders.remove(cloid) {
                core.active_unresolved.remove(cloid);
                core.unindex_oid_for_cloid(
                    &removed.exchange_id,
                    &removed.account_id,
                    &removed.order_id,
                    cloid,
                );
            }
        }
    }

    pub fn get(&self, cloid: &str) -> Option<OrderInfo> {
        crate::core::util::read_recover(&self.core)
            .orders
            .get(cloid)
            .cloned()
    }

    /// Account-isolated lookup by `cloid`, preventing cross-account metadata
    /// leakage when two accounts on the same venue collide on an external id.
    pub fn get_for_account(&self, account_id: &str, cloid: &str) -> Option<OrderInfo> {
        crate::core::util::read_recover(&self.core)
            .orders
            .get(cloid)
            .filter(|o| o.account_id == account_id)
            .cloned()
    }

    /// Account-isolated O(1) lookup by `(account_id, order_id)` via
    /// `oid_to_cloid` index, preventing cross-venue/cross-account oid collisions.
    pub fn get_by_account_oid(&self, account_id: &str, oid: &str) -> Option<OrderInfo> {
        if oid.is_empty() {
            return None;
        }
        let core = crate::core::util::read_recover(&self.core);
        if let Some(slot) = core
            .oid_to_cloid
            .get(&(account_id.to_string(), oid.to_string()))
        {
            if let Some(cloid) = slot.latest() {
                if let Some(order) = core.orders.get(cloid) {
                    if order.account_id == account_id {
                        return Some(order.clone());
                    }
                }
            }
        }
        core.orders
            .values()
            .find(|o| o.account_id == account_id && !o.order_id.is_empty() && o.order_id == oid)
            .cloned()
    }

    /// O(1) foreign-owner check without cloning or sorting all orders.
    /// Returns `true` when an order identified by `cloid` and/or `oid` is already
    /// tracked in this store under any `account_id` other than `my_account_id`.
    pub fn is_owned_by_other_account(
        &self,
        exchange_id: &str,
        my_account_id: &str,
        cloid: &str,
        oid: &str,
    ) -> bool {
        if cloid.is_empty() && oid.is_empty() {
            return false;
        }
        let ns = oid_namespace(exchange_id);
        let core = crate::core::util::read_recover(&self.core);
        if !cloid.is_empty()
            && core
                .orders
                .get(cloid)
                .is_some_and(|o| o.account_id != my_account_id)
        {
            return true;
        }
        if !oid.is_empty()
            && core
                .orders
                .get(oid)
                .is_some_and(|o| oid_namespace(&o.exchange_id) == ns && o.account_id != my_account_id)
        {
            return true;
        }
        !oid.is_empty()
            && core
                .oid_owners
                .get(&(ns.to_string(), oid.to_string()))
                .is_some_and(|owners| owners.iter().any(|acc| acc != my_account_id))
    }

    /// B6: O(N) read-only check without cloning or sorting all orders.
    /// Matches non-trigger in-flight orders (`Pending | Submitted | Open |
    /// PartiallyFilled`) for `origin` (including `:close`, `:reconcile`, `:orphan`
    /// child orders), excluding resting TP/SL protection orders (`trigger_px.is_some()`)
    /// and `Unresolved` (checked separately).
    pub fn has_active_for_origin(&self, origin: &str) -> bool {
        let core = crate::core::util::read_recover(&self.core);
        core.active_unresolved.iter().any(|cloid| {
            core.orders.get(cloid).is_some_and(|o| {
                origin_matches_prefix(&o.origin, origin)
                    && o.trigger_px.is_none()
                    && matches!(
                        o.status,
                        OrderStatus::Pending
                            | OrderStatus::Submitted
                            | OrderStatus::Open
                            | OrderStatus::PartiallyFilled
                    )
            })
        })
    }

    /// True when `account_id` has any non-terminal order in the store.
    pub fn has_active_for_account(&self, account_id: &str) -> bool {
        let core = crate::core::util::read_recover(&self.core);
        core.active_unresolved.iter().any(|cloid| {
            core.orders
                .get(cloid)
                .is_some_and(|o| o.account_id == account_id && !o.status.is_terminal())
        })
    }

    /// Zero-clone check whether `origin_prefix` (exact or `"{prefix}:"`) owns any order
    /// on `(account_id, symbol)`.
    pub fn has_origin_for_account_symbol(
        &self,
        origin_prefix: &str,
        account_id: &str,
        symbol: &str,
    ) -> bool {
        let core = crate::core::util::read_recover(&self.core);
        core.active_unresolved.iter().any(|cloid| {
            core.orders.get(cloid).is_some_and(|o| {
                !o.status.is_terminal()
                    && o.account_id == account_id
                    && o.symbol.eq_ignore_ascii_case(symbol)
                    && origin_matches_prefix(&o.origin, origin_prefix)
            })
        })
    }

    /// Non-terminal orders for a single `account_id` (O(active), zero full-store scan).
    pub fn list_open_for_account(&self, account_id: &str) -> Vec<OrderInfo> {
        let core = crate::core::util::read_recover(&self.core);
        core.active_unresolved
            .iter()
            .filter_map(|cloid| core.orders.get(cloid))
            .filter(|o| o.account_id == account_id && !o.status.is_terminal())
            .cloned()
            .collect()
    }

    /// Stale `Unresolved | Submitted` orders eligible for background reconciliation.
    pub fn list_stale_unresolved_or_submitted(
        &self,
        account_id: &str,
        now_ms: i64,
        min_age_ms: i64,
        in_flight_grace_ms: i64,
    ) -> Vec<OrderInfo> {
        let candidates: Vec<OrderInfo> = {
            let core = crate::core::util::read_recover(&self.core);
            core.active_unresolved
                .iter()
                .filter_map(|cloid| core.orders.get(cloid))
                .filter(|o| {
                    o.account_id == account_id
                        && matches!(o.status, OrderStatus::Unresolved | OrderStatus::Submitted)
                        && now_ms.saturating_sub(o.updated_at) > min_age_ms
                })
                .cloned()
                .collect()
        };
        candidates
            .into_iter()
            .filter(|o| {
                !(o.status == OrderStatus::Submitted
                    && self.is_in_flight(&o.client_order_id)
                    && now_ms.saturating_sub(o.updated_at) < in_flight_grace_ms)
            })
            .collect()
    }

    /// Snapshot of keys currently present in `self.core.orders` (single read lock).
    /// Return `client_order_id`s matching exact `origin` not present in `exclude`,
    /// without cloning full `OrderRecord` structs.
    pub fn cloids_for_origin(
        &self,
        origin: &str,
        exclude: &std::collections::HashSet<String>,
    ) -> Vec<String> {
        let core = crate::core::util::read_recover(&self.core);
        let mut out = Vec::new();
        for o in core.orders.values() {
            let cloid = o.client_order_id.trim();
            if cloid.is_empty() || exclude.contains(cloid) || o.origin != origin {
                continue;
            }
            if !out.iter().any(|existing| existing == cloid) {
                out.push(cloid.to_string());
            }
        }
        out
    }

    pub fn present_cloids(&self) -> HashSet<String> {
        crate::core::util::read_recover(&self.core)
            .orders
            .keys()
            .cloned()
            .collect()
    }

    /// Purge all in-memory state associated with `account_id` across `core`, `fills`,
    /// and `ephemeral` in strict acyclic lock order.
    pub fn remove_account(&self, account_id: &str) {
        let removed_keys: Vec<(String, String)> = {
            let mut core = crate::core::util::write_recover(&self.core);
            let mut keys = Vec::new();
            let mut cloid_set = HashSet::new();
            for (cloid, o) in core.orders.iter() {
                if o.account_id == account_id {
                    keys.push((cloid.clone(), o.order_id.clone()));
                    cloid_set.insert(cloid.clone());
                }
            }
            if !cloid_set.is_empty() {
                core.orders.retain(|_, o| o.account_id != account_id);
                core.active_unresolved
                    .retain(|cloid| !cloid_set.contains(cloid));
                core.terminal_queue
                    .retain(|cloid| !cloid_set.contains(cloid));
                self.terminal_count
                    .store(core.terminal_queue.len(), std::sync::atomic::Ordering::Release);
            }
            core.oid_to_cloid.retain(|(acc, _), _| acc != account_id);
            core.oid_owners.retain(|_, owners| {
                owners.retain(|acc| acc != account_id);
                !owners.is_empty()
            });
            keys
        };
        {
            let mut ledger = crate::core::util::write_recover(&self.fills);
            let mut removed_rows = removed_keys.iter().fold(0usize, |acc, (cloid, oid)| {
                acc.saturating_add(Self::remove_order_fills_locked(&mut ledger, cloid, oid, account_id))
            });
            ledger.fills.retain(|_, trades| {
                let before = trades.len();
                trades.retain(|t| t.account_id != account_id);
                removed_rows = removed_rows.saturating_add(before - trades.len());
                !trades.is_empty()
            });
            self.sync_fill_counters_locked(&ledger, removed_rows);
            ledger.watermarks.retain(|(acc, _), _| acc != account_id);
            if ledger.watermarks.is_empty() {
                self.has_watermarks
                    .store(false, std::sync::atomic::Ordering::Release);
            }
        }
        let woken: Vec<Arc<tokio::sync::Notify>> = {
            let mut e = crate::core::util::lock_recover(&self.ephemeral);
            e.last_snapshot_at.remove(account_id);
            let mut to_wake = Vec::new();
            for (cloid, _) in &removed_keys {
                e.vwap_backfill_attempts.remove(cloid);
                e.unresolved_attempts.remove(cloid);
                if let Some(n) = e.order_notifiers.remove(cloid) {
                    to_wake.push(n);
                }
            }
            if e.order_notifiers.is_empty() {
                self.has_notifiers
                    .store(false, std::sync::atomic::Ordering::Release);
            }
            if e.unresolved_attempts.is_empty() {
                self.has_unresolved_attempts
                    .store(false, std::sync::atomic::Ordering::Release);
            }
            to_wake
        };
        for n in woken {
            n.notify_waiters();
        }
    }

    /// Zero-clone hot-path check for the first fresh `Unresolved` order of
    /// `origin` (including `:close`, `:reconcile`, `:orphan` child orders) younger
    /// than `gate_ms` (v4.0: avoids cloning/sorting 500 orders).
    pub fn fresh_unresolved_for_origin(
        &self,
        origin: &str,
        now: i64,
        gate_ms: i64,
    ) -> Option<(String, u64)> {
        let guard = crate::core::util::read_recover(&self.core);
        guard.active_unresolved.iter().find_map(|cloid| {
            let o = guard.orders.get(cloid)?;
            let age = now - o.updated_at;
            (origin_matches_prefix(&o.origin, origin)
                && o.status == OrderStatus::Unresolved
                && age < gate_ms)
                .then(|| (o.client_order_id.clone(), (age.max(0) / 1000) as u64))
        })
    }

    /// All records, newest first.
    pub fn list(&self) -> Vec<OrderInfo> {
        let mut out: Vec<OrderInfo> = crate::core::util::read_recover(&self.core)
            .orders
            .values()
            .cloned()
            .collect();
        out.sort_by_key(|o| -o.created_at);
        out
    }

    /// Non-terminal records (Open / PartiallyFilled / Submitted /
    /// Unresolved), newest first (P7: filter under read lock before cloning).
    pub fn list_open(&self) -> Vec<OrderInfo> {
        let core = crate::core::util::read_recover(&self.core);
        let mut out: Vec<OrderInfo> = core
            .active_unresolved
            .iter()
            .filter_map(|cloid| core.orders.get(cloid))
            .filter(|o| !o.status.is_terminal())
            .cloned()
            .collect();
        drop(core);
        out.sort_by_key(|o| -o.created_at);
        out
    }

    /// P7: zero-clone O(O) count of stored orders per canonical `origin` for
    /// `list_strategy_views`. Child origins (`strategy:<id>:close`, `:reconcile`,
    /// `:orphan`) are folded into their parent `strategy:<id>` key.
    pub fn counts_by_origin(&self) -> HashMap<String, usize> {
        let mut counts = HashMap::new();
        let core = crate::core::util::read_recover(&self.core);
        for o in core.orders.values() {
            let key = if let Some(rest) = o.origin.strip_prefix("strategy:") {
                if let Some(colon) = rest.find(':') {
                    &o.origin[.."strategy:".len() + colon]
                } else {
                    o.origin.as_str()
                }
            } else {
                o.origin.as_str()
            };
            *counts.entry(key.to_string()).or_insert(0) += 1;
        }
        counts
    }

    /// True if any order for `origin` (including `:close`, `:reconcile`, `:orphan`
    /// child orders) is currently in `OrderStatus::Unresolved` (age-unbounded:
    /// never expires at 60s).
    pub fn has_any_unresolved_for_origin(&self, origin: &str) -> bool {
        let core = crate::core::util::read_recover(&self.core);
        core.active_unresolved.iter().any(|cloid| {
            core.orders
                .get(cloid)
                .is_some_and(|o| origin_matches_prefix(&o.origin, origin) && o.status == OrderStatus::Unresolved)
        })
    }

    /// All recorded fills, newest first.
    pub fn list_fills(&self) -> Vec<TradeInfo> {
        let mut out: Vec<TradeInfo> = crate::core::util::read_recover(&self.fills)
            .fills
            .values()
            .flatten()
            .cloned()
            .collect();
        out.sort_by_key(|f| -f.timestamp);
        out
    }

    /// Sum real exchange-reported USD/stablecoin fees across fills belonging to orders
    /// with `origin == expected_origin` (or `expected_origin:*`) within `[since_ms, until_ms]`.
    ///
    /// Enforces:
    /// - Account-isolated `(account_id, order_id)` matching (no cross-account `order_id` collision).
    /// - Order creation/update window scoping (no ±5s back-to-back round bleed).
    /// - Per-order fill coverage: returns `None` if any matched filled order lacks real fills
    ///   covering its `filled_quantity`, or if any matched fill is synthetic / non-USD / non-finite.
    /// - Preserves signed maker rebates verbatim (never negates or clips negative fees).
    pub fn sum_real_fill_fees_usd(
        &self,
        expected_origin: &str,
        since_ms: i64,
        until_ms: i64,
        min_fills: usize,
    ) -> Option<f64> {
        self.sum_real_fill_fees_usd_for_orders(
            expected_origin,
            &[],
            &[],
            since_ms,
            until_ms,
            min_fills,
        )
    }

    /// Variant of [`Self::sum_real_fill_fees_usd`] with explicit order-cloid allowlist
    /// and origin-suffix exclusions (e.g. `":orphan"`, `":reconcile"`).
    ///
    /// - When `include_cloids` is non-empty, matches strictly orders whose `client_order_id`
    ///   is in `include_cloids` (no `+5_000ms` slack on `o.created_at`); `hi = until_ms + 5_000`
    ///   is kept only for late-arriving fill timestamps belonging to those matched orders.
    /// - When `include_cloids` is empty, matches via `origin_matches_prefix(&o.origin, expected_origin)`,
    ///   excludes any order whose `origin` ends with any suffix in `exclude_origin_suffixes`,
    ///   and tightens `hi_ord = until_ms` (removing the `+5_000ms` order-creation bleed).
    pub fn sum_real_fill_fees_usd_for_orders(
        &self,
        expected_origin: &str,
        include_cloids: &[String],
        exclude_origin_suffixes: &[&str],
        since_ms: i64,
        until_ms: i64,
        min_fills: usize,
    ) -> Option<f64> {
        self.sum_real_fill_fees_usd_for_account_orders(
            expected_origin,
            None,
            include_cloids,
            exclude_origin_suffixes,
            (since_ms, until_ms),
            min_fills,
        )
    }

    pub fn sum_real_fill_fees_usd_for_account_orders(
        &self,
        expected_origin: &str,
        account_filter: Option<&str>,
        include_cloids: &[String],
        exclude_origin_suffixes: &[&str],
        window_ms: (i64, i64),
        min_fills: usize,
    ) -> Option<f64> {
        let (since_ms, until_ms) = window_ms;
        let hi_ord = until_ms;
        let cloid_filter: Option<HashSet<&str>> = if include_cloids.is_empty() {
            None
        } else {
            Some(include_cloids.iter().map(String::as_str).collect())
        };
        let mut order_expected_qty: HashMap<String, f64> = HashMap::new();
        let mut oid_to_cloid: HashMap<(String, String), String> = HashMap::new();
        {
            let core_guard = crate::core::util::read_recover(&self.core);
            for (cloid, o) in core_guard.orders.iter() {
                if let Some(acc) = account_filter {
                    if o.account_id != acc {
                        continue;
                    }
                }
                if let Some(allowed) = &cloid_filter {
                    if !allowed.contains(cloid.as_str()) {
                        continue;
                    }
                } else {
                    if !origin_matches_prefix(&o.origin, expected_origin) {
                        continue;
                    }
                    if exclude_origin_suffixes
                        .iter()
                        .any(|suffix| o.origin.ends_with(suffix))
                    {
                        continue;
                    }
                    if o.created_at < since_ms || o.created_at > hi_ord {
                        continue;
                    }
                }
                if o.filled_quantity > 0.0
                    || !o.status.is_terminal()
                    || o.status == OrderStatus::Filled
                {
                    order_expected_qty.insert(cloid.clone(), o.filled_quantity);
                    if !o.order_id.trim().is_empty() {
                        oid_to_cloid
                            .insert((o.account_id.clone(), o.order_id.clone()), cloid.clone());
                    }
                }
            }
        }
        if order_expected_qty.is_empty() && oid_to_cloid.is_empty() {
            return None;
        }
        let lo = since_ms.saturating_sub(2_000);
        let hi = until_ms.saturating_add(5_000);
        let mut matched = 0usize;
        let mut total = 0.0_f64;
        let mut matched_qty_by_cloid: HashMap<String, f64> = HashMap::new();
        let mut seen_trade_keys: HashSet<(String, String, String)> = HashSet::new();
        {
            let fills_guard = crate::core::util::read_recover(&self.fills);
            for (bucket_key, list) in fills_guard.fills.iter() {
                let bucket_is_known = order_expected_qty.contains_key(bucket_key);
                for f in list {
                    let resolved_cloid = if bucket_is_known {
                        Some(bucket_key.as_str())
                    } else {
                        oid_to_cloid
                            .get(&(f.account_id.clone(), f.order_id.clone()))
                            .map(String::as_str)
                    };
                    let Some(ord_cloid) = resolved_cloid else {
                        continue;
                    };
                    if f.timestamp < lo || f.timestamp > hi {
                        continue;
                    }
                    if f.trade_id.starts_with("local:") {
                        return None;
                    }
                    let dedup_key = (
                        f.account_id.clone(),
                        f.trade_id.clone(),
                        f.side.clone(),
                    );
                    if !seen_trade_keys.insert(dedup_key) {
                        continue;
                    }
                    let cur = f
                        .fee_currency
                        .as_deref()
                        .unwrap_or("")
                        .trim()
                        .to_ascii_uppercase();
                    let is_usd = cur.is_empty()
                        || matches!(cur.as_str(), "USD" | "USDC" | "USDT" | "USDG" | "AUSD");
                    let fee = f.fee.filter(|v| v.is_finite())?;
                    if !is_usd {
                        return None;
                    }
                    if f.quantity.is_finite() && f.quantity > 0.0 {
                        *matched_qty_by_cloid
                            .entry(ord_cloid.to_string())
                            .or_insert(0.0) += f.quantity;
                    }
                    total += fee;
                    matched += 1;
                }
            }
        }
        for (cloid, expected_qty) in &order_expected_qty {
            if *expected_qty > 0.0 {
                let got_qty = matched_qty_by_cloid.get(cloid).copied().unwrap_or(0.0);
                if got_qty + 1e-9 < *expected_qty * 0.98 {
                    return None;
                }
            }
        }
        if matched >= min_fills.max(1) {
            Some(total)
        } else {
            None
        }
    }

    fn backfill_vwap_and_notify(&self, cloid: &str) {
        let updated = {
            let mut core = crate::core::util::write_recover(&self.core);
            core.orders.get_mut(cloid).and_then(|o| {
                let (vwap, covered_qty) = {
                    let ledger = crate::core::util::read_recover(&self.fills);
                    let entry = ledger.fills.get(cloid)?;
                    vwap_and_qty_of_real_fills(entry, Some(&o.account_id))?
                };
                if !vwap.is_finite() || vwap <= 0.0 || !covered_qty.is_finite() || covered_qty <= 0.0 {
                    return None;
                }
                let needs_px = o
                    .average_fill_price
                    .is_none_or(|p| !p.is_finite() || p <= 0.0);
                let fully_covered = o.filled_quantity.is_finite()
                    && o.filled_quantity > 0.0
                    && covered_qty + 1e-9 >= o.filled_quantity * 0.999;
                if !needs_px && !fully_covered {
                    return None;
                }
                let changed = o
                    .average_fill_price
                    .map(|prev| !prev.is_finite() || prev <= 0.0 || (prev - vwap).abs() > 1e-12)
                    .unwrap_or(true);
                if changed {
                    o.average_fill_price = Some(vwap);
                    o.updated_at = o.updated_at.max(crate::core::util::now_ms());
                    Some(o.clone())
                } else {
                    None
                }
            })
        };
        if let Some(order) = updated {
            self.after_order_change(&order);
        }
    }

    fn active_order_cloids(&self) -> HashSet<String> {
        crate::core::util::read_recover(&self.core)
            .orders
            .iter()
            .filter(|(_, o)| !o.status.is_terminal())
            .map(|(k, _)| k.clone())
            .collect()
    }

    fn prune_fills_locked(
        map: &mut HashMap<String, Vec<TradeInfo>>,
        active_cloids: &HashSet<String>,
        keep_key: &str,
        total_rows: usize,
    ) -> usize {
        if map.len() <= MAX_FILL_BUCKETS && total_rows <= MAX_FILL_ROWS {
            return total_rows;
        }
        let mut buckets: Vec<(i64, usize, String)> = map
            .iter()
            .filter(|(k, _)| k.as_str() != keep_key && !active_cloids.contains(k.as_str()))
            .map(|(k, v)| {
                let latest_ts = v.iter().map(|t| t.timestamp).max().unwrap_or(i64::MIN);
                (latest_ts, v.len(), k.clone())
            })
            .collect();
        buckets.sort_by_key(|(ts, _, _)| *ts);
        let target_buckets = MAX_FILL_BUCKETS * 3 / 4;
        let target_rows = MAX_FILL_ROWS * 3 / 4;
        let mut cur_rows = total_rows;
        for (_, rows, key) in buckets {
            if map.len() <= target_buckets && cur_rows <= target_rows {
                break;
            }
            if map.remove(&key).is_some() {
                cur_rows = cur_rows.saturating_sub(rows);
            }
        }
        cur_rows
    }

    /// Re-acquire `core` before `fills` when a concurrent writer crossed the
    /// fill cap between pre-check and write lock, preserving `core -> fills`
    /// lock order while protecting active orders from eviction.
    fn prune_fills_with_active_snapshot(&self, keep_key: &str) {
        let active = self.active_order_cloids();
        let mut ledger = crate::core::util::write_recover(&self.fills);
        let total_rows = self
            .total_fill_rows
            .load(std::sync::atomic::Ordering::Relaxed);
        if ledger.fills.len() > MAX_FILL_BUCKETS || total_rows > MAX_FILL_ROWS {
            let next_rows =
                Self::prune_fills_locked(&mut ledger.fills, &active, keep_key, total_rows);
            self.total_fill_rows
                .store(next_rows, std::sync::atomic::Ordering::Release);
        }
    }

    fn upsert_fills_inner(&self, cloid: &str, fills: Vec<TradeInfo>, always_compute_vwap: bool) {
        let fills: Vec<TradeInfo> = fills
            .into_iter()
            .filter(|f| {
                f.price.is_finite()
                    && f.price > 0.0
                    && f.quantity.is_finite()
                    && f.quantity > 0.0
            })
            .map(|mut f| {
                f.fee = f.fee.filter(|v| v.is_finite());
                f
            })
            .collect();
        if fills.is_empty() {
            return;
        }
        let replace_local = fills.iter().any(|f| !f.trade_id.starts_with("local:"));
        let real_accounts_owned: Vec<String> = if replace_local {
            let mut v: Vec<String> = fills
                .iter()
                .filter(|f| !f.trade_id.starts_with("local:") && !f.account_id.is_empty())
                .map(|f| f.account_id.clone())
                .collect();
            v.sort_unstable();
            v.dedup();
            v
        } else {
            Vec::new()
        };
        let real_accounts: HashSet<&str> = real_accounts_owned.iter().map(String::as_str).collect();
        let active_cloids = if self.has_fills.load(std::sync::atomic::Ordering::Acquire) {
            let total_rows = self
                .total_fill_rows
                .load(std::sync::atomic::Ordering::Acquire);
            let need_active = total_rows.saturating_add(fills.len()) > MAX_FILL_ROWS
                || crate::core::util::read_recover(&self.fills).fills.len() >= MAX_FILL_BUCKETS;
            if need_active {
                Some(self.active_order_cloids())
            } else {
                None
            }
        } else {
            None
        };
        let mut added = Vec::new();
        let mut removed_local = false;
        let mut should_backfill_vwap = false;
        let mut needs_deferred_prune = false;
        {
            let mut ledger = crate::core::util::write_recover(&self.fills);
            self.has_fills
                .store(true, std::sync::atomic::Ordering::Release);
            let mut total_rows = self
                .total_fill_rows
                .load(std::sync::atomic::Ordering::Relaxed);
            let entry = ledger.fills.entry(cloid.to_string()).or_default();
            if replace_local {
                let before = entry.len();
                entry.retain(|e| {
                    !e.trade_id.starts_with("local:")
                        || (!real_accounts.is_empty()
                            && !e.account_id.is_empty()
                            && !real_accounts.contains(e.account_id.as_str()))
                });
                let dropped = before - entry.len();
                if dropped > 0 {
                    removed_local = true;
                    total_rows = total_rows.saturating_sub(dropped);
                }
            }
            for f in fills {
                if replace_local && f.trade_id.starts_with("local:") {
                    continue;
                }
                if !entry.iter().any(|e| e.account_id == f.account_id && e.trade_id == f.trade_id && e.side == f.side) {
                    added.push(f.clone());
                    entry.push(f);
                    total_rows = total_rows.saturating_add(1);
                }
            }
            if always_compute_vwap || replace_local {
                should_backfill_vwap = true;
            }
            if ledger.fills.len() > MAX_FILL_BUCKETS || total_rows > MAX_FILL_ROWS {
                if let Some(ref active_ref) = active_cloids {
                    total_rows =
                        Self::prune_fills_locked(&mut ledger.fills, active_ref, cloid, total_rows);
                } else {
                    needs_deferred_prune = true;
                }
            }
            self.total_fill_rows
                .store(total_rows, std::sync::atomic::Ordering::Release);
        }
        if needs_deferred_prune {
            self.prune_fills_with_active_snapshot(cloid);
        }
        if !added.is_empty() || (replace_local && removed_local) {
            if let Some(db) = &self.db {
                db.save_trade_fills_for_accounts(cloid, replace_local, &real_accounts_owned, &added);
            }
        }
        if should_backfill_vwap {
            self.backfill_vwap_and_notify(cloid);
        }
    }

    pub fn record_fills(&self, cloid: &str, fills: Vec<TradeInfo>) {
        self.upsert_fills_inner(cloid, fills, true);
    }

    /// Record a synthetic fill from a synchronous `place_order` / `query_order`
    /// response (for venues without a private userFills WS stream, or before WS
    /// arrives). Prefixed with `local:`; automatically replaced if/when real
    /// exchange fills arrive via `append_fills` or `record_fills`.
    /// W2-1: Migrate WS fills that arrived under `order_id` or `{account_id}:oid:{order_id}`
    /// before `(account_id, order_id) <-> cloid` was bound, and purge any superseded `local:*`
    /// synthetic rows from both RAM and SQLite.
    fn migrate_early_fills(&self, account_id: &str, cloid: &str, order_id: &str) -> Option<f64> {
        if order_id.is_empty() || cloid.is_empty() || cloid == order_id {
            return None;
        }
        if !self.has_fills.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        let candidates = [order_id.to_string(), format!("{account_id}:oid:{order_id}")];
        let mut migrated_real: Vec<TradeInfo> = Vec::new();
        let mut migrated_local: Vec<TradeInfo> = Vec::new();
        let mut purged_old_keys: Vec<String> = Vec::new();
        let mut purged_old_local_ids: Vec<(String, Vec<String>)> = Vec::new();
        let mut migrated_vwap: Option<f64> = None;
        {
            let mut ledger = crate::core::util::write_recover(&self.fills);
            let mut total_rows = self
                .total_fill_rows
                .load(std::sync::atomic::Ordering::Relaxed);
            let mut collected: Vec<TradeInfo> = Vec::new();
            for old_key in &candidates {
                if old_key == cloid {
                    continue;
                }
                let mut remove_key = false;
                if let Some(old_list) = ledger.fills.get_mut(old_key) {
                    let before = old_list.len();
                    let mut remain = Vec::with_capacity(before);
                    let mut moved_local_ids = Vec::new();
                    for mut f in old_list.drain(..) {
                        if f.account_id == account_id {
                            if f.trade_id.starts_with("local:") {
                                moved_local_ids.push(f.trade_id.clone());
                            }
                            f.client_order_id = cloid.to_string();
                            collected.push(f);
                        } else {
                            remain.push(f);
                        }
                    }
                    let moved = before.saturating_sub(remain.len());
                    total_rows = total_rows.saturating_sub(moved);
                    *old_list = remain;
                    if old_list.is_empty() {
                        remove_key = true;
                    }
                    if moved > 0 && remove_key {
                        purged_old_keys.push(old_key.clone());
                    } else if !moved_local_ids.is_empty() {
                        purged_old_local_ids.push((old_key.clone(), moved_local_ids));
                    }
                }
                if remove_key {
                    ledger.fills.remove(old_key);
                }
            }
            if !collected.is_empty() {
                let is_valid_fill = |f: &TradeInfo| {
                    f.price.is_finite()
                        && f.price > 0.0
                        && f.quantity.is_finite()
                        && f.quantity > 0.0
                };
                collected.retain(is_valid_fill);
                let entry = ledger.fills.entry(cloid.to_string()).or_default();
                let same_account = |e: &TradeInfo| e.account_id.is_empty() || e.account_id == account_id;
                let had_real = entry
                    .iter()
                    .any(|e| same_account(e) && !e.trade_id.starts_with("local:") && is_valid_fill(e))
                    || collected
                        .iter()
                        .any(|e| same_account(e) && !e.trade_id.starts_with("local:") && is_valid_fill(e));
                if had_real {
                    let before = entry.len();
                    entry.retain(|e| {
                        !e.trade_id.starts_with("local:")
                            || (!e.account_id.is_empty() && e.account_id != account_id)
                    });
                    total_rows = total_rows.saturating_sub(before.saturating_sub(entry.len()));
                    for f in collected {
                        if f.trade_id.starts_with("local:") {
                            continue;
                        }
                        let already_in_ram = !f.trade_id.is_empty()
                            && entry.iter().any(|e| {
                                e.account_id == f.account_id
                                    && e.trade_id == f.trade_id
                                    && e.side == f.side
                            });
                        if already_in_ram {
                            continue;
                        }
                        migrated_real.push(f.clone());
                        entry.push(f);
                        total_rows = total_rows.saturating_add(1);
                    }
                } else {
                    // Only synthetic `local:*` fills exist across both buckets: collapse to a
                    // single authoritative synthetic row (max qty, then latest timestamp) so
                    // RAM and SQLite never retain duplicate `local:*` rows for the same cloid.
                    let mut best_local: Option<TradeInfo> = None;
                    let mut consider = |cand: &TradeInfo| {
                        let better = match &best_local {
                            None => true,
                            Some(cur) => {
                                cand.quantity > cur.quantity + 1e-12
                                    || ((cand.quantity - cur.quantity).abs() <= 1e-12
                                        && cand.timestamp >= cur.timestamp)
                            }
                        };
                        if better {
                            best_local = Some(cand.clone());
                        }
                    };
                    for e in entry
                        .iter()
                        .filter(|e| same_account(e) && e.trade_id.starts_with("local:"))
                    {
                        consider(e);
                    }
                    for f in &collected {
                        if same_account(f) && f.trade_id.starts_with("local:") {
                            consider(f);
                        }
                    }
                    let before = entry.len();
                    entry.retain(|e| {
                        !e.trade_id.starts_with("local:")
                            || (!e.account_id.is_empty() && e.account_id != account_id)
                    });
                    total_rows = total_rows.saturating_sub(before.saturating_sub(entry.len()));
                    if let Some(winner) = best_local {
                        migrated_local.push(winner.clone());
                        entry.push(winner);
                        total_rows = total_rows.saturating_add(1);
                    }
                }
                let mut qty_sum = 0.0_f64;
                let mut notional_sum = 0.0_f64;
                for f in entry.iter().filter(|e| same_account(e)) {
                    if f.quantity.is_finite() && f.quantity > 0.0 && f.price.is_finite() && f.price > 0.0 {
                        qty_sum += f.quantity;
                        notional_sum += f.quantity * f.price;
                    }
                }
                if qty_sum > 0.0 && notional_sum.is_finite() {
                    let vwap = notional_sum / qty_sum;
                    if vwap.is_finite() && vwap > 0.0 {
                        migrated_vwap = Some(vwap);
                    }
                }
                self.total_fill_rows
                    .store(total_rows, std::sync::atomic::Ordering::Release);
            }
        }
        if let Some(db) = &self.db {
            let acct_scope = [account_id.to_string()];
            if !migrated_real.is_empty() {
                db.save_trade_fills_for_accounts(cloid, true, &acct_scope, &migrated_real);
            } else if !migrated_local.is_empty() {
                db.save_trade_fills_for_accounts(cloid, true, &acct_scope, &migrated_local);
            }
            for old_key in purged_old_keys {
                db.save_trade_fills_for_accounts(&old_key, true, &acct_scope, &[]);
            }
            for (old_key, ids) in purged_old_local_ids {
                db.delete_local_trade_fills(account_id, &old_key, &ids);
            }
        }
        migrated_vwap
    }

    pub fn record_synthetic_fill(&self, cloid: &str, fill: TradeInfo) {
        if !fill.quantity.is_finite()
            || fill.quantity <= 0.0
            || !fill.price.is_finite()
            || fill.price <= 0.0
        {
            return;
        }
        let active_cloids = {
            let total_rows = self
                .total_fill_rows
                .load(std::sync::atomic::Ordering::Acquire);
            let need_active = total_rows.saturating_add(1) > MAX_FILL_ROWS
                || crate::core::util::read_recover(&self.fills).fills.len() >= MAX_FILL_BUCKETS;
            if need_active {
                Some(self.active_order_cloids())
            } else {
                None
            }
        };
        let mut needs_deferred_prune = false;
        let linked_oid_keys: Vec<String> = {
            let core = crate::core::util::read_recover(&self.core);
            let mut keys = Vec::new();
            if !fill.order_id.is_empty() && fill.order_id != cloid {
                keys.push(fill.order_id.clone());
                keys.push(format!("{}:oid:{}", fill.account_id, fill.order_id));
            }
            if let Some(o) = core.orders.get(cloid) {
                if !o.order_id.is_empty() && o.order_id != cloid {
                    if !keys.contains(&o.order_id) {
                        keys.push(o.order_id.clone());
                    }
                    let ns_key = format!("{}:oid:{}", o.account_id, o.order_id);
                    if !keys.contains(&ns_key) {
                        keys.push(ns_key);
                    }
                }
            }
            keys
        };
        let stored = {
            let mut ledger = crate::core::util::write_recover(&self.fills);
            self.has_fills
                .store(true, std::sync::atomic::Ordering::Release);
            let mut total_rows = self
                .total_fill_rows
                .load(std::sync::atomic::Ordering::Relaxed);
            let has_real_under_oid = linked_oid_keys.iter().any(|k| {
                ledger.fills.get(k).is_some_and(|v| {
                    v.iter()
                        .any(|e| e.account_id == fill.account_id && !e.trade_id.starts_with("local:"))
                })
            });
            if has_real_under_oid {
                return;
            }
            let entry = ledger.fills.entry(cloid.to_string()).or_default();
            if entry.iter().any(|e| {
                !e.trade_id.starts_with("local:")
                    && (e.account_id.is_empty()
                        || fill.account_id.is_empty()
                        || e.account_id == fill.account_id)
            }) {
                return;
            }
            let old_len = entry.len();
            entry.retain(|e| {
                !e.trade_id.starts_with("local:")
                    || (!fill.account_id.is_empty()
                        && !e.account_id.is_empty()
                        && e.account_id != fill.account_id)
            });
            let removed = old_len.saturating_sub(entry.len());
            entry.push(fill.clone());
            total_rows = total_rows.saturating_sub(removed).saturating_add(1);
            if ledger.fills.len() > MAX_FILL_BUCKETS || total_rows > MAX_FILL_ROWS {
                if let Some(ref active_ref) = active_cloids {
                    total_rows =
                        Self::prune_fills_locked(&mut ledger.fills, active_ref, cloid, total_rows);
                } else {
                    needs_deferred_prune = true;
                }
            }
            self.total_fill_rows
                .store(total_rows, std::sync::atomic::Ordering::Release);
            true
        };
        if needs_deferred_prune {
            self.prune_fills_with_active_snapshot(cloid);
        }
        if stored {
            if let Some(db) = &self.db {
                let acct_scope = [fill.account_id.clone()];
                db.save_trade_fills_for_accounts(cloid, true, &acct_scope, &[fill]);
            }
        }
    }

    /// Volume-weighted average price of real (non-synthetic) fills for `cloid`.
    pub fn real_fill_vwap(&self, cloid: &str) -> Option<f64> {
        let ledger = crate::core::util::read_recover(&self.fills);
        let entry = ledger.fills.get(cloid)?;
        vwap_of_real_fills(entry)
    }

    /// Volume-weighted average price of real (non-synthetic) fills for `cloid`, scoped to `account_id`.
    pub fn real_fill_vwap_for_account(&self, account_id: &str, cloid: &str) -> Option<f64> {
        let ledger = crate::core::util::read_recover(&self.fills);
        let entry = ledger.fills.get(cloid)?;
        vwap_and_qty_of_real_fills(entry, Some(account_id)).map(|(vwap, _)| vwap)
    }

    /// Volume-weighted average price of real (non-synthetic) fills for `cloid` ONLY when
    /// the cached real fills cover at least `expected_qty * 0.999` (prevents partial WS fills
    /// from masking a newer full REST fill VWAP).
    pub fn real_fill_vwap_if_covered(&self, cloid: &str, expected_qty: f64) -> Option<f64> {
        if !expected_qty.is_finite() || expected_qty <= 0.0 {
            return None;
        }
        let ledger = crate::core::util::read_recover(&self.fills);
        let entry = ledger.fills.get(cloid)?;
        let (vwap, sum_qty) = vwap_and_qty_of_real_fills(entry, None)?;
        if sum_qty > 0.0 && sum_qty + 1e-9 >= expected_qty * 0.999 {
            Some(vwap)
        } else {
            None
        }
    }

    /// Account-scoped variant of [`Self::real_fill_vwap_if_covered`].
    pub fn real_fill_vwap_if_covered_for_account(
        &self,
        account_id: &str,
        cloid: &str,
        expected_qty: f64,
    ) -> Option<f64> {
        if !expected_qty.is_finite() || expected_qty <= 0.0 {
            return None;
        }
        let ledger = crate::core::util::read_recover(&self.fills);
        let entry = ledger.fills.get(cloid)?;
        let (vwap, sum_qty) = vwap_and_qty_of_real_fills(entry, Some(account_id))?;
        if sum_qty > 0.0 && sum_qty + 1e-9 >= expected_qty * 0.999 {
            Some(vwap)
        } else {
            None
        }
    }

    /// Append fills for one order, keyed by trade id: the WS
    /// userFills channel sends a snapshot on subscribe and then
    /// live fills, so the same fill can arrive twice — a second
    /// copy must never duplicate the record.
    pub fn append_fills(&self, cloid: &str, fills: Vec<TradeInfo>) {
        self.upsert_fills_inner(cloid, fills, false);
    }

    /// Merge the exchange's live open orders into the store (pure step,
    /// no network) and return the live list plus the local non-terminal
    /// records that are no longer on the exchange. Moved here from
    /// `execution`: the account WS applies its openOrders
    /// frames through the same merge, and the store owns the merge.
    ///
    /// - Each exchange row is authoritative for open state: a stored
    ///   record matching by oid is refreshed to Open; a row with no
    ///   stored record (an order placed on the website, or before a
    ///   restart) is inserted as an Open record, so it shows up and can
    ///   be cancelled. A website order without a cloid is keyed by its
    ///   oid string, exactly like the cancel flow's synthetic record.
    /// - Local records in Open / Submitted / PartiallyFilled with a real
    ///   oid that are missing from the live list are returned for the
    ///   caller to query — they may have been filled or canceled
    ///   elsewhere. Terminal records and records without an oid (never
    ///   sent) are never reported missing. Unresolved is deliberately
    ///   excluded: it already has its own reconcile flow and must never
    ///   be cleaned up by a list diff.
    pub fn merge_open_orders(
        &self,
        account_id: &str,
        exchange: &[Order],
    ) -> (Vec<OrderInfo>, Vec<OrderInfo>) {
        let mut live = Vec::new();
        let mut live_oids: HashSet<&str> = HashSet::new();
        for o in exchange {
            live_oids.insert(o.order_id.as_str());
            let mut unchanged = false;
            // M2: match by `order_id` OR `client_order_id` so a local `Submitted`/`Unresolved`
            // strategy order whose `order_id` was not yet assigned never has its
            // `"strategy:<id>"` origin overwritten by `"manual"`.
            let existing = self.get_by_account_oid(account_id, &o.order_id).or_else(|| {
                (!o.client_order_id.is_empty())
                    .then(|| self.get(&o.client_order_id))
                    .flatten()
                    .filter(|stored| stored.account_id == account_id)
            });
            let mut row = if let Some(mut stored) = existing {
                if stored.status.is_terminal() {
                    continue;
                }
                let discovered_oid = stored.order_id.is_empty() && !o.order_id.is_empty();
                if discovered_oid {
                    stored.order_id = o.order_id.clone();
                }
                if !discovered_oid
                    && stored.status == OrderStatus::Open
                    && stored.order_id == o.order_id
                    && stored.price == o.price
                    && (stored.quantity - o.quantity).abs() < 1e-12
                {
                    unchanged = true;
                    stored
                } else {
                    // The exchange says it is open; our record may be stale
                    // (e.g. a cancel that raced). Trust the exchange without
                    // regressing a newer `PartiallyFilled` state back to `Open`.
                    if stored.status != OrderStatus::PartiallyFilled {
                        stored
                            .transition(OrderStatus::Open, crate::core::util::now_ms())
                            .ok();
                    }
                    if o.price.is_some() {
                        stored.price = o.price;
                    }
                    if o.quantity.is_finite() && o.quantity > 0.0 {
                        stored.quantity = o.quantity;
                    }
                    stored.remaining_quantity = (stored.quantity - stored.filled_quantity).max(0.0);
                    stored.updated_at = crate::core::util::now_ms();
                    stored
                }
            } else {
                let sanitized_qty = if o.quantity.is_finite() && o.quantity > 0.0 {
                    o.quantity
                } else {
                    0.0
                };
                let cross_acct_cloid_collision = !o.client_order_id.is_empty()
                    && self
                        .get(&o.client_order_id)
                        .is_some_and(|stored| !stored.account_id.is_empty() && stored.account_id != account_id);
                OrderInfo {
                    order_id: o.order_id.clone(),
                    client_order_id: if o.client_order_id.is_empty() || cross_acct_cloid_collision {
                        format!("{account_id}:oid:{}", o.order_id)
                    } else {
                        o.client_order_id.clone()
                    },
                    exchange_id: o.exchange_id.clone(),
                    account_id: o.account_id.clone(),
                    symbol: o.symbol.clone(),
                    side: o.side.clone(),
                    order_type: o.order_type.clone(),
                    status: OrderStatus::Open,
                    price: o.price,
                    quantity: sanitized_qty,
                    filled_quantity: 0.0,
                    remaining_quantity: sanitized_qty,
                    average_fill_price: None,
                    error: None,
                    trigger_px: o.trigger_px,
                    tpsl: o.tpsl.clone(),
                    reduce_only: o.reduce_only,
                    is_position_tpsl: o.is_position_tpsl,
                    // Imported from the exchange (e.g. placed on the
                    // website): a human order, never a strategy order.
                    origin: "manual".to_string(),
                    created_at: o.ts,
                    updated_at: o.ts,
                }
            };
            sanitize_order_fields(&mut row);
            if !unchanged {
                self.insert(row.clone());
                live.push(self.get_for_account(account_id, &row.client_order_id).unwrap_or(row));
            } else {
                live.push(row);
            }
        }
        let missing: Vec<OrderInfo> = crate::core::util::read_recover(&self.core)
            .orders
            .values()
            .filter(|r| {
                r.account_id == account_id
                    && matches!(
                        r.status,
                        OrderStatus::Open | OrderStatus::Submitted | OrderStatus::PartiallyFilled
                    )
                    && !r.order_id.is_empty()
                    && !live_oids.contains(r.order_id.as_str())
            })
            .cloned()
            .collect();
        (live, missing)
    }

    /// True when a non-terminal order with the same account + symbol + side +
    /// reduce_only + order_type + quantity + price + (tpsl, trigger_px) is
    /// `Pending`, `Submitted`, `Unresolved`, or currently `in_flight` —
    /// resubmitting it would be a duplicate while its outcome is pending/unknown.
    /// Resting `Open` / `PartiallyFilled` orders (once no longer in-flight) are allowed.
    fn find_unresolved_duplicate_locked(
        core: &OrderCore,
        in_flight: Option<&HashSet<String>>,
        q: &DuplicateOrderQuery<'_>,
    ) -> Option<String> {
        core.active_unresolved
            .iter()
            .filter_map(|cloid| core.orders.get(cloid))
            .find(|o| {
                let status_blocks = !o.status.is_terminal()
                    && (matches!(
                        o.status,
                        OrderStatus::Pending | OrderStatus::Submitted | OrderStatus::Unresolved
                    ) || in_flight.is_some_and(|set| set.contains(&o.client_order_id)));
                let trig_match = match (o.trigger_px, q.trigger_px) {
                    (None, None) => true,
                    (Some(a), Some(b)) => (a - b).abs() <= 1e-9_f64.max(a.abs() * 1e-6),
                    _ => false,
                };
                let price_match = o
                    .price
                    .map(|p| (p - q.price).abs() < 1e-12)
                    .unwrap_or(true);
                status_blocks
                    && o.account_id == q.account_id
                    && o.symbol.eq_ignore_ascii_case(q.symbol)
                    && o.side == q.side
                    && o.reduce_only == q.reduce_only
                    && o.order_type == q.order_type
                    && (o.quantity - q.qty).abs() < 1e-12
                    && price_match
                    && o.tpsl.as_deref() == q.tpsl
                    && trig_match
            })
            .map(|o| o.client_order_id.clone())
    }

    fn snapshot_in_flight(&self) -> Option<HashSet<String>> {
        let e = crate::core::util::lock_recover(&self.ephemeral);
        if e.in_flight_writes.is_empty() {
            None
        } else {
            Some(e.in_flight_writes.clone())
        }
    }

    pub fn has_unresolved_duplicate(&self, q: &DuplicateOrderQuery<'_>) -> Option<String> {
        let core = crate::core::util::read_recover(&self.core);
        let in_flight = self.snapshot_in_flight();
        Self::find_unresolved_duplicate_locked(&core, in_flight.as_ref(), q)
    }

    #[inline]
    fn duplicate_query_for(info: &OrderInfo, price: f64) -> DuplicateOrderQuery<'_> {
        DuplicateOrderQuery {
            account_id: &info.account_id,
            symbol: &info.symbol,
            side: &info.side,
            reduce_only: info.reduce_only,
            order_type: &info.order_type,
            qty: info.quantity,
            price,
            tpsl: info.tpsl.as_deref(),
            trigger_px: info.trigger_px,
        }
    }

    #[inline]
    fn insert_if_not_terminal_locked(&self, core: &mut OrderCore, info: &OrderInfo) -> bool {
        let mut to_store = info.clone();
        if let Some(prev) = core.orders.get(&info.client_order_id) {
            if !prev.account_id.is_empty()
                && !info.account_id.is_empty()
                && prev.account_id != info.account_id
            {
                tracing::warn!(
                    cloid = %info.client_order_id,
                    existing_account = %prev.account_id,
                    incoming_account = %info.account_id,
                    "OrderStore::insert_if_not_terminal_locked rejected cross-account cloid collision"
                );
                return false;
            }
            if prev.status.is_terminal() {
                return false;
            }
            if prev.filled_quantity > to_store.filled_quantity {
                to_store.filled_quantity = prev.filled_quantity;
                to_store.remaining_quantity = (to_store.quantity - to_store.filled_quantity).max(0.0);
                if to_store.average_fill_price.is_none() {
                    to_store.average_fill_price = prev.average_fill_price;
                }
            }
            let old_oid = (!prev.order_id.is_empty() && prev.order_id != to_store.order_id)
                .then(|| (prev.exchange_id.clone(), prev.account_id.clone(), prev.order_id.clone()));
            let new_oid = to_store.order_id.clone();
            let new_ex = to_store.exchange_id.clone();
            let new_acc = to_store.account_id.clone();
            let new_cloid = to_store.client_order_id.clone();
            let is_term = to_store.status.is_terminal();
            core.orders.insert(new_cloid.clone(), to_store);
            core.sync_active(&new_cloid, is_term);
            if let Some((old_ex, old_acc, old_id)) = old_oid {
                core.unindex_oid_for_cloid(&old_ex, &old_acc, &old_id, &new_cloid);
            }
            if is_term {
                self.push_terminal_order_locked(core, &new_cloid);
            }
            if !new_oid.is_empty() {
                core.index_oid(&new_ex, &new_acc, &new_oid, &new_cloid);
            }
            return true;
        }
        let is_term = to_store.status.is_terminal();
        if is_term {
            self.push_terminal_order_locked(core, &to_store.client_order_id);
        }
        core.sync_active(&to_store.client_order_id, is_term);
        if !to_store.order_id.is_empty() {
            core.index_oid(
                &to_store.exchange_id,
                &to_store.account_id,
                &to_store.order_id,
                &to_store.client_order_id,
            );
        }
        core.orders
            .insert(to_store.client_order_id.clone(), to_store);
        true
    }

    /// Atomically check for an unresolved duplicate and insert `info` under the
    /// same `core` write lock, eliminating the check-then-insert TOCTOU race.
    /// Returns `Err(dup_cloid)` if an unresolved duplicate already exists.
    /// Like `try_insert_if_no_unresolved_duplicate`, but returns the inserted
    /// order so the caller can drop outer locks (e.g. `strategy_cfg_lock`)
    /// before calling `notify_order_change`.
    pub(crate) fn try_insert_if_no_unresolved_duplicate_deferred(
        &self,
        mut info: OrderInfo,
        dup_price: f64,
    ) -> Result<Option<OrderInfo>, String> {
        sanitize_order_fields(&mut info);
        let inserted = {
            let mut core = crate::core::util::write_recover(&self.core);
            if let Some(prev) = core.orders.get(&info.client_order_id) {
                if !prev.account_id.is_empty()
                    && !info.account_id.is_empty()
                    && prev.account_id != info.account_id
                {
                    tracing::warn!(
                        cloid = %info.client_order_id,
                        existing_account = %prev.account_id,
                        incoming_account = %info.account_id,
                        "OrderStore::try_insert_if_no_unresolved_duplicate_deferred rejected cross-account cloid collision"
                    );
                    return Err(info.client_order_id.clone());
                }
            }
            let in_flight = self.snapshot_in_flight();
            if let Some(dup) = Self::find_unresolved_duplicate_locked(
                &core,
                in_flight.as_ref(),
                &Self::duplicate_query_for(&info, dup_price),
            ) {
                return Err(dup);
            }
            self.insert_if_not_terminal_locked(&mut core, &info)
        };
        Ok(inserted.then_some(info))
    }

    pub(crate) fn notify_order_change(&self, order: &OrderInfo) {
        self.after_order_change(order);
    }

    pub fn try_insert_if_no_unresolved_duplicate(
        &self,
        info: OrderInfo,
        dup_price: f64,
    ) -> Result<(), String> {
        if let Some(inserted) =
            self.try_insert_if_no_unresolved_duplicate_deferred(info, dup_price)?
        {
            self.after_order_change(&inserted);
        }
        Ok(())
    }

    /// Like `try_insert_pair_if_no_unresolved_duplicate`, but returns the
    /// inserted legs so the caller can drop outer locks before notifying.
    pub(crate) fn try_insert_pair_if_no_unresolved_duplicate_deferred(
        &self,
        mut sl: OrderInfo,
        sl_price: f64,
        mut tp: OrderInfo,
        tp_price: f64,
    ) -> Result<[Option<OrderInfo>; 2], (&'static str, String)> {
        sanitize_order_fields(&mut sl);
        sanitize_order_fields(&mut tp);
        let (sl_inserted, tp_inserted) = {
            let mut core = crate::core::util::write_recover(&self.core);
            let in_flight = self.snapshot_in_flight();
            for (tag, info, price) in [("sl", &sl, sl_price), ("tp", &tp, tp_price)] {
                if let Some(prev) = core.orders.get(&info.client_order_id) {
                    if !prev.account_id.is_empty()
                        && !info.account_id.is_empty()
                        && prev.account_id != info.account_id
                    {
                        tracing::warn!(
                            cloid = %info.client_order_id,
                            existing_account = %prev.account_id,
                            incoming_account = %info.account_id,
                            "OrderStore::try_insert_pair_if_no_unresolved_duplicate_deferred rejected cross-account cloid collision"
                        );
                        return Err((tag, info.client_order_id.clone()));
                    }
                }
                if let Some(dup) = Self::find_unresolved_duplicate_locked(
                    &core,
                    in_flight.as_ref(),
                    &Self::duplicate_query_for(info, price),
                ) {
                    return Err((tag, dup));
                }
            }
            (
                self.insert_if_not_terminal_locked(&mut core, &sl),
                self.insert_if_not_terminal_locked(&mut core, &tp),
            )
        };
        Ok([sl_inserted.then_some(sl), tp_inserted.then_some(tp)])
    }

    /// Atomically check both legs of an atomic TP/SL pair for unresolved
    /// duplicates and insert both under the same `core` write lock so a
    /// collision on the second leg never leaves an orphaned `Submitted` first leg.
    pub fn try_insert_pair_if_no_unresolved_duplicate(
        &self,
        sl: OrderInfo,
        sl_price: f64,
        tp: OrderInfo,
        tp_price: f64,
    ) -> Result<(), (&'static str, String)> {
        let [sl_opt, tp_opt] = self
            .try_insert_pair_if_no_unresolved_duplicate_deferred(sl, sl_price, tp, tp_price)?;
        if let Some(ref s) = sl_opt {
            self.after_order_change(s);
        }
        if let Some(ref t) = tp_opt {
            self.after_order_change(t);
        }
        Ok(())
    }

    /// Count one `unknownOid` for an Unresolved order (F4); returns
    /// the running total. Only an explicit `unknownOid` reaches
    /// here — transport / HTTP / parse failures never call it.
    pub fn unknown_oid_strike(&self, cloid: &str, now_ms: i64) -> u32 {
        let mut e = crate::core::util::lock_recover(&self.ephemeral);
        self.has_unresolved_attempts
            .store(true, std::sync::atomic::Ordering::Release);
        let entry = e
            .unresolved_attempts
            .entry(cloid.to_string())
            .or_insert((0, 0));
        entry.0 += 1;
        entry.1 = now_ms;
        entry.0
    }

    /// Record a VWAP fill-backfill attempt for `client_order_id`, returning `true`
    /// while under `max_attempts` and bounding the map to `max_keys` entries.
    pub fn clear_vwap_backfill_attempt(&self, client_order_id: &str) {
        crate::core::util::lock_recover(&self.ephemeral)
            .vwap_backfill_attempts
            .remove(client_order_id);
    }

    pub fn try_claim_vwap_backfill(
        &self,
        client_order_id: &str,
        max_attempts: u32,
        max_keys: usize,
    ) -> bool {
        let present = {
            let need_prune = crate::core::util::lock_recover(&self.ephemeral)
                .vwap_backfill_attempts
                .len()
                >= max_keys;
            need_prune.then(|| self.present_cloids())
        };
        let mut e = crate::core::util::lock_recover(&self.ephemeral);
        let m = &mut e.vwap_backfill_attempts;
        if m.len() >= max_keys {
            if let Some(ref present_set) = present {
                m.retain(|k, _| present_set.contains(k));
            }
        }
        if m.len() >= max_keys {
            if let Some(evict_key) = m
                .iter()
                .find(|(_, count)| **count < max_attempts)
                .map(|(k, _)| k.clone())
                .or_else(|| m.keys().next().cloned())
            {
                m.remove(&evict_key);
            }
        }
        let count = m.entry(client_order_id.to_string()).or_insert(0);
        if *count < max_attempts {
            *count += 1;
            true
        } else {
            false
        }
    }

    /// Forget the strike entry when an order leaves Unresolved (F4).
    pub fn clear_unknown_oid(&self, cloid: &str) {
        if !self
            .has_unresolved_attempts
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return;
        }
        let mut e = crate::core::util::lock_recover(&self.ephemeral);
        e.unresolved_attempts.remove(cloid);
        if e.unresolved_attempts.is_empty() {
            self.has_unresolved_attempts
                .store(false, std::sync::atomic::Ordering::Release);
        }
    }

    /// Drop strike entries not updated for over 10 minutes (F4):
    /// the table must not grow with runtime.
    pub fn prune_unknown_oid_strikes(&self, now_ms: i64) {
        let mut eph = crate::core::util::lock_recover(&self.ephemeral);
        eph.unresolved_attempts
            .retain(|_, (_, ts)| now_ms - *ts <= 600_000);
        if eph.unresolved_attempts.is_empty() {
            self.has_unresolved_attempts
                .store(false, std::sync::atomic::Ordering::Release);
        }
    }

    /// Apply an authoritative query result to the stored record
    /// (status + fills + quantities). The queried record wins; when
    /// the store has no such order (placed outside this app) it is
    /// inserted as-is. Returns the merged record.
    pub fn apply_query(&self, queried: &OrderInfo) -> OrderInfo {
        self.apply_query_with_prev(queried).0
    }

    /// Atomic variant of [`Self::apply_query`] that captures the pre-mutation
    /// snapshot under the same write lock so callers can compute fill/status
    /// deltas without a TOCTOU race.
    pub fn apply_query_with_prev(&self, queried: &OrderInfo) -> (OrderInfo, Option<OrderInfo>) {
        let (result, prev, changed) = {
            let mut core = crate::core::util::write_recover(&self.core);
            let target_key = if core
                .orders
                .get(&queried.client_order_id)
                .is_some_and(|s| s.account_id == queried.account_id || queried.account_id.is_empty())
            {
                Some(queried.client_order_id.clone())
            } else if !queried.order_id.is_empty() && queried.order_id != "0" {
                core.oid_to_cloid
                    .get(&(queried.account_id.clone(), queried.order_id.clone()))
                    .and_then(|slot| slot.latest())
                    .filter(|cloid| {
                        core.orders
                            .get(*cloid)
                            .is_some_and(|s| s.account_id == queried.account_id)
                    })
                    .map(str::to_string)
            } else {
                None
            };
            if let Some((canonical_key, stored)) = target_key
                .as_deref()
                .and_then(|k| core.orders.get_mut(k).map(|s| (k, s)))
            {
                let prev = stored.clone();
                // C5: terminal state is immutable — never overwrite a terminal record.
                // Exception: backfill a previously missing average_fill_price when the
                // authoritative query reports a valid positive finite price.
                if stored.status.is_terminal() {
                    let mut updated = false;
                    let mut newly_indexed_oid: Option<(String, String, String, String)> = None;
                    if stored.order_id.is_empty()
                        && !queried.order_id.is_empty()
                        && queried.order_id != "0"
                    {
                        stored.order_id = queried.order_id.clone();
                        newly_indexed_oid = Some((
                            stored.exchange_id.clone(),
                            stored.account_id.clone(),
                            stored.order_id.clone(),
                            stored.client_order_id.clone(),
                        ));
                        updated = true;
                    }
                    let mut fill_grew = false;
                    if queried.filled_quantity.is_finite()
                        && queried.filled_quantity > stored.filled_quantity + 1e-12
                    {
                        let next_filled = if stored.quantity.is_finite() && stored.quantity > 0.0 {
                            queried.filled_quantity.min(stored.quantity)
                        } else {
                            queried.filled_quantity
                        };
                        if next_filled > stored.filled_quantity + 1e-12 {
                            stored.filled_quantity = next_filled;
                            if stored.quantity.is_finite() && stored.quantity > 0.0 {
                                stored.remaining_quantity =
                                    (stored.quantity - stored.filled_quantity).max(0.0);
                            }
                            fill_grew = true;
                            updated = true;
                        }
                    }
                    if (stored.average_fill_price.is_none() || fill_grew)
                        && queried
                            .average_fill_price
                            .is_some_and(|p| p.is_finite() && p > 0.0)
                    {
                        stored.average_fill_price = queried.average_fill_price;
                        updated = true;
                    }
                    if updated {
                        let bump_ts = queried
                            .updated_at
                            .max(chrono::Utc::now().timestamp_millis());
                        if bump_ts > stored.updated_at {
                            stored.updated_at = bump_ts;
                        }
                    }
                    let out = stored.clone();
                    if let Some((ex, acc, oid, cl)) = newly_indexed_oid {
                        core.index_oid(&ex, &acc, &oid, &cl);
                    }
                    (out, Some(prev), updated)
                } else {
                    // Keep the original intent's ownership and canonical key when
                    // matched via cloid or guarded oid_to_cloid fallback.
                    let mut merged = queried.clone();
                    merged.client_order_id = stored.client_order_id.clone();
                    // P1 #10: ownership is immutable once stored — one adapter/account
                    // query can never overwrite another's ownership by client_order_id.
                    merged.account_id = stored.account_id.clone();
                    merged.exchange_id = stored.exchange_id.clone();
                    merged.origin = stored.origin.clone();
                    if merged.price.is_none() {
                        merged.price = stored.price;
                    }
                    if !merged.quantity.is_finite() || merged.quantity <= 0.0 {
                        merged.quantity = stored.quantity;
                    }
                    let incoming_filled_invalid =
                        !merged.filled_quantity.is_finite() || merged.filled_quantity < 0.0;
                    sanitize_order_fields(&mut merged);
                    merge_order_monotonic(&mut merged, stored, incoming_filled_invalid);
                    if merged.price.is_none() {
                        merged.price = stored.price;
                    }
                    // F4: leaving Unresolved/Submitted for a terminal state clears
                    // the strike entry, whatever path applied the update.
                    if matches!(stored.status, OrderStatus::Unresolved | OrderStatus::Submitted)
                        && merged.status.is_terminal()
                    {
                        self.clear_unknown_oid(canonical_key);
                    }
                    let newly_terminal = merged.status.is_terminal();
                    let old_oid_to_unindex = (!prev.order_id.is_empty()
                        && prev.order_id != merged.order_id)
                        .then(|| (prev.exchange_id.clone(), prev.account_id.clone(), prev.order_id.clone()));
                    let oid_to_index = (!merged.order_id.is_empty())
                        .then(|| (merged.exchange_id.clone(), merged.account_id.clone(), merged.order_id.clone()));
                    *stored = merged.clone();
                    core.sync_active(canonical_key, newly_terminal);
                    if newly_terminal {
                        self.push_terminal_order_locked(&mut core, canonical_key);
                    }
                    if let Some((old_ex, old_acc, old_oid)) = old_oid_to_unindex {
                        core.unindex_oid_for_cloid(&old_ex, &old_acc, &old_oid, canonical_key);
                    }
                    if let Some((ex, acc, oid)) = oid_to_index {
                        core.index_oid(&ex, &acc, &oid, canonical_key);
                    }
                    (merged, Some(prev), true)
                }
            } else if core
                .orders
                .get(&queried.client_order_id)
                .is_some_and(|s| s.account_id != queried.account_id)
            {
                // Cross-account cloid collision: never overwrite or leak another account's order.
                let mut clean = queried.clone();
                sanitize_order_fields(&mut clean);
                (clean, None, false)
            } else {
                let mut inserted = queried.clone();
                sanitize_order_fields(&mut inserted);
                let is_term = inserted.status.is_terminal();
                if is_term {
                    self.push_terminal_order_locked(&mut core, &inserted.client_order_id);
                }
                core.sync_active(&inserted.client_order_id, is_term);
                if !inserted.order_id.is_empty() {
                    core.index_oid(
                        &inserted.exchange_id,
                        &inserted.account_id,
                        &inserted.order_id,
                        &inserted.client_order_id,
                    );
                }
                core.orders
                    .insert(inserted.client_order_id.clone(), inserted.clone());
                (inserted, None, true)
            }
        };
        if changed {
            self.after_order_change(&result);
        }
        (result, prev)
    }
}

/// Shared monotonic merge core for `OrderStore::insert` and `OrderStore::apply_query`.
/// Enforces monotonic `filled_quantity`, prevents status regression (`PartiallyFilled`/`Open`),
/// and preserves sticky metadata (`order_id`, `average_fill_price`, `reduce_only`, TP/SL fields).
fn merge_order_monotonic(incoming: &mut OrderInfo, prev: &OrderInfo, incoming_filled_invalid: bool) {
    if incoming_filled_invalid
        || !incoming.filled_quantity.is_finite()
        || incoming.filled_quantity < prev.filled_quantity
    {
        incoming.filled_quantity = prev.filled_quantity;
        if incoming.quantity < prev.filled_quantity {
            incoming.quantity = prev.quantity;
        }
        incoming.remaining_quantity = (incoming.quantity - incoming.filled_quantity).max(0.0);
        sanitize_order_fields(incoming);
        if !incoming.status.is_terminal() {
            incoming.status = prev.status;
        }
        if prev.average_fill_price.is_some() {
            incoming.average_fill_price = prev.average_fill_price;
        }
    } else if !incoming.status.is_terminal()
        && prev.status == OrderStatus::PartiallyFilled
        && matches!(
            incoming.status,
            OrderStatus::Pending
                | OrderStatus::Submitted
                | OrderStatus::Open
                | OrderStatus::Unresolved
        )
    {
        incoming.status = OrderStatus::PartiallyFilled;
    } else if !incoming.status.is_terminal()
        && prev.status == OrderStatus::Open
        && matches!(
            incoming.status,
            OrderStatus::Pending | OrderStatus::Submitted | OrderStatus::Unresolved
        )
    {
        incoming.status = OrderStatus::Open;
    }
    if incoming.order_id.is_empty() && !prev.order_id.is_empty() {
        incoming.order_id = prev.order_id.clone();
    }
    if incoming.average_fill_price.is_none() {
        incoming.average_fill_price = prev.average_fill_price;
    }
    incoming.reduce_only |= prev.reduce_only;
    incoming.is_position_tpsl |= prev.is_position_tpsl;
    if incoming.trigger_px.is_none() {
        incoming.trigger_px = prev.trigger_px;
    }
    if incoming.tpsl.is_none() {
        incoming.tpsl = prev.tpsl.clone();
    }
}

/// Returns true when `order_origin` equals `prefix` or starts with `"{prefix}:"`
/// (matching child orders such as `:close`, `:reconcile`, and `:orphan` while
/// never matching sibling IDs like `strategy:10` for `strategy:1`).
pub fn origin_matches_prefix(order_origin: &str, prefix: &str) -> bool {
    order_origin == prefix
        || (order_origin.starts_with(prefix)
            && order_origin.as_bytes().get(prefix.len()) == Some(&b':'))
}

fn sanitize_order_fields(info: &mut OrderInfo) {
    if !info.quantity.is_finite() || info.quantity < 0.0 {
        info.quantity = 0.0;
    }
    let mut clamped_filled = false;
    if !info.filled_quantity.is_finite() || info.filled_quantity < 0.0 {
        info.filled_quantity = 0.0;
    } else if info.quantity > 0.0 && info.filled_quantity > info.quantity {
        info.filled_quantity = info.quantity;
        clamped_filled = true;
    }
    let expected_remaining = (info.quantity - info.filled_quantity).max(0.0);
    if clamped_filled
        || !info.remaining_quantity.is_finite()
        || info.remaining_quantity < 0.0
        || info.remaining_quantity > expected_remaining + 1e-12
        || (!info.status.is_terminal()
            && info.quantity > 0.0
            && (info.remaining_quantity - expected_remaining).abs() > 1e-12)
    {
        info.remaining_quantity = expected_remaining;
    }
    if info.price.is_some_and(|p| !p.is_finite() || p <= 0.0) {
        info.price = None;
    }
    if info
        .average_fill_price
        .is_some_and(|p| !p.is_finite() || p <= 0.0)
    {
        info.average_fill_price = None;
    }
    if info.trigger_px.is_some_and(|p| !p.is_finite() || p <= 0.0) {
        info.trigger_px = None;
    }
}

fn vwap_and_qty_of_real_fills(fills: &[TradeInfo], account_id: Option<&str>) -> Option<(f64, f64)> {
    let scoped = account_id.filter(|a| !a.is_empty());
    let mut notional = 0.0;
    let mut qty = 0.0;
    for f in fills {
        if f.trade_id.starts_with("local:") {
            continue;
        }
        if let Some(acct) = scoped {
            if !f.account_id.is_empty() && f.account_id != acct {
                continue;
            }
        }
        if f.price.is_finite() && f.price > 0.0 && f.quantity.is_finite() && f.quantity > 0.0 {
            notional += f.price * f.quantity;
            qty += f.quantity;
        }
    }
    if qty > 0.0 {
        Some((notional / qty, qty))
    } else {
        None
    }
}

fn vwap_of_real_fills(fills: &[TradeInfo]) -> Option<f64> {
    vwap_and_qty_of_real_fills(fills, None).map(|(vwap, _)| vwap)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::portable::PortablePaths;

    fn mk_trade() -> TradeInfo {
        TradeInfo {
            trade_id: String::new(),
            exchange_id: "hyperliquid".into(),
            order_id: String::new(),
            client_order_id: String::new(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            price: 90_000.0,
            quantity: 0.1,
            fee: Some(0.0),
            fee_currency: Some("USDC".into()),
            timestamp: 0,
        }
    }

    pub(super) fn sample_order(cloid: &str, status: OrderStatus, updated_at: i64) -> OrderInfo {
        OrderInfo {
            order_id: format!("oid-{cloid}"),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(90_000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: updated_at,
            updated_at,
            reduce_only: false,
            is_position_tpsl: false,
        }
    }

    #[test]
    fn runtime_store_persists_terminal_emits_updates_and_caps_ram() {
        let root = std::env::temp_dir().join(format!("deun-orders-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let data_dir = root.join("data");
        let paths = PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: root.clone(),
            data_dir,
        };
        let db = Arc::new(DataEngine::open(paths).expect("open db"));
        let bus = EventBus::new(64);
        let mut rx = bus.subscribe();
        let store = OrderStore::with_runtime(db.clone(), bus.clone());

        // Insert a terminal order: emits OrderUpdate and persists to SQLite.
        let o = sample_order("cloid-1", OrderStatus::Filled, 1_700_000_000_000);
        store.insert(o);
        match rx.try_recv() {
            Ok(AppEvent::OrderUpdate(ev)) => assert_eq!(ev.client_order_id, "cloid-1"),
            other => panic!("expected OrderUpdate, got {other:?}"),
        }

        // Reopen a fresh store: hydrates persisted terminal order from SQLite.
        let store2 = OrderStore::with_runtime(db.clone(), bus.clone());
        assert!(store2.get("cloid-1").is_some());

        // Insert 505 terminal orders into a plain store and verify RAM cap at 500.
        let capped = OrderStore::new();
        for i in 0..505 {
            capped.insert(sample_order(
                &format!("t-{i}"),
                OrderStatus::Canceled,
                1_000 + i as i64,
            ));
        }
        assert_eq!(capped.list().len(), MAX_TERMINAL_ORDERS);
        assert!(capped.get("t-0").is_none(), "oldest terminal order evicted");
        assert!(capped.get("t-504").is_some(), "newest terminal order kept");

        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn terminal_orders_are_immutable_and_fills_evict_with_orders() {
        let store = OrderStore::new();
        let filled = sample_order("ord-1", OrderStatus::Filled, 100);
        store.insert(filled);
        // Attempt to overwrite terminal Filled with Open via insert or apply_query -> ignored.
        let open_again = sample_order("ord-1", OrderStatus::Open, 200);
        store.insert(open_again.clone());
        assert_eq!(store.get("ord-1").unwrap().status, OrderStatus::Filled);
        let res = store.apply_query(&open_again);
        assert_eq!(res.status, OrderStatus::Filled);

        // Monotonic cumulative fill qty across snapshots.
        assert_eq!(store.note_applied_cum_fill("acc-1", "oid-x", 0.4), 0.4);
        assert_eq!(store.note_applied_cum_fill("acc-1", "oid-x", 0.4), 0.0);
        assert!((store.note_applied_cum_fill("acc-1", "oid-x", 1.0) - 0.6).abs() < 1e-12);
        store.note_snapshot("acc-1", Instant::now());
        // H2: `applied_cum_fills` watermark (1.0) survives `note_snapshot` so
        // pre-snapshot volume is never double-counted, while post-snapshot
        // fills only return their incremental delta.
        assert_eq!(store.note_applied_cum_fill("acc-1", "oid-x", 0.2), 0.0);
        assert!((store.note_applied_cum_fill("acc-1", "oid-x", 1.5) - 0.5).abs() < 1e-12);

        // Eviction also removes associated fills.
        let capped = OrderStore::new();
        for i in 0..505 {
            let cloid = format!("e-{i}");
            let _ = capped.notifier_for(&cloid);
            capped.note_applied_cum_fill("acc-1", &cloid, 0.1);
            capped.record_fills(
                &cloid,
                vec![crate::core::types::TradeInfo {
                    trade_id: format!("tr-{i}"),
                    order_id: format!("oid-{i}"),
                    client_order_id: cloid.clone(),
                    timestamp: 1_000 + i as i64,
                    ..mk_trade()
                }],
            );
            capped.insert(sample_order(&cloid, OrderStatus::Filled, 1_000 + i as i64));
        }
        assert_eq!(capped.list_fills().len(), MAX_TERMINAL_ORDERS);
        assert!(
            capped.ephemeral.lock().unwrap().order_notifiers.len() <= MAX_TERMINAL_ORDERS,
            "order_notifiers must be bounded by MAX_TERMINAL_ORDERS"
        );
        assert!(
            capped.fills.read().unwrap().watermarks.len() <= MAX_TERMINAL_ORDERS,
            "fill_watermarks must be bounded by MAX_TERMINAL_ORDERS"
        );
    }

    #[test]
    fn synthetic_fill_records_and_upgrades_cleanly_on_real_ws_fill() {
        let store = OrderStore::new();
        let synth = TradeInfo {
            trade_id: "local:oid-1".to_string(),
            exchange_id: "arcus".to_string(),
            order_id: "oid-1".to_string(),
            client_order_id: "cloid-1".to_string(),
            symbol: "SNDK-USD".to_string(),
            price: 92.19,
            quantity: 0.7259,
            fee: None,
            fee_currency: None,
            timestamp: 1000,
            ..mk_trade()
        };
        store.record_synthetic_fill("cloid-1", synth.clone());
        assert_eq!(store.list_fills().len(), 1);
        assert_eq!(store.list_fills()[0].trade_id, "local:oid-1");

        // Real exchange fill replaces the synthetic placeholder without duplicating.
        let real = TradeInfo {
            trade_id: "998877".to_string(),
            fee: Some(0.02),
            fee_currency: Some("USDC".to_string()),
            ..synth.clone()
        };
        store.append_fills("cloid-1", vec![real]);
        let fills = store.list_fills();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].trade_id, "998877");

        // Late synthetic fill cannot overwrite real exchange fills.
        store.record_synthetic_fill("cloid-1", synth);
        let fills = store.list_fills();
        assert_eq!(fills.len(), 1);
        assert_eq!(fills[0].trade_id, "998877");
    }

    #[test]
    fn terminal_eviction_queue_preserves_fifo_order_open_orders_and_immutability() {
        let store = OrderStore::new();
        // Keep several open orders in RAM alongside terminal churn.
        for i in 0..5 {
            store.insert(sample_order(&format!("open-{i}"), OrderStatus::Open, i as i64));
        }

        // Transition an open order via apply_query into terminal first so it is the
        // oldest terminal order in the FIFO queue.
        store.insert(sample_order("first-term", OrderStatus::Open, 10));
        let queried_fill = sample_order("first-term", OrderStatus::Filled, 20);
        store.apply_query(&queried_fill);

        // Repeated insert / apply_query on an already-terminal order must be ignored
        // and must not push duplicate entries into `terminal_queue`.
        store.insert(sample_order("first-term", OrderStatus::Canceled, 30));
        store.apply_query(&sample_order("first-term", OrderStatus::Open, 40));
        assert_eq!(
            store.get("first-term").expect("present").status,
            OrderStatus::Filled
        );
        assert_eq!(
            crate::core::util::read_recover(&store.core).terminal_queue.len(),
            1
        );

        // Push MAX_TERMINAL_ORDERS more terminal orders (total 501) -> evicts `first-term`.
        for i in 0..MAX_TERMINAL_ORDERS {
            let cloid = format!("term-{i}");
            if i % 2 == 0 {
                store.insert(sample_order(&cloid, OrderStatus::Filled, 100 + i as i64));
            } else {
                store.apply_query(&sample_order(&cloid, OrderStatus::Canceled, 100 + i as i64));
            }
        }

        assert!(
            store.get("first-term").is_none(),
            "oldest terminal order must be evicted first"
        );
        assert!(
            store.get_by_account_oid("acc-1", "oid-first-term").is_none(),
            "evicted order oid index must be cleaned up"
        );
        assert!(
            store.get("term-0").is_some(),
            "second-oldest terminal order must still be retained"
        );
        assert!(
            store.get(&format!("term-{}", MAX_TERMINAL_ORDERS - 1)).is_some(),
            "newest terminal order must be retained"
        );
        for i in 0..5 {
            assert!(
                store.get(&format!("open-{i}")).is_some(),
                "non-terminal open order open-{i} must never be evicted"
            );
        }
        assert_eq!(
            crate::core::util::read_recover(&store.core).terminal_queue.len(),
            MAX_TERMINAL_ORDERS
        );
        assert_eq!(
            store.terminal_count.load(std::sync::atomic::Ordering::Acquire),
            MAX_TERMINAL_ORDERS
        );
    }

    #[test]
    fn record_and_append_fills_backfill_vwap_and_emit_order_update() {
        let bus = EventBus::new(64);
        let mut rx = bus.subscribe();
        let store = OrderStore {
            bus: Some(bus.clone()),
            ..OrderStore::new()
        };

        // Insert Filled order with average_fill_price = None.
        let mut ord = sample_order("cloid-vwap", OrderStatus::Filled, 1_000);
        ord.filled_quantity = 1.0;
        ord.remaining_quantity = 0.0;
        ord.average_fill_price = None;
        store.insert(ord);
        let _ = rx.try_recv(); // drain initial insert event

        // record_fills with 2 real fills: 0.25 @ 100.0 + 0.75 @ 200.0 => VWAP = 175.0
        let mk_fill = |tid: &str, px: f64, qty: f64| TradeInfo {
            trade_id: tid.to_string(),
            order_id: "oid-cloid-vwap".into(),
            client_order_id: "cloid-vwap".into(),
            price: px,
            quantity: qty,
            fee: Some(0.01),
            timestamp: 1_001,
            ..mk_trade()
        };
        store.record_fills(
            "cloid-vwap",
            vec![
                mk_fill("t1", 100.0, 0.25),
                mk_fill("t2", 200.0, 0.75),
                mk_fill("t-bad", f64::NAN, 1.0),
                mk_fill("t-zero", 0.0, 1.0),
            ],
        );
        let got = store.get("cloid-vwap").expect("present");
        assert!((got.average_fill_price.expect("vwap") - 175.0).abs() < 1e-12);
        match rx.try_recv() {
            Ok(AppEvent::OrderUpdate(ev)) => {
                assert_eq!(ev.client_order_id, "cloid-vwap");
                assert!((ev.average_fill_price.expect("vwap") - 175.0).abs() < 1e-12);
            }
            other => panic!("expected OrderUpdate with backfilled VWAP, got {other:?}"),
        }

        // append_fills with another real fill: +1.0 @ 300.0 => (175 + 300) / 2 = 237.5
        store.append_fills("cloid-vwap", vec![mk_fill("t3", 300.0, 1.0)]);
        let got2 = store.get("cloid-vwap").expect("present");
        assert!((got2.average_fill_price.expect("vwap") - 237.5).abs() < 1e-12);
        match rx.try_recv() {
            Ok(AppEvent::OrderUpdate(ev)) => {
                assert!((ev.average_fill_price.expect("vwap") - 237.5).abs() < 1e-12);
            }
            other => panic!("expected OrderUpdate after append_fills, got {other:?}"),
        }
    }

    #[test]
    fn apply_query_preserves_average_fill_price_even_when_filled_advances() {
        let store = OrderStore::new();
        let mut stored = sample_order("cloid-keep-vwap", OrderStatus::PartiallyFilled, 1_000);
        stored.filled_quantity = 0.5;
        stored.remaining_quantity = 0.5;
        stored.average_fill_price = Some(91_234.5);
        store.insert(stored);

        // REST query reports Filled(1.0) with average_fill_price: None -> must preserve 91_234.5.
        let mut queried = sample_order("cloid-keep-vwap", OrderStatus::Filled, 1_100);
        queried.filled_quantity = 1.0;
        queried.remaining_quantity = 0.0;
        queried.average_fill_price = None;
        let merged = store.apply_query(&queried);
        assert_eq!(merged.status, OrderStatus::Filled);
        assert_eq!(merged.average_fill_price, Some(91_234.5));
    }

    #[test]
    fn unified_fill_dedup_ioc_sweep_hex_id_snapshot_and_migration() {
        let store = OrderStore::new();
        let cloid = "0x11223344556677889900aabbccddeeff";
        let hex_oid = "0xdeadbeef00001234";

        // 1) Initial cumulative fill recorded under cloid before order_id binds.
        assert!((store.note_applied_cum_fill("acc-1", cloid, 0.3) - 0.3).abs() < 1e-12);

        // 2) Order binds order_id via apply_query -> migrates watermark from cloid to hex_oid.
        let mut ord = sample_order(cloid, OrderStatus::PartiallyFilled, 1_000);
        ord.order_id = hex_oid.to_string();
        ord.filled_quantity = 0.3;
        store.apply_query(&ord);

        // 3) Interleaved snapshot must NOT clear fill_watermarks.
        store.note_snapshot("acc-1", Instant::now());

        // 4) WS delivers multi-fill IOC sweep: first 0.3 already accounted for, next 0.4 + 0.3 apply once.
        assert_eq!(store.note_applied_trade_fill("acc-1", hex_oid, "t1", 0.3), 0.0);
        assert!((store.note_applied_trade_fill("acc-1", hex_oid, "t2", 0.4) - 0.4).abs() < 1e-12);
        // Replay of t2 must yield 0.0.
        assert_eq!(store.note_applied_trade_fill("acc-1", hex_oid, "t2", 0.4), 0.0);
        assert!((store.note_applied_trade_fill("acc-1", hex_oid, "t3", 0.3) - 0.3).abs() < 1e-12);

        // 5) Final HTTP/REST cumulative 1.0 yields 0.0 (already fully applied).
        assert_eq!(store.note_applied_cum_fill("acc-1", hex_oid, 1.0), 0.0);
    }

    #[test]
    fn in_flight_guard_marks_and_clears_on_drop() {
        let store = OrderStore::new();
        assert!(!store.is_in_flight("cloid-fly"));
        {
            let _g = store.mark_in_flight("cloid-fly".to_string());
            assert!(store.is_in_flight("cloid-fly"));
        }
        assert!(!store.is_in_flight("cloid-fly"));
    }

    #[test]
    fn insert_preserves_ws_backfilled_vwap_when_filled_has_none() {
        let store = OrderStore::new();
        let submitted = sample_order("cloid-vwap-survive", OrderStatus::Submitted, 1_000);
        store.insert(submitted);

        store.append_fills(
            "cloid-vwap-survive",
            vec![
                TradeInfo {
                    trade_id: "ws-1".into(),
                    order_id: "oid-1".into(),
                    client_order_id: "cloid-vwap-survive".into(),
                    price: 91_000.0,
                    quantity: 0.25,
                    fee: None,
                    fee_currency: None,
                    timestamp: 1_001,
                    ..mk_trade()
                },
                TradeInfo {
                    trade_id: "ws-2".into(),
                    order_id: "oid-1".into(),
                    client_order_id: "cloid-vwap-survive".into(),
                    price: 91_400.0,
                    quantity: 0.75,
                    fee: None,
                    fee_currency: None,
                    timestamp: 1_002,
                    ..mk_trade()
                },
            ],
        );
        // Expected VWAP: 0.25 * 91000 + 0.75 * 91400 = 91300.0.
        assert!((store.real_fill_vwap("cloid-vwap-survive").expect("vwap") - 91_300.0).abs() < 1e-12);
        assert!(
            (store
                .get("cloid-vwap-survive")
                .expect("submitted")
                .average_fill_price
                .expect("backfilled")
                - 91_300.0)
                .abs()
                < 1e-12
        );

        let mut filled = sample_order("cloid-vwap-survive", OrderStatus::Filled, 1_005);
        filled.filled_quantity = 1.0;
        filled.remaining_quantity = 0.0;
        filled.average_fill_price = None;
        store.insert(filled);

        let stored = store.get("cloid-vwap-survive").expect("filled");
        assert_eq!(stored.status, OrderStatus::Filled);
        assert!((stored.average_fill_price.expect("preserved vwap") - 91_300.0).abs() < 1e-12);
    }

    #[test]
    fn insert_does_not_regress_partially_filled_or_filled_quantity() {
        let store = OrderStore::new();
        let mut partial = sample_order("cloid-pf", OrderStatus::PartiallyFilled, 1_000);
        partial.quantity = 1.0;
        partial.filled_quantity = 0.4;
        partial.remaining_quantity = 0.6;
        partial.average_fill_price = Some(90_500.0);
        store.insert(partial);

        // Stale Open / Submitted / Unresolved with lower filled_quantity must not regress.
        for stale_status in [
            OrderStatus::Open,
            OrderStatus::Submitted,
            OrderStatus::Unresolved,
        ] {
            let mut stale = sample_order("cloid-pf", stale_status, 1_010);
            stale.quantity = 1.0;
            stale.filled_quantity = 0.0;
            stale.remaining_quantity = 1.0;
            stale.average_fill_price = None;
            store.insert(stale);

            let cur = store.get("cloid-pf").expect("present");
            assert_eq!(cur.status, OrderStatus::PartiallyFilled);
            assert!((cur.filled_quantity - 0.4).abs() < 1e-12);
            assert!((cur.remaining_quantity - 0.6).abs() < 1e-12);
            assert_eq!(cur.average_fill_price, Some(90_500.0));
        }

        // Terminal Filled still advances cleanly.
        let mut filled = sample_order("cloid-pf", OrderStatus::Filled, 1_020);
        filled.quantity = 1.0;
        filled.filled_quantity = 1.0;
        filled.remaining_quantity = 0.0;
        filled.average_fill_price = Some(90_600.0);
        store.insert(filled);
        let done = store.get("cloid-pf").expect("filled");
        assert_eq!(done.status, OrderStatus::Filled);
        assert!((done.filled_quantity - 1.0).abs() < 1e-12);
        assert_eq!(done.average_fill_price, Some(90_600.0));
    }

    #[test]
    fn apply_query_preserves_order_id_and_price_when_omitted() {
        let store = OrderStore::new();
        let mut stored = sample_order("cloid-keep-id-px", OrderStatus::Open, 1_000);
        stored.order_id = "oid-original-42".to_string();
        stored.price = Some(91_500.0);
        store.insert(stored);

        let mut queried = sample_order("cloid-keep-id-px", OrderStatus::Filled, 1_100);
        queried.order_id = String::new();
        queried.price = None;
        queried.filled_quantity = 0.1;
        queried.remaining_quantity = 0.0;
        let merged = store.apply_query(&queried);

        assert_eq!(merged.status, OrderStatus::Filled);
        assert_eq!(merged.order_id, "oid-original-42");
        assert_eq!(merged.price, Some(91_500.0));
        let fetched = store.get("cloid-keep-id-px").expect("stored");
        assert_eq!(fetched.order_id, "oid-original-42");
        assert_eq!(fetched.price, Some(91_500.0));
    }

    #[test]
    fn has_active_for_account_and_remove_account_purge_all_state() {
        let store = OrderStore::new();

        // Seed acc-1 with an active order, a terminal order, fills, snapshot, watermark, and strikes.
        let active1 = sample_order("cloid-a1-open", OrderStatus::Open, 1_000);
        let term1 = sample_order("cloid-a1-term", OrderStatus::Filled, 1_001);
        store.insert(active1);
        store.insert(term1);
        store.record_fills(
            "cloid-a1-term",
            vec![crate::core::types::TradeInfo {
                trade_id: "tr-a1".into(),
                order_id: "oid-cloid-a1-term".into(),
                client_order_id: "cloid-a1-term".into(),
                fee: None,
                fee_currency: None,
                timestamp: 1_001,
                ..mk_trade()
            }],
        );
        store.note_snapshot("acc-1", Instant::now());
        store.note_applied_cum_fill("acc-1", "oid-cloid-a1-term", 0.1);
        store.unknown_oid_strike("cloid-a1-open", 1_002);

        // Seed acc-2 to verify strict account isolation.
        let mut active2 = sample_order("cloid-a2-open", OrderStatus::Open, 1_003);
        active2.account_id = "acc-2".to_string();
        let mut term2 = sample_order("cloid-a2-term", OrderStatus::Filled, 1_004);
        term2.account_id = "acc-2".to_string();
        store.insert(active2);
        store.insert(term2);
        store.note_snapshot("acc-2", Instant::now());
        store.note_applied_cum_fill("acc-2", "oid-cloid-a2-term", 0.2);

        assert!(store.has_active_for_account("acc-1"));
        assert!(store.has_active_for_account("acc-2"));
        assert!(!store.has_active_for_account("acc-missing"));

        store.remove_account("acc-1");

        assert!(!store.has_active_for_account("acc-1"));
        assert!(store.get("cloid-a1-open").is_none());
        assert!(store.get("cloid-a1-term").is_none());
        assert!(store.get_by_account_oid("acc-1", "oid-cloid-a1-open").is_none());
        assert!(store.list_fills().iter().all(|f| f.account_id != "acc-1"));
        assert!(!crate::core::util::lock_recover(&store.ephemeral)
            .last_snapshot_at
            .contains_key("acc-1"));
        assert!(crate::core::util::read_recover(&store.fills).watermarks
            .keys()
            .all(|(acc, _)| acc != "acc-1"));
        assert!(!crate::core::util::lock_recover(&store.ephemeral)
            .unresolved_attempts
            .contains_key("cloid-a1-open"));
        assert_eq!(
            crate::core::util::read_recover(&store.core).terminal_queue.len(),
            1
        );
        assert_eq!(
            store.terminal_count.load(std::sync::atomic::Ordering::Acquire),
            1
        );

        // acc-2 remains completely intact.
        assert!(store.has_active_for_account("acc-2"));
        assert!(store.get("cloid-a2-open").is_some());
        assert!(store.get("cloid-a2-term").is_some());
    }

    #[test]
    fn terminal_insert_preserves_partially_filled_quantity_and_vwap() {
        let store = OrderStore::new();
        let mut partial = sample_order("cloid-term-pf", OrderStatus::PartiallyFilled, 1_000);
        partial.quantity = 1.0;
        partial.filled_quantity = 0.4;
        partial.remaining_quantity = 0.6;
        partial.average_fill_price = Some(90_500.0);
        store.insert(partial);

        // Terminal Canceled with stale filled_quantity = 0.0 must keep terminal status
        // while preserving the higher filled_quantity, remaining_quantity, and VWAP.
        let mut canceled = sample_order("cloid-term-pf", OrderStatus::Canceled, 1_010);
        canceled.quantity = 1.0;
        canceled.filled_quantity = 0.0;
        canceled.remaining_quantity = 1.0;
        canceled.average_fill_price = None;
        store.insert(canceled);

        let stored = store.get("cloid-term-pf").expect("stored");
        assert_eq!(stored.status, OrderStatus::Canceled);
        assert!((stored.filled_quantity - 0.4).abs() < 1e-12);
        assert!((stored.remaining_quantity - 0.6).abs() < 1e-12);
        assert_eq!(stored.average_fill_price, Some(90_500.0));
    }

    #[test]
    fn apply_query_preserves_stored_account_id_and_exchange_id() {
        let store = OrderStore::new();
        let mut stored = sample_order("cloid-owner-guard", OrderStatus::Open, 1_000);
        stored.account_id = "acc-owner".to_string();
        stored.exchange_id = "hyperliquid".to_string();
        store.insert(stored);

        let mut foreign_query = sample_order("cloid-owner-guard", OrderStatus::Filled, 1_050);
        foreign_query.account_id = "acc-foreign".to_string();
        foreign_query.exchange_id = "lighter".to_string();
        foreign_query.filled_quantity = 0.1;
        foreign_query.remaining_quantity = 0.0;

        // W2-1 + A3-2: Non-empty foreign account_id must not mutate the stored order
        // and must return the caller's own queried order instead of leaking the foreign owner's record.
        let returned = store.apply_query(&foreign_query);
        assert_eq!(returned.status, OrderStatus::Filled);
        assert_eq!(returned.account_id, "acc-foreign");
        assert_eq!(returned.exchange_id, "lighter");
        let untouched = store
            .get_for_account("acc-owner", "cloid-owner-guard")
            .expect("owner order untouched");
        assert_eq!(untouched.status, OrderStatus::Open);
        assert_eq!(untouched.account_id, "acc-owner");
        assert_eq!(untouched.exchange_id, "hyperliquid");

        // Metadata-less query (empty account_id) merges status while preserving stored owner/exchange.
        let mut anon_query = foreign_query.clone();
        anon_query.account_id = String::new();
        anon_query.exchange_id = String::new();
        let merged = store.apply_query(&anon_query);
        assert_eq!(merged.status, OrderStatus::Filled);
        assert_eq!(merged.account_id, "acc-owner");
        assert_eq!(merged.exchange_id, "hyperliquid");

        let persisted = store.get("cloid-owner-guard").expect("persisted");
        assert_eq!(persisted.status, OrderStatus::Filled);
        assert_eq!(persisted.account_id, "acc-owner");
        assert_eq!(persisted.exchange_id, "hyperliquid");
    }

    #[test]
    fn has_unresolved_duplicate_blocks_pending_submitted_and_in_flight_allows_open() {
        let store = OrderStore::new();

        // Resting Open / PartiallyFilled orders must NOT block new submissions.
        let open_ord = sample_order("cloid-open", OrderStatus::Open, 1_000);
        store.insert(open_ord);
        let mut pf_ord = sample_order("cloid-pf-allow", OrderStatus::PartiallyFilled, 1_001);
        pf_ord.side = "sell".to_string();
        store.insert(pf_ord);

        assert!(store
            .has_unresolved_duplicate(&DuplicateOrderQuery {
                account_id: "acc-1",
                symbol: "BTC",
                side: "buy",
                reduce_only: false,
                order_type: "limit",
                qty: 0.1,
                price: 90_000.0,
                tpsl: None,
                trigger_px: None,
            })
            .is_none());
        assert!(store
            .has_unresolved_duplicate(&DuplicateOrderQuery {
                account_id: "acc-1",
                symbol: "BTC",
                side: "sell",
                reduce_only: false,
                order_type: "limit",
                qty: 0.1,
                price: 90_000.0,
                tpsl: None,
                trigger_px: None,
            })
            .is_none());

        // While marked in-flight, even an Open order blocks concurrent duplicate submission.
        {
            let _guard = store.mark_in_flight("cloid-open".to_string());
            assert_eq!(
                store
                    .has_unresolved_duplicate(&DuplicateOrderQuery {
                        account_id: "acc-1",
                        symbol: "BTC",
                        side: "buy",
                        reduce_only: false,
                        order_type: "limit",
                        qty: 0.1,
                        price: 90_000.0,
                        tpsl: None,
                        trigger_px: None,
                    })
                    .as_deref(),
                Some("cloid-open")
            );
        }
        assert!(store
            .has_unresolved_duplicate(&DuplicateOrderQuery {
                account_id: "acc-1",
                symbol: "BTC",
                side: "buy",
                reduce_only: false,
                order_type: "limit",
                qty: 0.1,
                price: 90_000.0,
                tpsl: None,
                trigger_px: None,
            })
            .is_none());

        // Pending blocks exact match but not different reduce_only or order_type.
        let pending = sample_order("cloid-pending", OrderStatus::Pending, 1_002);
        store.insert(pending);
        assert_eq!(
            store
                .has_unresolved_duplicate(&DuplicateOrderQuery {
                    account_id: "acc-1",
                    symbol: "BTC",
                    side: "buy",
                    reduce_only: false,
                    order_type: "limit",
                    qty: 0.1,
                    price: 90_000.0,
                    tpsl: None,
                    trigger_px: None,
                })
                .as_deref(),
            Some("cloid-pending")
        );
        assert!(store
            .has_unresolved_duplicate(&DuplicateOrderQuery {
                account_id: "acc-1",
                symbol: "BTC",
                side: "buy",
                reduce_only: true,
                order_type: "limit",
                qty: 0.1,
                price: 90_000.0,
                tpsl: None,
                trigger_px: None,
            })
            .is_none());
        assert!(store
            .has_unresolved_duplicate(&DuplicateOrderQuery {
                account_id: "acc-1",
                symbol: "BTC",
                side: "buy",
                reduce_only: false,
                order_type: "ioc",
                qty: 0.1,
                price: 90_000.0,
                tpsl: None,
                trigger_px: None,
            })
            .is_none());

        // Submitted also blocks matching intent.
        let mut submitted = sample_order("cloid-submitted", OrderStatus::Submitted, 1_003);
        submitted.reduce_only = true;
        submitted.order_type = "ioc".to_string();
        store.insert(submitted);
        assert_eq!(
            store
                .has_unresolved_duplicate(&DuplicateOrderQuery {
                    account_id: "acc-1",
                    symbol: "BTC",
                    side: "buy",
                    reduce_only: true,
                    order_type: "ioc",
                    qty: 0.1,
                    price: 90_000.0,
                    tpsl: None,
                    trigger_px: None,
                })
                .as_deref(),
            Some("cloid-submitted")
        );
    }

    #[test]
    fn insert_and_apply_query_do_not_regress_open_to_pending_or_submitted() {
        let store = OrderStore::new();
        let open_ord = sample_order("cloid-open-guard", OrderStatus::Open, 2_000);
        store.insert(open_ord);

        let pending = sample_order("cloid-open-guard", OrderStatus::Pending, 2_001);
        store.insert(pending);
        assert_eq!(store.get("cloid-open-guard").unwrap().status, OrderStatus::Open);

        let submitted = sample_order("cloid-open-guard", OrderStatus::Submitted, 2_002);
        store.insert(submitted);
        assert_eq!(store.get("cloid-open-guard").unwrap().status, OrderStatus::Open);

        let q_pending = sample_order("cloid-open-guard", OrderStatus::Pending, 2_003);
        assert_eq!(store.apply_query(&q_pending).status, OrderStatus::Open);
        assert_eq!(store.get("cloid-open-guard").unwrap().status, OrderStatus::Open);

        let q_submitted = sample_order("cloid-open-guard", OrderStatus::Submitted, 2_004);
        assert_eq!(store.apply_query(&q_submitted).status, OrderStatus::Open);
        assert_eq!(store.get("cloid-open-guard").unwrap().status, OrderStatus::Open);
    }

    #[test]
    fn merge_open_orders_namespaces_synthetic_keys_per_account() {
        let store = OrderStore::new();
        let mk_ext = |account_id: &str| crate::core::types::Order {
            order_id: "99999".to_string(),
            client_order_id: String::new(),
            exchange_id: "hyperliquid".to_string(),
            account_id: account_id.to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Open,
            price: Some(90_000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            ts: 3_000,
        };

        let (live_a, missing_a) = store.merge_open_orders("acc-a", &[mk_ext("acc-a")]);
        let (live_b, missing_b) = store.merge_open_orders("acc-b", &[mk_ext("acc-b")]);
        assert_eq!(live_a.len(), 1);
        assert_eq!(live_b.len(), 1);
        assert!(missing_a.is_empty() && missing_b.is_empty());
        assert_eq!(live_a[0].client_order_id, "acc-a:oid:99999");
        assert_eq!(live_b[0].client_order_id, "acc-b:oid:99999");
        assert_eq!(store.get("acc-a:oid:99999").unwrap().account_id, "acc-a");
        assert_eq!(store.get("acc-b:oid:99999").unwrap().account_id, "acc-b");
    }

    #[test]
    fn apply_query_backfills_terminal_avg_fill_price_and_preserves_flags() {
        let store = OrderStore::new();

        // Terminal order missing average_fill_price gets backfilled on valid positive finite price,
        // and is not overwritten once populated.
        let mut filled = sample_order("cloid-term-bf", OrderStatus::Filled, 4_000);
        filled.average_fill_price = None;
        store.insert(filled);

        let mut q_bad = sample_order("cloid-term-bf", OrderStatus::Filled, 4_001);
        q_bad.average_fill_price = Some(0.0);
        assert_eq!(store.apply_query(&q_bad).average_fill_price, None);

        let mut q_good = sample_order("cloid-term-bf", OrderStatus::Filled, 4_002);
        q_good.average_fill_price = Some(91_234.5);
        assert_eq!(store.apply_query(&q_good).average_fill_price, Some(91_234.5));
        assert_eq!(
            store.get("cloid-term-bf").unwrap().average_fill_price,
            Some(91_234.5)
        );

        let mut q_later = sample_order("cloid-term-bf", OrderStatus::Filled, 4_003);
        q_later.average_fill_price = Some(99_999.0);
        assert_eq!(store.apply_query(&q_later).average_fill_price, Some(91_234.5));

        // Non-terminal merge preserves reduce_only and is_position_tpsl via bitwise OR.
        let mut tpsl_ord = sample_order("cloid-flags", OrderStatus::Open, 4_010);
        tpsl_ord.reduce_only = true;
        tpsl_ord.is_position_tpsl = true;
        store.insert(tpsl_ord);

        let mut q_stripped = sample_order("cloid-flags", OrderStatus::Open, 4_011);
        q_stripped.reduce_only = false;
        q_stripped.is_position_tpsl = false;
        let merged = store.apply_query(&q_stripped);
        assert!(merged.reduce_only);
        assert!(merged.is_position_tpsl);
    }

    #[test]
    fn append_and_record_fills_preserve_both_sides_of_self_trade_in_same_bucket() {
        let store = OrderStore::new();
        let make = |side: &str| TradeInfo {
            trade_id: "self-999".into(),
            order_id: String::new(),
            client_order_id: String::new(),
            account_id: "acc-l".into(),
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
            side: side.into(),
            price: 100.0,
            quantity: 0.5,
            fee: Some(0.0),
            fee_currency: None,
            timestamp: 1000,
        };
        store.append_fills("", vec![make("sell"), make("buy")]);
        let fills = store.list_fills();
        assert_eq!(fills.len(), 2, "both self-trade sides must be kept in RAM");
        // Duplicate same (trade_id, side) is still deduplicated.
        store.record_fills("", vec![make("sell"), make("buy")]);
        assert_eq!(store.list_fills().len(), 2);
    }

    #[test]
    fn fill_cleanup_isolates_accounts_on_colliding_order_id() {
        let store = OrderStore::new();
        let shared_oid = "colliding-oid-77";

        let mk_fill = |tid: &str, acc: &str, cloid: &str| TradeInfo {
            trade_id: tid.to_string(),
            order_id: shared_oid.to_string(),
            client_order_id: cloid.to_string(),
            account_id: acc.to_string(),
            fee: None,
            fee_currency: None,
            timestamp: 1_000,
            ..mk_trade()
        };

        // 1) remove_account removes only acc-1 fills stored under bare shared_oid.
        let mut o1 = sample_order("cloid-acc1", OrderStatus::Filled, 1_000);
        o1.account_id = "acc-1".to_string();
        o1.order_id = shared_oid.to_string();
        store.insert(o1);
        store.record_fills(
            shared_oid,
            vec![
                mk_fill("tr-a1", "acc-1", "cloid-acc1"),
                mk_fill("tr-a2", "acc-2", "cloid-acc2"),
            ],
        );
        store.remove_account("acc-1");
        let remaining = store.list_fills();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].account_id, "acc-2");
        assert_eq!(remaining[0].trade_id, "tr-a2");

        // 2) evict_old_terminal_orders removes only the evicted account's fills under bare shared_oid.
        let capped = OrderStore::new();
        let mut oldest = sample_order("evict-0", OrderStatus::Filled, 100);
        oldest.account_id = "acc-1".to_string();
        oldest.order_id = shared_oid.to_string();
        capped.insert(oldest);
        capped.record_fills(
            shared_oid,
            vec![
                mk_fill("tr-ev-a1", "acc-1", "evict-0"),
                mk_fill("tr-ev-a2", "acc-2", "keep-a2"),
            ],
        );
        for i in 1..=MAX_TERMINAL_ORDERS {
            let mut term = sample_order(&format!("evict-{i}"), OrderStatus::Filled, 100 + i as i64);
            term.account_id = "acc-1".to_string();
            capped.insert(term);
        }
        assert!(capped.get("evict-0").is_none());
        let after_evict = capped.list_fills();
        assert_eq!(after_evict.len(), 1);
        assert_eq!(after_evict[0].account_id, "acc-2");
        assert_eq!(after_evict[0].trade_id, "tr-ev-a2");
    }

    #[test]
    fn insert_and_apply_query_do_not_regress_open_to_unresolved() {
        let store = OrderStore::new();
        store.insert(sample_order("cloid-open-unres", OrderStatus::Open, 5_000));

        store.insert(sample_order("cloid-open-unres", OrderStatus::Unresolved, 5_001));
        assert_eq!(store.get("cloid-open-unres").unwrap().status, OrderStatus::Open);

        let q_unres = sample_order("cloid-open-unres", OrderStatus::Unresolved, 5_002);
        assert_eq!(store.apply_query(&q_unres).status, OrderStatus::Open);
        assert_eq!(store.get("cloid-open-unres").unwrap().status, OrderStatus::Open);
    }

    #[test]
    fn apply_query_does_not_regress_partially_filled_to_unresolved() {
        let store = OrderStore::new();
        let mut partial = sample_order("cloid-partial-unres", OrderStatus::PartiallyFilled, 5_100);
        partial.quantity = 1.0;
        partial.filled_quantity = 0.4;
        partial.remaining_quantity = 0.6;
        store.insert(partial);

        let mut q_unres = sample_order("cloid-partial-unres", OrderStatus::Unresolved, 5_101);
        q_unres.quantity = 1.0;
        q_unres.filled_quantity = 0.0;
        q_unres.remaining_quantity = 1.0;

        let merged = store.apply_query(&q_unres);
        assert_eq!(merged.status, OrderStatus::PartiallyFilled);
        assert!((merged.filled_quantity - 0.4).abs() < 1e-12);
        assert!((merged.remaining_quantity - 0.6).abs() < 1e-12);

        let stored = store.get("cloid-partial-unres").unwrap();
        assert_eq!(stored.status, OrderStatus::PartiallyFilled);
        assert!((stored.filled_quantity - 0.4).abs() < 1e-12);
        assert!((stored.remaining_quantity - 0.6).abs() < 1e-12);
    }

    #[test]
    fn merge_open_orders_updates_price_quantity_and_remaining() {
        let store = OrderStore::new();
        let mut stored = sample_order("cloid-mod", OrderStatus::PartiallyFilled, 6_000);
        stored.order_id = "oid-mod-1".to_string();
        stored.price = Some(90_000.0);
        stored.quantity = 1.0;
        stored.filled_quantity = 0.2;
        stored.remaining_quantity = 0.8;
        store.insert(stored);

        let ext = crate::core::types::Order {
            order_id: "oid-mod-1".to_string(),
            client_order_id: "cloid-mod".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Open,
            price: Some(91_500.0),
            quantity: 0.7,
            filled_quantity: 0.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            ts: 6_010,
        };
        let (live, _) = store.merge_open_orders("acc-1", &[ext]);
        assert_eq!(live.len(), 1);
        let cur = store.get("cloid-mod").expect("stored");
        assert_eq!(cur.status, OrderStatus::PartiallyFilled);
        assert_eq!(cur.price, Some(91_500.0));
        assert!((cur.quantity - 0.7).abs() < 1e-12);
        assert!((cur.remaining_quantity - 0.5).abs() < 1e-12);
    }

    #[test]
    fn has_unresolved_duplicate_matches_when_price_is_none() {
        let store = OrderStore::new();
        let mut mkt = sample_order("cloid-mkt-unres", OrderStatus::Unresolved, 7_000);
        mkt.order_type = "market".to_string();
        mkt.price = None;
        store.insert(mkt);

        assert_eq!(
            store
                .has_unresolved_duplicate(&DuplicateOrderQuery {
                    account_id: "acc-1",
                    symbol: "BTC",
                    side: "buy",
                    reduce_only: false,
                    order_type: "market",
                    qty: 0.1,
                    price: 90_000.0,
                    tpsl: None,
                    trigger_px: None,
                })
                .as_deref(),
            Some("cloid-mkt-unres")
        );
    }
}

#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use std::collections::HashSet;

    use crate::core::types::{OrderInfo, OrderStatus};

    use super::{OrderStore, MAX_FILL_WATERMARKS, MAX_TERMINAL_ORDERS};

    fn prop_order(cloid: &str, status: OrderStatus, ts: i64) -> OrderInfo {
        OrderInfo {
            order_id: format!("oid-{cloid}"),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(90_000.0),
            quantity: 0.1,
            filled_quantity: if status == OrderStatus::Filled { 0.1 } else { 0.0 },
            remaining_quantity: if status == OrderStatus::Filled { 0.0 } else { 0.1 },
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: ts,
            updated_at: ts,
            reduce_only: false,
            is_position_tpsl: false,
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]

        #[test]
        fn prop_fill_watermarks_never_exceeds_cap_without_snapshots(
            fills in prop::collection::vec((1u64..100_000, 1u32..1000, 0u32..10_000), 1..=3000),
        ) {
            let store = OrderStore::new();
            for (oid, sz_milli, tid) in fills {
                let sz = f64::from(sz_milli) * 0.001;
                let order_key = format!("0x{oid:016x}");
                let trade_key = format!("t-{tid}");
                let _ = store.note_applied_trade_fill("acc-1", &order_key, &trade_key, sz);
                let len = crate::core::util::read_recover(&store.fills).watermarks.len();
                prop_assert!(
                    len <= MAX_FILL_WATERMARKS,
                    "fill_watermarks len {len} exceeded cap {MAX_FILL_WATERMARKS}"
                );
            }
        }

        #[test]
        fn prop_unified_fill_dedup_oracle_multi_fill_hex_and_snapshots(
            events in prop::collection::vec(
                (0u8..3, 0u8..4, 1u32..500, any::<bool>()),
                1..=80,
            ),
        ) {
            use std::collections::HashMap;
            let store = OrderStore::new();
            let order_key = "0xdeadbeefcafebabe0011223344556677";
            let mut seen_trades: HashMap<String, f64> = HashMap::new();
            let mut max_cum: f64 = 0.0;
            let mut applied_total: f64 = 0.0;
            let mut running_cum: f64 = 0.0;

            for (kind, tid_idx, qty_milli, snap_after) in events {
                let qty = f64::from(qty_milli) * 0.001;
                match kind {
                    0 => {
                        let trade_key = format!("tr-{tid_idx}");
                        let d = store.note_applied_trade_fill("acc-1", order_key, &trade_key, qty);
                        prop_assert!(d >= 0.0);
                        seen_trades.entry(trade_key).or_insert(qty);
                        applied_total += d;
                    }
                    1 => {
                        running_cum += qty;
                        let d = store.note_applied_cum_fill("acc-1", order_key, running_cum);
                        prop_assert!(d >= 0.0);
                        if running_cum > max_cum {
                            max_cum = running_cum;
                        }
                        applied_total += d;
                    }
                    _ => {
                        // Replay a lower or equal cumulative value — must produce 0 delta.
                        let d = store.note_applied_cum_fill("acc-1", order_key, max_cum * 0.5);
                        prop_assert_eq!(d, 0.0);
                    }
                }
                if snap_after {
                    store.note_snapshot("acc-1", std::time::Instant::now());
                }
                let unique_trade_sum: f64 = seen_trades.values().sum();
                let oracle_total = unique_trade_sum.max(max_cum);
                prop_assert!(
                    (applied_total - oracle_total).abs() <= 1e-6,
                    "applied_total={applied_total} != oracle_total={oracle_total}"
                );
            }
        }

        #[test]
        fn prop_terminal_eviction_queue_stays_bounded_and_preserves_open_orders(
            ops in prop::collection::vec((0u16..700, 0u8..5, any::<bool>()), 1..=900),
        ) {
            let store = OrderStore::new();
            let mut ever_terminal: HashSet<String> = HashSet::new();
            let mut active_non_terminal: HashSet<String> = HashSet::new();

            for (step, (id, status_idx, use_query)) in ops.into_iter().enumerate() {
                let cloid = format!("p-{id}");
                let status = match status_idx {
                    0 => OrderStatus::Open,
                    1 => OrderStatus::PartiallyFilled,
                    2 => OrderStatus::Filled,
                    3 => OrderStatus::Canceled,
                    _ => OrderStatus::Rejected,
                };
                let order = prop_order(&cloid, status, 1_000 + step as i64);
                if use_query {
                    let _ = store.apply_query(&order);
                } else {
                    store.insert(order);
                }

                if status.is_terminal() {
                    ever_terminal.insert(cloid.clone());
                    active_non_terminal.remove(&cloid);
                } else if !ever_terminal.contains(&cloid) {
                    active_non_terminal.insert(cloid.clone());
                }

                // Terminal immutability: if a previously-terminal order is still in RAM,
                // it must still have a terminal status.
                if let Some(cur) = store.get(&cloid) {
                    if ever_terminal.contains(&cloid) {
                        prop_assert!(
                            cur.status.is_terminal(),
                            "terminal order {cloid} regressed to {:?}",
                            cur.status
                        );
                    }
                }
            }

            let all = store.list();
            let actual_terminal = all.iter().filter(|o| o.status.is_terminal()).count();
            let queue_len = crate::core::util::read_recover(&store.core).terminal_queue.len();
            let atomic_count = store
                .terminal_count
                .load(std::sync::atomic::Ordering::Acquire);

            prop_assert!(
                actual_terminal <= MAX_TERMINAL_ORDERS,
                "terminal count {actual_terminal} exceeded cap {MAX_TERMINAL_ORDERS}"
            );
            prop_assert_eq!(queue_len, actual_terminal);
            prop_assert_eq!(atomic_count, actual_terminal);
            for open_cloid in active_non_terminal {
                prop_assert!(
                    store.get(&open_cloid).is_some(),
                    "open order {open_cloid} was unexpectedly evicted"
                );
            }
        }
    }

    #[test]
    fn has_any_unresolved_for_origin_ignores_age() {
        let store = OrderStore::new();
        let make = |cloid: &str, origin: &str, status: OrderStatus| OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(90000.0),
            quantity: 0.01,
            filled_quantity: 0.0,
            remaining_quantity: 0.01,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            origin: origin.to_string(),
            created_at: 1_000,
            updated_at: 1_000,
        };
        store.insert(make("cloid-old-unres", "strategy:s1", OrderStatus::Unresolved));
        store.insert(make("cloid-other-open", "strategy:s2", OrderStatus::Open));

        assert!(store.has_any_unresolved_for_origin("strategy:s1"));
        assert!(!store.has_any_unresolved_for_origin("strategy:s2"));
        assert!(!store.has_any_unresolved_for_origin("strategy:missing"));
    }

    #[test]
    fn fail_if_still_submitted_cas_rejects_live_and_fresh_orders() {
        let store = OrderStore::new();
        let mut o = super::tests::sample_order("cloid-cas", OrderStatus::Submitted, 1_000);
        o.created_at = 1_000;
        store.insert(o.clone());

        // Too fresh (<= 15_000ms) -> rejected
        assert!(store
            .fail_if_still_submitted("cloid-cas", 16_000, 15_000, "stale".into())
            .is_none());

        // Advance to Open -> CAS must NOT overwrite live Open order
        let mut open = o.clone();
        open.status = OrderStatus::Open;
        open.updated_at = 2_000;
        store.insert(open);
        assert!(store
            .fail_if_still_submitted("cloid-cas", 30_000, 15_000, "stale".into())
            .is_none());
        assert_eq!(store.get("cloid-cas").unwrap().status, OrderStatus::Open);

        // Stale Submitted order -> CAS succeeds
        let mut o2 = super::tests::sample_order("cloid-cas-2", OrderStatus::Submitted, 1_000);
        o2.created_at = 1_000;
        store.insert(o2);
        let failed = store
            .fail_if_still_submitted("cloid-cas-2", 20_000, 15_000, "gone".into())
            .expect("stale submitted should fail");
        assert_eq!(failed.status, OrderStatus::Failed);
    }

    #[test]
    fn fill_watermark_resolves_cloid_and_oid_canonically_without_double_count() {
        let store = OrderStore::new();
        let mut o = super::tests::sample_order("cloid-wm", OrderStatus::Submitted, 1_000);
        o.account_id = "acc-1".into();
        o.order_id = String::new();
        store.insert(o.clone());

        // WS trade fill arrives under oid before binding
        assert!((store.note_applied_trade_fill("acc-1", "oid-99", "tid-1", 1.0) - 1.0).abs() < 1e-9);
        // Bind order_id
        o.order_id = "oid-99".into();
        o.status = OrderStatus::Open;
        store.insert(o);
        // REST cum fill using cloid resolves canonically to oid-99 -> 0.0 delta
        assert!((store.note_applied_cum_fill("acc-1", "cloid-wm", 1.0)).abs() < 1e-9);

        // Reverse direction: REST cum fill under cloid before oid binds, then WS trade fill under oid
        let mut o2 = super::tests::sample_order("cloid-wm-2", OrderStatus::Submitted, 1_000);
        o2.account_id = "acc-1".into();
        o2.order_id = String::new();
        store.insert(o2.clone());
        assert!((store.note_applied_cum_fill("acc-1", "cloid-wm-2", 2.0) - 2.0).abs() < 1e-9);
        o2.order_id = "oid-100".into();
        o2.status = OrderStatus::Open;
        store.insert(o2);
        assert!((store.note_applied_trade_fill("acc-1", "oid-100", "tid-2", 2.0)).abs() < 1e-9);
    }

    #[test]
    fn partial_overlap_alias_merge_preserves_disjoint_trade_volume() {
        let store = OrderStore::new();
        // cloid receives t1=0.3 and t2=0.4 before oid binding
        assert!((store.note_applied_trade_fill_with_alias("acc", "c1", None, "t1", 0.3) - 0.3).abs() < 1e-12);
        assert!((store.note_applied_trade_fill_with_alias("acc", "c1", None, "t2", 0.4) - 0.4).abs() < 1e-12);
        // oid receives overlapping t2=0.4 and new t3=0.5 before binding
        assert!((store.note_applied_trade_fill_with_alias("acc", "o1", None, "t2", 0.4) - 0.4).abs() < 1e-12);
        assert!((store.note_applied_trade_fill_with_alias("acc", "o1", None, "t3", 0.5) - 0.5).abs() < 1e-12);
        // Migrate c1 -> o1: union is {t1=0.3, t2=0.4, t3=0.5} = 1.2
        store.migrate_fill_watermark("acc", "c1", "o1");
        assert!(
            store.note_applied_cum_fill("acc", "o1", 1.2).abs() < 1e-12,
            "REST cum_qty=1.2 must yield 0 delta after partial-overlap alias merge"
        );
    }

    #[test]
    fn disjoint_partial_fills_across_unbound_alias_do_not_overcount() {
        let store = OrderStore::new();
        let acc = "lighter-acc";
        let d1 = store.note_applied_trade_fill(acc, "100", "tid-1", 10.0);
        assert!((d1 - 10.0).abs() < 1e-9);
        // Pre-binding cum_fill under cloid with alias moves tid-1 to "c1"
        let d2 = store.note_applied_cum_fill_with_alias(acc, "c1", Some("100"), 10.0);
        assert!(d2.abs() < 1e-9);
        // Second partial WS fill arrives under "100" before place_order binds "c1"<->"100"
        let d3 = store.note_applied_trade_fill(acc, "100", "tid-2", 13.06);
        assert!((d3 - 13.06).abs() < 1e-9);
        // Binding merges disjoint partial fills: 10.0 + 13.06 = 23.06
        store.migrate_fill_watermark(acc, "c1", "100");
        // Subsequent REST cum_fill = 23.06 must apply 0.0 (never re-applying 10.0 -> 33.06)
        let d4 = store.note_applied_cum_fill_with_alias(acc, "c1", Some("100"), 23.06);
        assert!(d4.abs() < 1e-9, "expected 0.0 delta, got {d4}");
    }

    #[test]
    fn lit_46_12_out_of_order_ws_trade_and_cloid_cum_fill_apply_once() {
        let store = OrderStore::new();
        // 1. Out-of-order WS trade fill arrives keyed by order_id BEFORE place_order binds order_id <-> cloid.
        let mut total_applied = store.note_applied_trade_fill_with_alias(
            "acc-lit",
            "lit-oid-42",
            Some("0xcloid-lit-42"),
            "tid-lit-1",
            23.06,
        );
        assert!((total_applied - 23.06).abs() < 1e-12);

        // 2. Duplicate WS trade fill before binding (even if keyed by cloid with oid as alias) must not double-count.
        total_applied += store.note_applied_trade_fill_with_alias(
            "acc-lit",
            "0xcloid-lit-42",
            Some("lit-oid-42"),
            "tid-lit-1",
            23.06,
        );
        assert!((total_applied - 23.06).abs() < 1e-12);

        // 3. REST/WS cum_fill keyed by cloid BEFORE binding, carrying oid alias, must not double-count.
        total_applied += store.note_applied_cum_fill_with_alias(
            "acc-lit",
            "0xcloid-lit-42",
            Some("lit-oid-42"),
            23.06,
        );
        assert!((total_applied - 23.06).abs() < 1e-12);

        // 4. place_order binds cloid <-> order_id in OrderStore.
        let mut o = super::tests::sample_order("0xcloid-lit-42", OrderStatus::Open, 1_000);
        o.account_id = "acc-lit".into();
        o.order_id = "lit-oid-42".into();
        store.insert(o);

        // 5. Post-binding REST/WS cum_fill keyed by cloid (no explicit alias) still yields 0.0 delta.
        total_applied += store.note_applied_cum_fill("acc-lit", "0xcloid-lit-42", 23.06);
        assert!(
            (total_applied - 23.06).abs() < 1e-12,
            "must apply 23.06 exactly once (never 46.12), got {total_applied}"
        );
    }

    #[test]
    fn fail_if_still_in_transitions_submitted_and_unresolved_only() {
        let store = OrderStore::new();
        let allowed = [OrderStatus::Submitted, OrderStatus::Unresolved];
        let now = crate::core::util::now_ms();

        // Submitted -> Failed succeeds (even with min_age_ms = 0 and fresh updated_at)
        let mut s = super::tests::sample_order("cloid-fisi-sub", OrderStatus::Submitted, now);
        s.created_at = now;
        store.insert(s);
        let failed_sub = store
            .fail_if_still_in("cloid-fisi-sub", &allowed, 0, "missing".into())
            .expect("Submitted should transition to Failed");
        assert_eq!(failed_sub.status, OrderStatus::Failed);
        assert_eq!(failed_sub.error.as_deref(), Some("missing"));
        assert_eq!(store.get("cloid-fisi-sub").unwrap().status, OrderStatus::Failed);

        // Unresolved -> Failed succeeds
        let mut u = super::tests::sample_order("cloid-fisi-unres", OrderStatus::Unresolved, now);
        u.created_at = now;
        store.insert(u);
        let failed_unres = store
            .fail_if_still_in("cloid-fisi-unres", &allowed, 0, "missing".into())
            .expect("Unresolved should transition to Failed");
        assert_eq!(failed_unres.status, OrderStatus::Failed);
        assert_eq!(store.get("cloid-fisi-unres").unwrap().status, OrderStatus::Failed);

        // Open, PartiallyFilled, Filled -> atomically refused and unchanged
        for (id, status) in [
            ("cloid-fisi-open", OrderStatus::Open),
            ("cloid-fisi-pf", OrderStatus::PartiallyFilled),
            ("cloid-fisi-filled", OrderStatus::Filled),
        ] {
            let mut o = super::tests::sample_order(id, status, now - 60_000);
            o.created_at = now - 60_000;
            store.insert(o);
            assert!(
                store
                    .fail_if_still_in(id, &allowed, 0, "should-not-overwrite".into())
                    .is_none(),
                "{status:?} must not be overwritten by fail_if_still_in"
            );
            let stored = store.get(id).expect("order still present");
            assert_eq!(stored.status, status);
            assert!(stored.error.is_none());
        }
    }

    #[test]
    fn note_snapshot_is_monotonic() {
        let store = OrderStore::new();
        let t0 = std::time::Instant::now();
        let t1 = t0 + std::time::Duration::from_secs(5);
        let t2 = t0 + std::time::Duration::from_secs(2);

        store.note_snapshot("acc-1", t1);
        assert!(!store.fill_fresh("acc-1", t1));
        assert!(store.fill_fresh("acc-1", t1 + std::time::Duration::from_millis(1)));

        // Earlier timestamp must not regress last_snapshot_at backward.
        store.note_snapshot("acc-1", t2);
        assert!(!store.fill_fresh("acc-1", t2));
        assert!(!store.fill_fresh("acc-1", t1));
        assert!(store.fill_fresh("acc-1", t1 + std::time::Duration::from_millis(1)));
    }

    #[test]
    fn merge_open_orders_skips_stale_terminal_orders() {
        use crate::core::types::Order;
        let store = OrderStore::new();
        let now = crate::core::util::now_ms();

        let mut filled = super::tests::sample_order("cloid-term-filled", OrderStatus::Filled, now);
        filled.order_id = "oid-term-filled".to_string();
        filled.filled_quantity = filled.quantity;
        filled.remaining_quantity = 0.0;
        store.insert(filled);

        let mut canceled =
            super::tests::sample_order("cloid-term-canceled", OrderStatus::Canceled, now);
        canceled.order_id = "oid-term-canceled".to_string();
        store.insert(canceled);

        let stale_open = vec![
            Order {
                order_id: "oid-term-filled".to_string(),
                client_order_id: "cloid-term-filled".to_string(),
                exchange_id: "hyperliquid".to_string(),
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "buy".to_string(),
                order_type: "limit".to_string(),
                status: OrderStatus::Open,
                price: Some(90_000.0),
                quantity: 0.01,
                filled_quantity: 0.0,
                average_fill_price: None,
                trigger_px: None,
                tpsl: None,
                reduce_only: false,
                is_position_tpsl: false,
                ts: now + 100,
            },
            Order {
                order_id: "oid-term-canceled".to_string(),
                client_order_id: "cloid-term-canceled".to_string(),
                exchange_id: "hyperliquid".to_string(),
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "buy".to_string(),
                order_type: "limit".to_string(),
                status: OrderStatus::Open,
                price: Some(90_000.0),
                quantity: 0.01,
                filled_quantity: 0.0,
                average_fill_price: None,
                trigger_px: None,
                tpsl: None,
                reduce_only: false,
                is_position_tpsl: false,
                ts: now + 100,
            },
        ];

        let (live, missing) = store.merge_open_orders("acc-1", &stale_open);
        assert!(live.is_empty(), "terminal orders must not appear in live list");
        assert!(missing.is_empty());
        assert_eq!(
            store.get("cloid-term-filled").expect("filled").status,
            OrderStatus::Filled
        );
        assert_eq!(
            store.get("cloid-term-canceled").expect("canceled").status,
            OrderStatus::Canceled
        );
    }

    #[test]
    fn try_insert_if_no_unresolved_duplicate_rejects_duplicate_atomically() {
        let store = OrderStore::new();
        let now = crate::core::util::now_ms();

        let o1 = super::tests::sample_order("cloid-dup-1", OrderStatus::Pending, now);
        let px = o1.price.unwrap_or(0.0);
        assert!(store.try_insert_if_no_unresolved_duplicate(o1, px).is_ok());

        let o2 = super::tests::sample_order("cloid-dup-2", OrderStatus::Pending, now);
        let err = store
            .try_insert_if_no_unresolved_duplicate(o2, px)
            .expect_err("back-to-back duplicate must be rejected");
        assert_eq!(err, "cloid-dup-1");
        assert!(store.get("cloid-dup-2").is_none());

        // Atomic pair insertion rejects cleanly without leaving an orphaned SL leg.
        let mut sl = super::tests::sample_order("cloid-pair-sl", OrderStatus::Submitted, now);
        sl.tpsl = Some("sl".to_string());
        sl.trigger_px = Some(85_000.0);
        sl.price = Some(84_000.0);
        sl.reduce_only = true;
        let mut tp = super::tests::sample_order("cloid-pair-tp", OrderStatus::Submitted, now);
        tp.tpsl = Some("tp".to_string());
        tp.trigger_px = Some(95_000.0);
        tp.price = Some(95_000.0);
        tp.reduce_only = true;
        assert!(store
            .try_insert_pair_if_no_unresolved_duplicate(sl.clone(), 84_000.0, tp.clone(), 95_000.0)
            .is_ok());

        let mut sl2 = sl;
        sl2.client_order_id = "cloid-pair-sl-2".to_string();
        let mut tp2 = tp;
        tp2.client_order_id = "cloid-pair-tp-2".to_string();
        let pair_err = store
            .try_insert_pair_if_no_unresolved_duplicate(sl2, 84_000.0, tp2, 95_000.0)
            .expect_err("duplicate pair must be rejected");
        assert_eq!(pair_err, ("sl", "cloid-pair-sl".to_string()));
        assert!(store.get("cloid-pair-sl-2").is_none());
        assert!(store.get("cloid-pair-tp-2").is_none());
    }

    #[test]
    fn non_finite_filled_quantity_cannot_overwrite_or_seed_invalid_values() {
        let store = OrderStore::new();
        let now = crate::core::util::now_ms();

        // Seed via insert with a valid partial fill.
        let mut base = super::tests::sample_order("cloid-nf-1", OrderStatus::PartiallyFilled, now);
        base.quantity = 10.0;
        base.filled_quantity = 4.0;
        base.remaining_quantity = 6.0;
        store.insert(base.clone());

        // insert with NaN and INFINITY must preserve previous filled_quantity and remaining_quantity.
        for bad_qty in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut bad = base.clone();
            bad.filled_quantity = bad_qty;
            bad.remaining_quantity = bad_qty;
            store.insert(bad);

            let stored = store.get("cloid-nf-1").expect("order must exist");
            assert_eq!(stored.filled_quantity, 4.0);
            assert_eq!(stored.remaining_quantity, 6.0);
        }

        // apply_query with NaN and INFINITY must preserve previous filled_quantity and remaining_quantity.
        for bad_qty in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut bad = base.clone();
            bad.filled_quantity = bad_qty;
            bad.remaining_quantity = bad_qty;
            let res = store.apply_query(&bad);
            assert_eq!(res.filled_quantity, 4.0);
            assert_eq!(res.remaining_quantity, 6.0);

            let stored = store.get("cloid-nf-1").expect("order must exist");
            assert_eq!(stored.filled_quantity, 4.0);
            assert_eq!(stored.remaining_quantity, 6.0);
        }

        // First insert with non-finite filled_quantity sanitizes to 0.0 and remaining = quantity.max(0.0) if finite else 0.0.
        let mut first_ins =
            super::tests::sample_order("cloid-nf-first-ins", OrderStatus::Open, now);
        first_ins.quantity = 5.0;
        first_ins.filled_quantity = f64::NAN;
        first_ins.remaining_quantity = f64::NAN;
        store.insert(first_ins);
        let stored_ins = store
            .get("cloid-nf-first-ins")
            .expect("first insert must exist");
        assert_eq!(stored_ins.filled_quantity, 0.0);
        assert_eq!(stored_ins.remaining_quantity, 5.0);

        let mut first_ins_bad_q =
            super::tests::sample_order("cloid-nf-first-ins-badq", OrderStatus::Open, now);
        first_ins_bad_q.quantity = f64::INFINITY;
        first_ins_bad_q.filled_quantity = f64::INFINITY;
        store.insert(first_ins_bad_q);
        let stored_ins_bad_q = store
            .get("cloid-nf-first-ins-badq")
            .expect("first insert bad qty must exist");
        assert_eq!(stored_ins_bad_q.filled_quantity, 0.0);
        assert_eq!(stored_ins_bad_q.remaining_quantity, 0.0);

        let mut first_q = super::tests::sample_order("cloid-nf-first-q", OrderStatus::Open, now);
        first_q.quantity = 7.0;
        first_q.filled_quantity = f64::INFINITY;
        first_q.remaining_quantity = f64::INFINITY;
        let res_q = store.apply_query(&first_q);
        assert_eq!(res_q.filled_quantity, 0.0);
        assert_eq!(res_q.remaining_quantity, 7.0);
    }

    #[test]
    fn sanitize_and_restore_invalid_order_fields_and_synthetic_fill_guards() {
        use crate::core::types::TradeInfo;
        let store = OrderStore::new();
        let now = crate::core::util::now_ms();

        // Direct sanitize_order_fields checks.
        let mut dirty = super::tests::sample_order("cloid-dirty", OrderStatus::Open, now);
        dirty.quantity = -3.0;
        dirty.filled_quantity = -1.0;
        dirty.remaining_quantity = f64::NAN;
        dirty.price = Some(-10.0);
        dirty.average_fill_price = Some(f64::INFINITY);
        super::sanitize_order_fields(&mut dirty);
        assert_eq!(dirty.quantity, 0.0);
        assert_eq!(dirty.filled_quantity, 0.0);
        assert_eq!(dirty.remaining_quantity, 0.0);
        assert_eq!(dirty.price, None);
        assert_eq!(dirty.average_fill_price, None);

        // apply_query must restore stored quantity/price/avg_fill_price/status on invalid/regressive updates.
        let mut base = super::tests::sample_order("cloid-aq-restore", OrderStatus::PartiallyFilled, now);
        base.quantity = 10.0;
        base.filled_quantity = 4.0;
        base.remaining_quantity = 6.0;
        base.price = Some(100.0);
        base.average_fill_price = Some(101.0);
        store.insert(base.clone());

        let mut bad = base.clone();
        bad.status = OrderStatus::Open;
        bad.quantity = f64::INFINITY;
        bad.filled_quantity = -2.0;
        bad.remaining_quantity = f64::NAN;
        bad.price = Some(0.0);
        bad.average_fill_price = Some(f64::NAN);
        let res = store.apply_query(&bad);
        assert_eq!(res.quantity, 10.0);
        assert_eq!(res.filled_quantity, 4.0);
        assert_eq!(res.remaining_quantity, 6.0);
        assert_eq!(res.price, Some(100.0));
        assert_eq!(res.average_fill_price, Some(101.0));
        assert_eq!(res.status, OrderStatus::PartiallyFilled);

        // merge_open_orders must ignore Infinity/NaN/negative quantity on both update and insert.
        let bad_order = crate::core::types::Order {
            order_id: "oid-inf-new".to_string(),
            client_order_id: "cloid-inf-new".to_string(),
            exchange_id: "mock".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            price: Some(100.0),
            quantity: f64::INFINITY,
            status: OrderStatus::Open,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.0,
            average_fill_price: None,
            reduce_only: false,
            is_position_tpsl: false,
            ts: now,
        };
        let (live, _) = store.merge_open_orders("acc-1", &[bad_order]);
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].quantity, 0.0);
        assert_eq!(live[0].remaining_quantity, 0.0);

        // record_synthetic_fill must reject non-finite or non-positive quantity/price.
        for bad_val in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -1.0] {
            store.record_synthetic_fill(
                "cloid-sf-bad",
                TradeInfo {
                    trade_id: "local:bad".to_string(),
                    exchange_id: "mock".to_string(),
                    order_id: "oid-sf-bad".to_string(),
                    client_order_id: "cloid-sf-bad".to_string(),
                    account_id: "acc-1".to_string(),
                    symbol: "BTC".to_string(),
                    side: "buy".to_string(),
                    price: 100.0,
                    quantity: bad_val,
                    fee: Some(0.0),
                    fee_currency: None,
                    timestamp: now,
                },
            );
            store.record_synthetic_fill(
                "cloid-sf-bad",
                TradeInfo {
                    trade_id: "local:bad".to_string(),
                    exchange_id: "mock".to_string(),
                    order_id: "oid-sf-bad".to_string(),
                    client_order_id: "cloid-sf-bad".to_string(),
                    account_id: "acc-1".to_string(),
                    symbol: "BTC".to_string(),
                    side: "buy".to_string(),
                    price: bad_val,
                    quantity: 1.0,
                    fee: Some(0.0),
                    fee_currency: None,
                    timestamp: now,
                },
            );
        }
        assert!(store.list_fills().is_empty());
    }

    #[test]
    fn rollback_preserves_quantity_and_remaining_invariant_and_merge_sanitizes() {
        let store = OrderStore::new();
        let now = crate::core::util::now_ms();
        let initial = OrderInfo {
            order_id: "oid-rb".to_string(),
            client_order_id: "cloid-rb".to_string(),
            exchange_id: "mock".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::PartiallyFilled,
            price: Some(100.0),
            quantity: 10.0,
            filled_quantity: 4.0,
            remaining_quantity: 6.0,
            average_fill_price: Some(101.0),
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "manual".to_string(),
            created_at: now,
            updated_at: now,
            reduce_only: false,
            is_position_tpsl: false,
        };
        store.insert(initial.clone());

        // insert() rollback with incoming quantity < prev.filled_quantity must preserve prev.quantity.
        let mut bad_ins = initial.clone();
        bad_ins.status = OrderStatus::Open;
        bad_ins.quantity = 2.0;
        bad_ins.filled_quantity = 0.0;
        bad_ins.remaining_quantity = 2.0;
        store.insert(bad_ins);
        let got_ins = store.get("cloid-rb").expect("stored after insert rollback");
        assert_eq!(got_ins.quantity, 10.0);
        assert_eq!(got_ins.filled_quantity, 4.0);
        assert_eq!(got_ins.remaining_quantity, 6.0);
        assert_eq!(got_ins.status, OrderStatus::PartiallyFilled);

        // apply_query() rollback with incoming quantity < stored.filled_quantity must preserve stored.quantity.
        let mut bad_q = initial;
        bad_q.status = OrderStatus::Open;
        bad_q.quantity = 1.0;
        bad_q.filled_quantity = f64::NAN;
        bad_q.remaining_quantity = f64::NAN;
        let got_q = store.apply_query(&bad_q);
        assert_eq!(got_q.quantity, 10.0);
        assert_eq!(got_q.filled_quantity, 4.0);
        assert_eq!(got_q.remaining_quantity, 6.0);
        assert_eq!(got_q.status, OrderStatus::PartiallyFilled);

        // merge_open_orders must sanitize non-finite price/trigger/filled_quantity in the returned row.
        let ext = crate::core::types::Order {
            order_id: "oid-merge-san".to_string(),
            client_order_id: "cloid-merge-san".to_string(),
            exchange_id: "mock".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            price: Some(f64::NAN),
            quantity: 5.0,
            status: OrderStatus::Open,
            trigger_px: Some(f64::INFINITY),
            tpsl: None,
            filled_quantity: -1.0,
            average_fill_price: None,
            reduce_only: false,
            is_position_tpsl: false,
            ts: now,
        };
        let (live, _) = store.merge_open_orders("acc-1", &[ext]);
        assert_eq!(live.len(), 1);
        assert!(live[0].price.is_none());
        assert!(live[0].trigger_px.is_none());
        assert_eq!(live[0].filled_quantity, 0.0);
        assert_eq!(live[0].remaining_quantity, 5.0);
    }

    #[test]
    fn fail_if_still_in_refuses_avg_fill_price_and_real_fills() {
        let store = OrderStore::new();
        let allowed = [OrderStatus::Submitted, OrderStatus::Unresolved];
        let now = crate::core::util::now_ms();

        // Order with average_fill_price set must NOT transition to Failed.
        let mut with_avg = prop_order("cloid-fisi-avg", OrderStatus::Submitted, now - 60_000);
        with_avg.created_at = now - 60_000;
        with_avg.average_fill_price = Some(50_000.0);
        store.insert(with_avg);
        assert!(store
            .fail_if_still_submitted("cloid-fisi-avg", now, 1_000, "stale".into())
            .is_none());
        assert_eq!(
            store.get("cloid-fisi-avg").expect("order").status,
            OrderStatus::Submitted
        );

        // Order with a real (non-local) fill in self.fills must NOT transition to Failed.
        let mut with_real = prop_order("cloid-fisi-real-fill", OrderStatus::Unresolved, now - 60_000);
        with_real.created_at = now - 60_000;
        store.insert(with_real);
        {
            let mut ledger = crate::core::util::write_recover(&store.fills);
            ledger.fills.insert(
                "cloid-fisi-real-fill".to_string(),
                vec![crate::core::types::TradeInfo {
                    trade_id: "ex-trade-1".to_string(),
                    order_id: "oid-1".to_string(),
                    client_order_id: "cloid-fisi-real-fill".to_string(),
                    account_id: "acc-1".to_string(),
                    exchange_id: "hyperliquid".to_string(),
                    symbol: "BTC".to_string(),
                    side: "buy".to_string(),
                    price: 50_000.0,
                    quantity: 0.1,
                    fee: Some(0.0),
                    fee_currency: Some("USDC".to_string()),
                    timestamp: now - 30_000,
                }],
            );
        }
        assert!(store
            .fail_if_still_in("cloid-fisi-real-fill", &allowed, 1_000, "stale".into())
            .is_none());
        assert_eq!(
            store.get("cloid-fisi-real-fill").expect("order").status,
            OrderStatus::Unresolved
        );
    }

    #[test]
    fn record_and_append_fills_skip_mixed_local_and_purge_stale_local_in_db() {
        let dir = std::env::temp_dir().join(format!(
            "deun_fills_mixed_local_{}_{}",
            std::process::id(),
            crate::core::util::now_ms()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = crate::portable::PortablePaths {
            root: dir.clone(),
            data_dir: dir.clone(),
            log_dir: dir.clone(),
            db_path: dir.join("deun.db"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
        };
        let db = std::sync::Arc::new(crate::data_engine::DataEngine::open(paths).expect("open db"));
        let bus = crate::bus::EventBus::new(64);
        let store = OrderStore::with_runtime(db.clone(), bus);
        let mk = |tid: &str, cloid: &str, px: f64| crate::core::types::TradeInfo {
            trade_id: tid.to_string(),
            order_id: "oid-1".to_string(),
            client_order_id: cloid.to_string(),
            account_id: "acc-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            price: px,
            quantity: 0.5,
            fee: Some(0.1),
            fee_currency: Some("USDC".to_string()),
            timestamp: 1_000,
        };

        // Mixed batch in record_fills: incoming local: fill must NOT enter RAM or DB.
        store.record_fills(
            "cloid-mix-1",
            vec![mk("real-1", "cloid-mix-1", 50_000.0), mk("local:syn-1", "cloid-mix-1", 49_000.0)],
        );
        db.flush_order_history().expect("flush");
        let ram1: Vec<_> = store.list_fills().into_iter().filter(|f| f.client_order_id == "cloid-mix-1").collect();
        assert_eq!(ram1.len(), 1);
        assert_eq!(ram1[0].trade_id, "real-1");

        // Mixed batch in append_fills: incoming local: fill must NOT enter RAM or DB.
        store.append_fills(
            "cloid-mix-2",
            vec![mk("local:syn-2", "cloid-mix-2", 49_000.0), mk("real-2", "cloid-mix-2", 51_000.0)],
        );
        db.flush_order_history().expect("flush");
        let ram2: Vec<_> = store.list_fills().into_iter().filter(|f| f.client_order_id == "cloid-mix-2").collect();
        assert_eq!(ram2.len(), 1);
        assert_eq!(ram2[0].trade_id, "real-2");

        // Empty-fills replace_local=true must still purge stale local:% rows from SQLite.
        store.record_synthetic_fill("cloid-purge", mk("local:syn-3", "cloid-purge", 48_000.0));
        db.flush_order_history().expect("flush syn");
        db.save_trade_fills("cloid-purge", true, &[]);
        db.flush_order_history().expect("flush purge");
        let loaded = db.load_trade_fills(100);
        assert!(loaded.iter().all(|f| f.client_order_id != "cloid-purge"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn insert_preserves_protection_metadata_from_existing_entry() {
        let store = OrderStore::new();
        let mut initial =
            crate::store::orders::tests::sample_order("cloid-prot-keep", OrderStatus::Submitted, 1_000);
        initial.reduce_only = true;
        initial.is_position_tpsl = true;
        initial.trigger_px = Some(95.5);
        initial.tpsl = Some("sl".to_string());
        store.insert(initial);

        let mut update =
            crate::store::orders::tests::sample_order("cloid-prot-keep", OrderStatus::Open, 2_000);
        update.order_id = "oid-prot-1".to_string();
        update.reduce_only = false;
        update.is_position_tpsl = false;
        update.trigger_px = None;
        update.tpsl = None;
        store.insert(update);

        let stored = store.get("cloid-prot-keep").expect("stored order");
        assert!(stored.reduce_only);
        assert!(stored.is_position_tpsl);
        assert_eq!(stored.trigger_px, Some(95.5));
        assert_eq!(stored.tpsl.as_deref(), Some("sl"));
    }

    #[test]
    fn insert_terminal_clears_unknown_oid_strikes() {
        let store = OrderStore::new();
        let initial =
            crate::store::orders::tests::sample_order("cloid-unk-clear", OrderStatus::Unresolved, 1_000);
        store.insert(initial);
        assert_eq!(store.unknown_oid_strike("cloid-unk-clear", 1_500), 1);
        assert_eq!(store.unknown_oid_strike("cloid-unk-clear", 2_000), 2);

        let terminal =
            crate::store::orders::tests::sample_order("cloid-unk-clear", OrderStatus::Canceled, 2_500);
        store.insert(terminal);

        // Strike table entry was cleared, so a fresh note restarts from 1.
        assert_eq!(store.unknown_oid_strike("cloid-unk-clear", 3_000), 1);
    }

    #[test]
    fn sum_real_fill_fees_usd_preserves_signed_maker_rebates_and_rejects_bad_inputs() {
        let store = OrderStore::new();
        let mut ord =
            crate::store::orders::tests::sample_order("cloid-rebate-1", OrderStatus::Filled, 1_000);
        ord.origin = "strategy:s-rebate".to_string();
        ord.order_id = "oid-rebate-1".to_string();
        store.insert(ord);

        let mk_fill = |trade_id: &str, fee: Option<f64>, cur: Option<&str>, ts: i64| crate::core::types::TradeInfo {
            trade_id: trade_id.to_string(),
            exchange_id: "hyperliquid".to_string(),
            order_id: "oid-rebate-1".to_string(),
            client_order_id: "cloid-rebate-1".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            price: 100.0,
            quantity: 1.0,
            fee,
            fee_currency: cur.map(str::to_string),
            timestamp: ts,
        };

        // Maker rebate (-0.25 USD) + taker fee (+0.10 USD) = net -0.15 USD (rebate credited!).
        store.record_fills(
            "cloid-rebate-1",
            vec![
                mk_fill("f-maker", Some(-0.25), Some("USDC"), 1_010),
                mk_fill("f-taker", Some(0.10), Some("USDC"), 1_020),
            ],
        );
        let net_fee = store
            .sum_real_fill_fees_usd("strategy:s-rebate", 1_000, 2_000, 2)
            .expect("sum real fees");
        assert!(
            (net_fee - (-0.15)).abs() < 1e-12,
            "negative maker rebate must not be flipped by abs(), got {net_fee}"
        );

        // Non-USD currency rejects real-fee summation.
        store.record_fills(
            "cloid-rebate-1",
            vec![mk_fill("f-eth", Some(0.01), Some("ETH"), 1_030)],
        );
        assert_eq!(
            store.sum_real_fill_fees_usd("strategy:s-rebate", 1_000, 2_000, 2),
            None
        );

        // Synthetic `local:` fill also forces fallback.
        let store2 = OrderStore::new();
        let mut ord2 =
            crate::store::orders::tests::sample_order("cloid-rebate-2", OrderStatus::Filled, 1_000);
        ord2.origin = "strategy:s-syn".to_string();
        store2.insert(ord2);
        store2.record_fills(
            "cloid-rebate-2",
            vec![crate::core::types::TradeInfo {
                trade_id: "local:cloid-rebate-2".to_string(),
                client_order_id: "cloid-rebate-2".to_string(),
                ..mk_fill("local:x", Some(-0.1), Some("USDC"), 1_010)
            }],
        );
        assert_eq!(
            store2.sum_real_fill_fees_usd("strategy:s-syn", 1_000, 2_000, 1),
            None
        );
    }

    proptest::proptest! {
        #[test]
        fn prop_sum_real_fill_fees_usd_conserves_signed_sum(
            f1 in -50.0f64..100.0,
            f2 in -50.0f64..100.0,
        ) {
            let store = OrderStore::new();
            let mut ord = crate::store::orders::tests::sample_order(
                "cloid-prop-fee",
                OrderStatus::Filled,
                10_000,
            );
            ord.origin = "strategy:s-prop-fee".to_string();
            ord.order_id = "oid-prop-fee".to_string();
            store.insert(ord);
            let mk = |id: &str, fee: f64| crate::core::types::TradeInfo {
                trade_id: id.to_string(),
                exchange_id: "hyperliquid".to_string(),
                order_id: "oid-prop-fee".to_string(),
                client_order_id: "cloid-prop-fee".to_string(),
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "buy".to_string(),
                price: 100.0,
                quantity: 1.0,
                fee: Some(fee),
                fee_currency: Some("USDC".to_string()),
                timestamp: 10_050,
            };
            store.record_fills("cloid-prop-fee", vec![mk("t1", f1), mk("t2", f2)]);
            let got = store
                .sum_real_fill_fees_usd("strategy:s-prop-fee", 10_000, 11_000, 2)
                .expect("finite USD fees must sum");
            proptest::prop_assert!((got - (f1 + f2)).abs() < 1e-9);
        }
    }

    #[test]
    fn fills_store_is_bounded_and_preserves_active_order_fills() {
        let store = OrderStore::new();
        let active = crate::store::orders::tests::sample_order("cloid-active-keep", OrderStatus::Open, 1_000);
        store.insert(active);
        store.record_fills(
            "cloid-active-keep",
            vec![crate::core::types::TradeInfo {
                trade_id: "t-keep".into(),
                exchange_id: "hyperliquid".into(),
                order_id: "oid-keep".into(),
                client_order_id: "cloid-active-keep".into(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 100.0,
                quantity: 1.0,
                fee: Some(0.01),
                fee_currency: Some("USDC".into()),
                timestamp: 1_000,
            }],
        );
        // Push 2,500 distinct terminal/external fill buckets (> MAX_FILL_BUCKETS = 2048).
        for i in 0..2_500 {
            let k = format!("ext-{i}");
            store.record_fills(
                &k,
                vec![crate::core::types::TradeInfo {
                    trade_id: format!("tf-{i}"),
                    exchange_id: "hyperliquid".into(),
                    order_id: format!("oid-{i}"),
                    client_order_id: k.clone(),
                    account_id: "acc-1".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    price: 100.0,
                    quantity: 0.1,
                    fee: Some(0.001),
                    fee_currency: Some("USDC".into()),
                    timestamp: 2_000 + i as i64,
                }],
            );
        }
        let ledger = crate::core::util::read_recover(&store.fills);
        let map = &ledger.fills;
        assert!(map.len() <= 2_048, "fills buckets must stay bounded <= 2048, got {}", map.len());
        let total_rows: usize = map.values().map(|v| v.len()).sum();
        assert!(total_rows <= 4_096, "fills rows must stay bounded <= 4096, got {total_rows}");
        assert!(
            map.contains_key("cloid-active-keep"),
            "active non-terminal order fills must be preserved during pruning"
        );
    }

    #[test]
    fn sum_real_fill_fees_usd_isolates_accounts_and_rejects_partial_coverage() {
        let store = OrderStore::new();
        let mut o1 = crate::store::orders::tests::sample_order("c-acc1", OrderStatus::Filled, 10_000);
        o1.origin = "strategy:s-iso".into();
        o1.account_id = "acc-1".into();
        o1.order_id = "shared-oid".into();
        o1.quantity = 1.0;
        o1.filled_quantity = 1.0;
        let mut o2 = crate::store::orders::tests::sample_order("c-acc2", OrderStatus::Filled, 10_000);
        o2.origin = "strategy:other".into();
        o2.account_id = "acc-2".into();
        o2.order_id = "shared-oid".into();
        o2.quantity = 1.0;
        o2.filled_quantity = 1.0;
        store.insert(o1);
        store.insert(o2);
        // Only half filled on acc-1 -> coverage 0.5 < 0.98 must return None.
        store.record_fills(
            "c-acc1",
            vec![crate::core::types::TradeInfo {
                trade_id: "t-a1".into(),
                exchange_id: "hyperliquid".into(),
                order_id: "shared-oid".into(),
                client_order_id: "c-acc1".into(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 100.0,
                quantity: 0.5,
                fee: Some(0.1),
                fee_currency: Some("USDC".into()),
                timestamp: 10_050,
            }],
        );
        // Full fill on acc-2 sharing the exact same order_id must NOT leak into acc-1.
        store.record_fills(
            "c-acc2",
            vec![crate::core::types::TradeInfo {
                trade_id: "t-a2".into(),
                exchange_id: "hyperliquid".into(),
                order_id: "shared-oid".into(),
                client_order_id: "c-acc2".into(),
                account_id: "acc-2".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 100.0,
                quantity: 1.0,
                fee: Some(9.9),
                fee_currency: Some("USDC".into()),
                timestamp: 10_050,
            }],
        );
        assert_eq!(
            store.sum_real_fill_fees_usd("strategy:s-iso", 10_000, 11_000, 1),
            None
        );
        // Complete acc-1's fill -> exact 0.2 (never polluted by acc-2's 9.9).
        store.record_fills(
            "c-acc1",
            vec![crate::core::types::TradeInfo {
                trade_id: "t-a1-b".into(),
                exchange_id: "hyperliquid".into(),
                order_id: "shared-oid".into(),
                client_order_id: "c-acc1".into(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 100.0,
                quantity: 0.5,
                fee: Some(0.1),
                fee_currency: Some("USDC".into()),
                timestamp: 10_060,
            }],
        );
        let sum = store
            .sum_real_fill_fees_usd("strategy:s-iso", 10_000, 11_000, 1)
            .expect("full coverage");
        assert!((sum - 0.2).abs() < 1e-12, "expected 0.2, got {sum}");
    }

    #[test]
    fn origin_matches_prefix_covers_children_and_excludes_siblings() {
        use super::origin_matches_prefix;
        assert!(origin_matches_prefix("strategy:1", "strategy:1"));
        assert!(origin_matches_prefix("strategy:1:close", "strategy:1"));
        assert!(origin_matches_prefix("strategy:1:reconcile", "strategy:1"));
        assert!(origin_matches_prefix("strategy:1:orphan", "strategy:1"));
        assert!(!origin_matches_prefix("strategy:10", "strategy:1"));
        assert!(!origin_matches_prefix("strategy:10:close", "strategy:1"));
        assert!(!origin_matches_prefix("strategy:1a", "strategy:1"));
        assert!(!origin_matches_prefix("manual", "strategy:1"));
    }

    #[test]
    fn child_origins_gate_active_unresolved_and_counts() {
        let store = OrderStore::new();
        let make = |cloid: &str, origin: &str, status: OrderStatus, updated_at: i64| OrderInfo {
            account_id: "acc-1".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            side: "sell".into(),
            order_type: "market".into(),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            price: Some(100.0),
            average_fill_price: None,
            status,
            order_id: format!("oid-{cloid}"),
            client_order_id: cloid.into(),
            reduce_only: true,
            tpsl: None,
            trigger_px: None,
            origin: origin.into(),
            created_at: updated_at,
            updated_at,
            is_position_tpsl: false,
            error: None,
        };
        store.insert(make("c-close", "strategy:1:close", OrderStatus::Open, 1_000));
        store.insert(make("c-rec", "strategy:1:reconcile", OrderStatus::Unresolved, 1_000));
        store.insert(make("c-orph", "strategy:1:orphan", OrderStatus::Submitted, 1_000));
        store.insert(make("c-sib", "strategy:10:close", OrderStatus::Unresolved, 1_000));

        assert!(store.has_active_for_origin("strategy:1"));
        assert!(store.has_any_unresolved_for_origin("strategy:1"));
        let fresh = store.fresh_unresolved_for_origin("strategy:1", 2_000, 60_000);
        assert_eq!(fresh.as_ref().map(|(c, _)| c.as_str()), Some("c-rec"));

        assert!(!store.has_active_for_origin("strategy:10"));
        assert!(store.has_any_unresolved_for_origin("strategy:10"));
        let fresh_10 = store.fresh_unresolved_for_origin("strategy:10", 2_000, 60_000);
        assert_eq!(fresh_10.as_ref().map(|(c, _)| c.as_str()), Some("c-sib"));

        let counts = store.counts_by_origin();
        assert_eq!(counts.get("strategy:1").copied(), Some(3));
        assert_eq!(counts.get("strategy:10").copied(), Some(1));
    }

    #[test]
    fn try_insert_if_no_unresolved_duplicate_sanitizes_non_finite_fields() {
        let store = OrderStore::new();
        let bad = OrderInfo {
            account_id: "acc-1".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "ETH".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: f64::NAN,
            filled_quantity: -1.0,
            remaining_quantity: f64::INFINITY,
            price: Some(f64::INFINITY),
            average_fill_price: Some(f64::NAN),
            status: OrderStatus::Submitted,
            order_id: String::new(),
            client_order_id: "c-sanitize-1".into(),
            reduce_only: false,
            tpsl: None,
            trigger_px: Some(-5.0),
            origin: "strategy:s1".into(),
            created_at: 100,
            updated_at: 100,
            is_position_tpsl: false,
            error: None,
        };
        store
            .try_insert_if_no_unresolved_duplicate(bad, 2000.0)
            .expect("insert succeeds");
        let saved = store.get("c-sanitize-1").expect("stored");
        assert_eq!(saved.quantity, 0.0);
        assert_eq!(saved.filled_quantity, 0.0);
        assert_eq!(saved.remaining_quantity, 0.0);
        assert_eq!(saved.price, None);
        assert_eq!(saved.average_fill_price, None);
        assert_eq!(saved.trigger_px, None);

        let bad_sl = OrderInfo {
            client_order_id: "c-sanitize-sl".into(),
            tpsl: Some("sl".into()),
            trigger_px: Some(f64::NAN),
            price: Some(f64::NEG_INFINITY),
            quantity: f64::INFINITY,
            ..saved.clone()
        };
        let bad_tp = OrderInfo {
            client_order_id: "c-sanitize-tp".into(),
            tpsl: Some("tp".into()),
            trigger_px: Some(f64::INFINITY),
            price: Some(0.0),
            quantity: -2.0,
            ..saved
        };
        store
            .try_insert_pair_if_no_unresolved_duplicate(bad_sl, 1900.0, bad_tp, 2100.0)
            .expect("pair insert succeeds");
        let sl = store.get("c-sanitize-sl").expect("sl stored");
        let tp = store.get("c-sanitize-tp").expect("tp stored");
        assert_eq!(sl.quantity, 0.0);
        assert_eq!(sl.price, None);
        assert_eq!(sl.trigger_px, None);
        assert_eq!(tp.quantity, 0.0);
        assert_eq!(tp.price, None);
        assert_eq!(tp.trigger_px, None);
    }

    #[test]
    fn is_owned_by_other_account_o1_lookup() {
        let store = OrderStore::new();
        let make = |acc: &str, cloid: &str, oid: &str| OrderInfo {
            account_id: acc.into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            price: Some(50_000.0),
            average_fill_price: None,
            status: OrderStatus::Open,
            order_id: oid.into(),
            client_order_id: cloid.into(),
            reduce_only: false,
            tpsl: None,
            trigger_px: None,
            origin: "manual".into(),
            created_at: 100,
            updated_at: 100,
            is_position_tpsl: false,
            error: None,
        };

        // Empty store returns false.
        assert!(!store.is_owned_by_other_account("hyperliquid", "acc-a", "c-1", "oid-1"));

        // Order owned by acc-a.
        store.insert(make("acc-a", "c-1", "oid-1"));
        assert!(!store.is_owned_by_other_account("hyperliquid", "acc-a", "c-1", "oid-1"));
        assert!(!store.is_owned_by_other_account("hyperliquid", "acc-a", "c-1", ""));
        assert!(!store.is_owned_by_other_account("hyperliquid", "acc-a", "", "oid-1"));

        // Foreign account sees ownership via cloid, oid, or both.
        assert!(store.is_owned_by_other_account("hyperliquid", "acc-b", "c-1", ""));
        assert!(store.is_owned_by_other_account("hyperliquid", "acc-b", "", "oid-1"));
        assert!(store.is_owned_by_other_account("hyperliquid", "acc-b", "other-cloid", "oid-1"));

        // Unrelated order keys return false for both accounts.
        assert!(!store.is_owned_by_other_account("hyperliquid", "acc-b", "c-unknown", "oid-unknown"));

        // Colliding oid owned by BOTH acc-a and acc-b: each sees the other as foreign.
        store.insert(make("acc-b", "c-2", "oid-1"));
        assert!(store.is_owned_by_other_account("hyperliquid", "acc-a", "", "oid-1"));
        assert!(store.is_owned_by_other_account("hyperliquid", "acc-b", "", "oid-1"));

        // Removing acc-b leaves acc-a as sole owner of oid-1.
        store.remove_account("acc-b");
        assert!(!store.is_owned_by_other_account("hyperliquid", "acc-a", "", "oid-1"));
        assert!(store.is_owned_by_other_account("hyperliquid", "acc-b", "", "oid-1"));
    }

    #[test]
    fn apply_query_oid_fallback_guards_and_preserves_canonical_key() {
        let store = OrderStore::new();
        let make = |acc: &str, cloid: &str, oid: &str, status: OrderStatus, filled: f64| {
            OrderInfo {
                account_id: acc.into(),
                exchange_id: "popdex".into(),
                symbol: "BTCUSDT".into(),
                side: "buy".into(),
                order_type: "limit".into(),
                price: Some(90000.0),
                quantity: 1.0,
                filled_quantity: filled,
                remaining_quantity: 1.0 - filled,
                average_fill_price: None,
                status,
                order_id: oid.into(),
                client_order_id: cloid.into(),
                reduce_only: false,
                tpsl: None,
                trigger_px: None,
                origin: "manual".into(),
                created_at: 100,
                updated_at: 100,
                is_position_tpsl: false,
                error: None,
            }
        };

        let canonical = "0x111111111111111111111111111111";
        store.insert(make("acc-a", canonical, "12345", OrderStatus::Open, 0.0));

        // 1) Same account + valid oid with different echoed client_order_id:
        //    must update canonical record and NOT re-key under queried cloid.
        let echoed_cloid = "0x111111111111111111111111111111-trunc";
        let (merged, prev) = store.apply_query_with_prev(&make(
            "acc-a",
            echoed_cloid,
            "12345",
            OrderStatus::Filled,
            1.0,
        ));
        assert!(prev.is_some());
        assert_eq!(merged.client_order_id, canonical);
        assert_eq!(merged.status, OrderStatus::Filled);
        assert_eq!(merged.filled_quantity, 1.0);
        assert!(store.get(canonical).is_some());
        assert!(store.get(echoed_cloid).is_none());

        // 2) Cross-account rejection: acc-b with same oid must NOT merge into acc-a's order.
        let cross_cloid = "0x222222222222222222222222222222";
        let (cross_res, cross_prev) = store.apply_query_with_prev(&make(
            "acc-b",
            cross_cloid,
            "12345",
            OrderStatus::Open,
            0.0,
        ));
        assert!(cross_prev.is_none());
        assert_eq!(cross_res.client_order_id, cross_cloid);
        assert_eq!(cross_res.account_id, "acc-b");
        assert_eq!(store.get(canonical).unwrap().account_id, "acc-a");

        // 3) Empty or "0" oid must NOT trigger oid_to_cloid fallback.
        store.insert(make("acc-c", "0x333333333333333333333333333333", "0", OrderStatus::Open, 0.0));
        let (_, zero_prev) = store.apply_query_with_prev(&make(
            "acc-c",
            "0x444444444444444444444444444444",
            "0",
            OrderStatus::Filled,
            1.0,
        ));
        assert!(zero_prev.is_none());
        let (_, empty_prev) = store.apply_query_with_prev(&make(
            "acc-c",
            "0x555555555555555555555555555555",
            "",
            OrderStatus::Filled,
            1.0,
        ));
        assert!(empty_prev.is_none());
    }

    #[test]
    fn prune_fills_protects_active_order_when_total_rows_exceeds_cap() {
        let store = OrderStore::new();
        let active_cloid = "cloid-active-protected";
        store.insert(OrderInfo {
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            price: Some(90_000.0),
            quantity: 10.0,
            filled_quantity: 1.0,
            remaining_quantity: 9.0,
            average_fill_price: Some(90_000.0),
            status: OrderStatus::PartiallyFilled,
            order_id: "oid-active".into(),
            client_order_id: active_cloid.into(),
            reduce_only: false,
            tpsl: None,
            trigger_px: None,
            origin: "manual".into(),
            created_at: 1,
            updated_at: 1,
            is_position_tpsl: false,
            error: None,
        });

        // Give the active order the oldest timestamp so it would be evicted first if active_cloids were empty.
        store.record_fills(
            active_cloid,
            vec![crate::core::types::TradeInfo {
                trade_id: "active-t1".into(),
                order_id: "oid-active".into(),
                client_order_id: active_cloid.into(),
                account_id: "acc-1".into(),
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 90_000.0,
                quantity: 1.0,
                fee: Some(1.0),
                fee_currency: Some("USDC".into()),
                timestamp: 1,
            }],
        );

        // Insert 20 terminal buckets x 220 rows = 4,400 rows (> MAX_FILL_ROWS=4096, < MAX_FILL_BUCKETS=2048).
        for b in 0..20usize {
            let cloid = format!("cloid-term-{b}");
            let batch: Vec<crate::core::types::TradeInfo> = (0..220usize)
                .map(|i| crate::core::types::TradeInfo {
                    trade_id: format!("t-{b}-{i}"),
                    order_id: format!("oid-{b}"),
                    client_order_id: cloid.clone(),
                    account_id: "acc-1".into(),
                    exchange_id: "hyperliquid".into(),
                    symbol: "ETH".into(),
                    side: "buy".into(),
                    price: 3_000.0,
                    quantity: 0.01,
                    fee: Some(0.01),
                    fee_currency: Some("USDC".into()),
                    timestamp: 1_000 + (b as i64) * 1000 + (i as i64),
                })
                .collect();
            store.record_fills(&cloid, batch);
        }

        let active_fills: Vec<_> = store
            .list_fills()
            .into_iter()
            .filter(|f| f.client_order_id == active_cloid)
            .collect();
        assert_eq!(
            active_fills.len(),
            1,
            "active order fills must never be evicted when total_rows > MAX_FILL_ROWS"
        );
        assert_eq!(active_fills[0].trade_id, "active-t1");
    }

    #[test]
    fn with_runtime_preserves_dual_side_self_trade_fills() {
        let dir = std::env::temp_dir().join(format!(
            "deun_hydrate_self_trade_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&dir);
        struct TempDirGuard(std::path::PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _guard = TempDirGuard(dir.clone());
        let paths = crate::portable::PortablePaths {
            db_path: dir.join("hydrate.db"),
            log_dir: dir.join("logs"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
            data_dir: dir.clone(),
            root: dir.clone(),
        };
        let db = std::sync::Arc::new(crate::data_engine::DataEngine::open(paths).unwrap());

        let buy_leg = crate::core::types::TradeInfo {
            trade_id: "self-999".into(),
            order_id: "oid-self".into(),
            client_order_id: "cloid-self".into(),
            account_id: "acc-1".into(),
            exchange_id: "lighter".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            price: 90_000.0,
            quantity: 0.1,
            fee: Some(0.0),
            fee_currency: Some("USDC".into()),
            timestamp: 2_000,
        };
        let mut sell_leg = buy_leg.clone();
        sell_leg.side = "sell".into();
        db.save_trade_fills("cloid-self", false, &[buy_leg, sell_leg]);
        db.flush_order_history().expect("flush self-trade fills");

        let hydrated = OrderStore::with_runtime(db, crate::bus::EventBus::new(16));
        let fills: Vec<_> = hydrated
            .list_fills()
            .into_iter()
            .filter(|f| f.client_order_id == "cloid-self")
            .collect();
        assert_eq!(fills.len(), 2, "both buy and sell legs of self-trade must survive restart hydration");
    }

    #[test]
    fn migrate_early_fills_persists_local_synthetic_fills_and_updates_real_fill_cloid_in_db() {
        let dir = std::env::temp_dir().join(format!(
            "deun-migrate-early-fills-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = crate::portable::PortablePaths {
            db_path: dir.join("migrate.db"),
            log_dir: dir.join("logs"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
            data_dir: dir.clone(),
            root: dir.clone(),
        };
        let db = std::sync::Arc::new(crate::data_engine::DataEngine::open(paths).expect("open db"));
        let store = OrderStore::with_runtime(db.clone(), crate::bus::EventBus::new(16));

        let syn_fill = crate::core::types::TradeInfo {
            trade_id: "local:acc-1:oid-syn:100".into(),
            order_id: "oid-syn".into(),
            client_order_id: "oid-syn".into(),
            account_id: "acc-1".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            quantity: 0.5,
            price: 60_000.0,
            fee: None,
            fee_currency: None,
            timestamp: 1_700_000_000_100,
        };
        store.record_fills("oid-syn", vec![syn_fill]);
        db.flush_order_history().expect("flush before migrate");

        let vwap = store.migrate_early_fills("acc-1", "cloid-syn-1", "oid-syn");
        assert_eq!(vwap, Some(60_000.0));
        db.flush_order_history().expect("flush after migrate");

        let reloaded = OrderStore::with_runtime(db.clone(), crate::bus::EventBus::new(16));
        let reloaded_fills: Vec<_> = reloaded
            .list_fills()
            .into_iter()
            .filter(|f| f.client_order_id == "cloid-syn-1")
            .collect();
        assert_eq!(
            reloaded_fills.len(),
            1,
            "[EXE-1] migrated local:* synthetic fill must be persisted under new cloid in SQLite"
        );

        let real_fill = crate::core::types::TradeInfo {
            trade_id: "ex-trade-999".into(),
            order_id: "oid-real".into(),
            client_order_id: "oid-real".into(),
            account_id: "acc-1".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "ETH".into(),
            side: "sell".into(),
            quantity: 1.0,
            price: 3_000.0,
            fee: Some(1.2),
            fee_currency: Some("USD".into()),
            timestamp: 1_700_000_000_200,
        };
        store.record_fills("oid-real", vec![real_fill]);
        db.flush_order_history().expect("flush real fill");
        let _ = store.migrate_early_fills("acc-1", "cloid-real-1", "oid-real");
        db.flush_order_history().expect("flush migrated real fill");

        let reloaded2 = OrderStore::with_runtime(db, crate::bus::EventBus::new(16));
        let real_reloaded: Vec<_> = reloaded2
            .list_fills()
            .into_iter()
            .filter(|f| f.client_order_id == "cloid-real-1" && f.trade_id == "ex-trade-999")
            .collect();
        assert_eq!(
            real_reloaded.len(),
            1,
            "[EXE-4] real fill must survive restart under migrated cloid"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
