//! In-memory canonical order store with `cloid` primary index,
//! `(account_id, oid)` reverse index, forward-only status transitions,
//! fill deduplication, bounded terminal history, and persistence hooks.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::RwLock;

use deun_core::{Order, OrderInfo, OrderStatus, TradeInfo};
use deun_venues::common::now_ms;
use serde::{Deserialize, Serialize};

/// Maximum number of terminal orders kept in memory.
pub const MAX_HISTORY: usize = 500;
const MAX_SEEN_FILLS: usize = 4096;
/// Bounded capacity for WS out-of-order fills arriving before `index_oid` binds.
const MAX_ORPHAN_FILLS: usize = 256;

/// Serializable snapshot for upper-layer persistence (e.g. SQLite hydration).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderSnapshot {
    pub active: Vec<OrderInfo>,
    pub history: Vec<OrderInfo>,
}

#[derive(Default)]
struct Inner {
    /// Active (non-terminal) orders keyed by `client_order_id`.
    active: HashMap<String, OrderInfo>,
    /// Terminal orders ordered newest-first, capped at [`MAX_HISTORY`].
    history: VecDeque<OrderInfo>,
    /// Reverse index `(account_id, order_id) -> client_order_id`.
    oid_index: HashMap<(String, String), String>,
    /// Dedup key `(order_id, qty.to_bits(), timestamp)` for fills.
    seen_fill_keys: HashSet<(String, u64, i64)>,
    seen_fill_ring: VecDeque<(String, u64, i64)>,
    /// Secondary dedup by non-empty `trade_id`.
    seen_trade_ids: HashSet<String>,
    seen_trade_ring: VecDeque<String>,
    /// Last fill timestamp per `(account_id, symbol)` for post-fill grace checks.
    last_fill_ts: HashMap<(String, String), i64>,
    /// Bounded buffer of WS fills arriving with `(account_id, order_id)` before
    /// `oid_index` has bound that `order_id` to a `client_order_id`.
    pending_orphan_fills: HashMap<(String, String), Vec<TradeInfo>>,
    pending_orphan_ring: VecDeque<(String, String)>,
    pending_orphan_count: usize,
    /// Authoritative real-fill VWAP accumulator per `cloid`: `(filled_qty_sum, filled_notional_sum)`.
    /// Once populated by real `TradeInfo` fills, REST/WS order snapshots never overwrite
    /// `average_fill_price` with limit prices or zero.
    real_fill_vwap: HashMap<String, (f64, f64)>,
    /// Consecutive `NotFound` reconcile misses per `cloid` for 3-strike cancel protection.
    missing_strikes: HashMap<String, u32>,
    /// Consecutive `NotFound` reconcile misses per `Unresolved` `cloid` for 5-strike terminal closure.
    unresolved_strikes: HashMap<String, u32>,
    /// Local synthetic fill placeholders (`trade_id` prefixed with `"local:"`) created on
    /// synchronous fills; auto-replaced when real WS/REST fills arrive and never mixed into `real_fill_vwap`.
    synthetic_fills: HashMap<String, TradeInfo>,
}

fn apply_late_fill_to_archived(order: &mut OrderInfo, qty: f64, price: f64, ts_ms: i64) {
    if !qty.is_finite() || qty <= 0.0 {
        return;
    }
    let prev_qty = order.filled_quantity.max(0.0);
    let total = prev_qty + qty;
    if price.is_finite() && price > 0.0 && total > 0.0 {
        let prev_notional = order.average_fill_price.unwrap_or(0.0) * prev_qty;
        order.average_fill_price = Some((prev_notional + qty * price) / total);
    }
    order.filled_quantity = if order.quantity > 0.0 {
        total.min(order.quantity)
    } else {
        total
    };
    order.remaining_quantity = (order.quantity - order.filled_quantity).max(0.0);
    order.updated_at = order.updated_at.max(ts_ms);
}

impl Inner {
    fn is_fill_seen(&self, trade: &TradeInfo) -> bool {
        let key = (
            trade.order_id.clone(),
            trade.quantity.to_bits(),
            trade.timestamp,
        );
        if self.seen_fill_keys.contains(&key) {
            return true;
        }
        !trade.trade_id.is_empty() && self.seen_trade_ids.contains(&trade.trade_id)
    }

    fn buffer_orphan_fill(&mut self, trade: TradeInfo) -> bool {
        let key = (trade.account_id.clone(), trade.order_id.clone());
        let bucket = self.pending_orphan_fills.entry(key.clone()).or_default();
        let dup = bucket.iter().any(|existing| {
            (!trade.trade_id.is_empty() && existing.trade_id == trade.trade_id)
                || (existing.order_id == trade.order_id
                    && existing.quantity.to_bits() == trade.quantity.to_bits()
                    && existing.timestamp == trade.timestamp)
        });
        if dup {
            return false;
        }
        bucket.push(trade);
        self.pending_orphan_ring.push_back(key);
        self.pending_orphan_count += 1;
        while self.pending_orphan_count > MAX_ORPHAN_FILLS {
            if let Some(evict_key) = self.pending_orphan_ring.pop_front()
                && let Some(vec) = self.pending_orphan_fills.get_mut(&evict_key)
                && !vec.is_empty()
            {
                vec.remove(0);
                self.pending_orphan_count = self.pending_orphan_count.saturating_sub(1);
                if vec.is_empty() {
                    self.pending_orphan_fills.remove(&evict_key);
                }
            } else {
                break;
            }
        }
        true
    }

    fn index_oid(&mut self, account_id: &str, order_id: &str, cloid: &str) {
        if order_id.is_empty() || cloid.is_empty() {
            return;
        }
        let key = (account_id.to_string(), order_id.to_string());
        self.oid_index.insert(key.clone(), cloid.to_string());

        // Immediately replay any out-of-order WS fills that arrived before oid binding.
        if let Some(orphans) = self.pending_orphan_fills.remove(&key) {
            self.pending_orphan_count = self.pending_orphan_count.saturating_sub(orphans.len());
            for fill in orphans {
                if !self.record_fill_seen(&fill) {
                    continue;
                }
                let ts = if fill.timestamp > 0 {
                    fill.timestamp
                } else {
                    now_ms()
                };
                let real_vwap = self.accumulate_real_fill_vwap(cloid, fill.quantity, fill.price);
                self.missing_strikes.remove(cloid);
                self.unresolved_strikes.remove(cloid);
                self.synthetic_fills.remove(cloid);
                if let Some(order) = self.active.get_mut(cloid) {
                    if !fill.order_id.is_empty() && order.order_id.is_empty() {
                        order.order_id = fill.order_id.clone();
                    }
                    let _ = order.apply_fill(fill.quantity, fill.price, ts);
                    if let Some(vwap) = real_vwap {
                        order.average_fill_price = Some(vwap);
                    }
                } else if let Some(order) = self
                    .history
                    .iter_mut()
                    .find(|o| o.client_order_id == cloid)
                {
                    apply_late_fill_to_archived(order, fill.quantity, fill.price, ts);
                    if let Some(vwap) = real_vwap {
                        order.average_fill_price = Some(vwap);
                    }
                }
            }
        }
    }

    fn push_history(&mut self, info: OrderInfo) {
        if let Some(pos) = self
            .history
            .iter()
            .position(|o| o.client_order_id == info.client_order_id)
        {
            self.history.remove(pos);
        }
        self.history.push_front(info);
        while self.history.len() > MAX_HISTORY {
            if let Some(evicted) = self.history.pop_back() {
                self.real_fill_vwap.remove(&evicted.client_order_id);
                self.missing_strikes.remove(&evicted.client_order_id);
                self.unresolved_strikes.remove(&evicted.client_order_id);
                self.synthetic_fills.remove(&evicted.client_order_id);
                if !evicted.order_id.is_empty() {
                    self.oid_index
                        .remove(&(evicted.account_id, evicted.order_id));
                }
            }
        }
    }

    fn archive_if_terminal(&mut self, cloid: &str) -> Option<OrderInfo> {
        let is_term = self
            .active
            .get(cloid)
            .is_some_and(|o| o.status.is_terminal());
        if is_term && let Some(info) = self.active.remove(cloid) {
            self.missing_strikes.remove(cloid);
            self.unresolved_strikes.remove(cloid);
            self.push_history(info.clone());
            return Some(info);
        }
        self.active.get(cloid).cloned()
    }

    fn accumulate_real_fill_vwap(&mut self, cloid: &str, qty: f64, price: f64) -> Option<f64> {
        if !qty.is_finite() || qty <= 0.0 || !price.is_finite() || price <= 0.0 {
            return self.real_fill_vwap_for(cloid);
        }
        let entry = self
            .real_fill_vwap
            .entry(cloid.to_string())
            .or_insert((0.0, 0.0));
        entry.0 += qty;
        entry.1 += qty * price;
        if entry.0 > 0.0 {
            Some(entry.1 / entry.0)
        } else {
            None
        }
    }

    fn real_fill_vwap_for(&self, cloid: &str) -> Option<f64> {
        self.real_fill_vwap
            .get(cloid)
            .filter(|(q, n)| q.is_finite() && *q > 0.0 && n.is_finite() && *n > 0.0)
            .map(|(q, n)| n / q)
    }

    fn record_fill_seen(&mut self, trade: &TradeInfo) -> bool {
        let key = (
            trade.order_id.clone(),
            trade.quantity.to_bits(),
            trade.timestamp,
        );
        if self.seen_fill_keys.contains(&key) {
            return false;
        }
        if !trade.trade_id.is_empty() && self.seen_trade_ids.contains(&trade.trade_id) {
            return false;
        }
        self.seen_fill_keys.insert(key.clone());
        self.seen_fill_ring.push_back(key);
        while self.seen_fill_ring.len() > MAX_SEEN_FILLS {
            if let Some(old) = self.seen_fill_ring.pop_front() {
                self.seen_fill_keys.remove(&old);
            }
        }
        if !trade.trade_id.is_empty() {
            self.seen_trade_ids.insert(trade.trade_id.clone());
            self.seen_trade_ring.push_back(trade.trade_id.clone());
            while self.seen_trade_ring.len() > MAX_SEEN_FILLS {
                if let Some(old) = self.seen_trade_ring.pop_front() {
                    self.seen_trade_ids.remove(&old);
                }
            }
        }
        true
    }
}

/// Thread-safe canonical order store shared by [`crate::AccountManager`],
/// [`crate::ReconcileEngine`], and [`crate::ExecutionEngine`].
pub struct OrderStore {
    inner: RwLock<Inner>,
}

impl Default for OrderStore {
    fn default() -> Self {
        Self::new()
    }
}

impl OrderStore {
    pub fn new() -> Self {
        Self {
            inner: RwLock::new(Inner::default()),
        }
    }

    /// Insert a brand-new `Pending` order. Fails if an active order already uses `cloid`.
    pub fn insert_pending(&self, info: OrderInfo) -> Result<OrderInfo, String> {
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if g.active.contains_key(&info.client_order_id) {
            return Err(format!("重复的 client_order_id：{}", info.client_order_id));
        }
        let cloid = info.client_order_id.clone();
        let acc = info.account_id.clone();
        let oid = info.order_id.clone();
        g.active.insert(cloid.clone(), info);
        g.index_oid(&acc, &oid, &cloid);
        let out = g
            .archive_if_terminal(&cloid)
            .or_else(|| g.history.iter().find(|o| o.client_order_id == cloid).cloned())
            .expect("inserted order present");
        Ok(out)
    }

    /// True if an active (including `Unresolved`) order exists with this `cloid`.
    pub fn has_active_cloid(&self, cloid: &str) -> bool {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .active
            .contains_key(cloid)
    }

    /// True if any `Unresolved` order exists for `(account_id, symbol)`.
    pub fn has_unresolved_for(&self, account_id: &str, symbol: &str) -> bool {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .active
            .values()
            .any(|o| {
                o.account_id == account_id
                    && o.symbol == symbol
                    && o.status == OrderStatus::Unresolved
            })
    }

    /// Transition an active order forward-only and optionally attach an error message.
    pub fn transition(
        &self,
        cloid: &str,
        to: OrderStatus,
        error: Option<String>,
        ts_ms: i64,
    ) -> Result<OrderInfo, String> {
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let order = g
            .active
            .get_mut(cloid)
            .ok_or_else(|| format!("未找到活动订单：{cloid}"))?;
        order.transition(to, ts_ms)?;
        if let Some(err) = error {
            order.error = Some(err);
        }
        g.archive_if_terminal(cloid)
            .ok_or_else(|| format!("订单归档失败：{cloid}"))
    }

    /// Merge an exchange wire [`Order`] (from `place_order`, `get_open_orders`, or WS push)
    /// into the store, preserving forward-only transitions and updating reverse indices.
    pub fn upsert_from_venue_order(&self, wire: &Order) -> OrderInfo {
        let now = if wire.ts > 0 { wire.ts } else { now_ms() };
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());

        // Resolve canonical cloid: prefer wire.client_order_id, else reverse index, else synth from oid.
        let cloid = if !wire.client_order_id.is_empty() && g.active.contains_key(&wire.client_order_id) {
            wire.client_order_id.clone()
        } else if !wire.order_id.is_empty()
            && let Some(mapped) = g
                .oid_index
                .get(&(wire.account_id.clone(), wire.order_id.clone()))
                .cloned()
        {
            mapped
        } else if !wire.client_order_id.is_empty() {
            wire.client_order_id.clone()
        } else {
            format!("ext-{}-{}", wire.account_id, wire.order_id)
        };

        // If already terminal in history, do not resurrect.
        if !g.active.contains_key(&cloid)
            && let Some(existing) = g.history.iter().find(|o| o.client_order_id == cloid)
        {
            return existing.clone();
        }

        g.missing_strikes.remove(&cloid);
        g.unresolved_strikes.remove(&cloid);
        let protected_vwap = g.real_fill_vwap_for(&cloid);

        if let Some(existing) = g.active.get_mut(&cloid) {
            if !wire.order_id.is_empty() && existing.order_id != wire.order_id {
                existing.order_id = wire.order_id.clone();
            }
            if wire.filled_quantity > existing.filled_quantity + 1e-12 {
                existing.filled_quantity = wire.filled_quantity.min(existing.quantity);
                existing.remaining_quantity =
                    (existing.quantity - existing.filled_quantity).max(0.0);
                if let Some(vwap) = protected_vwap {
                    existing.average_fill_price = Some(vwap);
                } else if let Some(px) = wire.average_fill_price
                    && px.is_finite()
                    && px > 0.0
                {
                    existing.average_fill_price = Some(px);
                }
            } else if let Some(vwap) = protected_vwap {
                existing.average_fill_price = Some(vwap);
            }
            if wire.price.is_some() && existing.price.is_none() {
                existing.price = wire.price;
            }
            if wire.trigger_px.is_some() && existing.trigger_px.is_none() {
                existing.trigger_px = wire.trigger_px;
            }
            if wire.tpsl.is_some() && existing.tpsl.is_none() {
                existing.tpsl = wire.tpsl.clone();
            }
            let _ = existing.transition(wire.status, now);
            let oid = existing.order_id.clone();
            let acc = existing.account_id.clone();
            g.index_oid(&acc, &oid, &cloid);
            return g.archive_if_terminal(&cloid).expect("active order present");
        }

        // External order discovered from venue snapshot / WS.
        let filled = wire.filled_quantity.max(0.0).min(wire.quantity.max(0.0));
        let remaining = (wire.quantity - filled).max(0.0);
        let info = OrderInfo {
            order_id: wire.order_id.clone(),
            client_order_id: cloid.clone(),
            exchange_id: wire.exchange_id.clone(),
            account_id: wire.account_id.clone(),
            symbol: wire.symbol.clone(),
            side: wire.side.clone(),
            order_type: wire.order_type.clone(),
            status: wire.status,
            price: wire.price,
            quantity: wire.quantity,
            filled_quantity: filled,
            remaining_quantity: remaining,
            average_fill_price: wire.average_fill_price,
            trigger_px: wire.trigger_px,
            tpsl: wire.tpsl.clone(),
            error: None,
            origin: "external".to_string(),
            created_at: now,
            updated_at: now,
        };
        let acc = info.account_id.clone();
        let oid = info.order_id.clone();
        if info.status.is_terminal() {
            g.push_history(info);
            g.index_oid(&acc, &oid, &cloid);
            g.history
                .iter()
                .find(|o| o.client_order_id == cloid)
                .cloned()
                .expect("pushed history order present")
        } else {
            g.active.insert(cloid.clone(), info);
            g.index_oid(&acc, &oid, &cloid);
            g.archive_if_terminal(&cloid)
                .or_else(|| g.history.iter().find(|o| o.client_order_id == cloid).cloned())
                .expect("inserted active order present")
        }
    }

    /// Merge an authoritative [`OrderInfo`] returned by `query_order_by_cloid` or `query_order_by_oid`.
    pub fn apply_venue_order_info(&self, queried: &OrderInfo) -> OrderInfo {
        let wire = Order::from(queried);
        self.upsert_from_venue_order(&wire)
    }

    /// Apply an incoming fill event with `(oid, qty_bits, ts)` and `trade_id` deduplication.
    /// Returns `None` if this fill was already applied; otherwise returns `Some((trade, updated_order))`.
    pub fn apply_trade_fill(&self, trade: TradeInfo) -> Option<(TradeInfo, Option<OrderInfo>)> {
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let ts = if trade.timestamp > 0 {
            trade.timestamp
        } else {
            now_ms()
        };

        let cloid = if !trade.client_order_id.is_empty()
            && (g.active.contains_key(&trade.client_order_id)
                || g.history
                    .iter()
                    .any(|o| o.client_order_id == trade.client_order_id))
        {
            Some(trade.client_order_id.clone())
        } else if !trade.order_id.is_empty() {
            g.oid_index
                .get(&(trade.account_id.clone(), trade.order_id.clone()))
                .cloned()
        } else {
            None
        };

        // WS out-of-order fill: arrived with order_id before oid_index was bound.
        // Do NOT call record_fill_seen yet; buffer it for automatic replay on index_oid.
        if cloid.is_none() && !trade.order_id.is_empty() {
            if g.is_fill_seen(&trade) {
                return None;
            }
            if !g.buffer_orphan_fill(trade.clone()) {
                return None;
            }
            g.last_fill_ts
                .insert((trade.account_id.clone(), trade.symbol.clone()), ts);
            return Some((trade, None));
        }

        if !g.record_fill_seen(&trade) {
            return None;
        }
        g.last_fill_ts
            .insert((trade.account_id.clone(), trade.symbol.clone()), ts);

        let updated = if let Some(ref cloid) = cloid {
            g.missing_strikes.remove(cloid);
            g.unresolved_strikes.remove(cloid);
            g.synthetic_fills.remove(cloid);
            let real_vwap = g.accumulate_real_fill_vwap(cloid, trade.quantity, trade.price);
            if let Some(order) = g.active.get_mut(cloid) {
                if !trade.order_id.is_empty() && order.order_id.is_empty() {
                    order.order_id = trade.order_id.clone();
                }
                let _ = order.apply_fill(trade.quantity, trade.price, ts);
                if let Some(vwap) = real_vwap {
                    order.average_fill_price = Some(vwap);
                }
                let oid = order.order_id.clone();
                let acc = order.account_id.clone();
                g.index_oid(&acc, &oid, cloid);
                g.archive_if_terminal(cloid)
            } else if let Some(order) = g
                .history
                .iter_mut()
                .find(|o| o.client_order_id == *cloid)
            {
                // Late partial fill after terminal archival: accumulate in-place without
                // ever regressing the terminal status.
                apply_late_fill_to_archived(order, trade.quantity, trade.price, ts);
                if let Some(vwap) = real_vwap {
                    order.average_fill_price = Some(vwap);
                }
                Some(order.clone())
            } else {
                None
            }
        } else {
            None
        };

        Some((trade, updated))
    }

    /// Increment and return consecutive missing-order reconcile strikes for `cloid`.
    pub fn record_missing_strike(&self, cloid: &str) -> u32 {
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let entry = g.missing_strikes.entry(cloid.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    /// Clear consecutive missing-order reconcile strikes for `cloid`.
    pub fn clear_missing_strike(&self, cloid: &str) {
        self.inner
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .missing_strikes
            .remove(cloid);
    }

    /// Increment and return consecutive `NotFound` strikes for an `Unresolved` order.
    pub fn record_unresolved_strike(&self, cloid: &str) -> u32 {
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let entry = g.unresolved_strikes.entry(cloid.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    /// Clear consecutive `NotFound` strikes for an `Unresolved` order.
    pub fn clear_unresolved_strike(&self, cloid: &str) {
        self.inner
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .unresolved_strikes
            .remove(cloid);
    }

    /// Record a local synthetic fill placeholder (`trade_id` must start with `"local:"`).
    ///
    /// Ignored if real fills have already been recorded for `cloid`. Never feeds
    /// `real_fill_vwap` or real-fill dedup sets; automatically cleared when a real
    /// fill for the same order arrives via [`Self::apply_trade_fill`].
    pub fn record_synthetic_fill(&self, cloid: &str, fill: TradeInfo) -> bool {
        if !fill.trade_id.starts_with("local:") || !fill.quantity.is_finite() || fill.quantity <= 0.0 {
            return false;
        }
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if g.real_fill_vwap.contains_key(cloid) {
            return false;
        }
        g.synthetic_fills.insert(cloid.to_string(), fill);
        true
    }

    /// Inspect any active local synthetic fill placeholder for `cloid`.
    pub fn get_synthetic_fill(&self, cloid: &str) -> Option<TradeInfo> {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .synthetic_fills
            .get(cloid)
            .cloned()
    }

    /// Timestamp (unix ms) of the latest fill recorded for `(account_id, symbol)`.
    pub fn last_fill_ts(&self, account_id: &str, symbol: &str) -> Option<i64> {
        self.inner
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .last_fill_ts
            .get(&(account_id.to_string(), symbol.to_string()))
            .copied()
    }

    /// Look up an order (active or history) by `client_order_id`.
    pub fn get_by_cloid(&self, cloid: &str) -> Option<OrderInfo> {
        let g = self.inner.read().unwrap_or_else(|e| e.into_inner());
        if let Some(o) = g.active.get(cloid) {
            return Some(o.clone());
        }
        g.history
            .iter()
            .find(|o| o.client_order_id == cloid)
            .cloned()
    }

    /// Look up an order (active or history) by `(account_id, order_id)`.
    pub fn get_by_oid(&self, account_id: &str, order_id: &str) -> Option<OrderInfo> {
        let g = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let cloid = g
            .oid_index
            .get(&(account_id.to_string(), order_id.to_string()))?;
        if let Some(o) = g.active.get(cloid) {
            return Some(o.clone());
        }
        g.history
            .iter()
            .find(|o| o.client_order_id == *cloid)
            .cloned()
    }

    /// Look up an order by either `client_order_id` or `order_id`.
    pub fn get_by_cloid_or_oid(&self, account_id: &str, id: &str) -> Option<OrderInfo> {
        self.get_by_cloid(id)
            .or_else(|| self.get_by_oid(account_id, id))
    }

    /// All currently active (non-terminal) orders, optionally filtered by `account_id`.
    pub fn active_orders(&self, account_id: Option<&str>) -> Vec<OrderInfo> {
        let g = self.inner.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<OrderInfo> = g
            .active
            .values()
            .filter(|o| account_id.is_none_or(|acc| o.account_id == acc))
            .cloned()
            .collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.created_at));
        out
    }

    /// Terminal order history (newest first), optionally filtered by `account_id`.
    pub fn history_orders(&self, account_id: Option<&str>, limit: usize) -> Vec<OrderInfo> {
        let g = self.inner.read().unwrap_or_else(|e| e.into_inner());
        g.history
            .iter()
            .filter(|o| account_id.is_none_or(|acc| o.account_id == acc))
            .take(limit)
            .cloned()
            .collect()
    }

    /// Active `Unresolved` orders whose `updated_at` is older than `min_age_ms`.
    pub fn unresolved_older_than(&self, min_age_ms: i64, now_ms_val: i64) -> Vec<OrderInfo> {
        let g = self.inner.read().unwrap_or_else(|e| e.into_inner());
        g.active
            .values()
            .filter(|o| {
                o.status == OrderStatus::Unresolved && now_ms_val - o.updated_at >= min_age_ms
            })
            .cloned()
            .collect()
    }

    /// Export active + terminal orders for persistence.
    pub fn export_snapshot(&self) -> OrderSnapshot {
        let g = self.inner.read().unwrap_or_else(|e| e.into_inner());
        OrderSnapshot {
            active: g.active.values().cloned().collect(),
            history: g.history.iter().cloned().collect(),
        }
    }

    /// Hydrate orders from persisted storage on startup.
    pub fn hydrate_snapshot(&self, snapshot: OrderSnapshot) {
        let mut g = self.inner.write().unwrap_or_else(|e| e.into_inner());
        for order in snapshot.active {
            g.index_oid(&order.account_id, &order.order_id, &order.client_order_id);
            if order.status.is_terminal() {
                g.push_history(order);
            } else {
                g.active.insert(order.client_order_id.clone(), order);
            }
        }
        for order in snapshot.history.into_iter().rev() {
            g.index_oid(&order.account_id, &order.order_id, &order.client_order_id);
            g.push_history(order);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_pending(cloid: &str) -> OrderInfo {
        OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Pending,
            price: Some(90000.0),
            quantity: 0.01,
            filled_quantity: 0.0,
            remaining_quantity: 0.01,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".to_string(),
            created_at: 1000,
            updated_at: 1000,
        }
    }

    #[test]
    fn duplicate_cloid_rejected_and_reverse_index_resolves() {
        let store = OrderStore::new();
        store.insert_pending(sample_pending("c-1")).unwrap();
        assert!(store.insert_pending(sample_pending("c-1")).is_err());

        store
            .transition("c-1", OrderStatus::Submitted, None, 1010)
            .unwrap();
        let wire = Order {
            order_id: "oid-99".to_string(),
            client_order_id: "c-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 0.01,
            price: Some(90000.0),
            status: OrderStatus::Open,
            ts: 1020,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.0,
            average_fill_price: None,
        };
        let updated = store.upsert_from_venue_order(&wire);
        assert_eq!(updated.status, OrderStatus::Open);
        assert_eq!(
            store
                .get_by_oid("acc-1", "oid-99")
                .unwrap()
                .client_order_id,
            "c-1"
        );
    }

    #[test]
    fn fill_dedup_and_terminal_archival() {
        let store = OrderStore::new();
        store.insert_pending(sample_pending("c-2")).unwrap();
        store
            .transition("c-2", OrderStatus::Submitted, None, 1001)
            .unwrap();
        store.upsert_from_venue_order(&Order {
            order_id: "oid-200".to_string(),
            client_order_id: "c-2".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 0.01,
            price: Some(90000.0),
            status: OrderStatus::Open,
            ts: 1002,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.0,
            average_fill_price: None,
        });

        let fill = TradeInfo {
            trade_id: "t-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            order_id: "oid-200".to_string(),
            client_order_id: String::new(), // resolved via oid_index!
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            price: 89950.0,
            quantity: 0.01,
            fee: Some(0.1),
            fee_currency: Some("USDC".to_string()),
            timestamp: 1050,
        };

        let (_, order) = store.apply_trade_fill(fill.clone()).expect("first fill");
        let order = order.expect("matched order");
        assert_eq!(order.status, OrderStatus::Filled);
        assert!(!store.has_active_cloid("c-2"));
        assert_eq!(store.history_orders(Some("acc-1"), 10).len(), 1);

        // Duplicate fill must be ignored.
        assert!(store.apply_trade_fill(fill).is_none());
    }

    #[test]
    fn history_is_capped_at_max_history() {
        let store = OrderStore::new();
        for i in 0..(MAX_HISTORY + 25) {
            let cloid = format!("c-{i}");
            store.insert_pending(sample_pending(&cloid)).unwrap();
            store
                .transition(&cloid, OrderStatus::Failed, Some("err".into()), 2000 + i as i64)
                .unwrap();
        }
        assert_eq!(store.history_orders(None, MAX_HISTORY + 100).len(), MAX_HISTORY);
        assert!(store.active_orders(None).is_empty());
    }

    #[test]
    fn real_fill_vwap_is_immune_to_snapshot_limit_price_or_zero_overwrite() {
        let store = OrderStore::new();
        let mut ord = sample_pending("c-vwap");
        ord.quantity = 1.0;
        ord.remaining_quantity = 1.0;
        ord.price = Some(90_000.0);
        store.insert_pending(ord).unwrap();
        store
            .transition("c-vwap", OrderStatus::Submitted, None, 1001)
            .unwrap();
        store.upsert_from_venue_order(&Order {
            order_id: "oid-vwap".into(),
            client_order_id: "c-vwap".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: 1.0,
            price: Some(90_000.0),
            status: OrderStatus::Open,
            ts: 1002,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.0,
            average_fill_price: None,
        });

        // Two partial real fills: 0.4 @ 89000 + 0.2 @ 89600 -> VWAP = (35600 + 17920) / 0.6 = 89200.0
        store
            .apply_trade_fill(TradeInfo {
                trade_id: "tf-1".into(),
                exchange_id: "hyperliquid".into(),
                order_id: "oid-vwap".into(),
                client_order_id: "c-vwap".into(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 89_000.0,
                quantity: 0.4,
                fee: None,
                fee_currency: None,
                timestamp: 1010,
            })
            .expect("fill 1");
        let (_, after2) = store
            .apply_trade_fill(TradeInfo {
                trade_id: "tf-2".into(),
                exchange_id: "hyperliquid".into(),
                order_id: "oid-vwap".into(),
                client_order_id: "c-vwap".into(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                price: 89_600.0,
                quantity: 0.2,
                fee: None,
                fee_currency: None,
                timestamp: 1020,
            })
            .expect("fill 2");
        let vwap = after2.unwrap().average_fill_price.unwrap();
        assert!((vwap - 89_200.0).abs() < 1e-6);

        // Subsequent REST/WS order snapshot reporting limit price (90000) or 0.0 must NOT overwrite VWAP.
        let snap1 = store.upsert_from_venue_order(&Order {
            order_id: "oid-vwap".into(),
            client_order_id: "c-vwap".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: 1.0,
            price: Some(90_000.0),
            status: OrderStatus::PartiallyFilled,
            ts: 1030,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.7,
            average_fill_price: Some(90_000.0),
        });
        assert!((snap1.average_fill_price.unwrap() - 89_200.0).abs() < 1e-6);

        let snap2 = store.upsert_from_venue_order(&Order {
            order_id: "oid-vwap".into(),
            client_order_id: "c-vwap".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            quantity: 1.0,
            price: Some(90_000.0),
            status: OrderStatus::PartiallyFilled,
            ts: 1040,
            trigger_px: None,
            tpsl: None,
            filled_quantity: 0.8,
            average_fill_price: Some(0.0),
        });
        assert!((snap2.average_fill_price.unwrap() - 89_200.0).abs() < 1e-6);
    }

    #[test]
    fn missing_strikes_increment_and_clear_on_update() {
        let store = OrderStore::new();
        assert_eq!(store.record_missing_strike("c-strike"), 1);
        assert_eq!(store.record_missing_strike("c-strike"), 2);
        store.clear_missing_strike("c-strike");
        assert_eq!(store.record_missing_strike("c-strike"), 1);
    }

    #[test]
    fn synthetic_fill_replaced_by_real_fill_without_polluting_vwap() {
        let store = OrderStore::new();
        let mut info = sample_pending("cloid-syn");
        info.quantity = 1.0;
        info.remaining_quantity = 1.0;
        store.insert_pending(info).unwrap();

        let syn = TradeInfo {
            trade_id: "local:oid-syn".into(),
            order_id: "oid-syn".into(),
            client_order_id: "cloid-syn".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            price: 90000.0,
            quantity: 0.5,
            fee: None,
            fee_currency: None,
            timestamp: 1000,
        };
        assert!(store.record_synthetic_fill("cloid-syn", syn.clone()));
        assert!(store.get_synthetic_fill("cloid-syn").is_some());

        // Real fill arrives at 90100 -> clears synthetic placeholder and sets real VWAP = 90100.
        let real = TradeInfo {
            trade_id: "exch-fill-1".into(),
            price: 90100.0,
            quantity: 0.5,
            timestamp: 1005,
            ..syn.clone()
        };
        let (_, updated) = store.apply_trade_fill(real).unwrap();
        assert!(store.get_synthetic_fill("cloid-syn").is_none());
        let ord = updated.unwrap();
        assert!((ord.average_fill_price.unwrap() - 90100.0).abs() < 1e-9);

        // Subsequent synthetic fill is ignored once real fill exists.
        assert!(!store.record_synthetic_fill("cloid-syn", syn));
    }

    #[test]
    fn unresolved_strikes_increment_and_clear() {
        let store = OrderStore::new();
        assert_eq!(store.record_unresolved_strike("c-u1"), 1);
        assert_eq!(store.record_unresolved_strike("c-u1"), 2);
        store.clear_unresolved_strike("c-u1");
        assert_eq!(store.record_unresolved_strike("c-u1"), 1);
    }
}
