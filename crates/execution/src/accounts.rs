//! Connected account registry and private venue lifecycle manager.
//!
//! Owns every active [`PrivateVenue`] handle, consumes its outbound
//! [`PrivateEvent`] stream, maintains live [`AccountLive`] snapshots, feeds
//! WS order/fill pushes into [`OrderStore`], and broadcasts [`ExecutionEvent`]s.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};

use deun_core::{AccountLive, LivePosition, PrivateEvent, PrivateVenue, VenueError};
use deun_venues::common::now_ms;
use deun_venues::PrivateVenueConfig;
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

use crate::orders::OrderStore;
use crate::{ExecutionEvent, ExecutionEventTx};

struct ConnectingGuard {
    set: Arc<Mutex<HashSet<String>>>,
    account_id: String,
}

impl Drop for ConnectingGuard {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.account_id);
    }
}

struct AccountSlot {
    exchange_id: String,
    venue: Arc<dyn PrivateVenue>,
    live: Option<AccountLive>,
    task: Option<JoinHandle<()>>,
}

/// Manages all connected private venue instances and their live account state.
pub struct AccountManager {
    slots: Arc<RwLock<HashMap<String, AccountSlot>>>,
    orders: Arc<OrderStore>,
    private_tx: mpsc::UnboundedSender<PrivateEvent>,
    events_tx: ExecutionEventTx,
    pending_rx: Mutex<Option<mpsc::UnboundedReceiver<PrivateEvent>>>,
    consumer_task: RwLock<Option<JoinHandle<()>>>,
    /// In-memory leverage cache keyed by `(account_id, symbol)` for 0ms hot-path checks.
    leverage_cache: RwLock<HashMap<(String, String), u32>>,
    /// Saved `(exchange_id, creds)` per connected account for hot proxy reconnects.
    reconnect_specs: RwLock<HashMap<String, (String, serde_json::Value)>>,
    /// Single source of truth for per-account `(maker_fee_pct, taker_fee_pct)` in memory.
    fee_rates: RwLock<HashMap<String, (f64, f64)>>,
    /// Per-account lifecycle mutex serializing connect / disconnect / reconnect.
    lifecycle_locks: RwLock<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Accounts currently in the middle of a `connect_account` call (re-entrancy guard).
    connecting: Arc<Mutex<HashSet<String>>>,
    /// Cumulative filled quantity already applied locally per `(account_id, order_key)`.
    applied_cum_fill: RwLock<HashMap<(String, String), f64>>,
}

impl AccountManager {
    /// Create a new account manager and start consuming outbound [`PrivateEvent`]s.
    pub fn new(orders: Arc<OrderStore>, events_tx: ExecutionEventTx) -> Self {
        let (private_tx, private_rx) = mpsc::unbounded_channel();
        let slots: Arc<RwLock<HashMap<String, AccountSlot>>> =
            Arc::new(RwLock::new(HashMap::new()));

        let (pending_rx, consumer_task) = if tokio::runtime::Handle::try_current().is_ok() {
            let consumer = spawn_event_consumer(
                private_rx,
                Arc::clone(&slots),
                Arc::clone(&orders),
                events_tx.clone(),
            );
            (None, Some(consumer))
        } else {
            (Some(private_rx), None)
        };

        Self {
            slots,
            orders,
            private_tx,
            events_tx,
            pending_rx: Mutex::new(pending_rx),
            consumer_task: RwLock::new(consumer_task),
            leverage_cache: RwLock::new(HashMap::new()),
            reconnect_specs: RwLock::new(HashMap::new()),
            fee_rates: RwLock::new(HashMap::new()),
            lifecycle_locks: RwLock::new(HashMap::new()),
            connecting: Arc::new(Mutex::new(HashSet::new())),
            applied_cum_fill: RwLock::new(HashMap::new()),
        }
    }

    /// Store or update `(maker_fee_pct, taker_fee_pct)` for an account.
    pub fn set_account_fees(&self, account_id: &str, maker_fee_pct: f64, taker_fee_pct: f64) {
        let maker = if maker_fee_pct.is_finite() && maker_fee_pct >= 0.0 {
            maker_fee_pct
        } else {
            0.0
        };
        let taker = if taker_fee_pct.is_finite() && taker_fee_pct >= 0.0 {
            taker_fee_pct
        } else {
            0.0
        };
        self.fee_rates
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(account_id.to_string(), (maker, taker));
    }

    /// Remove cached fee rates for a deleted account.
    pub fn remove_account_fees(&self, account_id: &str) {
        self.fee_rates
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(account_id);
    }

    /// Read `(maker_fee_pct, taker_fee_pct)` for an account, defaulting to `(0.0, 0.0)`.
    pub fn get_account_fees(&self, account_id: &str) -> (f64, f64) {
        self.fee_rates
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(account_id)
            .copied()
            .unwrap_or((0.0, 0.0))
    }

    /// Read the account's Taker fee in basis points (`taker_fee_pct.max(0.0) * 100.0`).
    pub fn account_taker_fee_bps(&self, account_id: &str) -> f64 {
        let (_, taker) = self.get_account_fees(account_id);
        taker.max(0.0) * 100.0
    }

    /// Look up the account's Taker fee in bps if explicitly registered in `fee_rates`.
    pub fn lookup_account_taker_fee_bps(&self, account_id: &str) -> Option<f64> {
        self.fee_rates
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(account_id)
            .map(|&(_, taker)| taker.max(0.0) * 100.0)
    }

    /// Outbound [`PrivateEvent`] sender shared with all connected venues.
    pub fn private_event_tx(&self) -> mpsc::UnboundedSender<PrivateEvent> {
        self.private_tx.clone()
    }

    /// Subscribe to [`ExecutionEvent`] broadcasts.
    pub fn subscribe(&self) -> broadcast::Receiver<ExecutionEvent> {
        self.events_tx.subscribe()
    }

    /// Shared reference to the underlying [`OrderStore`].
    pub fn orders(&self) -> Arc<OrderStore> {
        Arc::clone(&self.orders)
    }

    fn lifecycle_lock(&self, account_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        if let Some(lock) = self
            .lifecycle_locks
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(account_id)
            .cloned()
        {
            return lock;
        }
        let mut g = self
            .lifecycle_locks
            .write()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(
            g.entry(account_id.to_string())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    /// Build, connect, and start the private sync loop for an account using the venue registry.
    pub async fn connect_account(
        &self,
        account_id: String,
        exchange_id: String,
        creds: &serde_json::Value,
    ) -> Result<(), String> {
        {
            let mut connecting = self.connecting.lock().unwrap_or_else(|e| e.into_inner());
            if !connecting.insert(account_id.clone()) {
                return Err("该账户正在连接中，请稍候".to_string());
            }
        }
        let _conn_guard = ConnectingGuard {
            set: Arc::clone(&self.connecting),
            account_id: account_id.clone(),
        };
        let lock = self.lifecycle_lock(&account_id);
        let _life_guard = lock.lock().await;

        let cfg = PrivateVenueConfig {
            account_id: account_id.clone(),
            events_tx: self.private_tx.clone(),
        };
        let venue = deun_venues::build_private_venue(&exchange_id, creds, cfg)?;
        self.register_venue_locked(account_id.clone(), exchange_id.clone(), venue, true)
            .await?;
        self.reconnect_specs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(account_id, (exchange_id, creds.clone()));
        Ok(())
    }

    /// Register a pre-constructed [`PrivateVenue`] (used by [`Self::connect_account`] and unit tests).
    pub async fn register_venue(
        &self,
        account_id: String,
        exchange_id: String,
        venue: Arc<dyn PrivateVenue>,
        spawn_run_loop: bool,
    ) -> Result<(), String> {
        let lock = self.lifecycle_lock(&account_id);
        let _life_guard = lock.lock().await;
        self.register_venue_locked(account_id, exchange_id, venue, spawn_run_loop)
            .await
    }

    async fn register_venue_locked(
        &self,
        account_id: String,
        exchange_id: String,
        venue: Arc<dyn PrivateVenue>,
        spawn_run_loop: bool,
    ) -> Result<(), String> {
        // Lazily start event consumer if AccountManager::new() ran before Tokio started.
        if let Some(rx) = self.pending_rx.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let consumer = spawn_event_consumer(
                rx,
                Arc::clone(&self.slots),
                Arc::clone(&self.orders),
                self.events_tx.clone(),
            );
            *self.consumer_task.write().unwrap_or_else(|e| e.into_inner()) = Some(consumer);
        }

        // Disconnect any previous instance for the same account_id first.
        self.disconnect_account_locked(&account_id).await;

        venue.connect().await.map_err(|e| e.to_string())?;

        let task = if spawn_run_loop {
            let v = Arc::clone(&venue);
            Some(tokio::spawn(async move {
                v.run().await;
            }))
        } else {
            None
        };

        let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
        g.insert(
            account_id,
            AccountSlot {
                exchange_id,
                venue,
                live: None,
                task,
            },
        );
        Ok(())
    }

    /// Disconnect one account and stop its background sync loop.
    pub async fn disconnect_account(&self, account_id: &str) {
        let lock = self.lifecycle_lock(account_id);
        let _life_guard = lock.lock().await;
        self.disconnect_account_locked(account_id).await;
    }

    async fn disconnect_account_locked(&self, account_id: &str) {
        self.leverage_cache
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(acc, _), _| acc != account_id);
        self.applied_cum_fill
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(acc, _), _| acc != account_id);
        self.reconnect_specs
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(account_id);
        let removed = self
            .slots
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(account_id);
        if let Some(slot) = removed {
            if let Some(task) = slot.task {
                task.abort();
            }
            let _ = slot.venue.disconnect().await;
        }
    }

    /// Ensure `leverage` is aligned for `(account_id, symbol)` with an in-memory cache.
    ///
    /// - Cache hit: returns immediately in 0ms without network I/O.
    /// - Cache miss: invokes `venue.set_leverage(symbol, leverage)`:
    ///   - `Ok(())`: stores in cache.
    ///   - `Err(VenueError::Unsupported(_))`: silently skips and caches so future orders aren't blocked.
    ///   - Other errors: evicts cache entry, logs warning, and returns the error.
    pub async fn ensure_leverage(
        &self,
        account_id: &str,
        symbol: &str,
        leverage: u32,
    ) -> Result<(), VenueError> {
        if leverage == 0 {
            return Ok(());
        }
        let key = (account_id.to_string(), symbol.to_string());
        if let Some(&cached) = self
            .leverage_cache
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key)
            && cached == leverage
        {
            return Ok(());
        }

        let venue = self.get_venue(account_id).ok_or_else(|| {
            VenueError::rejected(format!("账户未连接：{account_id}"))
        })?;

        match venue.set_leverage(symbol, leverage).await {
            Ok(()) => {
                self.leverage_cache
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(key, leverage);
                Ok(())
            }
            Err(VenueError::Unsupported(reason)) => {
                tracing::debug!(
                    "[execution] venue skips set_leverage for {account_id}/{symbol} ({leverage}x): {reason}"
                );
                self.leverage_cache
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(key, leverage);
                Ok(())
            }
            Err(e) => {
                self.leverage_cache
                    .write()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&key);
                tracing::warn!(
                    "[execution] ensure_leverage failed for {account_id}/{symbol} ({leverage}x): {e}"
                );
                Err(e)
            }
        }
    }

    /// Clear cached leverage entry for `(account_id, symbol)`.
    pub fn clear_leverage_cache(&self, account_id: &str, symbol: &str) {
        self.leverage_cache
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(account_id.to_string(), symbol.to_string()));
    }

    /// Orderly reconnect all currently connected accounts (e.g. after a hot proxy change).
    ///
    /// Strictly reconnects WS/REST sessions only — NEVER cancels orders or closes positions.
    pub async fn reconnect_all_accounts(&self) -> usize {
        let specs: Vec<(String, String, serde_json::Value)> = {
            let g = self
                .reconnect_specs
                .read()
                .unwrap_or_else(|e| e.into_inner());
            let mut out: Vec<_> = g
                .iter()
                .map(|(acc, (ex, creds))| (acc.clone(), ex.clone(), creds.clone()))
                .collect();
            out.sort_by(|a, b| a.0.cmp(&b.0));
            out
        };

        let mut reconnected = 0usize;
        for (account_id, exchange_id, creds) in specs {
            match self
                .connect_account(account_id.clone(), exchange_id.clone(), &creds)
                .await
            {
                Ok(()) => {
                    reconnected += 1;
                }
                Err(e) => {
                    tracing::warn!(
                        "[execution] reconnect_all_accounts failed for {account_id} ({exchange_id}): {e}"
                    );
                }
            }
        }
        reconnected
    }

    /// Disconnect all active accounts.
    pub async fn disconnect_all(&self) {
        let ids = self.connected_account_ids();
        for id in ids {
            self.disconnect_account(&id).await;
        }
    }

    /// Retrieve the connected [`PrivateVenue`] handle for `account_id`.
    pub fn get_venue(&self, account_id: &str) -> Option<Arc<dyn PrivateVenue>> {
        self.slots
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(account_id)
            .map(|s| Arc::clone(&s.venue))
    }

    /// Retrieve the exchange id registered for `account_id`.
    pub fn get_exchange_id(&self, account_id: &str) -> Option<String> {
        self.slots
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(account_id)
            .map(|s| s.exchange_id.clone())
    }

    /// Latest [`AccountLive`] snapshot for one account.
    pub fn get_live(&self, account_id: &str) -> Option<AccountLive> {
        self.slots
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(account_id)
            .and_then(|s| s.live.clone())
    }

    /// All latest [`AccountLive`] snapshots sorted by `account_id`.
    pub fn all_live(&self) -> Vec<AccountLive> {
        let g = self.slots.read().unwrap_or_else(|e| e.into_inner());
        let mut out: Vec<AccountLive> = g.values().filter_map(|s| s.live.clone()).collect();
        out.sort_by(|a, b| a.account_id.cmp(&b.account_id));
        out
    }

    /// Signed live position quantity (`> 0` long, `< 0` short, `0.0` flat) from the latest snapshot.
    pub fn position_qty(&self, account_id: &str, symbol: &str) -> f64 {
        let g = self.slots.read().unwrap_or_else(|e| e.into_inner());
        let Some(live) = g.get(account_id).and_then(|s| s.live.as_ref()) else {
            return 0.0;
        };
        live.positions
            .iter()
            .filter(|p| p.symbol == symbol)
            .map(|p| {
                let qty = p.qty.abs();
                if p.side.eq_ignore_ascii_case("sell") || p.side.eq_ignore_ascii_case("short") {
                    -qty
                } else {
                    qty
                }
            })
            .sum()
    }

    /// Immediately apply a synchronous order fill delta to the local live position
    /// cache before WS/REST snapshots arrive, deduplicated by cumulative filled qty
    /// per `(account_id, order_key)`. Returns the applied positive delta quantity.
    pub fn apply_immediate_fill_delta(
        &self,
        account_id: &str,
        order_key: &str,
        symbol: &str,
        side: &str,
        cum_filled_qty: f64,
        fill_price: f64,
    ) -> f64 {
        if !cum_filled_qty.is_finite() || cum_filled_qty <= 0.0 || order_key.is_empty() {
            return 0.0;
        }
        let delta = {
            let mut map = self
                .applied_cum_fill
                .write()
                .unwrap_or_else(|e| e.into_inner());
            if map.len() > 2048 {
                map.clear();
            }
            let key = (account_id.to_string(), order_key.to_string());
            let prev = map.get(&key).copied().unwrap_or(0.0);
            let d = (cum_filled_qty - prev).max(0.0);
            if d <= 1e-12 {
                return 0.0;
            }
            map.insert(key, cum_filled_qty);
            d
        };

        let signed_delta =
            if side.eq_ignore_ascii_case("sell") || side.eq_ignore_ascii_case("short") {
                -delta
            } else {
                delta
            };
        let valid_px = if fill_price.is_finite() && fill_price > 0.0 {
            Some(fill_price)
        } else {
            None
        };

        let updated_live = {
            let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
            let Some(slot) = g.get_mut(account_id) else {
                return delta;
            };
            let adapter_id = slot.exchange_id.clone();
            let live = slot.live.get_or_insert_with(|| AccountLive {
                account_id: account_id.to_string(),
                adapter_id,
                wallet_key: None,
                status: "connected".to_string(),
                latency_ms: None,
                equity_usd: 0.0,
                available_usd: None,
                pnl_usd: None,
                currency: "USDC".to_string(),
                positions: Vec::new(),
                error: None,
                source: "rest".to_string(),
                degraded: false,
                ts: now_ms(),
            });

            let mut cur_signed = 0.0f64;
            let mut prev_entry = 0.0f64;
            let mut prev_mark = 0.0f64;
            for p in live.positions.iter().filter(|p| p.symbol == symbol) {
                let q = p.qty.abs();
                if p.side.eq_ignore_ascii_case("sell") || p.side.eq_ignore_ascii_case("short") {
                    cur_signed -= q;
                } else {
                    cur_signed += q;
                }
                if p.entry_price.is_finite() && p.entry_price > 0.0 {
                    prev_entry = p.entry_price;
                }
                if p.mark_price.is_finite() && p.mark_price > 0.0 {
                    prev_mark = p.mark_price;
                }
            }
            live.positions.retain(|p| p.symbol != symbol);

            let new_signed = cur_signed + signed_delta;
            if new_signed.abs() > 1e-12 {
                let new_entry = if cur_signed * signed_delta > 0.0 {
                    if let Some(px) = valid_px
                        && prev_entry > 0.0
                    {
                        (cur_signed.abs() * prev_entry + delta * px) / new_signed.abs()
                    } else {
                        valid_px.unwrap_or(prev_entry)
                    }
                } else if cur_signed.abs() <= 1e-12 || cur_signed * new_signed < 0.0 {
                    valid_px.unwrap_or(prev_entry)
                } else {
                    prev_entry
                };
                live.positions.push(LivePosition {
                    symbol: symbol.to_string(),
                    side: if new_signed > 0.0 {
                        "long".to_string()
                    } else {
                        "short".to_string()
                    },
                    qty: new_signed.abs(),
                    entry_price: new_entry,
                    mark_price: if prev_mark > 0.0 {
                        prev_mark
                    } else {
                        valid_px.unwrap_or(new_entry)
                    },
                    unrealized_pnl: 0.0,
                });
            }
            live.ts = now_ms();
            Some(live.clone())
        };

        if let Some(live) = updated_live {
            let _ = self
                .events_tx
                .send(ExecutionEvent::AccountLiveUpdated(Box::new(live)));
        }
        delta
    }

    /// Overwrite only cached `positions` (and `ts`) for an already-initialized account
    /// snapshot using an authoritative REST positions list.
    ///
    /// - Preserves `available_usd`, `equity_usd`, `pnl_usd`, `status`, and `degraded`.
    /// - Strictly a no-op when `slot.live` is `None` (preserves cold-start guard).
    pub fn sync_positions_from_rest(&self, account_id: &str, positions: Vec<LivePosition>) {
        let updated_live = {
            let mut g = self.slots.write().unwrap_or_else(|e| e.into_inner());
            let Some(slot) = g.get_mut(account_id) else {
                return;
            };
            let Some(live) = slot.live.as_mut() else {
                return;
            };
            live.positions = positions;
            live.ts = now_ms();
            Some(live.clone())
        };
        if let Some(live) = updated_live {
            let _ = self
                .events_tx
                .send(ExecutionEvent::AccountLiveUpdated(Box::new(live)));
        }
    }

    /// Connected account ids in deterministic order.
    pub fn connected_account_ids(&self) -> Vec<String> {
        let g = self.slots.read().unwrap_or_else(|e| e.into_inner());
        let mut ids: Vec<String> = g.keys().cloned().collect();
        ids.sort();
        ids
    }

    /// Wake the private venue sync loop for an account after a write.
    pub fn wake_sync(&self, account_id: &str) {
        if let Some(venue) = self.get_venue(account_id) {
            venue.wake_sync();
        }
    }

    pub fn is_ws_healthy(&self, account_id: &str) -> bool {
        self.get_venue(account_id).is_some_and(|v| v.ws_healthy())
    }

    pub fn is_ws_degraded(&self, account_id: &str) -> bool {
        self.get_venue(account_id).is_some_and(|v| v.ws_degraded())
    }
}

impl Drop for AccountManager {
    fn drop(&mut self) {
        if let Ok(mut task) = self.consumer_task.write()
            && let Some(h) = task.take()
        {
            h.abort();
        }
        if let Ok(mut slots) = self.slots.write() {
            for (_, slot) in slots.drain() {
                if let Some(h) = slot.task {
                    h.abort();
                }
            }
        }
    }
}

fn spawn_event_consumer(
    mut rx: mpsc::UnboundedReceiver<PrivateEvent>,
    slots: Arc<RwLock<HashMap<String, AccountSlot>>>,
    orders: Arc<OrderStore>,
    events_tx: ExecutionEventTx,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(ev) = rx.recv().await {
            match ev {
                PrivateEvent::AccountUpdated(live) => {
                    {
                        let mut g = slots.write().unwrap_or_else(|e| e.into_inner());
                        if let Some(slot) = g.get_mut(&live.account_id) {
                            slot.live = Some(live.clone());
                        }
                    }
                    let _ = events_tx.send(ExecutionEvent::AccountLiveUpdated(Box::new(live)));
                }
                PrivateEvent::OrderUpdated(order) => {
                    let info = orders.upsert_from_venue_order(&order);
                    let _ = events_tx.send(ExecutionEvent::OrderUpdated(Box::new(info)));
                }
                PrivateEvent::FillReceived(trade) => {
                    if let Some((deduped_trade, updated_order)) = orders.apply_trade_fill(trade) {
                        if let Some(ref info) = updated_order {
                            let _ = events_tx.send(ExecutionEvent::OrderUpdated(Box::new(info.clone())));
                        }
                        let _ = events_tx.send(ExecutionEvent::FillApplied {
                            trade: Box::new(deduped_trade),
                            order: updated_order.map(Box::new),
                        });
                    }
                }
                PrivateEvent::ConnectionStateChanged {
                    account_id,
                    adapter_id,
                    status,
                    degraded,
                    error,
                    ts,
                } => {
                    {
                        let mut g = slots.write().unwrap_or_else(|e| e.into_inner());
                        if let Some(slot) = g.get_mut(&account_id)
                            && let Some(live) = slot.live.as_mut()
                        {
                            live.status = status.clone();
                            live.degraded = degraded;
                            live.error = error.clone();
                            live.ts = ts;
                        }
                    }
                    let _ = events_tx.send(ExecutionEvent::ConnectionStateChanged {
                        account_id,
                        adapter_id,
                        status,
                        degraded,
                        error,
                        ts,
                    });
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_fees_crud_and_taker_bps_conversion() {
        let (tx, _) = broadcast::channel(8);
        let orders = Arc::new(OrderStore::new());
        let accounts = AccountManager::new(orders, tx);

        assert_eq!(accounts.get_account_fees("acc-1"), (0.0, 0.0));
        assert_eq!(accounts.account_taker_fee_bps("acc-1"), 0.0);
        assert_eq!(accounts.lookup_account_taker_fee_bps("acc-1"), None);

        accounts.set_account_fees("acc-1", 0.01, 0.035);
        assert_eq!(accounts.get_account_fees("acc-1"), (0.01, 0.035));
        assert!((accounts.account_taker_fee_bps("acc-1") - 3.5).abs() < 1e-9);
        assert!((accounts.lookup_account_taker_fee_bps("acc-1").unwrap() - 3.5).abs() < 1e-9);

        // Updating back to 0 must be preserved as an explicit Some(0.0).
        accounts.set_account_fees("acc-1", 0.0, 0.0);
        assert_eq!(accounts.get_account_fees("acc-1"), (0.0, 0.0));
        assert_eq!(accounts.lookup_account_taker_fee_bps("acc-1"), Some(0.0));

        // Negative / NaN values clamp safely to 0.0.
        accounts.set_account_fees("acc-2", -1.0, f64::NAN);
        assert_eq!(accounts.get_account_fees("acc-2"), (0.0, 0.0));
        assert_eq!(accounts.account_taker_fee_bps("acc-2"), 0.0);

        accounts.remove_account_fees("acc-1");
        assert_eq!(accounts.lookup_account_taker_fee_bps("acc-1"), None);
    }


    struct DummyVenue(String);

    impl DummyVenue {
        fn new(id: &str) -> Self {
            Self(id.to_string())
        }
    }

    #[async_trait::async_trait]
    impl PrivateVenue for DummyVenue {
        fn id(&self) -> &str { &self.0 }
        fn name(&self) -> &str { &self.0 }
        async fn connect(&self) -> deun_core::VenueResult<()> { Ok(()) }
        async fn disconnect(&self) -> deun_core::VenueResult<()> { Ok(()) }
        async fn get_open_orders(&self, _: &str) -> deun_core::VenueResult<Vec<deun_core::Order>> { Ok(vec![]) }
        async fn place_order(&self, _: deun_core::OrderRequest) -> deun_core::VenueResult<deun_core::Order> {
            Err(VenueError::Unsupported("dummy"))
        }
        async fn cancel_order(&self, _: &str, _: &str, _: &str) -> deun_core::VenueResult<()> { Ok(()) }
        async fn query_order_by_cloid(&self, _: &str, _: &str) -> deun_core::VenueResult<deun_core::OrderInfo> {
            Err(VenueError::Unsupported("dummy"))
        }
        async fn query_order_by_oid(&self, _: &str, _: u64) -> deun_core::VenueResult<deun_core::OrderInfo> {
            Err(VenueError::Unsupported("dummy"))
        }
        async fn query_fills(&self, _: &str, _: &str) -> deun_core::VenueResult<Vec<deun_core::TradeInfo>> { Ok(vec![]) }
    }

    #[tokio::test]
    async fn apply_immediate_fill_delta_updates_position_and_is_idempotent() {
        let (tx, _rx) = broadcast::channel(16);
        let orders = Arc::new(OrderStore::new());
        let mgr = AccountManager::new(orders, tx);
        let venue = Arc::new(DummyVenue::new("hyperliquid"));
        mgr.register_venue("acc-1".into(), "hyperliquid".into(), venue, false)
            .await
            .unwrap();

        let d1 = mgr.apply_immediate_fill_delta("acc-1", "oid-1", "BTC", "buy", 0.5, 90000.0);
        assert!((d1 - 0.5).abs() < 1e-12);
        assert!((mgr.position_qty("acc-1", "BTC") - 0.5).abs() < 1e-12);

        // Duplicate cumulative qty -> 0 delta (idempotent).
        let d_dup = mgr.apply_immediate_fill_delta("acc-1", "oid-1", "BTC", "buy", 0.5, 90000.0);
        assert_eq!(d_dup, 0.0);
        assert!((mgr.position_qty("acc-1", "BTC") - 0.5).abs() < 1e-12);

        // Partial increase to 0.8 -> +0.3 delta.
        let d2 = mgr.apply_immediate_fill_delta("acc-1", "oid-1", "BTC", "buy", 0.8, 91000.0);
        assert!((d2 - 0.3).abs() < 1e-12);
        assert!((mgr.position_qty("acc-1", "BTC") - 0.8).abs() < 1e-12);

        // Sell 0.8 -> flat.
        let d3 = mgr.apply_immediate_fill_delta("acc-1", "oid-2", "BTC", "sell", 0.8, 91000.0);
        assert!((d3 - 0.8).abs() < 1e-12);
        assert_eq!(mgr.position_qty("acc-1", "BTC"), 0.0);
    }

    #[tokio::test]
    async fn concurrent_register_and_disconnect_never_leaks_multiple_slots() {
        let (tx, _rx) = broadcast::channel(16);
        let orders = Arc::new(OrderStore::new());
        let mgr = Arc::new(AccountManager::new(orders, tx));

        let mut handles = Vec::new();
        for i in 0..8 {
            let m = Arc::clone(&mgr);
            handles.push(tokio::spawn(async move {
                let v = Arc::new(DummyVenue::new("hyperliquid"));
                let _ = m
                    .register_venue("acc-race".into(), "hyperliquid".into(), v, false)
                    .await;
                if i % 3 == 0 {
                    m.disconnect_account("acc-race").await;
                }
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert!(mgr.connected_account_ids().len() <= 1);
    }

    #[tokio::test]
    async fn sync_positions_from_rest_updates_only_positions_and_skips_uninitialized() {
        let (tx, mut rx) = broadcast::channel(16);
        let orders = Arc::new(OrderStore::new());
        let mgr = AccountManager::new(orders, tx);
        let venue = Arc::new(DummyVenue::new("hyperliquid"));
        mgr.register_venue("acc-1".into(), "hyperliquid".into(), venue, false)
            .await
            .unwrap();

        // Cold-start guard: when slot.live is None, sync_positions_from_rest MUST be a no-op.
        mgr.sync_positions_from_rest(
            "acc-1",
            vec![LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty: 0.5,
                entry_price: 90000.0,
                mark_price: 90000.0,
                unrealized_pnl: 0.0,
            }],
        );
        assert!(mgr.get_live("acc-1").is_none());

        // Initialize slot.live with empty positions (e.g. transient WS flash-0).
        let ptx = mgr.private_event_tx();
        let _ = ptx.send(PrivateEvent::AccountUpdated(AccountLive {
            account_id: "acc-1".into(),
            adapter_id: "hyperliquid".into(),
            wallet_key: None,
            status: "connected".into(),
            latency_ms: Some(12),
            equity_usd: 10000.0,
            available_usd: Some(8200.0),
            pnl_usd: Some(125.5),
            currency: "USDC".into(),
            positions: vec![],
            error: None,
            source: "ws".into(),
            degraded: false,
            ts: 1000,
        }));
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        // Drain prior broadcast event(s).
        while rx.try_recv().is_ok() {}

        assert_eq!(mgr.position_qty("acc-1", "BTC"), 0.0);

        // Write back authoritative REST positions.
        mgr.sync_positions_from_rest(
            "acc-1",
            vec![LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty: 0.5,
                entry_price: 90000.0,
                mark_price: 90100.0,
                unrealized_pnl: 50.0,
            }],
        );

        let live = mgr.get_live("acc-1").expect("live snapshot must exist");
        assert!((mgr.position_qty("acc-1", "BTC") - 0.5).abs() < 1e-12);
        assert_eq!(live.available_usd, Some(8200.0));
        assert_eq!(live.equity_usd, 10000.0);
        assert_eq!(live.pnl_usd, Some(125.5));
        assert_eq!(live.status, "connected");
        assert!(!live.degraded);
        assert!(live.ts > 1000);

        // Must broadcast AccountLiveUpdated event.
        match rx.try_recv() {
            Ok(ExecutionEvent::AccountLiveUpdated(ev)) => {
                assert_eq!(ev.account_id, "acc-1");
                assert_eq!(ev.positions.len(), 1);
                assert!((ev.positions[0].qty - 0.5).abs() < 1e-12);
            }
            other => panic!("expected AccountLiveUpdated, got {other:?}"),
        }
    }
}
