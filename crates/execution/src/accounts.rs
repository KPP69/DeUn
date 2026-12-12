//! Connected account registry and private venue lifecycle manager.
//!
//! Owns every active [`PrivateVenue`] handle, consumes its outbound
//! [`PrivateEvent`] stream, maintains live [`AccountLive`] snapshots, feeds
//! WS order/fill pushes into [`OrderStore`], and broadcasts [`ExecutionEvent`]s.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use deun_core::{AccountLive, PrivateEvent, PrivateVenue, VenueError};
use deun_venues::PrivateVenueConfig;
use tokio::sync::{broadcast, mpsc};
use tokio::task::JoinHandle;

use crate::orders::OrderStore;
use crate::{ExecutionEvent, ExecutionEventTx};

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

    /// Build, connect, and start the private sync loop for an account using the venue registry.
    pub async fn connect_account(
        &self,
        account_id: String,
        exchange_id: String,
        creds: &serde_json::Value,
    ) -> Result<(), String> {
        let cfg = PrivateVenueConfig {
            account_id: account_id.clone(),
            events_tx: self.private_tx.clone(),
        };
        let venue = deun_venues::build_private_venue(&exchange_id, creds, cfg)?;
        self.register_venue(account_id.clone(), exchange_id.clone(), venue, true)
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
        self.disconnect_account(&account_id).await;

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
        self.leverage_cache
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
}
