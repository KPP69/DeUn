//! Connected account registry and private venue lifecycle manager.
//!
//! Owns every active [`PrivateVenue`] handle, consumes its outbound
//! [`PrivateEvent`] stream, maintains live [`AccountLive`] snapshots, feeds
//! WS order/fill pushes into [`OrderStore`], and broadcasts [`ExecutionEvent`]s.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use deun_core::{AccountLive, PrivateEvent, PrivateVenue};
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
    consumer_task: RwLock<Option<JoinHandle<()>>>,
}

impl AccountManager {
    /// Create a new account manager and start consuming outbound [`PrivateEvent`]s.
    pub fn new(orders: Arc<OrderStore>, events_tx: ExecutionEventTx) -> Self {
        let (private_tx, private_rx) = mpsc::unbounded_channel();
        let slots: Arc<RwLock<HashMap<String, AccountSlot>>> =
            Arc::new(RwLock::new(HashMap::new()));

        let consumer = spawn_event_consumer(
            private_rx,
            Arc::clone(&slots),
            Arc::clone(&orders),
            events_tx.clone(),
        );

        Self {
            slots,
            orders,
            private_tx,
            events_tx,
            consumer_task: RwLock::new(Some(consumer)),
        }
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
        self.register_venue(account_id, exchange_id, venue, true)
            .await
    }

    /// Register a pre-constructed [`PrivateVenue`] (used by [`Self::connect_account`] and unit tests).
    pub async fn register_venue(
        &self,
        account_id: String,
        exchange_id: String,
        venue: Arc<dyn PrivateVenue>,
        spawn_run_loop: bool,
    ) -> Result<(), String> {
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
