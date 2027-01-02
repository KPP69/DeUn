//! Per-account real-exchange sync manager.
//!
//! Owns the running adapters (one per connected account) and the latest
//! live snapshot map the frontend reads through `list_account_live`.
//! Adapters are built from the account row + vault credentials — signing
//! keys are passed only into the adapter's in-memory signer and never logged.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use serde_json::Value;

use crate::reconcile::ReconcileState;
use crate::core::types::{AccountLive, LivePosition};
use crate::store::accounts::AccountRow;
use crate::venues::ExchangeAdapter;

pub struct SyncManager {
    live: Arc<RwLock<HashMap<String, AccountLive>>>,
    running: Mutex<HashMap<String, Arc<dyn ExchangeAdapter>>>,
    /// Join handles of the spawned run loops, one per connected account.
    /// Aborting the handle is what makes delete/disconnect cleanup
    /// synchronous: without it the run task would keep its adapter clone
    /// (and the credentials inside it) alive until the next poll tick.
    tasks: Mutex<HashMap<String, tauri::async_runtime::JoinHandle<()>>>,
    /// Post-fill reconciliation grace shared with every adapter so
    /// their poll loops skip writes inside the window.
    reconcile: Arc<ReconcileState>,
    /// Cached `(account_id, symbol) -> leverage`: eliminates 100-400ms
    /// redundant `set_leverage` REST calls on every strategy signal. Cleared on
    /// account connect/disconnect or `set_leverage` failure.
    leverage_cache: RwLock<HashMap<(String, String), u32>>,
}

impl Default for SyncManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SyncManager {
    pub fn new() -> Self {
        Self {
            live: Arc::new(RwLock::new(HashMap::new())),
            running: Mutex::new(HashMap::new()),
            tasks: Mutex::new(HashMap::new()),
            reconcile: Arc::new(ReconcileState::new()),
            leverage_cache: RwLock::new(HashMap::new()),
        }
    }

    pub fn cached_leverage(&self, account_id: &str, symbol: &str) -> Option<u32> {
        crate::core::util::read_recover(&self.leverage_cache)
            .get(&(account_id.to_string(), symbol.to_string()))
            .copied()
    }

    pub fn set_cached_leverage(&self, account_id: &str, symbol: &str, leverage: u32) {
        crate::core::util::write_recover(&self.leverage_cache)
            .insert((account_id.to_string(), symbol.to_string()), leverage);
    }

    pub fn invalidate_leverage_symbol(&self, account_id: &str, symbol: &str) {
        crate::core::util::write_recover(&self.leverage_cache)
            .remove(&(account_id.to_string(), symbol.to_string()));
    }

    pub fn invalidate_leverage_account(&self, account_id: &str) {
        crate::core::util::write_recover(&self.leverage_cache)
            .retain(|(acc, _), _| acc != account_id);
    }

    pub fn reconcile_state(&self) -> Arc<ReconcileState> {
        self.reconcile.clone()
    }

    pub fn adapter(&self, account_id: &str) -> Option<Arc<dyn ExchangeAdapter>> {
        crate::core::util::lock_recover(&self.running)
            .get(account_id)
            .cloned()
    }

    /// Record a fill for an account and start its 5s reconciliation grace window.
    pub fn note_fill(&self, account_id: &str) {
        self.reconcile.note_fill(account_id);
    }

    /// Apply a fill to the live positions immediately (local estimate)
    /// and start the grace window. The exchange-confirmed state
    /// remains the source of truth: the next snapshot overwrites this
    /// estimate with confirmed positions. Equity / available are left
    /// to that snapshot — they need the exchange's margin math.
    ///
    /// The local estimate always runs (the confirmed snapshot corrects within 5s,
    /// never gates). Double counting is prevented by the store's applied-fill
    /// ledger (`OrderStore::note_applied_fill`), not by skipping. Returns the
    /// updated entry so callers can publish it immediately (sub-second UI).
    pub fn apply_fill(
        &self,
        account_id: &str,
        symbol: &str,
        side: &str,
        qty: f64,
        fill_price: f64,
    ) -> Option<AccountLive> {
        // Reject zero/negative/non-finite qty or price before touching state or grace window.
        if !qty.is_finite() || qty < 1e-12 || !fill_price.is_finite() || fill_price <= 0.0 {
            return None;
        }
        // Signed net quantity: buys add, sells subtract.
        // Reject empty/unknown side instead of silently booking as sell.
        let signed = match side {
            "buy" => qty,
            "sell" => -qty,
            _ => return None,
        };
        let mut live = crate::core::util::write_recover(&self.live);
        let entry = live.get_mut(account_id)?;
        // Strictly acyclic lock order: `live -> reconcile`, and never mutate
        // `reconcile` for an unknown account.
        self.reconcile.note_fill(account_id);
        let idx = entry
            .positions
            .iter()
            .position(|p| p.symbol.eq_ignore_ascii_case(symbol));
        match idx {
            Some(i) => {
                let (cur_side_is_long, cur_qty, cur_entry, cur_mark, cur_pnl) = {
                    let p = &entry.positions[i];
                    (p.side == "long", p.qty, p.entry_price, p.mark_price, p.unrealized_pnl)
                };
                let cur_signed = if cur_side_is_long { cur_qty } else { -cur_qty };
                let net = cur_signed + signed;
                if net.abs() < 1e-12 {
                    entry.positions.remove(i);
                    return Some(entry.clone());
                }
                let new_is_long = net > 0.0;
                let new_side = if new_is_long { "long" } else { "short" };
                let flipped = new_is_long != cur_side_is_long;
                let (new_entry, new_mark, new_pnl) = if !flipped && net.abs() > cur_signed.abs() {
                    // Increased: volume-weighted average entry price.
                    let added = signed.abs();
                    (
                        (cur_entry * cur_signed.abs() + fill_price * added) / net.abs(),
                        cur_mark,
                        cur_pnl,
                    )
                } else if flipped {
                    // Flipped: the new side starts at the fill price.
                    (fill_price, fill_price, 0.0)
                } else {
                    // Reduced: entry price unchanged.
                    (cur_entry, cur_mark, cur_pnl)
                };
                let pos = &mut entry.positions[i];
                pos.side = new_side.to_string();
                pos.qty = net.abs();
                pos.entry_price = new_entry;
                pos.mark_price = new_mark;
                pos.unrealized_pnl = new_pnl;
                if flipped {
                    // Never carry stale opposite-side liquidation price, margin, or funding.
                    pos.liquidation_price = None;
                    pos.margin_used = None;
                    pos.cum_funding_usd = None;
                }
            }
            None => {
                entry.positions.push(LivePosition {
                    symbol: symbol.to_string(),
                    side: if signed > 0.0 {
                        "long".to_string()
                    } else {
                        "short".to_string()
                    },
                    qty: signed.abs(),
                    entry_price: fill_price,
                    mark_price: fill_price,
                    unrealized_pnl: 0.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: None,
                    leverage: None,
                    cum_funding_usd: None,
                });
            }
        }
        Some(entry.clone())
    }

    /// Replace the live positions for an existing account snapshot and update
    /// its timestamp, returning the updated snapshot (or `None` if unknown).
    /// Test-only: production callers MUST use `replace_positions_if_fresh` to honor `SyncWatermark`.
    #[cfg(test)]
    pub fn replace_positions(
        &self,
        account_id: &str,
        positions: Vec<LivePosition>,
        now_ms: i64,
    ) -> Option<AccountLive> {
        let mut live = crate::core::util::write_recover(&self.live);
        let entry = live.get_mut(account_id)?;
        entry.positions = positions;
        entry.ts = now_ms;
        Some(entry.clone())
    }

    /// Atomically replace live positions iff `fetched_at` is accepted by
    /// `self.reconcile.accept_snapshot` under the `live` write guard
    /// (preserving strict `live -> reconcile` lock ordering).
    pub fn replace_positions_if_fresh(
        &self,
        account_id: &str,
        positions: Vec<LivePosition>,
        fetched_at: std::time::Instant,
        now_ms: i64,
    ) -> Option<AccountLive> {
        let mut live = crate::core::util::write_recover(&self.live);
        let entry = live.get_mut(account_id)?;
        if !self.reconcile.accept_snapshot(account_id, fetched_at) {
            return None;
        }
        entry.positions = positions;
        entry.ts = now_ms;
        Some(entry.clone())
    }

    /// Force a position reconciliation for one account, after the
    /// post-fill grace expires. The poll itself runs in the adapter's
    /// own loop (woken via `wake_sync`), so the fetch path and the
    /// failure semantics are exactly the loop's: a failed query keeps
    /// the last known positions, never zeroes them.
    pub fn reconcile_account(self: &Arc<Self>, account_id: &str) {
        let account_id = account_id.to_string();
        let this = Arc::clone(self);
        // `reconcile_account` is a sync fn callable from any thread, so the
        // task must go through `tauri::async_runtime::spawn` — `tokio::spawn`
        // panics outside a Tokio context (real-machine crash 2026-11-26).
        tauri::async_runtime::spawn(async move {
            let wait = this.reconcile.grace_remaining_ms(&account_id);
            if wait > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(wait as u64)).await;
            }
            if let Some(adapter) = this.adapter(&account_id) {
                adapter.wake_sync();
            }
        });
    }

    /// Reconcile every connected account of one exchange (used when a
    /// WS stream for that exchange reconnects after a drop).
    pub fn reconcile_exchange(self: &Arc<Self>, exchange_id: &str) {
        for live in self.live_states() {
            if live.adapter_id == exchange_id {
                self.reconcile_account(&live.account_id);
            }
        }
    }

    pub fn live_map(&self) -> Arc<RwLock<HashMap<String, AccountLive>>> {
        self.live.clone()
    }

    pub fn live_states(&self) -> Vec<AccountLive> {
        crate::core::util::read_recover(&self.live)
            .values()
            .cloned()
            .collect()
    }

    /// O(1) lookup of one account's live snapshot without cloning all accounts.
    pub fn get_live(&self, account_id: &str) -> Option<AccountLive> {
        crate::core::util::read_recover(&self.live)
            .get(account_id)
            .cloned()
    }

    /// Zero-clone O(1) read of one account's live snapshot under the `live` read guard.
    /// Keep `f` short and non-blocking (never acquire `reconcile` or `running` inside `f`).
    pub fn with_live<R>(&self, account_id: &str, f: impl FnOnce(&AccountLive) -> R) -> Option<R> {
        let map = crate::core::util::read_recover(&self.live);
        map.get(account_id).map(f)
    }

    pub fn is_running(&self, account_id: &str) -> bool {
        crate::core::util::lock_recover(&self.running).contains_key(account_id)
    }

    /// (account_id, exchange_id) of every connected account, for the
    /// periodic open-orders sync (the background task in `lib.rs`
    /// filters it to the order-capable exchanges).
    pub fn connected_accounts(&self) -> Vec<(String, String)> {
        crate::core::util::lock_recover(&self.running)
            .iter()
            .map(|(id, a)| (id.clone(), a.id().to_string()))
            .collect()
    }

    pub fn insert(&self, account_id: String, adapter: Arc<dyn ExchangeAdapter>) {
        self.invalidate_leverage_account(&account_id);
        crate::core::util::lock_recover(&self.running).insert(account_id, adapter);
    }

    pub fn remove(&self, account_id: &str) -> Option<Arc<dyn ExchangeAdapter>> {
        self.invalidate_leverage_account(account_id);
        self.reconcile.remove_account(account_id);
        crate::core::util::lock_recover(&self.running).remove(account_id)
    }

    /// Register the spawned run loop for an account (called right after
    /// the spawn, so a delete landing at any later point can abort it).
    pub fn register_task(&self, account_id: String, handle: tauri::async_runtime::JoinHandle<()>) {
        crate::core::util::lock_recover(&self.tasks).insert(account_id, handle);
    }

    /// Remove and return the spawned run-loop join handle for an account so
    /// lifecycle callers can call `adapter.disconnect()` first, await clean
    /// exit with a bounded timeout, and fall back to `abort()` + await before
    /// `remove_live`.
    pub fn take_task(&self, account_id: &str) -> Option<tauri::async_runtime::JoinHandle<()>> {
        crate::core::util::lock_recover(&self.tasks).remove(account_id)
    }

    /// Abort the run loop for an account, if one is registered, and drop
    /// its handle: after this returns no task holds the adapter anymore.
    pub fn abort_task(&self, account_id: &str) {
        if let Some(h) = self.take_task(account_id) {
            h.abort();
        }
    }

    /// Snapshot all running adapters and trigger an immediate WS reconnect on
    /// each (e.g. after system sleep/wake or network change). Drops the
    /// `running` lock before calling into any adapter.
    pub fn reconnect_all_ws(&self) {
        let adapters: Vec<Arc<dyn ExchangeAdapter>> =
            crate::core::util::lock_recover(&self.running)
                .values()
                .cloned()
                .collect();
        for adapter in adapters {
            adapter.trigger_ws_reconnect();
        }
    }

    pub fn remove_live(&self, account_id: &str) {
        // Strict `live -> reconcile` lock order (matching `apply_fill` and
        // `replace_positions_if_fresh`) so a concurrent `apply_fill` cannot
        // re-seed `reconcile` between removing `reconcile` and removing `live`.
        let mut live = crate::core::util::write_recover(&self.live);
        live.remove(account_id);
        self.reconcile.remove_account(account_id);
    }
}

/// Read a 0x-prefixed 42-char wallet address from stored credentials.
pub(crate) fn valid_address(credentials: &Value, key: &str, label: &str) -> Result<String, String> {
    let address = credentials
        .get(key)
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("保存的凭证缺少{label}"))?
        .to_string();
    if !address.starts_with("0x")
        || address.len() != 42
        || !address.as_bytes()[2..].iter().all(u8::is_ascii_hexdigit)
    {
        return Err(format!("{label}格式不正确（应为 0x 开头的 42 位十六进制地址）"));
    }
    Ok(address)
}

/// Build an exchange adapter for one stored account via the venue registry:
/// an unknown id returns "未知交易所", never a silent fallback.
pub fn build_adapter(
    row: &AccountRow,
    credentials: &Value,
    ctx: &crate::venues::VenueCtx,
) -> Result<Arc<dyn ExchangeAdapter>, String> {
    let Some(v) = crate::venues::all()
        .iter()
        .find(|v| v.id() == row.exchange_id.as_str())
    else {
        return Err(format!("未知交易所：{}", row.exchange_id));
    };
    v.build(credentials, ctx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::types::LivePosition;

    fn live_with_positions() -> AccountLive {
        AccountLive {
            account_id: "acc-1".to_string(),
            adapter_id: "hyperliquid".to_string(),
            wallet_key: None,
            status: "connected".to_string(),
            latency_ms: Some(120),
            equity_usd: 10000.0,
            available_usd: Some(8000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".to_string(),
            positions: vec![LivePosition {
                symbol: "BTC".to_string(),
                side: "long".to_string(),
                qty: 0.1,
                entry_price: 90000.0,
                mark_price: 91000.0,
                unrealized_pnl: 100.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
                cum_funding_usd: None,
            }],
            source: "rest".to_string(),
            degraded: false,
            error: None,
            ts: 0,
        }
    }


    #[test]
    fn with_live_reads_without_cloning() {
        let m = SyncManager::new();
        assert!(m.with_live("acc-1", |l| l.equity_usd).is_none());
        m.live
            .write()
            .unwrap()
            .insert("acc-1".to_string(), live_with_positions());
        let equity = m.with_live("acc-1", |l| l.equity_usd);
        let pos_count = m.with_live("acc-1", |l| l.positions.len());
        assert_eq!(equity, Some(10000.0));
        assert_eq!(pos_count, Some(1));
    }

    fn flat_live(account_id: &str, degraded: bool, ts: i64) -> AccountLive {
        AccountLive {
            account_id: account_id.to_string(),
            adapter_id: "hyperliquid".to_string(),
            wallet_key: None,
            status: "connected".to_string(),
            latency_ms: Some(50),
            equity_usd: 5000.0,
            available_usd: Some(4500.0),
            pnl_usd: Some(12.5),
            currency: "USDC".to_string(),
            positions: vec![],
            source: "ws".to_string(),
            degraded,
            error: None,
            ts,
        }
    }

    fn manager_with_live() -> SyncManager {
        let m = SyncManager::new();
        if let Ok(mut map) = m.live.write() {
            map.insert("acc-1".to_string(), live_with_positions());
        }
        m
    }

    #[test]
    fn fill_estimate_opens_increases_reduces_and_closes() {
        let m = manager_with_live();
        // Increase the long: 0.1 @ 90000 + 0.1 @ 92000 → avg entry 91000.
        m.apply_fill("acc-1", "BTC", "buy", 0.1, 92000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert_eq!(live.positions.len(), 1);
        assert_eq!(live.positions[0].side, "long");
        assert!((live.positions[0].qty - 0.2).abs() < 1e-12);
        assert!((live.positions[0].entry_price - 91000.0).abs() < 1e-9);
        // Reduce: sell 0.05 → 0.15 left, entry unchanged.
        m.apply_fill("acc-1", "BTC", "sell", 0.05, 93000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert!((live.positions[0].qty - 0.15).abs() < 1e-12);
        assert!((live.positions[0].entry_price - 91000.0).abs() < 1e-9);
        // Close the rest: the position disappears.
        m.apply_fill("acc-1", "BTC", "sell", 0.15, 93000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert!(live.positions.is_empty());
        // A fill on an unknown account is a no-op, never a panic.
        m.apply_fill("acc-9", "BTC", "buy", 0.1, 90000.0);
    }

    #[test]
    fn fill_estimate_flips_side_and_opens_new_symbol() {
        let m = manager_with_live();
        // Sell 0.3 against a 0.1 long → 0.2 short at the fill price.
        m.apply_fill("acc-1", "BTC", "sell", 0.3, 88000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert_eq!(live.positions[0].side, "short");
        assert!((live.positions[0].qty - 0.2).abs() < 1e-12);
        assert_eq!(live.positions[0].entry_price, 88000.0);
        assert_eq!(live.positions[0].mark_price, 88000.0);
        assert_eq!(live.positions[0].unrealized_pnl, 0.0);
        // A new symbol opens a fresh position.
        m.apply_fill("acc-1", "ETH", "buy", 1.0, 3000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert_eq!(live.positions.len(), 2);
    }

    #[test]
    fn apply_fill_open_from_flat_long_and_short() {
        let m = SyncManager::default();
        m.live_map()
            .write()
            .expect("lock")
            .insert("acc-1".to_string(), flat_live("acc-1", false, 1700000000));

        let after_long = m
            .apply_fill("acc-1", "BTC", "buy", 0.5, 90000.0)
            .expect("open long from flat");
        assert_eq!(after_long.positions.len(), 1);
        assert_eq!(after_long.positions[0].symbol, "BTC");
        assert_eq!(after_long.positions[0].side, "long");
        assert!((after_long.positions[0].qty - 0.5).abs() < 1e-12);
        assert_eq!(after_long.positions[0].entry_price, 90000.0);
        assert_eq!(after_long.positions[0].mark_price, 90000.0);
        assert_eq!(after_long.positions[0].unrealized_pnl, 0.0);
        assert_eq!(after_long.ts, 1700000000);
        assert_eq!(after_long.equity_usd, 5000.0);

        let after_short = m
            .apply_fill("acc-1", "ETH", "sell", 2.0, 3200.0)
            .expect("open short from flat");
        assert_eq!(after_short.positions.len(), 2);
        let eth = after_short
            .positions
            .iter()
            .find(|p| p.symbol == "ETH")
            .expect("ETH position");
        assert_eq!(eth.side, "short");
        assert!((eth.qty - 2.0).abs() < 1e-12);
        assert_eq!(eth.entry_price, 3200.0);
        assert_eq!(eth.mark_price, 3200.0);
        assert_eq!(eth.unrealized_pnl, 0.0);
        assert!(m.reconcile.in_grace("acc-1"));
    }

    #[test]
    fn apply_fill_short_add_partial_reduce_flip_to_long_and_exact_close() {
        let m = SyncManager::new();
        m.live_map()
            .write()
            .expect("lock")
            .insert("acc-1".to_string(), flat_live("acc-1", false, 42));

        // Open short 1.0 @ 100.0.
        m.apply_fill("acc-1", "SOL", "sell", 1.0, 100.0)
            .expect("open short");
        // Manually seed mark_price & unrealized_pnl to confirm preservation on add/reduce.
        {
            let guard = m.live_map();
            let mut map = guard.write().expect("lock");
            let pos = &mut map.get_mut("acc-1").expect("acc").positions[0];
            pos.mark_price = 98.0;
            pos.unrealized_pnl = 2.0;
        }

        // Add short 3.0 @ 120.0 -> qty = 4.0, weighted avg = (100*1 + 120*3)/4 = 115.0.
        let added = m
            .apply_fill("acc-1", "SOL", "sell", 3.0, 120.0)
            .expect("add short");
        assert_eq!(added.positions[0].side, "short");
        assert!((added.positions[0].qty - 4.0).abs() < 1e-12);
        assert!((added.positions[0].entry_price - 115.0).abs() < 1e-12);
        assert_eq!(added.positions[0].mark_price, 98.0);
        assert_eq!(added.positions[0].unrealized_pnl, 2.0);

        // Partial reduce: buy 1.5 @ 105.0 -> qty = 2.5, entry stays 115.0, mark/pnl preserved.
        let reduced = m
            .apply_fill("acc-1", "SOL", "buy", 1.5, 105.0)
            .expect("reduce short");
        assert_eq!(reduced.positions[0].side, "short");
        assert!((reduced.positions[0].qty - 2.5).abs() < 1e-12);
        assert!((reduced.positions[0].entry_price - 115.0).abs() < 1e-12);
        assert_eq!(reduced.positions[0].mark_price, 98.0);
        assert_eq!(reduced.positions[0].unrealized_pnl, 2.0);

        // Over-close flip: buy 4.0 @ 110.0 against 2.5 short -> 1.5 long @ 110.0, pnl reset.
        let flipped = m
            .apply_fill("acc-1", "SOL", "buy", 4.0, 110.0)
            .expect("flip short to long");
        assert_eq!(flipped.positions[0].side, "long");
        assert!((flipped.positions[0].qty - 1.5).abs() < 1e-12);
        assert_eq!(flipped.positions[0].entry_price, 110.0);
        assert_eq!(flipped.positions[0].mark_price, 110.0);
        assert_eq!(flipped.positions[0].unrealized_pnl, 0.0);

        // Exact full close: sell 1.5 @ 112.0 -> removed.
        let closed = m
            .apply_fill("acc-1", "SOL", "sell", 1.5, 112.0)
            .expect("exact close");
        assert!(closed.positions.is_empty());
    }

    #[test]
    fn apply_fill_near_zero_thresholds_and_exact_qty_boundary() {
        let m = SyncManager::new();
        m.live_map()
            .write()
            .expect("lock")
            .insert("acc-1".to_string(), flat_live("acc-1", false, 1));

        // Input qty below 1e-12 is rejected; exact 1e-12 is accepted.
        assert!(m.apply_fill("acc-1", "BTC", "buy", 5e-13, 50000.0).is_none());
        assert!(!m.reconcile.in_grace("acc-1"));
        let tiny = m
            .apply_fill("acc-1", "BTC", "buy", 1e-12, 50000.0)
            .expect("exact 1e-12 qty accepted");
        assert_eq!(tiny.positions.len(), 1);
        assert!((tiny.positions[0].qty - 1e-12).abs() < 1e-18);

        // Residual |net| < 1e-12 removes the position.
        m.apply_fill("acc-1", "ETH", "buy", 1.0, 3000.0)
            .expect("open ETH");
        let after_dust_close = m
            .apply_fill("acc-1", "ETH", "sell", 1.0 - 5e-13, 3050.0)
            .expect("dust close");
        assert!(
            after_dust_close.positions.iter().all(|p| p.symbol != "ETH"),
            "residual 5e-13 < 1e-12 must remove position"
        );

        // Residual |net| >= 1e-12 keeps the position.
        m.apply_fill("acc-1", "ETH", "buy", 1.0, 3000.0)
            .expect("reopen ETH");
        let after_near_close = m
            .apply_fill("acc-1", "ETH", "sell", 1.0 - 5e-12, 3050.0)
            .expect("near close");
        let eth = after_near_close
            .positions
            .iter()
            .find(|p| p.symbol == "ETH")
            .expect("residual 5e-12 must stay open");
        assert_eq!(eth.side, "long");
        assert!((eth.qty - 5e-12).abs() < 1e-15);
    }

    #[test]
    fn apply_fill_rejects_zero_negative_non_finite_qty_price_and_invalid_side() {
        let m = manager_with_live();
        let before = m.get_live("acc-1").expect("initial live");

        for bad_qty in [
            0.0,
            -0.0,
            -0.1,
            -1e-12,
            5e-13,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            assert!(
                m.apply_fill("acc-1", "BTC", "buy", bad_qty, 91000.0)
                    .is_none(),
                "bad qty {bad_qty:?} must be rejected"
            );
            assert!(
                m.apply_fill("acc-1", "BTC", "sell", bad_qty, 91000.0)
                    .is_none(),
                "bad qty {bad_qty:?} on sell must be rejected"
            );
        }

        for bad_price in [
            0.0,
            -0.0,
            -1.0,
            -90000.0,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ] {
            assert!(
                m.apply_fill("acc-1", "BTC", "buy", 0.1, bad_price)
                    .is_none(),
                "bad price {bad_price:?} must be rejected"
            );
            assert!(
                m.apply_fill("acc-1", "BTC", "sell", 0.1, bad_price)
                    .is_none(),
                "bad price {bad_price:?} on sell must be rejected"
            );
        }

        for bad_side in ["", "BUY", "SELL", "long", "short", "bid", "ask", " "] {
            assert!(
                m.apply_fill("acc-1", "BTC", bad_side, 0.1, 91000.0)
                    .is_none(),
                "bad side {bad_side:?} must be rejected"
            );
        }

        // State and grace window must be completely untouched.
        assert!(
            !m.reconcile.in_grace("acc-1"),
            "rejected fills must not start grace window"
        );
        let after = m.get_live("acc-1").expect("live still present");
        assert_eq!(after.positions.len(), before.positions.len());
        assert_eq!(after.positions[0].side, before.positions[0].side);
        assert_eq!(after.positions[0].qty, before.positions[0].qty);
        assert_eq!(
            after.positions[0].entry_price,
            before.positions[0].entry_price
        );
    }

    #[test]
    fn snapshot_updates_degraded_flag_and_remove_live_invariants() {
        let m = SyncManager::new();
        m.live_map()
            .write()
            .expect("lock")
            .insert("acc-1".to_string(), flat_live("acc-1", true, 1000));
        m.live_map()
            .write()
            .expect("lock")
            .insert("acc-2".to_string(), flat_live("acc-2", false, 2000));

        // Fill on degraded account still applies and preserves degraded/ts metadata.
        let updated = m
            .apply_fill("acc-1", "BTC", "buy", 0.25, 85000.0)
            .expect("fill on degraded account");
        assert!(updated.degraded);
        assert_eq!(updated.ts, 1000);
        assert_eq!(updated.positions.len(), 1);

        // Confirmed snapshot overwrite replaces local estimate and updates ts/degraded.
        let mut confirmed = flat_live("acc-1", false, 5000);
        confirmed.positions.push(LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty: 0.25,
            entry_price: 85010.0,
            mark_price: 85100.0,
            unrealized_pnl: 22.5,
            liquidation_price: Some(70000.0),
            margin_used: Some(1000.0),
            is_isolated: Some(true),
            leverage: Some(20.0),
            cum_funding_usd: None,
        });
        m.live_map()
            .write()
            .expect("lock")
            .insert("acc-1".to_string(), confirmed);

        let snap = m.get_live("acc-1").expect("confirmed snapshot");
        assert!(!snap.degraded);
        assert_eq!(snap.ts, 5000);
        assert_eq!(snap.positions[0].entry_price, 85010.0);

        // remove_live removes only the targeted account.
        m.remove_live("acc-1");
        assert!(m.get_live("acc-1").is_none());
        assert!(m.get_live("acc-2").is_some());
        assert_eq!(m.live_states().len(), 1);
    }

    #[test]
    fn sync_manager_leverage_cache_and_adapter_lifecycle() {
        let m = SyncManager::new();
        assert!(!m.is_running("acc-1"));
        assert!(m.adapter("acc-1").is_none());
        assert!(m.connected_accounts().is_empty());

        m.set_cached_leverage("acc-1", "BTC", 10);
        m.set_cached_leverage("acc-1", "ETH", 5);
        m.set_cached_leverage("acc-2", "BTC", 20);
        assert_eq!(m.cached_leverage("acc-1", "BTC"), Some(10));
        assert_eq!(m.cached_leverage("acc-1", "ETH"), Some(5));
        assert_eq!(m.cached_leverage("acc-2", "BTC"), Some(20));

        // Symbol-scoped invalidation.
        m.invalidate_leverage_symbol("acc-1", "BTC");
        assert_eq!(m.cached_leverage("acc-1", "BTC"), None);
        assert_eq!(m.cached_leverage("acc-1", "ETH"), Some(5));
        assert_eq!(m.cached_leverage("acc-2", "BTC"), Some(20));

        // Account-scoped invalidation via insert.
        m.insert(
            "acc-1".to_string(),
            Arc::new(WsStubAdapter { healthy: true }),
        );
        assert!(m.is_running("acc-1"));
        assert!(m.adapter("acc-1").is_some());
        assert_eq!(m.cached_leverage("acc-1", "ETH"), None);
        assert_eq!(m.cached_leverage("acc-2", "BTC"), Some(20));
        assert_eq!(
            m.connected_accounts(),
            vec![("acc-1".to_string(), "hyperliquid".to_string())]
        );

        // Re-populate cache for acc-1, then remove invalidates it.
        m.set_cached_leverage("acc-1", "SOL", 7);
        let removed = m.remove("acc-1");
        assert!(removed.is_some());
        assert!(!m.is_running("acc-1"));
        assert!(m.adapter("acc-1").is_none());
        assert_eq!(m.cached_leverage("acc-1", "SOL"), None);
        assert_eq!(m.cached_leverage("acc-2", "BTC"), Some(20));
    }

    #[test]
    fn valid_address_boundaries() {
        let ok_addr = "0x1234567890abcdef1234567890abcdef12345678";
        assert_eq!(ok_addr.len(), 42);
        let creds = serde_json::json!({
            "wallet": ok_addr,
            "short": "0x1234567890abcdef1234567890abcdef1234567",
            "long": "0x1234567890abcdef1234567890abcdef123456789",
            "bad_prefix": "1x1234567890abcdef1234567890abcdef12345678",
            "upper_prefix": "0X1234567890abcdef1234567890abcdef12345678",
            "num": 42,
        });

        assert_eq!(
            valid_address(&creds, "wallet", "钱包地址").expect("valid"),
            ok_addr
        );
        assert!(valid_address(&creds, "missing", "钱包地址")
            .expect_err("missing")
            .contains("缺少钱包地址"));
        assert!(valid_address(&creds, "num", "钱包地址").is_err());
        assert!(valid_address(&creds, "short", "钱包地址")
            .expect_err("41 chars")
            .contains("42"));
        assert!(valid_address(&creds, "long", "钱包地址")
            .expect_err("43 chars")
            .contains("42"));
        assert!(valid_address(&creds, "bad_prefix", "钱包地址").is_err());
        assert!(valid_address(&creds, "upper_prefix", "钱包地址").is_err());
    }

    /// Minimal stub adapter with configurable WS health for unit tests.
    struct WsStubAdapter {
        healthy: bool,
    }

    #[async_trait::async_trait]
    impl ExchangeAdapter for WsStubAdapter {
        fn id(&self) -> &str {
            "hyperliquid"
        }
        fn name(&self) -> &str {
            "Hyperliquid"
        }
        async fn connect(&self) -> crate::core::error::VenueResult<()> {
            Ok(())
        }
        async fn disconnect(&self) -> crate::core::error::VenueResult<()> {
            Ok(())
        }
        async fn get_open_orders(
            &self,
            _account_id: &str,
        ) -> crate::core::error::VenueResult<Vec<crate::core::types::Order>> {
            unimplemented!()
        }
        async fn place_order(
            &self,
            _req: crate::core::types::OrderRequest,
        ) -> crate::core::error::VenueResult<crate::core::types::Order> {
            unimplemented!()
        }
        async fn cancel_order(
            &self,
            _account_id: &str,
            _order_id: &str,
            _symbol: &str,
        ) -> crate::core::error::VenueResult<()> {
            unimplemented!()
        }
        fn ws_healthy(&self) -> bool {
            self.healthy
        }
    }

    /// The local fill estimate applies even while the account WS is healthy —
    /// the confirmed snapshot corrects within 5s, and the fill must show at
    /// once. The grace window still starts so the next REST poll does not
    /// overwrite the fresh estimate.
    #[test]
    fn fill_estimate_applies_even_while_ws_healthy() {
        let m = manager_with_live();
        m.insert(
            "acc-1".to_string(),
            Arc::new(WsStubAdapter { healthy: true }),
        );
        m.apply_fill("acc-1", "BTC", "buy", 0.1, 92000.0);
        let live = m.live_states().into_iter().next().unwrap();
        assert!((live.positions[0].qty - 0.2).abs() < 1e-12);
        assert!(m.reconcile.in_grace("acc-1"), "grace still starts");
        let m2 = manager_with_live();
        m2.insert(
            "acc-1".to_string(),
            Arc::new(WsStubAdapter { healthy: false }),
        );
        m2.apply_fill("acc-1", "BTC", "buy", 0.1, 92000.0);
        let live = m2.live_states().into_iter().next().unwrap();
        assert!((live.positions[0].qty - 0.2).abs() < 1e-12);
        assert!(m2.reconcile.in_grace("acc-1"), "grace starts when WS degraded");
    }

    #[test]
    fn fill_starts_the_reconciliation_grace() {
        let m = SyncManager::new();
        assert!(!m.reconcile.in_grace("acc-1"));
        m.note_fill("acc-1");
        assert!(m.reconcile.in_grace("acc-1"));
    }

    #[test]
    fn replace_positions_updates_positions_and_ts_and_ignores_unknown() {
        let m = manager_with_live();
        assert!(m.replace_positions("missing", vec![], 9999).is_none());

        let replacement = vec![LivePosition {
            symbol: "ETH".to_string(),
            side: "short".to_string(),
            qty: 2.5,
            entry_price: 3200.0,
            mark_price: 3150.0,
            unrealized_pnl: 125.0,
            liquidation_price: Some(4500.0),
            margin_used: Some(800.0),
            is_isolated: Some(false),
            leverage: Some(10.0),
            cum_funding_usd: None,
        }];
        let updated = m
            .replace_positions("acc-1", replacement, 1_700_000_123_000)
            .expect("existing account");
        assert_eq!(updated.ts, 1_700_000_123_000);
        assert_eq!(updated.equity_usd, 10000.0);
        assert_eq!(updated.positions.len(), 1);
        assert_eq!(updated.positions[0].symbol, "ETH");
        assert_eq!(updated.positions[0].side, "short");
        assert!((updated.positions[0].qty - 2.5).abs() < 1e-12);

        // Persisted in the live map and can be cleared to empty.
        let cleared = m
            .replace_positions("acc-1", vec![], 1_700_000_456_000)
            .expect("clear positions");
        assert!(cleared.positions.is_empty());
        assert_eq!(cleared.ts, 1_700_000_456_000);
        let stored = m.get_live("acc-1").expect("stored");
        assert!(stored.positions.is_empty());
        assert_eq!(stored.ts, 1_700_000_456_000);
    }

    #[test]
    fn replace_positions_if_fresh_rejects_stale_snapshot_after_fill_and_preserves_position() {
        let m = manager_with_live();
        let stale_fetched_at = std::time::Instant::now()
            .checked_sub(std::time::Duration::from_secs(1))
            .unwrap_or_else(|| {
                let t = std::time::Instant::now();
                std::thread::sleep(std::time::Duration::from_millis(2));
                t
            });

        // Fill increases BTC long from 0.1 -> 0.25 and advances reconcile watermark.
        let filled = m
            .apply_fill("acc-1", "BTC", "buy", 0.15, 92_000.0)
            .expect("fill applied");
        assert!((filled.positions[0].qty - 0.25).abs() < 1e-12);

        // Stale snapshot (fetched before the fill) must be rejected and preserve 0.25 BTC.
        assert!(
            m.replace_positions_if_fresh("acc-1", vec![], stale_fetched_at, 9_999)
                .is_none(),
            "stale snapshot after apply_fill must be rejected"
        );
        let preserved = m.get_live("acc-1").expect("account still present");
        assert_eq!(preserved.positions.len(), 1);
        assert!((preserved.positions[0].qty - 0.25).abs() < 1e-12);
        assert_eq!(preserved.ts, 0);

        // Fresh snapshot fetched at/after the fill is accepted.
        let fresh_at = std::time::Instant::now();
        let replaced = m
            .replace_positions_if_fresh("acc-1", vec![], fresh_at, 12_345)
            .expect("fresh snapshot accepted");
        assert!(replaced.positions.is_empty());
        assert_eq!(replaced.ts, 12_345);
    }

    #[test]
    fn apply_fill_unknown_account_does_not_mutate_reconcile() {
        let m = SyncManager::new();
        assert!(m.apply_fill("unknown-acc", "BTC", "buy", 0.5, 90_000.0).is_none());
        assert!(
            !m.reconcile.in_grace("unknown-acc"),
            "unknown account fill must not start grace window"
        );
        assert_eq!(
            m.reconcile.last_watermark("unknown-acc"),
            None,
            "unknown account fill must not advance watermark"
        );
    }
}

#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::*;
    use crate::core::types::{AccountLive, LivePosition};

    fn seeded_manager(degraded: bool, ts: i64) -> SyncManager {
        let m = SyncManager::new();
        let live = AccountLive {
            account_id: "acc-1".to_string(),
            adapter_id: "hyperliquid".to_string(),
            wallet_key: None,
            status: "connected".to_string(),
            latency_ms: Some(40),
            equity_usd: 10_000.0,
            available_usd: Some(8_000.0),
            pnl_usd: Some(0.0),
            currency: "USDC".to_string(),
            positions: vec![LivePosition {
                symbol: "OTHER".to_string(),
                side: "short".to_string(),
                qty: 3.5,
                entry_price: 250.0,
                mark_price: 245.0,
                unrealized_pnl: 17.5,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
                cum_funding_usd: None,
            }],
            source: "ws".to_string(),
            degraded,
            error: None,
            ts,
        };
        if let Ok(mut map) = m.live_map().write() {
            map.insert("acc-1".to_string(), live);
        }
        m
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn p_apply_fill_signed_net_position_oracle(
            degraded in any::<bool>(),
            ts in 0i64..1_000_000_000,
            fills in prop::collection::vec(
                (any::<bool>(), 1e-4f64..100.0, 0.01f64..100_000.0),
                1..25,
            ),
        ) {
            let m = seeded_manager(degraded, ts);
            let mut oracle_signed: f64 = 0.0;
            let mut oracle_entry: f64 = 0.0;

            for (is_buy, qty, price) in fills {
                let side = if is_buy { "buy" } else { "sell" };
                let delta = if is_buy { qty } else { -qty };
                let res = m.apply_fill("acc-1", "BTC", side, qty, price);
                let live = res.expect("valid fill must return updated AccountLive");

                let prev_signed = oracle_signed;
                let next_signed = prev_signed + delta;
                if next_signed.abs() < 1e-12 {
                    oracle_signed = 0.0;
                    oracle_entry = 0.0;
                } else if prev_signed == 0.0 || (prev_signed > 0.0) != (next_signed > 0.0) {
                    // Open from flat or flip side.
                    oracle_signed = next_signed;
                    oracle_entry = price;
                } else if next_signed.abs() > prev_signed.abs() {
                    // Same-side increase: exact volume-weighted average entry.
                    oracle_entry =
                        (oracle_entry * prev_signed.abs() + price * qty) / next_signed.abs();
                    oracle_signed = next_signed;
                } else {
                    // Partial reduce: entry price unchanged.
                    oracle_signed = next_signed;
                }

                // Grace window always active after valid fill.
                prop_assert!(m.reconcile_state().in_grace("acc-1"));
                // Account metadata preserved.
                prop_assert_eq!(live.degraded, degraded);
                prop_assert_eq!(live.ts, ts);
                prop_assert_eq!(live.equity_usd, 10_000.0);

                // Unrelated symbol untouched.
                let other = live
                    .positions
                    .iter()
                    .find(|p| p.symbol == "OTHER")
                    .expect("OTHER symbol must remain untouched");
                prop_assert_eq!(other.side.as_str(), "short");
                prop_assert_eq!(other.qty, 3.5);
                prop_assert_eq!(other.entry_price, 250.0);

                // Check BTC against oracle.
                let btc_matches: Vec<&LivePosition> = live
                    .positions
                    .iter()
                    .filter(|p| p.symbol == "BTC")
                    .collect();
                if oracle_signed == 0.0 {
                    prop_assert!(btc_matches.is_empty(), "flat BTC must be removed");
                } else {
                    prop_assert_eq!(btc_matches.len(), 1);
                    let pos = btc_matches[0];
                    let expected_side = if oracle_signed > 0.0 { "long" } else { "short" };
                    prop_assert_eq!(pos.side.as_str(), expected_side);
                    prop_assert!(pos.qty.is_finite() && pos.qty > 0.0);
                    prop_assert!(pos.entry_price.is_finite() && pos.entry_price > 0.0);
                    prop_assert!(
                        (pos.qty - oracle_signed.abs()).abs() <= 1e-9 * oracle_signed.abs().max(1.0),
                        "qty mismatch: got={}, oracle={}",
                        pos.qty,
                        oracle_signed.abs()
                    );
                    prop_assert!(
                        (pos.entry_price - oracle_entry).abs() <= 1e-9 * oracle_entry.max(1.0),
                        "entry mismatch: got={}, oracle={}",
                        pos.entry_price,
                        oracle_entry
                    );
                }
            }
        }

        #[test]
        fn p_apply_fill_never_mutates_on_invalid_inputs(
            bad_qty in prop_oneof![
                Just(0.0f64),
                Just(-0.0f64),
                Just(f64::NAN),
                Just(f64::INFINITY),
                Just(f64::NEG_INFINITY),
                -1000.0f64..1e-12,
            ],
            bad_price in prop_oneof![
                Just(0.0f64),
                Just(-0.0f64),
                Just(f64::NAN),
                Just(f64::INFINITY),
                Just(f64::NEG_INFINITY),
                -1000.0f64..=0.0,
            ],
            valid_qty in 1e-4f64..100.0,
            valid_price in 0.01f64..100_000.0,
            bad_side in "[A-Z]{0,5}",
        ) {
            let m = seeded_manager(false, 999);
            prop_assert!(m.apply_fill("acc-1", "OTHER", "buy", bad_qty, valid_price).is_none());
            prop_assert!(m.apply_fill("acc-1", "OTHER", "sell", bad_qty, valid_price).is_none());
            prop_assert!(m.apply_fill("acc-1", "OTHER", "buy", valid_qty, bad_price).is_none());
            prop_assert!(m.apply_fill("acc-1", "OTHER", "sell", valid_qty, bad_price).is_none());
            prop_assert!(m.apply_fill("acc-1", "OTHER", &bad_side, valid_qty, valid_price).is_none());
            prop_assert!(!m.reconcile_state().in_grace("acc-1"));

            let live = m.get_live("acc-1").expect("live still intact");
            prop_assert_eq!(live.positions.len(), 1);
            prop_assert_eq!(live.positions[0].qty, 3.5);
            prop_assert_eq!(live.positions[0].entry_price, 250.0);
        }
    }
}
