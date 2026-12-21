//! Hyperliquid / Entropy account WebSocket: one socket
//! per connected account, carrying positions + equity + available +
//! open orders + order updates + fills in real time. REST polling
//! runs unified 20s reconciliation while the socket is healthy and
//! switches to 1s takeover when it degrades (30s degraded / 50s disconnect).
//!
//! Channel survey (live probes 2026-11-27, frames archived under the
//! goal workspace `evidence/phase33/`). `webData2` — the channel the
//! order names — is DEAD on the live server: subscribing
//! `{"type":"webData2","user":"0x…"}` (twice, with and without
//! `"dex":""`) is rejected with `{"channel":"error","data":"Error
//! parsing JSON into valid websocket request: …"}`. Its successor
//! `webData3` acks, but its position-carrying shape for a non-empty
//! account is unverified (the captured frame for an empty account
//! carries no positions anywhere). The snapshot is therefore taken
//! from the two channels whose frames are byte-shape-identical to
//! the REST responses the parsers already handle:
//! `clearinghouseState` (per dex, positions + margin +
//! withdrawable) and `openOrders` (per dex). `orderUpdates` and
//! `userFills` subscribe exactly as ordered. NO signature is needed
//! for any of them: the official Python SDK's `websocket_manager.py`
//! sends only `{"method":"subscribe","subscription":{…}}` with no
//! key and no signing, and all four subscriptions acked live.
//!
//! The venue pushes a full `clearinghouseState` + `openOrders`
//! snapshot every ~5s even for an idle account (measured 2026-11-27:
//! 1.06s, 4.64s, 9.62s, 14.66s, …). The 3s runner freshness rule
//! therefore cannot read the last-frame time directly — the 1s
//! health tick touches `live.ts` while the socket is healthy, so
//! the 3s rule means "the WS pipeline is alive", not "a frame
//! arrived in the last 3s".
//!
//! First-frame latency (VM, sandbox gateway — not the user's
//! network): dial → first data frame ≈ 1.1s. The app logs the
//! real-machine number on every (re)connect; see
//! `on_clearinghouse_frame`.

use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use serde_json::Value;

use super::order::{hl_side_to_side, parse_open_orders, parse_order_status_response};
use super::rest::{
    cached_is_unified_account, merge_perp, merge_spot_with_overlap, try_parse_clearinghouse_state,
    SpotBalance,
};
use super::{HyperliquidAdapter, Snapshot};
use crate::core::types::{Order, OrderInfo, TradeInfo};
use crate::core::util::f64_from;
use crate::venues::common::{
    run_private_ws_loop, sync_orders_on_reconnect, AccountWsLifecycle, PrivateWsHandler,
    PrivateWsPing, WsRpcHub,
};

/// Account-WS endpoint (same as the public market WS).
pub const WS_URL: &str = "wss://api.hyperliquid.xyz/ws";

/// Application-level JSON ping every 20s (`{"method":"ping"}`).
const PING_INTERVAL: Duration = Duration::from_secs(20);

/// Health tick: degradation check + `live.ts` touch while healthy.
const HEALTH_TICK: Duration = Duration::from_secs(1);

/// Per-dex account snapshots for the WS merge: the
/// `clearinghouseState` channel pushes one dex at a time, and the
/// published snapshot is main + io + spot, exactly like the REST
/// aggregation in `fetch_account_state`.
#[derive(Default)]
pub(crate) struct WsLegs {
    pub(crate) main: Option<Snapshot>,
    pub(crate) main_at: Option<Instant>,
    pub(crate) io: Option<Snapshot>,
    pub(crate) io_at: Option<Instant>,
    pub(crate) last_main_fill_at: Option<Instant>,
    pub(crate) last_io_fill_at: Option<Instant>,
    pub(crate) spot: Option<Vec<SpotBalance>>,
    /// Perp `margin_used_usd` observed when `spot` was last refreshed from REST.
    pub(crate) spot_perp_margin_at_fetch: Option<f64>,
    pub(crate) open_main: Vec<Order>,
    pub(crate) open_io: Vec<Order>,
}

/// - main dex (`""`): coins WITHOUT a `:` prefix (e.g. `"BTC"`).
/// - HIP-3 builder dex (e.g. `"io"`): coins starting with `"{dex}:"` (e.g. `"io:NVDA"`).
pub(crate) fn coin_matches_dex(coin: &str, dex: &str) -> bool {
    if dex.is_empty() {
        !coin.contains(':')
    } else {
        coin.strip_prefix(dex)
            .is_some_and(|rest| rest.starts_with(':'))
    }
}

/// Like `coin_matches_dex`, but excludes synthetic spot holdings (`"{COIN} (spot)"`).
fn is_perp_for_dex(symbol: &str, dex: &str) -> bool {
    !symbol.ends_with(" (spot)") && coin_matches_dex(symbol, dex)
}

/// Returns `true` when an order identified by `cloid` and/or `oid` is already
/// tracked in `orders` under a different `account_id`.
pub(super) fn is_owned_by_other_account(
    orders: &crate::store::orders::OrderStore,
    my_account_id: &str,
    cloid: &str,
    oid: &str,
) -> bool {
    if !cloid.is_empty()
        && orders
            .get(cloid)
            .is_some_and(|o| o.account_id != my_account_id)
    {
        return true;
    }
    if !oid.is_empty() {
        if orders
            .get(oid)
            .is_some_and(|o| o.account_id != my_account_id)
        {
            return true;
        }
        if orders
            .list()
            .iter()
            .any(|o| o.order_id == oid && o.account_id != my_account_id)
        {
            return true;
        }
    }
    false
}

/// Collect `(foreign_oids, foreign_cloids)` for orders currently tracked under
/// any account other than `my_account_id`.
pub(super) fn foreign_order_keys(
    orders: &crate::store::orders::OrderStore,
    my_account_id: &str,
) -> (
    std::collections::HashSet<String>,
    std::collections::HashSet<String>,
) {
    let mut oids = std::collections::HashSet::new();
    let mut cloids = std::collections::HashSet::new();
    for o in orders.list() {
        if o.account_id != my_account_id {
            if !o.order_id.is_empty() {
                oids.insert(o.order_id);
            }
            if !o.client_order_id.is_empty() {
                cloids.insert(o.client_order_id);
            }
        }
    }
    (oids, cloids)
}

/// One `clearinghouseState` frame: `(dex, snapshot)`. The frame data
/// is `{dex, user, clearinghouseState: {...}}` — the inner object is
/// the REST shape, parsed by the same function.
pub(crate) fn parse_clearinghouse_frame(data: &Value) -> Option<(String, Snapshot)> {
    if data["clearinghouseState"].is_null() {
        return None;
    }
    let snap = try_parse_clearinghouse_state(&data["clearinghouseState"]).ok()?;
    Some((
        data["dex"].as_str().unwrap_or("").to_string(),
        snap,
    ))
}

/// One `openOrders` frame: `(dex, orders)`. The frame data is
/// `{dex, user, orders: [...]}` — the array is the REST shape.
pub(crate) fn parse_open_orders_frame(
    data: &Value,
    exchange_id: &str,
    account_id: &str,
) -> Option<(String, Vec<Order>)> {
    let orders = parse_open_orders(&data["orders"], exchange_id, account_id).ok()?;
    Some((data["dex"].as_str().unwrap_or("").to_string(), orders))
}

/// One `orderUpdates` frame: a list of `{order, status,
/// statusTimestamp}` objects (a single object is accepted too — the
/// server sends one applied block per message). Mapped through the
/// same parser as the REST `orderStatus` response. An order the
/// exchange reports without a cloid falls back to its oid, exactly
/// like the open-orders import.
/// One `orderUpdates` frame: a list of `{order, status,
/// statusTimestamp}` items. The WS item is single-nested, but
/// `parse_order_status_response` expects the REST `orderStatus`
/// nesting (`{"order": {"order": {...}, "status": ...}}`), so each
/// item is re-wrapped here. One `OrderInfo` per item that parses.
pub(crate) fn parse_order_updates_frame(
    data: &Value,
    exchange_id: &str,
    account_id: &str,
) -> Vec<OrderInfo> {
    let items: &[Value] = match data.as_array() {
        Some(a) => a,
        None => std::slice::from_ref(data),
    };
    items
        .iter()
        .filter_map(|item| {
            // Fills carry no cloid; the parser falls back to this.
            let cloid = item["order"]["cloid"]
                .as_str()
                .filter(|c| !c.is_empty())
                .map(|c| c.to_string())
                .unwrap_or_else(|| {
                    item["order"]["oid"]
                        .as_u64()
                        .map(|o| o.to_string())
                        .unwrap_or_default()
                });
            let wrapped = serde_json::json!({ "order": item });
            parse_order_status_response(&wrapped, exchange_id, account_id, &cloid, None).ok()
        })
        .collect()
}

/// One fill object from a `userFills` frame, mapped exactly like the
/// REST `userFillsByTime` rows (`parse_fills`). The cloid is resolved
/// by the caller from the store (fills carry no cloid).
fn parse_ws_fill(f: &Value, exchange_id: &str, account_id: &str, cloid: &str) -> Option<TradeInfo> {
    Some(TradeInfo {
        trade_id: f["tid"].as_u64().map(|n| n.to_string()).unwrap_or_default(),
        exchange_id: exchange_id.to_string(),
        order_id: f["oid"].as_u64().map(|n| n.to_string()).unwrap_or_default(),
        client_order_id: cloid.to_string(),
        account_id: account_id.to_string(),
        symbol: f["coin"].as_str().unwrap_or("").to_string(),
        side: hl_side_to_side(f["side"].as_str().unwrap_or("B")),
        price: f64_from(&f["px"]),
        quantity: f64_from(&f["sz"]),
        fee: Some(f64_from(&f["fee"])),
        fee_currency: Some(f["feeToken"].as_str().unwrap_or("USDC").trim().to_string()),
        timestamp: f["time"].as_i64().unwrap_or(0),
    })
}

/// One `userFills` frame: the fills, each with its cloid resolved
/// from the store by oid (our orders), or the oid itself for orders
/// the store never saw (website orders still get recorded).
pub(crate) fn parse_user_fills_frame(
    data: &Value,
    exchange_id: &str,
    account_id: &str,
    cloid_of_oid: &dyn Fn(&str) -> Option<String>,
) -> Vec<TradeInfo> {
    let Some(arr) = data["fills"].as_array() else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|f| {
            let oid = f["oid"].as_u64().map(|n| n.to_string()).unwrap_or_default();
            let cloid = cloid_of_oid(&oid).unwrap_or_else(|| oid.clone());
            parse_ws_fill(f, exchange_id, account_id, &cloid)
        })
        .collect()
}

impl HyperliquidAdapter {
    /// The six subscriptions for one account: the per-dex account
    /// state (main + io) plus the account-wide order and fill feeds.
    /// No signature, no key — the venue's account data is public.
    fn subscriptions(&self) -> [String; 6] {
        let user = &self.address;
        let sub = |t: &str, dex: Option<&str>| {
            let mut s = serde_json::json!({
                "method": "subscribe",
                "subscription": {"type": t, "user": user},
            });
            if let Some(d) = dex {
                s["subscription"]["dex"] = Value::String(d.to_string());
            }
            s.to_string()
        };
        [
            sub("clearinghouseState", Some("")),
            sub("clearinghouseState", Some("io")),
            sub("openOrders", Some("")),
            sub("openOrders", Some("io")),
            sub("orderUpdates", None),
            sub("userFills", None),
        ]
    }

    /// The account-WS run loop: dial, subscribe, read until the
    /// socket drops, then reconnect with backoff (0.5s → 10s). Exits
    /// when the adapter stops running (disconnect / delete).
    pub(crate) async fn ws_loop(&self) {
        run_private_ws_loop(self).await;
    }

    /// Dispatch one text frame by channel. Unknown channels are
    /// ignored; a server `error` frame is logged (a rejected
    /// subscription must never fail silently).
    fn on_ws_text(&self, text: &str) {
        if !self.running.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return;
        };
        let recv = Instant::now();
        match v["channel"].as_str().unwrap_or("") {
            "clearinghouseState" => self.on_clearinghouse_frame(&v["data"], recv),
            "openOrders" => self.on_open_orders_frame(&v["data"]),
            "orderUpdates" => self.on_order_updates_frame(&v["data"]),
            "userFills" => self.on_user_fills_frame(&v["data"]),
            "post" => {
                let data = &v["data"];
                let rid = crate::venues::common::id_str(&data["id"]);
                if !rid.is_empty() {
                    self.ws_rpc.resolve(&rid, data.clone());
                }
            }
            "pong" => {
                self.note_ws_heartbeat();
            }
            "error" => {
                self.log(
                    "error",
                    format!("[私有 WS] {} 报错：{}", self.account_tag(), v["data"]),
                );
            }
            _ => {}
        }
    }

    /// Returns `true` when another live account shares the same master wallet
    /// address and is a Hyperliquid main-dex adapter (`adapter_id` starts with
    /// `"hyperliquid"`).
    pub(super) fn has_sibling_main_hl_account(&self) -> bool {
        let in_registry = {
            let reg = crate::core::util::lock_recover(super::active_hl_adapters());
            reg.iter().any(|(acct_id, (_instance_id, wallet, adapter_id))| {
                acct_id != &self.account_id
                    && wallet.eq_ignore_ascii_case(&self.address)
                    && adapter_id.starts_with("hyperliquid")
            })
        };
        if in_registry {
            return true;
        }
        let map = crate::core::util::read_recover(&self.live);
        map.values().any(|entry| {
            entry.account_id != self.account_id
                && entry
                    .wallet_key
                    .as_deref()
                    .is_some_and(|w| w.eq_ignore_ascii_case(&self.address))
                && entry.adapter_id.starts_with("hyperliquid")
        })
    }

    /// A `clearinghouseState` frame replaces one dex leg wholesale
    /// (full snapshot, never a delta). Both legs must have arrived
    /// at least once before anything publishes — until then the
    /// merged snapshot would silently drop a dex. The REST poll
    /// normally fills the legs first, so this only delays the first
    /// WS publish by one frame at most.
    fn on_clearinghouse_frame(&self, data: &Value, recv: Instant) {
        let Some((dex, snap)) = parse_clearinghouse_frame(data) else {
            return;
        };
        if !dex.is_empty() && dex != "io" {
            return;
        }
        let status = crate::core::util::live_status(true, false).to_string();
        let latency_ms = self.latency_ms();
        let check_drift = !self.reconcile.in_grace(&self.account_id);

        // Execute watermark gate, `ws_legs` update + merge, `snapshot` update,
        // and `live.insert` atomically under a single `self.live.write()` guard
        // preserving strict acyclic lock order:
        // `live -> {reconcile, ws_legs, snapshot}`.
        let outcome = {
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            let prev_live_positions = map.get(&self.account_id).map(|l| l.positions.clone());
            let is_unified = cached_is_unified_account(&self.address.to_lowercase());
            let merged = {
                let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
                if !dex.is_empty() && legs.main.is_none() {
                    // Reject stale io frames arriving before the first main frame so they
                    // cannot be cached and merged later.
                    if let Some(hw) = self.reconcile.last_watermark(&self.account_id) {
                        if recv < hw {
                            return;
                        }
                    }
                    // Cache io leg without advancing reconcile watermarks until main dex is present.
                    legs.io = Some(snap);
                    legs.io_at = Some(recv);
                    return;
                }
                if !self.reconcile.accept_snapshot(&self.account_id, recv) {
                    return;
                }
                self.reconcile
                    .note_ws_position_snapshot(&self.account_id, recv);
                match dex.as_str() {
                    "" => {
                        legs.main = Some(snap);
                        legs.main_at = Some(recv);
                    }
                    _ => {
                        legs.io = Some(snap);
                        legs.io_at = Some(recv);
                    }
                }
                if legs.main.is_none() {
                    return;
                }
                let mut main_snap = legs.main.clone().unwrap_or_default();
                let mut io_snap = legs.io.clone().unwrap_or_default();
                if let Some(ref live_ps) = prev_live_positions {
                    if dex.is_empty() {
                        let io_stale = match (legs.io_at, legs.last_io_fill_at) {
                            (Some(at), Some(fill_at)) => at < fill_at,
                            (None, Some(_)) => true,
                            _ => false,
                        };
                        if io_stale {
                            io_snap.positions = live_ps
                                .iter()
                                .filter(|p| is_perp_for_dex(&p.symbol, "io"))
                                .cloned()
                                .collect();
                        }
                    } else {
                        let main_stale = match (legs.main_at, legs.last_main_fill_at) {
                            (Some(at), Some(fill_at)) => at < fill_at,
                            (None, Some(_)) => true,
                            _ => false,
                        };
                        if main_stale {
                            main_snap.positions = live_ps
                                .iter()
                                .filter(|p| is_perp_for_dex(&p.symbol, ""))
                                .cloned()
                                .collect();
                        }
                    }
                }
                let mut m = merge_perp(main_snap, io_snap);
                if let Some(spot) = &legs.spot {
                    let overlap_cap = if is_unified {
                        let margin_changed_vs_spot = legs
                            .spot_perp_margin_at_fetch
                            .is_some_and(|at_fetch| (m.margin_used_usd - at_fetch).abs() > 1e-6);
                        if margin_changed_vs_spot {
                            Some(
                                legs.spot_perp_margin_at_fetch
                                    .unwrap_or(m.margin_used_usd)
                                    .max(0.0),
                            )
                        } else {
                            Some(m.margin_used_usd.max(0.0))
                        }
                    } else {
                        None
                    };
                    m = merge_spot_with_overlap(m, spot, overlap_cap, &|_| None);
                }
                m
            };
            let (margin_changed, positions_changed) = {
                let mut snap_guard = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                let prev_margin_used = snap_guard.margin_used_usd;
                let pos_changed = snap_guard.positions.len() != merged.positions.len()
                    || snap_guard.positions.iter().any(|prev| {
                        !merged.positions.iter().any(|cur| {
                            cur.symbol == prev.symbol
                                && cur.side == prev.side
                                && (cur.qty - prev.qty).abs() <= 1e-9
                        })
                    });
                *snap_guard = merged.clone();
                (
                    (merged.margin_used_usd - prev_margin_used).abs() > 1e-6,
                    pos_changed,
                )
            };
            let old_positions = if check_drift {
                map.get(&self.account_id).map(|old| old.positions.clone())
            } else {
                None
            };
            let live = crate::core::types::AccountLive {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                wallet_key: Some(self.address.to_lowercase()),
                status,
                latency_ms,
                equity_usd: merged.equity_usd,
                available_usd: Some(merged.available_usd),
                pnl_usd: Some(merged.pnl_usd),
                currency: "USDC".to_string(),
                positions: merged.positions,
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: crate::core::util::now_ms(),
            };
            map.insert(self.account_id.clone(), live.clone());
            // Acyclic lock order `live -> last_error`.
            *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            (live, old_positions, margin_changed, positions_changed)
        };
        let (live, old_positions, margin_changed, positions_changed) = outcome;
        self.orders.note_snapshot(&self.account_id, recv);
        if let Some(old_ps) = old_positions {
            let mut syms: Vec<&str> = live.positions.iter().map(|p| p.symbol.as_str()).collect();
            for q in &old_ps {
                if !syms.contains(&q.symbol.as_str()) {
                    syms.push(&q.symbol);
                }
            }
            for s in syms {
                let signed = |ps: &[crate::core::types::LivePosition]| {
                    ps.iter()
                        .find(|p| p.symbol == s)
                        .map(|p| if p.side == "long" { p.qty } else { -p.qty })
                        .unwrap_or(0.0)
                };
                let (o, n) = (signed(&old_ps), signed(&live.positions));
                if (o - n).abs() > self.step_for(s).unwrap_or(0.0).max(1e-9) {
                    self.log(
                        "warn",
                        format!(
                            "[REST] {} 持仓对账偏差：{s} 本地 {o:+} → 快照 {n:+}",
                            self.account_tag()
                        ),
                    );
                }
            }
        }
        // Mark the socket alive and publish once only after `accept_snapshot` and merge.
        self.publish_ws_recovered_live(live);
        // P2: Unified Account `spotClearinghouseState.USDC.hold` can go stale
        // when perp `margin_used_usd` shifts on WS; wake the 350ms coalesced
        // `rest_loop` (`poll_account(true)` bypasses the 3s wallet cache).
        let margin_wake_due = margin_changed
            && self
                .last_poll
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .map(|t| t.elapsed() >= std::time::Duration::from_secs(15))
                .unwrap_or(true);
        if positions_changed || margin_wake_due {
            self.wake.notify_one();
        }
        // First-frame instrumentation: dial → frame
        // plus frame → published position, logged once per connection.
        let mut st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(sess) = st.session.as_mut() {
            if sess.first_frame_ms.is_none() {
                let connect_ms = recv.saturating_duration_since(sess.connected_at).as_millis();
                sess.first_frame_ms = Some(connect_ms);
                let apply_ms = recv.elapsed().as_millis();
                drop(st);
                self.log(
                    "debug",
                    format!(
                        "[私有 WS] {} 首帧：连接后 {connect_ms}ms，帧到持仓 {apply_ms}ms",
                        self.account_tag()
                    ),
                );
            }
        }
    }

    /// An `openOrders` frame replaces the store's open list for this
    /// account (same merge as the REST sync). Orders missing from the
    /// frame are NOT reconciled here — the 20s REST sync owns that;
    /// reconciling on every 5s frame would spam REST queries.
    fn on_open_orders_frame(&self, data: &Value) {
        let Some((dex, orders)) = parse_open_orders_frame(data, &self.id, &self.account_id) else {
            return;
        };
        if !dex.is_empty() && dex != "io" {
            return;
        }
        self.note_ws_frame();
        let my_dex = self.dex_name();
        let has_sibling_hl = !my_dex.is_empty() && self.has_sibling_main_hl_account();
        let merged = {
            let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
            if dex.is_empty() {
                legs.open_main = orders;
            } else {
                legs.open_io = orders;
            }
            if my_dex.is_empty() {
                legs.open_main.clone()
            } else if has_sibling_hl {
                // Sibling Hyperliquid account shares this wallet and owns main-dex orders.
                legs.open_io
                    .iter()
                    .filter(|o| coin_matches_dex(&o.symbol, my_dex))
                    .cloned()
                    .collect()
            } else {
                // Entropy merges `io` + `main` open orders (dedup by order_id).
                // Skip any main-dex open order already tracked under another account
                // (e.g. a sibling Hyperliquid account sharing the same wallet).
                let mut combined = legs.open_io.clone();
                let mut seen: std::collections::HashSet<String> =
                    combined.iter().map(|o| o.order_id.clone()).collect();
                let main_orders = legs.open_main.clone();
                drop(legs);
                let (foreign_oids, foreign_cloids) =
                    foreign_order_keys(&self.orders, &self.account_id);
                for o in main_orders {
                    if foreign_oids.contains(&o.order_id)
                        || (!o.client_order_id.is_empty()
                            && foreign_cloids.contains(&o.client_order_id))
                    {
                        continue;
                    }
                    if seen.insert(o.order_id.clone()) {
                        combined.push(o);
                    }
                }
                combined
            }
        };
        let _ = self.orders.merge_open_orders(&self.account_id, &merged);
    }

    /// An `orderUpdates` frame applies each order status to the store
    /// — this is the execution layer's main confirmation path (Phase
    /// 3.3 §5). Unknown active website orders are imported so they appear
    /// immediately without waiting for the 20s REST sync.
    fn on_order_updates_frame(&self, data: &Value) {
        let dex = self.dex_name();
        let has_sibling_hl = !dex.is_empty() && self.has_sibling_main_hl_account();
        let updates: Vec<OrderInfo> = parse_order_updates_frame(data, &self.id, &self.account_id)
            .into_iter()
            .filter(|info| {
                if dex.is_empty() {
                    coin_matches_dex(&info.symbol, "")
                } else if has_sibling_hl {
                    coin_matches_dex(&info.symbol, dex)
                } else {
                    coin_matches_dex(&info.symbol, dex) || coin_matches_dex(&info.symbol, "")
                }
            })
            .collect();
        if updates.is_empty() {
            return;
        }
        self.note_ws_frame();
        for info in &updates {
            if is_owned_by_other_account(
                &self.orders,
                &self.account_id,
                &info.client_order_id,
                &info.order_id,
            ) {
                continue;
            }
            let mut update = info.clone();
            if update.origin.is_empty() {
                update.origin = "external".to_string();
            }
            self.orders.apply_query(&update);
        }
    }

    /// A `userFills` frame applies each NEW fill to the local position
    /// at once (the snapshot
    /// corrects within 5s, it does not gate). Dedup is (oid, size,
    /// time); a snapshot replay (`isSnapshot`) only records fills,
    /// never moves positions — the fills it replays are already in the
    /// base. The fill record itself is always appended.
    fn on_user_fills_frame(&self, data: &Value) {
        let dex = self.dex_name();
        let has_sibling_hl = !dex.is_empty() && self.has_sibling_main_hl_account();
        let fills: Vec<TradeInfo> = parse_user_fills_frame(data, &self.id, &self.account_id, &|oid| {
            self.orders
                .get_by_account_oid(&self.account_id, oid)
                .map(|o| o.client_order_id)
        })
        .into_iter()
        .filter(|f| {
            coin_matches_dex(&f.symbol, dex)
                || (!dex.is_empty() && coin_matches_dex(&f.symbol, ""))
        })
        .collect();
        if fills.is_empty() {
            return;
        }
        let now = Instant::now();
        let replay = data["isSnapshot"].as_bool().unwrap_or(false);
        let mut latest_live = None;
        for f in &fills {
            let oid = f.order_id.parse::<u64>().unwrap_or(0);
            let tid = f.trade_id.parse::<u64>().unwrap_or(0);
            let trade_key = if tid != 0 {
                tid.to_string()
            } else {
                format!("{}:{}", f.timestamp, f.quantity.to_bits())
            };
            let delta = self.orders.note_applied_trade_fill(
                &self.account_id,
                &oid.to_string(),
                &trade_key,
                f.quantity,
            );
            if !replay && delta > 1e-12 && self.orders.fill_fresh(&self.account_id, now) {
                if let Some(live) =
                    self.sync
                        .apply_fill(&self.account_id, &f.symbol, &f.side, delta, f.price)
                {
                    {
                        let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
                        if coin_matches_dex(&f.symbol, "io") {
                            legs.last_io_fill_at = Some(now);
                        } else if is_perp_for_dex(&f.symbol, "") {
                            legs.last_main_fill_at = Some(now);
                        }
                    }
                    latest_live = Some(live);
                }
            }
        }
        if let Some(live) = latest_live {
            self.publish_ws_recovered_live(live);
        } else {
            self.note_ws_frame();
        }
        // Group by cloid: one append per order keeps the store write
        // to one lock per order, not one per fill.
        // P1 #10: for main-dex fills on Entropy, still apply `sync.apply_fill`
        // above so Entropy's merged live positions stay fresh, but skip
        // persisting fills to `OrderStore` when a sibling Hyperliquid account
        // shares the wallet OR when the order is owned by another account
        // (symmetrically enforced even when `dex.is_empty()`).
        let mut by_cloid: Vec<(String, Vec<TradeInfo>)> = Vec::new();
        for f in fills {
            if is_owned_by_other_account(
                &self.orders,
                &self.account_id,
                &f.client_order_id,
                &f.order_id,
            ) {
                continue;
            }
            if !dex.is_empty() && !coin_matches_dex(&f.symbol, dex) && has_sibling_hl {
                continue;
            }
            match by_cloid.iter_mut().find(|(c, _)| *c == f.client_order_id) {
                Some((_, v)) => v.push(f),
                None => by_cloid.push((f.client_order_id.clone(), vec![f])),
            }
        }
        for (cloid, v) in by_cloid {
            self.orders.append_fills(&cloid, v);
        }
    }

}


impl crate::venues::common::AccountWsLifecycle for HyperliquidAdapter {
    fn ws_state_lock(&self) -> &std::sync::Mutex<crate::venues::common::AccountWsState> {
        &self.ws_state
    }
    fn live_map_ref(&self) -> &std::sync::RwLock<std::collections::HashMap<String, crate::core::types::AccountLive>> {
        &self.live
    }
    fn last_error_lock(&self) -> &std::sync::Mutex<Option<String>> {
        &self.last_error
    }
    fn ws_running_flag(&self) -> &AtomicBool {
        &self.running
    }
    fn ws_bus_ref(&self) -> &crate::bus::EventBus {
        &self.bus
    }
    fn ws_account_id(&self) -> &str {
        &self.account_id
    }
    fn ws_account_tag(&self) -> String {
        self.account_tag()
    }
    fn ws_log(&self, level: &str, msg: String) {
        self.log(level, msg);
    }
    fn ws_publish_live(&self, source: &'static str) {
        self.publish_live(source);
    }
    fn ws_reconnect_notify(&self) -> Option<std::sync::Arc<tokio::sync::Notify>> {
        Some(
            self.ws_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .reconnect_notify(),
        )
    }
    fn ws_patch_live_status(&self, source: &'static str) {
        self.patch_live_status(Some(source));
    }
}

#[async_trait::async_trait]
impl PrivateWsHandler for HyperliquidAdapter {
    fn ws_url(&self) -> &str {
        WS_URL
    }
    fn running_flag(&self) -> &AtomicBool {
        &self.running
    }
    fn stop_notify(&self) -> &tokio::sync::Notify {
        &self.stop
    }
    fn ws_bus(&self) -> &crate::bus::EventBus {
        &self.bus
    }
    fn ws_venue_label(&self) -> &'static str {
        "Hyperliquid"
    }
    fn ws_rpc_hub(&self) -> Option<&WsRpcHub> {
        Some(&self.ws_rpc)
    }
    fn ping_mode(&self) -> PrivateWsPing {
        PrivateWsPing::Text("{\"method\":\"ping\"}")
    }
    fn ping_interval(&self) -> Duration {
        PING_INTERVAL
    }
    fn health_tick_interval(&self) -> Duration {
        HEALTH_TICK
    }
    async fn baseline_sync(&self, attempt: u32) {
        self.poll_account_force().await;
        sync_orders_on_reconnect(
            self,
            &self.orders,
            Some(self.sync.as_ref()),
            &self.bus,
            &self.account_id,
            attempt,
            true,
        )
        .await;
    }
    async fn build_subscriptions(&self) -> Vec<String> {
        self.subscriptions().into_iter().collect()
    }
    fn on_ws_text_frame(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        self.on_ws_text(text);
        Ok(None)
    }
    fn on_ws_control_frame(&self) {
        self.note_ws_heartbeat();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::core::types::OrderStatus;
    use crate::core::util::now_ms;
    use crate::store::orders::OrderStore;
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    /// Real `clearinghouseState` envelope, captured live 2026-11-27
    /// from wss://api.hyperliquid.xyz/ws for
    /// 0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a (an empty account):
    /// the frame shape is verbatim; the two positions are rows in the
    /// documented `assetPositions` shape (the same shape the REST
    /// parser already consumes), with margin/withdrawable set to
    /// match. The io leg is the same envelope with dex "io" and no
    /// positions.
    fn main_clearinghouse_data() -> Value {
        serde_json::from_str(
            r#"{"dex":"","user":"0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a","clearinghouseState":{"marginSummary":{"accountValue":"15000.0","totalNtlPos":"14900.0","totalRawUsd":"0.0","totalMarginUsed":"0.0"},"crossMarginSummary":{"accountValue":"15000.0","totalNtlPos":"14900.0","totalRawUsd":"0.0","totalMarginUsed":"0.0"},"crossMaintenanceMarginUsed":"0.0","withdrawable":"8000.0","assetPositions":[{"position":{"coin":"BTC","szi":"0.1","entryPx":"90000.0","positionValue":"9100.0","unrealizedPnl":"100.0"},"type":"oneWay"},{"position":{"coin":"ETH","szi":"-2.0","entryPx":"3000.0","positionValue":"5800.0","unrealizedPnl":"200.0"},"type":"oneWay"}],"time":1795766763068}}"#,
        )
        .expect("fixture json")
    }

    fn io_clearinghouse_data() -> Value {
        serde_json::from_str(
            r#"{"dex":"io","user":"0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a","clearinghouseState":{"marginSummary":{"accountValue":"200.0","totalNtlPos":"0.0","totalRawUsd":"0.0","totalMarginUsed":"0.0"},"crossMarginSummary":{"accountValue":"200.0","totalNtlPos":"0.0","totalRawUsd":"0.0","totalMarginUsed":"0.0"},"crossMaintenanceMarginUsed":"0.0","withdrawable":"150.0","assetPositions":[],"time":1795766763068}}"#,
        )
        .expect("fixture json")
    }

    /// Real `openOrders` envelope (captured live, same session):
    /// shape verbatim, three orders in the documented row shape.
    fn open_orders_data() -> Value {
        serde_json::from_str(
            r#"{"dex":"","user":"0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a","orders":[{"coin":"BTC","side":"B","limitPx":"90000.0","sz":"0.01","oid":1001,"timestamp":1795766763000,"origSz":"0.01","cloid":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","orderType":"Limit","isTrigger":false,"reduceOnly":false},{"coin":"ETH","side":"A","limitPx":"3000.0","sz":"1.0","oid":1002,"timestamp":1795766763001,"origSz":"1.0","cloid":"0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","orderType":"Limit","isTrigger":false,"reduceOnly":false},{"coin":"BTC","side":"A","limitPx":"91000.0","sz":"0.01","oid":1003,"timestamp":1795766763002,"origSz":"0.01","cloid":"0xcccccccccccccccccccccccccccccccc","orderType":"Take Profit Market","isTrigger":true,"triggerPx":"91000.0","reduceOnly":true}]}"#,
        )
        .expect("fixture json")
    }

    /// One `orderUpdates` FILLED item. No live data frame was
    /// captured (no order activity during the probe window), so the
    /// shape is the documented `{order, status, statusTimestamp}`
    /// block — the same shape the REST `orderStatus` parser consumes.
    fn order_updates_filled() -> Value {
        serde_json::from_str(
            r#"[{"order":{"coin":"BTC","side":"B","limitPx":"90000.0","sz":"0.0","oid":1001,"timestamp":1795766763000,"origSz":"0.01","cloid":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","orderType":"Limit","tif":"Gtc"},"status":"filled","statusTimestamp":1795766764000}]"#,
        )
        .expect("fixture json")
    }

    /// Real `userFills` snapshot, captured live 2026-11-27
    /// (isSnapshot=true, two fills for the test address) — verbatim.
    fn user_fills_data() -> Value {
        serde_json::from_str(
            r#"{"isSnapshot":true,"user":"0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a","fills":[{"coin":"ETH","px":"1909.6","sz":"0.0157","side":"B","time":1785978068530,"startPosition":"0.0","dir":"Open Long","closedPnl":"0.0","hash":"0x79b7f863e289095d7b31044189d50d02023f00497d8c282f1d80a3b6a18ce348","oid":511087664983,"crossed":true,"fee":"0.013491","tid":632037799211354,"feeToken":"USDC","twapId":null},{"coin":"ETH","px":"1853.7","sz":"0.0157","side":"A","time":1786462934423,"startPosition":"0.0157","dir":"Close Long","closedPnl":"-0.87763","hash":"0xb3b5965126ff0608b52f0441f17686010100ae36c1f224da577e41a3e5f2dff3","oid":514591959746,"crossed":true,"fee":"0.012572","tid":472987449843967,"feeToken":"USDC","twapId":null}]}"#,
        )
        .expect("fixture json")
    }

    type TestAdapterBundle = (
        Arc<HyperliquidAdapter>,
        Arc<RwLock<HashMap<String, crate::core::types::AccountLive>>>,
        Arc<OrderStore>,
    );

    fn adapter() -> TestAdapterBundle {
        // The adapter's sync MUST share this live map (D10): fills it
        // applies go through `sync.apply_fill` on the same map the
        // tests read — a separate SyncManager would swallow them.
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = Arc::new(OrderStore::new());
        let a = Arc::new(HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-1".to_string(), EventBus::new(16), live.clone(), orders.clone(), sync.reconcile_state()),
            None,
            "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a".to_string(),
            None,
            sync,
        ));
        a.running.store(true, std::sync::atomic::Ordering::SeqCst);
        (a, live, orders)
    }

    fn live_of(
        live: &Arc<RwLock<HashMap<String, crate::core::types::AccountLive>>>,
    ) -> crate::core::types::AccountLive {
        live.read()
            .unwrap()
            .get("acc-1")
            .expect("live published")
            .clone()
    }

    /// Seed the live map with one connected account carrying these
    /// positions (D10: the local estimate a snapshot corrects).
    fn seed_live(
        live: &Arc<RwLock<HashMap<String, crate::core::types::AccountLive>>>,
        positions: Vec<crate::core::types::LivePosition>,
    ) {
        live.write().unwrap().insert(
            "acc-1".to_string(),
            crate::core::types::AccountLive {
                available_usd: Some(8000.0),
                source: "ws".to_string(),
                ts: now_ms(),
                ..crate::venues::common::test_support::test_live(
                    "acc-1",
                    "hyperliquid",
                    "USDC",
                    15000.0,
                    positions,
                )
            },
        );
    }

    fn pos(symbol: &str, side: &str, qty: f64) -> crate::core::types::LivePosition {
        crate::core::types::LivePosition {
            unrealized_pnl: 0.0,
            is_isolated: Some(false),
            ..crate::venues::common::test_support::test_pos(symbol, side, qty, 90000.0, 91000.0)
        }
    }

    /// One live (non-snapshot) `userFills` frame with a single fill.
    fn live_fill_frame(oid: u64, sz: &str, side: &str, time: i64) -> Value {
        serde_json::json!({"isSnapshot": false, "fills": [
            {"coin":"BTC","side":side,"px":"90000.0","sz":sz,"time":time,"tid":1,"oid":oid,"fee":"0.0","feeToken":"USDC"}
        ]})
    }

    #[test]
    fn clearinghouse_frame_replaces_positions_without_accumulating() {
        let (a, live, _) = adapter();
        a.on_clearinghouse_frame(&main_clearinghouse_data(), Instant::now());
        // Main leg publishes immediately even before io arrives (so an io REST
        // init failure never stalls main WS publishing).
        assert_eq!(live_of(&live).positions.len(), 2);
        a.on_clearinghouse_frame(&io_clearinghouse_data(), Instant::now());
        let l = live_of(&live);
        assert_eq!(l.source, "ws");
        assert!(!l.degraded);
        assert_eq!(l.positions.len(), 2);
        assert!((l.equity_usd - 15200.0).abs() < 1e-9);
        assert!((l.available_usd.unwrap_or(0.0) - 8150.0).abs() < 1e-9);
        assert!((l.pnl_usd.unwrap() - 300.0).abs() < 1e-9);
        let btc = l.positions.iter().find(|p| p.symbol == "BTC").unwrap();
        assert_eq!(btc.side, "long");
        assert!((btc.qty - 0.1).abs() < 1e-12);
        assert!((btc.mark_price - 91000.0).abs() < 1e-9);
        let eth = l.positions.iter().find(|p| p.symbol == "ETH").unwrap();
        assert_eq!(eth.side, "short");
        assert!((eth.qty - 2.0).abs() < 1e-12);
        assert!((eth.mark_price - 2900.0).abs() < 1e-9);
        // The same frame again: still 2 positions, same equity —
        // whole replacement, never an accumulation.
        a.on_clearinghouse_frame(&main_clearinghouse_data(), Instant::now());
        let l = live_of(&live);
        assert_eq!(l.positions.len(), 2);
        assert!((l.equity_usd - 15200.0).abs() < 1e-9);
    }

    #[test]
    fn fill_then_snapshot_does_not_double_count() {
        let (a, live, orders) = adapter();
        a.on_clearinghouse_frame(&main_clearinghouse_data(), Instant::now());
        a.on_clearinghouse_frame(&io_clearinghouse_data(), Instant::now());
        assert_eq!(live_of(&live).positions.len(), 2);
        // A real fill arrives as a snapshot replay: it is recorded,
        // but the position is NOT touched — the replay re-states fills
        // already in the base (D10), so applying it would double-count.
        a.on_user_fills_frame(&user_fills_data());
        assert_eq!(orders.list_fills().len(), 2);
        assert_eq!(orders.list_fills()[0].symbol, "ETH");
        // The fill did NOT move the position: the snapshot's ETH
        // short (2.0 @ 3000) is still exactly as the exchange said.
        let l = live_of(&live);
        assert_eq!(l.positions.len(), 2);
        let eth = l.positions.iter().find(|p| p.symbol == "ETH").unwrap();
        assert_eq!(eth.side, "short");
        assert!((eth.qty - 2.0).abs() < 1e-12);
        assert!((eth.entry_price - 3000.0).abs() < 1e-12);
        // The next snapshot still shows exactly the exchange state.
        a.on_clearinghouse_frame(&main_clearinghouse_data(), Instant::now());
        assert_eq!(live_of(&live).positions.len(), 2);
    }

    /// D10 (b): the same live fill pushed twice moves the position
    /// once — the second copy is recognised by (oid, size, time).
    #[test]
    fn live_user_fill_applies_once_even_when_pushed_twice() {
        let (a, live, orders) = adapter();
        seed_live(&live, vec![]);
        let frame = live_fill_frame(1001, "0.01", "B", 1000);
        a.on_user_fills_frame(&frame);
        a.on_user_fills_frame(&frame);
        let l = live_of(&live);
        assert_eq!(l.positions.len(), 1);
        assert_eq!(l.positions[0].side, "long");
        assert!((l.positions[0].qty - 0.01).abs() < 1e-12);
        assert!((l.positions[0].entry_price - 90000.0).abs() < 1e-12);
        assert_eq!(orders.list_fills().len(), 1);
    }

    /// D10 (d, fill first): a fill applied locally is wiped by the
    /// next snapshot, which replaces wholesale — not added on top.
    #[test]
    fn fill_before_snapshot_is_replaced_not_added() {
        let (a, live, _) = adapter();
        seed_live(&live, vec![]);
        a.on_user_fills_frame(&live_fill_frame(1001, "0.01", "B", 1000));
        assert_eq!(live_of(&live).positions.len(), 1);
        a.on_clearinghouse_frame(&main_clearinghouse_data(), Instant::now());
        a.on_clearinghouse_frame(&io_clearinghouse_data(), Instant::now());
        let l = live_of(&live);
        assert_eq!(l.positions.len(), 2);
        let btc = l.positions.iter().find(|p| p.symbol == "BTC").unwrap();
        assert!((btc.qty - 0.1).abs() < 1e-12);
    }

    /// D10 (d, snapshot first): a fill received after the snapshot
    /// applies on top of it.
    #[test]
    fn fill_after_snapshot_applies_on_top() {
        let (a, live, _) = adapter();
        a.on_clearinghouse_frame(&main_clearinghouse_data(), Instant::now());
        a.on_clearinghouse_frame(&io_clearinghouse_data(), Instant::now());
        assert_eq!(live_of(&live).positions.len(), 2);
        a.on_user_fills_frame(&live_fill_frame(1002, "0.02", "B", 2000));
        let l = live_of(&live);
        let btc = l.positions.iter().find(|p| p.symbol == "BTC").unwrap();
        assert!((btc.qty - 0.12).abs() < 1e-12);
    }

    /// D10 (c): the snapshot replaces the local estimate whole,
    /// whether local is above or below it — and a drift bigger than
    /// one step is logged (snapshot wins, log only).
    #[test]
    fn snapshot_replaces_local_estimate_in_both_directions() {
        let (a, live, _) = adapter();
        seed_live(&live, vec![pos("BTC", "long", 0.15)]);
        a.on_clearinghouse_frame(&main_clearinghouse_data(), Instant::now());
        a.on_clearinghouse_frame(&io_clearinghouse_data(), Instant::now());
        let btc = live_of(&live)
            .positions
            .into_iter()
            .find(|p| p.symbol == "BTC")
            .unwrap();
        assert!((btc.qty - 0.1).abs() < 1e-12);
        assert!(
            a.bus
                .snapshot_logs()
                .iter()
                .any(|l| l.message.contains("持仓对账偏差")),
            "drift 0.15 -> 0.1 must be logged"
        );
        seed_live(&live, vec![pos("BTC", "long", 0.05)]);
        a.on_clearinghouse_frame(&main_clearinghouse_data(), Instant::now());
        a.on_clearinghouse_frame(&io_clearinghouse_data(), Instant::now());
        let btc = live_of(&live)
            .positions
            .into_iter()
            .find(|p| p.symbol == "BTC")
            .unwrap();
        assert!((btc.qty - 0.1).abs() < 1e-12);
    }

    #[test]
    fn open_orders_frame_merges_into_store() {
        let (a, _, orders) = adapter();
        a.on_open_orders_frame(&open_orders_data());
        let open = orders.list_open();
        assert_eq!(open.len(), 3);
        let tp = open.iter().find(|o| o.order_id == "1003").unwrap();
        assert_eq!(tp.tpsl.as_deref(), Some("tp"));
        assert_eq!(tp.trigger_px, Some(91000.0));
        assert_eq!(tp.order_type, "trigger");
        // The same frame again: no duplicate rows.
        a.on_open_orders_frame(&open_orders_data());
        assert_eq!(orders.list_open().len(), 3);
    }

    #[test]
    fn order_updates_filled_maps_to_order_info() {
        let infos = parse_order_updates_frame(&order_updates_filled(), "hyperliquid", "acc-1");
        assert_eq!(infos.len(), 1);
        let info = &infos[0];
        assert_eq!(info.status, OrderStatus::Filled);
        assert_eq!(info.symbol, "BTC");
        assert_eq!(info.side, "buy");
        assert!((info.filled_quantity - 0.01).abs() < 1e-12);
        assert_eq!(info.average_fill_price, None);
        assert_eq!(info.client_order_id, "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    }

    #[test]
    fn user_fills_frame_maps_the_real_captured_fill() {
        let fills = parse_user_fills_frame(&user_fills_data(), "hyperliquid", "acc-1", &|_| None);
        assert_eq!(fills.len(), 2);
        let f = &fills[0];
        assert_eq!(f.symbol, "ETH");
        assert_eq!(f.side, "buy");
        assert!((f.price - 1909.6).abs() < 1e-9);
        assert!((f.quantity - 0.0157).abs() < 1e-12);
        assert_eq!(f.trade_id, "632037799211354");
        assert_eq!(f.order_id, "511087664983");
        assert!((f.fee.unwrap() - 0.013491).abs() < 1e-9);
        assert_eq!(f.fee_currency.as_deref(), Some("USDC"));
    }

    #[test]
    fn degraded_after_30s_of_silence_and_recovers_on_a_frame() {
        let mut st = crate::venues::common::AccountWsState::default();
        // Starts degraded: REST-only until the first frame.
        assert!(st.degraded);
        assert!(st.is_degraded_at(Instant::now()));
        let now = Instant::now();
        st.on_connect(now);
        st.on_frame(now);
        assert!(!st.is_degraded_at(now));
        assert!(!st.is_degraded_at(now + Duration::from_secs(29)));
        assert!(st.is_degraded_at(now + Duration::from_secs(30)));
        assert!(st.is_degraded_at(now + Duration::from_secs(31)));
        st.on_disconnect();
        assert!(st.is_degraded_at(now));
    }

    #[test]
    fn subscriptions_carry_no_signature_and_cover_both_dexes() {
        let (a, _, _) = adapter();
        let subs: Vec<Value> = a
            .subscriptions()
            .iter()
            .map(|s| serde_json::from_str(s).expect("valid json"))
            .collect();
        assert_eq!(subs.len(), 6);
        let types: Vec<&str> = subs
            .iter()
            .map(|s| s["subscription"]["type"].as_str().unwrap())
            .collect();
        assert_eq!(
            types,
            [
                "clearinghouseState",
                "clearinghouseState",
                "openOrders",
                "openOrders",
                "orderUpdates",
                "userFills"
            ]
        );
        for s in &subs {
            assert_eq!(s["method"], "subscribe");
            assert!(s["subscription"].get("signature").is_none());
            assert!(s["subscription"].get("apiKey").is_none());
            assert_eq!(
                s["subscription"]["user"],
                "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a"
            );
        }
        assert_eq!(subs[0]["subscription"]["dex"], "");
        assert_eq!(subs[1]["subscription"]["dex"], "io");
    }

    #[test]
    fn coin_matches_dex_filters_main_vs_hip3() {
        assert!(coin_matches_dex("BTC", ""));
        assert!(coin_matches_dex("ETH", ""));
        assert!(!coin_matches_dex("io:BTC", ""));
        assert!(!coin_matches_dex("xyz:NVDA", ""));
        assert!(coin_matches_dex("io:BTC", "io"));
        assert!(coin_matches_dex("io:NVDA", "io"));
        assert!(!coin_matches_dex("BTC", "io"));
        assert!(!coin_matches_dex("xyz:NVDA", "io"));
    }

    #[test]
    fn hl_ignores_io_updates_and_fills_and_entropy_ignores_main() {
        let (hl, _, hl_orders) = adapter();
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let entropy_orders = Arc::new(OrderStore::new());
        let entropy = Arc::new(HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("entropy", "acc-io".to_string(), EventBus::new(16), sync.live_map(), entropy_orders.clone(), sync.reconcile_state()),
            Some("io"),
            "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a".to_string(),
            None,
            sync,
        ));

        let mixed_updates = serde_json::json!([
            {
                "order": {"coin":"BTC","side":"B","limitPx":"90000.0","sz":"0.0","oid":2001,"timestamp":1795766763000i64,"origSz":"0.01","cloid":"0x1111","orderType":"Limit","tif":"Gtc"},
                "status": "filled",
                "statusTimestamp": 1795766764000i64
            },
            {
                "order": {"coin":"io:BTC","side":"B","limitPx":"90000.0","sz":"0.0","oid":2002,"timestamp":1795766763000i64,"origSz":"0.01","cloid":"0x2222","orderType":"Limit","tif":"Gtc"},
                "status": "filled",
                "statusTimestamp": 1795766764000i64
            }
        ]);
        let mixed_fills = serde_json::json!({
            "isSnapshot": true,
            "fills": [
                {"coin":"BTC","px":"90000.0","sz":"0.01","side":"B","time":1795766764000i64,"oid":2001,"fee":"0.01","tid":3001,"feeToken":"USDC"},
                {"coin":"io:BTC","px":"90000.0","sz":"0.01","side":"B","time":1795766764000i64,"oid":2002,"fee":"0.01","tid":3002,"feeToken":"USDC"}
            ]
        });

        hl.on_order_updates_frame(&mixed_updates);
        hl.on_user_fills_frame(&mixed_fills);
        entropy.on_order_updates_frame(&mixed_updates);
        entropy.on_user_fills_frame(&mixed_fills);

        // HL only kept main-dex "BTC" order and fill; ignored "io:BTC".
        assert!(hl_orders.get("0x1111").is_some());
        assert!(hl_orders.get("0x2222").is_none());
        assert_eq!(hl_orders.list_fills().len(), 1);
        assert_eq!(hl_orders.list_fills()[0].symbol, "BTC");

        // Entropy merges io + main order updates and fills (so main-dex fills
        // backfill VWAP and update positions on Entropy accounts too).
        assert!(entropy_orders.get("0x2222").is_some());
        assert!(entropy_orders.get("0x1111").is_some());
        let entropy_fills = entropy_orders.list_fills();
        assert_eq!(entropy_fills.len(), 2);
        assert!(entropy_fills.iter().any(|f| f.symbol == "io:BTC"));
        assert!(entropy_fills.iter().any(|f| f.symbol == "BTC"));
        // Verify VWAP backfill on the main-dex order in Entropy's OrderStore.
        assert_eq!(
            entropy_orders.get("0x1111").and_then(|o| o.average_fill_price),
            Some(90000.0)
        );
    }

    #[test]
    fn clearinghouse_frame_advances_reconcile_watermark() {
        let (a, _, _) = adapter();
        let before = Instant::now();
        let recv = before + Duration::from_millis(50);
        a.on_clearinghouse_frame(&main_clearinghouse_data(), recv);
        assert!(!a.reconcile.accept_snapshot("acc-1", before));
        assert!(a.reconcile.accept_snapshot("acc-1", recv + Duration::from_millis(1)));
    }

    #[test]
    fn note_ws_frame_degraded_recovery_preserves_fill_derived_positions() {
        let (a, live, _) = adapter();
        // `self.snapshot` is empty (stale), while `self.live` has a fill-derived position.
        seed_live(&live, vec![pos("BTC", "long", 0.25)]);
        {
            let mut map = live.write().unwrap();
            let entry = map.get_mut("acc-1").unwrap();
            entry.degraded = true;
            entry.source = "rest".to_string();
            entry.status = "degraded".to_string();
        }
        {
            let mut st = a.ws_state.lock().unwrap();
            st.on_connect(Instant::now());
            st.degraded = true;
        }

        a.note_ws_frame();

        let l = live_of(&live);
        assert!(!l.degraded);
        assert_eq!(l.source, "ws");
        assert_eq!(l.status, "connected");
        assert_eq!(l.positions.len(), 1);
        assert_eq!(l.positions[0].symbol, "BTC");
        assert!((l.positions[0].qty - 0.25).abs() < 1e-12);
    }

    #[test]
    fn shared_order_store_entropy_never_hijacks_hl_orders_or_duplicates_fills() {
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = Arc::new(OrderStore::new());
        let addr = "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a";
        let hl = Arc::new(HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-hl".to_string(), EventBus::new(16), live.clone(), orders.clone(), sync.reconcile_state()),
            None,
            addr.to_string(),
            None,
            sync.clone(),
        ));
        let entropy = Arc::new(HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("entropy", "acc-io".to_string(), EventBus::new(16), live.clone(), orders.clone(), sync.reconcile_state()),
            Some("io"),
            addr.to_string(),
            None,
            sync.clone(),
        ));
        hl.running.store(true, std::sync::atomic::Ordering::SeqCst);
        entropy
            .running
            .store(true, std::sync::atomic::Ordering::SeqCst);
        for (acc_id, ex_id) in [("acc-hl", "hyperliquid"), ("acc-io", "entropy")] {
            live.write().unwrap().insert(
                acc_id.to_string(),
                crate::core::types::AccountLive {
                    account_id: acc_id.to_string(),
                    adapter_id: ex_id.to_string(),
                    wallet_key: Some(addr.to_string()),
                    status: "connected".to_string(),
                    latency_ms: None,
                    equity_usd: 10000.0,
                    available_usd: Some(8000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".to_string(),
                    positions: vec![],
                    source: "ws".to_string(),
                    degraded: false,
                    error: None,
                    ts: now_ms(),
                },
            );
        }

        // Seed an existing Hyperliquid main-dex order in the shared OrderStore.
        orders.insert(OrderInfo {
            order_id: "2001".to_string(),
            client_order_id: "0xaaaa1111".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-hl".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Open,
            price: Some(90000.0),
            quantity: 0.05,
            filled_quantity: 0.0,
            remaining_quantity: 0.05,
            average_fill_price: None,
            error: None,
            trigger_px: None,
            tpsl: None,
            origin: "strategy:s1".to_string(),
            created_at: 1795766763000,
            updated_at: 1795766763000,
            reduce_only: false,
            is_position_tpsl: false,
        });

        // 1) Main-dex `openOrders` on Entropy must skip oid 2001 owned by `acc-hl`.
        let main_open_orders = serde_json::json!({
            "dex": "",
            "user": addr,
            "orders": [{
                "coin": "BTC",
                "side": "B",
                "limitPx": "90000.0",
                "sz": "0.05",
                "oid": 2001,
                "timestamp": 1795766763000i64,
                "origSz": "0.05",
                "cloid": "0xaaaa1111",
                "orderType": "Limit",
                "isTrigger": false,
                "reduceOnly": false
            }]
        });
        entropy.on_open_orders_frame(&main_open_orders);
        let hl_ord = orders.get("0xaaaa1111").expect("hl order retained");
        assert_eq!(hl_ord.account_id, "acc-hl");
        assert_eq!(hl_ord.exchange_id, "hyperliquid");
        assert_eq!(hl_ord.origin, "strategy:s1");
        assert_eq!(orders.list().len(), 1);

        // 2) Mixed `orderUpdates` on Entropy must NOT hijack `acc-hl`'s BTC order,
        //    while still applying Entropy's own `io:BTC` order.
        let mixed_updates = serde_json::json!([
            {
                "order": {"coin":"BTC","side":"B","limitPx":"90000.0","sz":"0.0","oid":2001,"timestamp":1795766763000i64,"origSz":"0.05","cloid":"0xaaaa1111","orderType":"Limit","tif":"Gtc"},
                "status": "filled",
                "statusTimestamp": 1795766764000i64
            },
            {
                "order": {"coin":"io:BTC","side":"B","limitPx":"90100.0","sz":"0.0","oid":2002,"timestamp":1795766763000i64,"origSz":"0.02","cloid":"0xbbbb2222","orderType":"Limit","tif":"Gtc"},
                "status": "filled",
                "statusTimestamp": 1795766764000i64
            }
        ]);
        entropy.on_order_updates_frame(&mixed_updates);
        let hl_ord = orders.get("0xaaaa1111").expect("hl order untouched");
        assert_eq!(hl_ord.account_id, "acc-hl");
        assert_eq!(hl_ord.exchange_id, "hyperliquid");
        assert_eq!(hl_ord.status, OrderStatus::Open);
        assert_eq!(hl_ord.origin, "strategy:s1");
        let io_ord = orders.get("0xbbbb2222").expect("entropy order recorded");
        assert_eq!(io_ord.account_id, "acc-io");
        assert_eq!(io_ord.exchange_id, "entropy");
        assert_eq!(io_ord.status, OrderStatus::Filled);

        // 3) Mixed live `userFills` on Entropy must update `acc-io`'s merged live
        //    positions for both BTC and io:BTC, while ONLY recording the `io:BTC` fill
        //    in `OrderStore` (zero duplicate `trade_fills` for `acc-hl`'s BTC order).
        let mixed_fills = serde_json::json!({
            "isSnapshot": false,
            "fills": [
                {"coin":"BTC","px":"90000.0","sz":"0.05","side":"B","time":1795766764000i64,"oid":2001,"fee":"0.05","tid":3001,"feeToken":"USDC"},
                {"coin":"io:BTC","px":"90100.0","sz":"0.02","side":"B","time":1795766764000i64,"oid":2002,"fee":"0.02","tid":3002,"feeToken":"USDC"}
            ]
        });
        entropy.on_user_fills_frame(&mixed_fills);
        {
            let map = live.read().unwrap();
            let io_live = map.get("acc-io").expect("acc-io live");
            let btc = io_live
                .positions
                .iter()
                .find(|p| p.symbol == "BTC")
                .expect("acc-io merged BTC position updated");
            assert!((btc.qty - 0.05).abs() < 1e-12);
            let io_btc = io_live
                .positions
                .iter()
                .find(|p| p.symbol == "io:BTC")
                .expect("acc-io io:BTC position updated");
            assert!((io_btc.qty - 0.02).abs() < 1e-12);
        }
        let fills_after_entropy = orders.list_fills();
        assert_eq!(fills_after_entropy.len(), 1);
        assert_eq!(fills_after_entropy[0].symbol, "io:BTC");
        assert_eq!(fills_after_entropy[0].account_id, "acc-io");
        assert_eq!(fills_after_entropy[0].trade_id, "3002");

        // 4) When Hyperliquid receives the same updates & fills, `acc-hl` records
        //    its BTC fill cleanly once with zero duplication.
        hl.on_order_updates_frame(&mixed_updates);
        hl.on_user_fills_frame(&mixed_fills);
        let hl_ord = orders.get("0xaaaa1111").expect("hl order filled");
        assert_eq!(hl_ord.account_id, "acc-hl");
        assert_eq!(hl_ord.exchange_id, "hyperliquid");
        assert_eq!(hl_ord.status, OrderStatus::Filled);
        assert_eq!(hl_ord.origin, "strategy:s1");
        let all_fills = orders.list_fills();
        assert_eq!(all_fills.len(), 2);
        assert_eq!(
            all_fills.iter().filter(|f| f.trade_id == "3001").count(),
            1
        );
        assert_eq!(
            all_fills
                .iter()
                .find(|f| f.trade_id == "3001")
                .map(|f| f.account_id.as_str()),
            Some("acc-hl")
        );
    }

    #[test]
    fn clearinghouse_frame_rejects_stale_snapshot_after_newer_fill_watermark() {
        let (a, live, _orders) = adapter();
        seed_live(&live, vec![pos("BTC", "long", 0.5)]);
        let fill_ts = Instant::now();
        let stale_recv = fill_ts - Duration::from_secs(2);
        a.reconcile.note_fill_at(&a.account_id, fill_ts);

        let stale_frame = serde_json::json!({
            "dex": "",
            "user": "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a",
            "clearinghouseState": {
                "marginSummary": {"accountValue": "10000.0", "totalMarginUsed": "1000.0"},
                "withdrawable": "9000.0",
                "assetPositions": [{
                    "position": {
                        "coin": "BTC",
                        "szi": "0.1",
                        "entryPx": "90000.0",
                        "positionValue": "9000.0",
                        "unrealizedPnl": "0.0"
                    }
                }]
            }
        });
        a.on_clearinghouse_frame(&stale_frame, stale_recv);

        let cur = live_of(&live);
        assert_eq!(cur.positions.len(), 1);
        assert!((cur.positions[0].qty - 0.5).abs() < 1e-12);
        assert!(a.ws_legs.lock().unwrap().main.is_none());
    }

    #[test]
    fn sibling_entropy_receiving_external_main_dex_before_hl_does_not_hijack_or_duplicate() {
        let addr = "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a";
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = Arc::new(OrderStore::new());
        let hl = Arc::new(HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-hl".to_string(), EventBus::new(16), live.clone(), orders.clone(), sync.reconcile_state()),
            None,
            addr.to_string(),
            None,
            sync.clone(),
        ));
        let entropy = Arc::new(HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("entropy", "acc-io".to_string(), EventBus::new(16), live.clone(), orders.clone(), sync.reconcile_state()),
            Some("io"),
            addr.to_string(),
            None,
            sync.clone(),
        ));
        hl.running.store(true, std::sync::atomic::Ordering::SeqCst);
        entropy
            .running
            .store(true, std::sync::atomic::Ordering::SeqCst);
        for (acc_id, ex_id) in [("acc-hl", "hyperliquid"), ("acc-io", "entropy")] {
            live.write().unwrap().insert(
                acc_id.to_string(),
                crate::core::types::AccountLive {
                    account_id: acc_id.to_string(),
                    adapter_id: ex_id.to_string(),
                    wallet_key: Some(addr.to_string()),
                    status: "connected".to_string(),
                    latency_ms: None,
                    equity_usd: 10000.0,
                    available_usd: Some(8000.0),
                    pnl_usd: Some(0.0),
                    currency: "USDC".to_string(),
                    positions: vec![],
                    source: "ws".to_string(),
                    degraded: false,
                    error: None,
                    ts: now_ms(),
                },
            );
        }
        assert!(entropy.has_sibling_main_hl_account());
        assert!(!hl.has_sibling_main_hl_account());

        // External main-dex openOrders, orderUpdates, and userFills arrive on Entropy FIRST
        // (order is NOT yet in OrderStore).
        let main_open = serde_json::json!({
            "dex": "",
            "user": addr,
            "orders": [{
                "coin": "ETH",
                "side": "B",
                "limitPx": "3000.0",
                "sz": "1.0",
                "oid": 5001,
                "timestamp": 1795766763000i64,
                "origSz": "1.0",
                "cloid": "0xext5001",
                "orderType": "Limit",
                "isTrigger": false,
                "reduceOnly": false
            }]
        });
        entropy.on_open_orders_frame(&main_open);
        assert!(orders.get("0xext5001").is_none());
        assert!(orders.list().is_empty());

        let main_update = serde_json::json!([{
            "order": {"coin":"ETH","side":"B","limitPx":"3000.0","sz":"0.0","oid":5001,"timestamp":1795766763000i64,"origSz":"1.0","cloid":"0xext5001","orderType":"Limit","tif":"Gtc"},
            "status": "filled",
            "statusTimestamp": 1795766764000i64
        }]);
        entropy.on_order_updates_frame(&main_update);
        assert!(orders.get("0xext5001").is_none());
        assert!(orders.list().is_empty());

        let main_fill = serde_json::json!({
            "isSnapshot": false,
            "fills": [
                {"coin":"ETH","px":"3000.0","sz":"1.0","side":"B","time":1795766764000i64,"oid":5001,"fee":"0.1","tid":6001,"feeToken":"USDC"}
            ]
        });
        entropy.on_user_fills_frame(&main_fill);
        // Merged live positions on Entropy still updated, while OrderStore fills stay empty.
        {
            let map = live.read().unwrap();
            let io_live = map.get("acc-io").expect("acc-io live");
            let eth = io_live
                .positions
                .iter()
                .find(|p| p.symbol == "ETH")
                .expect("acc-io merged ETH position updated");
            assert!((eth.qty - 1.0).abs() < 1e-12);
        }
        assert!(orders.list_fills().is_empty());

        // When Hyperliquid receives the same external order & fill afterwards,
        // `acc-hl` owns the order and records the fill exactly once.
        hl.on_order_updates_frame(&main_update);
        hl.on_user_fills_frame(&main_fill);
        let hl_ord = orders.get("0xext5001").expect("hl owns external order");
        assert_eq!(hl_ord.account_id, "acc-hl");
        assert_eq!(hl_ord.exchange_id, "hyperliquid");
        assert_eq!(hl_ord.status, OrderStatus::Filled);
        let all_fills = orders.list_fills();
        assert_eq!(all_fills.len(), 1);
        assert_eq!(all_fills[0].trade_id, "6001");
        assert_eq!(all_fills[0].account_id, "acc-hl");
    }

    #[test]
    fn main_dex_ws_frame_preserves_fill_updated_io_position() {
        let addr = "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a";
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = Arc::new(OrderStore::new());
        let entropy = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("entropy", "acc-io-crossdex".to_string(), EventBus::new(16), live.clone(), orders.clone(), sync.reconcile_state()),
            Some("io"),
            addr.to_string(),
            None,
            sync.clone(),
        );
        entropy
            .running
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let t0 = Instant::now() - Duration::from_millis(50);
        // Seed initial main + io snapshots (io:NVDA long 1.0).
        let main_t0 = serde_json::json!({
            "dex": "",
            "user": addr,
            "clearinghouseState": {
                "marginSummary": {"accountValue": "1000.0", "totalMarginUsed": "100.0"},
                "withdrawable": "900.0",
                "assetPositions": [{
                    "position": {
                        "coin": "BTC",
                        "szi": "0.1",
                        "entryPx": "90000.0",
                        "positionValue": "9000.0",
                        "unrealizedPnl": "0.0"
                    }
                }]
            }
        });
        let io_t0 = serde_json::json!({
            "dex": "io",
            "user": addr,
            "clearinghouseState": {
                "marginSummary": {"accountValue": "500.0", "totalMarginUsed": "140.0"},
                "withdrawable": "360.0",
                "assetPositions": [{
                    "position": {
                        "coin": "io:NVDA",
                        "szi": "1.0",
                        "entryPx": "140.0",
                        "positionValue": "140.0",
                        "unrealizedPnl": "0.0"
                    }
                }]
            }
        });
        entropy.on_clearinghouse_frame(&main_t0, t0);
        entropy.on_clearinghouse_frame(&io_t0, t0 + Duration::from_millis(10));

        // Now an io:NVDA fill increases position from 1.0 to 3.0.
        let io_fill = serde_json::json!({
            "isSnapshot": false,
            "fills": [
                {"coin":"io:NVDA","px":"142.0","sz":"2.0","side":"B","time":1795766764000i64,"oid":9001,"fee":"0.05","tid":9901,"feeToken":"USDC"}
            ]
        });
        entropy.on_user_fills_frame(&io_fill);
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-io-crossdex").expect("live entry");
            let nvda = entry
                .positions
                .iter()
                .find(|p| p.symbol == "io:NVDA")
                .expect("io:NVDA after fill");
            assert!((nvda.qty - 3.0).abs() < 1e-12);
        }

        // Subsequent main-dex WS frame arrives AFTER the fill, while cached `legs.io`
        // is still from pre-fill `t0 + 10ms`.
        let later = Instant::now() + Duration::from_millis(50);
        entropy.on_clearinghouse_frame(&main_t0, later);

        let map = live.read().unwrap();
        let entry = map.get("acc-io-crossdex").expect("live entry after main frame");
        let nvda = entry
            .positions
            .iter()
            .find(|p| p.symbol == "io:NVDA")
            .expect("io:NVDA preserved");
        assert!(
            (nvda.qty - 3.0).abs() < 1e-12,
            "main-dex frame must not revert fill-updated io:NVDA from 3.0 to 1.0, got {}",
            nvda.qty
        );
    }

    #[test]
    fn ws_perp_margin_drop_with_stale_spot_hold_does_not_spike_unified_equity() {
        let addr = "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2b";
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let a = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-hl-spot-spike".to_string(), EventBus::new(16), live.clone(), Arc::new(OrderStore::new()), sync.reconcile_state()),
            None,
            addr.to_string(),
            None,
            sync,
        );
        a.running.store(true, std::sync::atomic::Ordering::SeqCst);

        let t0 = Instant::now();
        // Seed REST-refreshed unified state: perp margin=500, equity=500; spot total=1000, hold=500.
        {
            let mut legs = a.ws_legs.lock().unwrap();
            legs.spot = Some(vec![SpotBalance {
                coin: "USDC".to_string(),
                total: 1000.0,
                hold: 500.0,
                entry_ntl: 0.0,
            }]);
            legs.spot_perp_margin_at_fetch = Some(500.0);
        }

        // Baseline WS frame with margin_used=500, accountValue=500 -> equity = 500 + (1000 - 500) = 1000.
        let frame_open = serde_json::json!({
            "dex": "",
            "user": addr,
            "clearinghouseState": {
                "marginSummary": {"accountValue": "500.0", "totalMarginUsed": "500.0"},
                "withdrawable": "0.0",
                "assetPositions": []
            }
        });
        a.on_clearinghouse_frame(&frame_open, t0);
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-hl-spot-spike").expect("open entry");
            assert!((entry.equity_usd - 1000.0).abs() < 1e-6);
        }

        // Perp margin drops from 500 -> 0 on WS while `legs.spot` still carries stale hold=500.
        // Without capping overlap by `spot_perp_margin_at_fetch`, equity would spike to 1500.
        let frame_closed = serde_json::json!({
            "dex": "",
            "user": addr,
            "clearinghouseState": {
                "marginSummary": {"accountValue": "500.0", "totalMarginUsed": "0.0"},
                "withdrawable": "500.0",
                "assetPositions": []
            }
        });
        a.on_clearinghouse_frame(&frame_closed, t0 + Duration::from_millis(20));

        let map = live.read().unwrap();
        let entry = map.get("acc-hl-spot-spike").expect("closed entry");
        assert!(
            (entry.equity_usd - 1000.0).abs() < 1e-6,
            "unified equity must not spike when perp margin drops before spot refresh, got {}",
            entry.equity_usd
        );
    }

    #[test]
    fn corrupt_clearinghouse_frame_is_dropped_without_wiping_live_positions() {
        let (a, live, _) = adapter();
        seed_live(&live, vec![pos("BTC", "long", 0.5)]);
        let corrupt = serde_json::json!({
            "dex": "",
            "user": "0x19e7e376e7c213b7e7e7e46cc70a5dd086daff2a",
            "clearinghouseState": {
                "marginSummary": {"accountValue": "1000.0", "totalMarginUsed": "0.0"},
                "withdrawable": "1000.0",
                "assetPositions": [{
                    "position": {
                        "coin": "BTC",
                        "szi": "NaN",
                        "entryPx": "90000.0",
                        "positionValue": "9000.0",
                        "unrealizedPnl": "0.0"
                    }
                }]
            }
        });
        assert!(parse_clearinghouse_frame(&corrupt).is_none());
        a.on_clearinghouse_frame(&corrupt, Instant::now());
        let l = live_of(&live);
        assert_eq!(l.positions.len(), 1);
        assert_eq!(l.positions[0].symbol, "BTC");
        assert!((l.positions[0].qty - 0.5).abs() < 1e-12);
    }

    #[test]
    fn pong_frame_refreshes_last_frame_without_clearing_degraded_or_last_error() {
        let (a, live, _) = adapter();
        seed_live(&live, vec![pos("BTC", "long", 0.25)]);
        {
            let mut map = live.write().unwrap();
            let entry = map.get_mut("acc-1").unwrap();
            entry.degraded = true;
            entry.source = "rest".to_string();
            entry.status = "degraded".to_string();
            entry.error = Some("rest timeout".to_string());
        }
        *a.last_error.lock().unwrap() = Some("rest timeout".to_string());
        {
            let mut st = a.ws_state.lock().unwrap();
            st.on_connect(Instant::now());
            st.degraded = true;
        }

        a.on_ws_text(r#"{"channel":"pong"}"#);

        {
            let st = a.ws_state.lock().unwrap();
            assert!(st.degraded, "pong must not clear degraded flag");
            assert!(st.session.as_ref().unwrap().last_frame.is_some());
        }
        assert_eq!(
            a.last_error.lock().unwrap().as_deref(),
            Some("rest timeout")
        );
        let l = live_of(&live);
        assert!(l.degraded);
        assert_eq!(l.source, "rest");
        assert_eq!(l.error.as_deref(), Some("rest timeout"));
    }
}


#[cfg(test)]
mod prop_tests {
    use std::time::{Duration, Instant};

    use proptest::prelude::*;

    proptest! {
        #[test]
        fn p_n1_hl_ws_session_state_machine(
            old_silence_s in 50u64..600,
            new_age_s in 0u64..49,
        ) {
            let mut st = crate::venues::common::AccountWsState::default();
            let t0 = Instant::now();
            st.on_connect(t0);
            st.on_frame(t0);
            let t_zombie = t0 + Duration::from_secs(old_silence_s);
            prop_assert!(st.is_zombie_at(t_zombie));
            st.on_disconnect();
            prop_assert!(!st.is_zombie_at(t_zombie));
            st.on_connect(t_zombie);
            prop_assert!(!st.is_zombie_at(t_zombie + Duration::from_secs(new_age_s)));
            prop_assert!(st.is_zombie_at(t_zombie + Duration::from_secs(50)));
        }
    }
}
