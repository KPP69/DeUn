//! Lighter & RH Lighter private account WebSocket
//! (`wss://mainnet.zklighter.elliot.ai/stream` & `wss://api.rh.lighter.xyz/stream`):
//! - Subscribes to `user_stats/{account_index}`, `account_all_positions/{account_index}`,
//!   plus authenticated `account_all_orders/{account_index}` and `account_all_trades/{account_index}`
//!   using a pure-Rust signed auth token.
//! - Also multiplexes outbound `jsonapi/sendtx` RPC frames over the same socket
//!   via `WsRpcHub`.
//! - Keepalive: responds to `{"type":"ping"}` with `{"type":"pong"}`, sends WS
//!   protocol `Message::Ping` every 20s (does NOT count against Lighter's rate
//!   limit), rotates proactively every 6h to renew the 7h auth token, and
//!   reconnects immediately on `{"type":"shutdown"}`.
//! - Unified REST reconciliation runs every 20s while healthy and switches to
//!   1.05s takeover when degraded/disconnected (30s degraded / 50s disconnect).

use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::rest::u64_from;
use super::LighterAdapter;
use crate::core::types::{LivePosition, Order, TradeInfo};
use crate::core::util::{f64_from, now_ms, parse_finite_f64};
use crate::venues::common::{
    id_str, run_private_ws_loop, to_ms, AccountWsLifecycle, PrivateWsHandler, WsRpcHub,
};

const HEALTH_TICK: Duration = Duration::from_secs(1);
/// WS protocol Ping every 20s (does not consume Lighter app rate limit).
const PING_INTERVAL: Duration = Duration::from_secs(20);
/// Proactively reconnect every 6h to renew the 7h auth token seamlessly.
const AUTH_REFRESH_LIFETIME: Duration = Duration::from_secs(6 * 3600);
pub(crate) const LIGHTER_DEGRADED_AFTER: Duration = Duration::from_secs(30);
pub(crate) const LIGHTER_SILENCE_DISCONNECT: Duration = Duration::from_secs(50);

/// Per-account set of symbols whose latest WS `unrealized_pnl` was missing or
/// non-finite. Cleared on full snapshot replacement (or when a prior snapshot
/// verified `snap.pnl.is_some()`). Leaf lock — never acquire another lock while held.
static UNKNOWN_UPNL_BY_ACCOUNT: OnceLock<Mutex<HashMap<String, HashSet<String>>>> =
    OnceLock::new();

/// Per-account subscriptions built in `on_ws_connected` (where auth errors can
/// fail the connect attempt and trigger backoff) and consumed by
/// `build_subscriptions`. Leaf lock.
static PENDING_WS_SUBS: OnceLock<Mutex<HashMap<String, Vec<String>>>> = OnceLock::new();

pub(super) fn clear_ws_account_state(account_id: &str) {
    if let Some(m) = UNKNOWN_UPNL_BY_ACCOUNT.get() {
        m.lock().unwrap_or_else(|e| e.into_inner()).remove(account_id);
    }
    if let Some(m) = PENDING_WS_SUBS.get() {
        m.lock().unwrap_or_else(|e| e.into_inner()).remove(account_id);
    }
}

/// Replace the per-account set of symbols with missing or non-finite
/// `unrealized_pnl` (removing the key when empty). Leaf lock — never
/// acquire another lock while held.
pub(super) fn set_ws_unknown_upnl_symbols(account_id: &str, symbols: HashSet<String>) {
    let mut map = UNKNOWN_UPNL_BY_ACCOUNT
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if symbols.is_empty() {
        map.remove(account_id);
    } else {
        map.insert(account_id.to_string(), symbols);
    }
}

fn extract_ws_position_symbol(
    key_opt: Option<&str>,
    p: &Value,
    symbol_for: &dyn Fn(u64) -> String,
) -> String {
    p["symbol"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or_else(|| {
            p.get("market_id")
                .and_then(super::rest::u64_from)
                .or_else(|| p.get("market_index").and_then(super::rest::u64_from))
                .or_else(|| key_opt.and_then(|k| k.parse::<u64>().ok()))
                .map(symbol_for)
        })
        .unwrap_or_default()
}

/// Merge a Lighter `account_all_positions` `positions` map/array into
/// `existing`. Full `subscribed/` frames replace `existing`; incremental
/// `update/` frames only upsert/remove the symbols explicitly carried in the
/// frame (never wiping untouched positions on empty `{}` or other-market
/// updates).
///
/// Tracks symbols with missing/non-finite `unrealized_pnl` in
/// `unknown_upnl_symbols` and returns `Some(None)` whenever any surviving
/// position lacks a verified finite `unrealized_pnl`.
pub(crate) fn merge_ws_positions(
    existing: &mut Vec<LivePosition>,
    unknown_upnl_symbols: &mut HashSet<String>,
    positions_val: &Value,
    symbol_for: &dyn Fn(u64) -> String,
    is_snapshot: bool,
) -> Option<Option<f64>> {
    if is_snapshot {
        let (positions, pnl) = parse_ws_positions(positions_val, symbol_for)?;
        unknown_upnl_symbols.clear();
        if pnl.is_none() {
            let entries: Vec<(Option<&str>, &Value)> = if let Some(map) = positions_val.as_object()
            {
                map.iter().map(|(k, v)| (Some(k.as_str()), v)).collect()
            } else if let Some(arr) = positions_val.as_array() {
                arr.iter().map(|v| (None, v)).collect()
            } else {
                Vec::new()
            };
            for (key_opt, p) in entries {
                if parse_finite_f64(&p["unrealized_pnl"]).is_none() {
                    let sym = extract_ws_position_symbol(key_opt, p, symbol_for);
                    if positions.iter().any(|pos| pos.symbol == sym) {
                        unknown_upnl_symbols.insert(sym);
                    }
                }
            }
        }
        *existing = positions;
        return Some(pnl);
    }
    let entries: Vec<(Option<&str>, &Value)> = if let Some(map) = positions_val.as_object() {
        map.iter().map(|(k, v)| (Some(k.as_str()), v)).collect()
    } else if let Some(arr) = positions_val.as_array() {
        arr.iter().map(|v| (None, v)).collect()
    } else {
        return Some(if unknown_upnl_symbols.is_empty() {
            Some(existing.iter().map(|p| p.unrealized_pnl).sum())
        } else {
            None
        });
    };
    if entries.is_empty() {
        return Some(if unknown_upnl_symbols.is_empty() {
            Some(existing.iter().map(|p| p.unrealized_pnl).sum())
        } else {
            None
        });
    }
    let mut all_upnl_valid = true;
    for (key_opt, p) in entries {
        let symbol = extract_ws_position_symbol(key_opt, p, symbol_for);
        if symbol.is_empty() {
            continue;
        }
        let parsed = match super::rest::parse_lighter_position(p, symbol.clone()) {
            Ok(opt) => opt,
            Err(_) => continue,
        };
        let Some((next, opt_upnl)) = parsed else {
            existing.retain(|pos| pos.symbol != symbol);
            unknown_upnl_symbols.remove(&symbol);
            continue;
        };
        match opt_upnl {
            Some(_) => {
                unknown_upnl_symbols.remove(&symbol);
            }
            None => {
                unknown_upnl_symbols.insert(symbol.clone());
                all_upnl_valid = false;
            }
        }
        if let Some(slot) = existing.iter_mut().find(|pos| pos.symbol == symbol) {
            *slot = next;
        } else {
            existing.push(next);
        }
    }
    unknown_upnl_symbols.retain(|sym| existing.iter().any(|p| &p.symbol == sym));
    if all_upnl_valid && unknown_upnl_symbols.is_empty() {
        Some(Some(existing.iter().map(|p| p.unrealized_pnl).sum()))
    } else {
        Some(None)
    }
}

/// Parse a `user_stats` frame (`subscribed/user_stats` or `update/user_stats`)
/// into `(equity, available)`.
pub(crate) fn parse_user_stats(v: &Value) -> Option<(f64, f64)> {
    let stats = v.get("stats")?;
    if stats.is_null() {
        return None;
    }
    let total = stats
        .get("total_stats")
        .filter(|t| t.is_object())
        .unwrap_or(stats);
    let equity = parse_finite_f64(&total["portfolio_value"])?;
    let available = parse_finite_f64(&total["available_balance"])?;
    Some((equity, available))
}

/// Parse a Lighter `account_all_positions` `positions` map (`{market_id: Position}`)
/// into `Some((positions, Option<pnl_sum>))`, or `None` if any position entry
/// has a missing or non-finite `position` field.
pub(crate) fn parse_ws_positions(
    positions_val: &Value,
    symbol_for: &dyn Fn(u64) -> String,
) -> Option<(Vec<LivePosition>, Option<f64>)> {
    let mut out = Vec::new();
    let mut pnl_sum = 0.0;
    let mut pnl_known = true;
    let items: Vec<(Option<&str>, &Value)> = if let Some(map) = positions_val.as_object() {
        map.iter().map(|(k, v)| (Some(k.as_str()), v)).collect()
    } else {
        // Non-object / non-array `positions` (e.g. `null`) is malformed — fail closed.
        let arr = positions_val.as_array()?;
        arr.iter().map(|v| (None, v)).collect()
    };
    for (key_opt, p) in items {
        let symbol = extract_ws_position_symbol(key_opt, p, symbol_for);
        let Some((pos, opt_upnl)) = super::rest::parse_lighter_position(p, symbol).ok()? else {
            continue;
        };
        match opt_upnl {
            Some(v) => pnl_sum += v,
            None => pnl_known = false,
        }
        out.push(pos);
    }
    Some((out, pnl_known.then_some(pnl_sum)))
}

/// Build Lighter private WS subscription frames. Returns `Err` when the auth
/// token cannot be obtained so the connect loop degrades and retries with
/// backoff instead of running silently without `account_all_orders` and
/// `account_all_trades`.
fn build_ws_subscriptions(
    account_index: u64,
    auth_token: Result<String, String>,
) -> Result<Vec<String>, String> {
    let token = auth_token.map_err(|e| format!("auth_token 获取失败：{e}"))?;
    Ok(vec![
        serde_json::json!({
            "type": "subscribe",
            "channel": format!("user_stats/{account_index}"),
        })
        .to_string(),
        serde_json::json!({
            "type": "subscribe",
            "channel": format!("account_all_positions/{account_index}"),
        })
        .to_string(),
        serde_json::json!({
            "type": "subscribe",
            "channel": format!("account_all_orders/{account_index}"),
            "auth": token,
        })
        .to_string(),
        serde_json::json!({
            "type": "subscribe",
            "channel": format!("account_all_trades/{account_index}"),
            "auth": token,
        })
        .to_string(),
    ])
}

impl LighterAdapter {
    async fn ws_subscriptions(&self) -> Result<Vec<String>, String> {
        let auth_res = self.signer.auth_token_async().await;
        build_ws_subscriptions(self.account_index, auth_res).map_err(|e| {
            let msg = format!(
                "[私有 WS] {} {e}，拒绝无订单/成交通道建连",
                self.account_tag()
            );
            tracing::warn!("{msg}");
            self.log("warn", msg);
            e
        })
    }

    pub(crate) async fn ws_loop(&self) {
        run_private_ws_loop(self).await;
    }

    /// Returns `Ok(Some(reply_json))` when an app-level `{"type":"pong"}` is needed,
    /// or `Err((reason, fast_reconnect))` on `shutdown`.
    fn on_ws_text(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        let Ok(v) = serde_json::from_str::<Value>(text) else {
            return Ok(None);
        };
        let recv = Instant::now();
        // Correlate `jsonapi/sendtx` responses by `id`.
        if let Some(id_val) = v.get("id") {
            let rid = id_str(id_val);
            if !rid.is_empty() && self.ws_rpc.resolve(&rid, v.clone()) {
                self.note_ws_heartbeat();
                return Ok(None);
            }
        }
        let msg_type = v["type"].as_str().unwrap_or("");
        match msg_type {
            "ping" => {
                self.note_ws_heartbeat();
                return Ok(Some(r#"{"type":"pong"}"#.to_string()));
            }
            "pong" | "connected" => {
                self.note_ws_heartbeat();
                return Ok(None);
            }
            "shutdown" => {
                return Err(("服务端通知 shutdown，立即重连".to_string(), true));
            }
            "subscribed/user_stats" | "update/user_stats" => {
                self.on_user_stats_frame(&v);
            }
            "subscribed/account_all_positions" | "update/account_all_positions" => {
                let is_snap = msg_type.starts_with("subscribed/");
                self.on_positions_frame(&v, recv, is_snap);
            }
            "subscribed/account_all_orders" | "update/account_all_orders" => {
                let is_snap = msg_type.starts_with("subscribed/");
                self.on_orders_frame(&v, is_snap);
            }
            "subscribed/account_all_trades" | "update/account_all_trades" => {
                let is_snap = msg_type.starts_with("subscribed/");
                self.on_trades_frame_at(&v, recv, is_snap);
            }
            _ => {
                if v.get("error").is_some() {
                    self.log(
                        "error",
                        format!("[私有 WS] {} 报错：{}", self.account_tag(), v["error"]),
                    );
                }
            }
        }
        Ok(None)
    }

    fn on_user_stats_frame(&self, v: &Value) {
        let Some((equity, available)) = parse_user_stats(v) else {
            return;
        };
        let rest_ok = self.rest_ok.load(std::sync::atomic::Ordering::SeqCst);
        let latency_ms = crate::venues::common::latency_ms_from(&self.last_rest_rtt);
        self.patch_ws_balance_live(rest_ok, |map, meta| {
            {
                let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                snap.equity = equity;
                snap.available = available;
            }
            if let Some(entry) = map.get_mut(&self.account_id) {
                entry.equity_usd = equity;
                entry.available_usd = Some(available);
                meta.apply_to(entry, latency_ms);
                Some(entry.clone())
            } else {
                None
            }
        });
    }

    pub(super) fn on_positions_frame(&self, v: &Value, recv: Instant, is_snapshot: bool) {
        let Some(pos_val) = v.get("positions") else {
            return;
        };
        let pre_parsed_snapshot = if is_snapshot {
            match parse_ws_positions(pos_val, &|id| self.symbol_for(id)) {
                Some(parsed) => Some(parsed),
                None => return,
            }
        } else {
            None
        };
        let status = crate::core::util::live_status(true, false).to_string();
        let latency_ms = crate::venues::common::latency_ms_from(&self.last_rest_rtt);
        let published = {
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(std::sync::atomic::Ordering::Acquire) {
                return;
            }
            if !self.reconcile.accept_snapshot(&self.account_id, recv) {
                return;
            }
            let (equity, available, pnl, positions) = {
                let mut snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                let mut unknown_map = UNKNOWN_UPNL_BY_ACCOUNT
                    .get_or_init(|| Mutex::new(HashMap::new()))
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let unknown_upnl = unknown_map.entry(self.account_id.clone()).or_default();
                if snap.pnl.is_some() {
                    unknown_upnl.clear();
                }
                let (pnl, live_positions) = if let Some((parsed_positions, parsed_pnl)) = pre_parsed_snapshot {
                    unknown_upnl.clear();
                    if parsed_pnl.is_none() {
                        let entries: Vec<(Option<&str>, &Value)> =
                            if let Some(m) = pos_val.as_object() {
                                m.iter().map(|(k, val)| (Some(k.as_str()), val)).collect()
                            } else if let Some(arr) = pos_val.as_array() {
                                arr.iter().map(|val| (None, val)).collect()
                            } else {
                                Vec::new()
                            };
                        for (key_opt, p) in entries {
                            if parse_finite_f64(&p["unrealized_pnl"]).is_none() {
                                let sym = extract_ws_position_symbol(
                                    key_opt,
                                    p,
                                    &|id| self.symbol_for(id),
                                );
                                if parsed_positions.iter().any(|pos| pos.symbol == sym) {
                                    unknown_upnl.insert(sym);
                                }
                            }
                        }
                    }
                    snap.positions = parsed_positions.clone();
                    snap.pnl = parsed_pnl;
                    (parsed_pnl, parsed_positions)
                } else {
                    let Some(confirmed_pnl) = merge_ws_positions(
                        &mut snap.positions,
                        unknown_upnl,
                        pos_val,
                        &|id| self.symbol_for(id),
                        false,
                    ) else {
                        return;
                    };
                    snap.pnl = confirmed_pnl;
                    (confirmed_pnl, snap.positions.clone())
                };
                (snap.equity, snap.available, pnl, live_positions)
            };
            self.reconcile.note_ws_position_snapshot(&self.account_id, recv);
            if is_snapshot || !positions.is_empty() {
                *self.empty_pos_streak.lock().unwrap_or_else(|e| e.into_inner()) = 0;
            }
            let live = crate::core::types::AccountLive {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                wallet_key: None,
                status,
                latency_ms,
                equity_usd: equity,
                available_usd: Some(available),
                pnl_usd: pnl,
                currency: self.network.currency().to_string(),
                positions,
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: now_ms(),
            };
            map.insert(self.account_id.clone(), live.clone());
            // Acyclic lock order: `SyncManager.live -> ReconcileState -> OrderStore (ephemeral leaf)`
            // and `live -> last_error`.
            self.orders.note_snapshot(&self.account_id, recv);
            *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            live
        };
        // Mark the socket alive and publish once only after `accept_snapshot` and merge.
        self.publish_ws_recovered_live(published);
        self.maybe_log_first_frame(recv);
    }

    fn on_orders_frame(&self, v: &Value, is_snapshot: bool) {
        if !self.running.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let Some(orders_map) = v["orders"].as_object() else {
            return;
        };
        self.note_ws_heartbeat();
        let mut open_orders: Vec<Order> = Vec::new();
        for (mkt_key, list) in orders_map {
            let map_mkt_id = mkt_key.parse::<u64>().ok();
            if let Some(arr) = list.as_array() {
                for item in arr {
                    let mut info = self.parse_order_object(item, "");
                    if info.symbol.is_empty() {
                        if let Some(id) = map_mkt_id {
                            info.symbol = self.symbol_for(id);
                        }
                    }
                    // Lighter WS carries its 48-bit decimal `client_order_index`, not
                    // DeUn's 128-bit `0x...` `client_order_id`. Correlate via
                    // `client_index_to_cloid` first (works even before `order_id` is
                    // known, waking `notifier_for(&cloid)` in 0ms), then fall back to
                    // `order_id` lookup.
                    let cidx = item.get("client_order_index").and_then(|v| {
                        v.as_i64()
                            .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
                    });
                    if let Some(cloid) = cidx.and_then(|idx| self.cloid_for_client_index(idx)) {
                        info.client_order_id = cloid.clone();
                        if let Some(tracked) = self.orders.get(&cloid) {
                            info.origin = tracked.origin;
                        }
                    } else if let Some(tracked) = (!info.order_id.is_empty())
                        .then(|| self.orders.get_by_account_oid(&self.account_id, &info.order_id))
                        .flatten()
                    {
                        info.client_order_id = tracked.client_order_id;
                        info.origin = tracked.origin;
                    } else if !info.order_id.is_empty() {
                        info.client_order_id = format!("{}:oid:{}", self.account_id, info.order_id);
                    }
                    if info.origin.is_empty() {
                        info.origin = "external".to_string();
                    }
                    if !info.status.is_terminal() {
                        open_orders.push(Order::from(&info));
                    }
                    if !info.client_order_id.is_empty() {
                        self.orders.apply_query(&info);
                    }
                }
            }
        }
        if is_snapshot {
            let _ = self.orders.merge_open_orders(&self.account_id, &open_orders);
        }
    }

    #[cfg(test)]
    fn on_trades_frame(&self, v: &Value) {
        self.on_trades_frame_at(v, Instant::now(), false);
    }

    fn on_trades_frame_at(&self, v: &Value, recv: Instant, is_snapshot: bool) {
        if !self.running.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let Some(trades_map) = v["trades"].as_object() else {
            return;
        };
        self.note_ws_heartbeat();
        let mut fills: Vec<TradeInfo> = Vec::new();
        for (mid_str, list) in trades_map {
            let sym_fallback = mid_str
                .parse::<u64>()
                .map(|id| self.symbol_for(id))
                .unwrap_or_default();
            if let Some(arr) = list.as_array() {
                for t in arr {
                    let qty = f64_from(&t["size"]);
                    if qty <= 0.0 {
                        continue;
                    }
                    let ask_acc = u64_from(&t["ask_account_id"]);
                    let bid_acc = u64_from(&t["bid_account_id"]);
                    let mut legs: Vec<(&str, String, Option<&Value>)> = Vec::with_capacity(2);
                    if ask_acc == Some(self.account_index) {
                        legs.push(("sell", id_str(&t["ask_id"]), t.get("ask_client_id")));
                    }
                    if bid_acc == Some(self.account_index) {
                        legs.push(("buy", id_str(&t["bid_id"]), t.get("bid_client_id")));
                    }
                    if legs.is_empty() {
                        continue;
                    }
                    let symbol = t["symbol"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| sym_fallback.clone());
                    let price = f64_from(&t["price"]);
                    let ts = t["timestamp"].as_i64().map(to_ms).unwrap_or_else(now_ms);
                    let trade_id = id_str(&t["trade_id"]);
                    for (side, order_id, client_id_val) in legs {
                        let cloid = client_id_val
                            .and_then(|v| {
                                v.as_i64()
                                    .or_else(|| v.as_str().and_then(|s| s.parse::<i64>().ok()))
                            })
                            .and_then(|idx| self.cloid_for_client_index(idx))
                            .or_else(|| {
                                self.orders
                                    .get_by_account_oid(&self.account_id, &order_id)
                                    .map(|o| o.client_order_id)
                            })
                            .unwrap_or_else(|| {
                                if order_id.is_empty() {
                                    String::new()
                                } else {
                                    format!("{}:oid:{}", self.account_id, order_id)
                                }
                            });
                        fills.push(TradeInfo {
                            trade_id: trade_id.clone(),
                            exchange_id: self.id.clone(),
                            order_id,
                            client_order_id: cloid,
                            account_id: self.account_id.clone(),
                            symbol: symbol.clone(),
                            side: side.to_string(),
                            price,
                            quantity: qty,
                            fee: None,
                            fee_currency: Some(self.network.currency().to_string()),
                            timestamp: ts,
                        });
                    }
                }
            }
        }
        let mut any_new_fill = false;
        let latest_live = self.base.apply_ws_trade_fills(
            &fills,
            None,
            is_snapshot,
            false,
            recv,
            |_, _| {
                any_new_fill = true;
            },
        );
        self.base.group_and_append_fills(fills);
        if any_new_fill {
            crate::venues::ExchangeAdapter::wake_sync(self);
        }
        if let Some(live) = latest_live {
            self.publish_ws_recovered_live(live);
        }
    }

}


crate::venues::common::impl_account_ws_lifecycle!(LighterAdapter);

#[async_trait::async_trait]
impl PrivateWsHandler for LighterAdapter {
    fn ws_url(&self) -> &str {
        self.network.ws_url()
    }
    fn ws_venue_label(&self) -> &'static str {
        "Lighter"
    }
    fn ws_rpc_hub(&self) -> Option<&WsRpcHub> {
        Some(&self.ws_rpc)
    }
    fn rest_takeover_label(&self) -> &'static str {
        "1.05s"
    }
    fn ping_interval(&self) -> Duration {
        PING_INTERVAL
    }
    fn health_tick_interval(&self) -> Duration {
        HEALTH_TICK
    }
    fn auth_refresh_interval(&self) -> Option<Duration> {
        Some(AUTH_REFRESH_LIFETIME)
    }
    fn ws_sync_manager(&self) -> Option<&crate::market::sync::SyncManager> {
        self.sync.as_deref()
    }
    fn ws_can_sync_orders(&self) -> bool {
        self.check_cool().is_ok()
    }
    async fn ws_poll_account_force(&self) {
        self.poll_account_force().await;
    }
    async fn on_ws_connected(
        &self,
        _ws: &mut crate::net::ws::WsStream,
    ) -> Result<bool, (String, bool)> {
        let subs = self.ws_subscriptions().await.map_err(|e| (e, false))?;
        let mut pending = PENDING_WS_SUBS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !self.running.load(std::sync::atomic::Ordering::Acquire) {
            return Ok(false);
        }
        pending.insert(self.account_id.clone(), subs);
        Ok(true)
    }
    async fn build_subscriptions(&self) -> Vec<String> {
        PENDING_WS_SUBS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.account_id)
            .unwrap_or_default()
    }
    fn on_ws_text_frame(&self, text: &str) -> Result<Option<String>, (String, bool)> {
        self.on_ws_text(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EventBus;
    use crate::reconcile::ReconcileState;
    use crate::store::orders::OrderStore;
    use crate::venues::lighter::{LighterNetwork, LighterSigner};
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    #[test]
    fn parse_user_stats_extracts_total_stats_equity_and_available() {
        let frame = serde_json::json!({
            "type": "update/user_stats",
            "stats": {
                "portfolio_value": "100.0",
                "available_balance": "80.0",
                "total_stats": {
                    "portfolio_value": "2500.5",
                    "available_balance": "1900.25"
                }
            }
        });
        let (eq, avail) = parse_user_stats(&frame).expect("stats");
        assert!((eq - 2500.5).abs() < 1e-6);
        assert!((avail - 1900.25).abs() < 1e-6);
    }

    #[test]
    fn parse_ws_positions_maps_market_index_and_sums_pnl() {
        let pos_map = serde_json::json!({
            "0": {
                "market_id": 0,
                "position": "0.25",
                "sign": 1,
                "avg_entry_price": "60000",
                "position_value": "15250",
                "unrealized_pnl": "250"
            },
            "1": {
                "market_id": 1,
                "position": "0",
                "sign": 1
            }
        });
        let (positions, pnl) = parse_ws_positions(&pos_map, &|id| {
            if id == 0 {
                "BTC".to_string()
            } else {
                format!("M{id}")
            }
        })
        .expect("positions");
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].symbol, "BTC");
        assert_eq!(positions[0].side, "long");
        assert!((positions[0].mark_price - 61000.0).abs() < 1e-6);
        assert_eq!(pnl, Some(250.0));
    }

    #[test]
    fn merge_ws_positions_preserves_untouched_symbols_on_incremental_update() {
        let mut existing = vec![LivePosition {
            symbol: "SOXL".into(),
            side: "short".into(),
            qty: 4.46,
            entry_price: 36.10,
            mark_price: 36.05,
            unrealized_pnl: 0.22,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
            cum_funding_usd: None,
        }];
        let sym_fn = |id: u64| match id {
            1 => "BTC".to_string(),
            2 => "SOXL".to_string(),
            _ => format!("M{id}"),
        };
        let mut unknown = HashSet::new();
        merge_ws_positions(&mut existing, &mut unknown, &serde_json::json!({}), &sym_fn, false);
        assert_eq!(existing.len(), 1);
        assert_eq!(existing[0].symbol, "SOXL");

        let other = serde_json::json!({
            "1": {
                "market_id": 1,
                "position": "0.1",
                "sign": 1,
                "avg_entry_price": "90000",
                "position_value": "9100",
                "unrealized_pnl": "100"
            }
        });
        merge_ws_positions(&mut existing, &mut unknown, &other, &sym_fn, false);
        assert_eq!(existing.len(), 2);
        assert!(existing.iter().any(|p| p.symbol == "SOXL" && (p.qty - 4.46).abs() < 1e-9));
        assert!(existing.iter().any(|p| p.symbol == "BTC" && (p.qty - 0.1).abs() < 1e-9));

        let close_soxl = serde_json::json!({ "2": { "market_id": 2, "position": "0" } });
        merge_ws_positions(&mut existing, &mut unknown, &close_soxl, &sym_fn, false);
        assert_eq!(existing.len(), 1);
        assert_eq!(existing[0].symbol, "BTC");
    }

    #[test]
    fn merge_ws_positions_keeps_pnl_none_until_unknown_symbol_resolved() {
        let mut existing = Vec::new();
        let mut unknown = HashSet::new();
        let sym_fn = |id: u64| match id {
            1 => "BTC".to_string(),
            2 => "ETH".to_string(),
            _ => format!("M{id}"),
        };

        // Incremental update for BTC with missing unrealized_pnl -> pnl must be None.
        let btc_missing = serde_json::json!({
            "1": {
                "market_id": 1,
                "position": "0.1",
                "sign": 1,
                "avg_entry_price": "90000",
                "position_value": "9100"
            }
        });
        let pnl1 = merge_ws_positions(&mut existing, &mut unknown, &btc_missing, &sym_fn, false);
        assert_eq!(pnl1, Some(None));
        assert!(unknown.contains("BTC"));

        // Incremental update for a different symbol (ETH) with valid uPnL -> pnl MUST stay None.
        let eth_valid = serde_json::json!({
            "2": {
                "market_id": 2,
                "position": "1.0",
                "sign": 1,
                "avg_entry_price": "3000",
                "position_value": "3050",
                "unrealized_pnl": "50.0"
            }
        });
        let pnl2 = merge_ws_positions(&mut existing, &mut unknown, &eth_valid, &sym_fn, false);
        assert_eq!(pnl2, Some(None));

        // Empty and non-object incremental frames -> pnl MUST stay None.
        assert_eq!(
            merge_ws_positions(&mut existing, &mut unknown, &serde_json::json!({}), &sym_fn, false),
            Some(None)
        );
        assert_eq!(
            merge_ws_positions(&mut existing, &mut unknown, &serde_json::Value::Null, &sym_fn, false),
            Some(None)
        );

        // Once BTC gets a verified finite uPnL, pnl promotes back to Some(sum).
        let btc_valid = serde_json::json!({
            "1": {
                "market_id": 1,
                "position": "0.1",
                "sign": 1,
                "avg_entry_price": "90000",
                "position_value": "9100",
                "unrealized_pnl": "100.0"
            }
        });
        let pnl3 = merge_ws_positions(&mut existing, &mut unknown, &btc_valid, &sym_fn, false);
        assert_eq!(pnl3, Some(Some(150.0)));
        assert!(unknown.is_empty());

        // Closing an unknown-uPnL symbol also restores valid sum for remaining positions.
        let eth_nan = serde_json::json!({
            "2": {
                "market_id": 2,
                "position": "1.0",
                "sign": 1,
                "avg_entry_price": "3000",
                "position_value": "3050",
                "unrealized_pnl": "NaN"
            }
        });
        assert_eq!(
            merge_ws_positions(&mut existing, &mut unknown, &eth_nan, &sym_fn, false),
            Some(None)
        );
        let close_eth = serde_json::json!({ "2": { "market_id": 2, "position": "0" } });
        assert_eq!(
            merge_ws_positions(&mut existing, &mut unknown, &close_eth, &sym_fn, false),
            Some(Some(100.0))
        );
        assert!(unknown.is_empty());
    }

    #[test]
    fn build_ws_subscriptions_fails_when_auth_token_fails() {
        let err = build_ws_subscriptions(42, Err("key invalid".to_string()));
        assert!(err.is_err(), "auth failure must not silently succeed with partial subscriptions");

        let subs = build_ws_subscriptions(42, Ok("tok-123".to_string()))
            .expect("valid token builds all 4 subscriptions");
        assert_eq!(subs.len(), 4);
        assert!(subs.iter().any(|s| s.contains("user_stats/42")));
        assert!(subs.iter().any(|s| s.contains("account_all_positions/42")));
        assert!(subs.iter().any(|s| s.contains("account_all_orders/42") && s.contains("tok-123")));
        assert!(subs.iter().any(|s| s.contains("account_all_trades/42") && s.contains("tok-123")));
    }

    #[tokio::test]
    async fn baseline_on_orders_frame_client_order_index_correlates_cloid_and_wakes_notifier() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::core::types::{OrderInfo, OrderStatus};
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::lighter::sign::{cloid_to_client_order_index, LighterSigner};
        use crate::venues::lighter::{LighterAdapter, LighterNetwork};

        let bus = EventBus::new(16);
        let live = Arc::new(RwLock::new(HashMap::new()));
        let orders = Arc::new(OrderStore::new());
        let reconcile = Arc::new(ReconcileState::new());
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 4, 10, sk.to_string()).expect("signer"));
        let adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new("lighter", "acc-lighter-1".into(), bus, live, orders.clone(), reconcile),
            LighterNetwork::Mainnet,
            10,
            4,
            signer,
        );
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);

        let cloid = "0x00112233445566778899aabbccddeeff".to_string();
        let cidx = cloid_to_client_order_index(&cloid).expect("client_order_index");
        adapter.remember_client_index(cidx, &cloid);
        orders.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.clone(),
            exchange_id: "lighter".into(),
            account_id: "acc-lighter-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status: OrderStatus::Submitted,
            price: Some(60000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "strategy:s1".into(),
            created_at: 1,
            updated_at: 1,
            reduce_only: false,
            is_position_tpsl: false,
        });

        let notify = orders.notifier_for(&cloid);
        let mut fut = Box::pin(notify.notified());
        fut.as_mut().enable();

        let frame = serde_json::json!({
            "type": "update/account_all_orders",
            "orders": {
                "1": [{
                    "order_index": 999888,
                    "client_order_index": cidx,
                    "market_index": 1,
                    "market_symbol": "BTC",
                    "is_ask": false,
                    "type": "limit",
                    "time_in_force": "immediate-or-cancel",
                    "status": "filled",
                    "price": "60000",
                    "initial_base_amount": "0.1",
                    "filled_base_amount": "0.1",
                    "remaining_base_amount": "0",
                    "filled_quote_amount": "6000",
                    "timestamp": 1700000000
                }]
            }
        });
        adapter.on_orders_frame(&frame, false);

        let t0 = Instant::now();
        let woke = tokio::time::timeout(Duration::from_millis(20), fut).await.is_ok();
        let wake_ms = t0.elapsed().as_millis();
        let stored = orders.get(&cloid).expect("stored order");
        assert!(
            woke && wake_ms < 20 && stored.status == OrderStatus::Filled && stored.origin == "strategy:s1",
            "woke={woke}, wake_ms={wake_ms}, status={:?}, filled={}, origin={}",
            stored.status,
            stored.filled_quantity,
            stored.origin
        );

        // Also verify string-encoded client_order_index and bounded 512 map cap.
        let cloid2 = "0xffeeddccbbaa99887766554433221100".to_string();
        let cidx2 = cloid_to_client_order_index(&cloid2).expect("cidx2");
        adapter.remember_client_index(cidx2, &cloid2);
        orders.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: cloid2.clone(),
            exchange_id: "lighter".into(),
            account_id: "acc-lighter-1".into(),
            symbol: "BTC".into(),
            side: "sell".into(),
            order_type: "limit".into(),
            status: OrderStatus::Open,
            price: Some(61000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 2,
            updated_at: 2,
            reduce_only: false,
            is_position_tpsl: false,
        });
        let notify2 = orders.notifier_for(&cloid2);
        let mut fut2 = Box::pin(notify2.notified());
        fut2.as_mut().enable();
        let cancel_frame = serde_json::json!({
            "type": "update/account_all_orders",
            "orders": {
                "1": [{
                    "order_index": 999889,
                    "client_order_index": cidx2.to_string(),
                    "market_index": 1,
                    "market_symbol": "BTC",
                    "is_ask": true,
                    "type": "limit",
                    "time_in_force": "good-till-time",
                    "status": "canceled",
                    "price": "61000",
                    "initial_base_amount": "0.1",
                    "filled_base_amount": "0",
                    "remaining_base_amount": "0",
                    "filled_quote_amount": "0",
                    "timestamp": 1700000001
                }]
            }
        });
        adapter.on_orders_frame(&cancel_frame, false);
        assert!(tokio::time::timeout(Duration::from_millis(20), fut2).await.is_ok());
        let stored2 = orders.get(&cloid2).expect("stored2");
        assert_eq!(stored2.status, OrderStatus::Canceled);
        assert_eq!(stored2.origin, "manual");

        for i in 0..600i64 {
            adapter.remember_client_index(10_000 + i, &format!("0x{i:032x}"));
        }
        assert_eq!(adapter.client_index_to_cloid.lock().unwrap().len(), 512);
        // FIFO eviction: oldest entries (10_000..10_088) evicted, newest 512 retained.
        assert!(adapter.cloid_for_client_index(10_000).is_none());
        assert!(adapter.cloid_for_client_index(10_087).is_none());
        assert_eq!(
            adapter.cloid_for_client_index(10_088).as_deref(),
            Some("0x00000000000000000000000000000058")
        );
        assert_eq!(
            adapter.cloid_for_client_index(10_599).as_deref(),
            Some("0x00000000000000000000000000000257")
        );
    }

    #[test]
    fn user_stats_frame_preserves_live_positions_and_positions_frame_updates_watermark() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::core::types::AccountLive;
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::lighter::{LighterAdapter, LighterNetwork};
        use crate::venues::lighter::sign::LighterSigner;

        let live = Arc::new(RwLock::new(HashMap::new()));
        let orders = Arc::new(OrderStore::new());
        let reconcile = Arc::new(ReconcileState::new());
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 3, 1, sk.to_string()).expect("signer"));
        let adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new("lighter", "acc-lighter-stats".into(), EventBus::new(16), live.clone(), orders, reconcile.clone()),
            LighterNetwork::Mainnet,
            1,
            3,
            signer,
        );

        // Seed `live` with a fresh fill-derived position while `snapshot.positions` is empty.
        live.write().unwrap().insert(
            "acc-lighter-stats".into(),
            AccountLive {
                available_usd: Some(800.0),
                pnl_usd: Some(12.0),
                latency_ms: Some(10),
                source: "ws".into(),
                ts: 1,
                ..crate::venues::common::test_support::test_live(
                    "acc-lighter-stats",
                    "lighter",
                    "USDC",
                    1000.0,
                    vec![LivePosition {
                        margin_used: Some(1800.0),
                        is_isolated: Some(false),
                        leverage: Some(10.0),
                        ..crate::venues::common::test_support::test_pos(
                            "BTC", "long", 0.2, 90000.0, 90060.0,
                        )
                    }],
                )
            },
        );

        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        adapter.on_user_stats_frame(&serde_json::json!({
            "stats": {
                "portfolio_value": "1050.5",
                "available_balance": "850.25"
            }
        }));
        {
            let guard = live.read().unwrap();
            let entry = guard.get("acc-lighter-stats").expect("live entry");
            assert_eq!(entry.equity_usd, 1050.5);
            assert_eq!(entry.available_usd, Some(850.25));
            assert_eq!(entry.positions.len(), 1);
            assert_eq!(entry.positions[0].symbol, "BTC");
        }

        let earlier = Instant::now();
        let recv = earlier + Duration::from_millis(5);
        adapter.on_positions_frame(
            &serde_json::json!({ "positions": {} }),
            recv,
            true,
        );
        assert!(!reconcile.accept_snapshot("acc-lighter-stats", earlier));
        assert!(reconcile.accept_snapshot("acc-lighter-stats", recv + Duration::from_millis(1)));
    }

    #[test]
    fn malformed_ws_positions_and_user_stats_are_rejected_safely() {
        // Partial / missing / non-finite user_stats must return None.
        assert!(parse_user_stats(&serde_json::json!({ "stats": {} })).is_none());
        assert!(parse_user_stats(&serde_json::json!({
            "stats": { "portfolio_value": "1000.0" }
        }))
        .is_none());
        assert!(parse_user_stats(&serde_json::json!({
            "stats": { "available_balance": "500.0" }
        }))
        .is_none());
        assert!(parse_user_stats(&serde_json::json!({
            "stats": { "portfolio_value": "NaN", "available_balance": "500.0" }
        }))
        .is_none());

        let sym_fn = |id: u64| match id {
            1 => "BTC".to_string(),
            _ => format!("M{id}"),
        };
        let mut existing = vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 0.5,
            entry_price: 60000.0,
            mark_price: 61000.0,
            unrealized_pnl: 500.0,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
            cum_funding_usd: None,
        }];

        // Snapshot with corrupt/missing position aborts without wiping existing positions.
        let mut unknown = HashSet::new();
        let bad_snap = serde_json::json!({
            "1": { "market_id": 1, "position": "not-a-number" }
        });
        assert!(parse_ws_positions(&bad_snap, &sym_fn).is_none());
        assert!(merge_ws_positions(&mut existing, &mut unknown, &bad_snap, &sym_fn, true).is_none());
        assert_eq!(existing.len(), 1);
        assert_eq!(existing[0].symbol, "BTC");
        assert!((existing[0].qty - 0.5).abs() < 1e-9);

        // Incremental update with missing/corrupt position skips entry without deleting live position.
        let bad_inc = serde_json::json!({
            "1": { "market_id": 1 }
        });
        assert!(merge_ws_positions(&mut existing, &mut unknown, &bad_inc, &sym_fn, false).is_some());
        assert_eq!(existing.len(), 1);
        assert_eq!(existing[0].symbol, "BTC");
        assert!((existing[0].qty - 0.5).abs() < 1e-9);
    }

    #[test]
    fn on_trades_frame_resolves_client_id_with_string_account_id() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::core::types::{OrderInfo, OrderStatus};
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::lighter::sign::{cloid_to_client_order_index, LighterSigner};
        use crate::venues::lighter::{LighterAdapter, LighterNetwork};

        let orders = Arc::new(OrderStore::new());
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 4, 42, sk.to_string()).expect("signer"));
        let adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new("lighter", "acc-lighter-trade".into(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), orders.clone(), Arc::new(ReconcileState::new())),
            LighterNetwork::Mainnet,
            42,
            4,
            signer,
        );
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);

        let ask_cloid = "0x00112233445566778899aabbccddeeff".to_string();
        let ask_cidx = cloid_to_client_order_index(&ask_cloid).expect("ask_cidx");
        adapter.remember_client_index(ask_cidx, &ask_cloid);
        orders.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: ask_cloid.clone(),
            exchange_id: "lighter".into(),
            account_id: "acc-lighter-trade".into(),
            symbol: "ETH".into(),
            side: "sell".into(),
            order_type: "limit".into(),
            status: OrderStatus::Open,
            price: Some(2500.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 1,
            updated_at: 1,
            reduce_only: false,
            is_position_tpsl: false,
        });

        let bid_cloid = "0x11223344556677889900aabbccddeeff".to_string();
        let bid_cidx = cloid_to_client_order_index(&bid_cloid).expect("bid_cidx");
        adapter.remember_client_index(bid_cidx, &bid_cloid);
        orders.insert(OrderInfo {
            order_id: String::new(),
            client_order_id: bid_cloid.clone(),
            exchange_id: "lighter".into(),
            account_id: "acc-lighter-trade".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            status: OrderStatus::Open,
            price: Some(60000.0),
            quantity: 0.5,
            filled_quantity: 0.0,
            remaining_quantity: 0.5,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 2,
            updated_at: 2,
            reduce_only: false,
            is_position_tpsl: false,
        });

        let frame = serde_json::json!({
            "type": "update/account_all_trades",
            "trades": {
                "0": [{
                    "trade_id": 1001,
                    "ask_account_id": "42",
                    "bid_account_id": "99",
                    "ask_id": 5001,
                    "bid_id": 5002,
                    "ask_client_id": ask_cidx,
                    "bid_client_id": 777,
                    "symbol": "ETH",
                    "price": "2500.0",
                    "size": "0.25",
                    "timestamp": 1700000000
                }],
                "1": [{
                    "trade_id": 1002,
                    "ask_account_id": "88",
                    "bid_account_id": 42,
                    "ask_id": 6001,
                    "bid_id": 6002,
                    "ask_client_id": 888,
                    "bid_client_id": bid_cidx.to_string(),
                    "symbol": "BTC",
                    "price": "60000.0",
                    "size": "0.1",
                    "timestamp": 1700000001
                }]
            }
        });
        adapter.on_trades_frame(&frame);

        let all_fills = orders.list_fills();
        let ask_fill = all_fills
            .iter()
            .find(|f| f.client_order_id == ask_cloid)
            .expect("ask fill correlated via ask_client_id");
        assert!((ask_fill.quantity - 0.25).abs() < 1e-9);
        assert_eq!(ask_fill.side, "sell");
        let ask_stored = orders.get(&ask_cloid).expect("ask_stored");
        assert_eq!(ask_stored.average_fill_price, Some(2500.0));

        let bid_fill = all_fills
            .iter()
            .find(|f| f.client_order_id == bid_cloid)
            .expect("bid fill correlated via bid_client_id");
        assert!((bid_fill.quantity - 0.1).abs() < 1e-9);
        assert_eq!(bid_fill.side, "buy");
        let bid_stored = orders.get(&bid_cloid).expect("bid_stored");
        assert_eq!(bid_stored.average_fill_price, Some(60000.0));
    }

    #[test]
    fn external_orders_with_zero_client_index_are_namespaced_per_account() {
        let orders = Arc::new(OrderStore::new());
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let make_adapter = |account_id: &str, account_index: u64| {
            let signer = Arc::new(
                LighterSigner::new(304, 4, account_index as i64, sk.to_string()).expect("signer"),
            );
            LighterAdapter::new(
            crate::venues::common::VenueBase::new("lighter", account_id.into(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), orders.clone(), Arc::new(ReconcileState::new())),
            LighterNetwork::Mainnet,
            account_index,
            4,
            signer,
        )
        };
        let acc_a = make_adapter("acc-a", 101);
        let acc_b = make_adapter("acc-b", 202);
        acc_a.running.store(true, std::sync::atomic::Ordering::SeqCst);
        acc_b.running.store(true, std::sync::atomic::Ordering::SeqCst);

        let frame_a = serde_json::json!({
            "orders": {
                "1": [{
                    "order_index": 7001,
                    "client_order_index": 0,
                    "market_index": 1,
                    "is_ask": false,
                    "price": "60000.0",
                    "initial_base_amount": "0.1",
                    "filled_base_amount": "0.0",
                    "remaining_base_amount": "0.1",
                    "status": "open"
                }]
            }
        });
        let frame_b = serde_json::json!({
            "orders": {
                "1": [{
                    "order_index": 7001,
                    "client_order_index": 0,
                    "market_index": 1,
                    "is_ask": true,
                    "price": "60100.0",
                    "initial_base_amount": "0.2",
                    "filled_base_amount": "0.0",
                    "remaining_base_amount": "0.2",
                    "status": "open"
                }]
            }
        });

        acc_a.on_orders_frame(&frame_a, false);
        acc_b.on_orders_frame(&frame_b, false);

        assert!(orders.get("0").is_none());
        let oa = orders.get("acc-a:oid:7001").expect("acc-a namespaced order");
        let ob = orders.get("acc-b:oid:7001").expect("acc-b namespaced order");
        assert_eq!(oa.account_id, "acc-a");
        assert_eq!(ob.account_id, "acc-b");
        assert_eq!(oa.side, "buy");
        assert_eq!(ob.side, "sell");
        assert_eq!(oa.origin, "external");
        assert_eq!(ob.origin, "external");
    }

    #[test]
    fn keyed_position_map_without_inner_symbol_keeps_pnl_none_on_empty_update() {
        let mut existing = Vec::new();
        let mut unknown = HashSet::new();
        let sym_fn = |id: u64| match id {
            7 => "SOL".to_string(),
            _ => format!("M{id}"),
        };
        let keyed = serde_json::json!({
            "7": {
                "position": "2.5",
                "sign": 1,
                "avg_entry_price": "150",
                "position_value": "375",
                "unrealized_pnl": null
            }
        });
        let pnl1 = merge_ws_positions(&mut existing, &mut unknown, &keyed, &sym_fn, true);
        assert_eq!(pnl1, Some(None));
        assert_eq!(existing.len(), 1);
        assert_eq!(existing[0].symbol, "SOL");
        assert!(unknown.contains("SOL"));

        let pnl2 =
            merge_ws_positions(&mut existing, &mut unknown, &serde_json::json!({}), &sym_fn, false);
        assert_eq!(pnl2, Some(None));
    }

    #[test]
    fn clear_ws_account_state_removes_account_entries() {
        let acc_a = "acc-clear-a";
        let acc_b = "acc-clear-b";
        UNKNOWN_UPNL_BY_ACCOUNT
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap()
            .insert(acc_a.to_string(), HashSet::from(["BTC".to_string()]));
        UNKNOWN_UPNL_BY_ACCOUNT
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap()
            .insert(acc_b.to_string(), HashSet::from(["ETH".to_string()]));
        PENDING_WS_SUBS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap()
            .insert(acc_a.to_string(), vec!["sub-a".to_string()]);
        PENDING_WS_SUBS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .unwrap()
            .insert(acc_b.to_string(), vec!["sub-b".to_string()]);

        clear_ws_account_state(acc_a);

        let u_map = UNKNOWN_UPNL_BY_ACCOUNT.get().unwrap().lock().unwrap();
        assert!(!u_map.contains_key(acc_a));
        assert!(u_map.contains_key(acc_b));
        drop(u_map);

        let p_map = PENDING_WS_SUBS.get().unwrap().lock().unwrap();
        assert!(!p_map.contains_key(acc_a));
        assert!(p_map.contains_key(acc_b));
        drop(p_map);

        clear_ws_account_state(acc_b);
    }

    #[test]
    fn corrupt_full_positions_snapshot_does_not_advance_watermark() {
        let sk = "11".repeat(40);
        let signer = Arc::new(LighterSigner::new(304, 4, 99, sk).expect("signer"));
        let reconcile = Arc::new(ReconcileState::new());
        let adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new("lighter", "acc-corrupt-snap".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(OrderStore::new()), reconcile.clone()),
            LighterNetwork::Mainnet,
            99,
            4,
            signer,
        );
        adapter
            .running
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let earlier = Instant::now();
        let corrupt_recv = earlier + Duration::from_millis(50);
        adapter.on_positions_frame(
            &serde_json::json!({
                "positions": {
                    "0": {
                        "market_id": 0,
                        "symbol": "ETH",
                        "position": "NaN",
                        "avg_entry_price": "2000",
                        "position_value": "2000",
                        "unrealized_pnl": "0"
                    }
                }
            }),
            corrupt_recv,
            true,
        );
        assert!(
            reconcile.accept_snapshot(&adapter.account_id, earlier),
            "corrupt full snapshot must not advance reconcile watermark"
        );
    }

    #[test]
    fn derived_mark_leverage_margin_reject_non_finite_overflow() {
        let pos_val = serde_json::json!({
            "0": {
                "market_id": 0,
                "symbol": "ETH",
                "position": "1e-320",
                "sign": 1,
                "avg_entry_price": "2000",
                "position_value": "1e10",
                "initial_margin_fraction": "1e-320",
                "unrealized_pnl": "0"
            }
        });
        let (parsed, _) = parse_ws_positions(&pos_val, &|_| "ETH".to_string()).expect("parsed");
        assert_eq!(parsed.len(), 1);
        assert!((parsed[0].mark_price - 2000.0).abs() < 1e-9);
        assert_eq!(parsed[0].leverage, None);
        assert!(parsed[0].margin_used.is_none_or(|m| m.is_finite()));

        let mut merged = Vec::new();
        let mut unknown = HashSet::new();
        let _ = merge_ws_positions(
            &mut merged,
            &mut unknown,
            &pos_val,
            &|_| "ETH".to_string(),
            false,
        );
        assert_eq!(merged.len(), 1);
        assert!((merged[0].mark_price - 2000.0).abs() < 1e-9);
        assert_eq!(merged[0].leverage, None);
        assert!(merged[0].margin_used.is_none_or(|m| m.is_finite()));
    }

    #[test]
    fn merge_ws_positions_snapshot_tracks_empty_symbol_unknown_upnl() {
        let mut merged = Vec::new();
        let mut unknown = HashSet::new();
        // Snapshot contains an unresolvable-symbol position without unrealized_pnl.
        let snap = serde_json::json!([
            {
                "market_id": 999,
                "position": "1",
                "sign": 1,
                "avg_entry_price": "100",
                "position_value": "100"
            },
            {
                "market_id": 1,
                "symbol": "ETH",
                "position": "1",
                "sign": 1,
                "avg_entry_price": "2000",
                "position_value": "2000",
                "unrealized_pnl": "15"
            }
        ]);
        let res1 = merge_ws_positions(&mut merged, &mut unknown, &snap, &|_| String::new(), true);
        assert_eq!(res1, Some(None));
        assert!(unknown.contains(""));

        // Incremental update for ETH must NOT promote unknown empty-symbol PnL to Some(sum).
        let inc = serde_json::json!({
            "1": {
                "market_id": 1,
                "symbol": "ETH",
                "position": "1",
                "sign": 1,
                "avg_entry_price": "2000",
                "position_value": "2000",
                "unrealized_pnl": "20"
            }
        });
        let res2 = merge_ws_positions(&mut merged, &mut unknown, &inc, &|_| String::new(), false);
        assert_eq!(res2, Some(None));
    }

    #[test]
    fn extract_ws_position_symbol_falls_back_when_primary_market_id_is_null() {
        let p = serde_json::json!({
            "market_id": null,
            "market_index": "2"
        });
        let sym = extract_ws_position_symbol(None, &p, &|id| match id {
            2 => "ETH".to_string(),
            _ => String::new(),
        });
        assert_eq!(sym, "ETH");
    }

    #[test]
    fn on_orders_frame_falls_back_to_orders_map_key_market_id() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::lighter::sign::LighterSigner;
        use crate::venues::lighter::{LighterAdapter, LighterNetwork};

        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 4, 10, sk.to_string()).expect("signer"));
        let adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new("lighter", "acc-lighter-map-key".into(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(OrderStore::new()), Arc::new(ReconcileState::new())),
            LighterNetwork::Mainnet,
            10,
            4,
            signer,
        );
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        {
            let mut syms = adapter.symbols.lock().unwrap();
            syms.insert(7, "SOL".to_string());
        }
        let frame = serde_json::json!({
            "orders": {
                "7": [{
                    "order_index": "555",
                    "client_order_index": 42,
                    "is_ask": false,
                    "price": "150.0",
                    "initial_base_amount": "1.0",
                    "filled_base_amount": "0.0",
                    "status": "open"
                }]
            }
        });
        adapter.on_orders_frame(&frame, true);
        let all = adapter.orders.list();
        let ord = all.iter().find(|o| o.order_id == "555").expect("order stored");
        assert_eq!(ord.symbol, "SOL");
    }

    #[test]
    fn on_trades_frame_records_both_legs_on_self_trade_and_ignores_frames_when_stopped() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::lighter::sign::{cloid_to_client_order_index, LighterSigner};
        use crate::venues::lighter::{LighterAdapter, LighterNetwork};

        let orders = Arc::new(OrderStore::new());
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 4, 42, sk.to_string()).expect("signer"));
        let adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new("lighter", "acc-lighter-self-trade".into(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), orders.clone(), Arc::new(ReconcileState::new())),
            LighterNetwork::Mainnet,
            42,
            4,
            signer,
        );
        let ask_cloid = "0xaa112233445566778899aabbccddeeff".to_string();
        let bid_cloid = "0xbb112233445566778899aabbccddeeff".to_string();
        let ask_cidx = cloid_to_client_order_index(&ask_cloid).expect("ask_cidx");
        let bid_cidx = cloid_to_client_order_index(&bid_cloid).expect("bid_cidx");
        adapter.remember_client_index(ask_cidx, &ask_cloid);
        adapter.remember_client_index(bid_cidx, &bid_cloid);

        let frame = serde_json::json!({
            "type": "update/account_all_trades",
            "trades": {
                "0": [{
                    "trade_id": 2001,
                    "ask_account_id": 42,
                    "bid_account_id": 42,
                    "ask_id": 9001,
                    "bid_id": 9002,
                    "ask_client_id": ask_cidx,
                    "bid_client_id": bid_cidx,
                    "symbol": "ETH",
                    "price": "2500.0",
                    "size": "0.5",
                    "timestamp": 1700000100
                }]
            }
        });

        // Stopped adapter must ignore the frame completely.
        adapter.on_trades_frame(&frame);
        assert!(orders.list_fills().is_empty());

        // Running adapter must record BOTH sell and buy fills for the self-trade.
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        adapter.on_trades_frame(&frame);
        let fills = orders.list_fills();
        assert_eq!(fills.len(), 2);
        assert!(fills.iter().any(|f| f.client_order_id == ask_cloid && f.side == "sell"));
        assert!(fills.iter().any(|f| f.client_order_id == bid_cloid && f.side == "buy"));
    }

    #[test]
    fn incremental_ws_positions_preserve_fill_position_reject_null_and_leave_cum_funding_none() {
        use std::collections::HashMap;
        use std::sync::{Arc, RwLock};
        use crate::bus::EventBus;
        use crate::reconcile::ReconcileState;
        use crate::store::orders::OrderStore;
        use crate::venues::lighter::sign::LighterSigner;
        use crate::venues::lighter::{LighterAdapter, LighterNetwork};

        // Null `positions` must fail closed (`None`) instead of wiping positions to [].
        assert!(parse_ws_positions(&serde_json::Value::Null, &|id| format!("M{id}")).is_none());

        let live = Arc::new(RwLock::new(HashMap::new()));
        let orders = Arc::new(OrderStore::new());
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 4, 42, sk.to_string()).expect("signer"));
        let adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new(
                "lighter",
                "acc-lighter-inc-merge".into(),
                EventBus::new(16),
                live.clone(),
                orders,
                Arc::new(ReconcileState::new()),
            ),
            LighterNetwork::Mainnet,
            42,
            4,
            signer,
        );
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);
        // Seed local fill-derived ETH position in `live` while `adapter.snapshot` is still empty.
        live.write().unwrap().insert(
            "acc-lighter-inc-merge".into(),
            crate::core::types::AccountLive {
                positions: vec![crate::venues::common::test_support::test_pos(
                    "ETH", "long", 1.5, 2500.0, 2500.0,
                )],
                ..crate::venues::common::test_support::test_live(
                    "acc-lighter-inc-merge",
                    "lighter",
                    "USDC",
                    5000.0,
                    vec![],
                )
            },
        );
        let inc = serde_json::json!({
            "type": "update/account_all_positions",
            "positions": {
                "1": {
                    "market_id": 1,
                    "symbol": "BTC",
                    "position": "0.2",
                    "sign": 1,
                    "avg_entry_price": "90000",
                    "position_value": "18200",
                    "unrealized_pnl": "200",
                    "total_funding_paid_out": "123.45"
                }
            }
        });
        adapter.on_positions_frame(&inc, Instant::now(), false);
        let map = live.read().unwrap();
        let pos = &map.get("acc-lighter-inc-merge").unwrap().positions;
        assert!(
            !pos.iter().any(|p| p.symbol == "ETH"),
            "incremental update must publish snap.positions without seeding stale live positions"
        );
        let btc = pos.iter().find(|p| p.symbol == "BTC").expect("btc merged");
        assert!(btc.cum_funding_usd.is_none());
    }

    #[test]
    fn snapshot_followed_by_ws_trade_fill_does_not_double_count_or_enter_grace() {
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = Arc::new(OrderStore::new());
        let reconcile = sync.reconcile_state();
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 4, 42, sk.to_string()).expect("signer"));
        let mut adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new(
                "lighter",
                "acc-lighter-no-dbl".into(),
                EventBus::new(16),
                live.clone(),
                orders.clone(),
                reconcile.clone(),
            ),
            LighterNetwork::Mainnet,
            42,
            4,
            signer,
        );
        adapter.sync = Some(sync.clone());
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);

        let t0 = Instant::now();
        let snap = serde_json::json!({
            "type": "subscribed/account_all_positions",
            "positions": {
                "1": {
                    "market_id": 1,
                    "symbol": "ETH",
                    "position": "0.826",
                    "sign": -1,
                    "avg_entry_price": "2500",
                    "position_value": "2065",
                    "unrealized_pnl": "0"
                }
            }
        });
        adapter.on_positions_frame(&snap, t0, true);

        let t1 = t0 + Duration::from_millis(50);
        let trade = serde_json::json!({
            "type": "update/account_all_trades",
            "trades": {
                "1": [{
                    "trade_id": 3001,
                    "ask_account_id": 42,
                    "bid_account_id": 99,
                    "ask_id": 8001,
                    "bid_id": 8002,
                    "symbol": "ETH",
                    "price": "2500.0",
                    "size": "0.826",
                    "timestamp": 1700000200
                }]
            }
        });
        adapter.on_trades_frame_at(&trade, t1, false);

        let map = live.read().unwrap();
        let eth = map
            .get("acc-lighter-no-dbl")
            .unwrap()
            .positions
            .iter()
            .find(|p| p.symbol == "ETH")
            .expect("ETH position present");
        assert_eq!(eth.side, "short");
        assert!(
            (eth.qty - 0.826).abs() < 1e-12,
            "expected -0.826 without double count, got {}",
            eth.qty
        );
        assert!(!reconcile.in_grace("acc-lighter-no-dbl"));
    }

    #[test]
    fn subscribed_trades_replay_does_not_mutate_positions() {
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = Arc::new(OrderStore::new());
        let reconcile = sync.reconcile_state();
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 4, 42, sk.to_string()).expect("signer"));
        let mut adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new(
                "lighter",
                "acc-lighter-replay".into(),
                EventBus::new(16),
                live.clone(),
                orders.clone(),
                reconcile.clone(),
            ),
            LighterNetwork::Mainnet,
            42,
            4,
            signer,
        );
        adapter.sync = Some(sync.clone());
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);

        let snap = serde_json::json!({
            "type": "subscribed/account_all_positions",
            "positions": {}
        });
        adapter.on_positions_frame(&snap, Instant::now(), true);

        let replay = serde_json::json!({
            "type": "subscribed/account_all_trades",
            "trades": {
                "1": [{
                    "trade_id": 4001,
                    "ask_account_id": 42,
                    "bid_account_id": 99,
                    "ask_id": 7001,
                    "bid_id": 7002,
                    "symbol": "ETH",
                    "price": "2500.0",
                    "size": "1.0",
                    "timestamp": 1700000300
                }]
            }
        })
        .to_string();
        let _ = adapter.on_ws_text(&replay);

        let map = live.read().unwrap();
        assert!(map.get("acc-lighter-replay").unwrap().positions.is_empty());
        assert!(!reconcile.in_grace("acc-lighter-replay"));
    }

    #[test]
    fn unmatched_account_id_trade_is_dropped() {
        let orders = Arc::new(OrderStore::new());
        let sk = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f202122232425262728";
        let signer = Arc::new(LighterSigner::new(304, 4, 42, sk.to_string()).expect("signer"));
        let adapter = LighterAdapter::new(
            crate::venues::common::VenueBase::new(
                "lighter",
                "acc-lighter-unmatched".into(),
                EventBus::new(16),
                Arc::new(RwLock::new(HashMap::new())),
                orders.clone(),
                Arc::new(ReconcileState::new()),
            ),
            LighterNetwork::Mainnet,
            42,
            4,
            signer,
        );
        adapter.running.store(true, std::sync::atomic::Ordering::SeqCst);

        let foreign_trade = serde_json::json!({
            "type": "update/account_all_trades",
            "trades": {
                "0": [{
                    "trade_id": 5001,
                    "ask_account_id": 11,
                    "bid_account_id": 22,
                    "ask_id": 6001,
                    "bid_id": 6002,
                    "is_maker_ask": true,
                    "symbol": "ETH",
                    "price": "2500.0",
                    "size": "0.5",
                    "timestamp": 1700000400
                }]
            }
        });
        adapter.on_trades_frame(&foreign_trade);
        assert!(orders.list_fills().is_empty());
    }
}
