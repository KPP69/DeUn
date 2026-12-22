//! Hyperliquid / Entropy account reads: the REST poll loop and the
//! unified-account aggregation (mainnet perp + Entropy + spot).

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde_json::Value;

/// Shared 3s wallet-level account snapshot cache across Hyperliquid & Entropy
/// adapters sharing the same master wallet address (eliminates duplicate
/// 3-call `/info` bursts during routine polls). Always bypassed when `force == true`
/// (WS reconnect baseline and post-trade `fetch_positions_rest`).
const WALLET_SNAP_CACHE_TTL: Duration = Duration::from_secs(3);

#[derive(Clone)]
struct CachedWalletState {
    fetched_at: Instant,
    main: Snapshot,
    io: Option<Snapshot>,
    spot: Option<Vec<SpotBalance>>,
    merged: Snapshot,
}

struct FetchedAccountState {
    merged: Snapshot,
    main: Snapshot,
    io: Option<Snapshot>,
    spot: Option<Vec<SpotBalance>>,
    effective_ts: Instant,
}

/// `userAbstraction` cache TTL per wallet: account abstraction mode changes rarely.
const USER_ABSTRACTION_TTL: Duration = Duration::from_secs(300);

const GLOBAL_CACHE_PRUNE_THRESHOLD: usize = 64;
const GLOBAL_CACHE_MAX_ENTRIES: usize = 256;

static WALLET_SNAP_CACHE: OnceLock<Mutex<HashMap<String, CachedWalletState>>> = OnceLock::new();
static USER_ABSTRACTION_CACHE: OnceLock<Mutex<HashMap<String, (Instant, bool)>>> = OnceLock::new();
static WALLET_FETCH_LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    OnceLock::new();

fn wallet_snap_cache() -> &'static Mutex<HashMap<String, CachedWalletState>> {
    WALLET_SNAP_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn user_abstraction_cache() -> &'static Mutex<HashMap<String, (Instant, bool)>> {
    USER_ABSTRACTION_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn prune_timed_cache<V>(
    map: &mut HashMap<String, V>,
    ttl: Duration,
    fetched_at: impl Fn(&V) -> Instant,
) {
    if map.len() <= GLOBAL_CACHE_PRUNE_THRESHOLD {
        return;
    }
    map.retain(|_, v| fetched_at(v).elapsed() < ttl);
    if map.len() > GLOBAL_CACHE_MAX_ENTRIES {
        let mut entries: Vec<(String, Instant)> = map
            .iter()
            .map(|(k, v)| (k.clone(), fetched_at(v)))
            .collect();
        entries.sort_by_key(|(_, t)| *t);
        let drop_count = entries.len().saturating_sub(GLOBAL_CACHE_MAX_ENTRIES);
        for (k, _) in entries.into_iter().take(drop_count) {
            map.remove(&k);
        }
    }
}

/// Hyperliquid `userAbstraction` returns `"disabled"` for standard (non-unified)
/// accounts, and strings such as `"unifiedAccount"` / `"portfolioMargin"` otherwise.
/// Defaults to `true` when unknown/missing so unified accounts never double-count.
pub(crate) fn parse_is_unified_account(v: &Value) -> bool {
    !matches!(v.as_str(), Some("disabled"))
}

pub(crate) fn cached_is_unified_account(addr_lower: &str) -> bool {
    crate::core::util::lock_recover(user_abstraction_cache())
        .get(addr_lower)
        .map(|(_, unified)| *unified)
        .unwrap_or(true)
}

fn prune_idle_wallet_fetch_locks(map: &mut HashMap<String, Arc<tokio::sync::Mutex<()>>>) {
    if map.len() > GLOBAL_CACHE_PRUNE_THRESHOLD {
        map.retain(|_, lock| Arc::strong_count(lock) > 1);
    }
}

fn wallet_fetch_lock(addr_lower: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut map = crate::core::util::lock_recover(
        WALLET_FETCH_LOCKS.get_or_init(|| Mutex::new(HashMap::new())),
    );
    prune_idle_wallet_fetch_locks(&mut map);
    Arc::clone(
        map.entry(addr_lower.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
    )
}

use super::{HyperliquidAdapter, Snapshot, HL_INFO_URL, POLL_INTERVAL};
use crate::bus::AppEvent;
use crate::core::error::VenueError;
use crate::core::types::{AccountLive, LivePosition};
use crate::core::util::{f64_from, live_status, now_ms, parse_finite_f64};
use crate::venues::ExchangeAdapter;

/// One spot balance row from `spotClearinghouseState`.
#[derive(Clone, Debug)]
pub(crate) struct SpotBalance {
    pub(crate) coin: String,
    pub(crate) total: f64,
    pub(crate) hold: f64,
    pub(crate) entry_ntl: f64,
}

fn parse_spot_balances(v: &Value) -> Vec<SpotBalance> {
    v["balances"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|b| {
                    let coin = b["coin"].as_str()?.to_string();
                    Some(SpotBalance {
                        coin,
                        total: f64_from(&b["total"]),
                        hold: f64_from(&b["hold"]),
                        entry_ntl: f64_from(&b["entryNtl"]),
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Merge spot balances into a perp snapshot (mainnet only). Under a unified
/// account the perp `clearinghouseState` alone shows $0: the USDC pool and
/// spot holdings live in `spotClearinghouseState`, which the docs call the
/// source of truth for the trading-account balance under unified/portfolio
/// margin. Total equity = perp account value + spot USDC + spot holdings
/// valued at the live book mid (or entry notional when no book is known);
/// available = perp withdrawable + free spot USDC.
pub(crate) fn merge_spot(
    perp: Snapshot,
    spot: &[SpotBalance],
    is_unified_account: bool,
    mark: &dyn Fn(&str) -> Option<f64>,
) -> Snapshot {
    let overlap_cap = if is_unified_account {
        Some(perp.margin_used_usd.max(0.0))
    } else {
        None
    };
    merge_spot_with_overlap(perp, spot, overlap_cap, mark)
}

/// Merge spot balances into a perp snapshot with an explicit overlap cap for
/// `USDC.hold` deduction (`Some(cap)` in unified mode, `None` in standard mode).
pub(crate) fn merge_spot_with_overlap(
    perp: Snapshot,
    spot: &[SpotBalance],
    perp_margin_overlap: Option<f64>,
    mark: &dyn Fn(&str) -> Option<f64>,
) -> Snapshot {
    let mut snap = perp;
    // Under Hyperliquid Unified Account, isolated perp / HIP-3 (`io`) margin is
    // reflected in BOTH `clearinghouseState.accountValue` and
    // `spotClearinghouseState.USDC.hold` (included in `b.total`). Subtract the
    // overlap `b.hold.min(cap)` once so unified equity is never double-counted,
    // while pure-spot accounts (`cap == 0`) and standard accounts (`None`) keep
    // their full spot USDC including open spot order holds.
    let mut spot_pnl = 0.0;
    for b in spot {
        if b.coin == "USDC" {
            let overlap = match perp_margin_overlap {
                Some(cap) => b.hold.min(cap.max(0.0)),
                None => 0.0,
            };
            snap.equity_usd += (b.total - overlap).max(0.0);
            snap.available_usd += (b.total - b.hold).max(0.0);
            continue;
        }
        if !b.total.is_finite() || b.total <= 0.0 || !b.entry_ntl.is_finite() {
            continue;
        }
        let entry = b.entry_ntl / b.total;
        if !entry.is_finite() {
            continue;
        }
        let mid = mark(&b.coin).filter(|m| m.is_finite()).unwrap_or(entry);
        let value = mid * b.total;
        let upnl = value - b.entry_ntl;
        if !value.is_finite() || !upnl.is_finite() {
            continue;
        }
        spot_pnl += upnl;
        snap.equity_usd += value;
        snap.positions.push(LivePosition {
            symbol: format!("{} (spot)", b.coin),
            side: "long".to_string(),
            qty: b.total,
            entry_price: entry,
            mark_price: mid,
            unrealized_pnl: upnl,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
            cum_funding_usd: None,
        });
    }
    snap.pnl_usd += spot_pnl;
    snap
}

/// Add one perp snapshot into another (same master wallet, different
/// dex): equity, available margin and PnL sum, positions concatenate.
pub(crate) fn merge_perp(mut dst: Snapshot, src: Snapshot) -> Snapshot {
    dst.equity_usd += src.equity_usd;
    dst.available_usd += src.available_usd;
    dst.margin_used_usd += src.margin_used_usd;
    dst.pnl_usd += src.pnl_usd;
    dst.positions.extend(src.positions);
    dst
}

/// Check `extraAgents` response for the configured agent address's `validUntil`.
/// Returns a user-visible warning if the agent is already expired or expires within 24h.
pub(crate) fn check_extra_agents_expiry(
    v: &Value,
    agent_addr: &str,
    now_ms: i64,
) -> Option<String> {
    let arr = v.as_array()?;
    let target = agent_addr.to_lowercase();
    let entry = arr.iter().find(|a| {
        a["address"]
            .as_str()
            .is_some_and(|s| s.to_lowercase() == target)
    })?;
    let valid_until = entry["validUntil"].as_i64()?;
    if valid_until <= now_ms {
        Some(format!(
            "Hyperliquid Agent 钱包（{agent_addr}）授权已过期，请在官网重新授权"
        ))
    } else if valid_until - now_ms <= 24 * 3600 * 1000 {
        let hours = ((valid_until - now_ms) / (3600 * 1000)).max(1);
        Some(format!(
            "Hyperliquid Agent 钱包（{agent_addr}）授权将在约 {hours} 小时内过期，请及时续期"
        ))
    } else {
        None
    }
}

/// Strictly parse one `clearinghouseState` object for REST polling:
/// returns `Err` when any position's `szi` is non-finite or unparseable so
/// corrupt payloads never silently drop live positions.
pub(crate) fn try_parse_clearinghouse_state(v: &Value) -> Result<Snapshot, String> {
    let margin = &v["marginSummary"];
    let equity = parse_finite_f64(&margin["accountValue"])
        .ok_or_else(|| "Hyperliquid clearinghouseState 缺少有效 marginSummary.accountValue".to_string())?;
    let margin_used = f64_from(&margin["totalMarginUsed"]);
    let withdrawable = parse_finite_f64(&v["withdrawable"])
        .ok_or_else(|| "Hyperliquid clearinghouseState 缺少有效 withdrawable".to_string())?;
    let list = v["assetPositions"]
        .as_array()
        .ok_or_else(|| "Hyperliquid clearinghouseState 缺少 assetPositions 数组".to_string())?;
    let mut positions = Vec::new();
    let mut pnl = 0.0;
    for item in list {
        let p = &item["position"];
        if p.is_null() {
            continue;
        }
        let Some(szi) = parse_finite_f64(&p["szi"]) else {
            return Err(format!(
                "Hyperliquid 持仓数量格式异常：coin={} szi={}",
                p["coin"], p["szi"]
            ));
        };
        if szi == 0.0 {
            continue;
        }
        let upnl = f64_from(&p["unrealizedPnl"]);
        pnl += upnl;
        let liq_px = crate::core::market::opt_f64(&p["liquidationPx"]).filter(|v| *v > 0.0);
        let margin_used = crate::core::market::opt_f64(&p["marginUsed"]).filter(|v| *v >= 0.0);
        let is_isolated = p["leverage"]["type"]
            .as_str()
            .map(|t| t.eq_ignore_ascii_case("isolated"));
        let leverage = crate::core::market::opt_f64(&p["leverage"]["value"]).filter(|v| *v > 0.0);
        // Hyperliquid `cumFunding.sinceOpen` is positive when the user PAID funding;
        // negate so `cum_funding_usd` uses `+` = received, `-` = paid uniformly.
        let cum_funding_usd = crate::core::market::opt_f64(&p["cumFunding"]["sinceOpen"])
            .map(|v| -v);
        let symbol = p["coin"].as_str().unwrap_or("").to_string();
        if symbol.trim().is_empty() {
            return Err(format!(
                "Hyperliquid 非零持仓缺少有效 coin 字段：szi={szi} coin={}",
                p["coin"]
            ));
        }
        positions.push(LivePosition {
            symbol,
            side: if szi >= 0.0 {
                "long".to_string()
            } else {
                "short".to_string()
            },
            qty: szi.abs(),
            entry_price: f64_from(&p["entryPx"]),
            mark_price: f64_from(&p["positionValue"]) / szi.abs().max(1e-12),
            unrealized_pnl: upnl,
            liquidation_price: liq_px,
            margin_used,
            is_isolated,
            leverage,
            cum_funding_usd,
        });
    }
    Ok(Snapshot {
        equity_usd: equity,
        available_usd: withdrawable,
        margin_used_usd: margin_used,
        pnl_usd: pnl,
        positions,
    })
}

impl HyperliquidAdapter {
    /// Latency is always one measured round-trip: the last REST request
    /// time. Frame staleness and wall-clock subtraction are never used —
    /// a stale frame timestamp is what made latency run away to 1.5M ms.
    pub(crate) fn latency_ms(&self) -> Option<u64> {
        crate::venues::common::latency_ms_from(&self.last_rest_rtt)
    }

    /// One console log line for the in-app drawer.
    pub(crate) fn account_tag(&self) -> String {
        self.bus.account_tag_with_exchange(&self.account_id, &self.id)
    }

    pub(crate) fn log(&self, level: &str, message: String) {
        self.bus.log(level, "账户", message);
    }

    /// D10 §6: one quantity step for a symbol, from the cached `meta`
    /// universe (`szDecimals`); None before the first order resolved
    /// an asset — no local fill can exist yet then, so nothing to
    /// compare.
    pub(crate) fn step_for(&self, symbol: &str) -> Option<f64> {
        for slot in [&self.asset_meta, &self.main_asset_meta] {
            let m = slot.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(m) = m.as_ref() {
                if let Some(i) = m.universe.iter().position(|n| n == symbol) {
                    return Some(10f64.powi(-(m.sz_decimals.get(i).copied().unwrap_or(0) as i32)));
                }
            }
        }
        None
    }

    pub(super) fn log_position_drift(&self, old_ps: &[LivePosition], new_ps: &[LivePosition]) {
        let mut syms: Vec<&str> = new_ps.iter().map(|p| p.symbol.as_str()).collect();
        for q in old_ps {
            if !syms.contains(&q.symbol.as_str()) {
                syms.push(&q.symbol);
            }
        }
        let signed = |ps: &[LivePosition], s: &str| {
            ps.iter()
                .find(|p| p.symbol == s)
                .map(|p| if p.side == "long" { p.qty } else { -p.qty })
                .unwrap_or(0.0)
        };
        for s in syms {
            let (o, n) = (signed(old_ps, s), signed(new_ps, s));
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

    pub(crate) fn publish_live(&self, source: &'static str) {
        // Read connectivity/error state before acquiring `self.live.write()`
        // so lock order stays strictly acyclic: `live -> {reconcile, empty_pos_streak, ws_legs, snapshot}`.
        let (ws_healthy, degraded) = {
            let st = self.ws_state.lock().unwrap_or_else(|e| e.into_inner());
            (st.is_healthy(), st.degraded)
        };
        let error = self
            .last_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let ok = self.rest_ok.load(Ordering::SeqCst) || ws_healthy;
        let status = live_status(ok, error.is_some()).to_string();
        let latency_ms = self.latency_ms();
        let check_drift = !self.reconcile.in_grace(&self.account_id);
        let (live, old_positions) = {
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(Ordering::Acquire) {
                return;
            }
            let snap = self
                .snapshot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let old_positions = if check_drift {
                map.get(&self.account_id).map(|old| old.positions.clone())
            } else {
                None
            };
            let live = AccountLive {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                wallet_key: Some(self.address.to_lowercase()),
                status,
                latency_ms,
                equity_usd: snap.equity_usd,
                available_usd: Some(snap.available_usd),
                pnl_usd: Some(snap.pnl_usd),
                currency: "USDC".to_string(),
                positions: snap.positions,
                source: source.to_string(),
                degraded,
                error,
                ts: now_ms(),
            };
            map.insert(self.account_id.clone(), live.clone());
            (live, old_positions)
        };
        // D10 §6: flag drift bigger than one step (snapshot wins; log
        // only, never block or retry). Logged outside `self.live.write()`.
        if let Some(old_ps) = old_positions {
            self.log_position_drift(&old_ps, &live.positions);
        }
        self.bus.publish(AppEvent::AccountLive(live));
    }

    /// Patch ONLY connectivity/status/degraded/error/source/latency_ms/ts in-place
    /// on `self.live` without overwriting fill-derived `entry.positions`.
    pub(crate) fn patch_live_status(&self, source: Option<&'static str>) {
        if !self.base.patch_live_status_in_place(source) {
            self.publish_live(source.unwrap_or("rest"));
        }
    }

    /// Signal the private WS loop to close its current socket and reconnect immediately.
    pub(crate) fn trigger_ws_reconnect_hl(&self) {
        let notify = self
            .ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reconnect_notify();
        notify.notify_one();
    }

    /// REST state changed: record it and republish (error path patches in-place
    /// so fill-derived `live.positions` are never clobbered).
    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        crate::venues::common::record_rest_state(&self.rest_ok, &self.last_rest_rtt, ok, rtt);
        if !ok {
            self.patch_live_status(None);
            return;
        }
        self.publish_live("rest");
    }

    fn check_cool(&self) -> crate::core::error::VenueResult<()> {
        self.cool_down.check("Hyperliquid")
    }

    fn record_info_status(&self, status: reqwest::StatusCode) {
        let code = status.as_u16();
        if code == 418 || code == 429 {
            self.cool_down.note(Some(code as i64), 120);
        }
    }

    /// One REST read of clearinghouseState for one dex (`None` = mainnet
    /// perp, `Some("io")` = Entropy).
    async fn fetch_clearinghouse(&self, dex: Option<&str>) -> Result<Snapshot, String> {
        self.check_cool().map_err(|e| e.to_string())?;
        let mut body = serde_json::json!({
            "type": "clearinghouseState",
            "user": self.address,
        });
        if let Some(dex) = dex {
            body["dex"] = Value::String(dex.to_string());
        }
        let resp = crate::net::send_read(|| self.http().post(HL_INFO_URL).json(&body))
            .await
            .map_err(|e| format!("Hyperliquid 账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            self.record_info_status(resp.status());
            return Err(format!("Hyperliquid 账户接口返回 HTTP {}", resp.status()));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("账户响应解析失败：{e}"))?;
        try_parse_clearinghouse_state(&v)
    }

    /// One REST read of spotClearinghouseState (mainnet only; the dex
    /// variant has no spot side). Returns the raw balance rows.
    async fn fetch_spot_state(&self) -> Result<Vec<SpotBalance>, String> {
        self.check_cool().map_err(|e| e.to_string())?;
        let body = serde_json::json!({ "type": "spotClearinghouseState", "user": self.address });
        let resp = crate::net::send_read(|| self.http().post(HL_INFO_URL).json(&body))
            .await
            .map_err(|e| format!("Hyperliquid 现货账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            self.record_info_status(resp.status());
            return Err(format!(
                "hyperliquid spot info returned HTTP {}",
                resp.status()
            ));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("现货账户响应解析失败：{e}"))?;
        Ok(parse_spot_balances(&v))
    }

    /// Opportunistically fetch `userAbstraction` (cached 5 min per wallet).
    /// Non-fatal: falls back to cached value (default `true` = unified) on error.
    async fn fetch_is_unified_account(&self) -> bool {
        let addr_key = self.address.to_lowercase();
        if let Some((fetched_at, unified)) = user_abstraction_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&addr_key)
            .copied()
        {
            if fetched_at.elapsed() < USER_ABSTRACTION_TTL {
                return unified;
            }
        }
        let body = serde_json::json!({ "type": "userAbstraction", "user": self.address });
        let unified = match crate::net::send_read(|| self.http().post(HL_INFO_URL).json(&body)).await
        {
            Ok(resp) if resp.status().is_success() => match resp.json::<Value>().await {
                Ok(v) => parse_is_unified_account(&v),
                Err(_) => return cached_is_unified_account(&addr_key),
            },
            _ => return cached_is_unified_account(&addr_key),
        };
        {
            let mut cache = crate::core::util::lock_recover(user_abstraction_cache());
            cache.insert(addr_key, (Instant::now(), unified));
            prune_timed_cache(&mut cache, USER_ABSTRACTION_TTL, |(t, _)| *t);
        }
        unified
    }

    /// Full account read: mainnet perp + Entropy (dex "io") + spot, all
    /// aggregated into one unified snapshot for this master wallet. The
    /// mainnet leg is required; the io and spot legs only warn on failure
    /// (an unused io sub-account or a missing spot pool must not hide the
    /// main account). Because both the Hyperliquid and the Entropy
    /// adapters run this same aggregation, the two sides always show the
    /// same available balance and positions.
    /// Fetch all legs without mutating `self.ws_legs`: callers must gate leg
    /// updates behind `reconcile.accept_snapshot(..., effective_ts)` so stale
    /// REST or shared-cache snapshots can never poison subsequent WS merges.
    async fn fetch_account_state_raw(
        &self,
        force: bool,
        started: Instant,
    ) -> Result<FetchedAccountState, String> {
        let addr_key = self.address.to_lowercase();
        if !force {
            if let Some(hit) = wallet_snap_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&addr_key)
                .filter(|c| c.fetched_at.elapsed() < WALLET_SNAP_CACHE_TTL)
                .cloned()
            {
                return Ok(FetchedAccountState {
                    merged: hit.merged,
                    main: hit.main,
                    io: hit.io,
                    spot: hit.spot,
                    effective_ts: hit.fetched_at.min(started),
                });
            }
        }
        let lock = wallet_fetch_lock(&addr_key);
        let _guard = lock.lock().await;
        if !force {
            if let Some(hit) = wallet_snap_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&addr_key)
                .filter(|c| c.fetched_at.elapsed() < WALLET_SNAP_CACHE_TTL)
                .cloned()
            {
                return Ok(FetchedAccountState {
                    merged: hit.merged,
                    main: hit.main,
                    io: hit.io,
                    spot: hit.spot,
                    effective_ts: hit.fetched_at.min(started),
                });
            }
        }
        let (main, io, spot, is_unified) = tokio::join!(
            self.fetch_clearinghouse(None),
            self.fetch_clearinghouse(Some("io")),
            self.fetch_spot_state(),
            self.fetch_is_unified_account(),
        );
        let main_snap = main?;
        let mut snap = main_snap.clone();
        let io_ok = io.as_ref().ok().cloned();
        let spot_ok = spot.as_ref().ok().cloned();
        match io {
            Ok(io_snap) => snap = merge_perp(snap, io_snap),
            Err(e) => {
                // Fail closed when this adapter owns `dex = Some("io")` (Entropy) or
                // during an authoritative forced fetch so stale/empty `io` cache can
                // never be mistaken for live zero positions.
                if self.dex.is_some() || force {
                    return Err(format!("子账户(io)读取失败：{e}"));
                }
                let cached_io = self
                    .ws_legs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .io
                    .clone();
                if let Some(cached_io) = cached_io {
                    snap = merge_perp(snap, cached_io);
                }
                self.log(
                    "warn",
                    format!(
                        "[REST] {} 子账户(io)读取失败，保留缓存仓位：{e}",
                        self.account_tag()
                    ),
                );
            }
        }
        match spot {
            Ok(spot) => {
                // No book is subscribed any more, so spot holdings are
                // valued at their entry notional (unrealised PnL 0) until
                // a live mark exists.
                snap = merge_spot(snap, &spot, is_unified, &|_| None);
            }
            Err(e) => {
                // Preserve cached `spot` leg on transient error so unified USDC / spot
                // balances never vanish; do not mutate `ws_legs` before `accept_snapshot`.
                let cached_spot = self
                    .ws_legs
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .spot
                    .clone();
                if let Some(cached_spot) = cached_spot {
                    snap = merge_spot(snap, &cached_spot, is_unified, &|_| None);
                }
                self.log(
                    "warn",
                    format!(
                        "[REST] {} 现货账户读取失败，保留缓存现货余额：{e}",
                        self.account_tag()
                    ),
                );
            }
        }
        // Never poison the shared wallet cache with a partial snapshot when the
        // `io` (Entropy) or `spot` leg failed to load.
        if io_ok.is_some() && spot_ok.is_some() {
            let mut cache = crate::core::util::lock_recover(wallet_snap_cache());
            cache.insert(
                addr_key,
                CachedWalletState {
                    fetched_at: started,
                    main: main_snap.clone(),
                    io: io_ok.clone(),
                    spot: spot_ok.clone(),
                    merged: snap.clone(),
                },
            );
            prune_timed_cache(&mut cache, WALLET_SNAP_CACHE_TTL, |s| s.fetched_at);
        }
        Ok(FetchedAccountState {
            merged: snap,
            main: main_snap,
            io: io_ok,
            spot: spot_ok,
            effective_ts: started,
        })
    }

    pub(crate) async fn fetch_account_state_with_force(
        &self,
        force: bool,
    ) -> Result<Snapshot, String> {
        self.fetch_account_state_raw(force, Instant::now())
            .await
            .map(|f| f.merged)
    }

    pub(crate) async fn poll_account_force(&self) {
        self.poll_account_inner(true).await;
    }

    fn apply_fetched_account_state(
        &self,
        fetched: FetchedAccountState,
        force: bool,
        started: Instant,
    ) -> bool {
        // Post-await grace recheck: if a fill landed while this REST
        // request was in flight, never overwrite the fresh post-fill live state.
        if !force && self.reconcile.in_grace(&self.account_id) {
            return false;
        }
        let rtt = started.elapsed();
        let degraded = self
            .ws_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .degraded;
        let mut snap = fetched.merged;
        let (live, old_positions, check_drift) = {
            let mut map = crate::core::util::write_recover(&self.live);
            if !self.running.load(Ordering::Acquire) {
                return false;
            }
            if !self
                .reconcile
                .accept_snapshot(&self.account_id, fetched.effective_ts)
            {
                drop(map);
                crate::venues::common::record_rest_state(
                    &self.rest_ok,
                    &self.last_rest_rtt,
                    true,
                    Some(rtt),
                );
                return false;
            }
            let (prev_positions, prev_pnl) = {
                let prev = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                (prev.positions.clone(), prev.pnl_usd)
            };
            let old_positions = map.get(&self.account_id).map(|l| l.positions.clone());
            let live_is_empty = old_positions
                .as_ref()
                .map(|ps| ps.is_empty())
                .unwrap_or(false);
            let (check_drift, held_sticky) = {
                let held_sticky = self.apply_flash0_and_schedule_repoll(
                    &prev_positions,
                    prev_pnl,
                    &mut snap.positions,
                    &mut snap.pnl_usd,
                    live_is_empty,
                    force,
                );
                (!self.reconcile.in_grace(&self.account_id), held_sticky)
            };
            let live = AccountLive {
                account_id: self.account_id.clone(),
                adapter_id: self.id.clone(),
                wallet_key: Some(self.address.to_lowercase()),
                status: live_status(true, false).to_string(),
                latency_ms: Some(rtt.as_millis() as u64),
                equity_usd: snap.equity_usd,
                available_usd: Some(snap.available_usd),
                pnl_usd: Some(snap.pnl_usd),
                currency: "USDC".to_string(),
                positions: snap.positions.clone(),
                source: "rest".to_string(),
                degraded,
                error: None,
                ts: now_ms(),
            };
            map.insert(self.account_id.clone(), live.clone());
            // P2: update `ws_legs` and `snapshot` under `self.live.write()` (strict
            // acyclic lock order `live -> {reconcile, empty_pos_streak, ws_legs, snapshot}`)
            // so a newer WS snapshot can never be overwritten post-lock by stale REST state.
            // When `held_sticky` is true (transient empty REST poll held back), leave
            // `ws_legs` untouched so leg timestamps do not advance and a subsequent WS
            // `clearinghouseState` frame for the other dex cannot wipe the held position.
            if !held_sticky {
                let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
                let main_margin = fetched.main.margin_used_usd;
                let effective_io_margin = fetched
                    .io
                    .as_ref()
                    .or(legs.io.as_ref())
                    .map(|s| s.margin_used_usd)
                    .unwrap_or(0.0);
                legs.main = Some(fetched.main);
                legs.main_at = Some(fetched.effective_ts);
                if let Some(io_snap) = fetched.io {
                    legs.io = Some(io_snap);
                    legs.io_at = Some(fetched.effective_ts);
                } else {
                    legs.io.get_or_insert_with(Snapshot::default);
                }
                if let Some(rows) = fetched.spot {
                    legs.spot = Some(rows);
                    legs.spot_perp_margin_at_fetch = Some((main_margin + effective_io_margin).max(0.0));
                }
            }
            *self.snapshot.lock().unwrap_or_else(|e| e.into_inner()) = snap.clone();
            *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            (live, old_positions, check_drift)
        };
        crate::venues::common::record_rest_state(
            &self.rest_ok,
            &self.last_rest_rtt,
            true,
            Some(rtt),
        );
        // D10 §5: stamp snapshot receipt with effective snapshot time so fills
        // executed while the REST poll was in flight are never dropped.
        self.orders
            .note_snapshot(&self.account_id, fetched.effective_ts);
        if check_drift {
            if let Some(old_ps) = old_positions {
                self.log_position_drift(&old_ps, &snap.positions);
            }
        }
        self.bus.publish(AppEvent::AccountLive(live));
        true
    }

    async fn poll_account_inner(&self, force: bool) {
        // Post-fill grace (spec §3): a regular poll landing inside the window
        // would return a pre-fill snapshot and overwrite the fresh local
        // estimate — skip unless `force == true` (WS reconnect baseline, C6).
        if !force && self.reconcile.in_grace(&self.account_id) {
            return;
        }
        if self.check_cool().is_err() {
            return;
        }
        let backoff_key = format!("{}:{}", self.id, self.account_id);
        if !force && !crate::venues::common::rest_poll_backoff_allows(&backoff_key) {
            return;
        }
        *self.last_poll.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        let started = Instant::now();
        let res = self.fetch_account_state_raw(force, started).await;
        if !self.running.load(Ordering::Acquire) {
            return;
        }
        match res {
            Ok(fetched) => {
                crate::venues::common::rest_poll_record_ok(&backoff_key);
                self.apply_fetched_account_state(fetched, force, started);
            }
            Err(e) => {
                if let Some(suffix) =
                    crate::venues::common::rest_poll_record_err(&backoff_key, &e)
                {
                    self.log(
                        "error",
                        format!("[REST] {} 账户轮询失败：{e}{suffix}", self.account_tag()),
                    );
                }
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(e);
                self.set_rest(false, None);
            }
        }
    }

    /// Unified REST reconciliation loop (`reconcile/`):
    /// - Healthy WS → every 20s reconcile balances + positions + open orders + unresolved orders.
    /// - Degraded WS → 1s takeover for balances/positions + open orders every 5 ticks (~5s).
    pub(crate) async fn rest_loop(&self) {
        crate::reconcile::run_account_reconcile_loop(
            crate::reconcile::AccountReconcileLoop::from_base(&self.base, POLL_INTERVAL),
            || self.ws_healthy(),
            |force| self.poll_account_inner(force),
            || async {
                let _ = crate::reconcile::sync_open_orders_for_adapter(
                    self,
                    &self.orders,
                    Some(self.sync.as_ref()),
                    &self.bus,
                    &self.account_id,
                )
                .await;
            },
        )
        .await;
    }

    /// Non-blocking `extraAgents` expiry preflight on `connect()`.
    pub(crate) fn spawn_agent_expiry_preflight(&self) {
        let Some(agent_addr) = self.agent_address.clone() else {
            return;
        };
        let http = self.http();
        let bus = self.bus.clone();
        let address = self.address.clone();
        let adapter_name = self.name().to_string();
        tokio::spawn(async move {
            let body = serde_json::json!({
                "type": "extraAgents",
                "user": address,
            });
            if let Ok(resp) = crate::net::send_read(|| http.post(HL_INFO_URL).json(&body)).await {
                if resp.status().is_success() {
                    if let Ok(v) = resp.json::<Value>().await {
                        if let Some(warn_msg) =
                            check_extra_agents_expiry(&v, &agent_addr, now_ms())
                        {
                            bus.log("warn", "账户", format!("[REST] {adapter_name} {warn_msg}"));
                        }
                    }
                }
            }
        });
    }

    /// One `/info` read (read-only: retry-once via `send_read`).
    pub(crate) async fn post_info(&self, body: Value) -> Result<Value, VenueError> {
        self.check_cool()?;
        let resp = crate::net::send_read(|| self.http().post(HL_INFO_URL).json(&body))
            .await
            .map_err(|e| VenueError::transport(format!("Hyperliquid 查询失败：{e}")))?;
        if !resp.status().is_success() {
            let status = resp.status();
            self.record_info_status(status);
            let code = status.as_u16();
            if code == 418 || code == 429 {
                return Err(VenueError::RateLimited {
                    code: Some(code as i64),
                    msg: format!("Hyperliquid 查询触发限流（HTTP {code}）"),
                });
            }
            return Err(VenueError::transport(format!(
                "Hyperliquid 查询返回 HTTP {status}"
            )));
        }
        resp.json()
            .await
            .map_err(|e| VenueError::transport(format!("Hyperliquid 响应解析失败：{e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::reconcile::ReconcileState;
    use std::collections::HashMap;
    use std::sync::{Arc, RwLock};

    #[test]
    fn merge_perp_adds_two_dex_snapshots() {
        let main = Snapshot {
            equity_usd: 1000.0,
            available_usd: 800.0,
            margin_used_usd: 200.0,
            pnl_usd: 10.0,
            positions: vec![LivePosition {
                symbol: "BTC".to_string(),
                side: "long".to_string(),
                qty: 0.1,
                entry_price: 58000.0,
                mark_price: 58100.0,
                unrealized_pnl: 10.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
                cum_funding_usd: None,
            }],
        };
        let io = Snapshot {
            equity_usd: 200.0,
            available_usd: 150.0,
            margin_used_usd: 50.0,
            pnl_usd: -5.0,
            positions: vec![LivePosition {
                symbol: "io:NVDA".to_string(),
                side: "short".to_string(),
                qty: 2.0,
                entry_price: 143.0,
                mark_price: 140.0,
                unrealized_pnl: 6.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
                cum_funding_usd: None,
            }],
        };
        let merged = merge_perp(main, io);
        assert!((merged.equity_usd - 1200.0).abs() < 1e-9);
        assert!((merged.available_usd - 950.0).abs() < 1e-9);
        assert!((merged.pnl_usd - 5.0).abs() < 1e-9);
        assert_eq!(merged.positions.len(), 2);
    }

    #[test]
    fn spot_merge_adds_usdc_and_valued_holdings_to_unified_equity() {
        let perp = Snapshot {
            equity_usd: 0.0,
            available_usd: 0.0,
            margin_used_usd: 0.0,
            pnl_usd: 0.0,
            positions: vec![],
        };
        let spot = vec![
            SpotBalance {
                coin: "USDC".to_string(),
                total: 100.0,
                hold: 5.0,
                entry_ntl: 0.0,
            },
            SpotBalance {
                coin: "BTC".to_string(),
                total: 0.1,
                hold: 0.0,
                entry_ntl: 6000.0,
            },
        ];
        let mark = |coin: &str| if coin == "BTC" { Some(65000.0) } else { None };
        let merged = merge_spot(perp, &spot, true, &mark);
        assert!((merged.equity_usd - 6600.0).abs() < 1e-6);
        assert!((merged.available_usd - 95.0).abs() < 1e-6);
        assert!((merged.pnl_usd - 500.0).abs() < 1e-6);
        assert_eq!(merged.positions.len(), 1);
        assert_eq!(merged.positions[0].symbol, "BTC (spot)");
        assert!((merged.positions[0].entry_price - 60000.0).abs() < 1e-6);
        assert!((merged.positions[0].mark_price - 65000.0).abs() < 1e-6);
    }

    #[test]
    fn spot_merge_does_not_double_count_unified_perp_margin() {
        // Real unified-account case: io isolated margin ($18.10) with -$0.03 uPnL
        // (accountValue = $18.07, totalMarginUsed = $18.10) + free spot $1.48.
        let perp = Snapshot {
            equity_usd: 18.07,
            available_usd: 0.0,
            margin_used_usd: 18.10,
            pnl_usd: -0.03,
            positions: vec![],
        };
        let spot = vec![SpotBalance {
            coin: "USDC".to_string(),
            total: 19.58,
            hold: 18.10,
            entry_ntl: 0.0,
        }];
        let merged = merge_spot(perp, &spot, true, &|_| None);
        assert!((merged.equity_usd - 19.55).abs() < 1e-6);
        assert!((merged.available_usd - 1.48).abs() < 1e-6);

        // I3 counterexample: $50 spot limit-order hold + $18 io margin with +$100 uPnL
        // (perp equity = 118, margin_used = 18, spot total = 100, spot hold = 68).
        // Exact equity = 118 + (100 - 18) = 200; free = 32.
        let perp2 = Snapshot {
            equity_usd: 118.0,
            available_usd: 0.0,
            margin_used_usd: 18.0,
            pnl_usd: 100.0,
            positions: vec![],
        };
        let spot2 = vec![SpotBalance {
            coin: "USDC".to_string(),
            total: 100.0,
            hold: 68.0,
            entry_ntl: 0.0,
        }];
        let merged2 = merge_spot(perp2, &spot2, true, &|_| None);
        assert!((merged2.equity_usd - 200.0).abs() < 1e-6);
        assert!((merged2.available_usd - 32.0).abs() < 1e-6);
    }

    #[test]
    fn spot_merge_standard_vs_unified_mode() {
        assert!(!parse_is_unified_account(&serde_json::json!("disabled")));
        assert!(parse_is_unified_account(&serde_json::json!("unifiedAccount")));
        assert!(parse_is_unified_account(&serde_json::json!("portfolioMargin")));
        assert!(parse_is_unified_account(&serde_json::Value::Null));

        let perp = Snapshot {
            equity_usd: 500.0,
            available_usd: 200.0,
            margin_used_usd: 300.0,
            pnl_usd: 0.0,
            positions: vec![],
        };
        let spot = vec![SpotBalance {
            coin: "USDC".to_string(),
            total: 1000.0,
            hold: 300.0,
            entry_ntl: 0.0,
        }];

        // Standard mode (`is_unified_account = false`): adds full b.total (no hold deduction).
        let std_merged = merge_spot(perp.clone(), &spot, false, &|_| None);
        assert!((std_merged.equity_usd - 1500.0).abs() < 1e-6);
        assert!((std_merged.available_usd - 900.0).abs() < 1e-6);

        // Unified mode (`is_unified_account = true`): deducts b.hold.min(perp_margin).
        let uni_merged = merge_spot(perp, &spot, true, &|_| None);
        assert!((uni_merged.equity_usd - 1200.0).abs() < 1e-6);
        assert!((uni_merged.available_usd - 900.0).abs() < 1e-6);
    }

    #[test]
    fn spot_merge_without_mark_falls_back_to_entry_notional() {
        let perp = Snapshot::default();
        let spot = vec![SpotBalance {
            coin: "SOL".to_string(),
            total: 2.0,
            hold: 0.0,
            entry_ntl: 300.0,
        }];
        let merged = merge_spot(perp, &spot, true, &|_| None);
        assert!((merged.equity_usd - 300.0).abs() < 1e-6);
        assert!((merged.pnl_usd - 0.0).abs() < 1e-6);
    }

    #[test]
    fn spot_merge_skips_invalid_and_overflowing_balances() {
        let perp = Snapshot::default();
        let spot = vec![
            SpotBalance {
                coin: "NEG".to_string(),
                total: -1.0,
                hold: 0.0,
                entry_ntl: 100.0,
            },
            SpotBalance {
                coin: "NAN".to_string(),
                total: f64::NAN,
                hold: 0.0,
                entry_ntl: 100.0,
            },
            SpotBalance {
                coin: "SUB".to_string(),
                total: 1e-320,
                hold: 0.0,
                entry_ntl: 1.0,
            },
            SpotBalance {
                coin: "INF_ENTRY".to_string(),
                total: 1.0,
                hold: 0.0,
                entry_ntl: f64::INFINITY,
            },
            SpotBalance {
                coin: "OK".to_string(),
                total: 2.0,
                hold: 0.0,
                entry_ntl: 200.0,
            },
        ];
        let merged = merge_spot(perp, &spot, true, &|coin| {
            if coin == "OK" {
                Some(f64::INFINITY)
            } else {
                None
            }
        });
        assert!(merged.equity_usd.is_finite());
        assert!(merged.pnl_usd.is_finite());
        assert_eq!(merged.positions.len(), 1);
        assert_eq!(merged.positions[0].symbol, "OK (spot)");
        assert!((merged.equity_usd - 200.0).abs() < 1e-6);
        assert!((merged.pnl_usd - 0.0).abs() < 1e-6);
    }

    /// D8: the wallet key is the lowercased address, so the same
    /// wallet saved with different cases dedupes to one entry.
    #[test]
    fn publish_live_lowercases_the_wallet_key() {
        let live = Arc::new(RwLock::new(HashMap::new()));
        let adapter = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-1".to_string(), EventBus::new(16), live.clone(), Arc::new(crate::store::orders::OrderStore::new()), Arc::new(ReconcileState::new())),
            None,
            "0xAbC123".to_string(),
            None,
            Arc::new(crate::market::sync::SyncManager::new()),
        );
        adapter.running.store(true, Ordering::SeqCst);
        adapter.publish_live("rest");
        assert_eq!(
            live.read()
                .unwrap()
                .get("acc-1")
                .unwrap()
                .wallet_key
                .as_deref(),
            Some("0xabc123")
        );
    }

    #[test]
    fn flash0_stickiness_requires_two_consecutive_empty_snapshots() {
        let prev = vec![LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty: 0.1,
            entry_price: 90000.0,
            mark_price: 90000.0,
            unrealized_pnl: 0.0,
            liquidation_price: None,
            margin_used: None,
            is_isolated: None,
            leverage: None,
            cum_funding_usd: None,
        }];
        let mut streak = 0u8;
        let mut snap1 = Snapshot::default();
        crate::venues::common::apply_flash0_stickiness(&prev, &mut snap1.positions, &mut streak, false, false);
        assert_eq!(streak, 1);
        assert_eq!(snap1.positions.len(), 1, "first empty poll must keep previous positions");

        let mut snap2 = Snapshot::default();
        crate::venues::common::apply_flash0_stickiness(&snap1.positions, &mut snap2.positions, &mut streak, false, false);
        assert_eq!(streak, 2);
        assert!(snap2.positions.is_empty(), "second consecutive empty poll clears positions");

        // C5: when local `AccountLive` is already flat (intentional close),
        // single empty REST snapshot confirms flat immediately without resurrecting.
        let mut streak3 = 0u8;
        let mut snap3 = Snapshot::default();
        crate::venues::common::apply_flash0_stickiness(&prev, &mut snap3.positions, &mut streak3, true, false);
        assert_eq!(streak3, 0);
        assert!(snap3.positions.is_empty(), "intentional close must not be resurrected by flash-0");

        // Forced baseline sync must reset streak and accept empty positions immediately.
        let mut streak4 = 1u8;
        let mut snap4 = Snapshot::default();
        crate::venues::common::apply_flash0_stickiness(&prev, &mut snap4.positions, &mut streak4, false, true);
        assert_eq!(streak4, 0);
        assert!(snap4.positions.is_empty(), "force=true must bypass flash-0 stickiness");
    }

    #[test]
    fn extra_agents_expiry_warns_on_expired_or_expiring_soon() {
        let now = 1_700_000_000_000i64;
        let agents = serde_json::json!([
            {"address": "0xAAA", "validUntil": now - 1000},
            {"address": "0xBBB", "validUntil": now + 6 * 3600 * 1000},
            {"address": "0xCCC", "validUntil": now + 7 * 24 * 3600 * 1000}
        ]);
        let expired = check_extra_agents_expiry(&agents, "0xaaa", now).unwrap();
        assert!(expired.contains("已过期"));
        let soon = check_extra_agents_expiry(&agents, "0xbbb", now).unwrap();
        assert!(soon.contains("过期"));
        assert!(check_extra_agents_expiry(&agents, "0xccc", now).is_none());
    }

    #[test]
    fn try_parse_clearinghouse_rejects_non_finite_or_malformed_szi() {
        for bad_szi in [
            serde_json::json!("NaN"),
            serde_json::json!("Infinity"),
            serde_json::json!("1,000"),
            serde_json::Value::Null,
        ] {
            let v = serde_json::json!({
                "marginSummary": {"accountValue": "1000", "totalMarginUsed": "100"},
                "withdrawable": "900",
                "assetPositions": [
                    {"position": {"coin": "BTC", "szi": bad_szi, "entryPx": "90000", "positionValue": "9000", "unrealizedPnl": "0"}}
                ]
            });
            assert!(
                try_parse_clearinghouse_state(&v).is_err(),
                "bad szi must return Err instead of silently dropping live position"
            );
        }
    }

    #[tokio::test]
    async fn rejected_snapshot_leaves_live_positions_and_ws_legs_untouched() {
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let reconcile = sync.reconcile_state();
        let orders = Arc::new(crate::store::orders::OrderStore::new());
        let addr = "0x000000000000000000000000000000000000cafe";
        let adapter = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-hl-stale".to_string(), EventBus::new(16), live.clone(), orders, reconcile.clone()),
            None,
            addr.to_string(),
            None,
            sync.clone(),
        );

        let fresh_pos = LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty: 0.5,
            entry_price: 90000.0,
            mark_price: 91000.0,
            unrealized_pnl: 500.0,
            liquidation_price: None,
            margin_used: None,
            is_isolated: Some(false),
            leverage: Some(10.0),
            cum_funding_usd: None,
        };
        let ws_main = Snapshot {
            equity_usd: 15000.0,
            available_usd: 8000.0,
            margin_used_usd: 4500.0,
            pnl_usd: 500.0,
            positions: vec![fresh_pos.clone()],
        };
        {
            let mut legs = adapter.ws_legs.lock().unwrap();
            legs.main = Some(ws_main.clone());
        }
        // Keep `self.snapshot` stale (empty) while `self.live` has the fresh fill-derived position.
        live.write().unwrap().insert(
            "acc-hl-stale".to_string(),
            AccountLive {
                account_id: "acc-hl-stale".to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: Some(addr.to_string()),
                status: "connected".to_string(),
                latency_ms: None,
                equity_usd: 15000.0,
                available_usd: Some(8000.0),
                pnl_usd: Some(500.0),
                currency: "USDC".to_string(),
                positions: vec![fresh_pos],
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: now_ms(),
            },
        );

        // Seed shared wallet cache with an older stale snapshot and verify cache hit
        // does not mutate `ws_legs` and computes `effective_ts = hit.fetched_at.min(started)`.
        let stale_ts = Instant::now();
        let ws_ts = stale_ts + Duration::from_millis(50);
        reconcile.note_ws_position_snapshot("acc-hl-stale", ws_ts);

        let stale_snap = Snapshot {
            equity_usd: 10000.0,
            available_usd: 10000.0,
            margin_used_usd: 0.0,
            pnl_usd: 0.0,
            positions: vec![],
        };
        wallet_snap_cache().lock().unwrap().insert(
            addr.to_string(),
            CachedWalletState {
                fetched_at: stale_ts,
                main: stale_snap.clone(),
                io: Some(Snapshot::default()),
                spot: Some(vec![]),
                merged: stale_snap.clone(),
            },
        );

        let started = ws_ts + Duration::from_millis(10);
        let fetched = adapter
            .fetch_account_state_raw(false, started)
            .await
            .expect("cache hit");
        assert_eq!(fetched.effective_ts, stale_ts);
        // `fetch_account_state_raw` must not have touched `ws_legs`.
        assert_eq!(
            adapter.ws_legs.lock().unwrap().main.as_ref().unwrap().positions.len(),
            1
        );

        adapter.running.store(true, Ordering::SeqCst);
        // Applying the rejected snapshot must record REST liveness/RTT without overwriting
        // `live.positions` or `ws_legs`.
        assert!(!adapter.apply_fetched_account_state(fetched, false, started));
        assert!(adapter.rest_ok.load(Ordering::SeqCst));
        assert!(adapter.last_rest_rtt.lock().unwrap().is_some());
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-hl-stale").unwrap();
            assert_eq!(entry.positions.len(), 1);
            assert_eq!(entry.positions[0].symbol, "BTC");
            assert!((entry.positions[0].qty - 0.5).abs() < 1e-12);
        }
        {
            let legs = adapter.ws_legs.lock().unwrap();
            let main = legs.main.as_ref().unwrap();
            assert_eq!(main.positions.len(), 1);
            assert!((main.positions[0].qty - 0.5).abs() < 1e-12);
        }
        wallet_snap_cache().lock().unwrap().remove(addr);
    }

    #[test]
    fn set_rest_error_and_ws_degraded_preserve_fill_derived_live_positions() {
        use crate::venues::common::AccountWsLifecycle as _;
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let adapter = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-hl-patch".to_string(), EventBus::new(16), live.clone(), Arc::new(crate::store::orders::OrderStore::new()), sync.reconcile_state()),
            None,
            "0x000000000000000000000000000000000000beef".to_string(),
            None,
            sync,
        );
        adapter.running.store(true, Ordering::SeqCst);
        {
            let mut st = adapter.ws_state.lock().unwrap();
            st.on_connect(Instant::now());
            st.degraded = false;
        }
        live.write().unwrap().insert(
            "acc-hl-patch".to_string(),
            AccountLive {
                account_id: "acc-hl-patch".to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: Some("0x000000000000000000000000000000000000beef".to_string()),
                status: "connected".to_string(),
                latency_ms: Some(15),
                equity_usd: 10000.0,
                available_usd: Some(8000.0),
                pnl_usd: Some(100.0),
                currency: "USDC".to_string(),
                positions: vec![LivePosition {
                    symbol: "BTC".to_string(),
                    side: "long".to_string(),
                    qty: 0.25,
                    entry_price: 90000.0,
                    mark_price: 90400.0,
                    unrealized_pnl: 100.0,
                    liquidation_price: None,
                    margin_used: None,
                    is_isolated: Some(false),
                    leverage: Some(10.0),
                    cum_funding_usd: None,
                }],
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: now_ms(),
            },
        );
        // `adapter.snapshot` is empty, while `live` has a fill-derived BTC position.
        *adapter.last_error.lock().unwrap() = Some("timeout".to_string());
        adapter.set_rest(false, None);
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-hl-patch").unwrap();
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 0.25).abs() < 1e-12);
            assert_eq!(entry.error.as_deref(), Some("timeout"));
        }
        adapter.set_ws_degraded("WS 已断开");
        {
            let map = live.read().unwrap();
            let entry = map.get("acc-hl-patch").unwrap();
            assert!(entry.degraded);
            assert_eq!(entry.source, "rest");
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 0.25).abs() < 1e-12);
        }
    }

    #[test]
    fn held_sticky_skips_overwriting_ws_legs_and_timestamps() {
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let adapter = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-hl-sticky".to_string(), EventBus::new(16), live.clone(), Arc::new(crate::store::orders::OrderStore::new()), sync.reconcile_state()),
            None,
            "0x000000000000000000000000000000000000cafe".to_string(),
            None,
            sync,
        );
        adapter.running.store(true, Ordering::SeqCst);
        let btc_pos = LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty: 0.5,
            entry_price: 90000.0,
            mark_price: 90200.0,
            unrealized_pnl: 100.0,
            liquidation_price: None,
            margin_used: Some(4500.0),
            is_isolated: Some(false),
            leverage: Some(10.0),
            cum_funding_usd: None,
        };
        let io_pos = LivePosition {
            symbol: "io:NVDA".to_string(),
            side: "long".to_string(),
            qty: 1.0,
            entry_price: 120.0,
            mark_price: 125.0,
            unrealized_pnl: 5.0,
            liquidation_price: None,
            margin_used: Some(12.0),
            is_isolated: Some(true),
            leverage: Some(10.0),
            cum_funding_usd: None,
        };
        let prev_ts = Instant::now() - Duration::from_secs(5);
        *adapter.snapshot.lock().unwrap() = Snapshot {
            equity_usd: 10000.0,
            available_usd: 5488.0,
            margin_used_usd: 4512.0,
            pnl_usd: 105.0,
            positions: vec![btc_pos.clone(), io_pos.clone()],
        };
        {
            let mut legs = adapter.ws_legs.lock().unwrap();
            legs.main = Some(Snapshot {
                equity_usd: 9000.0,
                available_usd: 4500.0,
                margin_used_usd: 4500.0,
                pnl_usd: 100.0,
                positions: vec![btc_pos.clone()],
            });
            legs.main_at = Some(prev_ts);
            legs.io = Some(Snapshot {
                equity_usd: 1000.0,
                available_usd: 988.0,
                margin_used_usd: 12.0,
                pnl_usd: 5.0,
                positions: vec![io_pos.clone()],
            });
            legs.io_at = Some(prev_ts);
            legs.spot = Some(vec![SpotBalance {
                coin: "USDC".to_string(),
                total: 1000.0,
                hold: 0.0,
                entry_ntl: 0.0,
            }]);
            legs.spot_perp_margin_at_fetch = Some(4512.0);
        }
        live.write().unwrap().insert(
            "acc-hl-sticky".to_string(),
            AccountLive {
                account_id: "acc-hl-sticky".to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: Some("0x000000000000000000000000000000000000cafe".to_string()),
                status: "connected".to_string(),
                latency_ms: Some(10),
                equity_usd: 10000.0,
                available_usd: Some(5488.0),
                pnl_usd: Some(105.0),
                currency: "USDC".to_string(),
                positions: vec![btc_pos.clone(), io_pos.clone()],
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: now_ms(),
            },
        );
        let started = Instant::now();
        let empty_fetched = FetchedAccountState {
            merged: Snapshot::default(),
            main: Snapshot::default(),
            io: Some(Snapshot::default()),
            spot: Some(vec![]),
            effective_ts: started,
        };
        assert!(adapter.apply_fetched_account_state(empty_fetched, false, started));
        let legs = adapter.ws_legs.lock().unwrap();
        assert_eq!(legs.main_at, Some(prev_ts));
        assert_eq!(legs.io_at, Some(prev_ts));
        assert_eq!(legs.main.as_ref().unwrap().positions.len(), 1);
        assert_eq!(legs.io.as_ref().unwrap().positions.len(), 1);
        assert_eq!(legs.spot.as_ref().unwrap().len(), 1);
        assert_eq!(legs.spot_perp_margin_at_fetch, Some(4512.0));
        drop(legs);
        assert_eq!(adapter.snapshot.lock().unwrap().positions.len(), 2);
    }

    #[test]
    fn prune_timed_cache_evicts_expired_and_caps_at_max() {
        let mut map: HashMap<String, (Instant, bool)> = HashMap::new();
        let now = Instant::now();
        let expired = now.checked_sub(Duration::from_secs(600)).unwrap_or(now);
        // Below threshold: no pruning runs.
        for i in 0..10 {
            map.insert(format!("small_{i}"), (expired, false));
        }
        prune_timed_cache(&mut map, Duration::from_secs(300), |(t, _)| *t);
        assert_eq!(map.len(), 10);

        // Above threshold: expired entries are removed while fresh ones survive.
        map.clear();
        for i in 0..60 {
            map.insert(format!("expired_{i}"), (expired, false));
        }
        for i in 0..10 {
            map.insert(format!("fresh_{i}"), (now, true));
        }
        prune_timed_cache(&mut map, Duration::from_secs(300), |(t, _)| *t);
        assert_eq!(map.len(), 10);
        assert!(map.keys().all(|k| k.starts_with("fresh_")));

        // More fresh entries than GLOBAL_CACHE_MAX_ENTRIES: cap at 256, dropping oldest.
        map.clear();
        for i in 0..300 {
            let t = now
                .checked_sub(Duration::from_millis((300 - i) as u64))
                .unwrap_or(now);
            map.insert(format!("k_{i}"), (t, true));
        }
        prune_timed_cache(&mut map, Duration::from_secs(300), |(t, _)| *t);
        assert_eq!(map.len(), GLOBAL_CACHE_MAX_ENTRIES);
        assert!(map.contains_key("k_299"), "newest entry must be retained");
        assert!(!map.contains_key("k_0"), "oldest entry must be evicted");
    }

    #[test]
    fn prune_idle_wallet_fetch_locks_keeps_in_use_only() {
        let mut map: HashMap<String, Arc<tokio::sync::Mutex<()>>> = HashMap::new();
        for i in 0..70 {
            map.insert(format!("idle_{i}"), Arc::new(tokio::sync::Mutex::new(())));
        }
        let active_lock = Arc::new(tokio::sync::Mutex::new(()));
        map.insert("active".to_string(), Arc::clone(&active_lock));
        assert!(map.len() > GLOBAL_CACHE_PRUNE_THRESHOLD);
        prune_idle_wallet_fetch_locks(&mut map);
        assert_eq!(map.len(), 1);
        assert!(map.contains_key("active"));
        assert_eq!(Arc::strong_count(&active_lock), 2);
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{merge_perp, merge_spot, SpotBalance};
    use crate::venues::common::apply_flash0_stickiness;
    use crate::core::types::LivePosition;
    use crate::venues::hyperliquid::Snapshot;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn p_i3_hl_unified_equity_conservation(
            margin_1 in 0.0f64..5_000.0,
            margin_2 in 0.0f64..5_000.0,
            upnl_1 in -4_000.0f64..4_000.0,
            upnl_2 in -4_000.0f64..4_000.0,
            free_spot in 0.0f64..20_000.0,
        ) {
            let total_margin = margin_1 + margin_2;
            let spot_total = total_margin + free_spot;

            let p1 = Snapshot {
                equity_usd: margin_1 + upnl_1,
                available_usd: 0.0,
                margin_used_usd: margin_1,
                pnl_usd: upnl_1,
                positions: vec![],
            };
            let p2 = Snapshot {
                equity_usd: margin_2 + upnl_2,
                available_usd: 0.0,
                margin_used_usd: margin_2,
                pnl_usd: upnl_2,
                positions: vec![],
            };
            let spot = vec![SpotBalance {
                coin: "USDC".to_string(),
                total: spot_total,
                hold: total_margin,
                entry_ntl: 0.0,
            }];
            let merged = merge_spot(merge_perp(p1, p2), &spot, true, &|_| None);

            let expected_eq = spot_total + upnl_1 + upnl_2;
            prop_assert!(
                (merged.equity_usd - expected_eq).abs() < 1e-6,
                "got {}, expected {}",
                merged.equity_usd,
                expected_eq
            );
            prop_assert!((merged.available_usd - free_spot).abs() < 1e-6);

            let pure_spot = merge_spot(Snapshot::default(), &spot, true, &|_| None);
            prop_assert!((pure_spot.equity_usd - spot_total).abs() < 1e-6);
        }

        #[test]
        fn prop_flash0_never_resurrects_intentional_close(
            qty in 0.01f64..100.0,
            px in 1.0f64..100_000.0,
            live_is_empty in any::<bool>(),
        ) {
            let prev = vec![LivePosition {
                symbol: "BTC".to_string(),
                side: "long".to_string(),
                qty,
                entry_price: px,
                mark_price: px,
                unrealized_pnl: 0.0,
                liquidation_price: None,
                margin_used: None,
                is_isolated: None,
                leverage: None,
                cum_funding_usd: None,
            }];
            let mut streak = 0u8;
            let mut snap = Snapshot::default();
            apply_flash0_stickiness(&prev, &mut snap.positions, &mut streak, live_is_empty, false);
            if live_is_empty {
                prop_assert!(snap.positions.is_empty(), "C5: intentional close must stay flat");
                prop_assert_eq!(streak, 0);
            } else {
                prop_assert_eq!(snap.positions.len(), 1, "single REST glitch must keep open position");
                prop_assert_eq!(streak, 1);
            }
        }
    }
}

#[cfg(test)]
mod flash0_pnl_tests {
    use super::*;
    use crate::bus::EventBus;
    use crate::core::types::AccountLive;
    use crate::OrderStore;
    use std::sync::Arc;

    #[test]
    fn flash0_sticky_hold_preserves_prev_pnl() {
        let sync = Arc::new(crate::market::sync::SyncManager::new());
        let live = sync.live_map();
        let orders = Arc::new(OrderStore::new());
        let addr = "0x1111111111111111111111111111111111111111";
        let adapter = HyperliquidAdapter::new(
            crate::venues::common::VenueBase::new("hyperliquid", "acc-hl-pnl".to_string(), EventBus::new(16), live.clone(), orders, sync.reconcile_state()),
            None,
            addr.to_string(),
            None,
            sync,
        );
        let pos = LivePosition {
            symbol: "BTC".to_string(),
            side: "long".to_string(),
            qty: 0.5,
            entry_price: 60_000.0,
            mark_price: 61_000.0,
            unrealized_pnl: 500.0,
            liquidation_price: None,
            margin_used: Some(3_000.0),
            is_isolated: Some(false),
            leverage: Some(10.0),
            cum_funding_usd: None,
        };
        let prev_snap = Snapshot {
            equity_usd: 10_500.0,
            available_usd: 7_500.0,
            margin_used_usd: 3_000.0,
            pnl_usd: 500.0,
            positions: vec![pos.clone()],
        };
        *adapter.snapshot.lock().unwrap() = prev_snap.clone();
        live.write().unwrap().insert(
            "acc-hl-pnl".to_string(),
            AccountLive {
                account_id: "acc-hl-pnl".to_string(),
                adapter_id: "hyperliquid".to_string(),
                wallet_key: Some("0x1111111111111111111111111111111111111111".to_string()),
                status: "connected".to_string(),
                latency_ms: Some(10),
                equity_usd: 10_500.0,
                available_usd: Some(7_500.0),
                pnl_usd: Some(500.0),
                currency: "USDC".to_string(),
                positions: vec![pos],
                source: "rest".to_string(),
                degraded: false,
                error: None,
                ts: now_ms(),
            },
        );
        // Simulate transient empty REST poll with pnl_usd == 0.0.
        let mut snap = Snapshot {
            equity_usd: 10_000.0,
            available_usd: 10_000.0,
            margin_used_usd: 0.0,
            pnl_usd: 0.0,
            positions: vec![],
        };
        let (prev_positions, prev_pnl) = {
            let prev = adapter.snapshot.lock().unwrap();
            (prev.positions.clone(), prev.pnl_usd)
        };
        let live_is_empty = live
            .read()
            .unwrap()
            .get("acc-hl-pnl")
            .map(|l| l.positions.is_empty())
            .unwrap_or(false);
        let held_sticky = {
            let mut streak = adapter.empty_pos_streak.lock().unwrap();
            let held = crate::venues::common::apply_flash0_stickiness(
                &prev_positions,
                &mut snap.positions,
                &mut streak,
                live_is_empty,
                false,
            );
            if held {
                snap.pnl_usd = prev_pnl;
            }
            held
        };
        assert!(held_sticky, "first empty REST poll must hold sticky");
        assert_eq!(snap.positions.len(), 1);
        assert!(
            (snap.pnl_usd - 500.0).abs() < 1e-9,
            "prev_pnl must be preserved during flash-0 sticky hold, got {}",
            snap.pnl_usd
        );
    }
}
