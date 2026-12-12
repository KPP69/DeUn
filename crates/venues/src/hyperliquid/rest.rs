//! Hyperliquid / Entropy account REST reads and unified-account aggregation
//! (mainnet perp + Entropy `io` dex + spot).

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use deun_core::{LivePosition, PrivateVenue, VenueError};
use serde_json::Value;

use super::{HL_INFO_URL, HyperliquidAdapter, POLL_INTERVAL, Snapshot};
use crate::common::{emit_account_live, f64_from, now_ms, record_rest_state};

const WALLET_SNAP_CACHE_TTL: Duration = Duration::from_secs(3);
const HEALTHY_REST_CADENCE: Duration = Duration::from_secs(20);

#[derive(Clone)]
struct CachedWalletState {
    fetched_at: Instant,
    main: Snapshot,
    io: Option<Snapshot>,
    spot: Option<Vec<SpotBalance>>,
    merged: Snapshot,
}

static WALLET_SNAP_CACHE: OnceLock<Mutex<HashMap<String, CachedWalletState>>> = OnceLock::new();
static WALLET_FETCH_LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> =
    OnceLock::new();

fn wallet_snap_cache() -> &'static Mutex<HashMap<String, CachedWalletState>> {
    WALLET_SNAP_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn wallet_fetch_lock(addr_lower: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut map = WALLET_FETCH_LOCKS
        .get_or_init(|| Mutex::new(HashMap::new()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    Arc::clone(
        map.entry(addr_lower.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
    )
}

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

/// Merge spot balances into a perp snapshot without double-counting isolated
/// perp margin held in spot USDC under Hyperliquid Unified Account.
pub(crate) fn merge_spot(
    perp: Snapshot,
    spot: &[SpotBalance],
    mark: &dyn Fn(&str) -> Option<f64>,
) -> Snapshot {
    let mut snap = perp;
    let perp_margin = snap.margin_used_usd.max(0.0);
    let mut spot_pnl = 0.0;
    for b in spot {
        if b.coin == "USDC" {
            snap.equity_usd += (b.total - b.hold.min(perp_margin)).max(0.0);
            snap.available_usd += (b.total - b.hold).max(0.0);
            continue;
        }
        if b.total == 0.0 {
            continue;
        }
        let entry = b.entry_ntl / b.total;
        let mid = mark(&b.coin).unwrap_or(entry);
        let value = mid * b.total;
        let upnl = value - b.entry_ntl;
        spot_pnl += upnl;
        snap.equity_usd += value;
        snap.positions.push(LivePosition {
            symbol: format!("{} (spot)", b.coin),
            side: "long".to_string(),
            qty: b.total,
            entry_price: entry,
            mark_price: mid,
            unrealized_pnl: upnl,
        });
    }
    snap.pnl_usd += spot_pnl;
    snap
}

pub(crate) fn merge_perp(mut dst: Snapshot, src: Snapshot) -> Snapshot {
    dst.equity_usd += src.equity_usd;
    dst.available_usd += src.available_usd;
    dst.margin_used_usd += src.margin_used_usd;
    dst.pnl_usd += src.pnl_usd;
    dst.positions.extend(src.positions);
    dst
}

/// Inspect Hyperliquid `extraAgents` response for an API Agent address.
///
/// Only intended for API Agent mode (`agent_addr != main_wallet`). Returns a
/// user-facing warning if the agent is missing from the authorized list,
/// expired, or expiring within 24 hours.
pub(crate) fn check_extra_agents_expiry(
    v: &Value,
    agent_addr: &str,
    now: i64,
) -> Option<String> {
    let arr = v.as_array()?;
    let target = agent_addr.to_lowercase();
    let Some(entry) = arr.iter().find(|a| {
        a["address"]
            .as_str()
            .is_some_and(|s| s.to_lowercase() == target)
    }) else {
        return Some(format!(
            "Hyperliquid Agent 钱包（{agent_addr}）未在主钱包 extraAgents 授权列表中，下单可能失败，请在官网确认授权"
        ));
    };
    let valid_until = entry["validUntil"].as_i64()?;
    if valid_until <= now {
        Some(format!(
            "Hyperliquid Agent 钱包（{agent_addr}）授权已过期，请在官网重新授权"
        ))
    } else if valid_until - now <= 24 * 3600 * 1000 {
        let hours = ((valid_until - now) / (3600 * 1000)).max(1);
        Some(format!(
            "Hyperliquid Agent 钱包（{agent_addr}）授权将在约 {hours} 小时内过期，请及时续期"
        ))
    } else {
        None
    }
}

pub(crate) fn apply_flash0_stickiness(
    prev_positions: &[LivePosition],
    new_snap: &mut Snapshot,
    empty_streak: &mut u8,
    live_is_empty: bool,
) {
    if !new_snap.positions.is_empty() || live_is_empty {
        *empty_streak = 0;
    } else if !prev_positions.is_empty() {
        *empty_streak = empty_streak.saturating_add(1);
        if *empty_streak < 2 {
            new_snap.positions = prev_positions.to_vec();
        }
    } else {
        *empty_streak = 0;
    }
}

pub(crate) fn parse_clearinghouse_state(v: &Value) -> Snapshot {
    let margin = &v["marginSummary"];
    let equity = f64_from(&margin["accountValue"]);
    let margin_used = f64_from(&margin["totalMarginUsed"]);
    let withdrawable = f64_from(&v["withdrawable"]);
    let mut positions = Vec::new();
    let mut pnl = 0.0;
    if let Some(list) = v["assetPositions"].as_array() {
        for item in list {
            let p = &item["position"];
            if p.is_null() {
                continue;
            }
            let szi = f64_from(&p["szi"]);
            if szi == 0.0 {
                continue;
            }
            let upnl = f64_from(&p["unrealizedPnl"]);
            pnl += upnl;
            positions.push(LivePosition {
                symbol: p["coin"].as_str().unwrap_or("").to_string(),
                side: if szi >= 0.0 {
                    "long".to_string()
                } else {
                    "short".to_string()
                },
                qty: szi.abs(),
                entry_price: f64_from(&p["entryPx"]),
                mark_price: f64_from(&p["positionValue"]) / szi.abs().max(1e-12),
                unrealized_pnl: upnl,
            });
        }
    }
    Snapshot {
        equity_usd: equity,
        available_usd: withdrawable,
        margin_used_usd: margin_used,
        pnl_usd: pnl,
        positions,
    }
}

impl HyperliquidAdapter {
    pub(crate) fn publish_live(&self) {
        let snap = self
            .snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        emit_account_live(
            &self.events_tx,
            &self.ws_state,
            &self.rest_ok,
            &self.last_error,
            &self.last_rest_rtt,
            &self.account_id,
            &self.id,
            Some(self.address.to_lowercase()),
            snap.equity_usd,
            Some(snap.available_usd),
            Some(snap.pnl_usd),
            "USDC".to_string(),
            snap.positions,
        );
    }

    pub(crate) async fn post_info(&self, body: Value) -> Result<Value, VenueError> {
        let resp = crate::transport::send_read(|| self.http.post(HL_INFO_URL).json(&body))
            .await
            .map_err(VenueError::transport)?;
        let status = resp.status();
        if status.as_u16() == 429 {
            return Err(VenueError::RateLimited {
                code: Some(429),
                msg: "Hyperliquid /info 触发限流".to_string(),
            });
        }
        if !status.is_success() {
            return Err(VenueError::transport(format!(
                "Hyperliquid /info 返回 HTTP {status}"
            )));
        }
        resp.json()
            .await
            .map_err(|e| VenueError::transport(format!("Hyperliquid /info 解析失败：{e}")))
    }

    async fn fetch_clearinghouse(&self, dex: Option<&str>) -> Result<Snapshot, String> {
        let mut body = serde_json::json!({
            "type": "clearinghouseState",
            "user": self.address,
        });
        if let Some(dex) = dex {
            body["dex"] = Value::String(dex.to_string());
        }
        let resp = crate::transport::send_read(|| self.http.post(HL_INFO_URL).json(&body))
            .await
            .map_err(|e| format!("Hyperliquid 账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            return Err(format!("Hyperliquid 账户接口返回 HTTP {}", resp.status()));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("账户响应解析失败：{e}"))?;
        Ok(parse_clearinghouse_state(&v))
    }

    async fn fetch_spot_state(&self) -> Result<Vec<SpotBalance>, String> {
        let body = serde_json::json!({ "type": "spotClearinghouseState", "user": self.address });
        let resp = crate::transport::send_read(|| self.http.post(HL_INFO_URL).json(&body))
            .await
            .map_err(|e| format!("Hyperliquid 现货账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            return Err(format!("Hyperliquid 现货接口返回 HTTP {}", resp.status()));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("现货账户响应解析失败：{e}"))?;
        Ok(parse_spot_balances(&v))
    }

    pub(crate) async fn fetch_account_state_with_force(
        &self,
        force: bool,
    ) -> Result<Snapshot, String> {
        let addr_key = self.address.to_lowercase();
        if !force
            && let Some(hit) = wallet_snap_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&addr_key)
                .filter(|c| c.fetched_at.elapsed() < WALLET_SNAP_CACHE_TTL)
                .cloned()
        {
            let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
            legs.main = Some(hit.main);
            if let Some(io_snap) = hit.io {
                legs.io = Some(io_snap);
            }
            if let Some(spot_snap) = hit.spot {
                legs.spot = Some(spot_snap);
            }
            return Ok(hit.merged);
        }

        let lock = wallet_fetch_lock(&addr_key);
        let _guard = lock.lock().await;

        if !force
            && let Some(hit) = wallet_snap_cache()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&addr_key)
                .filter(|c| c.fetched_at.elapsed() < WALLET_SNAP_CACHE_TTL)
                .cloned()
        {
            let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
            legs.main = Some(hit.main);
            if let Some(io_snap) = hit.io {
                legs.io = Some(io_snap);
            }
            if let Some(spot_snap) = hit.spot {
                legs.spot = Some(spot_snap);
            }
            return Ok(hit.merged);
        }

        let (main_res, io_res, spot_res) = tokio::join!(
            self.fetch_clearinghouse(None),
            self.fetch_clearinghouse(Some("io")),
            self.fetch_spot_state()
        );
        let main = main_res?;
        let io = io_res.ok();
        let spot = spot_res.ok();

        let mut merged = main.clone();
        if let Some(ref io_snap) = io {
            merged = merge_perp(merged, io_snap.clone());
        }
        if let Some(ref spot_rows) = spot {
            merged = merge_spot(merged, spot_rows, &|_| None);
        }

        {
            let mut legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
            legs.main = Some(main.clone());
            if let Some(ref io_snap) = io {
                legs.io = Some(io_snap.clone());
            }
            if let Some(ref spot_rows) = spot {
                legs.spot = Some(spot_rows.clone());
            }
        }

        wallet_snap_cache()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                addr_key,
                CachedWalletState {
                    fetched_at: Instant::now(),
                    main,
                    io,
                    spot,
                    merged: merged.clone(),
                },
            );

        Ok(merged)
    }

    pub(crate) async fn poll_account_force(&self) {
        self.poll_account_inner(true).await;
    }

    async fn poll_account_inner(&self, force: bool) {
        let t0 = Instant::now();
        let ws_live_empty = if self.ws_healthy() {
            let legs = self.ws_legs.lock().unwrap_or_else(|e| e.into_inner());
            let has_any = legs.main.is_some() || legs.io.is_some();
            has_any
                && legs
                    .main
                    .as_ref()
                    .is_none_or(|m| m.positions.is_empty())
                && legs.io.as_ref().is_none_or(|m| m.positions.is_empty())
        } else {
            false
        };
        match self.fetch_account_state_with_force(force).await {
            Ok(mut snap) => {
                {
                    let mut prev = self.snapshot.lock().unwrap_or_else(|e| e.into_inner());
                    let mut streak = self
                        .empty_pos_streak
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let live_is_empty = ws_live_empty || prev.positions.is_empty();
                    apply_flash0_stickiness(
                        &prev.positions,
                        &mut snap,
                        &mut streak,
                        live_is_empty,
                    );
                    *prev = snap;
                }
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
                *self.last_poll.lock().unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
                record_rest_state(&self.rest_ok, &self.last_rest_rtt, true, Some(t0.elapsed()));
                self.publish_live();
            }
            Err(e) => {
                *self.last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(e);
                record_rest_state(&self.rest_ok, &self.last_rest_rtt, false, None);
                self.publish_live();
            }
        }
    }

    /// Background REST reconciliation loop: runs every 20s while WS is healthy,
    /// switches to 1s takeover while WS is degraded, and responds immediately to `wake_sync`.
    pub(crate) async fn rest_poll_loop(&self) {
        self.poll_account_inner(true).await;
        while self.running.load(Ordering::SeqCst) {
            let cadence = if self.ws_healthy() {
                HEALTHY_REST_CADENCE
            } else {
                POLL_INTERVAL
            };
            tokio::select! {
                _ = tokio::time::sleep(cadence) => {
                    if self.running.load(Ordering::SeqCst) {
                        self.poll_account_inner(false).await;
                    }
                }
                _ = self.wake.notified() => {
                    if self.running.load(Ordering::SeqCst) {
                        self.poll_account_inner(true).await;
                    }
                }
                _ = self.stop.notified() => break,
            }
        }
    }

    /// Non-blocking preflight on `connect()`: when signing with a separate API
    /// Agent key (`agent_address != address`), verify `extraAgents` authorization
    /// and expiry, emitting a warning on anomalies without blocking main-wallet
    /// connections or cancelling any orders.
    pub(crate) fn spawn_agent_expiry_preflight(&self) {
        let Some(agent_addr) = self.agent_address.clone() else {
            return;
        };
        if agent_addr.eq_ignore_ascii_case(&self.address) {
            return;
        }
        let http = self.http.clone();
        let user = self.address.clone();
        let id = self.id.clone();
        tokio::spawn(async move {
            let body = serde_json::json!({ "type": "extraAgents", "user": user });
            match crate::transport::read_json(|| http.post(HL_INFO_URL).json(&body)).await {
                Ok(v) => {
                    if let Some(warn) = check_extra_agents_expiry(&v, &agent_addr, now_ms()) {
                        tracing::warn!("[{id}] {warn}");
                    }
                }
                Err(e) => {
                    tracing::warn!("[{id}] Hyperliquid extraAgents 预检请求失败：{e}");
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_spot_avoids_double_counting_isolated_margin_hold() {
        let perp = Snapshot {
            equity_usd: 100.0,
            available_usd: 0.0,
            margin_used_usd: 100.0,
            pnl_usd: 0.0,
            positions: vec![],
        };
        let spot = vec![SpotBalance {
            coin: "USDC".into(),
            total: 500.0,
            hold: 100.0,
            entry_ntl: 0.0,
        }];
        let merged = merge_spot(perp, &spot, &|_| None);
        assert!((merged.equity_usd - 500.0).abs() < 1e-9);
        assert!((merged.available_usd - 400.0).abs() < 1e-9);
    }

    #[test]
    fn flash0_stickiness_requires_two_empty_snapshots() {
        let prev = vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 0.1,
            entry_price: 90000.0,
            mark_price: 90000.0,
            unrealized_pnl: 0.0,
        }];
        let mut streak = 0u8;
        let mut s1 = Snapshot::default();
        apply_flash0_stickiness(&prev, &mut s1, &mut streak, false);
        assert_eq!(s1.positions.len(), 1);
        assert_eq!(streak, 1);

        let mut s2 = Snapshot::default();
        apply_flash0_stickiness(&prev, &mut s2, &mut streak, false);
        assert!(s2.positions.is_empty());
        assert_eq!(streak, 2);
    }

    #[test]
    fn flash0_stickiness_clears_immediately_when_live_is_empty() {
        let prev = vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 0.1,
            entry_price: 90000.0,
            mark_price: 90000.0,
            unrealized_pnl: 0.0,
        }];
        let mut streak = 0u8;
        let mut s1 = Snapshot::default();
        apply_flash0_stickiness(&prev, &mut s1, &mut streak, true);
        assert!(s1.positions.is_empty());
        assert_eq!(streak, 0);
    }
}
