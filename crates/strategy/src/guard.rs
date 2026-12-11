//! Strategy isolation, account health checks, and sliding-window rate guard.
//!
//! - Enforces strict 1-account-1-strategy exclusivity across all modes and states.
//! - Checks account connection, 账户 WS health, and unresolved order presence.
//! - Sliding 60s order-rate guard respects venue `max_orders_per_min` and NEVER
//!   blocks `reduce_only` or emergency rescue orders.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use deun_core::LegRef;
use deun_execution::{AccountManager, OrderStore};

use crate::config::StrategyInstance;

/// Enforce strict 1-account-1-strategy exclusivity: each account may participate
/// in at most one strategy across all modes (`manual` / `auto`) and enabled states.
pub fn check_strategy_account_conflict(
    existing: &[StrategyInstance],
    target: &StrategyInstance,
) -> Result<(), String> {
    if !target.leg_a.account_id.is_empty()
        && target.leg_a.account_id == target.leg_b.account_id
    {
        return Err("A 腿与 B 腿不能使用同一个账户".to_string());
    }
    let target_legs = [
        (&target.leg_a.account_id, "A 腿"),
        (&target.leg_b.account_id, "B 腿"),
    ];
    for other in existing {
        if other.id == target.id {
            continue;
        }
        let other_accounts = [&other.leg_a.account_id, &other.leg_b.account_id];
        for (acc, leg_name) in &target_legs {
            if acc.is_empty() {
                continue;
            }
            if other_accounts.contains(acc) {
                return Err(format!(
                    "账户冲突：{leg_name}账户已被其他策略（{}）占用，每个账户只能参加一个策略",
                    other.display_tag()
                ));
            }
        }
    }
    Ok(())
}

/// Verify both legs are connected, 账户 WS is not degraded, and neither leg has
/// an `Unresolved` order blocking new opens.
pub fn check_account_health(
    accounts: &AccountManager,
    orders: &OrderStore,
    leg_a: &LegRef,
    leg_b: &LegRef,
    require_healthy_ws: bool,
) -> Result<(), String> {
    for (leg, label) in [(leg_a, "A 腿"), (leg_b, "B 腿")] {
        if accounts.get_venue(&leg.account_id).is_none() {
            return Err(format!("{label}账户未连接：{}", leg.account_id));
        }
        if require_healthy_ws && accounts.is_ws_degraded(&leg.account_id) {
            return Err(format!(
                "{label}账户 WS 已降级（{}），暂停开仓等待恢复",
                leg.account_id
            ));
        }
        if orders.has_unresolved_for(&leg.account_id, &leg.symbol) {
            return Err(format!(
                "{label}存在未确认订单（{} / {}），等待对账完成",
                leg.account_id, leg.symbol
            ));
        }
    }
    Ok(())
}

/// Per-account sliding 60-second opening-order rate limiter.
///
/// Only gates new opening/adding orders; `reduce_only` closes and emergency
/// rescue orders MUST bypass this guard.
pub struct RateGuard {
    window_ms: i64,
    timestamps: Mutex<HashMap<String, VecDeque<i64>>>,
}

impl Default for RateGuard {
    fn default() -> Self {
        Self::new(60_000)
    }
}

impl RateGuard {
    pub fn new(window_ms: i64) -> Self {
        Self {
            window_ms: window_ms.max(1_000),
            timestamps: Mutex::new(HashMap::new()),
        }
    }

    /// Check whether `account_id` can send `orders_needed` new orders under `max_per_min`.
    /// When `max_per_min` is `None` or `Some(0)`, rate limiting is disabled for this venue.
    pub fn allow_open(
        &self,
        account_id: &str,
        max_per_min: Option<u32>,
        orders_needed: usize,
        now_ms: i64,
    ) -> Result<(), String> {
        let Some(limit) = max_per_min else {
            return Ok(());
        };
        if limit == 0 {
            return Ok(());
        }
        // Leave 15% headroom for emergency reduce_only / rescue orders.
        let open_budget = ((limit as f64) * 0.85).floor().max(1.0) as usize;
        let mut g = self.timestamps.lock().unwrap_or_else(|e| e.into_inner());
        let q = g.entry(account_id.to_string()).or_default();
        let cutoff = now_ms - self.window_ms;
        while let Some(&front) = q.front() {
            if front <= cutoff {
                q.pop_front();
            } else {
                break;
            }
        }
        if q.len() + orders_needed > open_budget {
            return Err(format!(
                "账户 {account_id} 触发开仓频控（60s 内已发 {}/{open_budget} 笔，保留 15% 额度给平仓与救援）",
                q.len()
            ));
        }
        for _ in 0..orders_needed {
            q.push_back(now_ms);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::SpreadParams;

    fn make_instance(id: &str, acc_a: &str, acc_b: &str) -> StrategyInstance {
        StrategyInstance {
            id: id.into(),
            kind: "spread".into(),
            mode: "manual".into(),
            active_symbol: None,
            leg_a: LegRef {
                account_id: acc_a.into(),
                exchange_id: "hyperliquid".into(),
                symbol: "BTC".into(),
            },
            leg_b: LegRef {
                account_id: acc_b.into(),
                exchange_id: "lighter".into(),
                symbol: "BTC".into(),
            },
            params: SpreadParams::default(),
            enabled: true,
            record_only: false,
            created_at: 1,
        }
    }

    #[test]
    fn account_conflict_enforces_one_account_one_strategy() {
        let s1 = make_instance("s1", "a1", "a2");
        let s2_conflict = make_instance("s2", "a2", "a3");
        let s2_ok = make_instance("s2", "a3", "a4");
        let self_update = make_instance("s1", "a1", "a2");
        let same_leg = make_instance("s3", "a5", "a5");

        assert!(check_strategy_account_conflict(std::slice::from_ref(&s1), &s2_conflict).is_err());
        assert!(check_strategy_account_conflict(std::slice::from_ref(&s1), &s2_ok).is_ok());
        assert!(check_strategy_account_conflict(&[s1], &self_update).is_ok());
        assert!(check_strategy_account_conflict(&[], &same_leg).is_err());
    }

    #[test]
    fn rate_guard_reserves_headroom_and_expires_old_entries() {
        let guard = RateGuard::new(60_000);
        // limit = 10 -> 85% budget = 8
        for i in 0..8 {
            assert!(guard.allow_open("acc-1", Some(10), 1, 1000 + i).is_ok());
        }
        assert!(guard.allow_open("acc-1", Some(10), 1, 2000).is_err());
        // After 60s window passes, budget opens again.
        assert!(guard.allow_open("acc-1", Some(10), 1, 62_000).is_ok());
    }
}
