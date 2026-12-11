//! Generic strategy isolation, account health, and order-book freshness guards.
//!
//! - Enforces strict 1-account-1-strategy exclusivity across all modes and states.
//! - Checks account connection, 账户 WS health, and unresolved order presence.
//! - Checks 10-second order-book freshness using [`RealtimeEngine::effective_book_ts`].

use deun_core::LegRef;
use deun_execution::{AccountManager, OrderStore};
use deun_market_data::RealtimeEngine;

use crate::spread::config::StrategyInstance;

/// Order-book freshness threshold in milliseconds (10 seconds).
pub const BOOK_STALE_MS: i64 = deun_market_data::BOOK_STALE_MS;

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

fn venue_label(exchange_id: &str) -> &str {
    match exchange_id {
        "hyperliquid" => "Hyperliquid",
        "entropy" => "Entropy",
        "lighter" => "Lighter",
        "lighter_robinhood" => "RH Lighter",
        "arcus" => "Arcus",
        "ondoperps" => "Ondo Perps",
        other => other,
    }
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
        let venue = venue_label(&leg.exchange_id);
        if accounts.get_venue(&leg.account_id).is_none() {
            return Err(format!("{label}（{venue}）账户未连接"));
        }
        if require_healthy_ws && accounts.is_ws_degraded(&leg.account_id) {
            return Err(format!(
                "{label}（{venue}）账户 WS 已降级，暂停开仓等待恢复"
            ));
        }
        if orders.has_unresolved_for(&leg.account_id, &leg.symbol) {
            return Err(format!(
                "{label}（{venue} / {}）存在未确认订单，等待对账完成",
                leg.symbol
            ));
        }
    }
    Ok(())
}

/// Verify both legs have fresh order books within [`BOOK_STALE_MS`] (10s),
/// using [`RealtimeEngine::effective_book_ts`] so quiet symbols on an active
/// exchange WS mux are not falsely marked stale.
pub fn check_book_freshness(
    realtime: &RealtimeEngine,
    leg_a: &LegRef,
    leg_b: &LegRef,
    now_ms: i64,
) -> Result<(), String> {
    for (leg, label) in [(leg_a, "A 腿"), (leg_b, "B 腿")] {
        let key = (leg.exchange_id.clone(), leg.symbol.clone());
        let venue = venue_label(&leg.exchange_id);
        let Some(eff_ts) = realtime.effective_book_ts(&key) else {
            return Err(format!("{label}盘口尚未就绪（{venue} {}）", leg.symbol));
        };
        if now_ms.saturating_sub(eff_ts) > BOOK_STALE_MS {
            return Err(format!(
                "{label}盘口已过期超过 10 秒（{venue} {}）",
                leg.symbol
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spread::config::SpreadParams;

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
}
