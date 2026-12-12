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
        let venue = deun_core::venue_display_name(&leg.exchange_id);
        if accounts.get_venue(&leg.account_id).is_none() {
            return Err(format!("{label}（{venue}）账户未连接"));
        }
        if require_healthy_ws {
            let Some(live) = accounts.get_live(&leg.account_id) else {
                return Err(format!(
                    "{label}（{venue}）账户首帧快照尚未就绪，暂不开仓"
                ));
            };
            if matches!(live.status.as_str(), "error" | "disconnected") {
                return Err(format!(
                    "{label}（{venue}）账户状态异常（{}），暂不开仓",
                    live.status
                ));
            }
            if accounts.is_ws_degraded(&leg.account_id) {
                return Err(format!(
                    "{label}（{venue}）账户 WS 已降级，暂停开仓等待恢复"
                ));
            }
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
        let venue = deun_core::venue_display_name(&leg.exchange_id);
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

    struct GuardStubVenue(&'static str);

    #[async_trait::async_trait]
    impl deun_core::PrivateVenue for GuardStubVenue {
        fn id(&self) -> &str { self.0 }
        fn name(&self) -> &str { self.0 }
        async fn connect(&self) -> deun_core::VenueResult<()> { Ok(()) }
        async fn disconnect(&self) -> deun_core::VenueResult<()> { Ok(()) }
        async fn get_open_orders(&self, _: &str) -> deun_core::VenueResult<Vec<deun_core::Order>> { Ok(vec![]) }
        async fn place_order(&self, _: deun_core::OrderRequest) -> deun_core::VenueResult<deun_core::Order> {
            Err(deun_core::VenueError::Unsupported("stub"))
        }
        async fn cancel_order(&self, _: &str, _: &str, _: &str) -> deun_core::VenueResult<()> { Ok(()) }
        async fn query_order_by_cloid(&self, _: &str, _: &str) -> deun_core::VenueResult<deun_core::OrderInfo> {
            Err(deun_core::VenueError::Unsupported("stub"))
        }
        async fn query_order_by_oid(&self, _: &str, _: u64) -> deun_core::VenueResult<deun_core::OrderInfo> {
            Err(deun_core::VenueError::Unsupported("stub"))
        }
        async fn query_fills(&self, _: &str, _: &str) -> deun_core::VenueResult<Vec<deun_core::TradeInfo>> { Ok(vec![]) }
    }

    #[tokio::test]
    async fn check_account_health_blocks_open_before_first_live_snapshot_and_allows_close() {
        let (tx, _rx) = tokio::sync::broadcast::channel(16);
        let orders = std::sync::Arc::new(OrderStore::new());
        let accounts = std::sync::Arc::new(AccountManager::new(std::sync::Arc::clone(&orders), tx));
        accounts
            .register_venue("a1".into(), "hyperliquid".into(), std::sync::Arc::new(GuardStubVenue("hyperliquid")), false)
            .await
            .unwrap();
        accounts
            .register_venue("a2".into(), "lighter".into(), std::sync::Arc::new(GuardStubVenue("lighter")), false)
            .await
            .unwrap();
        let leg_a = LegRef { account_id: "a1".into(), exchange_id: "hyperliquid".into(), symbol: "BTC".into() };
        let leg_b = LegRef { account_id: "a2".into(), exchange_id: "lighter".into(), symbol: "BTC".into() };

        // Before first snapshot: open blocked, close allowed.
        let err = check_account_health(&accounts, &orders, &leg_a, &leg_b, true).unwrap_err();
        assert!(err.contains("首帧快照尚未就绪"));
        assert!(check_account_health(&accounts, &orders, &leg_a, &leg_b, false).is_ok());

        // Deliver healthy snapshots for both accounts.
        let ptx = accounts.private_event_tx();
        for (aid, ex) in [("a1", "hyperliquid"), ("a2", "lighter")] {
            let _ = ptx.send(deun_core::PrivateEvent::AccountUpdated(deun_core::AccountLive {
                account_id: aid.into(),
                adapter_id: ex.into(),
                wallet_key: None,
                status: "connected".into(),
                latency_ms: Some(10),
                equity_usd: 1000.0,
                available_usd: Some(800.0),
                pnl_usd: Some(0.0),
                currency: "USDC".into(),
                positions: vec![],
                error: None,
                source: "ws".into(),
                degraded: false,
                ts: 1000,
            }));
        }
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        assert!(check_account_health(&accounts, &orders, &leg_a, &leg_b, true).is_ok());
    }
}
