//! Strategy 1 (`spread`) rate-budget, transient-pause, and 3-strike symbol
//! cooldown state (memory only, restart resets).
//!
//! Strictly scoped to `spread` opening/adding paths and NEVER blocks
//! holding-period `rescue` or `reduce_only` position closes.

use std::collections::{HashMap, VecDeque};

/// Sliding window for per-exchange active order budget (60 seconds).
pub const ORDER_BUDGET_WINDOW_MS: i64 = 60_000;
/// Transient pause duration on HTTP 429 rate-limit or margin rejection (10 seconds).
pub const TRANSIENT_PAUSE_MS: i64 = 10_000;
/// Consecutive miss / single-leg-rescue rounds before triggering symbol cooldown.
pub const COOLDOWN_STRIKE_THRESHOLD: u32 = 3;

/// Per-exchange sliding 60-second order budget (capability-driven via `Venue`).
pub fn exchange_order_limit(exchange_id: &str) -> usize {
    crate::venues::by_id(exchange_id)
        .map(|v| v.order_rate_limit_per_min())
        .unwrap_or(60)
}

#[derive(Debug, Default)]
pub struct SpreadGuard {
    /// Sliding 60s timestamps of orders sent per `exchange_id`.
    sends: HashMap<String, VecDeque<i64>>,
    /// Exchange-wide 429 pause expiry (`exchange_id -> until_ms`).
    rate_limit_until: HashMap<String, i64>,
    /// Margin-rejection pause expiry (`effective_margin_key -> until_ms`,
    /// using `wallet_key` when shared across venues, falling back to `account_id`).
    /// Blocks opening/adding only; never blocks `reduce_only` closes.
    margin_pause_until: HashMap<String, i64>,
    /// Consecutive zero-fill / single-leg-rescue strikes per `(inst_id, symbol)`.
    strikes: HashMap<(String, String), u32>,
    /// Exponential backoff tier per `(inst_id, symbol)` across repeated cooldowns (reset on clean fill).
    backoff_tier: HashMap<(String, String), u32>,
    /// Per-symbol cooldown expiry after reaching `COOLDOWN_STRIKE_THRESHOLD`.
    symbol_cooldown_until: HashMap<(String, String), i64>,
    /// Last per-leg book frame timestamps `(book_a.ts, book_b.ts)` when an order
    /// pair was sent for `(inst_id, pair_key)`, preventing stale-book refires
    /// without stalling when one venue is quiet or blocking other symbols in Auto mode.
    last_send_book_ts: HashMap<(String, String), (i64, i64)>,
    /// Monotone non-widening holding-period band ratchet `(upper_bps, lower_bps)` per `(inst_id, pair_key)`.
    holding_band_ratchet: HashMap<(String, String), (f64, f64)>,
}

impl SpreadGuard {
    fn prune_window(q: &mut VecDeque<i64>, now_ms: i64) {
        while let Some(&front) = q.front() {
            if now_ms.saturating_sub(front) >= ORDER_BUDGET_WINDOW_MS {
                q.pop_front();
            } else {
                break;
            }
        }
    }

    /// Record one order send against `exchange_id`'s sliding 60s window.
    pub fn record_send(&mut self, exchange_id: &str, now_ms: i64) {
        let q = self.sends.entry(exchange_id.to_string()).or_default();
        Self::prune_window(q, now_ms);
        q.push_back(now_ms);
    }

    /// Current order count in the last 60s and configured limit for `exchange_id`.
    pub fn budget_usage(&mut self, exchange_id: &str, now_ms: i64) -> (usize, usize) {
        let limit = exchange_order_limit(exchange_id);
        let q = self.sends.entry(exchange_id.to_string()).or_default();
        Self::prune_window(q, now_ms);
        (q.len(), limit)
    }

    /// Pause `exchange_id` for 10s after an HTTP 429 rate-limit response.
    pub fn pause_rate_limit(&mut self, exchange_id: &str, now_ms: i64) {
        let until = now_ms + TRANSIENT_PAUSE_MS;
        let entry = self
            .rate_limit_until
            .entry(exchange_id.to_string())
            .or_insert(0);
        if until > *entry {
            *entry = until;
        }
    }

    /// Pause opening/adding on `account_id` for 10s after a margin rejection.
    pub fn pause_margin(&mut self, account_id: &str, now_ms: i64) {
        let until = now_ms + TRANSIENT_PAUSE_MS;
        let entry = self
            .margin_pause_until
            .entry(account_id.to_string())
            .or_insert(0);
        if until > *entry {
            *entry = until;
        }
    }

    /// Remaining ms if `exchange_id` is currently in a 429 pause.
    pub fn rate_limit_remaining_ms(&self, exchange_id: &str, now_ms: i64) -> Option<i64> {
        self.rate_limit_until
            .get(exchange_id)
            .copied()
            .filter(|&until| until > now_ms)
            .map(|until| until - now_ms)
    }

    /// Remaining ms if `account_id` is currently in a margin-shortfall pause.
    pub fn margin_pause_remaining_ms(&self, account_id: &str, now_ms: i64) -> Option<i64> {
        self.margin_pause_until
            .get(account_id)
            .copied()
            .filter(|&until| until > now_ms)
            .map(|until| until - now_ms)
    }

    /// Record a miss (zero-fill on both legs) or single-leg rescue strike for
    /// `(inst_id, symbol)`. When strikes reach `COOLDOWN_STRIKE_THRESHOLD` (3)
    /// and `cooldown_sec > 0`, sets cooldown for `cooldown_sec` seconds, resets
    /// the strike counter to 0, and returns `Some(cooldown_ms)`.
    pub fn record_miss_or_rescue(
        &mut self,
        inst_id: &str,
        symbol: &str,
        cooldown_sec: f64,
        now_ms: i64,
    ) -> Option<i64> {
        if !cooldown_sec.is_finite() || cooldown_sec <= 0.0 {
            return None;
        }
        let key = (inst_id.to_string(), symbol.to_string());
        let count = self.strikes.entry(key.clone()).or_insert(0);
        *count = count.saturating_add(1);
        if *count >= COOLDOWN_STRIKE_THRESHOLD {
            *count = 0;
            let tier_entry = self.backoff_tier.entry(key.clone()).or_insert(0);
            let mult = 2_f64.powi((*tier_entry).min(4) as i32);
            *tier_entry = tier_entry.saturating_add(1).min(4);
            let duration_ms = ((cooldown_sec * 1000.0 * mult).round() as i64).min(300_000);
            if duration_ms > 0 {
                self.symbol_cooldown_until
                    .insert(key, now_ms + duration_ms);
                return Some(duration_ms);
            }
        }
        None
    }

    /// Explicitly pause `(inst_id, symbol)` for `duration_ms` (e.g. Auto-mode
    /// `cooldown_sec` isolation on a symbol-level exchange restriction).
    pub fn pause_symbol(&mut self, inst_id: &str, symbol: &str, duration_ms: i64, now_ms: i64) {
        if duration_ms <= 0 {
            return;
        }
        let key = (inst_id.to_string(), symbol.to_string());
        let until = now_ms + duration_ms;
        let entry = self.symbol_cooldown_until.entry(key).or_insert(0);
        if until > *entry {
            *entry = until;
        }
    }

    /// Reset consecutive miss/rescue strikes and exponential backoff tier after a clean two-leg fill.
    pub fn reset_strikes(&mut self, inst_id: &str, symbol: &str) {
        let key = (inst_id.to_string(), symbol.to_string());
        self.strikes.remove(&key);
        self.backoff_tier.remove(&key);
    }

    /// Monotone non-widening band ratchet while holding a position:
    /// returns `(min(prev_upper, target_upper), min(prev_lower, target_lower))`.
    pub fn ratchet_holding_bands(
        &mut self,
        inst_id: &str,
        pair_key: &str,
        target_upper: f64,
        target_lower: f64,
    ) -> (f64, f64) {
        let key = (inst_id.to_string(), pair_key.to_string());
        let next = match self.holding_band_ratchet.get(&key).copied() {
            Some((prev_u, prev_l)) => (
                if prev_u.is_finite() && prev_u > 0.0 {
                    prev_u.min(target_upper)
                } else {
                    target_upper
                },
                if prev_l.is_finite() && prev_l > 0.0 {
                    prev_l.min(target_lower)
                } else {
                    target_lower
                },
            ),
            None => (target_upper, target_lower),
        };
        self.holding_band_ratchet.insert(key, next);
        next
    }

    /// Clear holding band ratchet once the position is confirmed flat.
    pub fn clear_holding_bands(&mut self, inst_id: &str, pair_key: &str) {
        self.holding_band_ratchet
            .remove(&(inst_id.to_string(), pair_key.to_string()));
    }

    /// Prune expired cooldown/pause entries to prevent unbounded growth over long sessions.
    pub fn prune_expired(&mut self, now_ms: i64) {
        self.rate_limit_until.retain(|_, until| *until > now_ms);
        self.margin_pause_until.retain(|_, until| *until > now_ms);
        self.symbol_cooldown_until.retain(|_, until| *until > now_ms);
    }

    /// Remove all per-strategy state when a strategy instance is deleted.
    pub fn remove_strategy(&mut self, inst_id: &str) {
        self.strikes.retain(|(id, _), _| id != inst_id);
        self.backoff_tier.retain(|(id, _), _| id != inst_id);
        self.symbol_cooldown_until.retain(|(id, _), _| id != inst_id);
        self.last_send_book_ts.retain(|(id, _), _| id != inst_id);
        self.holding_band_ratchet.retain(|(id, _), _| id != inst_id);
    }

    /// Remaining ms if `(inst_id, symbol)` is currently in 3-strike cooldown.
    pub fn symbol_cooldown_remaining_ms(
        &self,
        inst_id: &str,
        symbol: &str,
        now_ms: i64,
    ) -> Option<i64> {
        self.symbol_cooldown_until
            .get(&(inst_id.to_string(), symbol.to_string()))
            .copied()
            .filter(|&until| until > now_ms)
            .map(|until| until - now_ms)
    }

    /// Record per-leg book frame timestamps `(ts_a, ts_b)` when an order pair is sent for `(inst_id, pair_key)`.
    pub fn record_send_book_ts(&mut self, inst_id: &str, pair_key: &str, ts_a: i64, ts_b: i64) {
        self.last_send_book_ts
            .insert((inst_id.to_string(), pair_key.to_string()), (ts_a, ts_b));
    }

    /// Last sent per-leg book frame timestamps `(ts_a, ts_b)` for `(inst_id, pair_key)`.
    pub fn last_send_book_ts(&self, inst_id: &str, pair_key: &str) -> Option<(i64, i64)> {
        self.last_send_book_ts
            .get(&(inst_id.to_string(), pair_key.to_string()))
            .copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliding_window_enforces_limit_and_expires_after_60s() {
        let mut g = SpreadGuard::default();
        let t0 = 100_000;
        for i in 0..30 {
            let (used, limit) = g.budget_usage("lighter", t0 + i);
            assert!(used < limit);
            g.record_send("lighter", t0 + i);
        }
        let (used, limit) = g.budget_usage("lighter", t0 + 1_000);
        assert_eq!(used, limit);
        // Hyperliquid has an independent 120/min budget.
        let (hl_used, hl_limit) = g.budget_usage("hyperliquid", t0 + 1_000);
        assert!(hl_used < hl_limit);
        // After 60s from the first send, budget re-opens.
        let (after_used, after_limit) = g.budget_usage("lighter", t0 + 60_000);
        assert!(after_used < after_limit);
    }

    #[test]
    fn three_strikes_trigger_cooldown_and_clean_fill_resets() {
        let mut g = SpreadGuard::default();
        let t0 = 10_000;
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, t0), None);
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, t0 + 100), None);
        // Clean fill resets strikes back to 0.
        g.reset_strikes("s1", "BTC");
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, t0 + 200), None);
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, t0 + 300), None);
        // Third consecutive strike triggers 10s cooldown.
        assert_eq!(
            g.record_miss_or_rescue("s1", "BTC", 10.0, t0 + 400),
            Some(10_000)
        );
        assert_eq!(
            g.symbol_cooldown_remaining_ms("s1", "BTC", t0 + 2_400),
            Some(8_000)
        );
        // Other symbol is unaffected (auto mode can immediately trade ETH).
        assert_eq!(g.symbol_cooldown_remaining_ms("s1", "ETH", t0 + 2_400), None);
        // Expires cleanly at +10s.
        assert_eq!(g.symbol_cooldown_remaining_ms("s1", "BTC", t0 + 10_400), None);
    }

    #[test]
    fn error_classifiers_detect_429_and_margin() {
        use crate::core::error::{classify_order_error, OrderErrorKind};
        assert_eq!(classify_order_error("HTTP 429 Too Many Requests"), OrderErrorKind::RateLimited);
        assert_eq!(classify_order_error("exchange rate_limit exceeded"), OrderErrorKind::RateLimited);
        assert_eq!(classify_order_error("Insufficient margin to open position"), OrderErrorKind::InsufficientMargin);
        assert_eq!(classify_order_error("账户可用保证金不足"), OrderErrorKind::InsufficientMargin);
        assert_ne!(classify_order_error("invalid signature"), OrderErrorKind::RateLimited);
        assert_ne!(classify_order_error("invalid margin mode: cross not supported"), OrderErrorKind::InsufficientMargin);
    }

    #[test]
    fn margin_pause_shared_wallet_key_pauses_both_accounts() {
        let mut g = SpreadGuard::default();
        let t0 = 50_000;
        let make_live = |account_id: &str, wallet_key: Option<&str>| crate::core::types::AccountLive {
            account_id: account_id.to_string(),
            adapter_id: "hyperliquid".to_string(),
            wallet_key: wallet_key.map(|s| s.to_string()),
            status: "connected".to_string(),
            latency_ms: None,
            equity_usd: 1_000.0,
            available_usd: Some(500.0),
            pnl_usd: Some(0.0),
            currency: "USDC".to_string(),
            positions: Vec::new(),
            error: None,
            source: "ws".to_string(),
            degraded: false,
            ts: t0,
        };
        let hl_live = make_live("hl-1", Some("0xshared"));
        let entropy_live = make_live("entropy-1", Some("0xshared"));
        let other_live = make_live("lighter-1", Some("0xother"));

        let hl_key = crate::strategy::pool::effective_margin_key(&hl_live);
        let entropy_key = crate::strategy::pool::effective_margin_key(&entropy_live);
        let other_key = crate::strategy::pool::effective_margin_key(&other_live);
        g.pause_margin(&hl_key, t0);

        assert_eq!(g.margin_pause_remaining_ms(&entropy_key, t0 + 2_000), Some(8_000));
        assert_eq!(g.margin_pause_remaining_ms(&other_key, t0 + 2_000), None);
        assert_eq!(g.margin_pause_remaining_ms(&entropy_key, t0 + 10_000), None);
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use crate::core::error::{classify_order_error, OrderErrorKind};

    use super::{exchange_order_limit, SpreadGuard, ORDER_BUDGET_WINDOW_MS};

    proptest! {
        #[test]
        fn prop_spread_guard_60s_sliding_budget_and_recovery(
            ex in prop_oneof![
                Just("hyperliquid"),
                Just("entropy"),
                Just("lighter"),
                Just("lighter_robinhood"),
                Just("arcus"),
            ],
            offsets in proptest::collection::vec(0i64..59_999, 1..40),
        ) {
            let mut g = SpreadGuard::default();
            let base = 1_000_000i64;
            let mut sorted = offsets;
            sorted.sort_unstable();
            for &off in &sorted {
                g.record_send(ex, base + off);
            }
            let max_ts = base + *sorted.last().unwrap();
            let (used, limit) = g.budget_usage(ex, max_ts);
            prop_assert_eq!(used, sorted.len());
            prop_assert_eq!(limit, exchange_order_limit(ex));
            let other = if ex == "lighter" { "hyperliquid" } else { "lighter" };
            prop_assert_eq!(g.budget_usage(other, max_ts).0, 0);
            prop_assert_eq!(g.budget_usage(ex, max_ts + ORDER_BUDGET_WINDOW_MS).0, 0);
        }

        #[test]
        fn prop_spread_guard_three_strike_cooldown_and_symbol_isolation(
            cooldown_sec in 1.0f64..120.0,
            now in 100_000i64..10_000_000,
        ) {
            let mut g = SpreadGuard::default();
            for i in 0..5 {
                prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", 0.0, now + i), None);
            }
            prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now), None);
            prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 10), None);
            prop_assert_eq!(g.symbol_cooldown_remaining_ms("s1", "BTC", now + 20), None);
            g.reset_strikes("s1", "BTC");
            prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 30), None);
            prop_assert_eq!(g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 40), None);
            let expected_ms = (cooldown_sec * 1000.0).round() as i64;
            prop_assert_eq!(
                g.record_miss_or_rescue("s1", "BTC", cooldown_sec, now + 50),
                Some(expected_ms)
            );
            prop_assert_eq!(
                g.symbol_cooldown_remaining_ms("s1", "BTC", now + 50),
                Some(expected_ms)
            );
            prop_assert_eq!(g.symbol_cooldown_remaining_ms("s1", "ETH", now + 50), None);
            prop_assert_eq!(
                g.symbol_cooldown_remaining_ms("s1", "BTC", now + 50 + expected_ms),
                None
            );
        }

        #[test]
        fn prop_spread_guard_margin_error_never_misclassifies_config_errors(
            config_err in prop_oneof![
                Just("invalid margin mode"),
                Just("cross margin not supported for this asset"),
                Just("failed to update isolated margin leverage"),
                Just("margin tier mismatch"),
            ],
            shortfall_err in prop_oneof![
                Just("Insufficient margin to open position"),
                Just("HTTP 400: insufficient balance"),
                Just("not enough margin available"),
                Just("账户保证金不足"),
                Just("余额不足"),
            ],
        ) {
            prop_assert_ne!(
                classify_order_error(config_err),
                OrderErrorKind::InsufficientMargin,
                "config error misclassified: {}", config_err
            );
            prop_assert_eq!(
                classify_order_error(shortfall_err),
                OrderErrorKind::InsufficientMargin,
                "real shortfall missed: {}", shortfall_err
            );
        }

        #[test]
        fn prop_spread_guard_last_send_book_ts_isolated_across_pairs(
            ts_a1 in 1_000i64..10_000_000,
            ts_b1 in 1_000i64..10_000_000,
            ts_a2 in 1_000i64..10_000_000,
            ts_b2 in 1_000i64..10_000_000,
        ) {
            let mut g = SpreadGuard::default();
            g.record_send_book_ts("auto-1", "hl|BTC|ent|io:BTC", ts_a1, ts_b1);
            prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|BTC|ent|io:BTC"), Some((ts_a1, ts_b1)));
            prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|ETH|ent|io:ETH"), None);
            g.record_send_book_ts("auto-1", "hl|ETH|ent|io:ETH", ts_a2, ts_b2);
            prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|BTC|ent|io:BTC"), Some((ts_a1, ts_b1)));
            prop_assert_eq!(g.last_send_book_ts("auto-1", "hl|ETH|ent|io:ETH"), Some((ts_a2, ts_b2)));
        }

        #[test]
        fn prop_symbol_limit_error_classifier(
            sym_err in prop_oneof![
                Just("Order price too far from oracle."),
                Just("Order would increase open interest while open interest is capped."),
                Just("Order must have minimum value of $10."),
                Just("21753: order price is too far from the index price"),
                Just("21638: order book is frozen"),
                Just("-4164: Order's notional must be no smaller than 5"),
            ],
            hard_err in prop_oneof![
                Just("Invalid signature"),
                Just("21108: invalid PublicKey"),
                Just("HTTP 502 Bad Gateway"),
                Just("AuthenticationError"),
            ],
        ) {
            prop_assert!(
                matches!(
                    classify_order_error(sym_err),
                    OrderErrorKind::MinNotional | OrderErrorKind::SymbolRestricted
                ),
                "missed symbol limit: {sym_err}"
            );
            prop_assert!(
                !matches!(
                    classify_order_error(hard_err),
                    OrderErrorKind::MinNotional | OrderErrorKind::SymbolRestricted
                ),
                "misclassified hard err: {hard_err}"
            );
        }
    }
    #[test]
    fn exponential_strike_backoff_escalates_and_resets_on_clean_fill() {
        let mut g = SpreadGuard::default();
        for _ in 0..2 {
            assert!(g.record_miss_or_rescue("s1", "BTC", 10.0, 1_000).is_none());
        }
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, 1_000), Some(10_000));
        for _ in 0..2 {
            assert!(g.record_miss_or_rescue("s1", "BTC", 10.0, 20_000).is_none());
        }
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, 20_000), Some(20_000));
        for _ in 0..2 {
            assert!(g.record_miss_or_rescue("s1", "BTC", 10.0, 50_000).is_none());
        }
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, 50_000), Some(40_000));
        g.reset_strikes("s1", "BTC");
        for _ in 0..2 {
            assert!(g.record_miss_or_rescue("s1", "BTC", 10.0, 100_000).is_none());
        }
        assert_eq!(g.record_miss_or_rescue("s1", "BTC", 10.0, 100_000), Some(10_000));
    }

    #[test]
    fn holding_band_ratchet_is_monotone_non_widening_and_clears_on_flat() {
        let mut g = SpreadGuard::default();
        assert_eq!(g.ratchet_holding_bands("s1", "pk", 8.0, 8.0), (8.0, 8.0));
        assert_eq!(g.ratchet_holding_bands("s1", "pk", 12.0, 10.0), (8.0, 8.0));
        assert_eq!(g.ratchet_holding_bands("s1", "pk", 6.0, 7.0), (6.0, 7.0));
        g.clear_holding_bands("s1", "pk");
        assert_eq!(g.ratchet_holding_bands("s1", "pk", 12.0, 10.0), (12.0, 10.0));
    }


    #[test]
    fn exponential_strike_backoff_caps_at_300s_and_prunes_strategy() {
        let mut g = SpreadGuard::default();
        // Base 30s -> tiers: 30s, 60s, 120s, 240s, 300s (cap)
        let mut t = 1_000_i64;
        let expected = [30_000_i64, 60_000, 120_000, 240_000, 300_000, 300_000];
        for exp in expected {
            for _ in 0..2 {
                assert!(g.record_miss_or_rescue("s1", "ETH", 30.0, t).is_none());
            }
            assert_eq!(g.record_miss_or_rescue("s1", "ETH", 30.0, t), Some(exp));
            t += exp + 1_000;
        }
        g.prune_expired(t + 1_000_000);
        assert!(g.symbol_cooldown_remaining_ms("s1", "ETH", t + 1_000_000).is_none());
        g.remove_strategy("s1");
        // After remove_strategy, backoff tier is gone -> starts back at 30s.
        for _ in 0..2 {
            assert!(g.record_miss_or_rescue("s1", "ETH", 30.0, t + 2_000_000).is_none());
        }
        assert_eq!(g.record_miss_or_rescue("s1", "ETH", 30.0, t + 2_000_000), Some(30_000));
    }

}
