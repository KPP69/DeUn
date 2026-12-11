//! Spread opening rate-limiter, book-snapshot send deduplication, and
//! 4-category tiered rejection cooldowns (`spread/rate_guard.rs`).
//!
//! Fixes P0-7 & P1-2:
//! - 60s sliding-window open-order rate limit reserving 15% headroom for
//!   `reduce_only` closes and emergency rescue orders.
//! - `(strategy_id, pair_key)` `last_send_book_ts` dedup so identical order-book
//!   snapshots never trigger duplicate orders.
//! - 4-category tiered rejection cooldowns (NONE of which increment fatal
//!   `consecutive_failures` or trigger `auto_disabled`):
//!   1. Rate limit (`429`/`418`/rate limit) -> exchange-level 10s pause.
//!   2. Insufficient margin (`PerpMargin`/`not enough margin`/`insufficient margin`) -> account-level 10s pause.
//!   3. Auto-mode single-symbol restriction (`Oracle`/`OpenInterestCap`/`MinTradeNtl`/`PerpMaxPosition`/`21753`/`21638`) -> symbol-level cooldown + rotate to next candidate.
//!   4. 3 consecutive IOC zero fills or rescue triggered -> strategy `cooldown_sec` pause.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use deun_core::RejectReason;

/// Exchange/account pause duration for rate-limit and margin rejections (10s).
pub const TRANSIENT_PAUSE_MS: i64 = 10_000;
/// Auto-mode single-symbol restriction cooldown (5 minutes).
pub const AUTO_SYMBOL_COOLDOWN_MS: i64 = 5 * 60_000;
/// Consecutive IOC zero-fill streak before triggering strategy cooldown.
pub const IOC_ZERO_FILL_STREAK_LIMIT: u32 = 3;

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
    /// Reserves 15% headroom for `reduce_only` closes and rescue orders.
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
                "账户触发开仓频控（60s 内已发 {}/{open_budget} 笔，保留 15% 额度给平仓与救援）",
                q.len()
            ));
        }
        for _ in 0..orders_needed {
            q.push_back(now_ms);
        }
        Ok(())
    }
}

/// Classification of non-fatal exchange rejection errors for tiered cooldowns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RejectionKind {
    /// 429 / 418 / rate limit -> exchange-level 10s pause.
    RateLimit,
    /// PerpMargin / insufficient margin -> account-level 10s pause.
    InsufficientMargin,
    /// Oracle / OpenInterestCap / MinTradeNtl / PerpMaxPosition / 21753 / 21638 -> Auto symbol cooldown.
    AutoSymbolRestricted,
    /// Unknown / fatal error (counts toward consecutive_failures).
    Fatal,
}

/// Classify a strongly-typed [`RejectReason`] into one of the tiered cooldown classes.
///
/// Pure enum match with zero string `.contains(...)` parsing; venue-specific error
/// classification lives exclusively in `crates/venues`.
pub fn classify_reject_reason(
    reason: Option<RejectReason>,
    is_auto_mode: bool,
) -> RejectionKind {
    match reason {
        Some(RejectReason::RateLimited) => RejectionKind::RateLimit,
        Some(RejectReason::InsufficientMargin) => RejectionKind::InsufficientMargin,
        Some(RejectReason::SymbolRestricted | RejectReason::MinNotional) if is_auto_mode => {
            RejectionKind::AutoSymbolRestricted
        }
        _ => RejectionKind::Fatal,
    }
}

#[derive(Default)]
struct CooldownState {
    exchange_until: HashMap<String, i64>,
    account_until: HashMap<String, i64>,
    /// `(strategy_id, base_symbol)` -> cooldown expiry ms
    symbol_until: HashMap<(String, String), i64>,
    /// `strategy_id` -> cooldown expiry ms (after 3x IOC zero fill or rescue)
    strategy_until: HashMap<String, i64>,
    /// `strategy_id` -> consecutive IOC zero-fill count
    ioc_zero_streak: HashMap<String, u32>,
    /// `(strategy_id, pair_key)` -> last `(book_a.ts, book_b.ts)` sent
    last_send_book_ts: HashMap<(String, String), (i64, i64)>,
}

/// Coordinates book-snapshot deduplication and all 4 tiered cooldown scopes.
#[derive(Default)]
pub struct SpreadCooldownGuard {
    state: Mutex<CooldownState>,
}

impl SpreadCooldownGuard {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if this exact `(book_a_ts, book_b_ts)` pair was already sent
    /// for `(strategy_id, pair_key)`.
    pub fn is_duplicate_book_snapshot(
        &self,
        strategy_id: &str,
        pair_key: &str,
        book_a_ts: i64,
        book_b_ts: i64,
    ) -> bool {
        let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        g.last_send_book_ts
            .get(&(strategy_id.to_string(), pair_key.to_string()))
            .is_some_and(|&(a, b)| a == book_a_ts && b == book_b_ts)
    }

    /// Record the book snapshot timestamps used for a dual-leg order send.
    pub fn mark_book_snapshot_sent(
        &self,
        strategy_id: &str,
        pair_key: &str,
        book_a_ts: i64,
        book_b_ts: i64,
    ) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_send_book_ts
            .insert(
                (strategy_id.to_string(), pair_key.to_string()),
                (book_a_ts, book_b_ts),
            );
    }

    /// Check if strategy/exchange/account is currently paused; returns human reason if paused.
    pub fn active_pause_reason(
        &self,
        strategy_id: &str,
        exchange_a: &str,
        exchange_b: &str,
        account_a: &str,
        account_b: &str,
        now_ms: i64,
    ) -> Option<String> {
        let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        fn venue_label(ex: &str) -> &str {
            match ex {
                "hyperliquid" => "Hyperliquid",
                "entropy" => "Entropy",
                "lighter" => "Lighter",
                "lighter_robinhood" => "RH Lighter",
                "arcus" => "Arcus",
                "ondoperps" => "Ondo Perps",
                other => other,
            }
        }
        for ex in [exchange_a, exchange_b] {
            if let Some(&until) = g.exchange_until.get(ex)
                && until > now_ms
            {
                return Some(format!(
                    "{} 限频暂停中（剩余 {:.1}s）",
                    venue_label(ex),
                    (until - now_ms) as f64 / 1000.0
                ));
            }
        }
        for (acc, leg_label, ex) in [(account_a, "A 腿", exchange_a), (account_b, "B 腿", exchange_b)] {
            if let Some(&until) = g.account_until.get(acc)
                && until > now_ms
            {
                return Some(format!(
                    "{leg_label}（{}）保证金不足暂停中（剩余 {:.1}s）",
                    venue_label(ex),
                    (until - now_ms) as f64 / 1000.0
                ));
            }
        }
        if let Some(&until) = g.strategy_until.get(strategy_id)
            && until > now_ms
        {
            return Some(format!(
                "策略冷却中（剩余 {:.1}s）",
                (until - now_ms) as f64 / 1000.0
            ));
        }
        None
    }

    /// True if `base_symbol` is currently cooled down for `strategy_id` in Auto mode.
    pub fn is_symbol_cooled_down(&self, strategy_id: &str, base_symbol: &str, now_ms: i64) -> bool {
        let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        g.symbol_until
            .get(&(strategy_id.to_string(), base_symbol.to_string()))
            .is_some_and(|&until| until > now_ms)
    }

    /// Apply a tiered cooldown for a rejection. Returns `true` if handled as a non-fatal
    /// tiered cooldown (caller MUST NOT increment `consecutive_failures`).
    #[allow(clippy::too_many_arguments)]
    pub fn handle_rejection(
        &self,
        strategy_id: &str,
        exchange_id: &str,
        account_id: &str,
        base_symbol: &str,
        reason: Option<RejectReason>,
        is_auto_mode: bool,
        now_ms: i64,
    ) -> RejectionKind {
        let kind = classify_reject_reason(reason, is_auto_mode);
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match kind {
            RejectionKind::RateLimit => {
                g.exchange_until
                    .insert(exchange_id.to_string(), now_ms + TRANSIENT_PAUSE_MS);
            }
            RejectionKind::InsufficientMargin => {
                g.account_until
                    .insert(account_id.to_string(), now_ms + TRANSIENT_PAUSE_MS);
            }
            RejectionKind::AutoSymbolRestricted => {
                g.symbol_until.insert(
                    (strategy_id.to_string(), base_symbol.to_string()),
                    now_ms + AUTO_SYMBOL_COOLDOWN_MS,
                );
            }
            RejectionKind::Fatal => {}
        }
        kind
    }

    /// Record a dual-leg IOC zero-fill attempt. Triggers `cooldown_sec` strategy pause
    /// on the 3rd consecutive zero fill, without ever incrementing `consecutive_failures`.
    pub fn record_ioc_zero_fill(
        &self,
        strategy_id: &str,
        cooldown_sec: f64,
        now_ms: i64,
    ) -> bool {
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let streak = g.ioc_zero_streak.entry(strategy_id.to_string()).or_insert(0);
        *streak = streak.saturating_add(1);
        if *streak >= IOC_ZERO_FILL_STREAK_LIMIT {
            *streak = 0;
            let dur_ms = ((cooldown_sec.max(1.0)) * 1000.0) as i64;
            g.strategy_until
                .insert(strategy_id.to_string(), now_ms + dur_ms);
            return true;
        }
        false
    }

    /// Reset IOC zero-fill streak after any real fill.
    pub fn reset_ioc_zero_streak(&self, strategy_id: &str) {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .ioc_zero_streak
            .remove(strategy_id);
    }

    /// Trigger strategy `cooldown_sec` pause after a rescue event.
    pub fn trigger_rescue_cooldown(&self, strategy_id: &str, cooldown_sec: f64, now_ms: i64) {
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        g.ioc_zero_streak.remove(strategy_id);
        let dur_ms = ((cooldown_sec.max(1.0)) * 1000.0) as i64;
        g.strategy_until
            .insert(strategy_id.to_string(), now_ms + dur_ms);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_guard_reserves_headroom_and_expires_old_entries() {
        let guard = RateGuard::new(60_000);
        for i in 0..8 {
            assert!(guard.allow_open("acc-1", Some(10), 1, 1000 + i).is_ok());
        }
        assert!(guard.allow_open("acc-1", Some(10), 1, 2000).is_err());
        assert!(guard.allow_open("acc-1", Some(10), 1, 62_000).is_ok());
    }

    #[test]
    fn four_category_tiered_cooldowns_classify_accurately() {
        let cg = SpreadCooldownGuard::new();
        assert_eq!(
            cg.handle_rejection("s1", "hyperliquid", "a1", "BTC", Some(RejectReason::RateLimited), true, 1000),
            RejectionKind::RateLimit
        );
        assert!(cg.active_pause_reason("s1", "hyperliquid", "lighter", "a1", "a2", 5000).is_some());
        assert!(cg.active_pause_reason("s1", "hyperliquid", "lighter", "a1", "a2", 12_000).is_none());

        assert_eq!(
            cg.handle_rejection("s1", "hyperliquid", "a1", "BTC", Some(RejectReason::InsufficientMargin), true, 20_000),
            RejectionKind::InsufficientMargin
        );
        assert!(cg.active_pause_reason("s1", "hyperliquid", "lighter", "a1", "a2", 25_000).is_some());

        assert_eq!(
            cg.handle_rejection("s1", "hyperliquid", "a1", "HYPE", Some(RejectReason::SymbolRestricted), true, 30_000),
            RejectionKind::AutoSymbolRestricted
        );
        assert!(cg.is_symbol_cooled_down("s1", "HYPE", 40_000));
        assert!(!cg.is_symbol_cooled_down("s1", "BTC", 40_000));

        // Non-auto mode treats SymbolRestricted / MinNotional as Fatal; Unknown / None always Fatal.
        assert_eq!(
            classify_reject_reason(Some(RejectReason::SymbolRestricted), false),
            RejectionKind::Fatal
        );
        assert_eq!(
            classify_reject_reason(Some(RejectReason::MinNotional), true),
            RejectionKind::AutoSymbolRestricted
        );
        assert_eq!(
            classify_reject_reason(Some(RejectReason::MinNotional), false),
            RejectionKind::Fatal
        );
        assert_eq!(
            classify_reject_reason(Some(RejectReason::Unknown), true),
            RejectionKind::Fatal
        );
        assert_eq!(classify_reject_reason(None, true), RejectionKind::Fatal);

        // 3 consecutive IOC zero fills trigger strategy cooldown.
        assert!(!cg.record_ioc_zero_fill("s1", 10.0, 50_000));
        assert!(!cg.record_ioc_zero_fill("s1", 10.0, 51_000));
        assert!(cg.record_ioc_zero_fill("s1", 10.0, 52_000));
        assert!(cg.active_pause_reason("s1", "hyperliquid", "lighter", "a1", "a2", 55_000).is_some());
    }
}
