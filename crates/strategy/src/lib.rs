//! `deun-strategy`: modular strategy base + isolated `"spread"` mean-reversion engine.
//!
//! Strictly unidirectional: depends only on `deun-core`, `deun-market-data`,
//! and `deun-execution` (never on SQLite or Tauri).
//!
//! Architecture:
//! - Generic strategy base (reusable by future strategies):
//!   - [`store`]: lightweight [`PremiumStore`] persistence trait (zero `rusqlite`).
//!   - [`runtime`]: [`StrategyManager`] lifecycle, per-strategy round locks, cooperative shutdown.
//!   - [`guard`]: 1-account-1-strategy exclusivity, account/WS/Unresolved health, 10s book freshness.
//!   - [`rescue`]: 5-step dust & single-leg exposure rescue engine.
//!   - [`round_tracker`]: authoritative filled-quantity round & realized PnL tracker.
//! - Isolated spread mean-reversion submodule:
//!   - [`spread`]: `config`, `signal`, `premium`, `pool`, `rate_guard`, `runner`.

use tokio::sync::broadcast;

// Generic strategy base
pub mod guard;
pub mod rescue;
pub mod round_tracker;
pub mod runtime;
pub mod store;

// Isolated mean-reversion spread strategy
pub mod spread;

// Backwards-compatible re-exports for upper layers (src-tauri & tests)
pub use guard::{
    BOOK_STALE_MS, check_account_health, check_book_freshness, check_strategy_account_conflict,
};
pub use rescue::{
    MAX_RESCUE_SLIPPAGE_BPS, RescueAction, RescueContext, RescueEngine, RescueResult,
    rescue_slippage_ladder,
};
pub use round_tracker::{ActiveRound, RoundTracker};
pub use runtime::{StrategyManager, StrategyRuntimeState};
pub use spread::config::{
    AutoPoolAnalysis, AutoPoolEntry, MAX_AUTO_RECORDING_SYMBOLS, PremiumAnalysis,
    SaveStrategyInput, SaveStrategyResult, SpreadParams, StrategyInstance, StrategyRecord,
    StrategyView, TriggerTier, prune_legacy_strategies, validate_spread_params,
};
pub use spread::pool::{
    AutoPool, POOL_SYNC_INTERVAL_MS, average_rank_percentiles, select_active_symbol,
};
pub use spread::premium::{
    MAX_MINUTE_BUCKETS, PREMIUM_TIERS_BPS, PremiumSample, PremiumTracker, WARMUP_MIN_MINUTES,
    floor_minute_ts,
};
pub use spread::rate_guard::{
    AUTO_SYMBOL_COOLDOWN_MS, IOC_ZERO_FILL_STREAK_LIMIT, RateGuard, RejectionKind,
    SpreadCooldownGuard, TRANSIENT_PAUSE_MS, classify_reject_reason,
};
pub use spread::signal::{
    DepthWalk, SpreadDirection, SpreadQuote, SpreadSignal, SpreadSignalEngine,
    align_close_qty_anti_dust, walk_depth,
};
pub use store::{PremiumMinuteRow, PremiumStore, RoundStore};

/// Outbound strategy events broadcast to the UI shell and persistence layer.
#[derive(Clone, Debug)]
pub enum StrategyEvent {
    ViewUpdated(Box<StrategyView>),
    RoundCompleted(Box<StrategyRecord>),
    Alert {
        strategy_id: String,
        level: String,
        message: String,
        ts: i64,
    },
}

/// Broadcast sender for [`StrategyEvent`]s.
pub type StrategyEventTx = broadcast::Sender<StrategyEvent>;
