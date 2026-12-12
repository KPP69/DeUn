//! Persistence abstractions for `deun-strategy` (1-minute premium buckets & in-flight rounds).
//!
//! Keeps `deun-strategy` completely decoupled from `rusqlite` / SQLite while
//! allowing the desktop shell (`src-tauri`) to back `PremiumTracker` and
//! `RoundTracker` with local SQLite storage.

use std::collections::HashMap;

use crate::round_tracker::ActiveRound;

/// One persisted 1-minute spread bucket for a canonical `pair_key`.
#[derive(Clone, Debug, PartialEq)]
pub struct PremiumMinuteRow {
    pub pair_key: String,
    pub minute_ts: i64,
    pub mid_bps: f64,
    pub sell_a_buy_b_bps: f64,
    pub buy_a_sell_b_bps: f64,
}

/// Storage port injected into [`crate::StrategyManager`] for 24h premium
/// sample hydration, non-blocking minute persistence, and retention pruning.
pub trait PremiumStore: Send + Sync {
    /// Load all minute buckets with `minute_ts >= since_ms` ordered by `minute_ts ASC`.
    fn load_recent_minutes(&self, since_ms: i64) -> Result<Vec<PremiumMinuteRow>, String>;

    /// Persist or update a single 1-minute bucket (must be non-blocking for callers).
    fn upsert_minute(&self, row: PremiumMinuteRow);

    /// Delete minute buckets strictly older than `cutoff_ms`, returning deleted row count.
    fn prune_older_than(&self, cutoff_ms: i64) -> Result<usize, String>;
}

/// Storage port injected into [`crate::StrategyManager`] for persisting in-flight
/// [`ActiveRound`] state across desktop restarts so cost basis, fees, and opened_at
/// survive crashes or restarts.
pub trait RoundStore: Send + Sync {
    /// Load persisted in-flight rounds keyed by `strategy_id`.
    fn load_open_rounds(&self) -> Result<HashMap<String, ActiveRound>, String>;

    /// Persist the full map of currently open rounds (non-blocking or fast local write).
    fn save_open_rounds(&self, rounds: &HashMap<String, ActiveRound>) -> Result<(), String>;
}
