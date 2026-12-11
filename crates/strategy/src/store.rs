//! Persistence abstraction for 1-minute aggregated spread premium buckets.
//!
//! Keeps `deun-strategy` completely decoupled from `rusqlite` / SQLite while
//! allowing the desktop shell (`src-tauri`) to back `PremiumTracker` with a
//! shared `premium_minutes` table.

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
