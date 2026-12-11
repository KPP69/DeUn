//! `deun-strategy`: mean-reversion cross-venue spread strategy engine.
//!
//! Strictly unidirectional: depends only on `deun-core`, `deun-market-data`,
//! and `deun-execution` (never on SQLite or Tauri). Only supports `"spread"`
//! (manual + auto modes); legacy `"spread_instant"` records are pruned on load.

use tokio::sync::broadcast;

pub mod config;
pub mod guard;
pub mod pool;
pub mod rescue;
pub mod round_tracker;
pub mod runtime;
pub mod signal;

pub use config::{
    AutoPoolAnalysis, AutoPoolEntry, MAX_AUTO_RECORDING_SYMBOLS, PremiumAnalysis,
    SaveStrategyInput, SaveStrategyResult, SpreadParams, StrategyInstance, StrategyRecord,
    StrategyView, TriggerTier, prune_legacy_strategies, validate_spread_params,
};
pub use guard::{
    RateGuard, check_account_health, check_strategy_account_conflict,
};
pub use pool::{AutoPool, PremiumSample};
pub use rescue::{RescueAction, RescueEngine, RescueResult};
pub use round_tracker::{ActiveRound, RoundTracker};
pub use runtime::{StrategyManager, StrategyRuntimeState};
pub use signal::{SpreadDirection, SpreadSignal, SpreadSignalEngine, SpreadQuote};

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
