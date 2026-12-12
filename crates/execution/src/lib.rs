//! `deun-execution`: unified order lifecycle, account management, reconciliation,
//! and execution write gateway.
//!
//! Strictly unidirectional: depends only on `deun-core`, `deun-venues`, and
//! `deun-market-data` — never on SQLite, Tauri, or strategy code. Upper layers
//! subscribe to [`ExecutionEvent`] broadcasts and call snapshot/hydrate hooks
//! for persistence.

use deun_core::{AccountLive, OrderInfo, TradeInfo};
use tokio::sync::broadcast;

pub mod accounts;
pub mod engine;
pub mod orders;
pub mod reconcile;

pub use accounts::AccountManager;
pub use engine::{ExecutionEngine, ExecutionError};
pub use orders::{OrderSnapshot, OrderStore};
pub use reconcile::{
    DualLegPositionCheck, POST_FILL_GRACE_MS, RECONCILE_POLL_STEPS_MS, ReconcileEngine,
    ReconcileOutcome, UNKNOWN_OID_STRIKE_THRESHOLD, UNRESOLVED_UNKNOWN_OID_STRIKES,
};

/// Outbound execution broadcast events consumed by strategy engines and UI bridges.
#[derive(Clone, Debug)]
pub enum ExecutionEvent {
    AccountLiveUpdated(Box<AccountLive>),
    OrderUpdated(Box<OrderInfo>),
    FillApplied {
        trade: Box<TradeInfo>,
        order: Option<Box<OrderInfo>>,
    },
    ConnectionStateChanged {
        account_id: String,
        adapter_id: String,
        status: String,
        degraded: bool,
        error: Option<String>,
        ts: i64,
    },
}

/// Broadcast sender for [`ExecutionEvent`]s.
pub type ExecutionEventTx = broadcast::Sender<ExecutionEvent>;
