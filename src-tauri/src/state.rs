//! Global desktop application state (`AppState`).
//!
//! Assembles the 5 pure crates (`deun-core`, `deun-venues`, `deun-market-data`,
//! `deun-execution`, `deun-strategy`) together with local SQLite [`Storage`]
//! and an in-memory log ring buffer for the frontend console drawer.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use deun_core::TradeInfo;
use deun_execution::{
    AccountManager, ExecutionEngine, ExecutionEvent, OrderStore, ReconcileEngine,
};
use deun_market_data::{MarketCatalog, RealtimeEngine};
use deun_strategy::{PremiumStore, StrategyEvent, StrategyManager};
use deun_venues::common::now_ms;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::storage::Storage;

const MAX_LOGS: usize = 200;
const MAX_FILLS: usize = 500;

/// One log entry pushed to the frontend console drawer (`app://log`).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LogEntry {
    pub level: String,
    pub source: String,
    pub message: String,
    pub ts: i64,
}

/// Shared application state managed by Tauri.
pub struct AppState {
    pub data_dir: PathBuf,
    pub log_dir: PathBuf,
    pub portable: bool,
    pub storage: Arc<Storage>,
    pub catalog: Arc<MarketCatalog>,
    pub realtime: Arc<RealtimeEngine>,
    pub orders: Arc<OrderStore>,
    pub accounts: Arc<AccountManager>,
    pub reconcile: Arc<ReconcileEngine>,
    pub execution: Arc<ExecutionEngine>,
    pub strategies: Arc<StrategyManager>,
    pub logs: Arc<RwLock<VecDeque<LogEntry>>>,
    pub fills: Arc<RwLock<VecDeque<TradeInfo>>>,
    pub log_tx: broadcast::Sender<LogEntry>,
}

impl AppState {
    /// Initialize all subsystems synchronously on the main thread (P0-1: zero `tokio::spawn`).
    pub fn init(data_dir: PathBuf, portable: bool) -> Result<Arc<Self>, String> {
        let log_dir = data_dir.join("logs");
        let _ = std::fs::create_dir_all(&log_dir);

        let storage = Arc::new(Storage::open(&data_dir)?);

        // Point proxy resolution at `<data_dir>/proxy.json` (auto-falls back to Clash Verge / Windows system proxy).
        deun_venues::transport::proxy::set_proxy_config_path(data_dir.join("proxy.json"));

        let catalog = Arc::new(MarketCatalog::new());
        let saved_instruments = storage.load_instruments();
        if !saved_instruments.is_empty() {
            catalog.seed_instruments(saved_instruments);
        }

        let realtime = RealtimeEngine::new(Arc::clone(&catalog));

        let (exec_tx, _) = broadcast::channel::<ExecutionEvent>(512);
        let orders = Arc::new(OrderStore::new());
        orders.hydrate_snapshot(storage.load_orders_snapshot());

        let accounts = Arc::new(AccountManager::new(Arc::clone(&orders), exec_tx.clone()));
        let reconcile = Arc::new(ReconcileEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            exec_tx.clone(),
        ));
        let execution = Arc::new(ExecutionEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            Arc::clone(&catalog),
            Arc::clone(&reconcile),
            exec_tx,
        ));

        let (strat_tx, _) = broadcast::channel::<StrategyEvent>(256);
        let strategies = Arc::new(StrategyManager::new(
            Arc::clone(&execution),
            Arc::clone(&catalog),
            Arc::clone(&realtime),
            strat_tx,
        ));

        // Inject SQLite PremiumStore & hydrate recent 24h minute buckets (P1-3).
        let premium_store: Arc<dyn PremiumStore> = storage.clone();
        strategies.set_premium_store(premium_store);
        let _ = strategies.hydrate_premium_from_store();

        strategies
            .rounds()
            .hydrate_records(storage.load_strategy_records());
        let saved_strategies = storage.load_strategies();
        // P0-1: hydrate_instances ONLY loads configs into memory (no tokio::spawn).
        let pruned = strategies.hydrate_instances(saved_strategies);
        if pruned > 0 {
            let _ = storage.save_strategies(&strategies.export_instances());
        }

        let mut fills_buf = VecDeque::with_capacity(MAX_FILLS);
        for f in storage.load_fills().into_iter().take(MAX_FILLS) {
            fills_buf.push_back(f);
        }

        let (log_tx, _) = broadcast::channel(256);

        Ok(Arc::new(Self {
            data_dir,
            log_dir,
            portable,
            storage,
            catalog,
            realtime,
            orders,
            accounts,
            reconcile,
            execution,
            strategies,
            logs: Arc::new(RwLock::new(VecDeque::with_capacity(MAX_LOGS))),
            fills: Arc::new(RwLock::new(fills_buf)),
            log_tx,
        }))
    }

    pub fn push_log(&self, level: &str, source: &str, message: impl Into<String>) {
        let entry = LogEntry {
            level: level.to_string(),
            source: source.to_string(),
            message: message.into(),
            ts: now_ms(),
        };
        {
            let mut g = self.logs.write().unwrap_or_else(|e| e.into_inner());
            g.push_back(entry.clone());
            while g.len() > MAX_LOGS {
                g.pop_front();
            }
        }
        let _ = self.log_tx.send(entry);
    }

    pub fn recent_logs(&self) -> Vec<LogEntry> {
        self.logs
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    pub fn record_fill(&self, trade: TradeInfo) {
        let snapshot: Vec<TradeInfo> = {
            let mut g = self.fills.write().unwrap_or_else(|e| e.into_inner());
            g.push_front(trade);
            while g.len() > MAX_FILLS {
                g.pop_back();
            }
            g.iter().cloned().collect()
        };
        self.storage.save_fills(&snapshot);
    }

    pub fn recent_fills(&self) -> Vec<TradeInfo> {
        self.fills
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }
}
