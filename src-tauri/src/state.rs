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
use deun_strategy::{PremiumStore, RoundStore, StrategyEvent, StrategyManager};
use deun_venues::common::now_ms;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::logging::RollingFileWriter;
use crate::storage::Storage;

const MAX_LOGS: usize = 200;
const MAX_FILLS: usize = 500;

pub use deun_core::venue_display_name;

/// Map internal account WS connection status words to concise Chinese labels.
pub fn ws_status_zh(status: &str) -> &'static str {
    match status {
        "connected" => "已连接",
        "reconnecting" => "重连中",
        "degraded" => "已降级",
        "disconnected" => "已断开",
        "connecting" => "连接中",
        "error" => "异常",
        _ => "状态更新",
    }
}

/// Normalize log source tags to clean Chinese category labels.
pub fn normalize_log_source(source: &str) -> String {
    let s = source.trim();
    if s == "account" {
        "账户".to_string()
    } else if s == "market" {
        "行情".to_string()
    } else if s == "strategy" || s.starts_with("strategy:") {
        "策略".to_string()
    } else if s == "proxy" {
        "代理".to_string()
    } else if s == "system" {
        "系统".to_string()
    } else {
        s.to_string()
    }
}

fn short_id(id: &str) -> &str {
    if id.len() > 8 {
        &id[..8]
    } else {
        id
    }
}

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
    pub log_writer: RollingFileWriter,
}

impl AppState {
    /// Initialize all subsystems synchronously on the main thread (P0-1: zero `tokio::spawn`).
    pub fn init(data_dir: PathBuf, portable: bool) -> Result<Arc<Self>, String> {
        Self::init_with_logger(data_dir, portable, None)
    }

    /// Initialize all subsystems with an optional shared [`RollingFileWriter`].
    pub fn init_with_logger(
        data_dir: PathBuf,
        portable: bool,
        log_writer: Option<RollingFileWriter>,
    ) -> Result<Arc<Self>, String> {
        let log_dir = data_dir.join("logs");
        let _ = std::fs::create_dir_all(&log_dir);
        let log_writer = log_writer.unwrap_or_else(|| RollingFileWriter::new(log_dir.clone()));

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
        if let Ok(saved_accounts) = storage.list_accounts() {
            for acc in saved_accounts {
                accounts.set_account_fees(&acc.id, acc.maker_fee_pct, acc.taker_fee_pct);
            }
        }
        let reconcile = Arc::new(ReconcileEngine::new(
            Arc::clone(&accounts),
            Arc::clone(&orders),
            exec_tx.clone(),
        ));
        let execution = Arc::new(
            ExecutionEngine::new(
                Arc::clone(&accounts),
                Arc::clone(&orders),
                Arc::clone(&catalog),
                Arc::clone(&reconcile),
                exec_tx,
            )
            .with_realtime(Arc::clone(&realtime)),
        );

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

        // Inject SQLite RoundStore & hydrate in-flight open_rounds across restarts.
        let round_store: Arc<dyn RoundStore> = storage.clone();
        strategies.set_round_store(round_store);
        let _ = strategies.hydrate_open_rounds();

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
            log_writer,
        }))
    }

    /// Resolve a user-friendly account label (`"<交易所显示名> · <账户名称>"`),
    /// falling back to a short ID only if the account cannot be found.
    pub fn account_display_tag(&self, account_id: &str) -> String {
        if let Ok(rows) = self.storage.list_accounts()
            && let Some(acc) = rows.into_iter().find(|a| a.id == account_id)
        {
            return format!("{} · {}", venue_display_name(&acc.exchange_id), acc.label);
        }
        if let Some(ex) = self.accounts.get_exchange_id(account_id) {
            return format!("{} · {}", venue_display_name(&ex), short_id(account_id));
        }
        short_id(account_id).to_string()
    }

    /// Resolve a user-friendly strategy label (`"<交易所A>/<交易所B> · <标的或自动选币>"`),
    /// never exposing raw `strat-...` internal IDs.
    pub fn strategy_display_tag(&self, strategy_id: &str) -> String {
        if let Some(view) = self.strategies.get_view(strategy_id) {
            let inst = view.instance;
            let ex_a = venue_display_name(&inst.leg_a.exchange_id);
            let ex_b = venue_display_name(&inst.leg_b.exchange_id);
            let sym = if inst.mode == "auto" {
                inst.active_symbol
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or("自动选币")
            } else if !inst.leg_a.symbol.trim().is_empty() {
                inst.leg_a.symbol.as_str()
            } else {
                "价差策略"
            };
            return format!("{ex_a}/{ex_b} · {sym}");
        }
        short_id(strategy_id).to_string()
    }

    pub fn push_log(&self, level: &str, source: &str, message: impl Into<String>) {
        let raw_msg = message.into();
        let sanitized = if level.eq_ignore_ascii_case("warn") || level.eq_ignore_ascii_case("error")
        {
            deun_core::strip_urls(&raw_msg)
        } else {
            raw_msg
        };
        let entry = LogEntry {
            level: level.to_string(),
            source: normalize_log_source(source),
            message: sanitized,
            ts: now_ms(),
        };
        {
            let mut g = self.logs.write().unwrap_or_else(|e| e.into_inner());
            g.push_back(entry.clone());
            while g.len() > MAX_LOGS {
                g.pop_front();
            }
        }
        self.log_writer.append_line(&format!(
            "[{}] [{}] [{}] {}",
            entry.ts,
            entry.level.to_uppercase(),
            entry.source,
            entry.message
        ));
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

#[cfg(test)]
mod tests {
    use super::*;
    use deun_core::LegRef;
    use deun_strategy::{SpreadParams, StrategyInstance};

    #[test]
    fn display_tags_and_source_normalization_are_user_friendly() {
        assert_eq!(venue_display_name("hyperliquid"), "Hyperliquid");
        assert_eq!(venue_display_name("entropy"), "Entropy");
        assert_eq!(venue_display_name("lighter"), "Lighter");
        assert_eq!(venue_display_name("lighter_robinhood"), "RH Lighter");
        assert_eq!(venue_display_name("arcus"), "Arcus");
        assert_eq!(venue_display_name("ondoperps"), "Ondo Perps");

        assert_eq!(ws_status_zh("connected"), "已连接");
        assert_eq!(ws_status_zh("reconnecting"), "重连中");
        assert_eq!(ws_status_zh("degraded"), "已降级");
        assert_eq!(ws_status_zh("disconnected"), "已断开");

        assert_eq!(normalize_log_source("account"), "账户");
        assert_eq!(normalize_log_source("market"), "行情");
        assert_eq!(normalize_log_source("strategy"), "策略");
        assert_eq!(normalize_log_source("strategy:strat-123"), "策略");
        assert_eq!(normalize_log_source("proxy"), "代理");
        assert_eq!(normalize_log_source("system"), "系统");

        let dir =
            std::env::temp_dir().join(format!("deun-state-tags-test-{}", uuid::Uuid::new_v4()));
        let state = AppState::init(dir.clone(), false).expect("init AppState");

        let acc_id = "11111111-2222-3333-4444-555555555555".to_string();
        state
            .storage
            .create_account(
                acc_id.clone(),
                "T".into(),
                "ondoperps".into(),
                "***".into(),
                &serde_json::json!({"keyId": "k", "secret": "s"}),
                0.0,
                0.0,
            )
            .expect("create account");
        assert_eq!(state.account_display_tag(&acc_id), "Ondo Perps · T");
        assert_eq!(
            state.account_display_tag("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
            "aaaaaaaa"
        );

        state.strategies.hydrate_instances(vec![
            StrategyInstance {
                id: "strat-1765000001".into(),
                kind: "spread".into(),
                mode: "manual".into(),
                active_symbol: None,
                leg_a: LegRef {
                    account_id: acc_id.clone(),
                    exchange_id: "ondoperps".into(),
                    symbol: "NVDA".into(),
                },
                leg_b: LegRef {
                    account_id: "acc-b".into(),
                    exchange_id: "lighter_robinhood".into(),
                    symbol: "NVDA".into(),
                },
                params: SpreadParams::default(),
                enabled: false,
                record_only: false,
                created_at: 1,
            },
            StrategyInstance {
                id: "strat-1765000002".into(),
                kind: "spread".into(),
                mode: "auto".into(),
                active_symbol: None,
                leg_a: LegRef {
                    account_id: "acc-c".into(),
                    exchange_id: "hyperliquid".into(),
                    symbol: "".into(),
                },
                leg_b: LegRef {
                    account_id: "acc-d".into(),
                    exchange_id: "lighter".into(),
                    symbol: "".into(),
                },
                params: SpreadParams::default(),
                enabled: false,
                record_only: false,
                created_at: 2,
            },
        ]);

        assert_eq!(
            state.strategy_display_tag("strat-1765000001"),
            "Ondo Perps/RH Lighter · NVDA"
        );
        assert_eq!(
            state.strategy_display_tag("strat-1765000002"),
            "Hyperliquid/Lighter · 自动选币"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
