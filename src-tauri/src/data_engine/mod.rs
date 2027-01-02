use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::sync::Mutex;

pub mod realtime;
mod summary_tracker;
use summary_tracker::{DailySummaryTracker, FillContrib, FillScalarRow, StrategyContrib, SummaryDelta};

use crate::portable::PortablePaths;

/// Full-day trading summary computed directly in SQLite from local midnight `start_ms`.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct TodayTradingSummary {
    pub volume_usd: f64,
    #[cfg_attr(test, ts(type = "number"))]
    pub fill_count: u64,
    pub total_fee_usd: f64,
    #[cfg_attr(test, ts(type = "number"))]
    pub fee_known_count: u64,
    #[cfg_attr(test, ts(type = "number"))]
    pub fee_missing_count: u64,
    pub fee_known_volume_usd: f64,
    pub realized_pnl_usd: f64,
    #[cfg_attr(test, ts(type = "number"))]
    pub round_count: u64,
    #[cfg_attr(test, ts(type = "number"))]
    pub rescue_count: u64,
}

/// Persisted closed-round PnL & execution summary for a strategy instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct StrategyRecord {
    pub id: String,
    pub strategy_id: String,
    pub strategy_kind: String,
    pub symbol: String,
    pub exchange_a: String,
    pub exchange_b: String,
    #[cfg_attr(test, ts(type = "number"))]
    pub opened_at: i64,
    #[cfg_attr(test, ts(type = "number"))]
    pub closed_at: i64,
    pub notional_usd: f64,
    pub fee_usd: f64,
    pub net_pnl_usd: f64,
    pub return_pct: f64,
    pub close_reason: String,
}

const ORDER_WRITER_BACKLOG_WARN_THRESHOLD: usize = 4096;
const ORDER_WRITER_CRITICAL_BACKLOG: usize = 65_536;
static NEXT_DATA_ENGINE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

enum OrderWriteCmd {
    Save(Box<crate::core::types::OrderInfo>),
    SaveFills {
        cloid: String,
        replace_local: bool,
        target_accounts: Vec<String>,
        fills: Vec<crate::core::types::TradeInfo>,
    },
    DeleteLocalFills {
        account_id: String,
        cloid: String,
        trade_ids: Vec<String>,
    },
    #[cfg(test)]
    Batch(Vec<OrderWriteCmd>),
    Flush(std::sync::mpsc::SyncSender<Result<(), String>>),
}

type PriorityWriteOp = (
    Box<dyn FnOnce(&mut Connection) -> Result<SummaryDelta, String> + Send>,
    std::sync::mpsc::SyncSender<Result<(), String>>,
);

impl OrderWriteCmd {
    fn has_writes(&self) -> bool {
        match self {
            Self::Save(_)
            | Self::SaveFills { .. }
            | Self::DeleteLocalFills { .. }
            => true,
            #[cfg(test)]
            Self::Batch(cmds) => cmds.iter().any(Self::has_writes),
            Self::Flush(_) => false,
        }
    }

    fn deliver_flushes(self, pending_err: &Option<String>, delivered: &mut bool) {
        match self {
            Self::Flush(ack) => {
                let res = match pending_err {
                    Some(e) => Err(e.clone()),
                    None => Ok(()),
                };
                if ack.send(res).is_ok() {
                    *delivered = true;
                }
            }
            #[cfg(test)]
            Self::Batch(cmds) => {
                for cmd in cmds {
                    cmd.deliver_flushes(pending_err, delivered);
                }
            }
            Self::Save(_) | Self::SaveFills { .. } | Self::DeleteLocalFills { .. } => {}
        }
    }
}

pub(crate) type AccountFeesCache = (u64, Option<std::collections::HashMap<String, (f64, f64)>>);

pub struct DataEngine {
    instance_id: u64,
    pub conn: Mutex<Connection>,
    /// Dedicated `query_only=ON` reader connection so read queries do not contend with write locks.
    read_conn: Mutex<Connection>,
    pub paths: PortablePaths,
    /// Dedicated background single-writer (`deun-db-writer`) for `order_history`, `trade_fills`, and `strategy_records`.
    order_writer: Mutex<std::sync::mpsc::Sender<OrderWriteCmd>>,
    /// High-priority synchronous lane on `deun-db-writer` drained ahead of normal batches.
    priority_writer: Mutex<std::sync::mpsc::Sender<PriorityWriteOp>>,
    order_writer_pending: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    /// Incremental `i128` fixed-point tracker for today's trading summary (commit-then-push).
    summary_tracker: std::sync::Arc<Mutex<DailySummaryTracker>>,
    summary_tx: tokio::sync::watch::Sender<(u64, TodayTradingSummary)>,
    /// Serializes blocking fallback SQLite writes when the background writer has disconnected.
    fallback_write_lock: std::sync::Arc<Mutex<()>>,
    pub(crate) account_fees_cache: Mutex<AccountFeesCache>,
    #[cfg(test)]
    writer_started: std::sync::Arc<(Mutex<usize>, std::sync::Condvar)>,
    #[cfg(test)]
    writer_batches: std::sync::Arc<(Mutex<usize>, std::sync::Condvar)>,
}

fn is_sqlite_busy_or_locked(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(e, _)
            if matches!(
                e.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            )
    )
}

fn collect_batch_cloids(batch: &[OrderWriteCmd], out: &mut Vec<String>) {
    for cmd in batch {
        match cmd {
            OrderWriteCmd::Save(o) => out.push(o.client_order_id.clone()),
            OrderWriteCmd::SaveFills { cloid, .. }
            | OrderWriteCmd::DeleteLocalFills { cloid, .. } => out.push(cloid.clone()),
            #[cfg(test)]
            OrderWriteCmd::Batch(cmds) => collect_batch_cloids(cmds, out),
            OrderWriteCmd::Flush(_) => {}
        }
    }
}

fn read_fill_contrib_from_row(row: &rusqlite::Row<'_>) -> Result<FillContrib, rusqlite::Error> {
    let trade_id: String = row.get(0)?;
    let client_order_id: String = row.get(1)?;
    let timestamp: i64 = row.get(2)?;
    let account_id: String = row.get(3)?;
    let order_id: String = row.get(4)?;
    let is_local_i: i64 = row.get(5)?;
    let price: f64 = row.get(6)?;
    let quantity: f64 = row.get(7)?;
    let fee: Option<f64> = row.get(8)?;
    let fee_currency: String = row.get(9)?;
    let is_local = is_local_i != 0 || trade_id.starts_with("local:");
    Ok(FillContrib::from_row(FillScalarRow {
        trade_id,
        account_id,
        client_order_id,
        order_id,
        is_local,
        timestamp,
        price,
        quantity,
        fee,
        fee_currency: &fee_currency,
    }))
}

fn execute_order_write_batch_once(
    conn: &mut Connection,
    batch: &[OrderWriteCmd],
) -> Result<SummaryDelta, (String, bool)> {
    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .map_err(|e| (format!("开启事务失败：{e}"), is_sqlite_busy_or_locked(&e)))?;
    {
        let mut save_stmt = tx
            .prepare_cached(
                "INSERT INTO order_history(id, account_id, exchange_id, symbol, updated_at, payload_json, status, filled_qty, avg_fill_px)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(id) DO UPDATE SET
                   account_id = excluded.account_id,
                   exchange_id = excluded.exchange_id,
                   symbol = excluded.symbol,
                   updated_at = MAX(order_history.updated_at, excluded.updated_at),
                   payload_json = excluded.payload_json,
                   status = excluded.status,
                   filled_qty = excluded.filled_qty,
                   avg_fill_px = excluded.avg_fill_px
                 WHERE (order_history.account_id = '' OR excluded.account_id = '' OR order_history.account_id = excluded.account_id)
                   AND NOT (
                       order_history.status IN ('filled', 'canceled', 'rejected', 'failed', 'expired')
                       AND COALESCE(excluded.status, '') != order_history.status
                     )
                   AND NOT (
                       excluded.updated_at >= order_history.updated_at
                       AND COALESCE(excluded.filled_qty, 0.0) < COALESCE(order_history.filled_qty, 0.0)
                     )
                   AND (
                       excluded.updated_at > order_history.updated_at
                       OR (
                         excluded.updated_at = order_history.updated_at
                         AND COALESCE(excluded.filled_qty, 0.0) >= COALESCE(order_history.filled_qty, 0.0)
                       )
                       OR (
                         COALESCE(order_history.status, '') NOT IN ('filled', 'canceled', 'rejected', 'failed', 'expired')
                         AND excluded.status IN ('filled', 'canceled', 'rejected', 'failed', 'expired')
                         AND COALESCE(excluded.filled_qty, 0.0) >= COALESCE(order_history.filled_qty, 0.0)
                       )
                       OR (
                         order_history.avg_fill_px IS NULL
                         AND excluded.avg_fill_px IS NOT NULL
                         AND excluded.updated_at >= order_history.updated_at
                         AND COALESCE(excluded.filled_qty, 0.0) >= COALESCE(order_history.filled_qty, 0.0)
                       )
                     )
                   AND NOT (
                       excluded.updated_at >= order_history.updated_at
                       AND COALESCE(excluded.filled_qty, 0.0) = COALESCE(order_history.filled_qty, 0.0)
                       AND excluded.avg_fill_px IS NULL
                       AND order_history.avg_fill_px IS NOT NULL
                     )
                   AND NOT (
                       order_history.status = 'partially_filled'
                       AND COALESCE(excluded.status, '') IN ('open', 'submitted', 'pending', 'unresolved')
                     )
                   AND NOT (
                       order_history.status = 'open'
                       AND COALESCE(excluded.status, '') IN ('submitted', 'pending', 'unresolved')
                     )",
            )
            .map_err(|e| {
                (
                    format!("预编译 order_history 写入失败：{e}"),
                    is_sqlite_busy_or_locked(&e),
                )
            })?;
        let mut sel_local = tx
            .prepare_cached(
                "SELECT trade_id, client_order_id, timestamp, account_id, order_id, is_local, price, quantity, fee, fee_currency
                 FROM trade_fills
                 WHERE client_order_id = ?1 AND is_local = 1 AND (?2 = '' OR account_id IN ('', ?2))",
            )
            .map_err(|e| {
                (
                    format!("预编译 trade_fills 本地查询失败：{e}"),
                    is_sqlite_busy_or_locked(&e),
                )
            })?;
        let mut del_local = tx
            .prepare_cached(
                "DELETE FROM trade_fills WHERE client_order_id = ?1 AND is_local = 1 AND (?2 = '' OR account_id IN ('', ?2))",
            )
            .map_err(|e| {
                (
                    format!("预编译 trade_fills 删除失败：{e}"),
                    is_sqlite_busy_or_locked(&e),
                )
            })?;
        let mut sel_local_id = tx
            .prepare_cached(
                "SELECT trade_id, client_order_id, timestamp, account_id, order_id, is_local, price, quantity, fee, fee_currency
                 FROM trade_fills
                 WHERE client_order_id = ?1 AND (trade_id = ?2 OR (?3 != '' AND trade_id = 'local:' || ?3 || ':' || substr(?2, 7))) AND is_local = 1 AND (?3 = '' OR account_id = ?3)",
            )
            .map_err(|e| {
                (
                    format!("预编译 trade_fills 定向查询失败：{e}"),
                    is_sqlite_busy_or_locked(&e),
                )
            })?;
        let mut del_local_id = tx
            .prepare_cached(
                "DELETE FROM trade_fills WHERE client_order_id = ?1 AND (trade_id = ?2 OR (?3 != '' AND trade_id = 'local:' || ?3 || ':' || substr(?2, 7))) AND is_local = 1 AND (?3 = '' OR account_id = ?3)",
            )
            .map_err(|e| {
                (
                    format!("预编译 trade_fills 定向删除失败：{e}"),
                    is_sqlite_busy_or_locked(&e),
                )
            })?;
        let mut has_real_fill = tx
            .prepare_cached(
                "SELECT 1 FROM trade_fills WHERE client_order_id = ?1 AND is_local = 0 AND (?2 = '' OR account_id IN ('', ?2)) LIMIT 1",
            )
            .map_err(|e| {
                (
                    format!("预编译 trade_fills 查重失败：{e}"),
                    is_sqlite_busy_or_locked(&e),
                )
            })?;
        let mut sel_existing_fill = tx
            .prepare_cached(
                "SELECT trade_id, client_order_id, timestamp, account_id, order_id, is_local, price, quantity, fee, fee_currency
                 FROM trade_fills
                 WHERE trade_id = ?1",
            )
            .map_err(|e| {
                (
                    format!("预编译 trade_fills 旧行查询失败：{e}"),
                    is_sqlite_busy_or_locked(&e),
                )
            })?;
        let mut ins_fill = tx
            .prepare_cached(
                "INSERT INTO trade_fills(trade_id, client_order_id, exchange_id, timestamp, payload_json, account_id, order_id, is_local, price, quantity, fee, fee_currency)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
                 ON CONFLICT(trade_id) DO UPDATE SET
                   client_order_id = excluded.client_order_id,
                   exchange_id = excluded.exchange_id,
                   timestamp = excluded.timestamp,
                   payload_json = excluded.payload_json,
                   account_id = excluded.account_id,
                   order_id = excluded.order_id,
                   is_local = excluded.is_local,
                   price = excluded.price,
                   quantity = excluded.quantity,
                   fee = excluded.fee,
                   fee_currency = excluded.fee_currency
                 WHERE excluded.timestamp >= trade_fills.timestamp",
            )
            .map_err(|e| {
                (
                    format!("预编译 trade_fills 写入失败：{e}"),
                    is_sqlite_busy_or_locked(&e),
                )
            })?;

        // Canonicalization is shared with `migrate_schema` via module-level `canonical_fill_trade_id`.

        struct BatchStmts<'a, 'tx> {
            save_stmt: &'a mut rusqlite::CachedStatement<'tx>,
            sel_local: &'a mut rusqlite::CachedStatement<'tx>,
            del_local: &'a mut rusqlite::CachedStatement<'tx>,
            sel_local_id: &'a mut rusqlite::CachedStatement<'tx>,
            del_local_id: &'a mut rusqlite::CachedStatement<'tx>,
            has_real_fill: &'a mut rusqlite::CachedStatement<'tx>,
            sel_existing_fill: &'a mut rusqlite::CachedStatement<'tx>,
            ins_fill: &'a mut rusqlite::CachedStatement<'tx>,
        }

        fn apply_cmd(
            cmd: &OrderWriteCmd,
            stmts: &mut BatchStmts<'_, '_>,
            delta: &mut SummaryDelta,
        ) -> Result<(), (String, bool)> {
            match cmd {
                OrderWriteCmd::Save(o) => {
                    let payload = serde_json::to_string(o.as_ref())
                        .map_err(|e| (format!("序列化订单 {} 失败：{e}", o.client_order_id), false))?;
                    let status_str = match o.status {
                        crate::core::types::OrderStatus::Pending => "pending",
                        crate::core::types::OrderStatus::Submitted => "submitted",
                        crate::core::types::OrderStatus::Open => "open",
                        crate::core::types::OrderStatus::PartiallyFilled => "partially_filled",
                        crate::core::types::OrderStatus::Filled => "filled",
                        crate::core::types::OrderStatus::Rejected => "rejected",
                        crate::core::types::OrderStatus::Canceled => "canceled",
                        crate::core::types::OrderStatus::Expired => "expired",
                        crate::core::types::OrderStatus::Failed => "failed",
                        crate::core::types::OrderStatus::Unresolved => "unresolved",
                    };
                    stmts
                        .save_stmt
                        .execute(params![
                            o.client_order_id,
                            o.account_id,
                            o.exchange_id,
                            o.symbol,
                            o.updated_at,
                            payload,
                            status_str,
                            o.filled_quantity,
                            o.average_fill_price
                        ])
                        .map_err(|e| {
                            (
                                format!("写入 order_history({}) 失败：{e}", o.client_order_id),
                                is_sqlite_busy_or_locked(&e),
                            )
                        })?;
                }
                OrderWriteCmd::SaveFills {
                    cloid,
                    replace_local,
                    target_accounts,
                    fills,
                } => {
                    if *replace_local && !cloid.is_empty() {
                        let mut scoped_accts: Vec<&str> = target_accounts
                            .iter()
                            .filter(|a| !a.is_empty())
                            .map(String::as_str)
                            .chain(
                                fills
                                    .iter()
                                    .filter(|f| !f.account_id.is_empty())
                                    .map(|f| f.account_id.as_str()),
                            )
                            .collect();
                        scoped_accts.sort_unstable();
                        scoped_accts.dedup();
                        let targets: Vec<&str> = if scoped_accts.is_empty() {
                            vec![""]
                        } else {
                            scoped_accts
                        };
                        for acct in targets {
                            {
                                let rows = stmts
                                    .sel_local
                                    .query_map(params![cloid, acct], read_fill_contrib_from_row)
                                    .map_err(|e| {
                                        (
                                            format!("查询待删本地成交({cloid})失败：{e}"),
                                            is_sqlite_busy_or_locked(&e),
                                        )
                                    })?;
                                for r in rows {
                                    let contrib = r.map_err(|e| {
                                        (
                                            format!("读取待删本地成交({cloid})失败：{e}"),
                                            is_sqlite_busy_or_locked(&e),
                                        )
                                    })?;
                                    delta.removed_fills.push(contrib);
                                }
                            }
                            stmts.del_local.execute(params![cloid, acct]).map_err(|e| {
                                (
                                    format!("清理本地成交({cloid})失败：{e}"),
                                    is_sqlite_busy_or_locked(&e),
                                )
                            })?;
                        }
                    }
                    let mut batch_real_accts: std::collections::HashSet<&str> = fills
                        .iter()
                        .filter(|f| !canonical_fill_trade_id(f, cloid).starts_with("local:"))
                        .map(|f| f.account_id.as_str())
                        .collect();
                    let mut db_real_cache: std::collections::HashMap<&str, bool> =
                        std::collections::HashMap::new();
                    for f in fills {
                        let canonical_id = canonical_fill_trade_id(f, cloid);
                        let is_local = canonical_id.starts_with("local:");
                        if is_local {
                            let acct = f.account_id.as_str();
                            let real_in_batch = batch_real_accts.contains(acct)
                                || (!acct.is_empty() && batch_real_accts.contains(""))
                                || (acct.is_empty() && !batch_real_accts.is_empty());
                            let real_in_db = if real_in_batch || cloid.is_empty() {
                                false
                            } else if let Some(&cached) = db_real_cache.get(acct) {
                                cached
                            } else {
                                let found = stmts
                                    .has_real_fill
                                    .query_row(params![cloid, acct], |_| Ok(()))
                                    .optional()
                                    .map_err(|e| {
                                        (
                                            format!("查询真实成交({cloid})失败：{e}"),
                                            is_sqlite_busy_or_locked(&e),
                                        )
                                    })?
                                    .is_some();
                                db_real_cache.insert(acct, found);
                                found
                            };
                            if real_in_batch || real_in_db {
                                continue;
                            }
                        } else {
                            batch_real_accts.insert(f.account_id.as_str());
                        }
                        let old_row = stmts
                            .sel_existing_fill
                            .query_row(params![canonical_id], read_fill_contrib_from_row)
                            .optional()
                            .map_err(|e| {
                                (
                                    format!("查询旧成交({canonical_id})失败：{e}"),
                                    is_sqlite_busy_or_locked(&e),
                                )
                            })?;
                        let payload = serde_json::to_string(f)
                            .map_err(|e| (format!("序列化成交 {canonical_id} 失败：{e}"), false))?;
                        let fee_cur = f.fee_currency.as_deref().unwrap_or("");
                        let changed = stmts
                            .ins_fill
                            .execute(params![
                                canonical_id,
                                cloid,
                                f.exchange_id,
                                f.timestamp,
                                payload,
                                f.account_id,
                                f.order_id,
                                if is_local { 1i64 } else { 0i64 },
                                f.price,
                                f.quantity,
                                f.fee,
                                fee_cur,
                            ])
                            .map_err(|e| {
                                (
                                    format!("写入 trade_fills({canonical_id}) 失败：{e}"),
                                    is_sqlite_busy_or_locked(&e),
                                )
                            })?;
                        if changed > 0 {
                            let new_contrib = FillContrib::from_trade_info(canonical_id, cloid, f);
                            delta.upserted_fills.push((old_row, new_contrib));
                        }
                    }
                }
                OrderWriteCmd::DeleteLocalFills { account_id, cloid, trade_ids } => {
                    if !cloid.is_empty() {
                        for tid in trade_ids {
                            if tid.starts_with("local:") {
                                {
                                    let rows = stmts
                                        .sel_local_id
                                        .query_map(
                                            params![cloid, tid, account_id],
                                            read_fill_contrib_from_row,
                                        )
                                        .map_err(|e| {
                                            (
                                                format!("定向查询 local trade_fills({cloid}/{tid}) 失败：{e}"),
                                                is_sqlite_busy_or_locked(&e),
                                            )
                                        })?;
                                    for r in rows {
                                        let contrib = r.map_err(|e| {
                                            (
                                                format!("读取 local trade_fills({cloid}/{tid}) 失败：{e}"),
                                                is_sqlite_busy_or_locked(&e),
                                            )
                                        })?;
                                        delta.removed_fills.push(contrib);
                                    }
                                }
                                stmts.del_local_id.execute(params![cloid, tid, account_id]).map_err(|e| {
                                    (
                                        format!("定向清理 local trade_fills({cloid}/{tid}) 失败：{e}"),
                                        is_sqlite_busy_or_locked(&e),
                                    )
                                })?;
                            }
                        }
                    }
                }
                #[cfg(test)]
                OrderWriteCmd::Batch(cmds) => {
                    for inner in cmds {
                        apply_cmd(inner, stmts, delta)?;
                    }
                }
                OrderWriteCmd::Flush(_) => {}
            }
            Ok(())
        }

        let mut stmts = BatchStmts {
            save_stmt: &mut save_stmt,
            sel_local: &mut sel_local,
            del_local: &mut del_local,
            sel_local_id: &mut sel_local_id,
            del_local_id: &mut del_local_id,
            has_real_fill: &mut has_real_fill,
            sel_existing_fill: &mut sel_existing_fill,
            ins_fill: &mut ins_fill,
        };
        let mut delta = SummaryDelta::default();
        for cmd in batch {
            apply_cmd(cmd, &mut stmts, &mut delta)?;
        }
        drop(save_stmt);
        drop(sel_local);
        drop(del_local);
        drop(sel_local_id);
        drop(del_local_id);
        drop(has_real_fill);
        drop(sel_existing_fill);
        drop(ins_fill);
        tx.commit()
            .map_err(|e| (format!("提交事务失败：{e}"), is_sqlite_busy_or_locked(&e)))?;
        Ok(delta)
    }
}

const ORDER_WRITE_MAX_RETRIES: u32 = 2;
const ORDER_WRITE_RETRY_BACKOFF: std::time::Duration = std::time::Duration::from_millis(50);

fn execute_order_write_batch(
    conn: &mut Connection,
    batch: &[OrderWriteCmd],
) -> Result<SummaryDelta, String> {
    let mut attempt = 0u32;
    loop {
        match execute_order_write_batch_once(conn, batch) {
            Ok(delta) => return Ok(delta),
            Err((msg, retryable)) if retryable && attempt < ORDER_WRITE_MAX_RETRIES => {
                attempt += 1;
                tracing::warn!(
                    "[order_history] transient SQLite busy/locked (retry {attempt}/{ORDER_WRITE_MAX_RETRIES}): {msg}"
                );
                std::thread::sleep(ORDER_WRITE_RETRY_BACKOFF);
            }
            Err((msg, false)) if batch.len() > 1 => {
                tracing::warn!(
                    "[order_history] non-retryable batch error ({msg}); isolating {} command(s) individually",
                    batch.len()
                );
                let mut first_err: Option<String> = None;
                let mut combined = SummaryDelta::default();
                for cmd in batch {
                    match execute_order_write_batch_once(conn, std::slice::from_ref(cmd)) {
                        Ok(d) => {
                            combined.removed_fills.extend(d.removed_fills);
                            combined.upserted_fills.extend(d.upserted_fills);
                            combined.upserted_records.extend(d.upserted_records);
                        }
                        Err((single_err, _)) => {
                            let mut cloids = Vec::new();
                            collect_batch_cloids(std::slice::from_ref(cmd), &mut cloids);
                            if !cloids.is_empty() {
                                tracing::error!(
                                    "[order_history] dropping isolated order/fill write(s) client_order_ids={:?}: {single_err}",
                                    cloids
                                );
                            }
                            if first_err.is_none() {
                                first_err = Some(single_err);
                            }
                        }
                    }
                }
                return match first_err {
                    Some(e) => Err(e),
                    None => Ok(combined),
                };
            }
            Err((msg, _)) => {
                let mut cloids = Vec::new();
                collect_batch_cloids(batch, &mut cloids);
                if !cloids.is_empty() {
                    tracing::error!(
                        "[order_history] dropping {} order/fill write(s) client_order_ids={:?}: {msg}",
                        cloids.len(),
                        cloids
                    );
                }
                return Err(msg);
            }
        }
    }
}

struct WriterChannels {
    batch_tx: std::sync::mpsc::Sender<OrderWriteCmd>,
    priority_tx: std::sync::mpsc::Sender<PriorityWriteOp>,
}

fn publish_committed_delta(
    tracker: &Mutex<DailySummaryTracker>,
    summary_tx: &tokio::sync::watch::Sender<(u64, TodayTradingSummary)>,
    delta: SummaryDelta,
) {
    if delta.is_empty() {
        return;
    }
    let updated = {
        let mut guard = crate::core::util::lock_recover(tracker);
        guard.apply_committed_delta(delta)
    };
    if let Some((seq, summary)) = updated {
        summary_tx.send_replace((seq, summary));
    }
}

fn drain_priority_ops(
    conn: &mut Connection,
    prio_rx: &std::sync::mpsc::Receiver<PriorityWriteOp>,
    tracker: &Mutex<DailySummaryTracker>,
    summary_tx: &tokio::sync::watch::Sender<(u64, TodayTradingSummary)>,
) {
    while let Ok((op, ack)) = prio_rx.try_recv() {
        match op(conn) {
            Ok(delta) => {
                publish_committed_delta(tracker, summary_tx, delta);
                let _ = ack.send(Ok(()));
            }
            Err(e) => {
                let _ = ack.send(Err(e));
            }
        }
    }
}

fn spawn_order_history_writer(
    db_path: std::path::PathBuf,
    pending: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    summary_tracker: std::sync::Arc<Mutex<DailySummaryTracker>>,
    summary_tx: tokio::sync::watch::Sender<(u64, TodayTradingSummary)>,
    #[cfg(test)] writer_started: std::sync::Arc<(Mutex<usize>, std::sync::Condvar)>,
    #[cfg(test)] writer_batches: std::sync::Arc<(Mutex<usize>, std::sync::Condvar)>,
) -> Result<WriterChannels, String> {
    let (tx, rx) = std::sync::mpsc::channel::<OrderWriteCmd>();
    let (prio_tx, prio_rx) = std::sync::mpsc::channel::<PriorityWriteOp>();
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel::<Result<(), String>>(1);
    match std::thread::Builder::new()
        .name("deun-db-writer".into())
        .spawn(move || {
            let mut conn = match Connection::open(&db_path) {
                Ok(c) => c,
                Err(e) => {
                    let msg = format!("[order_history] failed to open writer db: {e}");
                    tracing::error!("{msg}");
                    let _ = ready_tx.send(Err(msg));
                    return;
                }
            };
            if let Err(e) = conn.execute_batch(
                "PRAGMA busy_timeout=5000;
                 PRAGMA journal_mode=WAL;
                 PRAGMA synchronous=NORMAL;
                 PRAGMA mmap_size=0;
                 PRAGMA foreign_keys=ON;",
            ) {
                let msg = format!("[order_history] failed to configure writer pragmas: {e}");
                tracing::error!("{msg}");
                let _ = ready_tx.send(Err(msg));
                return;
            }
            let _ = ready_tx.send(Ok(()));
            let mut batch: Vec<OrderWriteCmd> = Vec::with_capacity(32);
            let mut pending_err: Option<String> = None;
            loop {
                drain_priority_ops(&mut conn, &prio_rx, &summary_tracker, &summary_tx);
                let first = match rx.recv_timeout(std::time::Duration::from_millis(2)) {
                    Ok(cmd) => cmd,
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                        drain_priority_ops(&mut conn, &prio_rx, &summary_tracker, &summary_tx);
                        break;
                    }
                };
                drain_priority_ops(&mut conn, &prio_rx, &summary_tracker, &summary_tx);
                batch.clear();
                batch.push(first);
                while batch.len() < 128 {
                    match rx.try_recv() {
                        Ok(next) => batch.push(next),
                        Err(_) => break,
                    }
                }
                let drained = batch.len();
                let _ = pending.try_update(
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                    |cur| Some(cur.saturating_sub(drained)),
                );
                // Coalesce stale non-terminal `Save` updates for the same
                // `client_order_id` within a drained batch while never dropping
                // terminal `Save`, `SaveFills`, `Flush`, or `Batch` commands.
                if batch.len() > 1 {
                    let status_rank = |s: crate::core::types::OrderStatus| -> u8 {
                        if s.is_terminal() {
                            3
                        } else {
                            match s {
                                crate::core::types::OrderStatus::PartiallyFilled => 2,
                                crate::core::types::OrderStatus::Open => 1,
                                _ => 0,
                            }
                        }
                    };
                    let mut latest_save: std::collections::HashMap<(String, String), (i64, f64, bool, u8)> =
                        std::collections::HashMap::new();
                    let mut keep = vec![true; batch.len()];
                    for (idx, cmd) in batch.iter().enumerate().rev() {
                        if let OrderWriteCmd::Save(o) = cmd {
                            if o.client_order_id.is_empty() {
                                continue;
                            }
                            let rank = status_rank(o.status);
                            let save_key = (o.account_id.clone(), o.client_order_id.clone());
                            if let Some(&(later_ts, later_fq, later_has_px, later_rank)) =
                                latest_save.get(&save_key)
                            {
                                if !o.status.is_terminal()
                                    && later_ts >= o.updated_at
                                    && later_fq >= o.filled_quantity
                                    && later_rank >= rank
                                    && (o.average_fill_price.is_none() || later_has_px)
                                {
                                    keep[idx] = false;
                                    continue;
                                }
                            }
                            let entry = latest_save
                                .entry(save_key)
                                .or_insert((
                                    o.updated_at,
                                    o.filled_quantity,
                                    o.average_fill_price.is_some(),
                                    rank,
                                ));
                            if o.updated_at > entry.0
                                || (o.updated_at == entry.0
                                    && (o.filled_quantity > entry.1
                                        || (o.filled_quantity == entry.1 && rank >= entry.3)))
                            {
                                *entry = (
                                    o.updated_at,
                                    o.filled_quantity,
                                    entry.2 || o.average_fill_price.is_some(),
                                    entry.3.max(rank),
                                );
                            }
                        }
                    }
                    if keep.iter().any(|&k| !k) {
                        let mut i = 0;
                        batch.retain(|_| {
                            let k = keep[i];
                            i += 1;
                            k
                        });
                    }
                }
                #[cfg(test)]
                {
                    let (lock, cvar) = &*writer_started;
                    let mut n = lock.lock().unwrap_or_else(|e| e.into_inner());
                    *n += 1;
                    cvar.notify_all();
                }
                let has_writes = batch.iter().any(OrderWriteCmd::has_writes);
                if has_writes {
                    match execute_order_write_batch(&mut conn, &batch) {
                        Ok(delta) => {
                            publish_committed_delta(&summary_tracker, &summary_tx, delta);
                        }
                        Err(e) => {
                            tracing::error!("[order_history] async batch rolled back: {e}");
                            pending_err = Some(e);
                        }
                    }
                }
                let mut delivered = false;
                for cmd in batch.drain(..) {
                    cmd.deliver_flushes(&pending_err, &mut delivered);
                }
                if delivered {
                    pending_err = None;
                }
                #[cfg(test)]
                {
                    let (lock, cvar) = &*writer_batches;
                    let mut n = lock.lock().unwrap_or_else(|e| e.into_inner());
                    *n += 1;
                    cvar.notify_all();
                }
            }
        })
    {
        Ok(_) => match ready_rx.recv_timeout(std::time::Duration::from_secs(5)) {
            Ok(Ok(())) => Ok(WriterChannels {
                batch_tx: tx,
                priority_tx: prio_tx,
            }),
            Ok(Err(e)) => Err(e),
            Err(e) => {
                let msg = format!("[order_history] writer startup handshake failed: {e}");
                tracing::error!("{msg}");
                Err(msg)
            }
        },
        Err(e) => {
            let msg = format!("[order_history] failed to spawn writer thread: {e}");
            tracing::error!("{msg}");
            Err(msg)
        }
    }
}

pub(crate) fn canonical_fill_trade_id(f: &crate::core::types::TradeInfo, cloid: &str) -> String {
    let raw = f.trade_id.trim();
    if let Some(rest) = raw.strip_prefix("local:") {
        if !f.account_id.is_empty() {
            let scoped = format!("local:{}:", f.account_id);
            if !raw.starts_with(&scoped) {
                return format!("{scoped}{rest}");
            }
        }
        return raw.to_string();
    }
    if raw.is_empty() {
        return format!(
            "{}:synth:{}:{}:{}:{}:{:.8}:{:.8}",
            f.exchange_id,
            f.account_id,
            f.order_id,
            cloid,
            f.timestamp,
            f.price,
            f.quantity
        );
    }
    let base = match (!f.exchange_id.is_empty(), !f.account_id.is_empty()) {
        (true, true) => {
            let prefix = format!("{}:{}:", f.exchange_id, f.account_id);
            let legacy_prefix = format!("{}:", f.exchange_id);
            if raw.starts_with(&prefix) {
                raw.to_string()
            } else if let Some(stripped) = raw.strip_prefix(&legacy_prefix) {
                format!("{prefix}{stripped}")
            } else {
                format!("{prefix}{raw}")
            }
        }
        (true, false) => {
            let prefix = format!("{}:", f.exchange_id);
            if raw.starts_with(&prefix) {
                raw.to_string()
            } else {
                format!("{prefix}{raw}")
            }
        }
        (false, true) => {
            let prefix = format!("{}:", f.account_id);
            if raw.starts_with(&prefix) {
                raw.to_string()
            } else {
                format!("{prefix}{raw}")
            }
        }
        (false, false) => raw.to_string(),
    };
    // Lighter self-trades share the same `trade_id` across the sell (ask) and buy (bid) legs.
    // Suffix with `:side` so SQLite `PRIMARY KEY (trade_id)` retains both legs cleanly.
    if crate::core::util::self_trade_shares_trade_id(&f.exchange_id) && !f.side.is_empty() {
        let side_suffix = format!(":{}", f.side);
        if !base.ends_with(&side_suffix) {
            return format!("{base}{side_suffix}");
        }
    }
    base
}

const LATEST_SCHEMA_VERSION: i64 = 3;

fn table_has_column(conn: &rusqlite::Connection, table: &str, col: &str) -> Result<bool, rusqlite::Error> {
    let mut stmt = conn.prepare(&format!("PRAGMA table_info({table});"))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let name: String = row.get(1)?;
        if name == col {
            return Ok(true);
        }
    }
    Ok(false)
}

fn migrate_schema(conn: &mut Connection) -> Result<(), Box<dyn std::error::Error>> {
    let cur: i64 = conn.query_row("PRAGMA user_version;", [], |r| r.get(0))?;
    if cur > LATEST_SCHEMA_VERSION {
        return Err(format!(
            "数据库架构版本 ({cur}) 高于当前程序支持版本 ({LATEST_SCHEMA_VERSION})"
        )
        .into());
    }
    if cur < 1 {
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if !table_has_column(&tx, "instruments", "maintenance_margin_fraction")? {
            tx.execute_batch(
                "ALTER TABLE instruments ADD COLUMN maintenance_margin_fraction REAL;",
            )?;
        }
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS rotation_state (
                strategy_id                   TEXT    PRIMARY KEY,
                phase                         TEXT    NOT NULL DEFAULT 'idle',
                is_dry_run                    INTEGER NOT NULL DEFAULT 0,
                locked_symbol                 TEXT,
                leg_a_symbol                  TEXT,
                leg_b_symbol                  TEXT,
                direction                     TEXT,
                target_qty                    REAL,
                open_qty_a                    REAL    NOT NULL DEFAULT 0.0,
                open_qty_b                    REAL    NOT NULL DEFAULT 0.0,
                entry_px_a                    REAL,
                entry_px_b                    REAL,
                corridor_at_open_pct          REAL,
                open_fee_usd                  REAL    NOT NULL DEFAULT 0.0,
                funding_net_at_open_bps_h     REAL,
                opened_at_ms                  INTEGER,
                hold_duration_ms              INTEGER,
                rotation_deadline_ms          INTEGER,
                last_closed_at_ms             INTEGER,
                cooldown_until_ms             INTEGER,
                entry_wait_since_ms           INTEGER,
                exit_wait_since_ms            INTEGER,
                active_maker_cloid            TEXT,
                active_maker_leg              TEXT,
                active_maker_purpose          TEXT,
                protect_upper_px              REAL,
                protect_lower_px              REAL,
                protect_qty_a                 REAL,
                protect_qty_b                 REAL,
                protect_oids_a_json           TEXT    NOT NULL DEFAULT '[]',
                protect_oids_b_json           TEXT    NOT NULL DEFAULT '[]',
                protect_placed_at_ms          INTEGER,
                protect_verified_at_ms        INTEGER,
                protect_error                 TEXT,
                trading_bound_pause_until_ms  INTEGER,
                venue_a_halt_until_ms         INTEGER,
                venue_b_halt_until_ms         INTEGER,
                venue_halt_reason             TEXT,
                orphan_fail_count             INTEGER NOT NULL DEFAULT 0,
                midline_snapshot_json         TEXT,
                updated_at_ms                 INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS rotation_cycles (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                strategy_id   TEXT    NOT NULL,
                symbol        TEXT    NOT NULL,
                plan          TEXT    NOT NULL,
                reason        TEXT,
                urgent        INTEGER NOT NULL DEFAULT 0,
                dry_run       INTEGER NOT NULL DEFAULT 0,
                detail_json   TEXT,
                created_at_ms INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_rotation_cycles_strat
                ON rotation_cycles(strategy_id, id DESC);
            CREATE INDEX IF NOT EXISTS idx_rotation_cycles_ts
                ON rotation_cycles(created_at_ms DESC);
            PRAGMA user_version = 1;",
        )?;
        tx.commit()?;
    }
    if cur < 2 {
        migrate_trade_fills_canonical_pk(conn)?;
    }
    if cur < 3 {
        migrate_trade_fills_v3_scalar_columns(conn)?;
    }
    migrate_order_history_scalar_columns(conn)?;
    Ok(())
}

/// Schema v3 migration: add scalar columns on `trade_fills` (`account_id`, `order_id`,
/// `is_local`, `price`, `quantity`, `fee`, `fee_currency`) and backfill existing rows in
/// resumable 5000-row batches tracked by `settings.trade_fills_v3_backfill_last_rowid`.
fn migrate_trade_fills_v3_scalar_columns(
    conn: &mut Connection,
) -> Result<(), Box<dyn std::error::Error>> {
    for stmt in [
        "ALTER TABLE trade_fills ADD COLUMN account_id TEXT NOT NULL DEFAULT '';",
        "ALTER TABLE trade_fills ADD COLUMN order_id TEXT NOT NULL DEFAULT '';",
        "ALTER TABLE trade_fills ADD COLUMN is_local INTEGER NOT NULL DEFAULT 0;",
        "ALTER TABLE trade_fills ADD COLUMN price REAL NOT NULL DEFAULT 0.0;",
        "ALTER TABLE trade_fills ADD COLUMN quantity REAL NOT NULL DEFAULT 0.0;",
        "ALTER TABLE trade_fills ADD COLUMN fee REAL;",
        "ALTER TABLE trade_fills ADD COLUMN fee_currency TEXT NOT NULL DEFAULT '';",
    ] {
        match conn.execute_batch(stmt) {
            Ok(()) => {}
            Err(e) if e.to_string().to_ascii_lowercase().contains("duplicate column") => {}
            Err(e) => return Err(Box::new(e)),
        }
    }
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_trade_fills_cloid_local_acct
         ON trade_fills(client_order_id, is_local, account_id);",
    )?;

    let mut last_rowid: i64 = conn
        .query_row(
            "SELECT value FROM settings WHERE key = 'trade_fills_v3_backfill_last_rowid'",
            [],
            |r| r.get::<_, String>(0),
        )
        .ok()
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(0);

    const BACKFILL_BATCH: i64 = 5000;
    loop {
        let rows: Vec<(i64, String, String)> = {
            let mut stmt = conn.prepare(
                "SELECT rowid, trade_id, payload_json
                 FROM trade_fills
                 WHERE rowid > ?1
                 ORDER BY rowid ASC
                 LIMIT ?2",
            )?;
            let mapped = stmt.query_map(params![last_rowid, BACKFILL_BATCH], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?;
            mapped.collect::<Result<Vec<_>, _>>()?
        };
        if rows.is_empty() {
            break;
        }
        let batch_max_rowid = rows.last().map(|r| r.0).unwrap_or(last_rowid);
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        {
            let mut upd = tx.prepare(
                "UPDATE trade_fills
                 SET account_id = ?1,
                     order_id = ?2,
                     is_local = ?3,
                     price = ?4,
                     quantity = ?5,
                     fee = ?6,
                     fee_currency = ?7
                 WHERE rowid = ?8",
            )?;
            for (rowid, trade_id, payload_json) in rows {
                let is_local = if trade_id.starts_with("local:") { 1i64 } else { 0i64 };
                if let Ok(fill) = serde_json::from_str::<crate::core::types::TradeInfo>(&payload_json) {
                    let fee_cur = fill.fee_currency.as_deref().unwrap_or("");
                    upd.execute(params![
                        fill.account_id,
                        fill.order_id,
                        is_local,
                        fill.price,
                        fill.quantity,
                        fill.fee,
                        fee_cur,
                        rowid,
                    ])?;
                } else {
                    upd.execute(params!["", "", is_local, 0.0f64, 0.0f64, Option::<f64>::None, "", rowid])?;
                }
            }
        }
        tx.execute(
            "INSERT OR REPLACE INTO settings(key, value)
             VALUES ('trade_fills_v3_backfill_last_rowid', ?1)",
            params![batch_max_rowid.to_string()],
        )?;
        tx.commit()?;
        last_rowid = batch_max_rowid;
    }

    conn.execute_batch("PRAGMA user_version = 3;")?;
    Ok(())
}

/// Schema v2 migration: rewrite legacy `{exchange_id}:{raw}` rows in `trade_fills`
/// to account-scoped `{exchange_id}:{account_id}:{raw}` primary keys, deduplicating
/// against any already-inserted new-format row by keeping the newest timestamp.
fn migrate_trade_fills_canonical_pk(conn: &mut Connection) -> Result<(), Box<dyn std::error::Error>> {
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let rows: Vec<(String, String, String, i64, String)> = {
        let mut stmt = tx.prepare(
            "SELECT trade_id, client_order_id, exchange_id, timestamp, payload_json
             FROM trade_fills
             WHERE trade_id NOT LIKE 'local:%'",
        )?;
        let mapped = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?;
        mapped.collect::<Result<Vec<_>, _>>()?
    };
    {
        let mut upsert = tx.prepare(
            "INSERT INTO trade_fills(trade_id, client_order_id, exchange_id, timestamp, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(trade_id) DO UPDATE SET
               client_order_id = excluded.client_order_id,
               exchange_id = excluded.exchange_id,
               timestamp = excluded.timestamp,
               payload_json = excluded.payload_json
             WHERE excluded.timestamp >= trade_fills.timestamp",
        )?;
        let mut delete_old = tx.prepare("DELETE FROM trade_fills WHERE trade_id = ?1")?;
        for (old_id, cloid, exchange_id, ts, payload_json) in rows {
            let Ok(fill) = serde_json::from_str::<crate::core::types::TradeInfo>(&payload_json) else {
                continue;
            };
            let new_id = canonical_fill_trade_id(&fill, &cloid);
            if new_id == old_id {
                continue;
            }
            upsert.execute(params![new_id, cloid, exchange_id, ts, payload_json])?;
            delete_old.execute(params![old_id])?;
        }
    }
    tx.execute_batch("PRAGMA user_version = 2;")?;
    tx.commit()?;
    Ok(())
}

fn migrate_order_history_scalar_columns(conn: &mut Connection) -> Result<(), Box<dyn std::error::Error>> {
    let mut added_any = false;
    for stmt in [
        "ALTER TABLE order_history ADD COLUMN status TEXT;",
        "ALTER TABLE order_history ADD COLUMN filled_qty REAL;",
        "ALTER TABLE order_history ADD COLUMN avg_fill_px REAL;",
    ] {
        match conn.execute_batch(stmt) {
            Ok(()) => {
                added_any = true;
            }
            Err(e) if e.to_string().to_ascii_lowercase().contains("duplicate column") => {}
            Err(e) => return Err(Box::new(e)),
        }
    }
    let backfilled: bool = conn
        .query_row(
            "SELECT value FROM settings WHERE key = 'order_history_scalar_backfill_v1'",
            [],
            |r| r.get::<_, String>(0),
        )
        .map(|v| v == "1")
        .unwrap_or(false);
    let needs_backfill = added_any || !backfilled;
    if needs_backfill {
        conn.execute_batch(
            "UPDATE order_history
             SET status = json_extract(payload_json, '$.status'),
                 filled_qty = json_extract(payload_json, '$.filledQuantity'),
                 avg_fill_px = json_extract(payload_json, '$.averageFillPrice')
             WHERE status IS NULL;
             INSERT OR REPLACE INTO settings(key, value)
             VALUES ('order_history_scalar_backfill_v1', '1');",
        )?;
    }
    Ok(())
}

impl DataEngine {
    pub fn open(paths: PortablePaths) -> Result<Self, Box<dyn std::error::Error>> {
        paths.ensure_dirs()?;
        let mut conn = Connection::open(&paths.db_path)?;
        conn.execute_batch(
            "PRAGMA busy_timeout=5000;
             PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA mmap_size=0;
             PRAGMA foreign_keys=ON;",
        )?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT);
             CREATE TABLE IF NOT EXISTS order_history(
               id TEXT PRIMARY KEY,
               account_id TEXT NOT NULL,
               exchange_id TEXT NOT NULL,
               symbol TEXT NOT NULL,
               updated_at INTEGER NOT NULL,
               payload_json TEXT NOT NULL,
               status TEXT,
               filled_qty REAL,
               avg_fill_px REAL
             );
             CREATE INDEX IF NOT EXISTS idx_order_history_updated ON order_history(updated_at DESC);
             CREATE TABLE IF NOT EXISTS instruments(
               exchange_id TEXT NOT NULL,
               symbol TEXT NOT NULL,
               tick_size REAL,
               step_size REAL,
               min_notional REAL,
               max_leverage REAL,
               maintenance_margin_fraction REAL,
               funding_interval_h REAL,
               settlement_currency TEXT NOT NULL DEFAULT '',
               market_id INTEGER,
               status TEXT NOT NULL DEFAULT 'trading',
               updated_at INTEGER NOT NULL,
               PRIMARY KEY (exchange_id, symbol)
             );
             CREATE TABLE IF NOT EXISTS accounts(
               id TEXT PRIMARY KEY,
               label TEXT NOT NULL,
               exchange_id TEXT NOT NULL,
               masked_identifier TEXT NOT NULL DEFAULT '',
               created_at INTEGER NOT NULL,
               updated_at INTEGER NOT NULL,
               status TEXT NOT NULL DEFAULT 'configured',
               credential_configured INTEGER NOT NULL DEFAULT 0,
               maker_fee_pct REAL NOT NULL DEFAULT 0.0,
               taker_fee_pct REAL NOT NULL DEFAULT 0.0
             );
             CREATE TABLE IF NOT EXISTS premium_minutes(
               pair_key TEXT NOT NULL,
               minute_ts INTEGER NOT NULL,
               bid_a REAL NOT NULL, ask_a REAL NOT NULL,
               bid_b REAL NOT NULL, ask_b REAL NOT NULL,
               premium_open REAL NOT NULL, premium_high REAL NOT NULL,
               premium_low REAL NOT NULL, premium_close REAL NOT NULL,
               premium_mean REAL NOT NULL, premium_std_bps REAL NOT NULL,
               sell_edge_max_bps REAL NOT NULL, buy_edge_max_bps REAL NOT NULL,
               samples INTEGER NOT NULL,
               PRIMARY KEY (pair_key, minute_ts)
             );
             CREATE INDEX IF NOT EXISTS idx_premium_minutes_ts ON premium_minutes(minute_ts);
             CREATE TABLE IF NOT EXISTS strategy_records(
               id TEXT PRIMARY KEY,
               strategy_id TEXT NOT NULL,
               strategy_kind TEXT NOT NULL,
               symbol TEXT NOT NULL,
               exchange_a TEXT NOT NULL,
               exchange_b TEXT NOT NULL,
               opened_at INTEGER NOT NULL,
               closed_at INTEGER NOT NULL,
               notional_usd REAL NOT NULL,
               fee_usd REAL NOT NULL,
               net_pnl_usd REAL NOT NULL,
               return_pct REAL NOT NULL,
               close_reason TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_strategy_records_closed ON strategy_records(closed_at DESC);
             CREATE TABLE IF NOT EXISTS trade_fills(
               trade_id TEXT PRIMARY KEY,
               client_order_id TEXT NOT NULL,
               exchange_id TEXT NOT NULL,
               timestamp INTEGER NOT NULL,
               payload_json TEXT NOT NULL,
               account_id TEXT NOT NULL DEFAULT '',
               order_id TEXT NOT NULL DEFAULT '',
               is_local INTEGER NOT NULL DEFAULT 0,
               price REAL NOT NULL DEFAULT 0.0,
               quantity REAL NOT NULL DEFAULT 0.0,
               fee REAL,
               fee_currency TEXT NOT NULL DEFAULT ''
             );
             CREATE INDEX IF NOT EXISTS idx_trade_fills_ts ON trade_fills(timestamp DESC);
             CREATE INDEX IF NOT EXISTS idx_trade_fills_cloid ON trade_fills(client_order_id);",
        )?;
        migrate_schema(&mut conn)?;
        #[cfg(test)]
        let writer_started = std::sync::Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
        #[cfg(test)]
        let writer_batches = std::sync::Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
        let read_conn = Connection::open(&paths.db_path)?;
        read_conn.execute_batch(
            "PRAGMA query_only=ON;
             PRAGMA busy_timeout=5000;
             PRAGMA mmap_size=0;",
        )?;
        let order_writer_pending =
            std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let summary_tracker = std::sync::Arc::new(Mutex::new(DailySummaryTracker::default()));
        let (summary_tx, _) = tokio::sync::watch::channel((0u64, TodayTradingSummary::default()));
        let channels = spawn_order_history_writer(
            paths.db_path.clone(),
            std::sync::Arc::clone(&order_writer_pending),
            std::sync::Arc::clone(&summary_tracker),
            summary_tx.clone(),
            #[cfg(test)]
            std::sync::Arc::clone(&writer_started),
            #[cfg(test)]
            std::sync::Arc::clone(&writer_batches),
        )?;
        Ok(Self {
            instance_id: NEXT_DATA_ENGINE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            conn: Mutex::new(conn),
            read_conn: Mutex::new(read_conn),
            paths,
            order_writer: Mutex::new(channels.batch_tx),
            priority_writer: Mutex::new(channels.priority_tx),
            order_writer_pending,
            summary_tracker,
            summary_tx,
            fallback_write_lock: std::sync::Arc::new(Mutex::new(())),
            account_fees_cache: Mutex::new((0, None)),
            #[cfg(test)]
            writer_started,
            #[cfg(test)]
            writer_batches,
        })
    }

    /// Monotonic per-instance identifier (avoids `Arc::as_ptr` ABA reuse in caches).
    pub fn instance_id(&self) -> u64 {
        self.instance_id
    }

    pub(crate) fn lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn read_lock(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.read_conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Subscribe to commit-then-push `(seq, TodayTradingSummary)` updates.
    #[allow(dead_code)]
    pub fn subscribe_today_summary(
        &self,
    ) -> tokio::sync::watch::Receiver<(u64, TodayTradingSummary)> {
        self.summary_tx.subscribe()
    }

    /// Execute a high-priority synchronous write closure on `deun-db-writer` ahead of batch backlog.
    fn exec_priority_sync(
        &self,
        op: impl FnOnce(&mut Connection) -> Result<SummaryDelta, String> + Send + 'static,
    ) -> Result<(), String> {
        let tx = {
            let guard = crate::core::util::lock_recover(&self.priority_writer);
            guard.clone()
        };
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel::<Result<(), String>>(1);
        tx.send((Box::new(op), ack_tx))
            .map_err(|_| "数据库单写线程已断开".to_string())?;
        ack_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .map_err(|e| format!("数据库高优先级写入超时：{e}"))?
    }

    /// Bounded 5-step shutdown sequence:
    /// 1) Flush `deun-db-writer`,
    /// 2) Drain `read_conn` (up to 1.5s),
    /// 3) Retry `PRAGMA wal_checkpoint(TRUNCATE)` up to 3 × 300ms,
    /// 4) Fallback to `PRAGMA wal_checkpoint(PASSIVE)` if still busy,
    /// 5) Log final state without panicking.
    pub fn shutdown_bounded(&self) {
        if let Err(e) = self.flush_order_history() {
            tracing::error!("[shutdown] flush_order_history failed: {e}");
        }
        let drain_deadline = std::time::Instant::now() + std::time::Duration::from_millis(1500);
        loop {
            if let Ok(_rguard) = self.read_conn.try_lock() {
                break;
            }
            if std::time::Instant::now() >= drain_deadline {
                tracing::warn!("[shutdown] read_conn drain exceeded 1.5s; proceeding to WAL checkpoint");
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        self.checkpoint_wal();
    }

    /// Checkpoint and truncate the SQLite WAL file with 3×300ms TRUNCATE retries + PASSIVE fallback.
    pub fn checkpoint_wal(&self) {
        let conn = self.lock();
        let mut truncated = false;
        for attempt in 1..=3u32 {
            match conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            }) {
                Ok((busy, log, checkpointed)) => {
                    if busy == 0 && checkpointed >= log {
                        truncated = true;
                        break;
                    }
                    tracing::warn!(
                        "[data_engine] wal_checkpoint(TRUNCATE) attempt {attempt}/3 incomplete: busy={busy}, log={log}, checkpointed={checkpointed}"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        "[data_engine] wal_checkpoint(TRUNCATE) attempt {attempt}/3 failed: {e}"
                    );
                }
            }
            if attempt < 3 {
                std::thread::sleep(std::time::Duration::from_millis(300));
            }
        }
        if !truncated {
            match conn.query_row("PRAGMA wal_checkpoint(PASSIVE);", [], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            }) {
                Ok((busy, log, checkpointed)) => {
                    tracing::info!(
                        "[data_engine] wal_checkpoint(PASSIVE) fallback result: busy={busy}, log={log}, checkpointed={checkpointed}"
                    );
                }
                Err(e) => {
                    tracing::warn!("[data_engine] wal_checkpoint(PASSIVE) fallback failed: {e}");
                }
            }
        }
    }

    /// Run `f` inside one SQLite transaction on the engine's
    /// connection. Store modules use this instead of touching the
    /// connection directly, so the transaction boundary stays here.
    pub fn transaction<T>(
        &self,
        f: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<T, String>,
    ) -> Result<T, String> {
        let mut conn = self.lock();
        let tx = conn.transaction().map_err(|e| format!("事务失败：{e}"))?;
        let out = f(&tx)?;
        tx.commit().map_err(|e| format!("提交事务失败：{e}"))?;
        Ok(out)
    }

    /// One key/value from the `settings` table (risk config, UI prefs…).
    /// Missing keys return None — callers apply their own default.
    pub fn get_setting(&self, key: &str) -> Result<Option<String>, String> {
        let conn = self.lock();
        let mut stmt = conn
            .prepare("SELECT value FROM settings WHERE key = ?1")
            .map_err(|e| format!("准备设置查询失败：{e}"))?;
        let mut rows = stmt
            .query(params![key])
            .map_err(|e| format!("查询设置失败：{e}"))?;
        match rows.next() {
            Ok(Some(row)) => Ok(Some(
                row.get::<_, String>(0)
                    .map_err(|e| format!("读取设置失败：{e}"))?,
            )),
            Ok(None) => Ok(None),
            Err(e) => Err(format!("查询设置失败：{e}")),
        }
    }

    /// Upsert one key/value into the `settings` table.
    pub fn set_setting(&self, key: &str, value: &str) -> Result<(), String> {
        let conn = self.lock();
        conn.execute(
            "INSERT INTO settings(key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )
        .map_err(|e| format!("保存设置失败：{e}"))?;
        Ok(())
    }

    /// Atomically upsert multiple key/value entries into the `settings` table
    /// within a single SQLite transaction.
    pub fn set_settings_atomic(&self, items: &[(&str, &str)]) -> Result<(), String> {
        self.transaction(|tx| {
            for (key, value) in items {
                tx.execute(
                    "INSERT INTO settings(key, value) VALUES (?1, ?2)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![key, value],
                )
                .map_err(|e| format!("保存设置失败：{e}"))?;
            }
            Ok(())
        })
    }

    /// Clone the `Sender` while holding `order_writer` and immediately drop
    /// the mutex guard so senders never contend across threads.
    fn order_writer_tx(&self) -> std::sync::mpsc::Sender<OrderWriteCmd> {
        let guard = crate::core::util::lock_recover(&self.order_writer);
        guard.clone()
    }

    fn enqueue_order_cmd(&self, cmd: OrderWriteCmd, label: &str) {
        let current_depth = self
            .order_writer_pending
            .load(std::sync::atomic::Ordering::Acquire);
        if current_depth >= ORDER_WRITER_CRITICAL_BACKLOG {
            if let OrderWriteCmd::Save(ref o) = cmd {
                if !o.status.is_terminal() && o.average_fill_price.is_none() {
                    if current_depth == ORDER_WRITER_CRITICAL_BACKLOG
                        || current_depth.is_multiple_of(1024)
                    {
                        tracing::error!(
                            "[order_history] shedding non-terminal Save for {label} above critical backlog ({current_depth})"
                        );
                    }
                    return;
                }
            }
        }
        let tx = self.order_writer_tx();
        let depth = self
            .order_writer_pending
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
            .saturating_add(1);
        if depth >= ORDER_WRITER_CRITICAL_BACKLOG {
            if depth == ORDER_WRITER_CRITICAL_BACKLOG || depth.is_multiple_of(1024) {
                tracing::error!(
                    "[order_history] writer backlog exceeded critical cap ({depth}) for {label}; keeping single-writer queue so writer drains & coalesces"
                );
            }
        } else if depth >= ORDER_WRITER_BACKLOG_WARN_THRESHOLD
            && (depth == ORDER_WRITER_BACKLOG_WARN_THRESHOLD || depth.is_multiple_of(1024))
        {
            tracing::warn!(
                "[order_history] writer backlog high ({depth} pending) while enqueueing {label}"
            );
        }
        if let Err(std::sync::mpsc::SendError(failed_cmd)) = tx.send(cmd) {
            let _ = self.order_writer_pending.try_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |cur| Some(cur.saturating_sub(1)),
            );
            tracing::error!(
                "[order_history] writer disconnected for {label}; falling back to blocking write"
            );
            let label_owned = label.to_string();
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let db_path = self.paths.db_path.clone();
                let fallback_lock = std::sync::Arc::clone(&self.fallback_write_lock);
                handle.spawn_blocking(move || {
                    let _guard = fallback_lock.lock().unwrap_or_else(|e| e.into_inner());
                    match Connection::open(&db_path) {
                        Ok(mut conn) => {
                            let _ = conn.execute_batch(
                                "PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA mmap_size=0; PRAGMA foreign_keys=ON;",
                            );
                            if let Err(e) = execute_order_write_batch(&mut conn, &[failed_cmd]) {
                                tracing::error!(
                                    "[order_history] blocking fallback failed for {label_owned}: {e}"
                                );
                            }
                        }
                        Err(e) => {
                            tracing::error!(
                                "[order_history] blocking fallback failed to open db for {label_owned}: {e}"
                            );
                        }
                    }
                });
            } else {
                let mut conn = self.lock();
                if let Err(e) = execute_order_write_batch(&mut conn, &[failed_cmd]) {
                    tracing::error!("[order_history] sync fallback failed for {label_owned}: {e}");
                }
            }
        }
    }

    /// Persist (upsert) one order record into `order_history` via the
    /// non-blocking unbounded background writer thread (never stalls Tokio
    /// workers while preserving strict FIFO ordering). If the writer thread
    /// has disconnected, falls back to a serialized blocking DB connection
    /// (inside Tokio) or `self.conn` (outside Tokio).
    pub fn save_order_history(&self, o: &crate::core::types::OrderInfo) {
        let label = format!("order {}", o.client_order_id);
        self.enqueue_order_cmd(OrderWriteCmd::Save(Box::new(o.clone())), &label);
    }

    /// Persist trade fills asynchronously via the shared unbounded background
    /// writer (never blocks Tokio workers, strict FIFO order). If the writer
    /// disconnected, falls back to a serialized blocking DB connection (inside
    /// Tokio) or `self.conn` (outside Tokio).
    pub fn save_trade_fills(
        &self,
        cloid: &str,
        replace_local: bool,
        fills: &[crate::core::types::TradeInfo],
    ) {
        self.save_trade_fills_for_accounts(cloid, replace_local, &[], fills);
    }

    /// Account-scoped variant of `save_trade_fills` so `replace_local = true`
    /// only deletes `local:%` rows belonging to `target_accounts` (even when
    /// `fills` is empty or contains only synthetic fills).
    pub fn save_trade_fills_for_accounts(
        &self,
        cloid: &str,
        replace_local: bool,
        target_accounts: &[String],
        fills: &[crate::core::types::TradeInfo],
    ) {
        if fills.is_empty() && !(replace_local && !cloid.is_empty()) {
            return;
        }
        let label = format!("fills ({cloid})");
        self.enqueue_order_cmd(
            OrderWriteCmd::SaveFills {
                cloid: cloid.to_string(),
                replace_local,
                target_accounts: target_accounts.to_vec(),
                fills: fills.to_vec(),
            },
            &label,
        );
    }

    /// Delete specific migrated `local:*` synthetic fills under `cloid` scoped to
    /// `account_id` without disturbing other accounts' rows that share the legacy key.
    pub fn delete_local_trade_fills(&self, account_id: &str, cloid: &str, trade_ids: &[String]) {
        if cloid.is_empty() || trade_ids.is_empty() {
            return;
        }
        let label = format!("delete_local_fills ({cloid})");
        self.enqueue_order_cmd(
            OrderWriteCmd::DeleteLocalFills {
                account_id: account_id.to_string(),
                cloid: cloid.to_string(),
                trade_ids: trade_ids.to_vec(),
            },
            &label,
        );
    }

    fn query_rows<T, P, F>(&self, sql: &str, params: P, mapper: F) -> Result<Vec<T>, rusqlite::Error>
    where
        P: rusqlite::Params,
        F: FnMut(&rusqlite::Row<'_>) -> Result<T, rusqlite::Error>,
    {
        let conn = self.lock();
        let mut stmt = conn.prepare(sql)?;
        let rows = stmt.query_map(params, mapper)?;
        rows.collect()
    }

    fn load_json_history_no_flush<T: serde::de::DeserializeOwned>(
        &self,
        sql: &str,
        limit: usize,
    ) -> Vec<T> {
        let clamped_limit = limit.min(i64::MAX as usize) as i64;
        let rows = match self.query_rows(sql, params![clamped_limit], |r| r.get::<_, String>(0)) {
            Ok(rows) => rows,
            Err(e) => {
                tracing::error!("[data_engine] history query failed: {e}");
                return Vec::new();
            }
        };
        let mut out = Vec::with_capacity(rows.len());
        let mut parse_errors = 0usize;
        for s in rows {
            match serde_json::from_str::<T>(&s) {
                Ok(v) => out.push(v),
                Err(_) => parse_errors += 1,
            }
        }
        if parse_errors > 0 {
            tracing::warn!("[data_engine] skipped {parse_errors} malformed history JSON row(s)");
        }
        out
    }

    fn load_json_history<T: serde::de::DeserializeOwned>(&self, sql: &str, limit: usize) -> Vec<T> {
        if let Err(e) = self.flush_order_history() {
            tracing::error!("[order_history] pre-load flush failed: {e}");
        }
        self.load_json_history_no_flush(sql, limit)
    }

    #[inline]
    fn prune_cutoff_ms(keep_days: i64) -> i64 {
        chrono::Utc::now().timestamp_millis() - keep_days.max(0) * 86_400_000
    }

    /// Hydrate recent trade fills from SQLite (newest first), dropping any legacy invalid rows.
    pub fn load_trade_fills(&self, limit: usize) -> Vec<crate::core::types::TradeInfo> {
        self.load_json_history::<crate::core::types::TradeInfo>(
            "SELECT payload_json FROM trade_fills ORDER BY timestamp DESC LIMIT ?1",
            limit,
        )
        .into_iter()
        .filter(|f| {
            f.price.is_finite()
                && f.price > 0.0
                && f.quantity.is_finite()
                && f.quantity > 0.0
        })
        .collect()
    }

    /// Wait until all queued `save_order_history` / `save_trade_fills` writes
    /// have landed in SQLite (H3: also invoked on graceful `RunEvent::Exit`).
    /// Propagates writer/transaction errors instead of silently succeeding.
    pub fn flush_order_history(&self) -> Result<(), String> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(16);
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        let tx = self.order_writer_tx();
        self.order_writer_pending
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if tx.send(OrderWriteCmd::Flush(ack_tx)).is_err() {
            let _ = self.order_writer_pending.try_update(
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Acquire,
                |cur| Some(cur.saturating_sub(1)),
            );
            let msg = "异步订单写入通道已关闭".to_string();
            tracing::error!("[order_history] {msg}");
            return Err(msg);
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        match ack_rx.recv_timeout(remaining) {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                tracing::error!("[order_history] flush reported write failure: {e}");
                Err(e)
            }
            Err(e) => {
                let msg = format!("等待订单落库 Flush 超时：{e}");
                tracing::error!("[order_history] {msg}");
                Err(msg)
            }
        }
    }

    /// Async wrapper around [`Self::flush_order_history`] that offloads the
    /// blocking `mpsc::Receiver::recv_timeout` wait to Tokio's blocking pool so
    /// async worker threads are never stalled. No `DataEngine`/`OrderStore`
    /// mutex is held across `.await` (`order_writer_tx` drops its lock after
    /// cloning the sender).
    pub async fn flush_order_history_async(self: &std::sync::Arc<Self>) -> Result<(), String> {
        let db = std::sync::Arc::clone(self);
        tokio::task::spawn_blocking(move || db.flush_order_history())
            .await
            .map_err(|e| format!("订单落库 Flush 后台任务异常：{e}"))?
    }

    /// Load up to `limit` most recently updated order records from SQLite.
    /// Flushes any pending async writes first so reads are deterministic.
    pub fn load_order_history(&self, limit: usize) -> Vec<crate::core::types::OrderInfo> {
        self.load_json_history(
            "SELECT payload_json FROM order_history ORDER BY updated_at DESC LIMIT ?1",
            limit,
        )
    }

    /// Load up to `limit` most recently updated order records from SQLite
    /// without running a blocking pre-load flush. Callers that need pending
    /// async writes visible first should await [`Self::load_order_history_async`].
    pub fn load_order_history_no_flush(&self, limit: usize) -> Vec<crate::core::types::OrderInfo> {
        self.load_json_history_no_flush(
            "SELECT payload_json FROM order_history ORDER BY updated_at DESC LIMIT ?1",
            limit,
        )
    }

    /// Async wrapper around [`Self::load_order_history`] that flushes pending
    /// writes asynchronously and runs the SQLite query on Tokio's blocking pool
    /// so async worker threads are never stalled.
    pub async fn load_order_history_async(
        self: &std::sync::Arc<Self>,
        limit: usize,
    ) -> Vec<crate::core::types::OrderInfo> {
        if let Err(e) = self.flush_order_history_async().await {
            tracing::error!("[order_history] pre-load async flush failed: {e}");
        }
        let db = std::sync::Arc::clone(self);
        match tokio::task::spawn_blocking(move || db.load_order_history_no_flush(limit)).await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::error!("[order_history] load_order_history_async join error: {e}");
                Vec::new()
            }
        }
    }

    /// Delete `order_history` rows older than `keep_days`.
    pub fn prune_order_history(&self, keep_days: i64) {
        let cutoff = Self::prune_cutoff_ms(keep_days);
        let conn = self.lock();
        for (tag, sql) in [
            ("trade_fills", "DELETE FROM trade_fills WHERE timestamp < ?1"),
            ("order_history", "DELETE FROM order_history WHERE updated_at < ?1"),
        ] {
            if let Err(e) = conn.execute(sql, params![cutoff]) {
                tracing::warn!("[{tag}] prune failed: {e}");
            }
        }
    }

    /// Delete `rotation_cycles` rows older than `keep_days`.
    pub fn prune_rotation_cycles(&self, keep_days: i64) {
        let cutoff = Self::prune_cutoff_ms(keep_days);
        let conn = self.lock();
        if let Err(e) = conn.execute(
            "DELETE FROM rotation_cycles WHERE created_at_ms < ?1",
            params![cutoff],
        ) {
            tracing::warn!("[rotation_cycles] prune failed: {e}");
        }
    }

    /// Persist (upsert) one closed strategy round into `strategy_records` via the single writer.
    pub fn save_strategy_record(&self, rec: &StrategyRecord) -> Result<(), String> {
        let rec_owned = rec.clone();
        self.exec_priority_sync(move |conn| {
            conn.execute(
                "INSERT OR REPLACE INTO strategy_records(
                   id, strategy_id, strategy_kind, symbol, exchange_a, exchange_b,
                   opened_at, closed_at, notional_usd, fee_usd, net_pnl_usd,
                   return_pct, close_reason
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params![
                    rec_owned.id,
                    rec_owned.strategy_id,
                    rec_owned.strategy_kind,
                    rec_owned.symbol,
                    rec_owned.exchange_a,
                    rec_owned.exchange_b,
                    rec_owned.opened_at,
                    rec_owned.closed_at,
                    rec_owned.notional_usd,
                    rec_owned.fee_usd,
                    rec_owned.net_pnl_usd,
                    rec_owned.return_pct,
                    rec_owned.close_reason,
                ],
            )
            .map_err(|e| format!("保存策略盈亏记录失败：{e}"))?;
            let mut delta = SummaryDelta::default();
            delta.upserted_records.push(StrategyContrib::from_record(&rec_owned));
            Ok(delta)
        })
    }

    /// Load up to `limit` most recently closed strategy records (newest first).
    pub fn list_strategy_records(&self, limit: usize) -> Result<Vec<StrategyRecord>, String> {
        self.query_rows(
            "SELECT id, strategy_id, strategy_kind, symbol, exchange_a, exchange_b,
                    opened_at, closed_at, notional_usd, fee_usd, net_pnl_usd,
                    return_pct, close_reason
             FROM strategy_records
             ORDER BY closed_at DESC
             LIMIT ?1",
            params![limit.min(i64::MAX as usize) as i64],
            |r| {
                Ok(StrategyRecord {
                    id: r.get(0)?,
                    strategy_id: r.get(1)?,
                    strategy_kind: r.get(2)?,
                    symbol: r.get(3)?,
                    exchange_a: r.get(4)?,
                    exchange_b: r.get(5)?,
                    opened_at: r.get(6)?,
                    closed_at: r.get(7)?,
                    notional_usd: r.get(8)?,
                    fee_usd: r.get(9)?,
                    net_pnl_usd: r.get(10)?,
                    return_pct: r.get(11)?,
                    close_reason: r.get(12)?,
                })
            },
        )
        .map_err(|e| format!("查询策略盈亏记录失败：{e}"))
    }

    /// Async wrapper around [`Self::list_strategy_records`] that runs the SQLite
    /// query on Tokio's blocking pool so async worker threads are never stalled.
    pub async fn list_strategy_records_async(
        self: &std::sync::Arc<Self>,
        limit: usize,
    ) -> Result<Vec<StrategyRecord>, String> {
        let db = std::sync::Arc::clone(self);
        tokio::task::spawn_blocking(move || db.list_strategy_records(limit))
            .await
            .map_err(|e| format!("读取策略盈亏记录后台任务异常：{e}"))?
    }

    /// Aggregate full-day trading summary starting at local midnight `start_ms`.
    /// Uses O(1) incremental [`DailySummaryTracker`] when hydrated for `start_ms`,
    /// cold-hydrating via `read_conn` (`query_only=ON`) on first call or day rollover.
    pub fn get_today_trading_summary(&self, start_ms: i64) -> Result<TodayTradingSummary, String> {
        if let Err(e) = self.flush_order_history() {
            tracing::warn!("[today_summary] 查询前刷盘失败，继续读取已落库记录：{e}");
        }
        {
            let guard = crate::core::util::lock_recover(&self.summary_tracker);
            if guard.matches_day(start_ms) {
                return Ok(guard.snapshot());
            }
        }
        let rconn = self.read_lock();
        let mut guard = crate::core::util::lock_recover(&self.summary_tracker);
        if guard.matches_day(start_ms) {
            return Ok(guard.snapshot());
        }
        let snap = guard.hydrate(&rconn, start_ms)?;
        let seq = guard.snapshot_with_seq().0;
        self.summary_tx.send_replace((seq, snap.clone()));
        Ok(snap)
    }

    /// Async wrapper around [`Self::get_today_trading_summary`] on Tokio's blocking pool.
    pub async fn get_today_trading_summary_async(
        self: &std::sync::Arc<Self>,
        start_ms: i64,
    ) -> Result<TodayTradingSummary, String> {
        let db = std::sync::Arc::clone(self);
        tokio::task::spawn_blocking(move || db.get_today_trading_summary(start_ms))
            .await
            .map_err(|e| format!("读取今日交易汇总后台任务异常：{e}"))?
    }

    /// Delete `strategy_records` rows older than `keep_days`; returns rows removed.
    pub fn prune_strategy_records(&self, keep_days: i64) -> Result<usize, String> {
        let cutoff = Self::prune_cutoff_ms(keep_days);
        let conn = self.lock();
        conn.execute(
            "DELETE FROM strategy_records WHERE closed_at < ?1",
            params![cutoff],
        )
        .map_err(|e| format!("清理策略盈亏记录失败：{e}"))
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::DataEngine;
    use crate::portable::PortablePaths;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]

        #[test]
        fn p3_p4_sqlite_wal_pragmas_and_logging_dir(tag in "[a-z0-9]{4,10}") {
            let root = std::env::temp_dir().join(format!(
                "deun-db-prop-{}-p4-{tag}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&root);
            let data_dir = root.join("data");
            let paths = PortablePaths {
                db_path: data_dir.join("deun.db"),
                log_dir: data_dir.join("logs"),
                vault_key_path: data_dir.join("vault.key"),
                vault_enc_path: data_dir.join("vault.enc"),
                root,
                data_dir,
            };
            paths.ensure_dirs().expect("ensure_dirs");
            crate::logging::init(&paths.log_dir);

            let db = DataEngine::open(paths.clone()).expect("open db");
            {
                let conn = db.lock();
                let mode: String = conn
                    .query_row("PRAGMA journal_mode;", [], |r| r.get(0))
                    .expect("journal_mode");
                let busy: i64 = conn
                    .query_row("PRAGMA busy_timeout;", [], |r| r.get(0))
                    .expect("busy_timeout");
                let fk: i64 = conn
                    .query_row("PRAGMA foreign_keys;", [], |r| r.get(0))
                    .expect("foreign_keys");
                prop_assert_eq!(mode.to_ascii_lowercase(), "wal");
                prop_assert!(busy >= 5000);
                prop_assert_eq!(fk, 1);
            }
            drop(db);
            let _ = std::fs::remove_dir_all(&paths.root);
        }
    }
}

#[cfg(test)]
mod writer_tx_tests {
    use super::*;
    use crate::core::types::{OrderInfo, OrderStatus, TradeInfo};

    #[test]
    fn async_writer_rolls_back_atomically_and_flush_reports_err_on_fault() {
        let dir = std::env::temp_dir().join(format!("deun-writer-fault-{}", uuid::Uuid::new_v4()));
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.join("data"),
            db_path: dir.join("data").join("deun.db"),
            log_dir: dir.join("data").join("logs"),
            vault_key_path: dir.join("data").join("vault.key"),
            vault_enc_path: dir.join("data").join("vault.enc"),
        };
        let db = DataEngine::open(paths).expect("open db");

        // Fault injection: drop `trade_fills` table so the second statement in the batch fails.
        db.lock()
            .execute_batch("DROP TABLE trade_fills;")
            .expect("drop trade_fills");

        let order = OrderInfo {
            order_id: "oid-1".into(),
            client_order_id: "cloid-rollback-1".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status: OrderStatus::Filled,
            price: Some(60000.0),
            quantity: 0.1,
            filled_quantity: 0.1,
            remaining_quantity: 0.0,
            average_fill_price: Some(60000.0),
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 1000,
            updated_at: 1000,
            reduce_only: false,
            is_position_tpsl: false,
        };
        let fill = TradeInfo {
            trade_id: "t-1".into(),
            order_id: "oid-1".into(),
            client_order_id: "cl-fail-1".into(),
            account_id: "acc-1".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            price: 60000.0,
            quantity: 0.1,
            fee: Some(0.01),
            fee_currency: Some("USD".into()),
            timestamp: 1000,
        };

        {
            let w = db.order_writer.lock().expect("writer lock");
            w.send(OrderWriteCmd::Batch(vec![
                OrderWriteCmd::Save(Box::new(order.clone())),
                OrderWriteCmd::SaveFills {
                    cloid: order.client_order_id.clone(),
                    replace_local: true,
                    target_accounts: Vec::new(),
                    fills: vec![fill.clone()],
                },
            ]))
            .expect("enqueue atomic batch");
        }

        let flush_res = db.flush_order_history();
        assert!(
            flush_res.is_err(),
            "Flush MUST return Err when batch write fails, never false Ok"
        );

        // Atomic rollback verification: `order_history` must NOT contain the rolled-back row.
        let count: i64 = db
            .lock()
            .query_row(
                "SELECT COUNT(*) FROM order_history WHERE id = ?1",
                params![order.client_order_id],
                |r| r.get(0),
            )
            .expect("count order_history");
        assert_eq!(count, 0, "failed batch must roll back order_history atomically");

        // Deterministic same-batch dual-Flush test: hold an exclusive lock briefly
        // while queuing a barrier write so the writer thread drains
        // `[Save, SaveFills, Flush1, Flush2]` in one single batch, then verify BOTH
        // Flush callers receive `Err` (never `Ok(())` on the second Flush).
        {
            let wait_counter = |pair: &(Mutex<usize>, std::sync::Condvar), target: usize| {
                let (lock, cvar) = pair;
                let mut n = lock.lock().unwrap();
                while *n < target {
                    let (next, res) = cvar
                        .wait_timeout(n, std::time::Duration::from_secs(5))
                        .unwrap();
                    n = next;
                    assert!(!res.timed_out(), "timed out waiting for writer counter >= {target}");
                }
            };
            let started_before = *db.writer_started.0.lock().unwrap();
            let guard = db.lock();
            guard.execute_batch("BEGIN EXCLUSIVE").expect("begin exclusive");
            // Barrier write occupies the writer thread inside busy_timeout.
            db.save_order_history(&order);
            wait_counter(&db.writer_started, started_before + 1);

            let (tx1, rx1) = std::sync::mpsc::sync_channel(1);
            let (tx2, rx2) = std::sync::mpsc::sync_channel(1);
            {
                let w = db.order_writer.lock().expect("writer lock");
                let _ = w.send(OrderWriteCmd::Save(Box::new(order.clone())));
                let _ = w.send(OrderWriteCmd::SaveFills {
                    cloid: order.client_order_id.clone(),
                    replace_local: true,
                    target_accounts: Vec::new(),
                    fills: vec![fill.clone()],
                });
                let _ = w.send(OrderWriteCmd::Flush(tx1));
                let _ = w.send(OrderWriteCmd::Flush(tx2));
            }

            guard.execute_batch("ROLLBACK").expect("rollback exclusive");
            drop(guard);

            let res1 = rx1
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("flush 1 recv");
            let res2 = rx2
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("flush 2 recv");
            assert!(res1.is_err(), "first Flush in failed batch must return Err");
            assert!(
                res2.is_err(),
                "second Flush in same failed batch must ALSO return Err, got {:?}",
                res2
            );
        }

        let wait_batches = |target: usize| {
            let (lock, cvar) = &*db.writer_batches;
            let mut n = lock.lock().unwrap();
            while *n < target {
                let (next, res) = cvar
                    .wait_timeout(n, std::time::Duration::from_secs(5))
                    .unwrap();
                n = next;
                assert!(!res.timed_out(), "timed out waiting for writer_batches >= {target}");
            }
        };

        // Cross-batch test: failed write batch WITHOUT Flush must retain `pending_err`
        // so a subsequent standalone `flush_order_history()` still observes `Err`, and
        // once `trade_fills` is restored, a clean write + Flush returns `Ok(())`.
        let batches_before = *db.writer_batches.0.lock().unwrap();
        {
            let w = db.order_writer.lock().expect("writer lock");
            w.send(OrderWriteCmd::Batch(vec![
                OrderWriteCmd::Save(Box::new(order.clone())),
                OrderWriteCmd::SaveFills {
                    cloid: order.client_order_id.clone(),
                    replace_local: true,
                    target_accounts: Vec::new(),
                    fills: vec![fill.clone()],
                },
            ]))
            .expect("enqueue cross-batch fault");
        }
        wait_batches(batches_before + 1);

        // A dropped/timed-out Flush receiver must NOT consume `pending_err`.
        let batches_before_dropped = *db.writer_batches.0.lock().unwrap();
        {
            let (dropped_tx, dropped_rx) = std::sync::mpsc::sync_channel(1);
            drop(dropped_rx);
            let _ = db
                .order_writer
                .lock()
                .expect("writer lock")
                .send(OrderWriteCmd::Flush(dropped_tx));
        }
        wait_batches(batches_before_dropped + 1);

        let delayed_flush = db.flush_order_history();
        assert!(
            delayed_flush.is_err(),
            "subsequent Flush after a failed non-Flush batch (and dropped Flush) must return Err, got {:?}",
            delayed_flush
        );

        // Restore schema and verify normal write + Flush recovers to Ok(()).
        db.lock()
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS trade_fills(
                    trade_id TEXT PRIMARY KEY,
                    client_order_id TEXT NOT NULL,
                    exchange_id TEXT NOT NULL,
                    timestamp INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    account_id TEXT NOT NULL DEFAULT '',
                    order_id TEXT NOT NULL DEFAULT '',
                    is_local INTEGER NOT NULL DEFAULT 0,
                    price REAL NOT NULL DEFAULT 0.0,
                    quantity REAL NOT NULL DEFAULT 0.0,
                    fee REAL,
                    fee_currency TEXT NOT NULL DEFAULT ''
                );",
            )
            .expect("recreate trade_fills");
        db.save_order_history(&order);
        db.save_trade_fills(&order.client_order_id, true, std::slice::from_ref(&fill));
        assert!(
            db.flush_order_history().is_ok(),
            "Flush after schema recovery and clean write must return Ok(())"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn writer_fails_fast_when_db_unopenable() {
        let dir = std::env::temp_dir().join(format!("deun-writer-badpath-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create dir");
        // SQLite cannot open a directory path as a database file.
        let started = std::sync::Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
        let batches = std::sync::Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
        let (stx, _) = tokio::sync::watch::channel((0u64, TodayTradingSummary::default()));
        let res = spawn_order_history_writer(
            dir.clone(),
            std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            std::sync::Arc::new(Mutex::new(DailySummaryTracker::default())),
            stx,
            started,
            batches,
        );
        assert!(res.is_err(), "writer must fail fast when SQLite cannot open db_path");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn save_falls_back_sync_when_writer_disconnected() {
        let dir = std::env::temp_dir().join(format!("deun-writer-fallback-{}", uuid::Uuid::new_v4()));
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.join("data"),
            db_path: dir.join("data").join("deun.db"),
            log_dir: dir.join("data").join("logs"),
            vault_key_path: dir.join("data").join("vault.key"),
            vault_enc_path: dir.join("data").join("vault.enc"),
        };
        let db = DataEngine::open(paths).expect("open db");

        // Replace writer sender with a disconnected channel.
        let (dead_tx, dead_rx) = std::sync::mpsc::channel();
        drop(dead_rx);
        *db.order_writer.lock().expect("writer lock") = dead_tx;

        let order = OrderInfo {
            order_id: "oid-fb".into(),
            client_order_id: "cloid-fallback-1".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "ioc".into(),
            status: OrderStatus::Filled,
            price: Some(60000.0),
            quantity: 0.1,
            filled_quantity: 0.1,
            remaining_quantity: 0.0,
            average_fill_price: Some(60000.0),
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 2000,
            updated_at: 2000,
            reduce_only: false,
            is_position_tpsl: false,
        };
        let fill = TradeInfo {
            trade_id: "t-fb-1".into(),
            order_id: "oid-fb".into(),
            client_order_id: "cloid-fallback-1".into(),
            account_id: "acc-1".into(),
            exchange_id: "hyperliquid".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            price: 60000.0,
            quantity: 0.1,
            fee: Some(0.01),
            fee_currency: Some("USD".into()),
            timestamp: 2000,
        };

        db.save_order_history(&order);
        db.save_trade_fills(&order.client_order_id, false, std::slice::from_ref(&fill));

        let order_count: i64 = db
            .lock()
            .query_row(
                "SELECT COUNT(*) FROM order_history WHERE id = ?1",
                params![order.client_order_id],
                |r| r.get(0),
            )
            .expect("count order_history");
        let fill_count: i64 = db
            .lock()
            .query_row(
                "SELECT COUNT(*) FROM trade_fills WHERE trade_id = ?1",
                params![format!("{}:{}:{}", fill.exchange_id, fill.account_id, fill.trade_id)],
                |r| r.get(0),
            )
            .expect("count trade_fills");
        assert_eq!(order_count, 1, "order must be persisted via sync fallback");
        assert_eq!(fill_count, 1, "fill must be persisted via sync fallback");

        let _ = std::fs::remove_dir_all(&dir);
    }

    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(16))]

        #[test]
        fn prop_writer_batch_commits_or_rolls_back_atomically(
            order_count in 1usize..=8,
            inject_fault in any::<bool>(),
        ) {
            let dir = std::env::temp_dir().join(format!("deun-writer-prop-{}", uuid::Uuid::new_v4()));
            let paths = PortablePaths {
                root: dir.clone(),
                data_dir: dir.join("data"),
                db_path: dir.join("data").join("deun.db"),
                log_dir: dir.join("data").join("logs"),
                vault_key_path: dir.join("data").join("vault.key"),
                vault_enc_path: dir.join("data").join("vault.enc"),
            };
            let db = DataEngine::open(paths).expect("open db");
            if inject_fault {
                db.lock()
                    .execute_batch("DROP TABLE trade_fills;")
                    .expect("drop trade_fills");
            }

            let mut cmds = Vec::with_capacity(order_count + 1);
            for i in 0..order_count {
                cmds.push(OrderWriteCmd::Save(Box::new(OrderInfo {
                    order_id: format!("oid-{i}"),
                    client_order_id: format!("cloid-prop-{i}"),
                    exchange_id: "hyperliquid".into(),
                    account_id: "acc-1".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    order_type: "ioc".into(),
                    status: OrderStatus::Filled,
                    price: Some(60000.0 + i as f64),
                    quantity: 0.1,
                    filled_quantity: 0.1,
                    remaining_quantity: 0.0,
                    average_fill_price: Some(60000.0 + i as f64),
                    trigger_px: None,
                    tpsl: None,
                    error: None,
                    origin: "manual".into(),
                    created_at: 1000 + i as i64,
                    updated_at: 1000 + i as i64,
                    reduce_only: false,
                    is_position_tpsl: false,
                })));
            }
            cmds.push(OrderWriteCmd::SaveFills {
                cloid: "cloid-prop-0".into(),
                replace_local: true,
                target_accounts: Vec::new(),
                fills: vec![TradeInfo {
                    trade_id: "t-prop-0".into(),
                    order_id: "oid-0".into(),
                    client_order_id: "cloid-prop-0".into(),
                    account_id: "acc-1".into(),
                    exchange_id: "hyperliquid".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    price: 60000.0,
                    quantity: 0.1,
                    fee: Some(0.01),
                    fee_currency: Some("USD".into()),
                    timestamp: 1000,
                }],
            });

            {
                let w = db.order_writer.lock().expect("writer lock");
                w.send(OrderWriteCmd::Batch(cmds))
                    .expect("enqueue atomic batch");
            }

            let flush_res = db.flush_order_history();
            let order_rows: i64 = db
                .lock()
                .query_row("SELECT COUNT(*) FROM order_history", [], |r| r.get(0))
                .expect("count order_history");

            if inject_fault {
                prop_assert!(flush_res.is_err());
                prop_assert_eq!(order_rows, 0);
            } else {
                prop_assert!(flush_res.is_ok());
                prop_assert_eq!(order_rows, order_count as i64);
                let fill_rows: i64 = db
                    .lock()
                    .query_row("SELECT COUNT(*) FROM trade_fills", [], |r| r.get(0))
                    .expect("count trade_fills");
                prop_assert_eq!(fill_rows, 1);
            }

            drop(db);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn order_history_upsert_ignores_older_timestamp() {
        let dir = std::env::temp_dir().join(format!(
            "perp_order_stale_guard_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = crate::PortablePaths {
            root: dir.clone(),
            data_dir: dir.join("data"),
            log_dir: dir.join("logs"),
            db_path: dir.join("data").join("deun.db"),
            vault_key_path: dir.join("data").join("vault.key"),
            vault_enc_path: dir.join("data").join("vault.enc"),
        };
        if let Ok(db) = DataEngine::open(paths) {
            let make = |status: crate::core::types::OrderStatus, updated_at: i64| {
                crate::core::types::OrderInfo {
                    order_id: "oid-1".into(),
                    client_order_id: "cloid-stale-guard".into(),
                    exchange_id: "hyperliquid".into(),
                    account_id: "acc-1".into(),
                    symbol: "BTC".into(),
                    side: "buy".into(),
                    order_type: "limit".into(),
                    status,
                    price: Some(90000.0),
                    quantity: 0.1,
                    filled_quantity: 0.0,
                    remaining_quantity: 0.1,
                    average_fill_price: None,
                    error: None,
                    trigger_px: None,
                    tpsl: None,
                    reduce_only: false,
                    is_position_tpsl: false,
                    origin: "manual".into(),
                    created_at: 1_000,
                    updated_at,
                }
            };
            db.save_order_history(&make(crate::core::types::OrderStatus::Filled, 2_000));
            assert!(db.flush_order_history().is_ok());

            db.save_order_history(&make(crate::core::types::OrderStatus::Open, 1_000));
            assert!(db.flush_order_history().is_ok());

            let rows = db.load_order_history(10);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].status, crate::core::types::OrderStatus::Filled);
            assert_eq!(rows[0].updated_at, 2_000);
        } else {
            panic!("failed to open temp DataEngine");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn trade_fills_namespace_per_exchange_and_skip_stale_local_after_real() {
        let dir = std::env::temp_dir().join(format!(
            "deun_fills_ns_{}_{}",
            std::process::id(),
            crate::core::util::now_ms()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.clone(),
            log_dir: dir.clone(),
            db_path: dir.join("deun.db"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
        };
        let db = DataEngine::open(paths).expect("open db");
        let make_fill = |tid: &str, ex: &str, cloid: &str, ts: i64| crate::core::types::TradeInfo {
            trade_id: tid.to_string(),
            order_id: "oid-1".to_string(),
            client_order_id: cloid.to_string(),
            account_id: "acc-1".to_string(),
            exchange_id: ex.to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            price: 100.0,
            quantity: 1.0,
            fee: Some(0.01),
            fee_currency: Some("USDC".to_string()),
            timestamp: ts,
        };

        // Same numeric trade_id on two different venues must both persist.
        db.save_trade_fills("c-1", false, &[make_fill("12345", "lighter", "c-1", 1000)]);
        db.save_trade_fills("c-2", false, &[make_fill("12345", "arcus", "c-2", 1001)]);
        // Empty trade_id on two distinct fills must both persist without colliding.
        db.save_trade_fills("c-3", false, &[make_fill("", "hyperliquid", "c-3", 1002)]);
        db.save_trade_fills("c-4", false, &[make_fill("", "hyperliquid", "c-4", 1003)]);
        // Late-arriving local: fill for c-1 after real fill exists must be skipped.
        db.save_trade_fills("c-1", false, &[make_fill("local:c-1", "lighter", "c-1", 999)]);
        db.flush_order_history().expect("flush");

        // Lighter self-trade (same trade_id, sell + buy legs) must persist both legs without clobbering.
        let mut self_sell = make_fill("77777", "lighter", "c-self-sell", 1010);
        self_sell.side = "sell".to_string();
        self_sell.order_id = "ask-1".to_string();
        let mut self_buy = make_fill("77777", "lighter", "c-self-buy", 1010);
        self_buy.side = "buy".to_string();
        self_buy.order_id = "bid-1".to_string();
        db.save_trade_fills("c-self-sell", false, &[self_sell]);
        db.save_trade_fills("c-self-buy", false, &[self_buy]);
        db.flush_order_history().expect("flush self-trade");

        let rows = db.load_trade_fills(20);
        assert_eq!(rows.len(), 6, "expected 6 distinct fills including both legs of Lighter self-trade");
        assert!(rows.iter().all(|r| !r.trade_id.starts_with("local:")));
        assert!(rows.iter().any(|r| r.client_order_id == "c-self-sell" && r.side == "sell"));
        assert!(rows.iter().any(|r| r.client_order_id == "c-self-buy" && r.side == "buy"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn trade_fills_replace_local_and_same_batch_skip_local_after_real() {
        let dir = std::env::temp_dir().join(format!(
            "deun_fills_replace_guard_{}_{}",
            std::process::id(),
            crate::core::util::now_ms()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.clone(),
            log_dir: dir.clone(),
            db_path: dir.join("deun.db"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
        };
        let db = DataEngine::open(paths).expect("open db");
        let make_fill = |tid: &str, ex: &str, cloid: &str, ts: i64| crate::core::types::TradeInfo {
            trade_id: tid.to_string(),
            order_id: "oid-1".to_string(),
            client_order_id: cloid.to_string(),
            account_id: "acc-1".to_string(),
            exchange_id: ex.to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            price: 100.0,
            quantity: 1.0,
            fee: Some(0.01),
            fee_currency: Some("USDC".to_string()),
            timestamp: ts,
        };

        // Case 1: replace_local=true must NOT insert a local: fill when a real fill already exists in SQLite.
        db.save_trade_fills("c-existing", false, &[make_fill("real-1", "lighter", "c-existing", 1000)]);
        db.flush_order_history().expect("flush real");
        db.save_trade_fills(
            "c-existing",
            true,
            &[make_fill("local:c-existing", "lighter", "c-existing", 1001)],
        );
        db.flush_order_history().expect("flush local with replace_local");

        // Case 2: [real_fill, local_fill] in the same batch must skip the trailing local: fill.
        db.save_trade_fills(
            "c-batch",
            true,
            &[
                make_fill("real-2", "arcus", "c-batch", 2000),
                make_fill("local:c-batch", "arcus", "c-batch", 2001),
            ],
        );
        db.flush_order_history().expect("flush mixed batch");

        // Case 3: [local_fill, real_fill] (local BEFORE real) in the same batch must skip the
        // leading local: fill under both replace_local=false and replace_local=true.
        db.save_trade_fills(
            "c-batch-local-first-keep",
            false,
            &[
                make_fill("local:c-batch-local-first-keep", "arcus", "c-batch-local-first-keep", 3000),
                make_fill("real-3", "arcus", "c-batch-local-first-keep", 3001),
            ],
        );
        db.save_trade_fills(
            "c-batch-local-first-replace",
            true,
            &[
                make_fill("local:c-batch-local-first-replace", "arcus", "c-batch-local-first-replace", 4000),
                make_fill("real-4", "arcus", "c-batch-local-first-replace", 4001),
            ],
        );
        db.flush_order_history().expect("flush local-first batches");

        let rows = db.load_trade_fills(20);
        assert_eq!(rows.len(), 4, "expected only the 4 real fills to persist");
        assert!(rows.iter().all(|r| !r.trade_id.starts_with("local:")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn trade_fills_empty_cloid_replace_local_preserves_other_placeholders() {
        let dir = std::env::temp_dir().join(format!(
            "deun_fills_empty_cloid_guard_{}_{}",
            std::process::id(),
            crate::core::util::now_ms()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.clone(),
            log_dir: dir.clone(),
            db_path: dir.join("deun.db"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
        };
        let db = DataEngine::open(paths).expect("open db");
        let make_fill = |tid: &str, oid: &str, ts: i64| crate::core::types::TradeInfo {
            trade_id: tid.to_string(),
            order_id: oid.to_string(),
            client_order_id: String::new(),
            account_id: "acc-1".to_string(),
            exchange_id: "lighter".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            price: 100.0,
            quantity: 1.0,
            fee: Some(0.01),
            fee_currency: Some("USDC".to_string()),
            timestamp: ts,
        };

        db.save_trade_fills("", false, &[make_fill("local:order-a", "oid-a", 1000)]);
        db.flush_order_history().expect("flush placeholder");

        db.save_trade_fills("", true, &[make_fill("real-b", "oid-b", 2000)]);
        db.flush_order_history().expect("flush empty cloid real fill");

        let rows = db.load_trade_fills(20);
        assert_eq!(rows.len(), 2, "empty-cloid replace_local must not delete unrelated local placeholders");
        assert!(rows.iter().any(|r| r.trade_id == "local:order-a"));
        assert!(rows.iter().any(|r| r.trade_id.ends_with("real-b") && !r.trade_id.starts_with("local:")));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn order_history_newer_ts_guards_non_terminal_filled_qty_regression() {
        let dir = std::env::temp_dir().join(format!(
            "deun_order_non_term_guard_{}_{}",
            std::process::id(),
            crate::core::util::now_ms()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.clone(),
            log_dir: dir.clone(),
            db_path: dir.join("deun.db"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
        };
        let db = DataEngine::open(paths).expect("open db");
        let make = |status: crate::core::types::OrderStatus, filled_qty: f64, updated_at: i64| {
            crate::core::types::OrderInfo {
                order_id: "oid-part-1".into(),
                client_order_id: "ord-part-1".into(),
                exchange_id: "hyperliquid".into(),
                account_id: "acc-1".into(),
                symbol: "BTC".into(),
                side: "buy".into(),
                order_type: "limit".into(),
                status,
                price: Some(60000.0),
                quantity: 1.0,
                filled_quantity: filled_qty,
                remaining_quantity: 1.0 - filled_qty,
                average_fill_price: if filled_qty > 0.0 { Some(60000.0) } else { None },
                trigger_px: None,
                tpsl: None,
                error: None,
                origin: "manual".into(),
                created_at: 1000,
                updated_at,
                reduce_only: false,
                is_position_tpsl: false,
            }
        };
        db.save_order_history(&make(crate::core::types::OrderStatus::PartiallyFilled, 0.5, 1000));
        db.flush_order_history().unwrap();

        db.save_order_history(&make(crate::core::types::OrderStatus::Open, 0.0, 1001));
        db.flush_order_history().unwrap();

        let loaded = db.load_order_history(10);
        let row = loaded.iter().find(|o| o.client_order_id == "ord-part-1").unwrap();
        assert_eq!(row.status, crate::core::types::OrderStatus::PartiallyFilled);
        assert!((row.filled_quantity - 0.5).abs() < 1e-9);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn order_history_same_ts_guards_terminal_and_filled_qty() {
        let dir = std::env::temp_dir().join(format!(
            "deun_order_same_ts_guard_{}_{}",
            std::process::id(),
            crate::core::util::now_ms()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.clone(),
            log_dir: dir.clone(),
            db_path: dir.join("deun.db"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
        };
        let db = DataEngine::open(paths).expect("open db");
        let make_order = |cloid: &str,
                          status: crate::core::types::OrderStatus,
                          filled_qty: f64,
                          updated_at: i64| crate::core::types::OrderInfo {
            order_id: "oid-1".into(),
            client_order_id: cloid.into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            status,
            price: Some(60000.0),
            quantity: 1.0,
            filled_quantity: filled_qty,
            remaining_quantity: 1.0 - filled_qty,
            average_fill_price: if filled_qty > 0.0 { Some(60000.0) } else { None },
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 1000,
            updated_at,
            reduce_only: false,
            is_position_tpsl: false,
        };

        // 1. Terminal Filled row must NOT be overwritten by non-terminal Open row at equal updated_at.
        db.save_order_history(&make_order("c-term", crate::core::types::OrderStatus::Filled, 1.0, 2000));
        db.flush_order_history().expect("flush filled");
        db.save_order_history(&make_order("c-term", crate::core::types::OrderStatus::Open, 1.0, 2000));
        db.flush_order_history().expect("flush stale open");

        // 2. Higher filled_quantity must NOT be regressed by lower filled_quantity at equal updated_at.
        db.save_order_history(&make_order(
            "c-fill",
            crate::core::types::OrderStatus::PartiallyFilled,
            0.8,
            2000,
        ));
        db.flush_order_history().expect("flush higher fill");
        db.save_order_history(&make_order(
            "c-fill",
            crate::core::types::OrderStatus::PartiallyFilled,
            0.2,
            2000,
        ));
        db.flush_order_history().expect("flush lower fill");

        // 3. Non-terminal row CAN still advance to terminal Filled at equal updated_at.
        db.save_order_history(&make_order("c-adv", crate::core::types::OrderStatus::Open, 0.0, 2000));
        db.flush_order_history().expect("flush open");
        db.save_order_history(&make_order("c-adv", crate::core::types::OrderStatus::Filled, 1.0, 2000));
        db.flush_order_history().expect("flush advanced filled");

        // 4. Terminal Filled row must NOT be overwritten by non-terminal Open row even at newer updated_at.
        db.save_order_history(&make_order("c-term-newer", crate::core::types::OrderStatus::Filled, 1.0, 2000));
        db.flush_order_history().expect("flush filled newer");
        db.save_order_history(&make_order("c-term-newer", crate::core::types::OrderStatus::Open, 0.5, 3000));
        db.flush_order_history().expect("flush newer non-terminal");

        // 5. Terminal Canceled row must NOT regress filledQuantity even at newer updated_at.
        db.save_order_history(&make_order("c-term-reg", crate::core::types::OrderStatus::Canceled, 0.7, 2000));
        db.flush_order_history().expect("flush canceled 0.7");
        db.save_order_history(&make_order("c-term-reg", crate::core::types::OrderStatus::Canceled, 0.2, 3000));
        db.flush_order_history().expect("flush canceled regressed 0.2");

        let rows = db.load_order_history(20);
        let term = rows.iter().find(|r| r.client_order_id == "c-term").expect("c-term");
        assert_eq!(term.status, crate::core::types::OrderStatus::Filled);
        assert!((term.filled_quantity - 1.0).abs() < 1e-12);

        let fill = rows.iter().find(|r| r.client_order_id == "c-fill").expect("c-fill");
        assert_eq!(fill.status, crate::core::types::OrderStatus::PartiallyFilled);
        assert!((fill.filled_quantity - 0.8).abs() < 1e-12);

        let adv = rows.iter().find(|r| r.client_order_id == "c-adv").expect("c-adv");
        assert_eq!(adv.status, crate::core::types::OrderStatus::Filled);
        assert!((adv.filled_quantity - 1.0).abs() < 1e-12);

        let term_newer = rows.iter().find(|r| r.client_order_id == "c-term-newer").expect("c-term-newer");
        assert_eq!(term_newer.status, crate::core::types::OrderStatus::Filled);
        assert!((term_newer.filled_quantity - 1.0).abs() < 1e-12);

        let term_reg = rows.iter().find(|r| r.client_order_id == "c-term-reg").expect("c-term-reg");
        assert_eq!(term_reg.status, crate::core::types::OrderStatus::Canceled);
        assert!((term_reg.filled_quantity - 0.7).abs() < 1e-12);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn order_history_same_ts_same_qty_preserves_average_fill_price() {
        let dir = std::env::temp_dir().join(format!(
            "deun_order_vwap_guard_{}_{}",
            std::process::id(),
            crate::core::util::now_ms()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.clone(),
            log_dir: dir.clone(),
            db_path: dir.join("deun.db"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
        };
        let db = DataEngine::open(paths).expect("open db");
        let base = |avg_px: Option<f64>| crate::core::types::OrderInfo {
            order_id: "oid-vwap".into(),
            client_order_id: "c-vwap".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            status: crate::core::types::OrderStatus::Filled,
            price: Some(60000.0),
            quantity: 1.0,
            filled_quantity: 1.0,
            remaining_quantity: 0.0,
            average_fill_price: avg_px,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 1000,
            updated_at: 2000,
            reduce_only: false,
            is_position_tpsl: false,
        };

        db.save_order_history(&base(Some(60123.5)));
        db.flush_order_history().expect("flush with vwap");
        db.save_order_history(&base(None));
        db.flush_order_history().expect("flush with null vwap");
        let mut newer_null = base(None);
        newer_null.updated_at = 3000;
        db.save_order_history(&newer_null);
        db.flush_order_history().expect("flush newer with null vwap");

        let rows = db.load_order_history(10);
        let saved = rows
            .iter()
            .find(|r| r.client_order_id == "c-vwap")
            .expect("c-vwap row");
        assert_eq!(saved.average_fill_price, Some(60123.5));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn order_history_blocks_terminal_to_different_terminal_overwrite_while_allowing_same_terminal_price_backfill() {
        let dir = std::env::temp_dir().join(format!(
            "deun_term_overwrite_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = PortablePaths {
            root: dir.clone(),
            data_dir: dir.clone(),
            log_dir: dir.clone(),
            db_path: dir.join("deun.db"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
        };
        let db = DataEngine::open(paths).expect("open db");
        let filled_no_vwap = crate::core::types::OrderInfo {
            order_id: "oid-term".into(),
            client_order_id: "c-term".into(),
            exchange_id: "hyperliquid".into(),
            account_id: "acc-1".into(),
            symbol: "BTC".into(),
            side: "buy".into(),
            order_type: "limit".into(),
            status: crate::core::types::OrderStatus::Filled,
            price: Some(60000.0),
            quantity: 1.0,
            filled_quantity: 1.0,
            remaining_quantity: 0.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".into(),
            created_at: 1000,
            updated_at: 2000,
            reduce_only: false,
            is_position_tpsl: false,
        };
        db.save_order_history(&filled_no_vwap);
        db.flush_order_history().expect("flush filled");

        // A later write with a DIFFERENT terminal status (canceled) and newer ts must be rejected.
        let mut wrong_terminal = filled_no_vwap.clone();
        wrong_terminal.status = crate::core::types::OrderStatus::Canceled;
        wrong_terminal.updated_at = 3000;
        db.save_order_history(&wrong_terminal);
        db.flush_order_history().expect("flush canceled");

        let rows = db.load_order_history(10);
        let saved = rows
            .iter()
            .find(|r| r.client_order_id == "c-term")
            .expect("c-term row");
        assert_eq!(saved.status, crate::core::types::OrderStatus::Filled);

        // Same terminal status with averageFillPrice backfill must still succeed.
        let mut same_terminal_backfill = filled_no_vwap.clone();
        same_terminal_backfill.average_fill_price = Some(60050.0);
        same_terminal_backfill.updated_at = 4000;
        db.save_order_history(&same_terminal_backfill);
        db.flush_order_history().expect("flush backfill");

        let rows2 = db.load_order_history(10);
        let saved2 = rows2
            .iter()
            .find(|r| r.client_order_id == "c-term")
            .expect("c-term row");
        assert_eq!(saved2.status, crate::core::types::OrderStatus::Filled);
        assert_eq!(saved2.average_fill_price, Some(60050.0));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn order_history_scalar_columns_populated_and_migration_idempotent() {
        let dir = std::env::temp_dir().join(format!(
            "deun-scalar-oh-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let data_dir = dir.join("data");
        let paths = PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: dir.clone(),
            data_dir,
        };
        let db = DataEngine::open(paths).expect("open db");

        // Re-running migration must succeed idempotently.
        {
            let mut conn = db.lock();
            migrate_order_history_scalar_columns(&mut conn).expect("idempotent migrate");
        }

        let order = crate::core::types::OrderInfo {
            order_id: "oid-sc-1".to_string(),
            client_order_id: "cloid-sc-1".to_string(),
            exchange_id: "test_ex".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: crate::core::types::OrderStatus::PartiallyFilled,
            price: Some(60_000.0),
            quantity: 1.0,
            filled_quantity: 0.4,
            remaining_quantity: 0.6,
            average_fill_price: Some(59_950.5),
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: "manual".to_string(),
            created_at: 1000,
            updated_at: 1500,
        };
        db.save_order_history(&order);
        db.flush_order_history().expect("flush");

        let (st, fq, px): (String, f64, Option<f64>) = db
            .lock()
            .query_row(
                "SELECT status, filled_qty, avg_fill_px FROM order_history WHERE id = ?1",
                params!["cloid-sc-1"],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .expect("read scalar cols");
        assert_eq!(st, "partially_filled");
        assert!((fq - 0.4).abs() < 1e-12);
        assert_eq!(px, Some(59_950.5));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn trade_fills_upsert_rejects_older_timestamp_accepts_equal_or_newer() {
        let dir = std::env::temp_dir().join(format!(
            "deun-fill-ts-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let data_dir = dir.join("data");
        let paths = PortablePaths {
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
            root: dir.clone(),
            data_dir,
        };
        let db = DataEngine::open(paths).expect("open db");

        let make_fill = |ts: i64, price: f64| crate::core::types::TradeInfo {
            trade_id: "fill-1".to_string(),
            order_id: "oid-1".to_string(),
            client_order_id: "cloid-fill-1".to_string(),
            exchange_id: "test_ex".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            price,
            quantity: 0.5,
            fee: Some(0.1),
            fee_currency: Some("USD".to_string()),
            timestamp: ts,
        };

        db.save_trade_fills("cloid-fill-1", false, &[make_fill(2000, 60_000.0)]);
        db.flush_order_history().expect("flush initial fill");

        // Older timestamp must be ignored.
        db.save_trade_fills("cloid-fill-1", false, &[make_fill(1000, 50_000.0)]);
        db.flush_order_history().expect("flush older fill");
        let (ts1, payload1): (i64, String) = db
            .lock()
            .query_row(
                "SELECT timestamp, payload_json FROM trade_fills WHERE trade_id = ?1",
                params!["test_ex:acc-1:fill-1"],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .expect("read fill after older");
        let f1: crate::core::types::TradeInfo = serde_json::from_str(&payload1).expect("parse fill1");
        assert_eq!(ts1, 2000);
        assert!((f1.price - 60_000.0).abs() < 1e-9);

        // Equal timestamp must be accepted.
        db.save_trade_fills("cloid-fill-1", false, &[make_fill(2000, 60_100.0)]);
        db.flush_order_history().expect("flush equal fill");
        let (ts2, payload2): (i64, String) = db
            .lock()
            .query_row(
                "SELECT timestamp, payload_json FROM trade_fills WHERE trade_id = ?1",
                params!["test_ex:acc-1:fill-1"],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .expect("read fill after equal");
        let f2: crate::core::types::TradeInfo = serde_json::from_str(&payload2).expect("parse fill2");
        assert_eq!(ts2, 2000);
        assert!((f2.price - 60_100.0).abs() < 1e-9);

        // Newer timestamp must be accepted.
        db.save_trade_fills("cloid-fill-1", false, &[make_fill(3000, 61_000.0)]);
        db.flush_order_history().expect("flush newer fill");
        let (ts3, payload3): (i64, String) = db
            .lock()
            .query_row(
                "SELECT timestamp, payload_json FROM trade_fills WHERE trade_id = ?1",
                params!["test_ex:acc-1:fill-1"],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .expect("read fill after newer");
        let f3: crate::core::types::TradeInfo = serde_json::from_str(&payload3).expect("parse fill3");
        assert_eq!(ts3, 3000);
        assert!((f3.price - 61_000.0).abs() < 1e-9);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn flush_order_history_async_completes_via_spawn_blocking() {
        let dir = std::env::temp_dir().join(format!(
            "deun_async_flush_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let paths = PortablePaths {
            db_path: dir.join("async_flush.db"),
            log_dir: dir.join("logs"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
            data_dir: dir.clone(),
            root: dir.clone(),
        };
        let db = std::sync::Arc::new(DataEngine::open(paths).unwrap());
        db.flush_order_history_async()
            .await
            .expect("flush_order_history_async ok");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn get_today_trading_summary_aggregates_flushed_fills_and_strategy_records() {
        let dir = std::env::temp_dir().join(format!(
            "deun_today_summary_{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&dir);
        struct TempDirGuard(std::path::PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _guard = TempDirGuard(dir.clone());
        let paths = PortablePaths {
            db_path: dir.join("summary.db"),
            log_dir: dir.join("logs"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
            data_dir: dir.clone(),
            root: dir.clone(),
        };
        let db = DataEngine::open(paths).unwrap();
        let midnight_ms = 1_700_000_000_000i64;

        let make_fill = |tid: &str, ts: i64, price: f64, qty: f64, fee: Option<f64>, cur: Option<&str>| {
            crate::core::types::TradeInfo {
                trade_id: tid.to_string(),
                order_id: "oid-1".to_string(),
                client_order_id: "cloid-1".to_string(),
                account_id: "acc-1".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                side: "buy".to_string(),
                price,
                quantity: qty,
                fee,
                fee_currency: cur.map(|s| s.to_string()),
                timestamp: ts,
            }
        };

        // Queue async fills WITHOUT manual flush to prove get_today_trading_summary flushes first.
        db.save_trade_fills(
            "cloid-1",
            false,
            &[
                // Yesterday: must be excluded
                make_fill("t-old", midnight_ms - 1, 50_000.0, 1.0, Some(10.0), Some("USDC")),
                // Today USD-pegged fee
                make_fill("t-usd", midnight_ms + 100, 60_000.0, 0.5, Some(15.0), Some("USDC")),
                // Today non-USD fee (ETH -> counted in volume & fee_missing_count, excluded from total_fee_usd)
                make_fill("t-eth", midnight_ms + 200, 2_000.0, 2.0, Some(0.01), Some("ETH")),
                // Today missing fee
                make_fill("t-none", midnight_ms + 300, 100.0, 10.0, None, None),
            ],
        );

        // Insert a malformed payload_json row and strategy records directly.
        {
            let conn = db.lock();
            conn.execute(
                "INSERT INTO trade_fills (trade_id, client_order_id, exchange_id, timestamp, payload_json) VALUES (?1, ?2, ?3, ?4, ?5)",
                params!["corrupt:1", "cloid-bad", "hyperliquid", midnight_ms + 400, "{not-valid-json"],
            )
            .expect("insert corrupt row");
            conn.execute(
                "INSERT INTO strategy_records (id, strategy_id, strategy_kind, symbol, exchange_a, exchange_b, opened_at, closed_at, notional_usd, fee_usd, net_pnl_usd, return_pct, close_reason) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params!["r-old", "s1", "rotation", "BTC", "hyperliquid", "lighter", midnight_ms - 5000, midnight_ms - 10, 1000.0, 0.0, 99.0, 9.9, "normal"],
            )
            .expect("insert old record");
            conn.execute(
                "INSERT INTO strategy_records (id, strategy_id, strategy_kind, symbol, exchange_a, exchange_b, opened_at, closed_at, notional_usd, fee_usd, net_pnl_usd, return_pct, close_reason) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params!["r-1", "s1", "rotation", "BTC", "hyperliquid", "lighter", midnight_ms, midnight_ms + 1000, 1000.0, 0.5, 12.5, 1.25, "take_profit"],
            )
            .expect("insert normal record");
            conn.execute(
                "INSERT INTO strategy_records (id, strategy_id, strategy_kind, symbol, exchange_a, exchange_b, opened_at, closed_at, notional_usd, fee_usd, net_pnl_usd, return_pct, close_reason) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
                params!["r-2", "s1", "rotation", "ETH", "hyperliquid", "lighter", midnight_ms, midnight_ms + 2000, 1000.0, 0.0, -2.5, -0.25, "orphan_flatten"],
            )
            .expect("insert rescue record");
        }

        let summary = db
            .get_today_trading_summary(midnight_ms)
            .expect("today summary ok");
        assert_eq!(summary.fill_count, 3);
        assert!((summary.volume_usd - (30_000.0 + 4_000.0 + 1_000.0)).abs() < 1e-6);
        assert!((summary.total_fee_usd - 15.0).abs() < 1e-6);
        assert_eq!(summary.fee_known_count, 1);
        assert!((summary.fee_known_volume_usd - 30_000.0).abs() < 1e-6);
        assert_eq!(summary.fee_missing_count, 2);
        assert!((summary.realized_pnl_usd - 10.0).abs() < 1e-6);
        assert_eq!(summary.round_count, 1);
        assert_eq!(summary.rescue_count, 1);
    }

    #[test]
    fn pr3_v3_migration_incremental_tracker_and_shutdown_bounded() {
        let dir = std::env::temp_dir().join(format!("deun-pr3-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create dir");
        struct TempDirGuard(std::path::PathBuf);
        impl Drop for TempDirGuard {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let _guard = TempDirGuard(dir.clone());
        let db_path = dir.join("pr3.db");

        // Seed a schema v2 database without v3 scalar columns on trade_fills.
        let midnight_ms = 1_700_000_000_000i64;
        {
            let conn = Connection::open(&db_path).expect("seed v2 db");
            conn.execute_batch(
                "CREATE TABLE settings(key TEXT PRIMARY KEY, value TEXT);
                 CREATE TABLE trade_fills(
                   trade_id TEXT PRIMARY KEY,
                   client_order_id TEXT NOT NULL,
                   exchange_id TEXT NOT NULL,
                   timestamp INTEGER NOT NULL,
                   payload_json TEXT NOT NULL
                 );
                 PRAGMA user_version = 2;",
            )
            .expect("seed v2 schema");
            let fill = crate::core::types::TradeInfo {
                trade_id: "t-v2".to_string(),
                order_id: "oid-v2".to_string(),
                client_order_id: "cloid-v2".to_string(),
                account_id: "acc-v2".to_string(),
                exchange_id: "hyperliquid".to_string(),
                symbol: "BTC".to_string(),
                side: "buy".to_string(),
                price: 50_000.0,
                quantity: 0.2,
                fee: Some(5.0),
                fee_currency: Some("USDC".to_string()),
                timestamp: midnight_ms + 100,
            };
            conn.execute(
                "INSERT INTO trade_fills(trade_id, client_order_id, exchange_id, timestamp, payload_json) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    "hyperliquid:acc-v2:t-v2",
                    "cloid-v2",
                    "hyperliquid",
                    midnight_ms + 100,
                    serde_json::to_string(&fill).unwrap()
                ],
            )
            .expect("seed v2 fill");
        }

        let paths = PortablePaths {
            db_path,
            log_dir: dir.join("logs"),
            vault_key_path: dir.join("vault.key"),
            vault_enc_path: dir.join("vault.enc"),
            data_dir: dir.clone(),
            root: dir.clone(),
        };
        let db = DataEngine::open(paths).expect("open migrates to v3");
        let uv: i64 = db.read_lock().query_row("PRAGMA user_version;", [], |r| r.get(0)).unwrap();
        assert_eq!(uv, 3);

        // Cold hydrate picks up backfilled v2 row
        let s1 = db.get_today_trading_summary(midnight_ms).expect("hydrate");
        assert_eq!(s1.fill_count, 1);
        assert!((s1.volume_usd - 10_000.0).abs() < 1e-6);
        assert!((s1.total_fee_usd - 5.0).abs() < 1e-6);

        // Incremental local -> real replacement + strategy record via single writer
        let local_fill = crate::core::types::TradeInfo {
            trade_id: "local:cloid-inc".to_string(),
            order_id: "oid-inc".to_string(),
            client_order_id: "cloid-inc".to_string(),
            account_id: "acc-v2".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "ETH".to_string(),
            side: "buy".to_string(),
            price: 2_000.0,
            quantity: 1.0,
            fee: Some(1.0),
            fee_currency: Some("USDC".to_string()),
            timestamp: midnight_ms + 200,
        };
        db.save_trade_fills("cloid-inc", false, &[local_fill]);
        let s2 = db.get_today_trading_summary(midnight_ms).expect("after local");
        assert_eq!(s2.fill_count, 2);
        assert!((s2.volume_usd - 12_000.0).abs() < 1e-6);

        let real_fill = crate::core::types::TradeInfo {
            trade_id: "r-inc".to_string(),
            order_id: "oid-inc".to_string(),
            client_order_id: "cloid-inc".to_string(),
            account_id: "acc-v2".to_string(),
            exchange_id: "hyperliquid".to_string(),
            symbol: "ETH".to_string(),
            side: "buy".to_string(),
            price: 2_050.0,
            quantity: 1.0,
            fee: Some(1.25),
            fee_currency: Some("USDC".to_string()),
            timestamp: midnight_ms + 250,
        };
        db.save_trade_fills("cloid-inc", true, &[real_fill]);
        db.save_strategy_record(&StrategyRecord {
            id: "rec-inc".to_string(),
            strategy_id: "strat-1".to_string(),
            strategy_kind: "spread".to_string(),
            symbol: "ETH".to_string(),
            exchange_a: "hyperliquid".to_string(),
            exchange_b: "lighter".to_string(),
            opened_at: midnight_ms + 150,
            closed_at: midnight_ms + 300,
            notional_usd: 2_050.0,
            fee_usd: 1.25,
            net_pnl_usd: 7.5,
            return_pct: 0.36,
            close_reason: "take_profit".to_string(),
        })
        .expect("save strategy record");

        let s3 = db.get_today_trading_summary(midnight_ms).expect("after real + rec");
        assert_eq!(s3.fill_count, 2);
        assert!((s3.volume_usd - 12_050.0).abs() < 1e-6);
        assert!((s3.total_fee_usd - 6.25).abs() < 1e-6);
        assert!((s3.realized_pnl_usd - 7.5).abs() < 1e-6);
        assert_eq!(s3.round_count, 1);

        db.shutdown_bounded();
    }
}
