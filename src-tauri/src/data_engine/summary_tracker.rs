use rusqlite::{params, Connection};
use std::collections::{HashMap, HashSet};

use super::{StrategyRecord, TodayTradingSummary};

const FP_SCALE: f64 = 1e8;
const DAY_MS: i64 = 86_400_000;

#[inline]
pub(crate) fn to_fp(v: f64) -> i128 {
    if v.is_finite() {
        (v * FP_SCALE).round() as i128
    } else {
        0
    }
}

#[inline]
pub(crate) fn from_fp(v: i128) -> f64 {
    if v == 0 {
        0.0
    } else {
        (v as f64) / FP_SCALE
    }
}

#[inline]
pub(crate) fn is_usd_pegged_currency(cur: &str) -> bool {
    let trimmed = cur.trim();
    trimmed.is_empty()
        || trimmed.eq_ignore_ascii_case("USD")
        || trimmed.eq_ignore_ascii_case("USDC")
        || trimmed.eq_ignore_ascii_case("USDT")
        || trimmed.eq_ignore_ascii_case("USDG")
        || trimmed.eq_ignore_ascii_case("AUSD")
}

#[inline]
pub(crate) fn is_rescue_close_reason(reason: &str) -> bool {
    matches!(reason, "orphan_flatten" | "imbalance_reconcile")
}

#[derive(Debug, Clone)]
pub(crate) struct FillContrib {
    pub trade_id: String,
    pub account_id: String,
    pub client_order_id: String,
    pub order_id: String,
    pub is_local: bool,
    pub timestamp: i64,
    pub notional_fp: i128,
    pub fee_usd_fp: i128,
    pub fee_known: bool,
}

pub(crate) struct FillScalarRow<'a> {
    pub trade_id: String,
    pub account_id: String,
    pub client_order_id: String,
    pub order_id: String,
    pub is_local: bool,
    pub timestamp: i64,
    pub price: f64,
    pub quantity: f64,
    pub fee: Option<f64>,
    pub fee_currency: &'a str,
}

impl FillContrib {
    pub(crate) fn from_row(row: FillScalarRow<'_>) -> Self {
        let notional = if row.price.is_finite() && row.quantity.is_finite() {
            (row.price * row.quantity).abs()
        } else {
            0.0
        };
        let notional_fp = to_fp(notional);
        let (fee_usd_fp, fee_known) = match row.fee {
            Some(f) if f.is_finite() && is_usd_pegged_currency(row.fee_currency) => {
                (to_fp(f), true)
            }
            _ => (0, false),
        };
        Self {
            trade_id: row.trade_id,
            account_id: row.account_id,
            client_order_id: row.client_order_id,
            order_id: row.order_id,
            is_local: row.is_local,
            timestamp: row.timestamp,
            notional_fp,
            fee_usd_fp,
            fee_known,
        }
    }

    pub(crate) fn from_trade_info(
        canonical_trade_id: String,
        cloid: &str,
        f: &crate::core::types::TradeInfo,
    ) -> Self {
        let is_local = canonical_trade_id.starts_with("local:");
        let effective_cloid = if !cloid.is_empty() {
            cloid.to_string()
        } else {
            f.client_order_id.clone()
        };
        Self::from_row(FillScalarRow {
            trade_id: canonical_trade_id,
            account_id: f.account_id.clone(),
            client_order_id: effective_cloid,
            order_id: f.order_id.clone(),
            is_local,
            timestamp: f.timestamp,
            price: f.price,
            quantity: f.quantity,
            fee: f.fee,
            fee_currency: f.fee_currency.as_deref().unwrap_or(""),
        })
    }
}

#[derive(Debug, Clone, Default)]
struct CloidContrib {
    real_fills: HashMap<String, FillContrib>,
    local_fills: HashMap<String, FillContrib>,
}

#[derive(Debug, Clone)]
pub(crate) struct StrategyContrib {
    pub id: String,
    pub closed_at: i64,
    pub net_pnl_fp: i128,
    pub is_rescue: bool,
}

impl StrategyContrib {
    pub(crate) fn from_record(rec: &StrategyRecord) -> Self {
        Self {
            id: rec.id.clone(),
            closed_at: rec.closed_at,
            net_pnl_fp: to_fp(rec.net_pnl_usd),
            is_rescue: is_rescue_close_reason(&rec.close_reason),
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct SummaryDelta {
    /// Trade IDs deleted (from `del_local` / `del_local_id`), along with their old metadata.
    pub removed_fills: Vec<FillContrib>,
    /// Upserted fills: `(old_row_if_existed, new_row)`.
    pub upserted_fills: Vec<(Option<FillContrib>, FillContrib)>,
    /// Upserted strategy records.
    pub upserted_records: Vec<StrategyContrib>,
}

impl SummaryDelta {
    pub(crate) fn is_empty(&self) -> bool {
        self.removed_fills.is_empty()
            && self.upserted_fills.is_empty()
            && self.upserted_records.is_empty()
    }
}

/// Incremental `i128` fixed-point (`×1e8`) tracker for [`TodayTradingSummary`].
///
/// Guarantees:
/// - Zero floating-point drift (`from_fp(0) == 0.0`, no `$-0.00`).
/// - Exact deduplication of synthetic `local:*` fills vs real fills via `today_cloid_ledger`
///   and `real_oid_counts`, preventing double-deduction on `del_local`.
/// - Commit-then-push monotonic `(seq, TodayTradingSummary)` updates.
#[derive(Debug, Default)]
pub(crate) struct DailySummaryTracker {
    day_start_ms: Option<i64>,
    seq: u64,
    today_cloid_ledger: HashMap<(String, String), CloidContrib>,
    real_oid_counts: HashMap<(String, String), usize>,
    today_strategy_records: HashMap<String, StrategyContrib>,
    volume_fp: i128,
    fill_count: u64,
    total_fee_fp: i128,
    fee_known_count: u64,
    fee_missing_count: u64,
    fee_known_volume_fp: i128,
    realized_pnl_fp: i128,
    round_count: u64,
    rescue_count: u64,
}

impl DailySummaryTracker {
    pub(crate) fn invalidate(&mut self) {
        self.day_start_ms = None;
    }

    pub(crate) fn matches_day(&self, start_ms: i64) -> bool {
        self.day_start_ms == Some(start_ms)
    }

    #[allow(dead_code)]
    pub(crate) fn snapshot_with_seq(&self) -> (u64, TodayTradingSummary) {
        (self.seq, self.snapshot())
    }

    pub(crate) fn snapshot(&self) -> TodayTradingSummary {
        TodayTradingSummary {
            volume_usd: from_fp(self.volume_fp),
            fill_count: self.fill_count,
            total_fee_usd: from_fp(self.total_fee_fp),
            fee_known_count: self.fee_known_count,
            fee_missing_count: self.fee_missing_count,
            fee_known_volume_usd: from_fp(self.fee_known_volume_fp),
            realized_pnl_usd: from_fp(self.realized_pnl_fp),
            round_count: self.round_count,
            rescue_count: self.rescue_count,
        }
    }

    fn reset_for_day(&mut self, start_ms: i64) {
        self.day_start_ms = Some(start_ms);
        self.today_cloid_ledger.clear();
        self.real_oid_counts.clear();
        self.today_strategy_records.clear();
        self.volume_fp = 0;
        self.fill_count = 0;
        self.total_fee_fp = 0;
        self.fee_known_count = 0;
        self.fee_missing_count = 0;
        self.fee_known_volume_fp = 0;
        self.realized_pnl_fp = 0;
        self.round_count = 0;
        self.rescue_count = 0;
    }

    fn is_local_shadowed(&self, f: &FillContrib) -> bool {
        if !f.is_local {
            return false;
        }
        if !f.order_id.is_empty()
            && self
                .real_oid_counts
                .get(&(f.account_id.clone(), f.order_id.clone()))
                .copied()
                .unwrap_or(0)
                > 0
        {
            return true;
        }
        if !f.client_order_id.is_empty() {
            if let Some(c) = self
                .today_cloid_ledger
                .get(&(f.account_id.clone(), f.client_order_id.clone()))
            {
                if !c.real_fills.is_empty() {
                    return true;
                }
            }
        }
        false
    }

    fn recompute_fill_totals(&mut self) {
        let mut volume_fp = 0i128;
        let mut fill_count = 0u64;
        let mut total_fee_fp = 0i128;
        let mut fee_known_count = 0u64;
        let mut fee_missing_count = 0u64;
        let mut fee_known_volume_fp = 0i128;

        let mut add = |f: &FillContrib| {
            fill_count = fill_count.saturating_add(1);
            volume_fp = volume_fp.saturating_add(f.notional_fp);
            if f.fee_known {
                total_fee_fp = total_fee_fp.saturating_add(f.fee_usd_fp);
                fee_known_count = fee_known_count.saturating_add(1);
                fee_known_volume_fp = fee_known_volume_fp.saturating_add(f.notional_fp);
            } else {
                fee_missing_count = fee_missing_count.saturating_add(1);
            }
        };

        for contrib in self.today_cloid_ledger.values() {
            let has_real_for_cloid = !contrib.real_fills.is_empty();
            for f in contrib.real_fills.values() {
                add(f);
            }
            if !has_real_for_cloid {
                for f in contrib.local_fills.values() {
                    let shadowed_by_oid = !f.order_id.is_empty()
                        && self
                            .real_oid_counts
                            .get(&(f.account_id.clone(), f.order_id.clone()))
                            .copied()
                            .unwrap_or(0)
                            > 0;
                    if !shadowed_by_oid {
                        add(f);
                    }
                }
            }
        }

        self.volume_fp = volume_fp;
        self.fill_count = fill_count;
        self.total_fee_fp = total_fee_fp;
        self.fee_known_count = fee_known_count;
        self.fee_missing_count = fee_missing_count;
        self.fee_known_volume_fp = fee_known_volume_fp;
    }

    fn insert_fill_into_ledger(&mut self, f: FillContrib) {
        if !f.is_local && !f.order_id.is_empty() {
            *self
                .real_oid_counts
                .entry((f.account_id.clone(), f.order_id.clone()))
                .or_insert(0) += 1;
        }
        let key = (f.account_id.clone(), f.client_order_id.clone());
        let entry = self.today_cloid_ledger.entry(key).or_default();
        if f.is_local {
            entry.local_fills.insert(f.trade_id.clone(), f);
        } else {
            entry.real_fills.insert(f.trade_id.clone(), f);
        }
    }

    fn remove_fill_from_ledger(&mut self, f: &FillContrib) {
        let key = (f.account_id.clone(), f.client_order_id.clone());
        let mut removed = false;
        if let Some(entry) = self.today_cloid_ledger.get_mut(&key) {
            if f.is_local {
                removed = entry.local_fills.remove(&f.trade_id).is_some();
            } else {
                removed = entry.real_fills.remove(&f.trade_id).is_some();
            }
            if entry.real_fills.is_empty() && entry.local_fills.is_empty() {
                self.today_cloid_ledger.remove(&key);
            }
        }
        if removed && !f.is_local && !f.order_id.is_empty() {
            let oid_key = (f.account_id.clone(), f.order_id.clone());
            if let Some(cnt) = self.real_oid_counts.get_mut(&oid_key) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    self.real_oid_counts.remove(&oid_key);
                }
            }
        }
    }

    fn upsert_strategy_record(&mut self, rec: StrategyContrib) {
        if let Some(old) = self.today_strategy_records.insert(rec.id.clone(), rec.clone()) {
            self.realized_pnl_fp = self.realized_pnl_fp.saturating_sub(old.net_pnl_fp);
            if old.is_rescue {
                self.rescue_count = self.rescue_count.saturating_sub(1);
            } else {
                self.round_count = self.round_count.saturating_sub(1);
            }
        }
        self.realized_pnl_fp = self.realized_pnl_fp.saturating_add(rec.net_pnl_fp);
        if rec.is_rescue {
            self.rescue_count = self.rescue_count.saturating_add(1);
        } else {
            self.round_count = self.round_count.saturating_add(1);
        }
    }

    /// Cold-hydrate tracker from SQLite (`read_conn`) starting at `start_ms`.
    pub(crate) fn hydrate(
        &mut self,
        conn: &Connection,
        start_ms: i64,
    ) -> Result<TodayTradingSummary, String> {
        self.reset_for_day(start_ms);

        // 1) Strategy records since `start_ms`
        {
            let mut stmt = conn
                .prepare(
                    "SELECT id, closed_at, net_pnl_usd, close_reason
                     FROM strategy_records
                     WHERE closed_at >= ?1",
                )
                .map_err(|e| format!("查询今日策略盈亏汇总失败：{e}"))?;
            let rows = stmt
                .query_map(params![start_ms], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, f64>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                })
                .map_err(|e| format!("读取今日策略盈亏汇总失败：{e}"))?;
            for row in rows {
                let (id, closed_at, pnl, reason) =
                    row.map_err(|e| format!("解析策略盈亏行失败：{e}"))?;
                self.upsert_strategy_record(StrategyContrib {
                    id,
                    closed_at,
                    net_pnl_fp: to_fp(pnl),
                    is_rescue: is_rescue_close_reason(&reason),
                });
            }
        }

        // 2) Trade fills since `start_ms` using v3 scalar columns with safe fallback for legacy/corrupt rows.
        {
            let mut stmt = conn
                .prepare(
                    "SELECT trade_id, client_order_id, timestamp, account_id, order_id, is_local, price, quantity, fee, fee_currency, payload_json
                     FROM trade_fills
                     WHERE timestamp >= ?1",
                )
                .map_err(|e| format!("查询今日成交汇总失败：{e}"))?;
            let rows = stmt
                .query_map(params![start_ms], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, i64>(5)?,
                        r.get::<_, f64>(6)?,
                        r.get::<_, f64>(7)?,
                        r.get::<_, Option<f64>>(8)?,
                        r.get::<_, String>(9)?,
                        r.get::<_, String>(10)?,
                    ))
                })
                .map_err(|e| format!("读取今日成交汇总失败：{e}"))?;

            let mut seen_real_cloids: HashSet<(String, String)> = HashSet::new();
            for row in rows {
                let (
                    trade_id,
                    row_cloid,
                    ts,
                    account_id,
                    order_id,
                    is_local_i,
                    price,
                    quantity,
                    fee,
                    fee_currency,
                    payload_json,
                ) = row.map_err(|e| format!("解析成交行失败：{e}"))?;

                let contrib = if price == 0.0 && quantity == 0.0 && account_id.is_empty() && order_id.is_empty() {
                    // Row was inserted without v3 scalar columns (e.g., direct SQL insert or corrupt JSON).
                    match serde_json::from_str::<crate::core::types::TradeInfo>(&payload_json) {
                        Ok(fill) => {
                            let effective_cloid = if !fill.client_order_id.is_empty() {
                                fill.client_order_id.clone()
                            } else {
                                row_cloid
                            };
                            let is_local = trade_id.starts_with("local:") || fill.trade_id.starts_with("local:");
                            FillContrib::from_row(FillScalarRow {
                                trade_id,
                                account_id: fill.account_id,
                                client_order_id: effective_cloid,
                                order_id: fill.order_id,
                                is_local,
                                timestamp: fill.timestamp,
                                price: fill.price,
                                quantity: fill.quantity,
                                fee: fill.fee,
                                fee_currency: fill.fee_currency.as_deref().unwrap_or(""),
                            })
                        }
                        Err(e) => {
                            tracing::warn!("[today_summary] 跳过无法解析的成交记录 JSON：{e}");
                            continue;
                        }
                    }
                } else {
                    let is_local = is_local_i != 0 || trade_id.starts_with("local:");
                    FillContrib::from_row(FillScalarRow {
                        trade_id,
                        account_id,
                        client_order_id: row_cloid,
                        order_id,
                        is_local,
                        timestamp: ts,
                        price,
                        quantity,
                        fee,
                        fee_currency: &fee_currency,
                    })
                };

                if !contrib.is_local && !contrib.client_order_id.is_empty() {
                    seen_real_cloids.insert((contrib.account_id.clone(), contrib.client_order_id.clone()));
                }
                self.insert_fill_into_ledger(contrib);
            }
            let _ = seen_real_cloids;
        }

        self.recompute_fill_totals();
        self.seq = self.seq.saturating_add(1);
        Ok(self.snapshot())
    }

    /// Apply a committed [`SummaryDelta`] to the in-memory tracker.
    /// Returns `Some((seq, snapshot))` when the tracker was active and updated.
    pub(crate) fn apply_committed_delta(
        &mut self,
        delta: SummaryDelta,
    ) -> Option<(u64, TodayTradingSummary)> {
        let day_start = self.day_start_ms?;
        let next_day_start = day_start.saturating_add(DAY_MS);
        if delta.is_empty() {
            return None;
        }

        // Check for midnight rollover (`ts >= next_day_start_ms`): invalidate so next read cold-hydrates.
        let crossed_midnight = delta
            .upserted_fills
            .iter()
            .any(|(_, new_f)| new_f.timestamp >= next_day_start)
            || delta
                .upserted_records
                .iter()
                .any(|r| r.closed_at >= next_day_start);
        if crossed_midnight {
            self.invalidate();
            return None;
        }

        let mut fills_changed = false;
        let mut records_changed = false;

        for old_f in delta.removed_fills {
            if old_f.timestamp >= day_start {
                self.remove_fill_from_ledger(&old_f);
                fills_changed = true;
            }
        }

        for (old_opt, new_f) in delta.upserted_fills {
            if let Some(old_f) = old_opt {
                if old_f.timestamp >= day_start {
                    self.remove_fill_from_ledger(&old_f);
                    fills_changed = true;
                }
            }
            if new_f.timestamp >= day_start {
                // Keep ledger consistent; `is_local_shadowed` is evaluated cleanly in `recompute_fill_totals`.
                let _ = self.is_local_shadowed(&new_f);
                self.insert_fill_into_ledger(new_f);
                fills_changed = true;
            }
        }

        if fills_changed {
            self.recompute_fill_totals();
        }

        for rec in delta.upserted_records {
            if rec.closed_at >= day_start {
                self.upsert_strategy_record(rec);
                records_changed = true;
            }
        }

        if fills_changed || records_changed {
            self.seq = self.seq.saturating_add(1);
            Some((self.seq, self.snapshot()))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_fill(
        tid: &str,
        cloid: &str,
        oid: &str,
        ts: i64,
        price: f64,
        qty: f64,
        fee: Option<f64>,
    ) -> FillContrib {
        FillContrib::from_row(FillScalarRow {
            trade_id: tid.to_string(),
            account_id: "acc-1".to_string(),
            client_order_id: cloid.to_string(),
            order_id: oid.to_string(),
            is_local: tid.starts_with("local:"),
            timestamp: ts,
            price,
            quantity: qty,
            fee,
            fee_currency: "USDC",
        })
    }

    #[test]
    fn fixed_point_prevents_negative_zero_drift() {
        let mut t = DailySummaryTracker::default();
        let day = 1_700_000_000_000i64;
        t.reset_for_day(day);

        let f1 = mk_fill("hl:acc-1:1", "c1", "o1", day + 1, 1.0, 0.1, Some(0.1));
        let f2 = mk_fill("hl:acc-1:2", "c1", "o1", day + 2, 1.0, 0.2, Some(0.2));
        let f3 = mk_fill("hl:acc-1:3", "c1", "o1", day + 3, 1.0, 0.3, Some(-0.3));
        t.apply_committed_delta(SummaryDelta {
            upserted_fills: vec![(None, f1), (None, f2), (None, f3)],
            ..Default::default()
        });
        let snap = t.snapshot();
        assert_eq!(snap.total_fee_usd, 0.0);
        assert!(!snap.total_fee_usd.is_sign_negative());
    }

    #[test]
    fn del_local_after_real_fill_never_double_deducts() {
        let mut t = DailySummaryTracker::default();
        let day = 1_700_000_000_000i64;
        t.reset_for_day(day);

        let local = mk_fill("local:acc-1:c1", "c1", "o1", day + 10, 100.0, 2.0, Some(0.5));
        t.apply_committed_delta(SummaryDelta {
            upserted_fills: vec![(None, local.clone())],
            ..Default::default()
        });
        assert_eq!(t.snapshot().fill_count, 1);
        assert_eq!(t.snapshot().volume_usd, 200.0);

        // Real fill arrives for same cloid/oid -> local is shadowed (still 1 fill, volume = real 205.0)
        let real = mk_fill("hl:acc-1:r1", "c1", "o1", day + 20, 102.5, 2.0, Some(0.6));
        t.apply_committed_delta(SummaryDelta {
            upserted_fills: vec![(None, real)],
            ..Default::default()
        });
        assert_eq!(t.snapshot().fill_count, 1);
        assert_eq!(t.snapshot().volume_usd, 205.0);
        assert_eq!(t.snapshot().total_fee_usd, 0.6);

        // Now del_local removes the shadowed local fill -> totals MUST NOT drop!
        t.apply_committed_delta(SummaryDelta {
            removed_fills: vec![local],
            ..Default::default()
        });
        assert_eq!(t.snapshot().fill_count, 1);
        assert_eq!(t.snapshot().volume_usd, 205.0);
        assert_eq!(t.snapshot().total_fee_usd, 0.6);
    }

    #[test]
    fn yesterday_ignored_and_midnight_rollover_invalidates() {
        let mut t = DailySummaryTracker::default();
        let day = 1_700_000_000_000i64;
        t.reset_for_day(day);

        let yest = mk_fill("hl:acc-1:y", "cy", "oy", day - 1, 50.0, 1.0, Some(0.1));
        assert!(t
            .apply_committed_delta(SummaryDelta {
                upserted_fills: vec![(None, yest)],
                ..Default::default()
            })
            .is_none());
        assert_eq!(t.snapshot().fill_count, 0);

        let tomorrow = mk_fill("hl:acc-1:tm", "ct", "ot", day + DAY_MS, 50.0, 1.0, Some(0.1));
        assert!(t
            .apply_committed_delta(SummaryDelta {
                upserted_fills: vec![(None, tomorrow)],
                ..Default::default()
            })
            .is_none());
        assert!(!t.matches_day(day));
    }
}
