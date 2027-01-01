//! Active trade round tracking & `strategy_records` PnL accounting.

use std::collections::HashMap;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};

use crate::core::types::AccountLive;
use crate::data_engine::{DataEngine, StrategyRecord};

use super::guard::live_of;
use super::runtime::RunnerDeps;
use super::StrategyInstance;

const OPEN_ROUNDS_KEY: &str = "open_rounds";

/// Serializes in-memory `open_rounds` mutation with SQLite persistence so
/// concurrent round opens/closes can never persist stale snapshots out of order.
static OPEN_ROUNDS_PERSIST_LOCK: Mutex<()> = Mutex::new(());

/// Open trade round tracked per strategy instance for
/// `strategy_records` PnL accounting.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct OpenRound {
    pub opened_at: i64,
    pub symbol: String,
    pub exchange_a: String,
    pub exchange_b: String,
    pub entry_px_a: f64,
    pub entry_px_b: f64,
    pub qty: f64,
    pub side_a: String,
    pub notional_usd: f64,
    pub entry_fee_usd: f64,
    #[serde(default)]
    pub partial_closed: bool,
    #[serde(default)]
    pub qty_a: Option<f64>,
    #[serde(default)]
    pub qty_b: Option<f64>,
    #[serde(default)]
    pub closed_tranche_notional_usd: f64,
    #[serde(default)]
    pub closed_tranche_fee_usd: f64,
    #[serde(default)]
    pub closed_tranche_pnl_usd: f64,
}

/// Settled accounting totals for manually closing an active `OpenRound`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SettledManualClose {
    pub(crate) opened_at: i64,
    pub(crate) symbol: String,
    pub(crate) notional_usd: f64,
    pub(crate) total_fee_usd: f64,
    pub(crate) net_pnl_usd: f64,
}

impl OpenRound {
    pub(crate) fn rem_qty_a(&self) -> f64 {
        self.qty_a.unwrap_or(self.qty).max(0.0)
    }

    pub(crate) fn rem_qty_b(&self) -> f64 {
        self.qty_b.unwrap_or(self.qty).max(0.0)
    }

    /// True if either leg still tracks an unclosed quantity above dust epsilon.
    pub fn has_remaining_qty(&self) -> bool {
        self.rem_qty_a() > 1e-12 || self.rem_qty_b() > 1e-12
    }

    /// Settle remaining open leg(s) of this round on manual close, keeping all
    /// remaining-quantity, PnL, exit-fee, and notional invariants inside `OpenRound`.
    pub(crate) fn settle_manual_close(&self, input: ManualCloseInput) -> SettledManualClose {
        let ManualCloseInput {
            open_a,
            open_b,
            exit_px_a,
            exit_px_b,
            fee_rate_a,
            fee_rate_b,
            fallback_notional,
            now,
        } = input;
        let qty_a = if open_a { self.rem_qty_a() } else { 0.0 };
        let qty_b = if open_b { self.rem_qty_b() } else { 0.0 };
        let px_a = if exit_px_a.is_finite() && exit_px_a > 0.0 {
            exit_px_a
        } else {
            self.entry_px_a
        };
        let px_b = if exit_px_b.is_finite() && exit_px_b > 0.0 {
            exit_px_b
        } else {
            self.entry_px_b
        };
        let pnl_a = if qty_a > 0.0 {
            if self.side_a == "buy" {
                (px_a - self.entry_px_a) * qty_a
            } else {
                (self.entry_px_a - px_a) * qty_a
            }
        } else {
            0.0
        };
        let pnl_b = if qty_b > 0.0 {
            if self.side_a == "buy" {
                (self.entry_px_b - px_b) * qty_b
            } else {
                (px_b - self.entry_px_b) * qty_b
            }
        } else {
            0.0
        };
        let tranche_notional = if self.closed_tranche_notional_usd.is_finite()
            && self.closed_tranche_notional_usd > 0.0
        {
            self.closed_tranche_notional_usd
        } else {
            0.0
        };
        let tranche_fee = if self.closed_tranche_fee_usd.is_finite() {
            self.closed_tranche_fee_usd
        } else {
            0.0
        };
        let tranche_pnl = if self.closed_tranche_pnl_usd.is_finite() {
            self.closed_tranche_pnl_usd
        } else {
            0.0
        };
        let calc_exit_fee = qty_a * px_a * fee_rate_a + qty_b * px_b * fee_rate_b;
        let total_fee_usd = tranche_fee + self.entry_fee_usd + calc_exit_fee;
        let net_pnl_usd = tranche_pnl + pnl_a + pnl_b - total_fee_usd;
        let notional_usd = if tranche_notional > 0.0 {
            let rem_notional = if self.notional_usd > 0.0 {
                self.notional_usd
            } else if qty_a > 0.0 && qty_b > 0.0 {
                let n = 0.5 * (qty_a * self.entry_px_a + qty_b * self.entry_px_b);
                if n > 0.0 { n } else { fallback_notional }
            } else if qty_a > 0.0 || qty_b > 0.0 {
                let n = qty_a * self.entry_px_a + qty_b * self.entry_px_b;
                if n > 0.0 { n } else { fallback_notional }
            } else {
                0.0
            };
            tranche_notional + rem_notional
        } else if open_a && open_b && !self.partial_closed && self.notional_usd > 0.0 {
            self.notional_usd
        } else if qty_a > 0.0 && qty_b > 0.0 {
            let n = 0.5 * (qty_a * self.entry_px_a + qty_b * self.entry_px_b);
            if n > 0.0 { n } else { fallback_notional }
        } else if qty_a > 0.0 || qty_b > 0.0 {
            let n = qty_a * self.entry_px_a + qty_b * self.entry_px_b;
            if n > 0.0 { n } else { fallback_notional }
        } else if self.notional_usd > 0.0 {
            self.notional_usd
        } else {
            fallback_notional
        };
        SettledManualClose {
            opened_at: self.opened_at.min(now),
            symbol: self.symbol.clone(),
            notional_usd,
            total_fee_usd,
            net_pnl_usd,
        }
    }
}

pub(crate) use crate::core::util::fmt_num;

/// Load persisted open rounds from SQLite `settings(key="open_rounds")` on startup.
pub fn load_open_rounds(db: &DataEngine) -> HashMap<String, OpenRound> {
    let raw = match db.get_setting(OPEN_ROUNDS_KEY) {
        Ok(Some(v)) => v,
        Ok(None) => return HashMap::new(),
        Err(e) => {
            tracing::error!("[round_tracker] load_open_rounds db read failed: {e}");
            return HashMap::new();
        }
    };
    match serde_json::from_str(&raw) {
        Ok(map) => map,
        Err(e) => {
            tracing::error!("[round_tracker] load_open_rounds json parse failed: {e}");
            if let Err(be) = db.set_setting("open_rounds_corrupt_backup", &raw) {
                tracing::error!("[round_tracker] backup corrupt open_rounds failed: {be}");
            }
            HashMap::new()
        }
    }
}

/// Persist the current `open_rounds` map into SQLite `settings(key="open_rounds")`.
pub fn persist_open_rounds(db: &DataEngine, rounds: &HashMap<String, OpenRound>) {
    match serde_json::to_string(rounds) {
        Ok(raw) => {
            if let Err(e) = db.set_setting(OPEN_ROUNDS_KEY, &raw) {
                tracing::error!("[round_tracker] persist_open_rounds failed: {e}");
            }
        }
        Err(e) => {
            tracing::warn!("[round_tracker] persist_open_rounds serialize failed: {e}");
        }
    }
}

/// Atomically mutate `open_rounds` and persist the resulting snapshot to SQLite
/// under `OPEN_ROUNDS_PERSIST_LOCK`, releasing the in-memory `open_rounds` lock
/// before hitting SQLite so readers never block on disk I/O.
pub(crate) fn mutate_and_persist_open_rounds<T>(
    db: &crate::data_engine::DataEngine,
    open_rounds: &Mutex<HashMap<String, OpenRound>>,
    f: impl FnOnce(&mut HashMap<String, OpenRound>) -> T,
) -> T {
    let _persist_guard = OPEN_ROUNDS_PERSIST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let (out, snapshot) = {
        let mut rounds = open_rounds.lock().unwrap_or_else(|e| e.into_inner());
        let out = f(&mut rounds);
        let snapshot = rounds.clone();
        (out, snapshot)
    };
    persist_open_rounds(db, &snapshot);
    drop(_persist_guard);
    out
}

pub(crate) fn record_round_open(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    side_a: &str,
    qty: f64,
    px_a: f64,
    px_b: f64,
    now: i64,
) {
    if !qty.is_finite()
        || qty <= 0.0
        || !px_a.is_finite()
        || px_a <= 0.0
        || !px_b.is_finite()
        || px_b <= 0.0
    {
        return;
    }
    let fee_a = inst.params.effective_fee_a() / 10_000.0;
    let fee_b = inst.params.effective_fee_b() / 10_000.0;
    let notional_usd = qty * (px_a + px_b) * 0.5;
    let entry_fee_usd = qty * px_a * fee_a + qty * px_b * fee_b;
    let symbol = inst
        .active_symbol
        .clone()
        .unwrap_or_else(|| crate::core::symbol::normalize_base_symbol(&inst.leg_a.symbol));
    mutate_and_persist_open_rounds(&deps.db, &deps.open_rounds, |rounds| {
        if let Some(existing) = rounds.get_mut(&inst.id) {
            if existing.side_a == side_a && existing.symbol.eq_ignore_ascii_case(&symbol) && existing.qty > 0.0 {
                let qa = existing.rem_qty_a();
                let qb = existing.rem_qty_b();
                let new_qa = qa + qty;
                let new_qb = qb + qty;
                let new_qty = existing.qty + qty;
                if new_qa > 1e-12 {
                    existing.entry_px_a = (existing.entry_px_a * qa + px_a * qty) / new_qa;
                }
                if new_qb > 1e-12 {
                    existing.entry_px_b = (existing.entry_px_b * qb + px_b * qty) / new_qb;
                }
                existing.qty = new_qty;
                existing.qty_a = Some(new_qa);
                existing.qty_b = Some(new_qb);
                existing.notional_usd += notional_usd;
                existing.entry_fee_usd += entry_fee_usd;
                return;
            }
        }
        rounds.insert(
            inst.id.clone(),
            OpenRound {
                opened_at: now,
                symbol,
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: px_a,
                entry_px_b: px_b,
                qty,
                side_a: side_a.to_string(),
                notional_usd,
                entry_fee_usd,
                partial_closed: false,
                qty_a: Some(qty),
                qty_b: Some(qty),
                closed_tranche_notional_usd: 0.0,
                closed_tranche_fee_usd: 0.0,
                closed_tranche_pnl_usd: 0.0,
            },
        );
    });
}

/// Which leg(s) actually closed on a round-close event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClosedLeg {
    Both,
    LegA,
    LegB,
}

pub(crate) struct ManualCloseInput {
    pub(crate) open_a: bool,
    pub(crate) open_b: bool,
    pub(crate) exit_px_a: f64,
    pub(crate) exit_px_b: f64,
    pub(crate) fee_rate_a: f64,
    pub(crate) fee_rate_b: f64,
    pub(crate) fallback_notional: f64,
    pub(crate) now: i64,
}

pub(crate) struct RoundCloseInput<'a> {
    pub(crate) closed_qty: Option<f64>,
    pub(crate) exit_px_a: f64,
    pub(crate) exit_px_b: f64,
    pub(crate) close_reason: &'a str,
    pub(crate) now: i64,
    pub(crate) pre_live_a: Option<&'a AccountLive>,
    pub(crate) pre_live_b: Option<&'a AccountLive>,
}

pub(crate) fn record_round_close(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    input: &RoundCloseInput<'_>,
) {
    record_round_close_inner(deps, inst, input, false, ClosedLeg::Both);
}

/// Settle any remaining paired and/or single-leg open-round residual when both
/// exchange legs are confirmed flat externally, guaranteeing removal of
/// `open_rounds[&inst.id]` without dropping remaining PnL or fees.
pub(crate) fn record_round_external_flat(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    input: &RoundCloseInput<'_>,
) {
    let rem = deps
        .open_rounds
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&inst.id)
        .map(|r| (r.rem_qty_a(), r.rem_qty_b()));
    let Some((qa, qb)) = rem else {
        return;
    };
    let full = RoundCloseInput {
        closed_qty: None,
        ..*input
    };
    if qa > 1e-9 && qb > 1e-9 {
        record_round_close_inner(deps, inst, &full, false, ClosedLeg::Both);
    }
    let rem_after = deps
        .open_rounds
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&inst.id)
        .map(|r| (r.rem_qty_a(), r.rem_qty_b()));
    match rem_after {
        Some((ra, rb)) if ra > 1e-9 && rb <= 1e-9 => {
            record_round_close_inner(deps, inst, &full, false, ClosedLeg::LegA);
        }
        Some((ra, rb)) if rb > 1e-9 && ra <= 1e-9 => {
            record_round_close_inner(deps, inst, &full, false, ClosedLeg::LegB);
        }
        Some((ra, rb)) if ra <= 1e-9 && rb <= 1e-9 => {
            record_round_close_inner(deps, inst, &full, false, ClosedLeg::Both);
        }
        _ => {}
    }
}

pub(crate) fn record_round_close_leg(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    input: &RoundCloseInput<'_>,
    closed_leg: ClosedLeg,
) {
    record_round_close_inner(deps, inst, input, false, closed_leg);
}

pub(crate) fn record_round_close_same_direction(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    input: &RoundCloseInput<'_>,
) {
    record_round_close_inner(deps, inst, input, true, ClosedLeg::Both);
}

pub(crate) struct PartialManualCloseInput<'a> {
    pub(crate) db: &'a DataEngine,
    pub(crate) open_rounds: &'a Mutex<HashMap<String, OpenRound>>,
    pub(crate) strategy_id: &'a str,
    pub(crate) leg: ClosedLeg,
    pub(crate) exit_px: f64,
    pub(crate) closed_qty: f64,
    pub(crate) fee_rate_a: f64,
    pub(crate) fee_rate_b: f64,
}

fn compute_slice_ratios(
    open: &OpenRound,
    close_q: f64,
    fee_a: f64,
    fee_b: f64,
    closed_leg: ClosedLeg,
) -> (f64, f64) {
    let qa = open.rem_qty_a();
    let qb = open.rem_qty_b();
    let fa = (open.entry_px_a * fee_a).max(0.0);
    let fb = (open.entry_px_b * fee_b).max(0.0);
    let rem_fee_units = qa * fa + qb * fb;
    let close_fee_units = match closed_leg {
        ClosedLeg::Both => close_q * (fa + fb),
        ClosedLeg::LegA => close_q * fa,
        ClosedLeg::LegB => close_q * fb,
    };
    let fee_ratio = if rem_fee_units.is_finite() && rem_fee_units > 1e-18 {
        (close_fee_units / rem_fee_units).clamp(0.0, 1.0)
    } else {
        let denom = (qa + qb).max(1e-12);
        let num = match closed_leg {
            ClosedLeg::Both => 2.0 * close_q,
            ClosedLeg::LegA | ClosedLeg::LegB => close_q,
        };
        (num / denom).clamp(0.0, 1.0)
    };
    let rem_notional_units = qa * open.entry_px_a + qb * open.entry_px_b;
    let close_notional_units = match closed_leg {
        ClosedLeg::Both => close_q * (open.entry_px_a + open.entry_px_b),
        ClosedLeg::LegA => close_q * open.entry_px_a,
        ClosedLeg::LegB => close_q * open.entry_px_b,
    };
    let notional_ratio = if rem_notional_units.is_finite() && rem_notional_units > 1e-18 {
        (close_notional_units / rem_notional_units).clamp(0.0, 1.0)
    } else {
        fee_ratio
    };
    (notional_ratio, fee_ratio)
}

/// Atomically deduct a single succeeded leg from `open_rounds` into its
/// `closed_tranche_*` accumulators during a partial-failure manual close
/// WITHOUT writing a `StrategyRecord`, so retry emits exactly 1 record with
/// zero PnL/fee loss or double-counting.
pub(crate) fn record_partial_manual_close_leg(input: PartialManualCloseInput<'_>) {
    let PartialManualCloseInput {
        db,
        open_rounds,
        strategy_id,
        leg,
        exit_px,
        closed_qty,
        fee_rate_a,
        fee_rate_b,
    } = input;
    if !closed_qty.is_finite() || closed_qty <= 1e-12 || matches!(leg, ClosedLeg::Both) {
        return;
    }
    let fee_a = fee_rate_a.max(0.0);
    let fee_b = fee_rate_b.max(0.0);
    mutate_and_persist_open_rounds(db, open_rounds, |rounds| {
        let Some(open) = rounds.get_mut(strategy_id) else {
            return;
        };
        let qa = open.rem_qty_a();
        let qb = open.rem_qty_b();
        let avail_q = match leg {
            ClosedLeg::LegA => qa,
            ClosedLeg::LegB => qb,
            ClosedLeg::Both => return,
        };
        let close_q = closed_qty.min(avail_q);
        if close_q <= 1e-12 {
            return;
        }
        let px = if exit_px.is_finite() && exit_px > 0.0 {
            exit_px
        } else if matches!(leg, ClosedLeg::LegA) {
            open.entry_px_a
        } else {
            open.entry_px_b
        };
        let (notional_ratio, fee_ratio) = compute_slice_ratios(open, close_q, fee_a, fee_b, leg);
        let slice_notional = open.notional_usd * notional_ratio;
        let slice_fee = open.entry_fee_usd * fee_ratio;
        let (next_qa, next_qb, leg_pnl, exit_fee) = match leg {
            ClosedLeg::LegA => {
                let pnl = if open.side_a == "buy" {
                    (px - open.entry_px_a) * close_q
                } else {
                    (open.entry_px_a - px) * close_q
                };
                ((qa - close_q).max(0.0), qb, pnl, close_q * px * fee_a)
            }
            ClosedLeg::LegB => {
                let pnl = if open.side_a == "buy" {
                    (open.entry_px_b - px) * close_q
                } else {
                    (px - open.entry_px_b) * close_q
                };
                (qa, (qb - close_q).max(0.0), pnl, close_q * px * fee_b)
            }
            ClosedLeg::Both => return,
        };
        open.qty_a = Some(next_qa);
        open.qty_b = Some(next_qb);
        open.qty = next_qa.max(next_qb);
        open.notional_usd = (open.notional_usd - slice_notional).max(0.0);
        open.entry_fee_usd = (open.entry_fee_usd - slice_fee).max(0.0);
        open.closed_tranche_notional_usd += slice_notional;
        open.closed_tranche_fee_usd += slice_fee + exit_fee;
        open.closed_tranche_pnl_usd += leg_pnl;
        open.partial_closed = true;
    });
}

enum CloseSliceOutcome {
    Closed(Box<OpenRound>, f64),
    NoOp,
    MissingOpenRound,
}

fn single_leg_fee_weight(entry_px_a: f64, entry_px_b: f64, fee_a: f64, fee_b: f64, closed_leg: ClosedLeg) -> f64 {
    match closed_leg {
        ClosedLeg::Both => 1.0,
        ClosedLeg::LegA | ClosedLeg::LegB => {
            let fa = (entry_px_a * fee_a).max(0.0);
            let fb = (entry_px_b * fee_b).max(0.0);
            let total = fa + fb;
            let w_a = if total.is_finite() && total > 1e-18 {
                (fa / total).clamp(0.0, 1.0)
            } else {
                0.5
            };
            if matches!(closed_leg, ClosedLeg::LegA) {
                w_a
            } else {
                1.0 - w_a
            }
        }
    }
}

fn record_close_slice_in_open_rounds(
    db: &DataEngine,
    open_rounds: &Mutex<HashMap<String, OpenRound>>,
    strategy_id: &str,
    closed_qty: Option<f64>,
    fee_a: f64,
    fee_b: f64,
    closed_leg: ClosedLeg,
) -> CloseSliceOutcome {
    mutate_and_persist_open_rounds(db, open_rounds, |rounds| {
        if let Some(open) = rounds.get_mut(strategy_id) {
            let qa = open.rem_qty_a();
            let qb = open.rem_qty_b();
            let avail_q = match closed_leg {
                ClosedLeg::Both => qa.min(qb),
                ClosedLeg::LegA => qa,
                ClosedLeg::LegB => qb,
            };
            let close_q = match closed_qty {
                Some(q) if q > 0.0 => q.min(avail_q),
                _ => avail_q,
            };
            if close_q <= 1e-12 {
                if qa <= 1e-9 && qb <= 1e-9 {
                    rounds.remove(strategy_id);
                }
                return CloseSliceOutcome::NoOp;
            }
            let (next_qa, next_qb) = match closed_leg {
                ClosedLeg::Both => ((qa - close_q).max(0.0), (qb - close_q).max(0.0)),
                ClosedLeg::LegA => ((qa - close_q).max(0.0), qb),
                ClosedLeg::LegB => (qa, (qb - close_q).max(0.0)),
            };
            let (notional_ratio, fee_ratio) =
                compute_slice_ratios(open, close_q, fee_a, fee_b, closed_leg);
            let slice_notional = open.notional_usd * notional_ratio;
            let slice_fee = open.entry_fee_usd * fee_ratio;
            let both_exhausted = next_qa <= 1e-9 && next_qb <= 1e-9;
            let slice = OpenRound {
                opened_at: open.opened_at,
                symbol: open.symbol.clone(),
                exchange_a: open.exchange_a.clone(),
                exchange_b: open.exchange_b.clone(),
                entry_px_a: open.entry_px_a,
                entry_px_b: open.entry_px_b,
                qty: close_q,
                side_a: open.side_a.clone(),
                notional_usd: slice_notional,
                entry_fee_usd: slice_fee,
                partial_closed: open.partial_closed || !both_exhausted,
                qty_a: Some(if matches!(closed_leg, ClosedLeg::LegB) { 0.0 } else { close_q }),
                qty_b: Some(if matches!(closed_leg, ClosedLeg::LegA) { 0.0 } else { close_q }),
                closed_tranche_notional_usd: if both_exhausted {
                    open.closed_tranche_notional_usd
                } else {
                    0.0
                },
                closed_tranche_fee_usd: if both_exhausted {
                    open.closed_tranche_fee_usd
                } else {
                    0.0
                },
                closed_tranche_pnl_usd: if both_exhausted {
                    open.closed_tranche_pnl_usd
                } else {
                    0.0
                },
            };
            let entry_fee_booked = if !both_exhausted {
                open.qty_a = Some(next_qa);
                open.qty_b = Some(next_qb);
                open.qty = next_qa.max(next_qb);
                open.notional_usd = (open.notional_usd - slice_notional).max(0.0);
                open.entry_fee_usd = (open.entry_fee_usd - slice_fee).max(0.0);
                open.partial_closed = true;
                slice_fee
            } else {
                let booked = if open.partial_closed || matches!(closed_leg, ClosedLeg::Both) {
                    open.entry_fee_usd
                } else {
                    let leg_w = single_leg_fee_weight(open.entry_px_a, open.entry_px_b, fee_a, fee_b, closed_leg);
                    open.entry_fee_usd * leg_w
                };
                rounds.remove(strategy_id);
                booked
            };
            CloseSliceOutcome::Closed(Box::new(slice), entry_fee_booked)
        } else {
            CloseSliceOutcome::MissingOpenRound
        }
    })
}

struct ClosedRoundRecordInput<'a> {
    db: &'a DataEngine,
    exec: &'a crate::execution::ExecDeps,
    inst: &'a StrategyInstance,
    open: &'a OpenRound,
    explicit_entry_fee_share: Option<f64>,
    exit_px_a: f64,
    exit_px_b: f64,
    fee_a: f64,
    fee_b: f64,
    same_direction: bool,
    closed_leg: ClosedLeg,
    close_reason: &'a str,
    now: i64,
}

fn save_closed_round_record(input: ClosedRoundRecordInput<'_>) {
    let ClosedRoundRecordInput {
        db,
        exec,
        inst,
        open,
        explicit_entry_fee_share,
        exit_px_a,
        exit_px_b,
        fee_a,
        fee_b,
        same_direction,
        closed_leg,
        close_reason,
        now,
    } = input;
    let px_a = if exit_px_a.is_finite() && exit_px_a > 0.0 {
        exit_px_a
    } else {
        open.entry_px_a
    };
    let px_b = if exit_px_b.is_finite() && exit_px_b > 0.0 {
        exit_px_b
    } else {
        open.entry_px_b
    };
    let close_a = matches!(closed_leg, ClosedLeg::Both | ClosedLeg::LegA);
    let close_b = matches!(closed_leg, ClosedLeg::Both | ClosedLeg::LegB);
    let pnl_a = if close_a {
        if open.side_a == "buy" {
            (px_a - open.entry_px_a) * open.qty
        } else {
            (open.entry_px_a - px_a) * open.qty
        }
    } else {
        0.0
    };
    let leg_b_long = if same_direction {
        open.side_a == "buy"
    } else {
        open.side_a != "buy"
    };
    let pnl_b = if close_b {
        if leg_b_long {
            (px_b - open.entry_px_b) * open.qty
        } else {
            (open.entry_px_b - px_b) * open.qty
        }
    } else {
        0.0
    };
    let exit_fee_usd = (if close_a { open.qty * px_a * fee_a } else { 0.0 })
        + (if close_b { open.qty * px_b * fee_b } else { 0.0 });
    let entry_fee_share = explicit_entry_fee_share.unwrap_or_else(|| {
        if close_a && close_b {
            open.entry_fee_usd
        } else if close_a || close_b {
            open.entry_fee_usd * single_leg_fee_weight(open.entry_px_a, open.entry_px_b, fee_a, fee_b, closed_leg)
        } else {
            0.0
        }
    });
    let tranche_notional = if open.closed_tranche_notional_usd.is_finite()
        && open.closed_tranche_notional_usd > 0.0
    {
        open.closed_tranche_notional_usd
    } else {
        0.0
    };
    let tranche_fee = if open.closed_tranche_fee_usd.is_finite() {
        open.closed_tranche_fee_usd
    } else {
        0.0
    };
    let tranche_pnl = if open.closed_tranche_pnl_usd.is_finite() {
        open.closed_tranche_pnl_usd
    } else {
        0.0
    };
    let total_notional = tranche_notional + open.notional_usd;
    let est_fee_usd = tranche_fee + entry_fee_share + exit_fee_usd;
    let fee_usd = if close_a
        && close_b
        && !open.partial_closed
        && tranche_notional == 0.0
        && open.opened_at > 0
        && open.opened_at < now
    {
        exec.orders
            .sum_real_fill_fees_usd_for_orders(
                &format!("strategy:{}", inst.id),
                &[],
                &[":orphan", ":reconcile"],
                open.opened_at,
                now,
                2,
            )
            .unwrap_or(est_fee_usd)
    } else {
        est_fee_usd
    };
    let net_pnl_usd = tranche_pnl + pnl_a + pnl_b - fee_usd;
    let return_pct = if total_notional > 0.0 {
        net_pnl_usd / total_notional * 100.0
    } else {
        0.0
    };
    let rec = StrategyRecord {
        id: uuid::Uuid::new_v4().to_string(),
        strategy_id: inst.id.clone(),
        strategy_kind: inst.kind.clone(),
        symbol: open.symbol.clone(),
        exchange_a: open.exchange_a.clone(),
        exchange_b: open.exchange_b.clone(),
        opened_at: open.opened_at,
        closed_at: now,
        notional_usd: total_notional,
        fee_usd,
        net_pnl_usd,
        return_pct,
        close_reason: close_reason.to_string(),
    };
    if let Err(e) = db.save_strategy_record(&rec) {
        tracing::error!("[round_tracker] save_strategy_record failed for {}: {e}", inst.id);
        exec.bus.log("error", "策略", format!("[记录落库失败] 策略 {}：{e}", inst.display_tag()));
    }
}

fn record_round_close_inner(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    input: &RoundCloseInput<'_>,
    same_direction: bool,
    closed_leg: ClosedLeg,
) {
    let RoundCloseInput {
        closed_qty,
        exit_px_a,
        exit_px_b,
        close_reason,
        now,
        pre_live_a,
        pre_live_b,
    } = *input;
    let fee_a = inst.params.effective_fee_a() / 10_000.0;
    let fee_b = inst.params.effective_fee_b() / 10_000.0;
    let closed_slice = record_close_slice_in_open_rounds(
        &deps.db,
        &deps.open_rounds,
        &inst.id,
        closed_qty,
        fee_a,
        fee_b,
        closed_leg,
    );
    let (open, explicit_entry_fee_share) = match closed_slice {
        CloseSliceOutcome::Closed(s, fee_share) => (*s, Some(fee_share)),
        CloseSliceOutcome::NoOp => return,
        CloseSliceOutcome::MissingOpenRound => {
            let live_a_owned;
            let live_b_owned;
            let live_a_ref = match pre_live_a {
                Some(l) => Some(l),
                None => {
                    live_a_owned = live_of(&deps.exec, &inst.leg_a.account_id);
                    live_a_owned.as_ref()
                }
            };
            let live_b_ref = match pre_live_b {
                Some(l) => Some(l),
                None => {
                    live_b_owned = live_of(&deps.exec, &inst.leg_b.account_id);
                    live_b_owned.as_ref()
                }
            };
            let pos_a = live_a_ref
                .and_then(|l| l.positions.iter().find(|p| p.symbol.eq_ignore_ascii_case(&inst.leg_a.symbol)));
            let pos_b = live_b_ref
                .and_then(|l| l.positions.iter().find(|p| p.symbol.eq_ignore_ascii_case(&inst.leg_b.symbol)));
            let qty = closed_qty.filter(|&q| q > 0.0).unwrap_or_else(|| {
                match (pos_a, pos_b) {
                    (Some(a), Some(b)) => a.qty.min(b.qty),
                    (Some(a), None) => a.qty,
                    (None, Some(b)) => b.qty,
                    (None, None) => 0.0,
                }
            });
            if qty <= 0.0 {
                return;
            }
            let entry_px_a = pos_a
                .map(|p| p.entry_price)
                .filter(|&p| p > 0.0)
                .unwrap_or(exit_px_a);
            let entry_px_b = pos_b
                .map(|p| p.entry_price)
                .filter(|&p| p > 0.0)
                .unwrap_or(exit_px_b);
            let need_a = matches!(closed_leg, ClosedLeg::Both | ClosedLeg::LegA);
            let need_b = matches!(closed_leg, ClosedLeg::Both | ClosedLeg::LegB);
            if (need_a && entry_px_a <= 0.0) || (need_b && entry_px_b <= 0.0) {
                return;
            }
            let side_a = pos_a
                .map(|p| if p.side == "long" { "buy" } else { "sell" })
                .or_else(|| pos_b.map(|p| if p.side == "long" { "sell" } else { "buy" }))
                .unwrap_or("buy");
            let symbol = inst
                .active_symbol
                .clone()
                .unwrap_or_else(|| crate::core::symbol::normalize_base_symbol(&inst.leg_a.symbol));
            (
                OpenRound {
                    opened_at: 0,
                    symbol,
                    exchange_a: inst.leg_a.exchange_id.clone(),
                    exchange_b: inst.leg_b.exchange_id.clone(),
                    entry_px_a,
                    entry_px_b,
                    qty,
                    side_a: side_a.to_string(),
                    notional_usd: if entry_px_a > 0.0 && entry_px_b > 0.0 {
                        qty * (entry_px_a + entry_px_b) * 0.5
                    } else {
                        qty * entry_px_a.max(entry_px_b)
                    },
                    entry_fee_usd: qty * entry_px_a.max(0.0) * fee_a + qty * entry_px_b.max(0.0) * fee_b,
                    partial_closed: false,
                    qty_a: None,
                    qty_b: None,
                    closed_tranche_notional_usd: 0.0,
                    closed_tranche_fee_usd: 0.0,
                    closed_tranche_pnl_usd: 0.0,
                },
                None,
            )
        }
    };
    save_closed_round_record(ClosedRoundRecordInput {
        db: &deps.db,
        exec: &deps.exec,
        inst,
        open: &open,
        explicit_entry_fee_share,
        exit_px_a,
        exit_px_b,
        fee_a,
        fee_b,
        same_direction,
        closed_leg,
        close_reason,
        now,
    });
}

/// Shared helper for closing a lingering `open_rounds` entry once both legs are
/// confirmed flat externally (with zero inflight/unresolved orders), falling back
/// to entry prices only when live mark/catalog quotes are absent.
pub(crate) fn close_open_round_if_external_flat(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    live_a: &crate::core::types::AccountLive,
    live_b: &crate::core::types::AccountLive,
    close_reason: &str,
    now: i64,
    context: &str,
) {
    let open_entry_px = deps
        .open_rounds
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&inst.id)
        .map(|r| (r.entry_px_a, r.entry_px_b));
    let Some((entry_a, entry_b)) = open_entry_px else {
        return;
    };
    let mut px_a = crate::strategy::rescue::fallback_px_for(
        &deps.exec,
        Some(live_a),
        &inst.leg_a.exchange_id,
        &inst.leg_a.symbol,
    );
    let mut px_b = crate::strategy::rescue::fallback_px_for(
        &deps.exec,
        Some(live_b),
        &inst.leg_b.exchange_id,
        &inst.leg_b.symbol,
    );
    if px_a <= 0.0 || px_b <= 0.0 {
        tracing::warn!(
            strategy_id = %inst.id,
            "[{context}] flat with open_rounds entry but missing live exit prices (px_a={px_a}, px_b={px_b}); falling back to entry prices to close round cleanly"
        );
        if px_a <= 0.0 {
            px_a = entry_a;
        }
        if px_b <= 0.0 {
            px_b = entry_b;
        }
    }
    record_round_external_flat(
        deps,
        inst,
        &RoundCloseInput {
            closed_qty: None,
            exit_px_a: px_a,
            exit_px_b: px_b,
            close_reason,
            now,
            pre_live_a: Some(live_a),
            pre_live_b: Some(live_b),
        },
    );
}

pub(crate) struct OrphanRoundtripInput<'a> {
    pub(crate) symbol: &'a str,
    pub(crate) exchange_a: &'a str,
    pub(crate) exchange_b: &'a str,
    /// Exchange where the orphan leg was opened and flattened.
    pub(crate) leg_exchange: &'a str,
    /// Optional account ID of the orphan leg (disambiguates same-exchange sub-accounts).
    pub(crate) leg_account_id: Option<&'a str>,
    /// True if the orphan leg was opened as a BUY (long) and flattened by SELL.
    pub(crate) opened_long: bool,
    pub(crate) qty: f64,
    pub(crate) entry_px: f64,
    pub(crate) exit_px: f64,
    pub(crate) opened_at: i64,
    pub(crate) closed_at: i64,
    /// True when safe to look up real fill fees in OrderStore over `[opened_at, closed_at]`
    /// without double-counting concurrent matched-leg fills.
    pub(crate) allow_real_fee_lookup: bool,
    pub(crate) entry_fee_rate_override: Option<f64>,
    pub(crate) exit_fee_rate_override: Option<f64>,
    /// `"orphan_flatten"` or `"imbalance_reconcile"`.
    pub(crate) close_reason: &'a str,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct OrphanRoundtripMetrics {
    pub(crate) notional_usd: f64,
    pub(crate) gross_pnl_usd: f64,
    pub(crate) est_fee_usd: f64,
    pub(crate) fee_usd: f64,
    pub(crate) net_pnl_usd: f64,
    pub(crate) return_pct: f64,
}

pub(crate) fn compute_orphan_roundtrip_metrics(
    opened_long: bool,
    qty: f64,
    entry_px: f64,
    exit_px: f64,
    entry_fee_rate: f64,
    exit_fee_rate: f64,
    real_fee_usd: Option<f64>,
) -> Option<OrphanRoundtripMetrics> {
    if !qty.is_finite()
        || qty <= 1e-12
        || !entry_px.is_finite()
        || entry_px <= 0.0
        || !exit_px.is_finite()
        || exit_px <= 0.0
    {
        return None;
    }
    let notional_usd = qty * entry_px;
    let gross_pnl_usd = if opened_long {
        (exit_px - entry_px) * qty
    } else {
        (entry_px - exit_px) * qty
    };
    let e_rate = if entry_fee_rate.is_finite() && entry_fee_rate > 0.0 {
        entry_fee_rate
    } else {
        0.0
    };
    let x_rate = if exit_fee_rate.is_finite() && exit_fee_rate > 0.0 {
        exit_fee_rate
    } else {
        0.0
    };
    let est_fee_usd = qty * entry_px * e_rate + qty * exit_px * x_rate;
    let fee_usd = real_fee_usd
        .filter(|f| f.is_finite() && *f >= 0.0)
        .unwrap_or(est_fee_usd);
    let net_pnl_usd = gross_pnl_usd - fee_usd;
    let return_pct = if notional_usd > 0.0 {
        net_pnl_usd / notional_usd * 100.0
    } else {
        0.0
    };
    Some(OrphanRoundtripMetrics {
        notional_usd,
        gross_pnl_usd,
        est_fee_usd,
        fee_usd,
        net_pnl_usd,
        return_pct,
    })
}

fn lookup_leg_taker_fee_rate(
    db: &DataEngine,
    inst: &StrategyInstance,
    leg_exchange: &str,
    leg_account_id: Option<&str>,
) -> f64 {
    let fee_for_a = || {
        db.cached_account_fees(&inst.leg_a.account_id)
            .map(|(_, t)| t)
            .filter(|t| t.is_finite() && *t > 0.0)
            .map(|t| t / 100.0)
            .unwrap_or_else(|| inst.params.effective_fee_a() / 10_000.0)
    };
    let fee_for_b = || {
        db.cached_account_fees(&inst.leg_b.account_id)
            .map(|(_, t)| t)
            .filter(|t| t.is_finite() && *t > 0.0)
            .map(|t| t / 100.0)
            .unwrap_or_else(|| inst.params.effective_fee_b() / 10_000.0)
    };
    if let Some(acc) = leg_account_id.filter(|s| !s.is_empty()) {
        if acc == inst.leg_a.account_id {
            return fee_for_a();
        }
        if acc == inst.leg_b.account_id {
            return fee_for_b();
        }
    }
    if leg_exchange.eq_ignore_ascii_case(&inst.leg_a.exchange_id) {
        fee_for_a()
    } else if leg_exchange.eq_ignore_ascii_case(&inst.leg_b.exchange_id) {
        fee_for_b()
    } else {
        0.0
    }
}

pub(crate) fn record_orphan_roundtrip(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    input: &OrphanRoundtripInput<'_>,
) {
    let entry_fee_rate = input
        .entry_fee_rate_override
        .unwrap_or_else(|| {
            lookup_leg_taker_fee_rate(&deps.db, inst, input.leg_exchange, input.leg_account_id)
        });
    let exit_fee_rate = input
        .exit_fee_rate_override
        .unwrap_or_else(|| {
            lookup_leg_taker_fee_rate(&deps.db, inst, input.leg_exchange, input.leg_account_id)
        });
    let real_fee_usd = if input.allow_real_fee_lookup {
        deps.exec.orders.sum_real_fill_fees_usd_for_account_orders(
            &format!("strategy:{}", inst.id),
            input.leg_account_id,
            &[],
            &[":orphan", ":reconcile"],
            (input.opened_at, input.closed_at),
            2,
        )
    } else {
        None
    };
    let Some(metrics) = compute_orphan_roundtrip_metrics(
        input.opened_long,
        input.qty,
        input.entry_px,
        input.exit_px,
        entry_fee_rate,
        exit_fee_rate,
        real_fee_usd,
    ) else {
        return;
    };
    let rec = StrategyRecord {
        id: uuid::Uuid::new_v4().to_string(),
        strategy_id: inst.id.clone(),
        strategy_kind: inst.kind.clone(),
        symbol: input.symbol.to_string(),
        exchange_a: input.exchange_a.to_string(),
        exchange_b: input.exchange_b.to_string(),
        opened_at: input.opened_at,
        closed_at: input.closed_at,
        notional_usd: metrics.notional_usd,
        fee_usd: metrics.fee_usd,
        net_pnl_usd: metrics.net_pnl_usd,
        return_pct: metrics.return_pct,
        close_reason: input.close_reason.to_string(),
    };
    if let Err(e) = deps.db.save_strategy_record(&rec) {
        tracing::error!(
            "[round_tracker] record_orphan_roundtrip save failed for {}: {e}",
            inst.id
        );
        deps.exec.bus.log(
            "error",
            "策略",
            format!("[记录落库失败] 策略 {}：{e}", inst.display_tag()),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fmt_num_trims_ieee_noise() {
        assert_eq!(fmt_num(91.36089999999999), "91.3609");
        assert_eq!(fmt_num(0.7259), "0.7259");
        assert_eq!(fmt_num(91.0), "91");
    }

    #[test]
    fn mutate_and_persist_open_rounds_serializes_concurrent_writes() {
        let (db, _dir) = crate::strategy::testkit::temp_db();
        let rounds = std::sync::Arc::new(Mutex::new(HashMap::new()));
        let mut handles = Vec::new();
        for i in 0..6 {
            let db_c = std::sync::Arc::clone(&db);
            let r_c = std::sync::Arc::clone(&rounds);
            handles.push(std::thread::spawn(move || {
                mutate_and_persist_open_rounds(&db_c, &r_c, |m| {
                    m.insert(
                        format!("s-{i}"),
                        OpenRound {
                            opened_at: 1000 + i as i64,
                            symbol: format!("SYM{i}"),
                            exchange_a: "hyperliquid".into(),
                            exchange_b: "entropy".into(),
                            entry_px_a: 100.0,
                            entry_px_b: 100.0,
                            qty: 1.0,
                            side_a: "buy".into(),
                            notional_usd: 100.0,
                            entry_fee_usd: 0.1,
                            partial_closed: false,
                            qty_a: None,
                            qty_b: None,
                            closed_tranche_notional_usd: 0.0,
                            closed_tranche_fee_usd: 0.0,
                            closed_tranche_pnl_usd: 0.0,
                        },
                    );
                });
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let reloaded = load_open_rounds(&db);
        assert_eq!(reloaded.len(), 6);
        for i in 0..6 {
            assert!(reloaded.contains_key(&format!("s-{i}")));
        }
    }

    #[test]
    fn compute_orphan_roundtrip_metrics_handles_long_short_fees_and_guards() {
        // Long orphan: qty 2.0, entry 100.0, exit 105.0, fee 0.1% each side.
        // notional = 200.0, gross = +10.0, est_fee = 2*100*0.001 + 2*105*0.001 = 0.2 + 0.21 = 0.41
        // net = 9.59, return_pct = 9.59 / 200 * 100 = 4.795
        let long_m = compute_orphan_roundtrip_metrics(true, 2.0, 100.0, 105.0, 0.001, 0.001, None)
            .expect("valid long metrics");
        assert!((long_m.notional_usd - 200.0).abs() < 1e-9);
        assert!((long_m.gross_pnl_usd - 10.0).abs() < 1e-9);
        assert!((long_m.est_fee_usd - 0.41).abs() < 1e-9);
        assert!((long_m.fee_usd - 0.41).abs() < 1e-9);
        assert!((long_m.net_pnl_usd - 9.59).abs() < 1e-9);
        assert!((long_m.return_pct - 4.795).abs() < 1e-9);

        // Short orphan with real fee override: qty 1.0, entry 200.0, exit 210.0 -> gross = -10.0.
        let short_m =
            compute_orphan_roundtrip_metrics(false, 1.0, 200.0, 210.0, 0.001, 0.001, Some(0.5))
                .expect("valid short metrics");
        assert!((short_m.notional_usd - 200.0).abs() < 1e-9);
        assert!((short_m.gross_pnl_usd - (-10.0)).abs() < 1e-9);
        assert!((short_m.fee_usd - 0.5).abs() < 1e-9);
        assert!((short_m.net_pnl_usd - (-10.5)).abs() < 1e-9);
        assert!((short_m.return_pct - (-5.25)).abs() < 1e-9);

        // Invalid guards: zero, dust, negative, NaN, Inf.
        assert!(compute_orphan_roundtrip_metrics(true, 0.0, 100.0, 101.0, 0.001, 0.001, None).is_none());
        assert!(compute_orphan_roundtrip_metrics(true, 1e-13, 100.0, 101.0, 0.001, 0.001, None).is_none());
        assert!(compute_orphan_roundtrip_metrics(true, f64::NAN, 100.0, 101.0, 0.001, 0.001, None).is_none());
        assert!(compute_orphan_roundtrip_metrics(true, 1.0, 0.0, 101.0, 0.001, 0.001, None).is_none());
        assert!(compute_orphan_roundtrip_metrics(true, 1.0, f64::INFINITY, 101.0, 0.001, 0.001, None).is_none());
        assert!(compute_orphan_roundtrip_metrics(true, 1.0, 100.0, -5.0, 0.001, 0.001, None).is_none());
        assert!(compute_orphan_roundtrip_metrics(true, 1.0, 100.0, f64::NAN, 0.001, 0.001, None).is_none());
    }

    #[test]
    fn record_orphan_roundtrip_persists_without_modifying_open_rounds() {
        let now = crate::core::util::now_ms();
        let env = crate::strategy::testkit::pair_env(now, crate::strategy::testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 10.0; // 0.1%
        inst.params.fee_bps_b = 5.0; // 0.05%
        let deps = RunnerDeps::new(env.exec.clone(), env.db.clone(), Default::default());
        record_round_open(&deps, &inst, "buy", 1.0, 100.0, 100.0, now - 10_000);
        assert!(deps.open_rounds.lock().unwrap().contains_key(&inst.id));

        // Record orphan_flatten on leg_a (long opened @ 100, exited @ 98).
        record_orphan_roundtrip(
            &deps,
            &inst,
            &OrphanRoundtripInput {
                symbol: "BTC",
                exchange_a: &inst.leg_a.exchange_id,
                exchange_b: &inst.leg_b.exchange_id,
                leg_exchange: &inst.leg_a.exchange_id,
                leg_account_id: Some(&inst.leg_a.account_id),
                opened_long: true,
                qty: 0.5,
                entry_px: 100.0,
                exit_px: 98.0,
                opened_at: now - 5_000,
                closed_at: now - 4_000,
                allow_real_fee_lookup: false,
                entry_fee_rate_override: None,
                exit_fee_rate_override: None,
                close_reason: "orphan_flatten",
            },
        );
        // Record imbalance_reconcile on leg_b with explicit overrides.
        record_orphan_roundtrip(
            &deps,
            &inst,
            &OrphanRoundtripInput {
                symbol: "BTC",
                exchange_a: &inst.leg_a.exchange_id,
                exchange_b: &inst.leg_b.exchange_id,
                leg_exchange: &inst.leg_b.exchange_id,
                leg_account_id: Some(&inst.leg_b.account_id),
                opened_long: false,
                qty: 1.0,
                entry_px: 100.0,
                exit_px: 99.0,
                opened_at: now - 3_000,
                closed_at: now - 2_000,
                allow_real_fee_lookup: false,
                entry_fee_rate_override: Some(0.002),
                exit_fee_rate_override: Some(0.001),
                close_reason: "imbalance_reconcile",
            },
        );

        // open_rounds must remain untouched.
        let open = deps
            .open_rounds
            .lock()
            .unwrap()
            .get(&inst.id)
            .cloned()
            .expect("open_round must remain untouched");
        assert!((open.qty - 1.0).abs() < 1e-9);

        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 2);
        let imb = recs
            .iter()
            .find(|r| r.close_reason == "imbalance_reconcile")
            .expect("imbalance_reconcile record");
        // gross = (100 - 99) * 1.0 = 1.0; fee = 100*0.002 + 99*0.001 = 0.299; net = 0.701
        assert!((imb.fee_usd - 0.299).abs() < 1e-9, "got {}", imb.fee_usd);
        assert!((imb.net_pnl_usd - 0.701).abs() < 1e-9, "got {}", imb.net_pnl_usd);

        let orph = recs
            .iter()
            .find(|r| r.close_reason == "orphan_flatten")
            .expect("orphan_flatten record");
        // gross = (98 - 100) * 0.5 = -1.0; fee = 50*0.001 + 49*0.001 = 0.099; net = -1.099
        assert!((orph.fee_usd - 0.099).abs() < 1e-9, "got {}", orph.fee_usd);
        assert!((orph.net_pnl_usd - (-1.099)).abs() < 1e-9, "got {}", orph.net_pnl_usd);
    }
}

#[cfg(test)]
mod prop_tests {
    use std::collections::HashMap;

    use proptest::prelude::*;

    use super::{fmt_num, load_open_rounds, persist_open_rounds, OpenRound};
    use crate::core::util::now_ms;
    use crate::strategy::testkit;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(32))]

        #[test]
        fn p_fmt_num_clean_and_accurate(v in -1e8f64..1e8f64) {
            let s = fmt_num(v);
            prop_assert_ne!(s.as_str(), "-0");
            prop_assert!(!s.ends_with('.'));
            if s.contains('.') {
                prop_assert!(!s.ends_with('0'), "trailing zero in {s}");
            }
            let parsed: f64 = s.parse().unwrap();
            prop_assert!((parsed - v).abs() <= 1e-6 + 1e-9);
        }

        #[test]
        fn p7_09_open_rounds_persist_and_reload_roundtrip(
            entries in prop::collection::vec(
                (
                    "[a-z0-9]{4,10}",
                    1_600_000_000_000i64..1_900_000_000_000i64,
                    prop::sample::select(vec!["BTC", "ETH", "SOL"]),
                    100.0f64..100_000.0f64,
                    100.0f64..100_000.0f64,
                    0.001f64..10.0f64,
                    prop::bool::ANY,
                ),
                0..6,
            )
        ) {
            let env = testkit::pair_env(now_ms(), testkit::input());
            let mut map = HashMap::new();
            for (id, opened_at, sym, px_a, px_b, qty, is_buy) in entries {
                map.insert(
                    id,
                    OpenRound {
                        opened_at,
                        symbol: sym.into(),
                        exchange_a: "hyperliquid".into(),
                        exchange_b: "entropy".into(),
                        entry_px_a: px_a,
                        entry_px_b: px_b,
                        qty,
                        side_a: if is_buy { "buy" } else { "sell" }.into(),
                        notional_usd: qty * (px_a + px_b) * 0.5,
                        entry_fee_usd: qty * 0.1,
                        partial_closed: false,
                        qty_a: None,
                        qty_b: None,
                        closed_tranche_notional_usd: 0.0,
                        closed_tranche_fee_usd: 0.0,
                        closed_tranche_pnl_usd: 0.0,
                    },
                );
            }
            persist_open_rounds(&env.db, &map);
            let reloaded = load_open_rounds(&env.db);
            prop_assert_eq!(reloaded.len(), map.len());
            for (k, orig) in &map {
                let got = reloaded.get(k).expect("missing persisted round key");
                prop_assert_eq!(got.opened_at, orig.opened_at);
                prop_assert_eq!(&got.symbol, &orig.symbol);
                prop_assert_eq!(&got.exchange_a, &orig.exchange_a);
                prop_assert_eq!(&got.exchange_b, &orig.exchange_b);
                prop_assert_eq!(&got.side_a, &orig.side_a);
                prop_assert!((got.entry_px_a - orig.entry_px_a).abs() < 1e-9);
                prop_assert!((got.entry_px_b - orig.entry_px_b).abs() < 1e-9);
                prop_assert!((got.qty - orig.qty).abs() < 1e-9);
                prop_assert!((got.notional_usd - orig.notional_usd).abs() < 1e-7);
                prop_assert!((got.entry_fee_usd - orig.entry_fee_usd).abs() < 1e-9);
            }
        }
    }

    #[test]
    fn closed_leg_single_leg_skips_opposite_pnl_and_exit_fee() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 10.0; // 0.1%
        inst.params.fee_bps_b = 10.0; // 0.1%
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        let mut rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
        rounds.insert(
            inst.id.clone(),
            OpenRound {
                opened_at: 1000,
                symbol: "BTC".to_string(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: 100.0,
                entry_px_b: 100.0,
                qty: 1.0,
                side_a: "buy".to_string(),
                notional_usd: 100.0,
                entry_fee_usd: 0.2,
                partial_closed: false,
                qty_a: None,
                qty_b: None,
                closed_tranche_notional_usd: 0.0,
                closed_tranche_fee_usd: 0.0,
                closed_tranche_pnl_usd: 0.0,
            },
        );
        drop(rounds);
        super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: None, exit_px_a: 110.0, exit_px_b: // +10 PnL on leg A
            0.0, close_reason: "orphan_flatten", now: 2000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegA);
        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 1);
        let r = &recs[0];
        // single-leg entry fee share: 0.2 * 0.5 = 0.10; exit fee on leg A only: 1.0 * 110.0 * 0.001 = 0.11; total = 0.21
        assert!((r.fee_usd - 0.21).abs() < 1e-9, "got fee {}", r.fee_usd);
        // net pnl: +10.0 (leg A) + 0.0 (leg B flat) - 0.21 = 9.79
        assert!((r.net_pnl_usd - 9.79).abs() < 1e-9, "got pnl {}", r.net_pnl_usd);
    }

    #[test]
    fn record_round_close_leg_partial_deducts_half_entry_fee_from_remaining_open_round() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 10.0;
        inst.params.fee_bps_b = 10.0;
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).insert(
            inst.id.clone(),
            OpenRound {
                opened_at: 1000,
                symbol: "BTC".to_string(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: 100.0,
                entry_px_b: 100.0,
                qty: 2.0,
                side_a: "buy".to_string(),
                notional_usd: 200.0,
                entry_fee_usd: 0.4,
                partial_closed: false,
                qty_a: None,
                qty_b: None,
                closed_tranche_notional_usd: 0.0,
                closed_tranche_fee_usd: 0.0,
                closed_tranche_pnl_usd: 0.0,
            },
        );
        // Close half qty (1.0 of 2.0) on LegA only: slice.entry_fee_usd = 0.2,
        // single-leg close books 0.1, so remaining open_rounds.entry_fee_usd must be 0.4 - 0.1 = 0.3.
        super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(1.0), exit_px_a: 110.0, exit_px_b: 0.0, close_reason: "orphan_flatten", now: 2000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegA);
        let rounds = deps.open_rounds.lock().unwrap();
        let rem = rounds.get(&inst.id).expect("remaining open round");
        assert!((rem.rem_qty_a() - 1.0).abs() < 1e-9, "got rem_qty_a {}", rem.rem_qty_a());
        assert!((rem.rem_qty_b() - 2.0).abs() < 1e-9, "got rem_qty_b {}", rem.rem_qty_b());
        assert!((rem.qty - 2.0).abs() < 1e-9, "got rem.qty {}", rem.qty);
        assert!(
            (rem.entry_fee_usd - 0.3).abs() < 1e-9,
            "expected remaining entry_fee_usd 0.3, got {}",
            rem.entry_fee_usd
        );
    }

    #[test]
    fn record_round_open_rejects_nan_inputs() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        super::record_round_open(&deps, &env.instance, "buy", f64::NAN, 100.0, 100.0, 1000);
        super::record_round_open(&deps, &env.instance, "buy", 1.0, f64::NAN, 100.0, 1000);
        super::record_round_open(&deps, &env.instance, "buy", 1.0, 100.0, f64::INFINITY, 1000);
        assert!(deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).is_empty());
    }

    #[test]
    fn record_round_close_leg_asymmetric_fees_and_sequential_carry() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        // Asymmetric: Leg A = 0 bps (e.g. Lighter), Leg B = 10 bps (0.1%).
        inst.params.fee_bps_a = 0.0;
        inst.params.fee_bps_b = 10.0;
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).insert(
            inst.id.clone(),
            OpenRound {
                opened_at: 1000,
                symbol: "BTC".to_string(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: 100.0,
                entry_px_b: 100.0,
                qty: 1.0,
                side_a: "buy".to_string(),
                notional_usd: 200.0,
                entry_fee_usd: 0.2, // 0.0 on Leg A + 0.2 on Leg B
                partial_closed: false,
                qty_a: Some(1.0),
                qty_b: Some(1.0),
                closed_tranche_notional_usd: 0.0,
                closed_tranche_fee_usd: 0.0,
                closed_tranche_pnl_usd: 0.0,
            },
        );
        // Partial close Leg A (0 bps): must book 0.0 entry fee & leave full 0.20 in open_rounds.
        super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(1.0), exit_px_a: 100.0, exit_px_b: 0.0, close_reason: "orphan_flatten", now: 2000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegA);
        {
            let rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
            let rem = rounds.get(&inst.id).expect("remaining open round");
            assert!((rem.entry_fee_usd - 0.2).abs() < 1e-9);
        }
        // Final close Leg B (10 bps) removing OpenRound: books full remaining 0.20 entry fee (base 0.10 + carry 0.10) + 0.10 exit fee = 0.30.
        super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(1.0), exit_px_a: 0.0, exit_px_b: 100.0, close_reason: "orphan_flatten", now: 3000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegB);
        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 2);
        let total_fee: f64 = recs.iter().map(|r| r.fee_usd).sum();
        assert!((total_fee - 0.3).abs() < 1e-9, "expected total fee 0.30, got {total_fee}");
    }

    #[test]
    fn record_round_close_leg_reverse_order_and_symmetric_preserve_full_entry_fee() {
        // Case A: Asymmetric reverse order (Leg B 10 bps closes first, Leg A 0 bps closes second).
        {
            let env = testkit::pair_env(now_ms(), testkit::input());
            let mut inst = env.instance.clone();
            inst.params.fee_bps_a = 0.0;
            inst.params.fee_bps_b = 10.0;
            let deps = crate::strategy::runtime::RunnerDeps::new(
                env.exec.clone(),
                env.db.clone(),
                Default::default(),
            );
            deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).insert(
                inst.id.clone(),
                OpenRound {
                    opened_at: 1000,
                    symbol: "BTC".to_string(),
                    exchange_a: inst.leg_a.exchange_id.clone(),
                    exchange_b: inst.leg_b.exchange_id.clone(),
                    entry_px_a: 100.0,
                    entry_px_b: 100.0,
                    qty: 1.0,
                    side_a: "buy".to_string(),
                    notional_usd: 200.0,
                    entry_fee_usd: 0.2,
                    partial_closed: false,
                    qty_a: Some(1.0),
                    qty_b: Some(1.0),
                    closed_tranche_notional_usd: 0.0,
                    closed_tranche_fee_usd: 0.0,
                    closed_tranche_pnl_usd: 0.0,
                },
            );
            super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(1.0), exit_px_a: 0.0, exit_px_b: 100.0, close_reason: "orphan_flatten", now: 2000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegB);
            super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(1.0), exit_px_a: 100.0, exit_px_b: 0.0, close_reason: "orphan_flatten", now: 3000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegA);
            let recs = env.db.list_strategy_records(10).unwrap();
            assert_eq!(recs.len(), 2);
            let total_fee: f64 = recs.iter().map(|r| r.fee_usd).sum();
            // 0.20 entry fee + 0.10 Leg B exit fee + 0.00 Leg A exit fee = 0.30
            assert!(
                (total_fee - 0.3).abs() < 1e-9,
                "reverse asymmetric expected 0.30, got {total_fee}"
            );
        }
        // Case B: Symmetric fees (10 bps each), Leg A closes 1.0 then Leg B closes 1.0.
        {
            let env = testkit::pair_env(now_ms(), testkit::input());
            let mut inst = env.instance.clone();
            inst.params.fee_bps_a = 10.0;
            inst.params.fee_bps_b = 10.0;
            let deps = crate::strategy::runtime::RunnerDeps::new(
                env.exec.clone(),
                env.db.clone(),
                Default::default(),
            );
            deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).insert(
                inst.id.clone(),
                OpenRound {
                    opened_at: 1000,
                    symbol: "BTC".to_string(),
                    exchange_a: inst.leg_a.exchange_id.clone(),
                    exchange_b: inst.leg_b.exchange_id.clone(),
                    entry_px_a: 100.0,
                    entry_px_b: 100.0,
                    qty: 1.0,
                    side_a: "buy".to_string(),
                    notional_usd: 200.0,
                    entry_fee_usd: 0.4,
                    partial_closed: false,
                    qty_a: Some(1.0),
                    qty_b: Some(1.0),
                    closed_tranche_notional_usd: 0.0,
                    closed_tranche_fee_usd: 0.0,
                    closed_tranche_pnl_usd: 0.0,
                },
            );
            super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(1.0), exit_px_a: 100.0, exit_px_b: 0.0, close_reason: "orphan_flatten", now: 2000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegA);
            super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(1.0), exit_px_a: 0.0, exit_px_b: 100.0, close_reason: "orphan_flatten", now: 3000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegB);
            let recs = env.db.list_strategy_records(10).unwrap();
            assert_eq!(recs.len(), 2);
            let total_fee: f64 = recs.iter().map(|r| r.fee_usd).sum();
            // 0.40 entry fee + 0.10 Leg A exit fee + 0.10 Leg B exit fee = 0.60
            assert!(
                (total_fee - 0.6).abs() < 1e-9,
                "symmetric sequential expected 0.60, got {total_fee}"
            );
        }
    }

    #[test]
    fn closed_leg_both_on_exhausted_single_leg_open_round_is_noop_and_single_leg_none_fallback_records() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 10.0;
        inst.params.fee_bps_b = 10.0;
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        // Case 1: OpenRound has qty_a = 0.0, qty_b = 0.6. ClosedLeg::Both must NOT emit a zero-qty phantom record.
        deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).insert(
            inst.id.clone(),
            OpenRound {
                opened_at: 1000,
                symbol: "BTC".to_string(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: 100.0,
                entry_px_b: 100.0,
                qty: 0.6,
                side_a: "buy".to_string(),
                notional_usd: 30.0,
                entry_fee_usd: 0.06,
                partial_closed: true,
                qty_a: Some(0.0),
                qty_b: Some(0.6),
                closed_tranche_notional_usd: 0.0,
                closed_tranche_fee_usd: 0.0,
                closed_tranche_pnl_usd: 0.0,
            },
        );
        super::record_round_close(&deps, &inst, &super::RoundCloseInput { closed_qty: None, exit_px_a: 105.0, exit_px_b: 105.0, close_reason: "signal_close", now: 2000, pre_live_a: None, pre_live_b: None });
        assert!(env.db.list_strategy_records(10).unwrap().is_empty());
        // OpenRound for remaining Leg B must remain intact.
        assert!(deps.open_rounds.lock().unwrap().contains_key(&inst.id));

        // Case 2: No OpenRound in memory; single-leg close on LegA with exit_px_b = 0.0 still records.
        deps.open_rounds.lock().unwrap().clear();
        super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(1.0), exit_px_a: 110.0, exit_px_b: 0.0, close_reason: "signal_close_partial", now: 3000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegA);
        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 1);
        assert!((recs[0].notional_usd - 110.0).abs() < 1e-9);
        assert_eq!(recs[0].close_reason, "signal_close_partial");
    }

    #[test]
    fn matched_close_then_single_leg_partial_preserves_open_round_for_remaining_opposite_leg() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 5.0;
        inst.params.fee_bps_b = 2.0;
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        // Open 1.0 @ 100 / 100 => entry_fee = 0.05 (LegA) + 0.02 (LegB) = 0.07
        super::record_round_open(&deps, &inst, "buy", 1.0, 100.0, 100.0, 1000);

        // 1) Matched 0.4 closes on both legs => remaining qty_a = 0.6, qty_b = 0.6.
        super::record_round_close(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(0.4), exit_px_a: 101.0, exit_px_b: 99.0, close_reason: "signal_close", now: 2000, pre_live_a: None, pre_live_b: None });
        // 2) LegA closes remaining 0.6 (LegB rescue failed, still open 0.6).
        super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(0.6), exit_px_a: 101.0, exit_px_b: 0.0, close_reason: "signal_close_partial", now: 2001, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegA);
        {
            let rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
            let open = rounds.get(&inst.id).expect("OpenRound must survive for unclosed LegB");
            assert!(open.rem_qty_a() <= 1e-9);
            assert!((open.rem_qty_b() - 0.6).abs() < 1e-9);
            assert!((open.entry_fee_usd - 0.6 * 100.0 * 0.0002).abs() < 1e-9);
        }
        // 3) Later orphan flatten closes LegB's remaining 0.6.
        super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(0.6), exit_px_a: 0.0, exit_px_b: 99.0, close_reason: "orphan_flatten", now: 3000, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegB);
        assert!(
            deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner()).get(&inst.id).is_none(),
            "OpenRound must be removed once both legs are exhausted"
        );
        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 3);
        assert!(recs.iter().all(|r| r.opened_at == 1000));
        let total_fee: f64 = recs.iter().map(|r| r.fee_usd).sum();
        let expected_entry = 1.0 * 100.0 * 0.0005 + 1.0 * 100.0 * 0.0002;
        let expected_exit = 1.0 * 101.0 * 0.0005 + 1.0 * 99.0 * 0.0002;
        assert!(
            (total_fee - (expected_entry + expected_exit)).abs() < 1e-9,
            "total_fee={total_fee} expected={}",
            expected_entry + expected_exit
        );
    }

    #[test]
    fn record_round_external_flat_settles_single_leg_residual_and_removes_open_round() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 10.0;
        inst.params.fee_bps_b = 10.0;
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            std::sync::Arc::new(std::sync::Mutex::new(HashMap::new())),
        );
        deps.open_rounds.lock().unwrap().insert(
            inst.id.clone(),
            super::OpenRound {
                opened_at: 1000,
                symbol: "BTC".to_string(),
                exchange_a: inst.leg_a.exchange_id.clone(),
                exchange_b: inst.leg_b.exchange_id.clone(),
                entry_px_a: 100.0,
                entry_px_b: 100.0,
                qty: 1.0,
                side_a: "buy".to_string(),
                notional_usd: 200.0,
                entry_fee_usd: 0.2,
                partial_closed: false,
                qty_a: Some(1.0),
                qty_b: Some(1.0),
                closed_tranche_notional_usd: 0.0,
                closed_tranche_fee_usd: 0.0,
                closed_tranche_pnl_usd: 0.0,
            },
        );
        super::record_round_close(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(0.4), exit_px_a: 101.0, exit_px_b: 99.0, close_reason: "signal_close", now: 2000, pre_live_a: None, pre_live_b: None });
        super::record_round_close_leg(&deps, &inst, &super::RoundCloseInput { closed_qty: Some(0.6), exit_px_a: 102.0, exit_px_b: 100.0, close_reason: "signal_close", now: 2500, pre_live_a: None, pre_live_b: None }, super::ClosedLeg::LegA);
        assert!(deps.open_rounds.lock().unwrap().contains_key(&inst.id));

        super::record_round_external_flat(&deps, &inst, &super::RoundCloseInput { closed_qty: None, exit_px_a: 100.0, exit_px_b: 95.0, close_reason: "external_flat", now: 3000, pre_live_a: None, pre_live_b: None });
        assert!(
            !deps.open_rounds.lock().unwrap().contains_key(&inst.id),
            "open_rounds entry must be removed after confirmed external flat"
        );
        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 3, "expected 3 records: paired 0.4 + legA 0.6 + external_flat legB 0.6");
        let last = &recs[0];
        assert_eq!(last.close_reason, "external_flat");
        assert!(
            last.net_pnl_usd > 2.5 && last.net_pnl_usd < 3.0,
            "expected positive net PnL near 3.0, got {}",
            last.net_pnl_usd
        );
    }

    #[test]
    fn settle_manual_close_respects_remaining_single_leg_after_partial_close() {
        let open = super::OpenRound {
            opened_at: 1000,
            symbol: "BTC".to_string(),
            exchange_a: "hyperliquid".to_string(),
            exchange_b: "lighter".to_string(),
            entry_px_a: 100.0,
            entry_px_b: 100.0,
            qty: 1.0,
            side_a: "buy".to_string(),
            notional_usd: 100.0,
            entry_fee_usd: 0.012,
            partial_closed: true,
            qty_a: Some(0.0),
            qty_b: Some(0.6),
            closed_tranche_notional_usd: 0.0,
            closed_tranche_fee_usd: 0.0,
            closed_tranche_pnl_usd: 0.0,
        };
        // Only LegB remains open (short 0.6 @ 100, exited @ 95 => gross PnL = +3.0).
        let settled = open.settle_manual_close(super::ManualCloseInput {
            open_a: false,
            open_b: true,
            exit_px_a: 0.0,
            exit_px_b: 95.0,
            fee_rate_a: 0.0005,
            fee_rate_b: 0.0002,
            fallback_notional: 50.0,
            now: 2000,
        });
        assert_eq!(settled.opened_at, 1000);
        assert_eq!(settled.symbol, "BTC");
        assert!((settled.notional_usd - 60.0).abs() < 1e-9);
        let expected_fee = 0.012 + 0.6 * 95.0 * 0.0002;
        assert!((settled.total_fee_usd - expected_fee).abs() < 1e-9);
        assert!((settled.net_pnl_usd - (3.0 - expected_fee)).abs() < 1e-9);
    }

    #[test]
    fn partial_manual_close_then_retry_preserves_total_pnl_and_fees_without_double_count() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 10.0;
        inst.params.fee_bps_b = 10.0;
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        // Open 1.0 @ 100 / 100 => entry_fee = 0.10 (A) + 0.10 (B) = 0.20
        super::record_round_open(&deps, &inst, "buy", 1.0, 100.0, 100.0, 1000);

        // Attempt 1: Leg A succeeds (exit @ 110, qty 1.0), Leg B fails.
        // Option B: accumulates Leg A into `closed_tranche_*` without emitting a premature StrategyRecord.
        super::record_partial_manual_close_leg(super::PartialManualCloseInput {
            db: &env.db,
            open_rounds: &deps.open_rounds,
            strategy_id: &inst.id,
            leg: super::ClosedLeg::LegA,
            exit_px: 110.0,
            closed_qty: 1.0,
            fee_rate_a: 0.001,
            fee_rate_b: 0.001,
        });
        assert!(
            env.db.list_strategy_records(10).unwrap().is_empty(),
            "partial failure must not emit a StrategyRecord before retry completes"
        );
        // Retry: only Leg B remains open (short 1.0 @ 100, exit @ 95).
        let rem = deps
            .open_rounds
            .lock()
            .unwrap()
            .remove(&inst.id)
            .expect("remaining open round for Leg B");
        assert!(rem.rem_qty_a() <= 1e-9);
        assert!((rem.rem_qty_b() - 1.0).abs() < 1e-9);
        let settled_b = rem.settle_manual_close(super::ManualCloseInput {
            open_a: false,
            open_b: true,
            exit_px_a: 0.0,
            exit_px_b: 95.0,
            fee_rate_a: 0.001,
            fee_rate_b: 0.001,
            fallback_notional: 100.0,
            now: 3000,
        });
        // Combined notional: 50 (Leg A tranche) + 50 (Leg B remaining) = 100.0
        assert!((settled_b.notional_usd - 100.0).abs() < 1e-9, "got notional={}", settled_b.notional_usd);
        // Combined fee: 0.20 entry + 0.11 exitA + 0.095 exitB = 0.405
        assert!((settled_b.total_fee_usd - 0.405).abs() < 1e-9, "got total_fee={}", settled_b.total_fee_usd);
        // Combined net PnL: (+10 A + +5 B) - 0.405 = 14.595
        assert!((settled_b.net_pnl_usd - 14.595).abs() < 1e-9, "got total_pnl={}", settled_b.net_pnl_usd);
    }
    fn mk_order(cloid: &str, status: crate::core::types::OrderStatus, ts: i64) -> crate::core::types::OrderInfo {
        crate::core::types::OrderInfo {
            order_id: String::new(),
            client_order_id: cloid.to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-a".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(100.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_position_tpsl: false,
            origin: String::new(),
            error: None,
            created_at: ts,
            updated_at: ts,
        }
    }

    #[test]
    fn multi_tranche_closed_leg_both_conserves_fees_without_full_window_lookup() {

        let mk_fill = |cloid: &str, oid: &str, tid: &str, qty: f64, fee: f64, ts: i64| {
            crate::core::types::TradeInfo {
                trade_id: tid.to_string(),
                exchange_id: "hyperliquid".to_string(),
                order_id: oid.to_string(),
                client_order_id: cloid.to_string(),
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "buy".to_string(),
                price: 100.0,
                quantity: qty,
                fee: Some(fee),
                fee_currency: Some("USDC".to_string()),
                timestamp: ts,
            }
        };

        // 2-tranche close (0.4 + 0.6 = 1.0)
        {
            let env = testkit::pair_env(now_ms(), testkit::input());
            let mut inst = env.instance.clone();
            inst.params.fee_bps_a = 10.0; // 0.1%
            inst.params.fee_bps_b = 10.0; // 0.1%
            let deps = crate::strategy::runtime::RunnerDeps::new(
                env.exec.clone(),
                env.db.clone(),
                Default::default(),
            );
            super::record_round_open(&deps, &inst, "buy", 1.0, 100.0, 100.0, 1_000);
            // Seed full-window real fills with deliberately huge fees (99.0 each);
            // multi-tranche ClosedLeg::Both must NEVER invoke full-window sum_real_fill_fees_usd_for_orders.
            let mut o1 = mk_order("mt2-c1", crate::core::types::OrderStatus::Filled, 1_000);
            o1.origin = format!("strategy:{}", inst.id);
            o1.order_id = "mt2-o1".to_string();
            o1.filled_quantity = 1.0;
            let mut o2 = mk_order("mt2-c2", crate::core::types::OrderStatus::Filled, 1_500);
            o2.origin = format!("strategy:{}", inst.id);
            o2.order_id = "mt2-o2".to_string();
            o2.filled_quantity = 1.0;
            env.exec.orders.insert(o1);
            env.exec.orders.insert(o2);
            env.exec.orders.record_fills("mt2-c1", vec![mk_fill("mt2-c1", "mt2-o1", "mt2-t1", 1.0, 99.0, 1_010)]);
            env.exec.orders.record_fills("mt2-c2", vec![mk_fill("mt2-c2", "mt2-o2", "mt2-t2", 1.0, 99.0, 1_510)]);

            super::record_round_close(
                &deps,
                &inst,
                &super::RoundCloseInput {
                    closed_qty: Some(0.4),
                    exit_px_a: 100.0,
                    exit_px_b: 100.0,
                    close_reason: "signal_close",
                    now: 2_000,
                    pre_live_a: None,
                    pre_live_b: None,
                },
            );
            super::record_round_close(
                &deps,
                &inst,
                &super::RoundCloseInput {
                    closed_qty: Some(0.6),
                    exit_px_a: 100.0,
                    exit_px_b: 100.0,
                    close_reason: "signal_close",
                    now: 3_000,
                    pre_live_a: None,
                    pre_live_b: None,
                },
            );
            let recs = env.db.list_strategy_records(10).unwrap();
            assert_eq!(recs.len(), 2);
            let total_fee: f64 = recs.iter().map(|r| r.fee_usd).sum();
            // entry = 0.20 (0.10 A + 0.10 B), exit = 0.20 (0.10 A + 0.10 B), total = 0.40
            assert!((total_fee - 0.40).abs() < 1e-9, "2-tranche fee={total_fee}, expected 0.40");
        }

        // 3-tranche close (0.2 + 0.3 + 0.5 = 1.0)
        {
            let env = testkit::pair_env(now_ms(), testkit::input());
            let mut inst = env.instance.clone();
            inst.params.fee_bps_a = 10.0;
            inst.params.fee_bps_b = 5.0;
            let deps = crate::strategy::runtime::RunnerDeps::new(
                env.exec.clone(),
                env.db.clone(),
                Default::default(),
            );
            super::record_round_open(&deps, &inst, "buy", 1.0, 100.0, 100.0, 1_000);
            let mut o1 = mk_order("mt3-c1", crate::core::types::OrderStatus::Filled, 1_000);
            o1.origin = format!("strategy:{}", inst.id);
            o1.order_id = "mt3-o1".to_string();
            o1.filled_quantity = 1.0;
            let mut o2 = mk_order("mt3-c2", crate::core::types::OrderStatus::Filled, 1_500);
            o2.origin = format!("strategy:{}", inst.id);
            o2.order_id = "mt3-o2".to_string();
            o2.filled_quantity = 1.0;
            env.exec.orders.insert(o1);
            env.exec.orders.insert(o2);
            env.exec.orders.record_fills("mt3-c1", vec![mk_fill("mt3-c1", "mt3-o1", "mt3-t1", 1.0, 77.0, 1_010)]);
            env.exec.orders.record_fills("mt3-c2", vec![mk_fill("mt3-c2", "mt3-o2", "mt3-t2", 1.0, 77.0, 1_510)]);

            for (qty, ts) in [(0.2, 2_000), (0.3, 2_500), (0.5, 3_000)] {
                super::record_round_close(
                    &deps,
                    &inst,
                    &super::RoundCloseInput {
                        closed_qty: Some(qty),
                        exit_px_a: 110.0,
                        exit_px_b: 90.0,
                        close_reason: "signal_close",
                        now: ts,
                        pre_live_a: None,
                        pre_live_b: None,
                    },
                );
            }
            let recs = env.db.list_strategy_records(10).unwrap();
            assert_eq!(recs.len(), 3);
            let total_fee: f64 = recs.iter().map(|r| r.fee_usd).sum();
            let expected_entry = 1.0 * 100.0 * 0.001 + 1.0 * 100.0 * 0.0005; // 0.15
            let expected_exit = 1.0 * 110.0 * 0.001 + 1.0 * 90.0 * 0.0005;   // 0.155
            assert!(
                (total_fee - (expected_entry + expected_exit)).abs() < 1e-9,
                "3-tranche fee={total_fee}, expected {}",
                expected_entry + expected_exit
            );
        }
    }

    #[test]
    fn rapid_close_and_reopen_within_5s_does_not_bleed_fees() {
        let env = testkit::pair_env(now_ms(), testkit::input());
        let mut inst = env.instance.clone();
        inst.params.fee_bps_a = 10.0;
        inst.params.fee_bps_b = 10.0;
        let deps = crate::strategy::runtime::RunnerDeps::new(
            env.exec.clone(),
            env.db.clone(),
            Default::default(),
        );
        // Round 1: opened at 10_000, closed at 12_000.
        super::record_round_open(&deps, &inst, "buy", 1.0, 100.0, 100.0, 10_000);
        let mk_ord = |cloid: &str, oid: &str, origin: String, created_at: i64| {
            let mut o = mk_order(
                cloid,
                crate::core::types::OrderStatus::Filled,
                created_at,
            );
            o.origin = origin;
            o.order_id = oid.to_string();
            o.filled_quantity = 1.0;
            o
        };
        let mk_fill = |cloid: &str, oid: &str, tid: &str, fee: f64, ts: i64| {
            crate::core::types::TradeInfo {
                trade_id: tid.to_string(),
                exchange_id: "hyperliquid".to_string(),
                order_id: oid.to_string(),
                client_order_id: cloid.to_string(),
                account_id: "acc-1".to_string(),
                symbol: "BTC".to_string(),
                side: "buy".to_string(),
                price: 100.0,
                quantity: 1.0,
                fee: Some(fee),
                fee_currency: Some("USDC".to_string()),
                timestamp: ts,
            }
        };
        let base_origin = format!("strategy:{}", inst.id);
        env.exec.orders.insert(mk_ord("r1-open", "o-r1-open", base_origin.clone(), 10_000));
        env.exec.orders.insert(mk_ord("r1-close", "o-r1-close", format!("{base_origin}:close"), 12_000));
        // Excluded suffix order within round 1 window must NOT be summed.
        env.exec.orders.insert(mk_ord("r1-orphan", "o-r1-orphan", format!("{base_origin}:orphan"), 11_000));
        // Round 2 reopened 2s after Round 1 closed (within old +5_000ms bleed window).
        env.exec.orders.insert(mk_ord("r2-open", "o-r2-open", base_origin.clone(), 14_000));

        env.exec.orders.record_fills("r1-open", vec![mk_fill("r1-open", "o-r1-open", "t-r1-o", 0.11, 10_010)]);
        env.exec.orders.record_fills("r1-close", vec![mk_fill("r1-close", "o-r1-close", "t-r1-c", 0.12, 12_010)]);
        env.exec.orders.record_fills("r1-orphan", vec![mk_fill("r1-orphan", "o-r1-orphan", "t-r1-orp", 50.0, 11_010)]);
        env.exec.orders.record_fills("r2-open", vec![mk_fill("r2-open", "o-r2-open", "t-r2-o", 25.0, 14_010)]);

        super::record_round_close(
            &deps,
            &inst,
            &super::RoundCloseInput {
                closed_qty: None,
                exit_px_a: 100.0,
                exit_px_b: 100.0,
                close_reason: "signal_close",
                now: 12_000,
                pre_live_a: None,
                pre_live_b: None,
            },
        );
        let recs = env.db.list_strategy_records(10).unwrap();
        assert_eq!(recs.len(), 1);
        assert!(
            (recs[0].fee_usd - 0.23).abs() < 1e-9,
            "expected exact round-1 real fee 0.23 (excluding :orphan and round-2 reopen), got {}",
            recs[0].fee_usd
        );
    }
}

