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
    fn rem_qty_a(&self) -> f64 {
        self.qty_a.unwrap_or(self.qty).max(0.0)
    }

    fn rem_qty_b(&self) -> f64 {
        self.qty_b.unwrap_or(self.qty).max(0.0)
    }

    /// Settle remaining open leg(s) of this round on manual close, keeping all
    /// remaining-quantity, PnL, exit-fee, and notional invariants inside `OpenRound`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn settle_manual_close(
        &self,
        open_a: bool,
        open_b: bool,
        exit_px_a: f64,
        exit_px_b: f64,
        fee_rate_a: f64,
        fee_rate_b: f64,
        fallback_notional: f64,
        now: i64,
    ) -> SettledManualClose {
        let qty_a = if open_a { self.rem_qty_a() } else { 0.0 };
        let qty_b = if open_b { self.rem_qty_b() } else { 0.0 };
        let px_a = if exit_px_a > 0.0 {
            exit_px_a
        } else {
            self.entry_px_a
        };
        let px_b = if exit_px_b > 0.0 {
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
        let calc_exit_fee = qty_a * px_a * fee_rate_a + qty_b * px_b * fee_rate_b;
        let total_fee_usd = self.entry_fee_usd + calc_exit_fee;
        let net_pnl_usd = pnl_a + pnl_b - total_fee_usd;
        let notional_usd = if open_a && open_b && !self.partial_closed && self.notional_usd > 0.0 {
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
            HashMap::new()
        }
    }
}

/// Persist the current `open_rounds` map into SQLite `settings(key="open_rounds")`.
pub fn persist_open_rounds(db: &DataEngine, rounds: &HashMap<String, OpenRound>) {
    if let Ok(raw) = serde_json::to_string(rounds) {
        if let Err(e) = db.set_setting(OPEN_ROUNDS_KEY, &raw) {
            tracing::error!("[round_tracker] persist_open_rounds failed: {e}");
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
            if existing.side_a == side_a && existing.symbol == symbol && existing.qty > 0.0 {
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

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_round_close(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    closed_qty: Option<f64>,
    exit_px_a: f64,
    exit_px_b: f64,
    close_reason: &str,
    now: i64,
    pre_live_a: Option<&AccountLive>,
    pre_live_b: Option<&AccountLive>,
) {
    record_round_close_inner(
        deps,
        inst,
        closed_qty,
        exit_px_a,
        exit_px_b,
        close_reason,
        now,
        pre_live_a,
        pre_live_b,
        false,
        ClosedLeg::Both,
    );
}

/// Settle any remaining paired and/or single-leg open-round residual when both
/// exchange legs are confirmed flat externally, guaranteeing removal of
/// `open_rounds[&inst.id]` without dropping remaining PnL or fees.
#[allow(clippy::too_many_arguments)]
pub(crate) fn record_round_external_flat(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    exit_px_a: f64,
    exit_px_b: f64,
    close_reason: &str,
    now: i64,
    pre_live_a: Option<&AccountLive>,
    pre_live_b: Option<&AccountLive>,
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
    if qa > 1e-9 && qb > 1e-9 {
        record_round_close_inner(
            deps,
            inst,
            None,
            exit_px_a,
            exit_px_b,
            close_reason,
            now,
            pre_live_a,
            pre_live_b,
            false,
            ClosedLeg::Both,
        );
    }
    let rem_after = deps
        .open_rounds
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&inst.id)
        .map(|r| (r.rem_qty_a(), r.rem_qty_b()));
    match rem_after {
        Some((ra, rb)) if ra > 1e-9 && rb <= 1e-9 => {
            record_round_close_inner(
                deps,
                inst,
                None,
                exit_px_a,
                exit_px_b,
                close_reason,
                now,
                pre_live_a,
                pre_live_b,
                false,
                ClosedLeg::LegA,
            );
        }
        Some((ra, rb)) if rb > 1e-9 && ra <= 1e-9 => {
            record_round_close_inner(
                deps,
                inst,
                None,
                exit_px_a,
                exit_px_b,
                close_reason,
                now,
                pre_live_a,
                pre_live_b,
                false,
                ClosedLeg::LegB,
            );
        }
        Some((ra, rb)) if ra <= 1e-9 && rb <= 1e-9 => {
            record_round_close_inner(
                deps,
                inst,
                None,
                exit_px_a,
                exit_px_b,
                close_reason,
                now,
                pre_live_a,
                pre_live_b,
                false,
                ClosedLeg::Both,
            );
        }
        _ => {}
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_round_close_leg(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    closed_qty: Option<f64>,
    exit_px_a: f64,
    exit_px_b: f64,
    close_reason: &str,
    now: i64,
    pre_live_a: Option<&AccountLive>,
    pre_live_b: Option<&AccountLive>,
    closed_leg: ClosedLeg,
) {
    record_round_close_inner(
        deps,
        inst,
        closed_qty,
        exit_px_a,
        exit_px_b,
        close_reason,
        now,
        pre_live_a,
        pre_live_b,
        false,
        closed_leg,
    );
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_round_close_same_direction(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    closed_qty: Option<f64>,
    exit_px_a: f64,
    exit_px_b: f64,
    close_reason: &str,
    now: i64,
    pre_live_a: Option<&AccountLive>,
    pre_live_b: Option<&AccountLive>,
) {
    record_round_close_inner(
        deps,
        inst,
        closed_qty,
        exit_px_a,
        exit_px_b,
        close_reason,
        now,
        pre_live_a,
        pre_live_b,
        true,
        ClosedLeg::Both,
    );
}

#[allow(clippy::too_many_arguments)]
fn record_round_close_inner(
    deps: &RunnerDeps,
    inst: &StrategyInstance,
    closed_qty: Option<f64>,
    exit_px_a: f64,
    exit_px_b: f64,
    close_reason: &str,
    now: i64,
    pre_live_a: Option<&AccountLive>,
    pre_live_b: Option<&AccountLive>,
    same_direction: bool,
    closed_leg: ClosedLeg,
) {
    let fee_a = inst.params.effective_fee_a() / 10_000.0;
    let fee_b = inst.params.effective_fee_b() / 10_000.0;
    let leg_weight_for = |entry_px_a: f64, entry_px_b: f64| -> f64 {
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
    };
    enum CloseSliceOutcome {
        Closed(OpenRound, f64),
        NoOp,
        MissingOpenRound,
    }
    let closed_slice: CloseSliceOutcome =
        mutate_and_persist_open_rounds(&deps.db, &deps.open_rounds, |rounds| {
            if let Some(open) = rounds.get_mut(&inst.id) {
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
                        rounds.remove(&inst.id);
                    }
                    return CloseSliceOutcome::NoOp;
                }
                let (next_qa, next_qb) = match closed_leg {
                    ClosedLeg::Both => ((qa - close_q).max(0.0), (qb - close_q).max(0.0)),
                    ClosedLeg::LegA => ((qa - close_q).max(0.0), qb),
                    ClosedLeg::LegB => (qa, (qb - close_q).max(0.0)),
                };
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
                let slice_notional = open.notional_usd * notional_ratio;
                let slice_fee = open.entry_fee_usd * fee_ratio;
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
                    partial_closed: false,
                    qty_a: Some(if matches!(closed_leg, ClosedLeg::LegB) { 0.0 } else { close_q }),
                    qty_b: Some(if matches!(closed_leg, ClosedLeg::LegA) { 0.0 } else { close_q }),
                };
                let both_exhausted = next_qa <= 1e-9 && next_qb <= 1e-9;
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
                        let leg_w = leg_weight_for(open.entry_px_a, open.entry_px_b);
                        open.entry_fee_usd * leg_w
                    };
                    rounds.remove(&inst.id);
                    booked
                };
                CloseSliceOutcome::Closed(slice, entry_fee_booked)
            } else {
                CloseSliceOutcome::MissingOpenRound
            }
        });
    let (open, explicit_entry_fee_share) = match closed_slice {
        CloseSliceOutcome::Closed(s, fee_share) => (s, Some(fee_share)),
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
                    opened_at: now,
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
                },
                None,
            )
        }
    };
    let px_a = if exit_px_a > 0.0 {
        exit_px_a
    } else {
        open.entry_px_a
    };
    let px_b = if exit_px_b > 0.0 {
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
            open.entry_fee_usd * leg_weight_for(open.entry_px_a, open.entry_px_b)
        } else {
            0.0
        }
    });
    let est_fee_usd = entry_fee_share + exit_fee_usd;
    let fee_usd = if close_a && close_b && !open.partial_closed {
        deps.exec
            .orders
            .sum_real_fill_fees_usd(&format!("strategy:{}", inst.id), open.opened_at, now, 2)
            .unwrap_or(est_fee_usd)
    } else {
        est_fee_usd
    };
    let net_pnl_usd = pnl_a + pnl_b - fee_usd;
    let return_pct = if open.notional_usd > 0.0 {
        net_pnl_usd / open.notional_usd * 100.0
    } else {
        0.0
    };
    let rec = StrategyRecord {
        id: uuid::Uuid::new_v4().to_string(),
        strategy_id: inst.id.clone(),
        strategy_kind: inst.kind.clone(),
        symbol: open.symbol,
        exchange_a: open.exchange_a,
        exchange_b: open.exchange_b,
        opened_at: open.opened_at,
        closed_at: now,
        notional_usd: open.notional_usd,
        fee_usd,
        net_pnl_usd,
        return_pct,
        close_reason: close_reason.to_string(),
    };
    if let Err(e) = deps.db.save_strategy_record(&rec) {
        tracing::error!("[round_tracker] save_strategy_record failed for {}: {e}", inst.id);
        deps.exec.bus.log("error", "策略", format!("[记录落库失败] 策略 {}：{e}", inst.display_tag()));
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
            },
        );
        drop(rounds);
        super::record_round_close_leg(
            &deps,
            &inst,
            None,
            110.0, // +10 PnL on leg A
            0.0,
            "orphan_flatten",
            2000,
            None,
            None,
            super::ClosedLeg::LegA,
        );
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
            },
        );
        // Close half qty (1.0 of 2.0) on LegA only: slice.entry_fee_usd = 0.2,
        // single-leg close books 0.1, so remaining open_rounds.entry_fee_usd must be 0.4 - 0.1 = 0.3.
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(1.0),
            110.0,
            0.0,
            "orphan_flatten",
            2000,
            None,
            None,
            super::ClosedLeg::LegA,
        );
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
            },
        );
        // Partial close Leg A (0 bps): must book 0.0 entry fee & leave full 0.20 in open_rounds.
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(1.0),
            100.0,
            0.0,
            "orphan_flatten",
            2000,
            None,
            None,
            super::ClosedLeg::LegA,
        );
        {
            let rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
            let rem = rounds.get(&inst.id).expect("remaining open round");
            assert!((rem.entry_fee_usd - 0.2).abs() < 1e-9);
        }
        // Final close Leg B (10 bps) removing OpenRound: books full remaining 0.20 entry fee (base 0.10 + carry 0.10) + 0.10 exit fee = 0.30.
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(1.0),
            0.0,
            100.0,
            "orphan_flatten",
            3000,
            None,
            None,
            super::ClosedLeg::LegB,
        );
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
                },
            );
            super::record_round_close_leg(
                &deps,
                &inst,
                Some(1.0),
                0.0,
                100.0,
                "orphan_flatten",
                2000,
                None,
                None,
                super::ClosedLeg::LegB,
            );
            super::record_round_close_leg(
                &deps,
                &inst,
                Some(1.0),
                100.0,
                0.0,
                "orphan_flatten",
                3000,
                None,
                None,
                super::ClosedLeg::LegA,
            );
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
                },
            );
            super::record_round_close_leg(
                &deps,
                &inst,
                Some(1.0),
                100.0,
                0.0,
                "orphan_flatten",
                2000,
                None,
                None,
                super::ClosedLeg::LegA,
            );
            super::record_round_close_leg(
                &deps,
                &inst,
                Some(1.0),
                0.0,
                100.0,
                "orphan_flatten",
                3000,
                None,
                None,
                super::ClosedLeg::LegB,
            );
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
            },
        );
        super::record_round_close(&deps, &inst, None, 105.0, 105.0, "signal_close", 2000, None, None);
        assert!(env.db.list_strategy_records(10).unwrap().is_empty());
        // OpenRound for remaining Leg B must remain intact.
        assert!(deps.open_rounds.lock().unwrap().contains_key(&inst.id));

        // Case 2: No OpenRound in memory; single-leg close on LegA with exit_px_b = 0.0 still records.
        deps.open_rounds.lock().unwrap().clear();
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(1.0),
            110.0,
            0.0,
            "signal_close_partial",
            3000,
            None,
            None,
            super::ClosedLeg::LegA,
        );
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
        super::record_round_close(&deps, &inst, Some(0.4), 101.0, 99.0, "signal_close", 2000, None, None);
        // 2) LegA closes remaining 0.6 (LegB rescue failed, still open 0.6).
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(0.6),
            101.0,
            0.0,
            "signal_close_partial",
            2001,
            None,
            None,
            super::ClosedLeg::LegA,
        );
        {
            let rounds = deps.open_rounds.lock().unwrap_or_else(|e| e.into_inner());
            let open = rounds.get(&inst.id).expect("OpenRound must survive for unclosed LegB");
            assert!(open.rem_qty_a() <= 1e-9);
            assert!((open.rem_qty_b() - 0.6).abs() < 1e-9);
            assert!((open.entry_fee_usd - 0.6 * 100.0 * 0.0002).abs() < 1e-9);
        }
        // 3) Later orphan flatten closes LegB's remaining 0.6.
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(0.6),
            0.0,
            99.0,
            "orphan_flatten",
            3000,
            None,
            None,
            super::ClosedLeg::LegB,
        );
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
            },
        );
        super::record_round_close(&deps, &inst, Some(0.4), 101.0, 99.0, "signal_close", 2000, None, None);
        super::record_round_close_leg(
            &deps,
            &inst,
            Some(0.6),
            102.0,
            100.0,
            "signal_close",
            2500,
            None,
            None,
            super::ClosedLeg::LegA,
        );
        assert!(deps.open_rounds.lock().unwrap().contains_key(&inst.id));

        super::record_round_external_flat(&deps, &inst, 100.0, 95.0, "external_flat", 3000, None, None);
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
        };
        // Only LegB remains open (short 0.6 @ 100, exited @ 95 => gross PnL = +3.0).
        let settled = open.settle_manual_close(false, true, 0.0, 95.0, 0.0005, 0.0002, 50.0, 2000);
        assert_eq!(settled.opened_at, 1000);
        assert_eq!(settled.symbol, "BTC");
        assert!((settled.notional_usd - 60.0).abs() < 1e-9);
        let expected_fee = 0.012 + 0.6 * 95.0 * 0.0002;
        assert!((settled.total_fee_usd - expected_fee).abs() < 1e-9);
        assert!((settled.net_pnl_usd - (3.0 - expected_fee)).abs() < 1e-9);
    }
}
