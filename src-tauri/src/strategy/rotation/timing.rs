//! Rolling basis midline ring buffer and entry/exit timing gate for `费率对冲轮换`.
//!
//! Pure, zero-I/O module ported from `Parallax-Hedge v1.12.0`:
//! - Maintains a time-windowed ring of `(ts_ms, basis_bps)` samples over `basis_window_hours`.
//! - Smooths the live basis over `SMOOTH_MS` (`60_000 ms`) to suppress single-tick noise.
//! - Requires at least `MIN_WINDOW_MS` (`1_800_000 ms` = 30 min) of history before enforcing
//!   basis-edge gating; until warm (or once `timing_timeout_min` elapses), falls back cleanly.
//! - Blocks opens when raw open basis exceeds `MAX_OPEN_BASIS_BPS` (`300.0 bps`).

use std::collections::VecDeque;

/// Smoothing window for current live basis (60 seconds).
pub const SMOOTH_MS: i64 = 60_000;

/// Minimum window history required before basis-edge gating is considered warm (30 minutes).
pub const MIN_WINDOW_MS: i64 = 1_800_000;

/// Maximum staleness of the latest sample before the ring is considered stale (45 seconds).
pub const FRESH_MS: i64 = 45_000;

/// Hard safety cap on absolute open basis (300 bps = 3%).
pub const MAX_OPEN_BASIS_BPS: f64 = 300.0;

/// Maximum adverse basis (bps) allowed for immediate execution while the ring is still cold.
/// Uses the `basis_bps = (px_b - px_a) / mid * 10_000` convention:
/// - `long_a_short_b`: adverse when `basis_bps < -COLD_START_MAX_ADVERSE_BASIS_BPS`.
/// - `short_a_long_b`: adverse when `basis_bps > COLD_START_MAX_ADVERSE_BASIS_BPS`.
pub const COLD_START_MAX_ADVERSE_BASIS_BPS: f64 = 10.0;

/// Decision produced by the entry/exit basis timing gate.
#[derive(Debug, Clone, PartialEq)]
pub enum TimingDecision {
    /// Edge is favorable — proceed immediately.
    Execute { edge_bps: f64, reason: &'static str },
    /// Timing timeout elapsed — proceed at market/maker despite neutral basis.
    TimeoutExecute { waited_sec: f64, edge_bps: Option<f64> },
    /// Edge not yet reached — wait and re-check on next tick.
    Wait { edge_bps: f64, needed_bps: f64 },
    /// Hard safety block (e.g. extreme basis > 300 bps).
    Blocked { reason: &'static str, basis_bps: f64 },
}

/// Snapshot of rolling basis statistics for diagnostics (`信号数据`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BasisStats {
    pub sample_count: usize,
    pub span_ms: i64,
    pub is_warm: bool,
    pub is_fresh: bool,
    pub smoothed_basis_bps: Option<f64>,
    pub midline_bps: Option<f64>,
}

/// Time-windowed basis ring buffer (`basis_bps = (px_b - px_a) / mid * 10_000`).
#[derive(Debug, Clone)]
pub struct BasisMidlineRing {
    window_ms: i64,
    samples: VecDeque<(i64, f64)>,
    running_sum: f64,
    pushes_since_recalc: u16,
}

impl BasisMidlineRing {
    pub fn new(window_hours: f64) -> Self {
        let clamped_h = if window_hours.is_finite() {
            window_hours.clamp(0.5, 48.0)
        } else {
            4.0
        };
        Self {
            window_ms: (clamped_h * 3_600_000.0) as i64,
            samples: VecDeque::with_capacity(512),
            running_sum: 0.0,
            pushes_since_recalc: 0,
        }
    }

    pub fn window_ms(&self) -> i64 {
        self.window_ms
    }

    pub fn last_ts_ms(&self) -> Option<i64> {
        self.samples.back().map(|&(ts, _)| ts)
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// Push a finite `(ts_ms, basis_bps)` sample and evict samples older than `ts_ms - window_ms`.
    pub fn push(&mut self, ts_ms: i64, basis_bps: f64) {
        if !basis_bps.is_finite() {
            return;
        }
        if let Some(&(last_ts, _)) = self.samples.back() {
            if ts_ms < last_ts {
                return;
            }
        }
        self.samples.push_back((ts_ms, basis_bps));
        self.running_sum += basis_bps;
        self.pushes_since_recalc = self.pushes_since_recalc.wrapping_add(1);
        let cutoff = ts_ms.saturating_sub(self.window_ms);
        while let Some(&(front_ts, old_val)) = self.samples.front() {
            if front_ts < cutoff {
                self.samples.pop_front();
                self.running_sum -= old_val;
            } else {
                break;
            }
        }
        if self.samples.is_empty() {
            self.running_sum = 0.0;
            self.pushes_since_recalc = 0;
        } else if self.pushes_since_recalc >= 1024 {
            self.running_sum = self.samples.iter().map(|&(_, v)| v).sum();
            self.pushes_since_recalc = 0;
        }
    }

    /// Replay persisted historical `(ts_ms, basis_bps)` samples into this ring.
    pub fn hydrate(&mut self, samples: &[(i64, f64)]) {
        for &(ts_ms, basis_bps) in samples {
            self.push(ts_ms, basis_bps);
        }
    }

    /// Compute rolling statistics at `now_ms` in O(smooth_window) via incremental `running_sum`.
    pub fn stats(&self, now_ms: i64) -> BasisStats {
        let Some(&(first_ts, _)) = self.samples.front() else {
            return BasisStats {
                sample_count: 0,
                span_ms: 0,
                is_warm: false,
                is_fresh: false,
                smoothed_basis_bps: None,
                midline_bps: None,
            };
        };
        let &(last_ts, _) = self.samples.back().unwrap_or(&(first_ts, 0.0));
        let span_ms = (last_ts - first_ts).max(0);
        let is_warm = span_ms >= MIN_WINDOW_MS && self.samples.len() >= 10;
        let is_fresh = (now_ms - last_ts).abs() <= FRESH_MS;

        // Smoothed current basis: tail-reverse scan over the most recent SMOOTH_MS.
        let smooth_cutoff = last_ts.saturating_sub(SMOOTH_MS);
        let mut smooth_sum = 0.0;
        let mut smooth_n = 0usize;
        for &(ts, val) in self.samples.iter().rev() {
            if ts < smooth_cutoff {
                break;
            }
            smooth_sum += val;
            smooth_n += 1;
        }
        let smoothed = if smooth_n > 0 {
            Some(smooth_sum / smooth_n as f64)
        } else {
            None
        };
        let mean = self.running_sum / self.samples.len() as f64;
        let midline = Some(mean);

        BasisStats {
            sample_count: self.samples.len(),
            span_ms,
            is_warm,
            is_fresh,
            smoothed_basis_bps: smoothed,
            midline_bps: midline,
        }
    }

    /// Evaluate entry timing for a hedge direction.
    ///
    /// Convention: `basis_bps = (px_b - px_a) / mid * 10_000`.
    /// - `long_a_short_b == true`: buying A, selling B → favorable when `basis_bps` is HIGH
    ///   (`edge_bps = smoothed - midline`).
    /// - `long_a_short_b == false`: selling A, buying B → favorable when `basis_bps` is LOW
    ///   (`edge_bps = midline - smoothed`).
    /// - `timing_timeout_min <= 0.0`: triggers immediate `TimeoutExecute` when edge is not met.
    pub fn evaluate_entry(
        &self,
        now_ms: i64,
        wait_started_ms: i64,
        current_basis_bps: f64,
        long_a_short_b: bool,
        entry_edge_bps: f64,
        timing_timeout_min: f64,
    ) -> TimingDecision {
        if current_basis_bps.is_finite() && current_basis_bps.abs() > MAX_OPEN_BASIS_BPS {
            return TimingDecision::Blocked {
                reason: "开仓基差超过 300 bps 安全上限",
                basis_bps: current_basis_bps,
            };
        }
        let stats = self.stats(now_ms);
        let waited_sec = ((now_ms - wait_started_ms).max(0) as f64) / 1000.0;
        let timeout_sec = if timing_timeout_min.is_finite() {
            timing_timeout_min.max(0.0) * 60.0
        } else if timing_timeout_min.is_infinite() && timing_timeout_min.is_sign_positive() {
            f64::INFINITY
        } else {
            30.0 * 60.0
        };

        if entry_edge_bps.is_finite() && entry_edge_bps <= 0.0 {
            return TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "基差门槛为 0，立即执行",
            };
        }
        // Fail-closed when a warm ring goes stale: wait for fresh WS quote instead of
        // opening blindly, respecting `timing_timeout_min` so we never deadlock.
        if stats.is_warm && !stats.is_fresh {
            if timeout_sec <= 0.0 || waited_sec >= timeout_sec {
                return TimingDecision::TimeoutExecute {
                    waited_sec,
                    edge_bps: None,
                };
            }
            return TimingDecision::Wait {
                edge_bps: 0.0,
                needed_bps: entry_edge_bps,
            };
        }
        if !stats.is_warm {
            if !current_basis_bps.is_finite() {
                if timeout_sec <= 0.0 || waited_sec >= timeout_sec {
                    return TimingDecision::TimeoutExecute {
                        waited_sec,
                        edge_bps: None,
                    };
                }
                return TimingDecision::Wait {
                    edge_bps: 0.0,
                    needed_bps: entry_edge_bps,
                };
            }
            // Cold-start adverse-basis guard: avoid opening blindly into a strongly unfavorable
            // spread before history warms up, while keeping neutral/favorable opens fast.
            let adverse_bps = if long_a_short_b {
                -current_basis_bps
            } else {
                current_basis_bps
            };
            if adverse_bps > COLD_START_MAX_ADVERSE_BASIS_BPS {
                if timeout_sec <= 0.0 || waited_sec >= timeout_sec {
                    return TimingDecision::TimeoutExecute {
                        waited_sec,
                        edge_bps: Some(-adverse_bps),
                    };
                }
                return TimingDecision::Wait {
                    edge_bps: -adverse_bps,
                    needed_bps: -COLD_START_MAX_ADVERSE_BASIS_BPS,
                };
            }
            return TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "基差窗口预热中，直接执行",
            };
        }

        let (Some(smoothed), Some(midline)) = (stats.smoothed_basis_bps, stats.midline_bps) else {
            return TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "基差样本不足，直接执行",
            };
        };

        let edge_bps = if long_a_short_b {
            smoothed - midline
        } else {
            midline - smoothed
        };

        if edge_bps >= entry_edge_bps {
            TimingDecision::Execute {
                edge_bps,
                reason: "开仓基差达到优势门槛",
            }
        } else if timeout_sec <= 0.0 || waited_sec >= timeout_sec {
            TimingDecision::TimeoutExecute {
                waited_sec,
                edge_bps: Some(edge_bps),
            }
        } else {
            TimingDecision::Wait {
                edge_bps,
                needed_bps: entry_edge_bps,
            }
        }
    }

    /// Evaluate exit timing (opposite sign of entry edge).
    /// `timing_timeout_min <= 0.0` triggers immediate `TimeoutExecute` when edge is not met.
    pub fn evaluate_exit(
        &self,
        now_ms: i64,
        wait_started_ms: i64,
        long_a_short_b: bool,
        exit_edge_bps: f64,
        timing_timeout_min: f64,
    ) -> TimingDecision {
        let stats = self.stats(now_ms);
        let waited_sec = ((now_ms - wait_started_ms).max(0) as f64) / 1000.0;
        let timeout_sec = if timing_timeout_min.is_finite() {
            timing_timeout_min.max(0.0) * 60.0
        } else if timing_timeout_min.is_infinite() && timing_timeout_min.is_sign_positive() {
            f64::INFINITY
        } else {
            30.0 * 60.0
        };

        if exit_edge_bps <= 0.0 || !stats.is_warm || !stats.is_fresh {
            return TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "平仓择时直接执行",
            };
        }
        let (Some(smoothed), Some(midline)) = (stats.smoothed_basis_bps, stats.midline_bps) else {
            return TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "平仓基差样本不足，直接执行",
            };
        };

        // Closing Long A / Short B means selling A, buying B → favorable when basis is LOW.
        let edge_bps = if long_a_short_b {
            midline - smoothed
        } else {
            smoothed - midline
        };

        if edge_bps >= exit_edge_bps {
            TimingDecision::Execute {
                edge_bps,
                reason: "平仓基差达到优势门槛",
            }
        } else if timeout_sec <= 0.0 || waited_sec >= timeout_sec {
            TimingDecision::TimeoutExecute {
                waited_sec,
                edge_bps: Some(edge_bps),
            }
        } else {
            TimingDecision::Wait {
                edge_bps,
                needed_bps: exit_edge_bps,
            }
        }
    }
}

/// Default rolling window for anti-spike funding spread gating (`5` minutes).
pub const DEFAULT_FUNDING_SPREAD_WINDOW_MS: i64 = 5 * 60_000;

/// Minimum sustained elapsed span (`60` seconds) required before the anti-spike ring
/// can pass a candidate, blocking 3-15s cold-start funding glitches.
pub const DEFAULT_FUNDING_SPREAD_MIN_SPAN_MS: i64 = 60_000;

/// Rolling 5-minute real-time funding spread tracker (bps/h) for anti-spike entry gating.
#[derive(Debug, Clone)]
pub struct FundingSpreadRing {
    window_ms: i64,
    min_span_ms: i64,
    samples: VecDeque<(i64, f64)>,
    cached_p25: Option<f64>,
}

impl Default for FundingSpreadRing {
    fn default() -> Self {
        Self::new(DEFAULT_FUNDING_SPREAD_WINDOW_MS)
    }
}

impl FundingSpreadRing {
    pub fn new(window_ms: i64) -> Self {
        let win = window_ms.max(60_000);
        Self {
            window_ms: win,
            min_span_ms: DEFAULT_FUNDING_SPREAD_MIN_SPAN_MS.min(win),
            samples: VecDeque::with_capacity(128),
            cached_p25: None,
        }
    }

    pub fn elapsed_ms(&self) -> i64 {
        match (self.samples.front(), self.samples.back()) {
            (Some(&(first_ts, _)), Some(&(last_ts, _))) => last_ts.saturating_sub(first_ts),
            _ => 0,
        }
    }

    pub fn min_span_ms(&self) -> i64 {
        self.min_span_ms
    }

    pub fn last_ts_ms(&self) -> Option<i64> {
        self.samples.back().map(|&(ts, _)| ts)
    }

    /// True iff the ring has a continuous segment of >= 10 samples spanning >= `min_span_ms`
    /// with the latest sample within 30s of `now_ms`.
    pub fn is_warm_at(&self, now_ms: i64) -> bool {
        let Some(&(last_ts, _)) = self.samples.back() else {
            return false;
        };
        self.samples.len() >= 10
            && self.elapsed_ms() >= self.min_span_ms
            && now_ms.saturating_sub(last_ts) <= 30_000
    }

    pub fn is_warm(&self) -> bool {
        let Some(&(last_ts, _)) = self.samples.back() else {
            return false;
        };
        self.is_warm_at(last_ts)
    }

    pub fn push(&mut self, ts_ms: i64, spread_1h_bps: f64) {
        if !spread_1h_bps.is_finite() {
            return;
        }
        if let Some(&(last_ts, _)) = self.samples.back() {
            if ts_ms <= last_ts {
                return;
            }
            if ts_ms.saturating_sub(last_ts) > 30_000 {
                self.samples.clear();
            }
        }
        self.samples.push_back((ts_ms, spread_1h_bps));
        let cutoff = ts_ms.saturating_sub(self.window_ms);
        while let Some(&(front_ts, _)) = self.samples.front() {
            if front_ts < cutoff {
                self.samples.pop_front();
            } else {
                break;
            }
        }
        if self.samples.len() >= 10 {
            let mut vals: Vec<f64> = self.samples.iter().map(|&(_, v)| v).collect();
            let p25_idx = vals.len().saturating_sub(1) / 4;
            let (_, nth, _) = vals.select_nth_unstable_by(p25_idx, |a, b| a.total_cmp(b));
            self.cached_p25 = Some(*nth);
        } else {
            self.cached_p25 = None;
        }
    }

    /// Anti-spike conservative 1h funding spread (bps/h):
    /// combines live spread, optional next-interval preview, and cached rolling lower-quartile (p25)
    /// once >= 10 continuous samples exist, preventing short funding spikes from triggering entries.
    pub fn conservative_spread_1h_bps(
        &self,
        live_spread_1h_bps: f64,
        next_spread_1h_bps: Option<f64>,
    ) -> f64 {
        if !live_spread_1h_bps.is_finite() {
            return 0.0;
        }
        let mut base = live_spread_1h_bps;
        if let Some(next_s) = next_spread_1h_bps {
            if next_s.is_finite() {
                base = base.min(next_s);
            }
        }
        match self.cached_p25 {
            Some(p25) => base.min(p25),
            None => base,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn warm_ring_with_tail(tail_bps: f64) -> (BasisMidlineRing, i64) {
        // 30 samples spaced 120_000 ms apart (span = 29 * 120_000 = 3_480_000 >= MIN_WINDOW_MS).
        // First 29 samples are 0.0, final sample is `tail_bps`.
        // Because spacing is 120_000 > SMOOTH_MS (60_000), smoothed == tail_bps,
        // and midline == tail_bps / 30.0.
        let mut ring = BasisMidlineRing::new(4.0);
        let base_ts = 10_000_000i64;
        for i in 0..29 {
            ring.push(base_ts + i * 120_000, 0.0);
        }
        let last_ts = base_ts + 29 * 120_000;
        ring.push(last_ts, tail_bps);
        (ring, last_ts)
    }

    #[test]
    fn blocks_open_when_basis_exceeds_300_bps() {
        let ring = BasisMidlineRing::new(4.0);
        let d = ring.evaluate_entry(10_000, 0, 305.0, true, 2.0, 30.0);
        assert!(matches!(d, TimingDecision::Blocked { .. }));
    }

    #[test]
    fn cold_start_waits_on_adverse_basis_and_executes_when_neutral_or_timed_out() {
        let ring = BasisMidlineRing::new(4.0);
        // Long A / Short B: basis_bps = -25.0 is strongly adverse (> 10 bps unfavorable).
        let d_wait_long = ring.evaluate_entry(60_000, 0, -25.0, true, 2.0, 30.0);
        assert!(matches!(d_wait_long, TimingDecision::Wait { .. }));
        // Timeout falls through cleanly so we never deadlock.
        let d_to_long = ring.evaluate_entry(31 * 60_000, 0, -25.0, true, 2.0, 30.0);
        assert!(matches!(d_to_long, TimingDecision::TimeoutExecute { .. }));
        // Neutral (-5.0) or favorable (+15.0) executes immediately while cold.
        let d_ok_long = ring.evaluate_entry(60_000, 0, -5.0, true, 2.0, 30.0);
        assert!(matches!(d_ok_long, TimingDecision::Execute { .. }));
        let d_fav_long = ring.evaluate_entry(60_000, 0, 15.0, true, 2.0, 30.0);
        assert!(matches!(d_fav_long, TimingDecision::Execute { .. }));

        // Short A / Long B: sign mirrors — +25.0 is adverse, -25.0 is favorable.
        let d_wait_short = ring.evaluate_entry(60_000, 0, 25.0, false, 2.0, 30.0);
        assert!(matches!(d_wait_short, TimingDecision::Wait { .. }));
        let d_fav_short = ring.evaluate_entry(60_000, 0, -25.0, false, 2.0, 30.0);
        assert!(matches!(d_fav_short, TimingDecision::Execute { .. }));
    }

    #[test]
    fn hydrate_replays_history_into_warm_ring() {
        let mut ring = BasisMidlineRing::new(4.0);
        let samples: Vec<(i64, f64)> = (0..35).map(|m| (m * 60_000, 2.0)).collect();
        ring.hydrate(&samples);
        let st = ring.stats(34 * 60_000);
        assert!(st.is_warm);
        assert!(st.is_fresh);
        assert_eq!(st.sample_count, 35);
        assert!((st.midline_bps.unwrap_or(0.0) - 2.0).abs() < 1e-12);
    }

    #[test]
    fn waits_until_edge_or_timeout_once_warm() {
        let mut ring = BasisMidlineRing::new(4.0);
        // Push 40 minutes of 0.0 bps samples (1 per minute).
        for m in 0..40 {
            ring.push(m * 60_000, 0.0);
        }
        let now = 39 * 60_000;
        // Edge is 0 < 2.0 -> Wait
        let d_wait = ring.evaluate_entry(now, now, 0.0, true, 2.0, 30.0);
        assert!(matches!(d_wait, TimingDecision::Wait { .. }));
        // After 30 min timeout -> TimeoutExecute
        let d_to = ring.evaluate_entry(now, now - 31 * 60_000, 0.0, true, 2.0, 30.0);
        assert!(matches!(d_to, TimingDecision::TimeoutExecute { .. }));
        // Push a favorable 10 bps spike -> Execute
        ring.push(now + 60_000, 10.0);
        let d_exec = ring.evaluate_entry(now + 60_000, now, 10.0, true, 2.0, 30.0);
        assert!(matches!(d_exec, TimingDecision::Execute { .. }));
    }

    #[test]
    fn new_clamps_window_hours_and_handles_non_finite() {
        let r_low = BasisMidlineRing::new(0.0);
        assert_eq!(r_low.window_ms(), 1_800_000);
        assert!(r_low.is_empty());
        assert_eq!(r_low.len(), 0);

        assert_eq!(BasisMidlineRing::new(-5.0).window_ms(), 1_800_000);
        assert_eq!(BasisMidlineRing::new(0.49).window_ms(), 1_800_000);
        assert_eq!(BasisMidlineRing::new(0.5).window_ms(), 1_800_000);
        assert_eq!(BasisMidlineRing::new(2.5).window_ms(), 9_000_000);
        assert_eq!(BasisMidlineRing::new(48.0).window_ms(), 172_800_000);
        assert_eq!(BasisMidlineRing::new(48.01).window_ms(), 172_800_000);
        assert_eq!(BasisMidlineRing::new(100.0).window_ms(), 172_800_000);

        assert_eq!(BasisMidlineRing::new(f64::NAN).window_ms(), 14_400_000);
        assert_eq!(BasisMidlineRing::new(f64::INFINITY).window_ms(), 14_400_000);
        assert_eq!(
            BasisMidlineRing::new(f64::NEG_INFINITY).window_ms(),
            14_400_000
        );
    }

    #[test]
    fn push_ignores_non_finite_and_out_of_order_but_accepts_equal_ts() {
        let mut ring = BasisMidlineRing::new(1.0);
        ring.push(10_000, f64::NAN);
        ring.push(10_000, f64::INFINITY);
        ring.push(10_000, f64::NEG_INFINITY);
        assert!(ring.is_empty());

        ring.push(10_000, 4.0);
        assert!(!ring.is_empty());
        assert_eq!(ring.len(), 1);

        // Non-finite with far-future ts must NOT evict existing samples.
        ring.push(99_000_000, f64::NAN);
        assert_eq!(ring.len(), 1);

        // Strictly older timestamp rejected (kills `<` -> `<=` mutant).
        ring.push(9_999, 100.0);
        assert_eq!(ring.len(), 1);

        // Equal timestamp accepted and contributes to mean.
        ring.push(10_000, 8.0);
        assert_eq!(ring.len(), 2);
        let st = ring.stats(10_000);
        assert_eq!(st.span_ms, 0);
        assert!((st.midline_bps.unwrap_or(0.0) - 6.0).abs() < 1e-12);
        assert!((st.smoothed_basis_bps.unwrap_or(0.0) - 6.0).abs() < 1e-12);
    }

    #[test]
    fn window_eviction_exact_boundary_ts_minus_window_vs_minus_window_minus_1() {
        let mut ring = BasisMidlineRing::new(0.5); // window_ms = 1_800_000
        let w = ring.window_ms();
        assert_eq!(w, 1_800_000);

        let t0 = 5_000_000i64;
        ring.push(t0, 10.0);
        ring.push(t0 + 1, 20.0);
        ring.push(t0 + 100, 30.0);

        // At t0 + w, cutoff == t0; front_ts == cutoff MUST be retained (kills `<` -> `<=`).
        ring.push(t0 + w, 40.0);
        assert_eq!(ring.len(), 4);
        let st_keep = ring.stats(t0 + w);
        assert_eq!(st_keep.span_ms, w);
        assert!((st_keep.midline_bps.unwrap_or(0.0) - 25.0).abs() < 1e-12);

        // At t0 + w + 1, cutoff == t0 + 1; t0 MUST be evicted, t0 + 1 MUST be retained.
        ring.push(t0 + w + 1, 50.0);
        assert_eq!(ring.len(), 4);
        let st_evict = ring.stats(t0 + w + 1);
        assert_eq!(st_evict.span_ms, w);
        // Retained values: 20, 30, 40, 50 -> mean 35.0
        assert!((st_evict.midline_bps.unwrap_or(0.0) - 35.0).abs() < 1e-12);

        // Saturating sub near i64::MIN must not panic.
        let mut min_ring = BasisMidlineRing::new(0.5);
        min_ring.push(i64::MIN + 10, 1.0);
        assert_eq!(min_ring.len(), 1);
    }

    #[test]
    fn stats_empty_ring_returns_cold_stale_none() {
        let ring = BasisMidlineRing::new(4.0);
        assert_eq!(
            ring.stats(1_000_000),
            BasisStats {
                sample_count: 0,
                span_ms: 0,
                is_warm: false,
                is_fresh: false,
                smoothed_basis_bps: None,
                midline_bps: None,
            }
        );
    }

    #[test]
    fn warmup_requires_both_min_window_ms_and_ten_samples() {
        let base = 10_000_000i64;

        // 1. Exact threshold: span == MIN_WINDOW_MS AND len == 10 -> warm.
        let mut r_ok = BasisMidlineRing::new(4.0);
        for i in 0..9 {
            r_ok.push(base + i * 200_000, 1.0);
        }
        r_ok.push(base + MIN_WINDOW_MS, 1.0);
        let s_ok = r_ok.stats(base + MIN_WINDOW_MS);
        assert_eq!(s_ok.sample_count, 10);
        assert_eq!(s_ok.span_ms, MIN_WINDOW_MS);
        assert!(s_ok.is_warm);

        // 2. Span 1 ms short of MIN_WINDOW_MS with 10 samples -> NOT warm (kills `>=` -> `>`).
        let mut r_short_span = BasisMidlineRing::new(4.0);
        for i in 0..9 {
            r_short_span.push(base + i * 200_000, 1.0);
        }
        r_short_span.push(base + MIN_WINDOW_MS - 1, 1.0);
        let s_short = r_short_span.stats(base + MIN_WINDOW_MS - 1);
        assert_eq!(s_short.sample_count, 10);
        assert_eq!(s_short.span_ms, MIN_WINDOW_MS - 1);
        assert!(!s_short.is_warm);

        // 3. Exact MIN_WINDOW_MS span with only 9 samples -> NOT warm (kills `>= 10` & `&&`).
        let mut r_few = BasisMidlineRing::new(4.0);
        for i in 0..8 {
            r_few.push(base + i * 200_000, 1.0);
        }
        r_few.push(base + MIN_WINDOW_MS, 1.0);
        let s_few = r_few.stats(base + MIN_WINDOW_MS);
        assert_eq!(s_few.sample_count, 9);
        assert_eq!(s_few.span_ms, MIN_WINDOW_MS);
        assert!(!s_few.is_warm);

        // 4. 12 samples at identical timestamp (span == 0) -> NOT warm.
        let mut r_zero_span = BasisMidlineRing::new(4.0);
        for _ in 0..12 {
            r_zero_span.push(base, 1.0);
        }
        let s_zero = r_zero_span.stats(base);
        assert_eq!(s_zero.sample_count, 12);
        assert_eq!(s_zero.span_ms, 0);
        assert!(!s_zero.is_warm);
    }

    #[test]
    fn freshness_exact_boundary_positive_and_negative_skew() {
        let mut ring = BasisMidlineRing::new(1.0);
        let last_ts = 5_000_000i64;
        ring.push(last_ts, 2.0);

        assert!(ring.stats(last_ts).is_fresh);
        assert!(ring.stats(last_ts + FRESH_MS).is_fresh);
        assert!(!ring.stats(last_ts + FRESH_MS + 1).is_fresh);
        // Negative clock skew also uses `.abs() <= FRESH_MS`.
        assert!(ring.stats(last_ts - FRESH_MS).is_fresh);
        assert!(!ring.stats(last_ts - FRESH_MS - 1).is_fresh);
    }

    #[test]
    fn smoothing_window_exact_boundary_and_mean_arithmetic() {
        let mut ring = BasisMidlineRing::new(2.0);
        let last_ts = 10_000_000i64;
        // Excluded from smooth window (ts == smooth_cutoff - 1).
        ring.push(last_ts - SMOOTH_MS - 1, 100.0);
        // Included in smooth window (ts == smooth_cutoff).
        ring.push(last_ts - SMOOTH_MS, 10.0);
        ring.push(last_ts - 10_000, 20.0);
        ring.push(last_ts, 30.0);

        let st = ring.stats(last_ts);
        // Smooth mean: (10 + 20 + 30) / 3 = 20.0
        assert!((st.smoothed_basis_bps.unwrap_or(0.0) - 20.0).abs() < 1e-12);
        // Midline mean: (100 + 10 + 20 + 30) / 4 = 40.0
        assert!((st.midline_bps.unwrap_or(0.0) - 40.0).abs() < 1e-12);
    }

    #[test]
    fn open_basis_300_bps_exact_boundary_signed_and_non_finite() {
        let (ring, now) = warm_ring_with_tail(0.0);

        // Exact +300.0 and -300.0 are NOT blocked (kills `>` -> `>=`).
        assert!(!matches!(
            ring.evaluate_entry(now, now, MAX_OPEN_BASIS_BPS, true, 2.0, 30.0),
            TimingDecision::Blocked { .. }
        ));
        assert!(!matches!(
            ring.evaluate_entry(now, now, -MAX_OPEN_BASIS_BPS, true, 2.0, 30.0),
            TimingDecision::Blocked { .. }
        ));

        // +300.01 and -300.01 ARE blocked (kills removing `.abs()`).
        assert_eq!(
            ring.evaluate_entry(now, now, 300.01, true, 0.0, 0.0),
            TimingDecision::Blocked {
                reason: "开仓基差超过 300 bps 安全上限",
                basis_bps: 300.01,
            }
        );
        assert_eq!(
            ring.evaluate_entry(now, now, -300.01, false, 0.0, 0.0),
            TimingDecision::Blocked {
                reason: "开仓基差超过 300 bps 安全上限",
                basis_bps: -300.01,
            }
        );

        // Non-finite current_basis_bps does not trigger the finite safety block.
        for non_fin in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(!matches!(
                ring.evaluate_entry(now, now, non_fin, true, 2.0, 30.0),
                TimingDecision::Blocked { .. }
            ));
        }

        // Block takes precedence even on an empty/cold ring with 0 entry edge.
        let cold = BasisMidlineRing::new(4.0);
        assert!(matches!(
            cold.evaluate_entry(0, 0, -300.01, true, 0.0, 0.0),
            TimingDecision::Blocked { .. }
        ));
    }

    #[test]
    fn evaluate_entry_bypass_reasons_zero_edge_cold_and_stale() {
        let (ring, now) = warm_ring_with_tail(0.0);

        // entry_edge_bps == 0.0 and < 0.0 -> immediate execute with zero-threshold reason.
        assert_eq!(
            ring.evaluate_entry(now, now, 0.0, true, 0.0, 30.0),
            TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "基差门槛为 0，立即执行",
            }
        );
        assert_eq!(
            ring.evaluate_entry(now, now, 0.0, true, -0.5, 30.0),
            TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "基差门槛为 0，立即执行",
            }
        );

        // Stale warm ring (now == last_ts + FRESH_MS + 1) -> fail-closed Wait until fresh or timeout.
        assert_eq!(
            ring.evaluate_entry(now + FRESH_MS + 1, now, 0.0, true, 2.0, 30.0),
            TimingDecision::Wait {
                edge_bps: 0.0,
                needed_bps: 2.0,
            }
        );

        // Cold ring -> bypass with warm-up reason.
        let mut cold = BasisMidlineRing::new(4.0);
        cold.push(now, 0.0);
        assert_eq!(
            cold.evaluate_entry(now, now, 0.0, true, 2.0, 30.0),
            TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "基差窗口预热中，直接执行",
            }
        );
    }

    #[test]
    fn evaluate_entry_direction_sign_exact_edge_and_timeout_boundaries() {
        // tail = 30.0 => smoothed = 30.0, midline = 1.0 => (smoothed - midline) = +29.0.
        let (ring, now) = warm_ring_with_tail(30.0);
        let expected_edge = 29.0;

        // Exact edge boundary for long_a_short_b = true: edge == entry_edge_bps -> Execute.
        match ring.evaluate_entry(now, now, 30.0, true, expected_edge, 30.0) {
            TimingDecision::Execute { edge_bps, reason } => {
                assert!((edge_bps - expected_edge).abs() < 1e-12);
                assert_eq!(reason, "开仓基差达到优势门槛");
            }
            other => panic!("expected Execute at exact edge, got {other:?}"),
        }

        // Just below edge -> Wait (kills `>=` -> `>`).
        match ring.evaluate_entry(now, now, 30.0, true, expected_edge + 1e-6, 30.0) {
            TimingDecision::Wait {
                edge_bps,
                needed_bps,
            } => {
                assert!((edge_bps - expected_edge).abs() < 1e-12);
                assert!((needed_bps - (expected_edge + 1e-6)).abs() < 1e-12);
            }
            other => panic!("expected Wait just below edge, got {other:?}"),
        }

        // Opposite direction (long_a_short_b = false) flips sign: edge == -29.0 -> Wait.
        match ring.evaluate_entry(now, now, 30.0, false, 1.0, 30.0) {
            TimingDecision::Wait { edge_bps, .. } => {
                assert!((edge_bps - (-expected_edge)).abs() < 1e-12);
            }
            other => panic!("expected Wait for opposite direction, got {other:?}"),
        }

        // Negative tail (-30.0) makes long_a_short_b = false favorable (+29.0) and true unfavorable (-29.0).
        let (neg_ring, neg_now) = warm_ring_with_tail(-30.0);
        match neg_ring.evaluate_entry(neg_now, neg_now, -30.0, false, expected_edge, 30.0) {
            TimingDecision::Execute { edge_bps, .. } => {
                assert!((edge_bps - expected_edge).abs() < 1e-12);
            }
            other => panic!("expected Execute for short_a_long_b on negative basis, got {other:?}"),
        }
        assert!(matches!(
            neg_ring.evaluate_entry(neg_now, neg_now, -30.0, true, 1.0, 30.0),
            TimingDecision::Wait { .. }
        ));

        // Exact timeout boundary: 30 min = 1_800_000 ms.
        let timeout_ms = 30 * 60_000;
        assert!(matches!(
            ring.evaluate_entry(now, now - (timeout_ms - 1), 30.0, true, 50.0, 30.0),
            TimingDecision::Wait { .. }
        ));
        match ring.evaluate_entry(now, now - timeout_ms, 30.0, true, 50.0, 30.0) {
            TimingDecision::TimeoutExecute {
                waited_sec,
                edge_bps,
            } => {
                assert!((waited_sec - 1800.0).abs() < 1e-12);
                assert!((edge_bps.unwrap_or(0.0) - expected_edge).abs() < 1e-12);
            }
            other => panic!("expected TimeoutExecute at exact timeout, got {other:?}"),
        }

        // Timeout of 0.0 or negative triggers immediate TimeoutExecute.
        assert!(matches!(
            ring.evaluate_entry(now, now, 30.0, true, 50.0, 0.0),
            TimingDecision::TimeoutExecute { .. }
        ));
        assert!(matches!(
            ring.evaluate_entry(now, now, 30.0, true, 50.0, -5.0),
            TimingDecision::TimeoutExecute { .. }
        ));

        // Clock skew (wait_started_ms > now_ms) clamps waited_sec to 0.0 -> Wait.
        assert!(matches!(
            ring.evaluate_entry(now, now + 60_000, 30.0, true, 50.0, 1.0),
            TimingDecision::Wait { .. }
        ));

        // Precedence: when both edge and timeout are satisfied, Execute wins.
        assert!(matches!(
            ring.evaluate_entry(now, now - timeout_ms - 60_000, 30.0, true, expected_edge, 30.0),
            TimingDecision::Execute { .. }
        ));
    }

    #[test]
    fn evaluate_exit_opposite_sign_exact_edge_timeout_and_bypass() {
        // tail = -30.0 => smoothed = -30.0, midline = -1.0 => midline - smoothed = +29.0.
        let (ring, now) = warm_ring_with_tail(-30.0);
        let expected_edge = 29.0;

        // Bypass cases: exit_edge_bps <= 0.0, stale, cold.
        assert_eq!(
            ring.evaluate_exit(now, now, true, 0.0, 30.0),
            TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "平仓择时直接执行",
            }
        );
        assert_eq!(
            ring.evaluate_exit(now, now, true, -1.0, 30.0),
            TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "平仓择时直接执行",
            }
        );
        assert_eq!(
            ring.evaluate_exit(now + FRESH_MS + 1, now, true, 5.0, 30.0),
            TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "平仓择时直接执行",
            }
        );
        let cold = BasisMidlineRing::new(4.0);
        assert_eq!(
            cold.evaluate_exit(now, now, true, 5.0, 30.0),
            TimingDecision::Execute {
                edge_bps: 0.0,
                reason: "平仓择时直接执行",
            }
        );

        // Closing long_a_short_b == true is favorable when basis is LOW -> edge == +29.0.
        match ring.evaluate_exit(now, now, true, expected_edge, 30.0) {
            TimingDecision::Execute { edge_bps, reason } => {
                assert!((edge_bps - expected_edge).abs() < 1e-12);
                assert_eq!(reason, "平仓基差达到优势门槛");
            }
            other => panic!("expected Execute at exact exit edge, got {other:?}"),
        }
        assert!(matches!(
            ring.evaluate_exit(now, now, true, expected_edge + 1e-6, 30.0),
            TimingDecision::Wait { .. }
        ));

        // Opposite direction (long_a_short_b == false) has edge == -29.0 -> Wait.
        match ring.evaluate_exit(now, now, false, 1.0, 30.0) {
            TimingDecision::Wait {
                edge_bps,
                needed_bps,
            } => {
                assert!((edge_bps - (-expected_edge)).abs() < 1e-12);
                assert!((needed_bps - 1.0).abs() < 1e-12);
            }
            other => panic!("expected Wait for opposite exit direction, got {other:?}"),
        }

        // Exact exit timeout boundary: 10 min = 600_000 ms.
        let timeout_ms = 10 * 60_000;
        assert!(matches!(
            ring.evaluate_exit(now, now - (timeout_ms - 1), true, 50.0, 10.0),
            TimingDecision::Wait { .. }
        ));
        match ring.evaluate_exit(now, now - timeout_ms, true, 50.0, 10.0) {
            TimingDecision::TimeoutExecute {
                waited_sec,
                edge_bps,
            } => {
                assert!((waited_sec - 600.0).abs() < 1e-12);
                assert!((edge_bps.unwrap_or(0.0) - expected_edge).abs() < 1e-12);
            }
            other => panic!("expected TimeoutExecute at exact exit timeout, got {other:?}"),
        }

        // Zero timeout triggers immediate TimeoutExecute.
        assert!(matches!(
            ring.evaluate_exit(now, now, true, 50.0, 0.0),
            TimingDecision::TimeoutExecute { .. }
        ));

        // Edge takes precedence over timeout.
        assert!(matches!(
            ring.evaluate_exit(now, now - timeout_ms - 60_000, true, expected_edge, 10.0),
            TimingDecision::Execute { .. }
        ));
    }

    proptest! {
        #[test]
        fn midline_always_within_sample_bounds_and_window_enforced(
            vals in prop::collection::vec(-100.0f64..100.0f64, 1..60),
            window_h in 0.5f64..12.0f64,
        ) {
            let mut ring = BasisMidlineRing::new(window_h);
            let mut ts = 1_000_000i64;
            for v in &vals {
                ring.push(ts, *v);
                ts += 60_000;
            }
            let stats = ring.stats(ts - 60_000);
            prop_assert!(stats.span_ms <= ring.window_ms());
            if let Some(mid) = stats.midline_bps {
                let min_v = vals.iter().copied().fold(f64::INFINITY, f64::min);
                let max_v = vals.iter().copied().fold(f64::NEG_INFINITY, f64::max);
                prop_assert!(mid >= min_v - 1e-9 && mid <= max_v + 1e-9);
            }
        }

        #[test]
        fn ring_push_and_stats_match_reference_oracle(
            events in prop::collection::vec((-5_000i64..250_000i64, -200.0f64..200.0f64, 0u8..12u8), 1..80),
            window_h in 0.5f64..4.0f64,
            now_offset in -60_000i64..60_000i64,
        ) {
            let mut ring = BasisMidlineRing::new(window_h);
            let w = ring.window_ms();
            let mut oracle: Vec<(i64, f64)> = Vec::new();
            let mut ts = 10_000_000i64;

            for (dt, raw_val, kind) in events {
                ts += dt;
                let val = match kind {
                    0 => f64::NAN,
                    1 => f64::INFINITY,
                    _ => raw_val,
                };
                ring.push(ts, val);

                if val.is_finite() {
                    let allow = oracle.last().map(|&(last_ts, _)| ts >= last_ts).unwrap_or(true);
                    if allow {
                        oracle.push((ts, val));
                        let cutoff = ts.saturating_sub(w);
                        oracle.retain(|&(t, _)| t >= cutoff);
                    }
                }

                prop_assert_eq!(ring.len(), oracle.len());
                prop_assert_eq!(ring.is_empty(), oracle.is_empty());

                let now_ms = oracle.last().map(|&(t, _)| t).unwrap_or(ts) + now_offset;
                let st = ring.stats(now_ms);
                if oracle.is_empty() {
                    prop_assert_eq!(st.sample_count, 0);
                    prop_assert!(!st.is_warm);
                    prop_assert!(!st.is_fresh);
                    prop_assert!(st.midline_bps.is_none());
                    prop_assert!(st.smoothed_basis_bps.is_none());
                } else {
                    let first_ts = oracle[0].0;
                    let last_ts = oracle[oracle.len() - 1].0;
                    let expected_span = (last_ts - first_ts).max(0);
                    let expected_warm = expected_span >= MIN_WINDOW_MS && oracle.len() >= 10;
                    let expected_fresh = (now_ms - last_ts).abs() <= FRESH_MS;
                    let expected_mid = oracle.iter().map(|&(_, v)| v).sum::<f64>() / oracle.len() as f64;
                    let smooth_cutoff = last_ts.saturating_sub(SMOOTH_MS);
                    let smooth_vals: Vec<f64> = oracle
                        .iter()
                        .filter(|&&(t, _)| t >= smooth_cutoff)
                        .map(|&(_, v)| v)
                        .collect();
                    let expected_smooth = smooth_vals.iter().sum::<f64>() / smooth_vals.len() as f64;

                    prop_assert_eq!(st.sample_count, oracle.len());
                    prop_assert_eq!(st.span_ms, expected_span);
                    prop_assert_eq!(st.is_warm, expected_warm);
                    prop_assert_eq!(st.is_fresh, expected_fresh);
                    prop_assert!((st.midline_bps.unwrap_or(f64::NAN) - expected_mid).abs() < 1e-9);
                    prop_assert!((st.smoothed_basis_bps.unwrap_or(f64::NAN) - expected_smooth).abs() < 1e-9);
                }
            }
        }

        #[test]
        fn entry_exit_edges_are_antisymmetric_and_300_bps_cap_is_exact(
            tail_bps in -250.0f64..250.0f64,
            open_basis in -600.0f64..600.0f64,
        ) {
            let (ring, now) = warm_ring_with_tail(tail_bps);
            // High threshold guarantees Wait (not Execute) so we can read exact edge_bps.
            let huge_edge = 10_000.0;
            let e_long = match ring.evaluate_entry(now, now, 0.0, true, huge_edge, 30.0) {
                TimingDecision::Wait { edge_bps, .. } => edge_bps,
                other => return Err(TestCaseError::fail(format!("expected Wait, got {other:?}"))),
            };
            let e_short = match ring.evaluate_entry(now, now, 0.0, false, huge_edge, 30.0) {
                TimingDecision::Wait { edge_bps, .. } => edge_bps,
                other => return Err(TestCaseError::fail(format!("expected Wait, got {other:?}"))),
            };
            let x_long = match ring.evaluate_exit(now, now, true, huge_edge, 30.0) {
                TimingDecision::Wait { edge_bps, .. } => edge_bps,
                other => return Err(TestCaseError::fail(format!("expected Wait, got {other:?}"))),
            };
            let x_short = match ring.evaluate_exit(now, now, false, huge_edge, 30.0) {
                TimingDecision::Wait { edge_bps, .. } => edge_bps,
                other => return Err(TestCaseError::fail(format!("expected Wait, got {other:?}"))),
            };

            prop_assert!((e_long + e_short).abs() < 1e-9);
            prop_assert!((e_long + x_long).abs() < 1e-9);
            prop_assert!((x_long + x_short).abs() < 1e-9);

            let cap_decision = ring.evaluate_entry(now, now, open_basis, true, 2.0, 30.0);
            let is_blocked = matches!(cap_decision, TimingDecision::Blocked { .. });
            prop_assert_eq!(is_blocked, open_basis.abs() > MAX_OPEN_BASIS_BPS);
        }
    }
    #[test]
    fn funding_spread_ring_requires_60s_min_span_and_uses_5m_window() {
        let mut ring = FundingSpreadRing::default();
        // 10 samples in 9 seconds (< 60s min_span_ms) must NOT be warm.
        for i in 0..10 {
            ring.push(i * 1_000, 10.0);
        }
        assert!(!ring.is_warm_at(9_000));
        assert_eq!(ring.min_span_ms(), DEFAULT_FUNDING_SPREAD_MIN_SPAN_MS);

        // Continuous samples reaching >= 60s elapsed span warm the ring.
        for i in 1..=7 {
            ring.push(i * 10_000, 10.0);
        }
        assert!(ring.is_warm_at(70_000));
        assert!(!ring.is_warm_at(105_000)); // >30s stale must not be warm
        assert!((ring.conservative_spread_1h_bps(10.0, None) - 10.0).abs() < 1e-9);

        // Gap > 30s + 2s spike must NOT bypass warm check (P1-2).
        let mut gap_ring = FundingSpreadRing::default();
        gap_ring.push(0, 0.1);
        gap_ring.push(60_000, 50.0);
        gap_ring.push(61_000, 50.0);
        gap_ring.push(62_000, 50.0);
        assert!(!gap_ring.is_warm_at(62_000));

        // NaN live spread must fail-closed to 0.0 (P2-2).
        assert_eq!(ring.conservative_spread_1h_bps(f64::NAN, Some(5.0)), 0.0);

        // Old low samples roll off after 5 minutes (300s), not 30 minutes.
        let mut r2 = FundingSpreadRing::default();
        for i in 0..10 {
            r2.push(i * 7_000, 0.1);
        }
        assert!(r2.is_warm_at(63_000));
        assert!((r2.conservative_spread_1h_bps(10.0, None) - 0.1).abs() < 1e-9);
        // Push continuous high samples 5m+ later (after gap reset, 63s continuous segment).
        for i in 0..10 {
            r2.push(361_000 + i * 7_000, 8.0);
        }
        assert!(r2.is_warm_at(424_000));
        assert!((r2.conservative_spread_1h_bps(8.0, None) - 8.0).abs() < 1e-9);
    }

    proptest! {
        #[test]
        fn prop_funding_spread_ring_rejects_gap_bypass_and_nan_live(
            gap_ms in 30_001i64..600_000i64,
            spike in 1.0f64..500.0f64,
            next_hint in prop::option::of(0.1f64..100.0f64),
        ) {
            let mut ring = FundingSpreadRing::default();
            ring.push(0, 0.1);
            ring.push(gap_ms, spike);
            ring.push(gap_ms + 1_000, spike);
            ring.push(gap_ms + 2_000, spike);
            prop_assert!(!ring.is_warm_at(gap_ms + 2_000));
            prop_assert_eq!(ring.conservative_spread_1h_bps(f64::NAN, next_hint), 0.0);
        }

        #[test]
        fn prop_basis_ring_o1_running_sum_matches_naive_oracle(
            vals in prop::collection::vec(-500.0f64..500.0f64, 1..1200),
        ) {
            let mut ring = BasisMidlineRing::new(0.5); // 30m = 1_800_000 ms
            let mut oracle: VecDeque<(i64, f64)> = VecDeque::new();
            let mut ts = 1_000_000i64;
            for v in vals {
                ts += 2_000;
                ring.push(ts, v);
                oracle.push_back((ts, v));
                let cutoff = ts - ring.window_ms();
                while let Some(&(ft, _)) = oracle.front() {
                    if ft < cutoff {
                        oracle.pop_front();
                    } else {
                        break;
                    }
                }
            }
            let st = ring.stats(ts);
            let expected_mean = oracle.iter().map(|&(_, v)| v).sum::<f64>() / oracle.len() as f64;
            prop_assert!((st.midline_bps.unwrap() - expected_mean).abs() < 1e-9);
        }
    }

}
