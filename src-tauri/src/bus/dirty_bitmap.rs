use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

use super::bbo_table::MAX_BBO_SLOTS;

const WORDS: usize = MAX_BBO_SLOTS / 64;

/// All-`SeqCst` atomic dirty bitmap + wakeup `Notify` wrapped in `ArcSwap<DirtyBitmap>`.
/// Replaces legacy `book_notifiers` and `exchange_notifiers` lock-contended hash maps.
pub struct DirtyBitmap {
    words: Box<[AtomicU64]>,
    notify: Arc<Notify>,
}

impl Default for DirtyBitmap {
    fn default() -> Self {
        Self::new()
    }
}

impl DirtyBitmap {
    pub fn new() -> Self {
        let mut w = Vec::with_capacity(WORDS);
        for _ in 0..WORDS {
            w.push(AtomicU64::new(0));
        }
        Self {
            words: w.into_boxed_slice(),
            notify: Arc::new(Notify::new()),
        }
    }

    #[inline]
    pub fn mark_dirty(&self, slot_id: u32) {
        let idx = (slot_id as usize) / 64;
        let bit = 1u64 << ((slot_id as usize) % 64);
        if let Some(word) = self.words.get(idx) {
            let prev = word.fetch_or(bit, Ordering::SeqCst);
            if (prev & bit) == 0 {
                self.notify.notify_waiters();
            }
        }
    }

    #[inline]
    pub fn notify_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.notify)
    }

    /// Atomically drain all dirty slot IDs (`SeqCst`).
    #[allow(dead_code)]
    pub fn drain_dirty(&self, out: &mut Vec<u32>) {
        out.clear();
        for (w_idx, word) in self.words.iter().enumerate() {
            let mut bits = word.swap(0, Ordering::SeqCst);
            while bits != 0 {
                let tz = bits.trailing_zeros();
                bits &= bits - 1;
                out.push((w_idx * 64) as u32 + tz);
            }
        }
    }
}

/// Cache-friendly Structure-of-Arrays representation of active strategy pair slots.
#[derive(Debug, Default, Clone)]
#[allow(dead_code)]
pub struct PairUniverseSoA {
    pub slot_a: Vec<u32>,
    pub slot_b: Vec<u32>,
    pub pair_idx: Vec<usize>,
}

#[allow(dead_code)]
impl PairUniverseSoA {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            slot_a: Vec::with_capacity(cap),
            slot_b: Vec::with_capacity(cap),
            pair_idx: Vec::with_capacity(cap),
        }
    }

    pub fn push(&mut self, slot_a: u32, slot_b: u32, pair_idx: usize) {
        self.slot_a.push(slot_a);
        self.slot_b.push(slot_b);
        self.pair_idx.push(pair_idx);
    }

    pub fn len(&self) -> usize {
        self.pair_idx.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pair_idx.is_empty()
    }
}

/// Isolated token bucket so cancel bursts and replace bursts never starve each other.
#[derive(Debug, Clone)]
pub struct TokenBucket {
    capacity: f64,
    tokens: f64,
    refill_per_sec: f64,
    last_refill: Instant,
}

impl TokenBucket {
    pub fn new(capacity: f64, refill_per_sec: f64, now: Instant) -> Self {
        Self {
            capacity: capacity.max(1.0),
            tokens: capacity.max(1.0),
            refill_per_sec: refill_per_sec.max(0.1),
            last_refill: now,
        }
    }

    pub fn try_take(&mut self, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.last_refill).as_secs_f64();
        if elapsed > 0.0 {
            self.tokens = (self.tokens + elapsed * self.refill_per_sec).min(self.capacity);
            self.last_refill = now;
        }
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Strategy hot-core flicker confirmation + emergency `>3x` band/Mark Price bypass
/// + isolated cancel/replace token buckets.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct FlickerGuard {
    confirm_ms: u64,
    first_seen_at: Option<Instant>,
    pub cancel_bucket: TokenBucket,
    pub replace_bucket: TokenBucket,
}

#[allow(dead_code)]
impl FlickerGuard {
    pub fn new(confirm_ms: u64, now: Instant) -> Self {
        Self {
            confirm_ms: confirm_ms.clamp(30, 80),
            first_seen_at: None,
            cancel_bucket: TokenBucket::new(10.0, 20.0, now),
            replace_bucket: TokenBucket::new(10.0, 20.0, now),
        }
    }

    /// Evaluate whether a quote/signal transition is confirmed:
    /// - `emergency_bypass` (`>3x` band excursion or Mark Price jump): confirms in `<1ms` immediately.
    /// - Normal excursion: requires sustained presence for `confirm_ms` (`30–80ms`).
    pub fn check_confirmed(&mut self, active: bool, emergency_bypass: bool, now: Instant) -> bool {
        if !active {
            self.first_seen_at = None;
            return false;
        }
        if emergency_bypass {
            self.first_seen_at = Some(now);
            return true;
        }
        let started = *self.first_seen_at.get_or_insert(now);
        now.saturating_duration_since(started) >= Duration::from_millis(self.confirm_ms)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flicker_guard_normal_confirm_emergency_bypass_and_isolated_buckets() {
        let t0 = Instant::now();
        let mut g = FlickerGuard::new(50, t0);
        // Normal signal requires 50ms confirmation
        assert!(!g.check_confirmed(true, false, t0));
        assert!(!g.check_confirmed(true, false, t0 + Duration::from_millis(30)));
        assert!(g.check_confirmed(true, false, t0 + Duration::from_millis(50)));
        // Flicker reset
        assert!(!g.check_confirmed(false, false, t0 + Duration::from_millis(60)));
        // Emergency >3x band / Mark Price bypass confirms immediately (<1ms)
        assert!(g.check_confirmed(true, true, t0 + Duration::from_millis(61)));

        // Isolated buckets: exhausting cancel_bucket must NOT starve replace_bucket
        for _ in 0..10 {
            assert!(g.cancel_bucket.try_take(t0));
        }
        assert!(!g.cancel_bucket.try_take(t0));
        assert!(g.replace_bucket.try_take(t0));
    }

    #[test]
    fn dirty_bitmap_seqcst_mark_and_drain() {
        let bm = DirtyBitmap::new();
        bm.mark_dirty(0);
        bm.mark_dirty(65);
        bm.mark_dirty(4095);
        let mut drained = Vec::new();
        bm.drain_dirty(&mut drained);
        assert_eq!(drained, vec![0, 65, 4095]);
        bm.drain_dirty(&mut drained);
        assert!(drained.is_empty());
    }
}
