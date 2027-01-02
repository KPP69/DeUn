use crate::core::types::{OrderBook, PriceLevel};
use std::collections::HashMap;
use std::sync::atomic::{fence, AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use tokio::sync::Notify;

pub const MAX_BBO_SLOTS: usize = 4096;
const BITMAP_WORDS: usize = MAX_BBO_SLOTS / 64;

/// `flags` bit 0: orderbook has both non-empty bid and ask sides.
pub const FLAG_HAS_BOTH_SIDES: u32 = 1 << 0;
/// `flags` bit 1: stream is currently wanted by at least one owner.
pub const FLAG_WANTED: u32 = 1 << 1;

/// Zero-`unsafe`, 64-byte cache-line aligned SeqLock BBO slot.
///
/// Layout invariants:
/// - `flags` holds ONLY `bit0: has_both_sides` and `bit1: wanted` (never `ui_dirty`).
/// - Writers are serialized per-exchange outside the slot via `BboTable::exchange_write_gate`.
/// - Readers are completely lock-free and call `std::hint::spin_loop()` on torn-read retries.
#[repr(C, align(64))]
pub struct BboSlot {
    seq: AtomicU64,
    bid_px: AtomicU64,
    bid_qty: AtomicU64,
    ask_px: AtomicU64,
    ask_qty: AtomicU64,
    ts_ms: AtomicI64,
    flags: AtomicU32,
    _pad: u32,
}

const _: () = assert!(std::mem::size_of::<BboSlot>() == 64);

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct BboSnapshot {
    pub slot_id: u32,
    pub flags: u32,
    pub bid_px: f64,
    pub bid_qty: f64,
    pub ask_px: f64,
    pub ask_qty: f64,
    pub ts_ms: i64,
}

impl BboSnapshot {
    #[inline]
    pub fn has_both_sides(&self) -> bool {
        (self.flags & FLAG_HAS_BOTH_SIDES) != 0
    }

    #[inline]
    pub fn is_wanted(&self) -> bool {
        (self.flags & FLAG_WANTED) != 0
    }
}

#[derive(Debug, Clone, Copy)]
pub struct BboWrite {
    pub bid_px: f64,
    pub bid_qty: f64,
    pub ask_px: f64,
    pub ask_qty: f64,
    pub ts_ms: i64,
    pub has_both_sides: bool,
    pub wanted: bool,
}

impl Default for BboSlot {
    fn default() -> Self {
        Self::new()
    }
}

impl BboSlot {
    pub const fn new() -> Self {
        Self {
            seq: AtomicU64::new(0),
            bid_px: AtomicU64::new(0),
            bid_qty: AtomicU64::new(0),
            ask_px: AtomicU64::new(0),
            ask_qty: AtomicU64::new(0),
            ts_ms: AtomicI64::new(0),
            flags: AtomicU32::new(0),
            _pad: 0,
        }
    }

    /// Write a BBO snapshot under the caller's per-exchange write gate.
    #[inline]
    pub fn write_bbo(&self, w: BboWrite) {
        let s = self.seq.load(Ordering::Relaxed);
        self.seq.store(s.wrapping_add(1), Ordering::Release);
        fence(Ordering::Release);
        self.bid_px.store(w.bid_px.to_bits(), Ordering::Relaxed);
        self.bid_qty.store(w.bid_qty.to_bits(), Ordering::Relaxed);
        self.ask_px.store(w.ask_px.to_bits(), Ordering::Relaxed);
        self.ask_qty.store(w.ask_qty.to_bits(), Ordering::Relaxed);
        self.ts_ms.store(w.ts_ms, Ordering::Relaxed);
        let mut f = 0u32;
        if w.has_both_sides {
            f |= FLAG_HAS_BOTH_SIDES;
        }
        if w.wanted {
            f |= FLAG_WANTED;
        }
        self.flags.store(f, Ordering::Relaxed);
        fence(Ordering::Release);
        self.seq.store(s.wrapping_add(2), Ordering::Release);
    }

    #[inline]
    pub fn clear(&self, wanted: bool) {
        self.write_bbo(BboWrite {
            bid_px: 0.0,
            bid_qty: 0.0,
            ask_px: 0.0,
            ask_qty: 0.0,
            ts_ms: 0,
            has_both_sides: false,
            wanted,
        });
    }

    #[inline]
    pub fn set_wanted(&self, wanted: bool) {
        if wanted {
            self.flags.fetch_or(FLAG_WANTED, Ordering::Release);
        } else {
            self.flags.fetch_and(!FLAG_WANTED, Ordering::Release);
        }
    }

    /// Lock-free SeqLock read with `std::hint::spin_loop()` on writer contention.
    #[inline]
    pub fn read(&self, slot_id: u32) -> BboSnapshot {
        loop {
            let s1 = self.seq.load(Ordering::Acquire);
            if (s1 & 1) != 0 {
                std::hint::spin_loop();
                continue;
            }
            fence(Ordering::Acquire);
            let bid_px = f64::from_bits(self.bid_px.load(Ordering::Relaxed));
            let bid_qty = f64::from_bits(self.bid_qty.load(Ordering::Relaxed));
            let ask_px = f64::from_bits(self.ask_px.load(Ordering::Relaxed));
            let ask_qty = f64::from_bits(self.ask_qty.load(Ordering::Relaxed));
            let ts_ms = self.ts_ms.load(Ordering::Relaxed);
            let flags = self.flags.load(Ordering::Relaxed);
            fence(Ordering::Acquire);
            let s2 = self.seq.load(Ordering::Acquire);
            if s1 == s2 {
                return BboSnapshot {
                    slot_id,
                    flags,
                    bid_px,
                    bid_qty,
                    ask_px,
                    ask_qty,
                    ts_ms,
                };
            }
            std::hint::spin_loop();
        }
    }
}

/// Cold-path top-16 orderbook depth entry stored off the L1d BBO hot table.
#[derive(Debug, Clone, Default)]
pub struct TopLevels16 {
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub ts_ms: i64,
}

impl TopLevels16 {
    pub fn from_book(book: &OrderBook) -> Self {
        Self {
            bids: book.bids.iter().take(16).cloned().collect(),
            asks: book.asks.iter().take(16).cloned().collect(),
            ts_ms: book.ts,
        }
    }
}

/// Cold-path depth storage with high-watermark slot tracking.
pub struct DepthTable {
    entries: RwLock<HashMap<u32, TopLevels16>>,
    high_watermark: AtomicUsize,
}

impl Default for DepthTable {
    fn default() -> Self {
        Self {
            entries: RwLock::new(HashMap::new()),
            high_watermark: AtomicUsize::new(0),
        }
    }
}

impl DepthTable {
    pub fn store(&self, slot_id: u32, levels: TopLevels16) {
        let mut w = crate::core::util::write_recover(&self.entries);
        w.insert(slot_id, levels);
        let next = (slot_id as usize).saturating_add(1);
        self.high_watermark.fetch_max(next, Ordering::Release);
    }

    pub fn clear(&self, slot_id: u32) {
        let mut w = crate::core::util::write_recover(&self.entries);
        w.remove(&slot_id);
    }

    #[allow(dead_code)]
    pub fn get(&self, slot_id: u32) -> Option<TopLevels16> {
        crate::core::util::read_recover(&self.entries)
            .get(&slot_id)
            .cloned()
    }

    #[allow(dead_code)]
    pub fn drain_up_to_watermark(&self) -> Vec<(u32, TopLevels16)> {
        let wm = self.high_watermark.load(Ordering::Acquire) as u32;
        let r = crate::core::util::read_recover(&self.entries);
        r.iter()
            .filter(|(&id, _)| id < wm)
            .map(|(&id, lv)| (id, lv.clone()))
            .collect()
    }
}

#[derive(Debug, Clone)]
pub struct SlotMeta {
    pub slot_id: u32,
    pub adapter_id: Arc<str>,
    pub symbol: Arc<str>,
}

/// L1d-friendly contiguous BBO table with separate `ui_dirty_bitmap` + `ui_wake_armed`,
/// per-exchange external writer serialization, and cold `DepthTable`.
pub struct BboTable {
    slots: Box<[BboSlot]>,
    ui_dirty_bitmap: Box<[AtomicU64]>,
    ui_wake_armed: AtomicBool,
    ui_wake_notify: Arc<Notify>,
    next_slot_id: AtomicU32,
    key_to_id: RwLock<HashMap<(String, String), u32>>,
    id_to_meta: RwLock<Vec<SlotMeta>>,
    exchange_write_gates: RwLock<HashMap<String, Arc<Mutex<()>>>>,
    pub depth: DepthTable,
}

impl Default for BboTable {
    fn default() -> Self {
        Self::new()
    }
}

impl BboTable {
    pub fn new() -> Self {
        let mut slots = Vec::with_capacity(MAX_BBO_SLOTS);
        for _ in 0..MAX_BBO_SLOTS {
            slots.push(BboSlot::new());
        }
        let mut bitmap = Vec::with_capacity(BITMAP_WORDS);
        for _ in 0..BITMAP_WORDS {
            bitmap.push(AtomicU64::new(0));
        }
        Self {
            slots: slots.into_boxed_slice(),
            ui_dirty_bitmap: bitmap.into_boxed_slice(),
            ui_wake_armed: AtomicBool::new(false),
            ui_wake_notify: Arc::new(Notify::new()),
            next_slot_id: AtomicU32::new(0),
            key_to_id: RwLock::new(HashMap::new()),
            id_to_meta: RwLock::new(Vec::new()),
            exchange_write_gates: RwLock::new(HashMap::new()),
            depth: DepthTable::default(),
        }
    }

    pub fn ui_wake_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.ui_wake_notify)
    }

    fn exchange_write_gate(&self, adapter_id: &str) -> Arc<Mutex<()>> {
        {
            let r = crate::core::util::read_recover(&self.exchange_write_gates);
            if let Some(g) = r.get(adapter_id) {
                return Arc::clone(g);
            }
        }
        let mut w = crate::core::util::write_recover(&self.exchange_write_gates);
        Arc::clone(
            w.entry(adapter_id.to_string())
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    /// Assign or return the stable `slot_id` (`0..MAX_BBO_SLOTS`) for `(adapter_id, symbol)`.
    pub fn get_or_register(&self, adapter_id: &str, symbol: &str) -> Option<u32> {
        {
            let r = crate::core::util::read_recover(&self.key_to_id);
            if let Some(&id) = r.get(&(adapter_id.to_string(), symbol.to_string())) {
                return Some(id);
            }
        }
        let mut w = crate::core::util::write_recover(&self.key_to_id);
        let key = (adapter_id.to_string(), symbol.to_string());
        if let Some(&id) = w.get(&key) {
            return Some(id);
        }
        let id = self.next_slot_id.fetch_add(1, Ordering::AcqRel);
        if (id as usize) >= MAX_BBO_SLOTS {
            self.next_slot_id.fetch_sub(1, Ordering::AcqRel);
            tracing::error!("[bbo_table] slot capacity ({MAX_BBO_SLOTS}) exhausted");
            return None;
        }
        w.insert(key, id);
        let mut meta = crate::core::util::write_recover(&self.id_to_meta);
        if meta.len() <= id as usize {
            meta.resize_with(id as usize + 1, || SlotMeta {
                slot_id: id,
                adapter_id: Arc::from(""),
                symbol: Arc::from(""),
            });
        }
        meta[id as usize] = SlotMeta {
            slot_id: id,
            adapter_id: Arc::from(adapter_id),
            symbol: Arc::from(symbol),
        };
        Some(id)
    }

    pub fn lookup_slot_id(&self, adapter_id: &str, symbol: &str) -> Option<u32> {
        crate::core::util::read_recover(&self.key_to_id)
            .get(&(adapter_id.to_string(), symbol.to_string()))
            .copied()
    }

    pub fn slot_meta(&self, slot_id: u32) -> Option<SlotMeta> {
        crate::core::util::read_recover(&self.id_to_meta)
            .get(slot_id as usize)
            .cloned()
    }

    pub fn directory_snapshot(&self) -> Vec<SlotMeta> {
        crate::core::util::read_recover(&self.id_to_meta).clone()
    }

    /// Update a slot's BBO + cold `DepthTable` under per-exchange writer serialization,
    /// then mark `ui_dirty_bitmap` and arm `ui_wake_armed` (SeqCst).
    pub fn write_book(
        &self,
        slot_id: u32,
        adapter_id: &str,
        book: &OrderBook,
        has_both_sides: bool,
        wanted: bool,
    ) {
        if (slot_id as usize) >= MAX_BBO_SLOTS {
            return;
        }
        let (bid_px, bid_qty) = book
            .bids
            .first()
            .map(|l| (l.0, l.1))
            .unwrap_or((0.0, 0.0));
        let (ask_px, ask_qty) = book
            .asks
            .first()
            .map(|l| (l.0, l.1))
            .unwrap_or((0.0, 0.0));
        let gate = self.exchange_write_gate(adapter_id);
        {
            let _g = crate::core::util::lock_recover(&gate);
            self.slots[slot_id as usize].write_bbo(BboWrite {
                bid_px,
                bid_qty,
                ask_px,
                ask_qty,
                ts_ms: book.ts,
                has_both_sides,
                wanted,
            });
        }
        self.depth.store(slot_id, TopLevels16::from_book(book));
        self.mark_ui_dirty(slot_id);
    }

    pub fn clear_slot(&self, slot_id: u32, adapter_id: &str, wanted: bool) {
        if (slot_id as usize) >= MAX_BBO_SLOTS {
            return;
        }
        let gate = self.exchange_write_gate(adapter_id);
        {
            let _g = crate::core::util::lock_recover(&gate);
            self.slots[slot_id as usize].clear(wanted);
        }
        self.depth.clear(slot_id);
        self.mark_ui_dirty(slot_id);
    }

    pub fn set_slot_wanted(&self, slot_id: u32, wanted: bool) {
        if (slot_id as usize) < MAX_BBO_SLOTS {
            self.slots[slot_id as usize].set_wanted(wanted);
        }
    }

    #[inline]
    pub fn read_slot(&self, slot_id: u32) -> Option<BboSnapshot> {
        let s = self.slots.get(slot_id as usize)?;
        Some(s.read(slot_id))
    }

    #[inline]
    pub fn mark_ui_dirty(&self, slot_id: u32) {
        let idx = (slot_id as usize) / 64;
        let bit = 1u64 << ((slot_id as usize) % 64);
        if let Some(word) = self.ui_dirty_bitmap.get(idx) {
            word.fetch_or(bit, Ordering::SeqCst);
            if !self.ui_wake_armed.swap(true, Ordering::SeqCst) {
                self.ui_wake_notify.notify_one();
            }
        }
    }

    /// Mark every registered slot dirty (used when UI window restores from minimize/hidden).
    pub fn mark_all_ui_dirty(&self) {
        let count = self.next_slot_id.load(Ordering::Acquire).min(MAX_BBO_SLOTS as u32);
        for id in 0..count {
            let idx = (id as usize) / 64;
            let bit = 1u64 << ((id as usize) % 64);
            self.ui_dirty_bitmap[idx].fetch_or(bit, Ordering::SeqCst);
        }
        if count > 0 && !self.ui_wake_armed.swap(true, Ordering::SeqCst) {
            self.ui_wake_notify.notify_one();
        }
    }

    /// Drain all dirty UI slots using the strict SeqCst protocol:
    /// `ui_wake_armed.store(false, SeqCst)` BEFORE `swap(0, SeqCst)` so no concurrent
    /// writer wake is ever lost.
    pub fn drain_ui_dirty_snapshots(&self) -> Vec<BboSnapshot> {
        self.ui_wake_armed.store(false, Ordering::SeqCst);
        let mut out = Vec::new();
        for (word_idx, word) in self.ui_dirty_bitmap.iter().enumerate() {
            let mut bits = word.swap(0, Ordering::SeqCst);
            while bits != 0 {
                let tz = bits.trailing_zeros();
                bits &= bits - 1;
                let slot_id = (word_idx * 64) as u32 + tz;
                if let Some(snap) = self.read_slot(slot_id) {
                    out.push(snap);
                }
            }
        }
        out
    }

    /// Encode drained dirty slots into the compact PR-5 binary wire buffer:
    /// - 8-byte header: `[count: u32 LE, ts_sec: u32 LE]`
    /// - 40-byte entry per slot:
    ///   `[slot_id: u32 LE, flags: u32 LE, bid_px: f64 LE, bid_qty: f64 LE, ask_px: f64 LE, ask_qty: f64 LE]`
    pub fn drain_ui_dirty_bin(&self) -> Vec<u8> {
        let snaps = self.drain_ui_dirty_snapshots();
        let count = snaps.len() as u32;
        let now_sec = (chrono::Utc::now().timestamp().max(0)) as u32;
        let mut buf = Vec::with_capacity(8 + snaps.len() * 40);
        buf.extend_from_slice(&count.to_le_bytes());
        buf.extend_from_slice(&now_sec.to_le_bytes());
        for s in snaps {
            buf.extend_from_slice(&s.slot_id.to_le_bytes());
            buf.extend_from_slice(&s.flags.to_le_bytes());
            buf.extend_from_slice(&s.bid_px.to_le_bytes());
            buf.extend_from_slice(&s.bid_qty.to_le_bytes());
            buf.extend_from_slice(&s.ask_px.to_le_bytes());
            buf.extend_from_slice(&s.ask_qty.to_le_bytes());
        }
        buf
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn bbo_slot_is_64_bytes_and_zero_unsafe_seqlock_consistent() {
        assert_eq!(std::mem::size_of::<BboSlot>(), 64);
        let slot = BboSlot::new();
        slot.write_bbo(BboWrite { bid_px: 100.5, bid_qty: 2.0, ask_px: 101.0, ask_qty: 3.5, ts_ms: 1_700_000_000_000, has_both_sides: true, wanted: true });
        let snap = slot.read(7);
        assert_eq!(snap.slot_id, 7);
        assert!(snap.has_both_sides());
        assert!(snap.is_wanted());
        assert_eq!(snap.bid_px, 100.5);
        assert_eq!(snap.ask_px, 101.0);
        assert_eq!(snap.ts_ms, 1_700_000_000_000);
    }

    #[test]
    fn pr4_six_core_storm_bench_6x1000_msgs_zero_torn_reads() {
        let table = Arc::new(BboTable::new());
        let exchanges = ["hyperliquid", "lighter", "apex", "edge", "arcus", "popdex"];
        let mut slot_ids = Vec::new();
        for ex in exchanges {
            let id = table.get_or_register(ex, "BTC").expect("slot");
            slot_ids.push((ex, id));
        }

        let stop = Arc::new(AtomicBool::new(false));
        let start = Instant::now();

        // 6 concurrent exchange writers pushing 1,000 messages each (6,000 total)
        let mut writers = Vec::new();
        for (ex, slot_id) in slot_ids.clone() {
            let t = Arc::clone(&table);
            writers.push(std::thread::spawn(move || {
                for i in 1..=1000u64 {
                    let px = 50_000.0 + i as f64;
                    let book = OrderBook {
                        adapter_id: ex.to_string(),
                        symbol: "BTC".to_string(),
                        bids: vec![PriceLevel(px, 1.0)],
                        asks: vec![PriceLevel(px + 1.0, 1.0)],
                        ts: i as i64,
                    };
                    t.write_book(slot_id, ex, &book, true, true);
                }
            }));
        }

        // Concurrent lock-free reader asserting zero torn reads (`ask_px == bid_px + 1.0` whenever ts > 0)
        let reader_table = Arc::clone(&table);
        let reader_stop = Arc::clone(&stop);
        let reader_slots = slot_ids.clone();
        let reader = std::thread::spawn(move || {
            let mut reads = 0u64;
            while !reader_stop.load(Ordering::Relaxed) {
                for &(_, sid) in &reader_slots {
                    if let Some(snap) = reader_table.read_slot(sid) {
                        if snap.ts_ms > 0 {
                            assert!(
                                (snap.ask_px - snap.bid_px - 1.0).abs() < 1e-9,
                                "torn SeqLock read detected: {:?}",
                                snap
                            );
                            reads += 1;
                        }
                    }
                }
            }
            reads
        });

        for w in writers {
            w.join().expect("writer join");
        }
        stop.store(true, Ordering::Relaxed);
        let reads = reader.join().expect("reader join");
        let elapsed = start.elapsed();

        // Drain binary payload and verify exact 8 + 40*N framing
        let bin = table.drain_ui_dirty_bin();
        assert!(bin.len() >= 8);
        let count = u32::from_le_bytes(bin[0..4].try_into().unwrap()) as usize;
        assert_eq!(count, 6);
        assert_eq!(bin.len(), 8 + 40 * count);
        assert!(reads > 0 || elapsed.as_millis() < 2000);
        // Verify final values on every slot
        for &(_, sid) in &slot_ids {
            let snap = table.read_slot(sid).unwrap();
            assert_eq!(snap.bid_px, 51_000.0);
            assert_eq!(snap.ask_px, 51_001.0);
        }
    }
}
