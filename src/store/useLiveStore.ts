import { create } from "zustand";
import type { AccountLive, OrderBook, OrderInfo } from "../lib/types";

/**
 * Live read-only exchange state. Ephemeral only.
 *
 * Book updates are throttled at 250ms (max 4 Hz) so rapid WS feeds
 * stay calm and readable over long sessions without DOM thrashing.
 */
const BOOK_FLUSH_MS = 250;
const LIVE_FLUSH_MS = 100;
/** H17/P11: cap queued order updates when off TradingPage so memory stays bounded. */
export const MAX_ORDER_QUEUE = 200;
/** TTL for terminal order tombstones so delayed REST openOrders snapshots cannot resurrect canceled/rejected orders. */
const TERMINAL_TOMBSTONE_TTL_MS = 60_000;
const MAX_TERMINAL_TOMBSTONES = 2000;

export function isTerminalOrderStatus(st: string): boolean {
  return (
    st === "filled" ||
    st === "canceled" ||
    st === "failed" ||
    st === "rejected" ||
    st === "expired"
  );
}

/**
 * Monotonic order update guard:
 * - Never allow a non-terminal status to overwrite an already-terminal order.
 * - Never allow a strictly older `updatedAt` (when both > 0) to overwrite a newer snapshot,
 *   unless transitioning from non-terminal to terminal.
 */
export function shouldAcceptOrderUpdate(
  prev: OrderInfo | undefined,
  next: OrderInfo,
): boolean {
  if (!prev) return true;
  const prevTerminal = isTerminalOrderStatus(prev.status);
  const nextTerminal = isTerminalOrderStatus(next.status);
  if (prevTerminal && !nextTerminal) return false;
  if (prev.updatedAt > 0 && next.updatedAt > 0 && next.updatedAt < prev.updatedAt) {
    if (!prevTerminal && nextTerminal) return true;
    return false;
  }
  return true;
}

/** H16: match two OrderInfo records within the same account by clientOrderId or orderId. */
export function sameOrder(a: OrderInfo, b: OrderInfo): boolean {
  if (a.accountId && b.accountId && a.accountId !== b.accountId) return false;
  return (
    (Boolean(a.clientOrderId) && a.clientOrderId === b.clientOrderId) ||
    (Boolean(a.orderId) && a.orderId === b.orderId)
  );
}

/** Monotonic timestamp guard: ignore out-of-order older or delayed ts <= 0 snapshots for the same account. */
export function mergeLiveUpdate(
  prev: AccountLive | undefined,
  next: AccountLive,
): AccountLive {
  if (prev != null && prev.ts > 0 && (next.ts <= 0 || next.ts < prev.ts)) {
    return prev;
  }
  if (
    prev != null &&
    prev.status === "connected" &&
    next.status === "connecting" &&
    next.equityUsd === 0
  ) {
    return prev;
  }
  return next;
}

/** Preserve last non-empty BBO if a WS reconnect emits an empty book frame without bumping ts. */
export function mergeBookUpdate(
  prev: OrderBook | undefined,
  next: OrderBook,
): OrderBook {
  if (prev != null && prev.ts > 0 && next.ts > 0 && next.ts < prev.ts) {
    return prev;
  }
  if (
    next.bids.length === 0 &&
    next.asks.length === 0 &&
    prev != null &&
    (prev.bids.length > 0 || prev.asks.length > 0)
  ) {
    return prev;
  }
  return next;
}

type S = {
  live: Record<string, AccountLive>;
  /** Tombstone timestamps (ms) for removed/disconnected accounts so older hydration batches cannot resurrect them. */
  removedAt: Record<string, number>;
  books: Record<string, OrderBook>;
  /** Bounded, coalesced FIFO queue of `order://update` events (N10 + H17/P11). */
  orderUpdateQueue: OrderInfo[];
  /** Bounded TTL map of terminal order tombstones recorded BEFORE eviction so REST snapshots cannot resurrect them. */
  terminalTombstones: Record<string, number>;
  /** Preserves fill-refresh signal even if queue coalesces/trims while off TradingPage. */
  orderUpdateSawFill: boolean;
  orderUpdateSeq: number;
  setLive: (a: AccountLive, force?: boolean) => void;
  hydrateLiveBatch: (list: AccountLive[], requestStartedAt?: number) => void;
  removeLive: (accountId: string) => void;
  setBook: (b: OrderBook) => void;
  pushBookBatch: (books: OrderBook[]) => void;
  pushOrderUpdate: (o: OrderInfo) => void;
  getTerminalTombstoneAt: (key: string) => number | undefined;
  drainOrderUpdates: () => OrderInfo[];
  consumeOrderFillFlag: () => boolean;
};

export const useLiveStore = create<S>((set, get) => {
  let pending = new Map<string, OrderBook>();
  let timer: ReturnType<typeof setTimeout> | null = null;
  let pendingLive = new Map<string, AccountLive>();
  let liveTimer: ReturnType<typeof setTimeout> | null = null;
  const flush = () => {
    timer = null;
    if (pending.size === 0) return;
    const batch = pending;
    pending = new Map();
    set((s) => {
      let nextBooks: Record<string, OrderBook> | null = null;
      batch.forEach((book, key) => {
        const prev = (nextBooks ?? s.books)[key];
        const merged = mergeBookUpdate(prev, book);
        if (merged !== prev) {
          if (nextBooks === null) nextBooks = { ...s.books };
          nextBooks[key] = merged;
        }
      });
      return nextBooks !== null ? { books: nextBooks } : s;
    });
  };
  const flushLive = () => {
    liveTimer = null;
    if (pendingLive.size === 0) return;
    const batch = pendingLive;
    pendingLive = new Map();
    set((s) => {
      let nextLive: Record<string, AccountLive> | null = null;
      let nextRemovedAt: Record<string, number> | null = null;
      batch.forEach((acc, id) => {
        const prev = (nextLive ?? s.live)[id];
        const merged = mergeLiveUpdate(prev, acc);
        if (merged !== prev) {
          if (nextLive === null) nextLive = { ...s.live };
          nextLive[id] = merged;
        }
        if (id in s.removedAt) {
          if (nextRemovedAt === null) nextRemovedAt = { ...s.removedAt };
          delete nextRemovedAt[id];
        }
      });
      if (nextLive === null && nextRemovedAt === null) return s;
      if (nextLive !== null && nextRemovedAt !== null) {
        return { live: nextLive, removedAt: nextRemovedAt };
      }
      return nextLive !== null ? { live: nextLive } : { removedAt: nextRemovedAt! };
    });
  };
  return {
    live: {},
    removedAt: {},
    books: {},

    orderUpdateQueue: [],
    terminalTombstones: {},
    orderUpdateSawFill: false,
    orderUpdateSeq: 0,
    setLive: (a, force = false) => {
      const tomb = get().removedAt[a.accountId];
      if (tomb != null) {
        if (!force && (a.ts <= 0 || a.ts <= tomb)) return;
        set((s) => {
          if (!(a.accountId in s.removedAt)) return s;
          const nextRemovedAt = { ...s.removedAt };
          delete nextRemovedAt[a.accountId];
          return { removedAt: nextRemovedAt };
        });
      }
      pendingLive.set(a.accountId, mergeLiveUpdate(pendingLive.get(a.accountId), a));
      if (liveTimer === null) liveTimer = setTimeout(flushLive, LIVE_FLUSH_MS);
    },
    hydrateLiveBatch: (list, requestStartedAt) => {
      if (liveTimer !== null) {
        clearTimeout(liveTimer);
        liveTimer = null;
      }
      const drained = pendingLive;
      pendingLive = new Map();
      set((s) => {
        const nextLive: Record<string, AccountLive> = {};
        let nextRemovedAt: Record<string, number> | null = null;
        const isTombstoned = (id: string, frameTs?: number) => {
          const tomb = s.removedAt[id];
          if (tomb === undefined) return false;
          if (requestStartedAt != null) return tomb >= requestStartedAt;
          return frameTs == null || frameTs <= 0 || frameTs < tomb;
        };
        for (const a of list) {
          const id = a.accountId;
          if (isTombstoned(id, a.ts)) continue;
          let merged = mergeLiveUpdate(nextLive[id] ?? s.live[id], a);
          const pendingAcc = drained.get(id);
          if (pendingAcc) {
            merged = mergeLiveUpdate(merged, pendingAcc);
          }
          nextLive[id] = merged;
          if (id in s.removedAt) {
            if (nextRemovedAt === null) nextRemovedAt = { ...s.removedAt };
            delete nextRemovedAt[id];
          }
        }
        if (requestStartedAt != null) {
          for (const [id, existing] of Object.entries(s.live)) {
            if (!(id in nextLive) && !isTombstoned(id) && existing.ts >= requestStartedAt) {
              nextLive[id] = existing;
            }
          }
          drained.forEach((pendingAcc, id) => {
            if (isTombstoned(id)) return;
            if (!(id in nextLive) && pendingAcc.ts >= requestStartedAt) {
              nextLive[id] = pendingAcc;
            } else if (id in nextLive) {
              nextLive[id] = mergeLiveUpdate(nextLive[id], pendingAcc);
            }
          });
        }
        return nextRemovedAt ? { live: nextLive, removedAt: nextRemovedAt } : { live: nextLive };
      });
    },
    removeLive: (accountId) => {
      pendingLive.delete(accountId);
      const now = Date.now();
      const cutoff = now - 300_000;
      set((s) => {
        const live = { ...s.live };
        delete live[accountId];
        const removedAt: Record<string, number> = {};
        for (const [k, ts] of Object.entries(s.removedAt)) {
          if (ts >= cutoff) removedAt[k] = ts;
        }
        removedAt[accountId] = now;
        return { live, removedAt };
      });
    },
    setBook: (b) => {
      const key = `${b.adapterId}:${b.symbol}`;
      pending.set(key, mergeBookUpdate(pending.get(key), b));
      if (timer === null) timer = setTimeout(flush, BOOK_FLUSH_MS);
    },
    pushBookBatch: (books) => {
      if (books.length === 0) return;
      for (const b of books) {
        const key = `${b.adapterId}:${b.symbol}`;
        pending.set(key, mergeBookUpdate(pending.get(key), b));
      }
      if (timer === null) timer = setTimeout(flush, BOOK_FLUSH_MS);
    },
    pushOrderUpdate: (o) =>
      set((s) => {
        if (!isTerminalOrderStatus(o.status)) {
          const cutoff = Date.now() - TERMINAL_TOMBSTONE_TTL_MS;
          for (const id of [o.clientOrderId, o.orderId]) {
            if (!id) continue;
            const ts = s.terminalTombstones[`${o.accountId}:${id}`];
            if (ts !== undefined && ts >= cutoff) return s;
          }
        }
        const existingMatches = s.orderUpdateQueue.filter((x) => sameOrder(x, o));
        if (existingMatches.some((prev) => !shouldAcceptOrderUpdate(prev, o))) {
          return s;
        }
        let nextTombstones = s.terminalTombstones;
        if (isTerminalOrderStatus(o.status)) {
          const now = Date.now();
          const cutoff = now - TERMINAL_TOMBSTONE_TTL_MS;
          const tombTs = now;
          nextTombstones = {};
          for (const [k, ts] of Object.entries(s.terminalTombstones)) {
            if (ts >= cutoff) nextTombstones[k] = ts;
          }
          for (const id of [o.clientOrderId, o.orderId]) {
            if (!id) continue;
            const key = `${o.accountId}:${id}`;
            delete nextTombstones[key];
            nextTombstones[key] = tombTs;
          }
          const keys = Object.keys(nextTombstones);
          if (keys.length > MAX_TERMINAL_TOMBSTONES) {
            const excess = keys.length - MAX_TERMINAL_TOMBSTONES;
            for (let i = 0; i < excess; i++) delete nextTombstones[keys[i]];
          }
        }
        const isFillOrder = (x: OrderInfo) =>
          x.status === "filled" ||
          x.status === "partially_filled" ||
          x.filledQuantity > 0;
        const replacedFill = existingMatches.some(isFillOrder) && !isFillOrder(o);
        const next = [
          ...(existingMatches.length > 0
            ? s.orderUpdateQueue.filter((x) => !sameOrder(x, o))
            : s.orderUpdateQueue),
          o,
        ];
        let evictedFill = false;
        while (next.length > MAX_ORDER_QUEUE) {
          const dropIdx = next.findIndex((x) => !isTerminalOrderStatus(x.status));
          const [evicted] = dropIdx >= 0 ? next.splice(dropIdx, 1) : [next.shift()];
          if (evicted && isFillOrder(evicted)) {
            evictedFill = true;
          }
        }
        return {
          orderUpdateQueue: next,
          terminalTombstones: nextTombstones,
          orderUpdateSawFill: s.orderUpdateSawFill || evictedFill || replacedFill,
          orderUpdateSeq: s.orderUpdateSeq + 1,
        };
      }),
    getTerminalTombstoneAt: (key) => {
      const ts = get().terminalTombstones[key];
      if (ts === undefined) return undefined;
      if (Date.now() - ts > TERMINAL_TOMBSTONE_TTL_MS) return undefined;
      return ts;
    },
    drainOrderUpdates: () => {
      let drained: OrderInfo[] = [];
      set((s) => {
        if (s.orderUpdateQueue.length === 0) return s;
        drained = s.orderUpdateQueue;
        return { orderUpdateQueue: [] };
      });
      return drained;
    },
    consumeOrderFillFlag: () => {
      let saw = false;
      set((s) => {
        if (!s.orderUpdateSawFill) return s;
        saw = true;
        return { orderUpdateSawFill: false };
      });
      return saw;
    },
  };
});
