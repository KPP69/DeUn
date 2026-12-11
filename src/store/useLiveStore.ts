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

/** H16: match two OrderInfo records by either clientOrderId or orderId. */
export function sameOrder(a: OrderInfo, b: OrderInfo): boolean {
  return (
    (Boolean(a.clientOrderId) && a.clientOrderId === b.clientOrderId) ||
    (Boolean(a.orderId) && a.orderId === b.orderId)
  );
}

/** Monotonic timestamp guard: ignore out-of-order older snapshots for the same account. */
export function mergeLiveUpdate(
  prev: AccountLive | undefined,
  next: AccountLive,
): AccountLive {
  if (prev != null && prev.ts > 0 && next.ts > 0 && next.ts < prev.ts) {
    return prev;
  }
  return next;
}

/** Preserve last non-empty BBO if a WS reconnect emits an empty book frame. */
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
    return { ...prev, ts: next.ts };
  }
  return next;
}

type S = {
  live: Record<string, AccountLive>;
  books: Record<string, OrderBook>;
  /** Bounded, coalesced FIFO queue of `order://update` events (N10 + H17/P11). */
  orderUpdateQueue: OrderInfo[];
  /** Preserves fill-refresh signal even if queue coalesces/trims while off TradingPage. */
  orderUpdateSawFill: boolean;
  orderUpdateSeq: number;
  setLive: (a: AccountLive) => void;
  removeLive: (accountId: string) => void;
  setBook: (b: OrderBook) => void;
  pushOrderUpdate: (o: OrderInfo) => void;
  drainOrderUpdates: () => OrderInfo[];
  consumeOrderFillFlag: () => boolean;
};

export const useLiveStore = create<S>((set) => {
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
      const nextBooks = { ...s.books };
      batch.forEach((book, key) => {
        nextBooks[key] = mergeBookUpdate(nextBooks[key], book);
      });
      return { books: nextBooks };
    });
  };
  const flushLive = () => {
    liveTimer = null;
    if (pendingLive.size === 0) return;
    const batch = pendingLive;
    pendingLive = new Map();
    set((s) => {
      const nextLive = { ...s.live };
      batch.forEach((acc, id) => {
        nextLive[id] = mergeLiveUpdate(nextLive[id], acc);
      });
      return { live: nextLive };
    });
  };
  return {
    live: {},
    books: {},

    orderUpdateQueue: [],
    orderUpdateSawFill: false,
    orderUpdateSeq: 0,
    setLive: (a) => {
      pendingLive.set(a.accountId, mergeLiveUpdate(pendingLive.get(a.accountId), a));
      if (liveTimer === null) liveTimer = setTimeout(flushLive, LIVE_FLUSH_MS);
    },
    removeLive: (accountId) => {
      pendingLive.delete(accountId);
      set((s) => {
        const live = { ...s.live };
        delete live[accountId];
        return { live };
      });
    },
    setBook: (b) => {
      const key = `${b.adapterId}:${b.symbol}`;
      pending.set(key, mergeBookUpdate(pending.get(key), b));
      if (timer === null) timer = setTimeout(flush, BOOK_FLUSH_MS);
    },
    pushOrderUpdate: (o) =>
      set((s) => {
        const isFill = o.status === "filled" || o.status === "partially_filled";
        const idx = s.orderUpdateQueue.findIndex((x) => sameOrder(x, o));
        let next: OrderInfo[];
        if (idx >= 0) {
          next = [...s.orderUpdateQueue];
          next[idx] = o;
        } else {
          next = [...s.orderUpdateQueue, o];
          if (next.length > MAX_ORDER_QUEUE) {
            next = next.slice(next.length - MAX_ORDER_QUEUE);
          }
        }
        return {
          orderUpdateQueue: next,
          orderUpdateSawFill: s.orderUpdateSawFill || isFill,
          orderUpdateSeq: s.orderUpdateSeq + 1,
        };
      }),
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
