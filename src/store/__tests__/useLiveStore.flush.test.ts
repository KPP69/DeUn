import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useLiveStore } from "../useLiveStore";
import type { AccountLive, OrderBook } from "../../lib/types";

function makeBook(ts: number): OrderBook {
  return {
    adapterId: "hyperliquid",
    symbol: "BTC",
    bids: [[90_000, 1]],
    asks: [[90_001, 1]],
    ts,
  };
}

function makeLive(accountId: string, ts: number): AccountLive {
  return {
    accountId,
    adapterId: "hyperliquid",
    status: "connected",
    latencyMs: 10,
    equityUsd: 1000,
    availableUsd: 800,
    pnlUsd: 0,
    currency: "USD",
    positions: [],
    error: null,
    source: "ws",
    degraded: false,
    walletKey: null,
    ts,
  };
}

describe("useLiveStore no-op flush", () => {
  beforeEach(() => {
    vi.useFakeTimers();
    useLiveStore.setState({ live: {}, removedAt: {}, books: {} });
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("flush preserves books reference when only stale book updates arrive", () => {
    const initial = makeBook(200);
    useLiveStore.getState().setBook(initial);
    vi.advanceTimersByTime(300);

    const prevBooksRef = useLiveStore.getState().books;
    const stale = makeBook(100);
    useLiveStore.getState().setBook(stale);
    vi.advanceTimersByTime(300);

    expect(useLiveStore.getState().books).toBe(prevBooksRef);
    expect(useLiveStore.getState().books["hyperliquid:BTC"]).toBe(initial);
  });

  it("flushLive preserves live reference when only stale account updates arrive", () => {
    const initial = makeLive("acc-1", 200);
    useLiveStore.getState().setLive(initial);
    vi.advanceTimersByTime(150);

    const prevLiveRef = useLiveStore.getState().live;
    const stale = makeLive("acc-1", 100);
    useLiveStore.getState().setLive(stale);
    vi.advanceTimersByTime(150);

    expect(useLiveStore.getState().live).toBe(prevLiveRef);
    expect(useLiveStore.getState().live["acc-1"]).toBe(initial);
  });
});
