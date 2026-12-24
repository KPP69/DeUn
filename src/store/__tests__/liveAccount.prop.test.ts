import { describe, expect, it, vi } from "vitest";
import fc from "fast-check";
import { mergeBookUpdate, mergeLiveUpdate, useLiveStore } from "../useLiveStore";
import { useAccountStore } from "../useAccountStore";
import { bookFresh } from "../../hooks/useTradingData";
import { api } from "../../lib/tauri";
import type { AccountLive, AccountView, OrderBook } from "../../lib/types";

function makeAccount(id: string): AccountView {
  return {
    id,
    label: id,
    exchangeId: "hyperliquid",
    maskedIdentifier: "0x...1234",
    createdAt: 1000,
    updatedAt: 1000,
    status: "active",
    credentialConfigured: true,
    makerFeePct: 0.01,
    takerFeePct: 0.04,
  };
}

describe("useLiveStore & useAccountStore property invariants", () => {
  it("mergeLiveUpdate enforces monotonic ts and drops older out-of-order snapshots", () => {
    fc.assert(
      fc.property(
        fc.array(fc.integer({ min: 1, max: 1_000_000 }), { minLength: 2, maxLength: 30 }),
        (timestamps) => {
          let state: AccountLive | undefined;
          let maxTs = 0;
          for (const ts of timestamps) {
            const snap: AccountLive = {
              accountId: "acc-1",
              adapterId: "hyperliquid",
              status: "connected",
              latencyMs: 12,
              equityUsd: ts,
              availableUsd: ts,
              pnlUsd: 0,
              currency: "USD",
              positions: [],
              error: null,
              source: "ws",
              degraded: false,
              walletKey: null,
              ts,
            };
            state = mergeLiveUpdate(state, snap);
            if (ts > maxTs) maxTs = ts;
            expect(state.ts).toBe(maxTs);
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  it("P0-3b: mergeLiveUpdate does not overwrite authoritative positions when delayed ts <= 0 frame arrives", () => {
    const authoritative: AccountLive = {
      accountId: "acc-1",
      adapterId: "hyperliquid",
      status: "connected",
      latencyMs: 12,
      equityUsd: 10_000,
      availableUsd: 8_000,
      pnlUsd: 250,
      currency: "USD",
      positions: [
        { symbol: "BTC", side: "long", qty: 0.5, entryPrice: 90_000, markPrice: 90_500, unrealizedPnl: 250 },
      ],
      error: null,
      source: "ws",
      degraded: false,
      walletKey: null,
      ts: 1_700_000_000_000,
    };
    const delayedZero: AccountLive = {
      ...authoritative,
      status: "connecting",
      equityUsd: 0,
      availableUsd: null,
      pnlUsd: null,
      positions: [],
      ts: 0,
    };
    const merged = mergeLiveUpdate(authoritative, delayedZero);
    expect(merged.positions).toEqual(authoritative.positions);
    expect(merged.equityUsd).toBe(10_000);
    expect(merged.ts).toBe(authoritative.ts);
  });

  it("mergeBookUpdate enforces monotonic ts and preserves non-empty BBO without bumping ts on empty reconnect frames", () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            ts: fc.integer({ min: 1, max: 1_000_000 }),
            empty: fc.boolean(),
            bid: fc.double({ min: 1, max: 100_000, noNaN: true }),
          }),
          { minLength: 2, maxLength: 30 },
        ),
        (frames) => {
          let state: OrderBook | undefined;
          let expectedTs = 0;
          let everHadBbo = false;
          for (const f of frames) {
            const next: OrderBook = {
              adapterId: "hyperliquid",
              symbol: "BTC",
              bids: f.empty ? [] : [[f.bid, 1]],
              asks: f.empty ? [] : [[f.bid + 1, 1]],
              ts: f.ts,
            };
            const acceptedTs = state == null || f.ts >= state.ts;
            const prevTs = state?.ts ?? 0;
            state = mergeBookUpdate(state, next);
            if (everHadBbo && f.empty) {
              // Empty reconnect frame over cached BBO must NOT bump ts
              expect(state.ts).toBe(prevTs);
            } else if (acceptedTs) {
              expectedTs = f.ts;
              expect(state.ts).toBe(expectedTs);
            } else {
              expect(state.ts).toBe(prevTs);
            }
            if (acceptedTs && !f.empty) everHadBbo = true;
            if (everHadBbo) {
              expect(state.bids.length).toBeGreaterThan(0);
              expect(state.asks.length).toBeGreaterThan(0);
            }
          }
        },
      ),
      { numRuns: 100 },
    );
  });

  it("P0-3b: mergeBookUpdate does not mark a 5-minute-old cached book fresh on an empty reconnect frame", () => {
    const now = 1_700_000_300_000;
    const stalePrev: OrderBook = {
      adapterId: "hyperliquid",
      symbol: "BTC",
      bids: [[90_000, 1]],
      asks: [[90_010, 1]],
      ts: now - 300_000,
    };
    const emptyReconnect: OrderBook = {
      adapterId: "hyperliquid",
      symbol: "BTC",
      bids: [],
      asks: [],
      ts: now,
    };
    const merged = mergeBookUpdate(stalePrev, emptyReconnect);
    expect(merged.bids).toEqual(stalePrev.bids);
    expect(merged.asks).toEqual(stalePrev.asks);
    expect(merged.ts).toBe(stalePrev.ts);
    expect(bookFresh(merged, now)).toBe(false);
  });

  it("useAccountStore.remove clears deleted account from useLiveStore", async () => {
    const keepLive: AccountLive = {
      accountId: "acc-keep",
      adapterId: "entropy",
      status: "connected",
      latencyMs: 10,
      equityUsd: 200,
      availableUsd: 200,
      pnlUsd: 0,
      currency: "USD",
      positions: [],
      error: null,
      source: "ws",
      degraded: false,
      walletKey: null,
      ts: 1000,
    };
    const delSpy = vi.spyOn(api, "deleteAccount").mockResolvedValue(undefined);
    const listSpy = vi.spyOn(api, "listAccounts").mockResolvedValue([makeAccount("acc-keep")]);
    const liveSpy = vi.spyOn(api, "listAccountLive").mockResolvedValue([keepLive]);
    try {
      useLiveStore.setState({
        live: {
          "acc-del": {
            accountId: "acc-del",
            adapterId: "hyperliquid",
            status: "connected",
            latencyMs: 10,
            equityUsd: 100,
            availableUsd: 100,
            pnlUsd: 0,
            currency: "USD",
            positions: [],
            error: null,
            source: "ws",
            degraded: false,
            walletKey: null,
            ts: 1000,
          },
          "acc-keep": keepLive,
        },
      });
      await useAccountStore.getState().remove("acc-del");
      const after = useLiveStore.getState().live;
      expect(after["acc-del"]).toBeUndefined();
      expect(after["acc-keep"]).toBeDefined();
    } finally {
      delSpy.mockRestore();
      listSpy.mockRestore();
      liveSpy.mockRestore();
    }
  });

  it("P0-3b: stale in-flight fetchAll() cannot overwrite a newer remove(id) and resurrect a deleted account", async () => {
    let resolveSlowList!: (v: AccountView[]) => void;
    const slowListPromise = new Promise<AccountView[]>((r) => {
      resolveSlowList = r;
    });

    let callCount = 0;
    const listSpy = vi.spyOn(api, "listAccounts").mockImplementation(() => {
      callCount += 1;
      if (callCount === 1) return slowListPromise;
      return Promise.resolve([makeAccount("acc-keep")]);
    });
    const vaultSpy = vi.spyOn(api, "getVaultStatus").mockResolvedValue(null);
    const delSpy = vi.spyOn(api, "deleteAccount").mockResolvedValue(undefined);
    const liveSpy = vi.spyOn(api, "listAccountLive").mockResolvedValue([]);
    const connSpy = vi.spyOn(api, "connectAccount").mockRejectedValue(new Error("skip"));

    try {
      useAccountStore.setState({
        accounts: [makeAccount("acc-del"), makeAccount("acc-keep")],
      });

      // 1) Start a slow fetchAll() that will eventually return both accounts
      const slowFetch = useAccountStore.getState().fetchAll();

      // 2) While slowFetch is in flight, delete acc-del (which triggers a newer fetchAll)
      await useAccountStore.getState().remove("acc-del");
      expect(useAccountStore.getState().accounts.map((a) => a.id)).toEqual(["acc-keep"]);

      // 3) Now the stale slowFetch resolves with the deleted account still present
      resolveSlowList([makeAccount("acc-del"), makeAccount("acc-keep")]);
      await slowFetch;

      // Deleted account MUST NOT be resurrected
      expect(useAccountStore.getState().accounts.map((a) => a.id)).toEqual(["acc-keep"]);
    } finally {
      listSpy.mockRestore();
      vaultSpy.mockRestore();
      delSpy.mockRestore();
      liveSpy.mockRestore();
      connSpy.mockRestore();
    }
  });

  it("hydrateLiveBatch([]) prunes all stale live accounts and drains pendingLive", () => {
    const stale: AccountLive = {
      accountId: "acc-stale",
      adapterId: "hyperliquid",
      status: "connected",
      latencyMs: 10,
      equityUsd: 500,
      availableUsd: 500,
      pnlUsd: 0,
      currency: "USD",
      positions: [],
      error: null,
      source: "ws",
      degraded: false,
      walletKey: null,
      ts: 2000,
    };
    useLiveStore.setState({ live: { "acc-stale": stale } });
    useLiveStore.getState().setLive({ ...stale, accountId: "acc-pending", ts: 3000 });
    useLiveStore.getState().hydrateLiveBatch([]);
    expect(useLiveStore.getState().live).toEqual({});
  });

  it("hydrateLiveBatch prunes absent IDs while preserving newer pendingLive frames for retained IDs", () => {
    const mkLive = (id: string, ts: number, eq: number): AccountLive => ({
      accountId: id,
      adapterId: "hyperliquid",
      status: "connected",
      latencyMs: 10,
      equityUsd: eq,
      availableUsd: eq,
      pnlUsd: 0,
      currency: "USD",
      positions: [],
      error: null,
      source: "ws",
      degraded: false,
      walletKey: null,
      ts,
    });
    useLiveStore.setState({
      live: {
        "acc-keep": mkLive("acc-keep", 1000, 100),
        "acc-gone": mkLive("acc-gone", 1000, 200),
      },
    });
    useLiveStore.getState().setLive(mkLive("acc-keep", 5000, 999));
    useLiveStore.getState().setLive(mkLive("acc-gone", 6000, 888));

    useLiveStore.getState().hydrateLiveBatch([mkLive("acc-keep", 2000, 150)]);
    const after = useLiveStore.getState().live;
    expect(Object.keys(after)).toEqual(["acc-keep"]);
    expect(after["acc-keep"].ts).toBe(5000);
    expect(after["acc-keep"].equityUsd).toBe(999);
    expect(after["acc-gone"]).toBeUndefined();
  });

  it("useAccountStore.update clears live state only when credentials are updated", async () => {
    const accLive: AccountLive = {
      accountId: "acc-u",
      adapterId: "hyperliquid",
      status: "connected",
      latencyMs: 10,
      equityUsd: 300,
      availableUsd: 300,
      pnlUsd: 0,
      currency: "USD",
      positions: [],
      error: null,
      source: "ws",
      degraded: false,
      walletKey: null,
      ts: 1000,
    };
    const updSpy = vi.spyOn(api, "updateAccount").mockResolvedValue(makeAccount("acc-u"));
    const listSpy = vi.spyOn(api, "listAccounts").mockResolvedValue([makeAccount("acc-u")]);
    const vaultSpy = vi.spyOn(api, "getVaultStatus").mockResolvedValue(null);
    const liveSpy = vi.spyOn(api, "listAccountLive").mockResolvedValue([accLive]);
    const connSpy = vi.spyOn(api, "connectAccount").mockRejectedValue(new Error("skip"));
    const removeSpy = vi.spyOn(useLiveStore.getState(), "removeLive");
    try {
      useLiveStore.setState({ live: { "acc-u": accLive } });

      // Metadata-only update (credentials === null): must NOT call removeLive
      await useAccountStore.getState().update("acc-u", "New Label", "hyperliquid", null);
      expect(removeSpy).not.toHaveBeenCalled();

      // Credential update: MUST call removeLive(id) before fetchAll
      liveSpy.mockResolvedValueOnce([]);
      await useAccountStore.getState().update("acc-u", "New Label", "hyperliquid", { apiKey: "k" });
      expect(removeSpy).toHaveBeenCalledWith("acc-u");
    } finally {
      updSpy.mockRestore();
      listSpy.mockRestore();
      vaultSpy.mockRestore();
      liveSpy.mockRestore();
      connSpy.mockRestore();
      removeSpy.mockRestore();
    }
  });

  it("disconnecting an account already live on boot stays disconnected across subsequent autoConnect calls", async () => {
    const accId = "acc-live-on-boot";
    const bootLive: AccountLive = {
      accountId: accId,
      adapterId: "hyperliquid",
      status: "connected",
      latencyMs: 10,
      equityUsd: 400,
      availableUsd: 400,
      pnlUsd: 0,
      currency: "USD",
      positions: [],
      error: null,
      source: "ws",
      degraded: false,
      walletKey: null,
      ts: 1000,
    };
    const listSpy = vi.spyOn(api, "listAccounts").mockResolvedValue([makeAccount(accId)]);
    const vaultSpy = vi.spyOn(api, "getVaultStatus").mockResolvedValue(null);
    const liveSpy = vi.spyOn(api, "listAccountLive").mockResolvedValue([bootLive]);
    const disconnSpy = vi.spyOn(api, "disconnectAccount").mockResolvedValue(undefined);
    const connSpy = vi.spyOn(api, "connectAccount").mockResolvedValue(bootLive);
    try {
      // 1) Initial fetchAll hydrates the account as already live (autoConnect marks it tried)
      await useAccountStore.getState().fetchAll();
      expect(useLiveStore.getState().live[accId]).toBeDefined();
      expect(connSpy).not.toHaveBeenCalled();

      // 2) User manually disconnects the account
      const ok = await useAccountStore.getState().disconnect(accId);
      expect(ok).toBe(true);
      expect(disconnSpy).toHaveBeenCalledWith(accId);
      expect(useLiveStore.getState().live[accId]).toBeUndefined();

      // 3) Subsequent fetchAll/autoConnect sees the account offline — must NOT auto-reconnect
      liveSpy.mockResolvedValueOnce([]);
      await useAccountStore.getState().fetchAll();
      expect(connSpy).not.toHaveBeenCalled();
    } finally {
      listSpy.mockRestore();
      vaultSpy.mockRestore();
      liveSpy.mockRestore();
      disconnSpy.mockRestore();
      connSpy.mockRestore();
    }
  });

  it("setLive drops stale frames after removeLive without resurrecting, while force=true clears tombstone", () => {
    vi.useFakeTimers();
    const accId = "acc-tomb";
    const mkLive = (ts: number, eq: number): AccountLive => ({
      accountId: accId,
      adapterId: "hyperliquid",
      status: "connected",
      latencyMs: 10,
      equityUsd: eq,
      availableUsd: eq,
      pnlUsd: 0,
      currency: "USD",
      positions: [],
      error: null,
      source: "ws",
      degraded: false,
      walletKey: null,
      ts,
    });
    try {
      vi.setSystemTime(10_000);
      useLiveStore.setState({ live: { [accId]: mkLive(9_000, 100) }, removedAt: {} });
      useLiveStore.getState().removeLive(accId);
      const tomb = useLiveStore.getState().removedAt[accId];
      expect(tomb).toBe(10_000);
      expect(useLiveStore.getState().live[accId]).toBeUndefined();

      // Stale frames (ts <= tomb and ts <= 0) must be dropped without clearing tombstone
      useLiveStore.getState().setLive(mkLive(9_500, 200));
      useLiveStore.getState().setLive(mkLive(10_000, 250));
      useLiveStore.getState().setLive(mkLive(0, 300));
      vi.advanceTimersByTime(150);
      expect(useLiveStore.getState().live[accId]).toBeUndefined();
      expect(useLiveStore.getState().removedAt[accId]).toBe(10_000);

      // Explicit reconnect (force = true) clears tombstone even within the same millisecond
      useLiveStore.getState().setLive(mkLive(10_000, 500), true);
      expect(useLiveStore.getState().removedAt[accId]).toBeUndefined();
      vi.advanceTimersByTime(150);
      expect(useLiveStore.getState().live[accId]?.equityUsd).toBe(500);
    } finally {
      vi.useRealTimers();
    }
  });
});
