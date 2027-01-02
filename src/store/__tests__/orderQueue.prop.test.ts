import { describe, it, expect } from "vitest";
import fc from "fast-check";
import { MAX_ORDER_QUEUE, sameOrder, useLiveStore, clearTerminalTombstones } from "../useLiveStore";
import { applyOrderUpdates } from "../../hooks/useTradingData";
import type { OrderInfo, OrderStatus } from "../../lib/types";

function mkOrder(overrides: Partial<OrderInfo> = {}): OrderInfo {
  return {
    orderId: "",
    clientOrderId: "0x01",
    exchangeId: "hyperliquid",
    accountId: "acc-1",
    symbol: "BTC",
    side: "buy",
    orderType: "ioc",
    status: "submitted",
    price: 90000,
    quantity: 0.1,
    filledQuantity: 0,
    remainingQuantity: 0.1,
    averageFillPrice: null,
    triggerPx: null,
    tpsl: null,
    reduceOnly: false,
    isPositionTpsl: false,
    error: null,
    origin: "strategy:s1",
    createdAt: 1000,
    updatedAt: 1000,
    ...overrides,
  };
}

describe("useLiveStore order update queue & H16/H17/P11 reducer", () => {
  it("preserves every distinct back-to-back order://update in FIFO order up to cap", () => {
    fc.assert(
      fc.property(
        fc.uniqueArray(fc.uuid(), { minLength: 1, maxLength: 30 }),
        fc.array(
          fc.constantFrom<OrderStatus>("open", "filled", "canceled", "partially_filled"),
          { minLength: 30, maxLength: 30 },
        ),
        (ids, statuses) => {
          useLiveStore.getState().drainOrderUpdates();
          useLiveStore.getState().consumeOrderFillFlag();
          ids.forEach((id, i) => {
            const st = statuses[i];
            useLiveStore.getState().pushOrderUpdate(
              mkOrder({
                orderId: id,
                clientOrderId: id,
                status: st,
                filledQuantity: st === "filled" ? 0.1 : 0,
                remainingQuantity: st === "filled" ? 0 : 0.1,
                averageFillPrice: 90000,
              }),
            );
          });
          const drained = useLiveStore.getState().drainOrderUpdates();
          expect(drained.length).toBe(ids.length);
          expect(drained.map((d) => d.orderId)).toEqual(ids);
          expect(useLiveStore.getState().drainOrderUpdates().length).toBe(0);
        },
      ),
      { numRuns: 50 },
    );
  });

  it("H16: dual-key applyOrderUpdates leaves zero duplicate rows or ghost open orders when orderId arrives", () => {
    fc.assert(
      fc.property(
        fc.uniqueArray(fc.uuid(), { minLength: 1, maxLength: 20 }),
        fc.array(
          fc.constantFrom<OrderStatus>("filled", "canceled", "expired", "rejected"),
          { minLength: 20, maxLength: 20 },
        ),
        (cloids, terminalStatuses) => {
          // Phase 1: initial `submitted` events with empty `orderId: ""`
          const initialBatch = cloids.map((c) =>
            mkOrder({ clientOrderId: c, orderId: "", status: "submitted" }),
          );
          let state = applyOrderUpdates([], [], initialBatch);
          expect(state.records.length).toBe(cloids.length);
          expect(state.openOrders.length).toBe(cloids.length);

          // Phase 2: venue assigns `orderId` and transitions to terminal status
          const terminalBatch = cloids.map((c, i) =>
            mkOrder({
              clientOrderId: c,
              orderId: `oid-${i}`,
              status: terminalStatuses[i],
              filledQuantity: terminalStatuses[i] === "filled" ? 0.1 : 0,
              remainingQuantity: 0,
            }),
          );
          state = applyOrderUpdates(state.records, state.openOrders, terminalBatch);
          expect(state.records.length).toBe(cloids.length);
          expect(state.openOrders.length).toBe(0);
        },
      ),
      { numRuns: 50 },
    );
  });

  it("P0-3b: pushOrderUpdate & applyOrderUpdates enforce terminal-status and updatedAt monotonicity", () => {
    fc.assert(
      fc.property(
        fc.constantFrom<OrderStatus>("filled", "canceled", "rejected", "expired", "failed"),
        fc.constantFrom<OrderStatus>("pending", "submitted", "open", "partially_filled"),
        fc.integer({ min: 1000, max: 100_000 }),
        fc.integer({ min: -500, max: 500 }),
        (termStatus, activeStatus, termTs, delta) => {
          const terminalOrder = mkOrder({
            clientOrderId: "cid-mono",
            orderId: "oid-mono",
            status: termStatus,
            updatedAt: termTs,
          });
          const lateActiveOrder = mkOrder({
            clientOrderId: "cid-mono",
            orderId: "oid-mono",
            status: activeStatus,
            updatedAt: Math.max(1, termTs + delta),
          });

          // 1) pushOrderUpdate must never overwrite terminal with non-terminal
          useLiveStore.getState().drainOrderUpdates();
          useLiveStore.getState().pushOrderUpdate(terminalOrder);
          useLiveStore.getState().pushOrderUpdate(lateActiveOrder);
          const drained = useLiveStore.getState().drainOrderUpdates();
          expect(drained).toHaveLength(1);
          expect(drained[0].status).toBe(termStatus);

          // 2) applyOrderUpdates must never overwrite terminal record or resurrect into openOrders
          const s1 = applyOrderUpdates([], [], [terminalOrder]);
          expect(s1.records).toHaveLength(1);
          expect(s1.openOrders).toHaveLength(0);

          const s2 = applyOrderUpdates(s1.records, s1.openOrders, [lateActiveOrder]);
          expect(s2.records).toHaveLength(1);
          expect(s2.records[0].status).toBe(termStatus);
          expect(s2.openOrders).toHaveLength(0);
        },
      ),
      { numRuns: 50 },
    );

    // 3) Older updatedAt non-terminal must not overwrite newer non-terminal
    const newerOpen = mkOrder({
      clientOrderId: "cid-ts",
      orderId: "oid-ts",
      status: "partially_filled",
      filledQuantity: 0.05,
      updatedAt: 5000,
    });
    const olderSubmitted = mkOrder({
      clientOrderId: "cid-ts",
      orderId: "oid-ts",
      status: "submitted",
      filledQuantity: 0,
      updatedAt: 4000,
    });

    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().pushOrderUpdate(newerOpen);
    useLiveStore.getState().pushOrderUpdate(olderSubmitted);
    const drainedTs = useLiveStore.getState().drainOrderUpdates();
    expect(drainedTs).toHaveLength(1);
    expect(drainedTs[0].status).toBe("partially_filled");
    expect(drainedTs[0].updatedAt).toBe(5000);

    const applied = applyOrderUpdates([newerOpen], [newerOpen], [olderSubmitted]);
    expect(applied.records[0].status).toBe("partially_filled");
    expect(applied.openOrders[0].status).toBe("partially_filled");
  });

  it("H17/P11: queue stays bounded at MAX_ORDER_QUEUE and preserves sawFill flag across overflow", () => {
    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().consumeOrderFillFlag();
    // First event is a fill; then push MAX_ORDER_QUEUE + 50 terminal orders so eviction falls back to oldest terminal.
    useLiveStore
      .getState()
      .pushOrderUpdate(mkOrder({ clientOrderId: "fill-0", orderId: "f-0", status: "filled" }));
    for (let i = 0; i < MAX_ORDER_QUEUE + 50; i++) {
      useLiveStore
        .getState()
        .pushOrderUpdate(mkOrder({ clientOrderId: `c-${i}`, orderId: `o-${i}`, status: "canceled" }));
    }
    const drained = useLiveStore.getState().drainOrderUpdates();
    expect(drained.length).toBe(MAX_ORDER_QUEUE);
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(true);
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(false);
  });

  it("P0-16: isolates identical numeric orderId across distinct accounts and sets sawFill only when partial-fill canceled/expired IOC is evicted", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 1_000_000 }).map(String),
        fc.constantFrom<OrderStatus>("canceled", "expired"),
        fc.double({ min: 0.001, max: 10, noNaN: true, noDefaultInfinity: true }),
        (sharedOid, termStatus, partialQty) => {
          const a = mkOrder({
            accountId: "acc-1",
            clientOrderId: "c-1",
            orderId: sharedOid,
            status: "open",
          });
          const b = mkOrder({
            accountId: "acc-2",
            clientOrderId: "c-2",
            orderId: sharedOid,
            status: termStatus,
            filledQuantity: partialQty,
          });
          expect(sameOrder(a, b)).toBe(false);
          clearTerminalTombstones();
          useLiveStore.getState().drainOrderUpdates();
          useLiveStore.getState().consumeOrderFillFlag();
          useLiveStore.getState().pushOrderUpdate(a);
          useLiveStore.getState().pushOrderUpdate(b);
          expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(false);
          expect(useLiveStore.getState().drainOrderUpdates()).toHaveLength(2);

          // Evicting the partial-fill canceled/expired order (all-terminal queue fallback) sets sawFill.
          useLiveStore.getState().pushOrderUpdate(b);
          for (let i = 0; i < MAX_ORDER_QUEUE; i++) {
            useLiveStore.getState().pushOrderUpdate(
              mkOrder({
                accountId: "acc-2",
                clientOrderId: `evict-${i}`,
                orderId: `evict-oid-${i}`,
                status: "canceled",
              }),
            );
          }
          expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(true);
          expect(useLiveStore.getState().drainOrderUpdates()).toHaveLength(MAX_ORDER_QUEUE);
        },
      ),
      { numRuns: 50 },
    );
  });

  it("P0-14: hydrateLiveBatch updates live store synchronously so autoConnect sees connected accounts immediately", () => {
    useLiveStore.getState().removeLive("acc-sync-1");
    useLiveStore.getState().hydrateLiveBatch([
      {
        accountId: "acc-sync-1",
        adapterId: "hyperliquid",
        status: "connected",
        latencyMs: 12,
        equityUsd: 1000,
        availableUsd: 800,
        pnlUsd: 0,
        currency: "USDC",
        positions: [],
        source: "rest",
        degraded: false,
        error: null,
        walletKey: null,
        ts: Date.now(),
      },
    ]);
    expect(useLiveStore.getState().live["acc-sync-1"]?.status).toBe("connected");
    useLiveStore.getState().removeLive("acc-sync-1");
  });

  it("Wave 7E: deduplicates same order key in queue and moves latest update to tail", () => {
    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().consumeOrderFillFlag();

    useLiveStore.getState().pushOrderUpdate(
      mkOrder({ clientOrderId: "dup-a", orderId: "oa", status: "submitted", updatedAt: 1000 }),
    );
    useLiveStore.getState().pushOrderUpdate(
      mkOrder({ clientOrderId: "mid-b", orderId: "ob", status: "open", updatedAt: 1100 }),
    );
    useLiveStore.getState().pushOrderUpdate(
      mkOrder({ clientOrderId: "dup-a", orderId: "oa", status: "open", updatedAt: 1200 }),
    );

    const drained = useLiveStore.getState().drainOrderUpdates();
    expect(drained).toHaveLength(2);
    expect(drained.map((o) => o.clientOrderId)).toEqual(["mid-b", "dup-a"]);
    expect(drained[1].status).toBe("open");
    expect(drained[1].updatedAt).toBe(1200);
  });

  it("Wave 7E / Wave 3B: evicts oldest non-terminal orders first on overflow so fresh terminal updates are preserved", () => {
    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().consumeOrderFillFlag();

    const activeCount = 15;
    for (let i = 0; i < activeCount; i++) {
      useLiveStore.getState().pushOrderUpdate(
        mkOrder({
          clientOrderId: `active-${i}`,
          orderId: `oa-${i}`,
          status: "open",
          updatedAt: 1000 + i,
        }),
      );
    }
    for (let i = 0; i < MAX_ORDER_QUEUE + 20; i++) {
      useLiveStore.getState().pushOrderUpdate(
        mkOrder({
          clientOrderId: `term-${i}`,
          orderId: `ot-${i}`,
          status: "filled",
          filledQuantity: 0.1,
          remainingQuantity: 0,
          updatedAt: 2000 + i,
        }),
      );
    }

    const drained = useLiveStore.getState().drainOrderUpdates();
    expect(drained).toHaveLength(MAX_ORDER_QUEUE);

    // All non-terminal orders were evicted first; only the newest MAX_ORDER_QUEUE terminal orders remain.
    expect(drained.filter((o) => o.status === "open")).toHaveLength(0);
    const termIds = drained.filter((o) => o.status === "filled").map((o) => o.clientOrderId);
    expect(termIds).toHaveLength(MAX_ORDER_QUEUE);
    expect(termIds[0]).toBe("term-20");
    expect(termIds[termIds.length - 1]).toBe(`term-${MAX_ORDER_QUEUE + 19}`);
  });

  it("Wave 8F: sets orderUpdateSawFill only when a fill-bearing order is evicted under MAX_ORDER_QUEUE", () => {
    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().consumeOrderFillFlag();

    // Non-overflow fill push does not set sawFill.
    useLiveStore.getState().pushOrderUpdate(
      mkOrder({
        clientOrderId: "fill-no-overflow",
        orderId: "fno-1",
        status: "filled",
        filledQuantity: 0.1,
        remainingQuantity: 0,
      }),
    );
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(false);
    useLiveStore.getState().drainOrderUpdates();

    // Evicting a non-fill terminal order (filledQuantity === 0) does not set sawFill.
    useLiveStore.getState().pushOrderUpdate(
      mkOrder({
        clientOrderId: "cancel-empty",
        orderId: "ce-1",
        status: "canceled",
        filledQuantity: 0,
        remainingQuantity: 0,
      }),
    );
    for (let i = 0; i < MAX_ORDER_QUEUE; i++) {
      useLiveStore.getState().pushOrderUpdate(
        mkOrder({ clientOrderId: `nf-${i}`, orderId: `nfo-${i}`, status: "open" }),
      );
    }
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(false);
    useLiveStore.getState().drainOrderUpdates();

    // Evicting a partially_filled order sets sawFill.
    useLiveStore.getState().pushOrderUpdate(
      mkOrder({
        clientOrderId: "partial-evict",
        orderId: "pe-1",
        status: "partially_filled",
        filledQuantity: 0.05,
        remainingQuantity: 0.05,
      }),
    );
    for (let i = 0; i < MAX_ORDER_QUEUE; i++) {
      useLiveStore.getState().pushOrderUpdate(
        mkOrder({ clientOrderId: `pf-${i}`, orderId: `pfo-${i}`, status: "open" }),
      );
    }
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(true);
    expect(useLiveStore.getState().drainOrderUpdates()).toHaveLength(MAX_ORDER_QUEUE);
  });

  it("Wave 9D: sets orderUpdateSawFill when a queued partially_filled order is replaced by a canceled (filledQuantity: 0) update without overflow", () => {
    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().consumeOrderFillFlag();

    useLiveStore.getState().pushOrderUpdate(
      mkOrder({
        clientOrderId: "partial-replaced",
        orderId: "pr-1",
        status: "partially_filled",
        filledQuantity: 0.05,
        remainingQuantity: 0.05,
        updatedAt: 1000,
      }),
    );
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(false);

    useLiveStore.getState().pushOrderUpdate(
      mkOrder({
        clientOrderId: "partial-replaced",
        orderId: "pr-1",
        status: "canceled",
        filledQuantity: 0,
        remainingQuantity: 0,
        updatedAt: 1100,
      }),
    );

    const drained = useLiveStore.getState().drainOrderUpdates();
    expect(drained).toHaveLength(1);
    expect(drained[0].status).toBe("canceled");
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(true);
    expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(false);
  });

  it("Slice 9: sets orderUpdateSawFill when failed/rejected orders with filledQuantity > 0 are evicted", () => {
    for (const status of ["failed", "rejected"] as const) {
      useLiveStore.getState().drainOrderUpdates();
      useLiveStore.getState().consumeOrderFillFlag();

      // Zero filledQuantity must NOT trigger sawFill on eviction.
      useLiveStore.getState().pushOrderUpdate(
        mkOrder({
          clientOrderId: `${status}-empty`,
          orderId: `${status}-e1`,
          status,
          filledQuantity: 0,
          remainingQuantity: 0,
        }),
      );
      for (let i = 0; i < MAX_ORDER_QUEUE; i++) {
        useLiveStore.getState().pushOrderUpdate(
          mkOrder({ clientOrderId: `${status}-nf-${i}`, orderId: `${status}-nfo-${i}`, status: "open" }),
        );
      }
      expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(false);
      useLiveStore.getState().drainOrderUpdates();

      // Positive filledQuantity MUST trigger sawFill on eviction (all-terminal queue fallback).
      useLiveStore.getState().pushOrderUpdate(
        mkOrder({
          clientOrderId: `${status}-partial`,
          orderId: `${status}-p1`,
          status,
          filledQuantity: 0.02,
          remainingQuantity: 0.08,
        }),
      );
      for (let i = 0; i < MAX_ORDER_QUEUE; i++) {
        useLiveStore.getState().pushOrderUpdate(
          mkOrder({ clientOrderId: `${status}-pf-${i}`, orderId: `${status}-pfo-${i}`, status: "canceled" }),
        );
      }
      expect(useLiveStore.getState().consumeOrderFillFlag()).toBe(true);
      expect(useLiveStore.getState().drainOrderUpdates()).toHaveLength(MAX_ORDER_QUEUE);
    }
  });

  it("Wave 3B: >200-event burst preserves terminal tombstone and does not preferentially evict terminal orders", () => {
    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().consumeOrderFillFlag();

    const accountId = "acc-w3b";
    const canceledOrder = mkOrder({
      accountId,
      clientOrderId: "cid-w3b-cancel",
      orderId: "oid-w3b-cancel",
      status: "canceled",
      filledQuantity: 0,
      remainingQuantity: 0,
      updatedAt: 5000,
    });
    useLiveStore.getState().pushOrderUpdate(canceledOrder);

    // Phase 1: >200 non-terminal open orders must NOT evict the canceled terminal order.
    for (let i = 0; i < MAX_ORDER_QUEUE + 50; i++) {
      useLiveStore.getState().pushOrderUpdate(
        mkOrder({
          accountId,
          clientOrderId: `open-burst-${i}`,
          orderId: `oid-open-${i}`,
          status: "open",
          updatedAt: 6000 + i,
        }),
      );
    }
    const afterOpenBurst = useLiveStore.getState().drainOrderUpdates();
    expect(afterOpenBurst).toHaveLength(MAX_ORDER_QUEUE);
    expect(afterOpenBurst.some((o) => o.clientOrderId === "cid-w3b-cancel")).toBe(true);
    expect(useLiveStore.getState().getTerminalTombstoneAt(`${accountId}:cid-w3b-cancel`)).toBeGreaterThan(0);
    expect(useLiveStore.getState().getTerminalTombstoneAt(`${accountId}:oid-w3b-cancel`)).toBeGreaterThan(0);

    // Phase 2: >200 terminal orders evict the canceled order from the queue,
    // but its tombstone MUST still be preserved so REST openOrders cannot resurrect it.
    useLiveStore.getState().pushOrderUpdate(canceledOrder);
    for (let i = 0; i < MAX_ORDER_QUEUE + 50; i++) {
      useLiveStore.getState().pushOrderUpdate(
        mkOrder({
          accountId,
          clientOrderId: `term-burst-${i}`,
          orderId: `oid-term-${i}`,
          status: "rejected",
          filledQuantity: 0,
          remainingQuantity: 0,
          updatedAt: 7000 + i,
        }),
      );
    }
    const afterTermBurst = useLiveStore.getState().drainOrderUpdates();
    expect(afterTermBurst).toHaveLength(MAX_ORDER_QUEUE);
    expect(afterTermBurst.some((o) => o.clientOrderId === "cid-w3b-cancel")).toBe(false);
    expect(useLiveStore.getState().getTerminalTombstoneAt(`${accountId}:cid-w3b-cancel`)).toBeGreaterThan(0);
    expect(useLiveStore.getState().getTerminalTombstoneAt(`${accountId}:oid-w3b-cancel`)).toBeGreaterThan(0);
  });

  it("A4-2: pushOrderUpdate immediately rejects delayed non-terminal frame matching an unexpired terminal tombstone after drainOrderUpdates()", () => {
    useLiveStore.getState().drainOrderUpdates();
    useLiveStore.getState().consumeOrderFillFlag();

    const accountId = "acc-a4-2";
    const termOrder = mkOrder({
      accountId,
      clientOrderId: "cid-a4-2",
      orderId: "oid-a4-2",
      status: "canceled",
      filledQuantity: 0,
      remainingQuantity: 0,
      updatedAt: Date.now(),
    });
    useLiveStore.getState().pushOrderUpdate(termOrder);
    expect(useLiveStore.getState().drainOrderUpdates()).toHaveLength(1);

    const seqBefore = useLiveStore.getState().orderUpdateSeq;
    const delayedByClientId = mkOrder({
      accountId,
      clientOrderId: "cid-a4-2",
      orderId: "",
      status: "open",
      updatedAt: termOrder.updatedAt + 10,
    });
    const delayedByOrderId = mkOrder({
      accountId,
      clientOrderId: "cid-different",
      orderId: "oid-a4-2",
      status: "submitted",
      updatedAt: termOrder.updatedAt + 10,
    });
    useLiveStore.getState().pushOrderUpdate(delayedByClientId);
    useLiveStore.getState().pushOrderUpdate(delayedByOrderId);

    expect(useLiveStore.getState().orderUpdateSeq).toBe(seqBefore);
    expect(useLiveStore.getState().drainOrderUpdates()).toHaveLength(0);
  });
});
