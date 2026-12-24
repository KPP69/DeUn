import type { StrategyPairView, StrategyView } from "../../lib/types";
import { describe, expect, it } from "vitest";
import fc from "fast-check";
import {
  closePrice,
  deriveVisiblePositions,
  fetchOpenOrdersSafe,
  isActiveOrderStatus,
  originLabel,
  mergeRestOpenOrders,
  orderMapKey,
  shouldApplyRestFills,
  validateProtect,
  type PositionRow,
  buildStrategyByLegMap,
} from "../useTradingData";
import { shouldAcceptOrderUpdate } from "../../store/useLiveStore";
import type { AccountLive, OrderBook, OrderInfo, OrderStatus } from "../../lib/types";

const ACTIVE_STATUSES: readonly OrderStatus[] = [
  "pending",
  "submitted",
  "open",
  "partially_filled",
];

const TERMINAL_STATUSES: readonly OrderStatus[] = [
  "filled",
  "canceled",
  "failed",
  "rejected",
];

function makeOrder(
  overrides: Partial<OrderInfo> & Pick<OrderInfo, "clientOrderId" | "orderId" | "status" | "updatedAt">,
): OrderInfo {
  return {
    exchangeId: "hl",
    accountId: "acc-1",
    symbol: "BTC",
    side: "buy",
    orderType: "limit",
    price: 50_000,
    quantity: 1,
    filledQuantity: 0,
    remainingQuantity: 1,
    averageFillPrice: null,
    error: null,
    triggerPx: null,
    tpsl: null,
    reduceOnly: false,
    isPositionTpsl: false,
    origin: "manual",
    createdAt: 1_000,
    ...overrides,
  };
}

describe("useTradingData pure helper property tests", () => {
  it("validateProtect enforces long (tp > mark > sl) and short (tp < mark < sl)", () => {
    fc.assert(
      fc.property(
        fc.constantFrom("long", "short"),
        fc.double({ min: 1, max: 100_000, noNaN: true, noDefaultInfinity: true }),
        fc.double({ min: 0.01, max: 200_000, noNaN: true, noDefaultInfinity: true }),
        fc.double({ min: 0.01, max: 200_000, noNaN: true, noDefaultInfinity: true }),
        (side, mark, tp, sl) => {
          const errs = validateProtect(side, mark, String(tp), String(sl));
          if (side === "long") {
            expect(errs.tp == null).toBe(tp > mark);
            expect(errs.sl == null).toBe(sl < mark);
          } else {
            expect(errs.tp == null).toBe(tp < mark);
            expect(errs.sl == null).toBe(sl > mark);
          }
        },
      ),
    );
  });

  it("P0-3b: validateProtect rejects non-finite inputs (Infinity, -Infinity, 1e309, NaN)", () => {
    for (const side of ["long", "short"] as const) {
      for (const bad of ["Infinity", "-Infinity", "+Infinity", "1e309", "NaN"]) {
        const tpErr = validateProtect(side, 50_000, bad, "");
        expect(tpErr.tp, `side=${side} tp=${bad}`).toBeTruthy();
        const slErr = validateProtect(side, 50_000, "", bad);
        expect(slErr.sl, `side=${side} sl=${bad}`).toBeTruthy();
      }
    }
  });

  it("closePrice gives 20 bps passive-crossing margin (long <= bestBid, short >= bestAsk)", () => {
    fc.assert(
      fc.property(
        fc.constantFrom("long", "short"),
        fc.double({ min: 1, max: 100_000, noNaN: true, noDefaultInfinity: true }),
        fc.double({ min: 0.001, max: 100, noNaN: true, noDefaultInfinity: true }),
        (side, bid, spread) => {
          const ask = bid + spread;
          const pos: PositionRow = {
            accountId: "a1",
            adapterId: "hl",
            symbol: "BTC",
            side,
            qty: 1,
            entryPrice: bid,
            markPrice: bid,
            unrealizedPnl: 0,
            currency: "USD",
          };
          const book: OrderBook = {
            adapterId: "hl",
            symbol: "BTC",
            bids: [[bid, 10]],
            asks: [[ask, 10]],
            ts: Date.now(),
          };
          const px = closePrice(pos, book);
          expect(px).not.toBeNull();
          if (side === "long") expect(px!).toBeLessThan(bid);
          else expect(px!).toBeGreaterThan(ask);
        },
      ),
    );
  });

  it("mergeRestOpenOrders never resurrects an order that transitioned to terminal via WS after pollStartedAt", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 10_000, max: 1_000_000 }),
        fc.integer({ min: 0, max: 10_000 }),
        fc.integer({ min: 1, max: 1_000_000 }),
        fc.constantFrom(...ACTIVE_STATUSES),
        fc.constantFrom(...TERMINAL_STATUSES),
        fc.boolean(),
        (pollStartedAt, deltaAfterPoll, restUpdatedAt, restStatus, terminalStatus, keyByClientId) => {
          const cid = "cid-race-1";
          const oid = "oid-race-1";
          const terminalAt = pollStartedAt + deltaAfterPoll;

          const staleRestOrder = makeOrder({
            clientOrderId: cid,
            orderId: oid,
            status: restStatus,
            updatedAt: restUpdatedAt,
          });
          const wsTerminalOrder = makeOrder({
            clientOrderId: cid,
            orderId: oid,
            status: terminalStatus,
            updatedAt: terminalAt,
          });

          const key = orderMapKey("acc-1", keyByClientId ? cid : oid);
          const wsTerminalAt = new Map<string, number>([[key, terminalAt]]);
          const wsLatestByKey = new Map<string, OrderInfo>([[key, wsTerminalOrder]]);

          const merged = mergeRestOpenOrders(
            [],
            [staleRestOrder],
            wsTerminalAt,
            wsLatestByKey,
            pollStartedAt,
          );
          expect(merged).toHaveLength(0);
        },
      ),
    );
  });

  it("P0-3b: mergeRestOpenOrders scopes wsTerminalAt and wsLatestByKey by accountId so identical sequential orderIds across accounts never collide", () => {
    const sharedOid = "1001";
    const pollStartedAt = 20_000;
    const acc1Terminal = makeOrder({
      accountId: "acc-1",
      clientOrderId: "cid-a1",
      orderId: sharedOid,
      status: "filled",
      updatedAt: 25_000,
    });
    const acc2Open = makeOrder({
      accountId: "acc-2",
      clientOrderId: "cid-a2",
      orderId: sharedOid,
      status: "open",
      updatedAt: 19_000,
    });

    const wsTerminalAt = new Map<string, number>([
      [orderMapKey("acc-1", sharedOid), 25_000],
      [orderMapKey("acc-1", "cid-a1"), 25_000],
    ]);
    const wsLatestByKey = new Map<string, OrderInfo>([
      [orderMapKey("acc-1", sharedOid), acc1Terminal],
      [orderMapKey("acc-1", "cid-a1"), acc1Terminal],
    ]);

    const merged = mergeRestOpenOrders(
      [],
      [acc2Open],
      wsTerminalAt,
      wsLatestByKey,
      pollStartedAt,
    );
    expect(merged).toHaveLength(1);
    expect(merged[0].accountId).toBe("acc-2");
    expect(merged[0].orderId).toBe(sharedOid);
  });

  it("P0-3b: fetchOpenOrdersSafe isolates per-account HTTP 429 failures and mergeRestOpenOrders preserves prior open orders for failed accounts", async () => {
    const acc1PrevOrder = makeOrder({
      accountId: "acc-1",
      clientOrderId: "cid-1",
      orderId: "oid-1",
      status: "open",
      updatedAt: 10_000,
    });
    const acc2FreshOrder = makeOrder({
      accountId: "acc-2",
      clientOrderId: "cid-2",
      orderId: "oid-2",
      status: "open",
      updatedAt: 20_000,
    });

    const { open, failedAccountIds } = await fetchOpenOrdersSafe(
      ["acc-1", "acc-2"],
      async (id) => {
        if (id === "acc-1") throw new Error("HTTP 429 Too Many Requests");
        return [acc2FreshOrder];
      },
    );

    expect(open).toEqual([acc2FreshOrder]);
    expect(failedAccountIds.has("acc-1")).toBe(true);
    expect(failedAccountIds.has("acc-2")).toBe(false);

    const merged = mergeRestOpenOrders(
      [acc1PrevOrder],
      open,
      new Map(),
      new Map(),
      21_000,
      failedAccountIds,
    );
    expect(merged).toHaveLength(2);
    expect(merged.some((o) => o.accountId === "acc-1" && o.orderId === "oid-1")).toBe(true);
    expect(merged.some((o) => o.accountId === "acc-2" && o.orderId === "oid-2")).toBe(true);
  });

  it("mergeRestOpenOrders never overwrites an open order with an older updatedAt than live WS state", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 10_000, max: 1_000_000 }),
        fc.integer({ min: 1, max: 50_000 }),
        fc.constantFrom(...ACTIVE_STATUSES),
        fc.constantFrom(...ACTIVE_STATUSES),
        fc.double({ min: 0.01, max: 0.99, noNaN: true, noDefaultInfinity: true }),
        (restUpdatedAt, newerDelta, restStatus, wsStatus, wsFilledQty) => {
          const wsUpdatedAt = restUpdatedAt + newerDelta;
          const cid = "cid-open-1";
          const oid = "oid-open-1";

          const staleRestOrder = makeOrder({
            clientOrderId: cid,
            orderId: oid,
            status: restStatus,
            filledQuantity: 0,
            remainingQuantity: 1,
            updatedAt: restUpdatedAt,
          });
          const newerWsOrder = makeOrder({
            clientOrderId: cid,
            orderId: oid,
            status: wsStatus,
            filledQuantity: wsFilledQty,
            remainingQuantity: 1 - wsFilledQty,
            updatedAt: wsUpdatedAt,
          });

          const wsLatestByKey = new Map<string, OrderInfo>([[orderMapKey("acc-1", cid), newerWsOrder]]);
          const merged = mergeRestOpenOrders(
            [newerWsOrder],
            [staleRestOrder],
            new Map(),
            wsLatestByKey,
            restUpdatedAt,
          );

          expect(merged).toHaveLength(1);
          expect(merged[0].updatedAt).toBe(wsUpdatedAt);
          expect(merged[0].status).toBe(wsStatus);
          expect(merged[0].filledQuantity).toBe(wsFilledQty);
        },
      ),
    );
  });

  it("mergeRestOpenOrders preserves fresh REST orders not contradicted by newer WS updates", () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 10_000, max: 1_000_000 }),
        fc.array(
          fc.record({
            id: fc.integer({ min: 1, max: 500 }),
            status: fc.constantFrom(...ACTIVE_STATUSES),
            updatedAt: fc.integer({ min: 10_000, max: 1_000_000 }),
            hasOlderWs: fc.boolean(),
          }),
          { minLength: 1, maxLength: 10 },
        ),
        (pollStartedAt, specs) => {
          // Deduplicate IDs so each REST order is distinct
          const seen = new Set<number>();
          const uniqueSpecs = specs.filter((s) => {
            if (seen.has(s.id)) return false;
            seen.add(s.id);
            return true;
          });

          const restOpen: OrderInfo[] = [];
          const wsLatestByKey = new Map<string, OrderInfo>();

          for (const s of uniqueSpecs) {
            const cid = `cid-${s.id}`;
            const oid = `oid-${s.id}`;
            const restOrder = makeOrder({
              clientOrderId: cid,
              orderId: oid,
              status: s.status,
              updatedAt: s.updatedAt,
            });
            restOpen.push(restOrder);

            if (s.hasOlderWs) {
              const olderWs = makeOrder({
                clientOrderId: cid,
                orderId: oid,
                status: "pending",
                updatedAt: s.updatedAt - 1,
              });
              wsLatestByKey.set(orderMapKey("acc-1", cid), olderWs);
            }
          }

          const merged = mergeRestOpenOrders(
            [],
            restOpen,
            new Map(),
            wsLatestByKey,
            pollStartedAt,
          );

          expect(merged).toHaveLength(restOpen.length);
          for (const expected of restOpen) {
            const found = merged.find((o) => o.clientOrderId === expected.clientOrderId);
            expect(found).toBeDefined();
            expect(found!.updatedAt).toBe(expected.updatedAt);
            expect(found!.status).toBe(expected.status);
          }
        },
      ),
    );
  });

  it("validateProtect guards mark <= 0 and non-finite mark while still allowing empty clear", () => {
    for (const badMark of [0, -1, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]) {
      expect(validateProtect("long", badMark, "", "")).toEqual({});
      expect(validateProtect("short", badMark, "   ", "")).toEqual({});
      const tpOnly = validateProtect("long", badMark, "100", "");
      expect(tpOnly.tp).toBeTruthy();
      expect(tpOnly.sl).toBeUndefined();
      const slOnly = validateProtect("short", badMark, "", "90");
      expect(slOnly.sl).toBeTruthy();
      expect(slOnly.tp).toBeUndefined();
    }
  });

  it("deriveVisiblePositions filters out positions belonging to unknown/deleted account IDs", () => {
    const mkLive = (accountId: string, symbol: string): AccountLive => ({
      accountId,
      adapterId: "hyperliquid",
      status: "connected",
      latencyMs: 10,
      equityUsd: 1000,
      availableUsd: 800,
      pnlUsd: 0,
      currency: "USD",
      positions: [
        { symbol, side: "long", qty: 1, entryPrice: 100, markPrice: 105, unrealizedPnl: 5 },
      ],
      error: null,
      source: "ws",
      degraded: false,
      walletKey: null,
      ts: 1000,
    });
    const live = {
      "acc-known": mkLive("acc-known", "BTC"),
      "acc-deleted": mkLive("acc-deleted", "ETH"),
    };
    const visible = deriveVisiblePositions(live, [{ id: "acc-known" }]);
    expect(visible).toHaveLength(1);
    expect(visible[0].accountId).toBe("acc-known");
    expect(visible[0].symbol).toBe("BTC");
    expect(deriveVisiblePositions(live, [])).toEqual([]);
  });

  it("originLabel maps protect:* and rescue:* prefixes to Chinese labels", () => {
    expect(originLabel("protect:abcdef123456")).toBe("保护 abcdef12");
    expect(originLabel("rescue:123456789abc")).toBe("救援 12345678");
  });

  it("shouldAcceptOrderUpdate prevents same-ms or stale non-terminal REST record from overwriting a terminal WS record", () => {
    const wsTerminal = makeOrder({
      clientOrderId: "cid-term-1",
      orderId: "oid-term-1",
      status: "filled",
      filledQuantity: 1,
      remainingQuantity: 0,
      updatedAt: 50_000,
    });
    const sameMsNonTerminal = makeOrder({
      clientOrderId: "cid-term-1",
      orderId: "oid-term-1",
      status: "open",
      updatedAt: 50_000,
    });
    const olderNonTerminal = makeOrder({
      clientOrderId: "cid-term-1",
      orderId: "oid-term-1",
      status: "partially_filled",
      updatedAt: 49_999,
    });
    const newerNonTerminal = makeOrder({
      clientOrderId: "cid-term-1",
      orderId: "oid-term-1",
      status: "open",
      updatedAt: 50_001,
    });
    const olderTerminalToTerminal = makeOrder({
      clientOrderId: "cid-term-1",
      orderId: "oid-term-1",
      status: "canceled",
      updatedAt: 49_999,
    });
    const newerTerminal = makeOrder({
      clientOrderId: "cid-term-1",
      orderId: "oid-term-1",
      status: "filled",
      filledQuantity: 1,
      remainingQuantity: 0,
      updatedAt: 50_001,
    });

    expect(shouldAcceptOrderUpdate(wsTerminal, sameMsNonTerminal)).toBe(false);
    expect(shouldAcceptOrderUpdate(wsTerminal, olderNonTerminal)).toBe(false);
    expect(shouldAcceptOrderUpdate(wsTerminal, newerNonTerminal)).toBe(false);
    expect(shouldAcceptOrderUpdate(wsTerminal, olderTerminalToTerminal)).toBe(false);
    expect(shouldAcceptOrderUpdate(wsTerminal, newerTerminal)).toBe(true);
    expect(shouldAcceptOrderUpdate(olderNonTerminal, wsTerminal)).toBe(true);
  });

  it("isActiveOrderStatus includes unresolved alongside open active statuses", () => {
    expect(isActiveOrderStatus("unresolved")).toBe(true);
    expect(isActiveOrderStatus("pending")).toBe(true);
    expect(isActiveOrderStatus("submitted")).toBe(true);
    expect(isActiveOrderStatus("open")).toBe(true);
    expect(isActiveOrderStatus("partially_filled")).toBe(true);
    expect(isActiveOrderStatus("filled")).toBe(false);
    expect(isActiveOrderStatus("canceled")).toBe(false);
    expect(isActiveOrderStatus("failed")).toBe(false);
    expect(isActiveOrderStatus("rejected")).toBe(false);
    expect(isActiveOrderStatus("expired")).toBe(false);
  });

  it("mergeRestOpenOrders keeps WS open order using local wsSeenAt even when exchange updatedAt lags pollStartedAt", () => {
    const pollStartedAt = 100_000;
    const skewedExchangeUpdatedAt = 95_000;
    const wsOrder = makeOrder({
      clientOrderId: "cid-skew",
      orderId: "oid-skew",
      status: "open",
      updatedAt: skewedExchangeUpdatedAt,
    });
    const key = orderMapKey("acc-1", "cid-skew");
    const merged = mergeRestOpenOrders(
      [wsOrder],
      [],
      new Map(),
      new Map([[key, wsOrder]]),
      pollStartedAt,
      undefined,
      new Map([[key, pollStartedAt + 50]]),
    );
    expect(merged).toHaveLength(1);
    expect(merged[0].clientOrderId).toBe("cid-skew");
  });

  it("shouldApplyRestFills rejects a slower REST poll started before a WS fill trigger", () => {
    const pollStartedAt = 100_000;
    const wsFillTriggeredAt = 100_250;

    expect(shouldApplyRestFills(pollStartedAt, 0)).toBe(true);
    expect(shouldApplyRestFills(pollStartedAt, wsFillTriggeredAt)).toBe(false);
    expect(shouldApplyRestFills(wsFillTriggeredAt, wsFillTriggeredAt)).toBe(true);
    expect(shouldApplyRestFills(wsFillTriggeredAt + 1, wsFillTriggeredAt)).toBe(true);
  });
});

describe("buildStrategyByLegMap ownership priority (P0-8)", () => {
  const makeStrat = (
    id: string,
    kind: "spread" | "rotation",
    enabled: boolean,
    statusPhase: string,
    symbol: string,
    mode: "manual" | "auto" = "manual",
  ): StrategyView =>
    ({
      id,
      pairId: "pair-1",
      kind,
      mode,
      activeSymbol: mode === "auto" ? symbol : null,
      legA: { accountId: "acc-a", exchangeId: "hyperliquid", symbol },
      legB: { accountId: "acc-b", exchangeId: "entropy", symbol },
      params: {} as StrategyView["params"],
      enabled,
      recordOnly: false,
      createdAt: 1,
      lastEvalMs: null,
      lastError: null,
      statusPhase,
      statusNote: null,
      ordersPlaced: 0,
    }) as StrategyView;

  it("prop: always resolves active lease owner ahead of any sibling regardless of array order or enabled flag", () => {
    fc.assert(
      fc.property(
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        fc.constantFrom("idle", "monitoring", "holding", "rescuing", "paused"),
        fc.constantFrom("idle", "monitoring", "holding", "rescuing", "paused"),
        (ownerFirst, ownerEnabled, siblingEnabled, ownerPhase, siblingPhase) => {
          const owner = makeStrat("strat-rot", "rotation", ownerEnabled, ownerPhase, "BTC", "auto");
          const sibling = makeStrat("strat-spread", "spread", siblingEnabled, siblingPhase, "BTC", "manual");
          const pair: StrategyPairView = {
            id: "pair-1",
            legA: { accountId: "acc-a", exchangeId: "hyperliquid", symbol: "" },
            legB: { accountId: "acc-b", exchangeId: "entropy", symbol: "" },
            masterEnabled: true,
            createdAt: 1,
            leaseOwnerStrategyId: owner.id,
            leaseOwnerKind: owner.kind,
            leaseSymbol: "BTC",
            strategies: ownerFirst ? [owner, sibling] : [sibling, owner],
          };
          const map = buildStrategyByLegMap([pair]);
          expect(map.get("acc-a:btc")?.id).toBe(owner.id);
          expect(map.get("acc-b:btc")?.id).toBe(owner.id);
        },
      ),
    );
  });
});
