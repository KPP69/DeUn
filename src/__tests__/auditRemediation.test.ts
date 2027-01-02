import closeConfirmSrc from "../components/trading/CloseConfirm.tsx?raw";
import { classifyCloseOutcome } from "../components/trading/CloseConfirm";
import { describe, expect, it, vi } from "vitest";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { readFileSync } from "node:fs";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { join } from "node:path";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { fileURLToPath } from "node:url";
import { dedupeLivePositions } from "../lib/positions";
import { applyOrderUpdates } from "../hooks/useTradingData";
import { validateSpreadForm } from "../components/strategy/spread/validate";
import { validateRotationForm } from "../components/strategy/rotation/validate";
import type { AccountLive, OrderInfo, StrategyView } from "../lib/types";

const repoRoot = fileURLToPath(new URL("../../", import.meta.url));
const readSrc = (rel: string): string => readFileSync(join(repoRoot, rel), "utf-8");

function mkOrder(idx: number, status: OrderInfo["status"] = "filled"): OrderInfo {
  return {
    orderId: `oid-${idx}`,
    clientOrderId: `cl-${idx}`,
    accountId: "acc-1",
    exchangeId: "hyperliquid",
    symbol: "BTC",
    side: "buy",
    orderType: "limit",
    quantity: 0.1,
    filledQuantity: status === "filled" ? 0.1 : 0,
    remainingQuantity: status === "filled" ? 0 : 0.1,
    price: 50000,
    averageFillPrice: status === "filled" ? 50000 : null,
    status,
    reduceOnly: false,
    tpsl: null,
    triggerPx: null,
    isPositionTpsl: false,
    origin: "manual",
    createdAt: 1_700_000_000_000 + idx,
    updatedAt: 1_700_000_000_000 + idx,
    error: null,
  };
}

describe("Wave 1-7 & Wave 6 frontend audit remediation regressions", () => {
  it("1. dedupeLivePositions deduplicates shared-wallet HL + Entropy positions by symbolPrefix and guards accounts=null", () => {
    const live: Record<string, AccountLive> = {
      "acc-hl": {
        accountId: "acc-hl",
        adapterId: "hyperliquid",
        walletKey: "0xAbCd",
        status: "connected",
        latencyMs: 30,
        equityUsd: 1000,
        availableUsd: 800,
        pnlUsd: 10,
        currency: "USDC",
        positions: [
          { symbol: "BTC", side: "long", qty: 1, entryPrice: 50000, markPrice: 50100, unrealizedPnl: 100 },
          { symbol: "io:NVDA", side: "long", qty: 2, entryPrice: 120, markPrice: 125, unrealizedPnl: 10 },
        ],
        source: "ws",
        degraded: false,
        error: null,
        ts: Date.now(),
      },
      "acc-ent": {
        accountId: "acc-ent",
        adapterId: "entropy",
        walletKey: "0xabcd",
        status: "connected",
        latencyMs: 35,
        equityUsd: 1000,
        availableUsd: 800,
        pnlUsd: 10,
        currency: "USDC",
        positions: [
          { symbol: "BTC", side: "long", qty: 1, entryPrice: 50000, markPrice: 50100, unrealizedPnl: 100 },
          { symbol: "io:NVDA", side: "long", qty: 2, entryPrice: 120, markPrice: 125, unrealizedPnl: 10 },
        ],
        source: "ws",
        degraded: false,
        error: null,
        ts: Date.now(),
      },
    };
    const schemas = [
      { id: "hyperliquid", symbolPrefix: "" },
      { id: "entropy", symbolPrefix: "io:" },
    ];
    const deduped = dedupeLivePositions(live, { accounts: null, schemas, pairs: null });
    expect(deduped).toHaveLength(2);
    const btc = deduped.find((p) => p.symbol === "BTC");
    const nvda = deduped.find((p) => p.symbol === "io:NVDA");
    expect(btc?.accountId).toBe("acc-hl");
    expect(nvda?.accountId).toBe("acc-ent");
  });

  it("2. applyOrderUpdates enforces 200-record cap and useTradingData skips setRecords off fills tab", () => {
    const initial = Array.from({ length: 198 }, (_, i) => mkOrder(i));
    const batch = Array.from({ length: 10 }, (_, i) => mkOrder(200 + i));
    const { records } = applyOrderUpdates(initial, [], batch);
    expect(records.length).toBe(200);

    const hookSrc = readSrc("src/hooks/useTradingData.ts");
    expect(hookSrc).toContain('if (activeSegmentRef.current === "fills")');
    expect(hookSrc).toContain("document.hidden");
    expect(hookSrc).toContain("visibilitychange");
  });

  it("3. PositionsSection decouples protection buttons from stale public book and wraps only close button in FreshnessBadge", () => {
    const posSrc = readSrc("src/components/trading/PositionsSection.tsx");
    expect(posSrc).toContain("React.memo(function PositionsSection");
    expect(posSrc).toContain("实时盘口未就绪，暂不可平仓");
    expect(posSrc).toContain("disabled={!canAct} onClick={() => onProtect(p)}>编辑保护");
    expect(posSrc).toContain("disabled={!canAct} onClick={() => onProtect(p)}>添加保护");
  });

  it("4. AccountPage shows em-dash for disconnected/error equity and tooltips for errors", () => {
    const accSrc = readSrc("src/pages/AccountPage.tsx");
    expect(accSrc).toContain('lv && lv.status === "connected" ? fmtUsd(lv.equityUsd)');
    expect(accSrc).toContain('lv?.error || (lv?.status === "connected" && lv.degraded)');
    const sysSrc = readSrc("src/pages/SystemPage.tsx");
    expect(sysSrc).toContain('<Tooltip content={v.error}>');
    expect(sysSrc).not.toContain("@tauri-apps/plugin-opener");
    expect(sysSrc).toContain('openDir("data")');
    expect(sysSrc).toContain('openDir("logs")');
  });

  it("5. validateSpreadForm allows saving existing manual symbol even when excluded from >500 bps ranked list, and rotation caps cooldownSeconds <= 86400", () => {
    const existing = {
      id: "s-manual",
      kind: "spread",
      mode: "manual",
      legA: { exchangeId: "hyperliquid", accountId: "a1", symbol: "PEPE" },
      legB: { exchangeId: "lighter", accountId: "b1", symbol: "PEPE" },
    } as unknown as StrategyView;

    const res = validateSpreadForm(
      {
        id: "s-manual",
        pairId: "p1",
        kind: "spread",
        mode: "manual",
        legA: { exchangeId: "hyperliquid", accountId: "a1", symbol: "PEPE" },
        legB: { exchangeId: "lighter", accountId: "b1", symbol: "PEPE" },
        params: {
          marginPerLegUsd: "100",
          leverageA: "0",
          leverageB: "0",
          midlineBps: "0",
          upperBps: "20",
          lowerBps: "20",
          persistSec: "3",
          takeFraction: "0.5",
          orderSliceFrac: "0.5",
          maxConsecutiveFailures: "3",
          feeBpsA: "3",
          feeBpsB: "3",
          inventoryScaleBps: "5",
          inventoryFloorFrac: "0",
          legSlippageBps: "0",
          hedgeSlippageBps: "20",
          cooldownSec: "10",
          maxPriceDiffBps: "500",
          autoPoolSize: "200",
          autoMinUpperBps: "0",
          autoMinLowerBps: "0",
        },
        enabled: true,
        recordOnly: false,
      },
      [{ baseSymbol: "BTC", spreadBps: 5, maxLeverage: 20, maxLeverageA: 20, maxLeverageB: 20 } as never],
      null,
      existing,
    );
    expect(res.ok).toBe(true);

    const rotRes = validateRotationForm({
      id: "r1",
      pairId: "p1",
      protectOrders: true,
      legA: { exchangeId: "hyperliquid", accountId: "a1", symbol: "" },
      legB: { exchangeId: "lighter", accountId: "b1", symbol: "" },
      params: {
        marginPerLegUsd: "100",
        autoPoolSize: "50",
        basisWindowHours: "4",
        minAprPct: "10",
        cooldownSeconds: "90000",
        minCorridorPct: "2",
        protectLiqBufferPct: "5",
        entryEdgeBps: "2",
        exitEdgeBps: "2",
        timingTimeoutMin: "30",
        orderSlippageBps: "10",
        tpBufferBps: "1",
        takeProfitMinUsd: "0",
      },
      enabled: false,
      recordOnly: false,
    });
    expect(rotRes.ok).toBe(false);
    if (!rotRes.ok) {
      expect(rotRes.errors.cooldownSeconds).toBeTruthy();
    }
  });

  it("5b. validateRotationForm rejects negative minAprPct", () => {
    const negAprRes = validateRotationForm({
      id: "r-neg-apr",
      pairId: "p1",
      protectOrders: true,
      legA: { exchangeId: "hyperliquid", accountId: "a1", symbol: "" },
      legB: { exchangeId: "lighter", accountId: "b1", symbol: "" },
      params: {
        marginPerLegUsd: "100",
        autoPoolSize: "50",
        basisWindowHours: "4",
        minAprPct: "-5",
        cooldownSeconds: "60",
        minCorridorPct: "2",
        protectLiqBufferPct: "5",
        entryEdgeBps: "2",
        exitEdgeBps: "2",
        timingTimeoutMin: "30",
        orderSlippageBps: "10",
        tpBufferBps: "1",
        takeProfitMinUsd: "0",
      },
      enabled: false,
      recordOnly: false,
    });
    expect(negAprRes.ok).toBe(false);
    if (!negAprRes.ok) {
      expect(negAprRes.errors.minAprPct).toBeTruthy();
    }
  });

  it("6. Modal ignores drag-release on backdrop and CloseConfirm passes Promise-returning confirm directly", () => {
    const modalSrc = readSrc("src/components/ui/Modal.tsx");
    expect(modalSrc).toContain("backdropMouseDownRef");
    expect(modalSrc).toContain("onMouseDown");

    const closeSrc = readSrc("src/components/trading/CloseConfirm.tsx");
    expect(closeSrc).toContain("onConfirm={confirm}");
    expect(closeSrc).not.toContain("onConfirm={() => void confirm()}");
  });

  it("7. PairSignalPanel tierBadge distinguishes pending entry from holding & StrategyRecordsSection handles 2-leg closes", async () => {
    const { tierBadge } = await import("../components/strategy/PairSignalPanel");
    expect(
      tierBadge({
        strategyId: "s1",
        strategyName: "test",
        kind: "spread",
        mode: "manual",
        symbol: "BTC",
        tier: "P",
        statusLabel: "挂单中",
        actionableNow: false,
        scoreUsdPerHour: 0,
      } as never),
    ).toEqual({ label: "挂单中", tone: "info" });

    expect(
      tierBadge({
        strategyId: "s1",
        strategyName: "test",
        kind: "spread",
        mode: "manual",
        symbol: "BTC",
        tier: "P",
        statusLabel: "持仓中",
        actionableNow: false,
        scoreUsdPerHour: 0,
      } as never),
    ).toEqual({ label: "持仓中", tone: "up" });

    const recSrc = readSrc("src/components/trading/StrategyRecordsSection.tsx");
    expect(recSrc).toContain('canonicalCloseReasonKey(r.closeReason)');
    expect(recSrc).toContain('ck === "orphan_flatten"');
    expect(recSrc).toContain('ck === "signal_close_partial"');
    expect(recSrc).toContain('ck === "imbalance_reconcile"');

    const panelSrc = readSrc("src/components/strategy/PairSignalPanel.tsx");
    expect(panelSrc).toContain('topCandidate.statusLabel === "挂单中"');

    const hookSrc = readSrc("src/hooks/useStrategies.ts");
    expect(hookSrc).toContain("if (toggleAct.isActive(v.id)) return;");
    expect(hookSrc).toContain("if (deleteAct.isActive(v.id)) return;");
    expect(hookSrc).toContain("if (deletePairAct.isActive(pairId)) return false;");
    expect(hookSrc).toContain("if (togglePairAct.isActive(pairId)) return;");

    const pkg = readSrc("package.json");
    expect(pkg).not.toContain("@tauri-apps/plugin-opener");
  });

  it("8. validateSpreadForm enforces backend upper bounds for maxPriceDiffBps, slippage, and cooldownSec", async () => {
    const { validateSpreadForm } = await import("../components/strategy/spread/validate");
    const base = {
      marginPerLegUsd: "100",
      leverageA: "0",
      leverageB: "0",
      maxPriceDiffBps: "500",
      legSlippageBps: "10",
      hedgeSlippageBps: "20",
      cooldownSec: "10",
      takeFraction: "0.5",
      orderSliceFrac: "0.5",
      inventoryFloorFrac: "0",
      inventoryScaleBps: "5",
      persistSec: "1",
      autoPoolSize: "200",
      autoMinUpperBps: "0",
      autoMinLowerBps: "0",
      maxConsecutiveFailures: "3",
    } as Record<string, string>;

    const mkForm = (mode: "manual" | "auto", params: Record<string, string>) => ({
      mode,
      legA: { exchangeId: "hyperliquid", accountId: "acc-a", symbol: "BTC" },
      legB: { exchangeId: "lighter", accountId: "acc-b", symbol: "BTC" },
      params,
    });
    const ctx = [{ baseSymbol: "BTC" }] as never;
    expect(validateSpreadForm(mkForm("manual", base) as never, ctx, []).ok).toBe(true);
    const badDiff = validateSpreadForm(mkForm("manual", { ...base, maxPriceDiffBps: "10001" }) as never, ctx, []);
    expect(badDiff.ok).toBe(false);
    if (!badDiff.ok) expect(badDiff.errors.maxPriceDiffBps).toBeTruthy();

    const badSlip = validateSpreadForm(
      mkForm("manual", { ...base, legSlippageBps: "1001", hedgeSlippageBps: "1001" }) as never,
      ctx,
      [],
    );
    expect(badSlip.ok).toBe(false);
    if (!badSlip.ok) {
      expect(badSlip.errors.legSlippageBps).toBeTruthy();
      expect(badSlip.errors.hedgeSlippageBps).toBeTruthy();
    }

    const badCd = validateSpreadForm(mkForm("auto", { ...base, cooldownSec: "3601" }) as never, ctx, []);
    expect(badCd.ok).toBe(false);
    if (!badCd.ok) expect(badCd.errors.cooldownSec).toBeTruthy();
  });
});

describe("Round-12 frontend audit regressions", () => {
  it("FE-1: CloseConfirm clears qtyError when user edits input", () => {
    expect(closeConfirmSrc).toMatch(/setQtyInput\(e\.target\.value\);\s*setQtyError\(undefined\);/);
  });

  it("FE-2: concurrent forced refreshes all await the fresh follow-up request", async () => {
    const { api } = await import("../lib/tauri");
    const { useStrategyStore } = await import("../store/useStrategyStore");
    type PairList = Awaited<ReturnType<typeof api.listStrategyPairs>>;

    let resolveFirst!: (v: PairList) => void;
    let resolveSecond!: (v: PairList) => void;
    let callCount = 0;

    const spy = vi.spyOn(api, "listStrategyPairs").mockImplementation(() => {
      callCount += 1;
      if (callCount === 1) {
        return new Promise<PairList>((res) => {
          resolveFirst = res;
        });
      }
      return new Promise<PairList>((res) => {
        resolveSecond = res;
      });
    });

    try {
      const p1 = useStrategyStore.getState().refresh({ maxAgeMs: 0 });
      const p2 = useStrategyStore.getState().refresh({ maxAgeMs: 0 });
      const p3 = useStrategyStore.getState().refresh({ maxAgeMs: 0 });

      let p2Done = false;
      let p3Done = false;
      void p2.then(() => {
        p2Done = true;
      });
      void p3.then(() => {
        p3Done = true;
      });

      resolveFirst([]);
      await p1;
      await Promise.resolve();
      await Promise.resolve();

      // Both forced callers p2 and p3 must still be awaiting the second (fresh) call.
      expect(callCount).toBe(2);
      expect(p2Done).toBe(false);
      expect(p3Done).toBe(false);

      resolveSecond([]);
      await Promise.all([p2, p3]);
      expect(p2Done).toBe(true);
      expect(p3Done).toBe(true);
    } finally {
      spy.mockRestore();
    }
  });

  it("FE-1 & FE-2: CloseConfirm distinguishes non-terminal zero-fill from IOC canceled and ProtectionModal uses fresh markPrice", async () => {
    for (const status of ["pending", "submitted", "open", "partially_filled"] as const) {
      const res = classifyCloseOutcome(mkOrder(99, status), 0.1);
      expect(res.kind).toBe("warn");
      if (res.kind === "warn") {
        expect(res.message).toContain("尚未确认终态");
        expect(res.message).not.toContain("IOC 已撤单");
      }
    }
    const canceled = classifyCloseOutcome(mkOrder(100, "canceled"), 0.1);
    expect(canceled.kind).toBe("warn");
    if (canceled.kind === "warn") {
      expect(canceled.message).toContain("IOC 已撤单");
    }

    const { tpslLabel } = await import("../hooks/useTradingData");
    const staleTarget = {
      accountId: "a1",
      symbol: "BTC",
      side: "long" as const,
      qty: 1,
      entryPrice: 100_000,
      markPrice: 100_000,
    };
    const freshTarget = { ...staleTarget, markPrice: 90_000 };
    const trigOrder = {
      ...mkOrder(201, "open"),
      accountId: "a1",
      symbol: "BTC",
      side: "sell" as const,
      reduceOnly: true,
      price: 95_000,
      triggerPx: 95_000,
    };
    // With stale markPrice=100k, trigger=95k looks like Stop Loss; with fresh markPrice=90k, it is Take Profit.
    expect(tpslLabel(trigOrder, staleTarget)).toBe("sl");
    expect(tpslLabel(trigOrder, freshTarget)).toBe("tp");
  });

  it("FE-AUDIT-3: terminal tombstone uses local wall clock instead of future-skewed exchange updatedAt", async () => {
    const { useLiveStore, clearTerminalTombstones } = await import("../store/useLiveStore");
    const cloid = "fe-audit-3-skew-test";
    const now = Date.now();
    const futureSkewed = now + 3_600_000; // +1h exchange clock skew
    clearTerminalTombstones(); useLiveStore.setState({ orderUpdateQueue: [] });
    useLiveStore.getState().pushOrderUpdate({
      ...mkOrder(202, "filled"),
      clientOrderId: cloid,
      orderId: "oid-skew",
      accountId: "acc-skew",
      symbol: "ETH",
      price: 3000,
      averageFillPrice: 3000,
      createdAt: now - 1000,
      updatedAt: futureSkewed,
    });
    const tombTs = useLiveStore.getState().getTerminalTombstoneAt(`acc-skew:${cloid}`)!;
    expect(typeof tombTs).toBe("number");
    // Tombstone must be anchored to local wall clock (~now), NOT futureSkewed (+1h).
    expect(Math.abs(tombTs - now)).toBeLessThan(5_000);
    expect(tombTs).toBeLessThan(futureSkewed - 3_000_000);
  });

  it("A9-2: summarizeAccounts deduplicates shared-wallet positions with VenueSchema.symbolPrefix priority", async () => {
    const { summarizeAccounts } = await import("../pages/AccountPage");
    const accounts = [
      { id: "acc-hl", exchangeId: "hyperliquid", label: "HL", connected: true } as any,
      { id: "acc-ent", exchangeId: "entropy", label: "ENT", connected: true } as any,
    ];
    const live = {
      "acc-hl": {
        walletKey: "0xshared",
        status: "connected" as const,
        equityUsd: 1000,
        availableUsd: 800,
        pnlUsd: 10,
        currency: "USDC",
        positions: [
          { symbol: "io:BTC", side: "long", qty: 1, markPrice: 90_000 },
        ],
      },
      "acc-ent": {
        walletKey: "0xshared",
        status: "connected" as const,
        equityUsd: 1000,
        availableUsd: 800,
        pnlUsd: 10,
        currency: "USDC",
        positions: [
          { symbol: "io:BTC", side: "long", qty: 1, markPrice: 95_000 },
        ],
      },
    };
    const schemas = [
      { id: "hyperliquid", symbolPrefix: "" },
      { id: "entropy", symbolPrefix: "io:" },
    ];
    const summary = summarizeAccounts(accounts, live, { schemas });
    expect(summary.positionCount).toBe(1);
    // Entropy owns `io:*` via symbolPrefix, so its 95,000 markPrice wins over HL's 90,000.
    expect(summary.grossExposureUsd).toBe(95_000);
  });

  it("R12 A2-7: phaseMeta surfaces statusNote under monitoring phase", async () => {
    const { phaseMeta } = await import("../components/strategy/StrategyList");
    const meta = phaseMeta(
      {
        enabled: true,
        statusPhase: "monitoring",
        statusNote: "保证金不足（2 个达标候选受限）",
      } as Parameters<typeof phaseMeta>[0],
      true,
    );
    expect(meta.label).toBe("监控中");
    expect(meta.sub).toBe("保证金不足（2 个达标候选受限）");
  });

  it("R12 A6-4 & A6-5: useAccountStore tracks loaded state and useLiveStore prunes old removedAt", async () => {
    const { useAccountStore } = await import("../store/useAccountStore");
    const { useLiveStore } = await import("../store/useLiveStore");
    expect(typeof useAccountStore.getState().loaded).toBe("boolean");

    const now = Date.now();
    useLiveStore.setState({
      removedAt: { "old-acc": now - 400_000, "recent-acc": now - 5_000 },
    });
    useLiveStore.getState().removeLive("fresh-acc");
    const rem = useLiveStore.getState().removedAt;
    expect("old-acc" in rem).toBe(false);
    expect("recent-acc" in rem).toBe(true);
    expect("fresh-acc" in rem).toBe(true);
  });
});

describe("Post-1b6094b 8-agent audit regressions", () => {
  it("A7-1/A7-2/A7-5: summarizeAccounts normalizes walletKey, merges disjoint positions, and keeps negative finite equity", async () => {
    const { summarizeAccounts } = await import("../pages/AccountPage");
    const accounts = [
      { id: "hl", exchangeId: "hyperliquid", name: "HL" },
      { id: "ent", exchangeId: "entropy", name: "ENT" },
      { id: "ws1", exchangeId: "lighter", name: "WS1" },
      { id: "ws2", exchangeId: "arcus", name: "WS2" },
    ] as never[];
    const live = {
      hl: {
        status: "connected",
        walletKey: " 0xAbCd ",
        equityUsd: 0,
        availableUsd: 100,
        pnlUsd: 10,
        currency: "USDC",
        positions: [{ symbol: "BTC", side: "long", qty: 1, markPrice: 50000 }],
      },
      ent: {
        status: "connected",
        walletKey: "0xabcd",
        equityUsd: -25,
        availableUsd: 100,
        pnlUsd: 10,
        currency: "USDC",
        positions: [
          { symbol: "BTC", side: "long", qty: 1, markPrice: 50000 },
          { symbol: "io:ETH", side: "short", qty: 2, markPrice: 3000 },
        ],
      },
      ws1: {
        status: "connected",
        walletKey: "   ",
        equityUsd: 50,
        availableUsd: 50,
        pnlUsd: 0,
        currency: "USDC",
        positions: [],
      },
      ws2: {
        status: "connected",
        walletKey: "   ",
        equityUsd: 70,
        availableUsd: 70,
        pnlUsd: 0,
        currency: "USDC",
        positions: [],
      },
    } as never;
    const summary = summarizeAccounts(accounts, live);
    expect(summary.equity).toBeCloseTo(-25 + 50 + 70, 6);
    expect(summary.positionCount).toBe(2);
  });

  it("A7-3: computeLockedOrder handles NaN/Infinity prices safely", async () => {
    const { computeLockedOrder } = await import("../pages/DataPage");
    const markets = [
      { exchangeId: "a", symbol: "BTC", markPx: Number.NaN, bidPx: Number.POSITIVE_INFINITY, askPx: null },
      { exchangeId: "b", symbol: "BTC", markPx: 50000, bidPx: null, askPx: null },
    ] as never[];
    const res = computeLockedOrder(markets, {}, "desc");
    expect(res.keys).toEqual(["b:BTC", "a:BTC"]);
  });

  it("A7-4: useToastStore deduplicates identical messages and caps queue length", async () => {
    const { useToastStore } = await import("../store/useToastStore");
    useToastStore.setState({ toasts: [], queue: [] });
    const push = useToastStore.getState().push;
    push("error", "dup-msg");
    push("error", "dup-msg");
    expect(useToastStore.getState().toasts.length).toBe(1);
    for (let i = 0; i < 40; i++) {
      push("error", `storm-${i}`);
    }
    expect(useToastStore.getState().queue.length).toBeLessThanOrEqual(20);
  });

  it("A8-2: canonicalCloseReasonKey maps legacy Chinese orphan/imbalance reasons to 2-leg canonical keys", async () => {
    const { canonicalCloseReasonKey } = await import("../components/trading/StrategyRecordsSection");
    expect(canonicalCloseReasonKey("孤儿单补平")).toBe("orphan_flatten");
    expect(canonicalCloseReasonKey("不平衡重试平仓")).toBe("imbalance_reconcile");
    expect(canonicalCloseReasonKey("外部平仓（策略停用核销）")).toBe("external_flat");
  });

  it("A9-1: computeLockedOrder keeps missing prices at the bottom in ascending sort", async () => {
    const { computeLockedOrder } = await import("../pages/DataPage");
    const markets = [
      { exchangeId: "a", symbol: "BTC", markPx: null, bidPx: null, askPx: null },
      { exchangeId: "b", symbol: "BTC", markPx: 50000, bidPx: null, askPx: null },
      { exchangeId: "c", symbol: "BTC", markPx: 49000, bidPx: null, askPx: null },
    ] as never[];
    expect(computeLockedOrder(markets, {}, "asc").keys).toEqual(["c:BTC", "b:BTC", "a:BTC"]);
    expect(computeLockedOrder(markets, {}, "desc").keys).toEqual(["b:BTC", "c:BTC", "a:BTC"]);
  });

  it("A9-2: summarizeAccounts ignores zero-qty positions so sibling shared-wallet positions are not shadowed", async () => {
    const { summarizeAccounts } = await import("../pages/AccountPage");
    const accounts = [
      { id: "acc-1", adapterId: "hyperliquid", name: "HL-1" },
      { id: "acc-2", adapterId: "hyperliquid", name: "HL-2" },
    ] as never[];
    const live = {
      "acc-1": {
        accountId: "acc-1",
        status: "connected",
        equityUsd: 1000,
        availableUsd: 800,
        pnlUsd: 0,
        currency: "USDC",
        walletKey: "0xShared",
        positions: [{ symbol: "BTC", side: "long", qty: 0, entryPrice: 0, markPrice: 50000, unrealizedPnl: 0 }],
      },
      "acc-2": {
        accountId: "acc-2",
        status: "connected",
        equityUsd: 1000,
        availableUsd: 800,
        pnlUsd: 15,
        currency: "USDC",
        walletKey: "0xShared",
        positions: [{ symbol: "BTC", side: "long", qty: 0.25, entryPrice: 49000, markPrice: 50000, unrealizedPnl: 250 }],
      },
    } as never;
    const summary = summarizeAccounts(accounts, live);
    expect(summary.positionCount).toBe(1);
  });

  it("A10-1: closeReasonTone normalizes legacy Chinese orphan/imbalance/retry reasons to warn", async () => {
    const { closeReasonTone } = await import("../components/trading/StrategyRecordsSection");
    expect(closeReasonTone("孤儿单补平")).toBe("warn");
    expect(closeReasonTone("单腿回滚平仓")).toBe("warn");
    expect(closeReasonTone("不平衡重试平仓")).toBe("warn");
    expect(closeReasonTone("触及平仓走廊")).toBe("down");
    expect(closeReasonTone("浮盈止盈平仓")).toBe("up");
  });

  it("A9-1b / A9-2b / A10-UI-1: AccountSummaryStrip passes pairs, MarketDetailRow uses posPx, ConfirmDialog checks busyRef", () => {
    const accountPageSrc = readSrc("src/pages/AccountPage.tsx");
    const dataPageSrc = readSrc("src/pages/DataPage.tsx");
    const confirmDialogSrc = readSrc("src/components/ui/ConfirmDialog.tsx");

    expect(accountPageSrc).toMatch(/summarizeAccounts\(accounts,\s*live,\s*\{\s*schemas,\s*pairs\s*\}\)/);
    expect(dataPageSrc).toMatch(/const MarketDetailRow[\s\S]*?posPx\(book\?\.bids\[0\]\?\.\[0\]\)\s*\?\?\s*posPx\(m\.bidPx\)/);
    expect(confirmDialogSrc).toMatch(/if\s*\(!busyRef\.current\)\s*onCancel\(\);/);
  });
});
