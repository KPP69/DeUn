// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { readFileSync } from "node:fs";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { dirname, resolve } from "node:path";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { computeMultiSelectClear } from "../components/ui/MultiSelectDropdown";
import { summarizeGroupMetrics } from "../components/trading/PositionsSection";
import { runFillsAndRecordsRefresh, type PositionRow } from "../hooks/useTradingData";
import { shouldSkipMarketSearchTick } from "../hooks/useMarketSearch";

const HERE = dirname(fileURLToPath(import.meta.url));

function makePositionRow(overrides: Partial<PositionRow> = {}): PositionRow {
  return {
    accountId: "acc-1",
    adapterId: "hyperliquid",
    symbol: "BTC",
    side: "long",
    qty: 1,
    entryPrice: 50000,
    markPrice: 50100,
    unrealizedPnl: 100,
    currency: "USDC",
    ...overrides,
  };
}

describe("Wave 7-8 frontend regressions", () => {
  it("computeMultiSelectClear preserves pre-selected disabled options and clears enabled ones", () => {
    const options = [
      { value: "locked", label: "Locked", disabled: true },
      { value: "open1", label: "Open 1" },
      { value: "open2", label: "Open 2" },
    ];
    expect(computeMultiSelectClear(options, ["locked", "open1"])).toEqual(["locked"]);
    expect(computeMultiSelectClear(options, ["open1", "open2"])).toEqual([]);
  });

  it("summarizeGroupMetrics flags allQtyFinite=false when any leg quantity is non-finite", () => {
    const finite = summarizeGroupMetrics([
      makePositionRow({ side: "long", qty: 1 }),
      makePositionRow({ accountId: "acc-2", side: "short", qty: 1 }),
    ]);
    expect(finite.allQtyFinite).toBe(true);
    expect(finite.netExposure).toBe(0);

    const bad = summarizeGroupMetrics([
      makePositionRow({ side: "long", qty: Number.NaN }),
      makePositionRow({ accountId: "acc-2", side: "short", qty: 1 }),
    ]);
    expect(bad.allQtyFinite).toBe(false);
  });

  it("MultiSelectDropdown uses valid semantic contrast tokens (no bg-ds-bg-1 or hardcoded text-white)", () => {
    const src = readFileSync(
      resolve(HERE, "../components/ui/MultiSelectDropdown.tsx"),
      "utf-8",
    );
    expect(src).not.toContain("bg-ds-bg-1");
    expect(src).not.toContain("text-white");
    expect(src).toContain("text-ds-accent-contrast");
    expect(src).toContain("bg-ds-bg border-ds-line-strong");
  });

  it("runFillsAndRecordsRefresh preserves recordsErr when listOrderRecords fails and listOrderFills succeeds (F1)", async () => {
    const errors: Array<string | null> = [];
    const fillsSeen: number[][] = [];
    const recordsSeen: number[][] = [];

    await runFillsAndRecordsRefresh({
      fetchRecords: () => Promise.reject(new Error("records DB timeout")),
      fetchFills: () => Promise.resolve([1, 2]),
      isCurrent: () => true,
      onRecords: (r) => recordsSeen.push(r),
      onFills: (f) => fillsSeen.push(f),
      onError: (label, e) => `${label}: ${(e as Error).message}`,
      onFillsError: (err) => errors.push(err),
    });

    expect(recordsSeen).toEqual([]);
    expect(fillsSeen).toEqual([[1, 2]]);
    expect(errors).toEqual(["订单记录: records DB timeout"]);
  });

  it("runFillsAndRecordsRefresh clears fillsError only when both succeed and ignores stale generations (F1)", async () => {
    const errors: Array<string | null> = [];
    await runFillsAndRecordsRefresh({
      fetchRecords: () => Promise.resolve(["r1"]),
      fetchFills: () => Promise.resolve(["f1"]),
      isCurrent: () => true,
      onRecords: () => {},
      onFills: () => {},
      onError: () => "err",
      onFillsError: (err) => errors.push(err),
    });
    expect(errors).toEqual([null]);

    const staleErrors: Array<string | null> = [];
    await runFillsAndRecordsRefresh({
      fetchRecords: () => Promise.reject(new Error("late")),
      fetchFills: () => Promise.resolve([]),
      isCurrent: () => false,
      onRecords: () => {},
      onFills: () => {},
      onError: () => "late",
      onFillsError: (err) => staleErrors.push(err),
    });
    expect(staleErrors).toEqual([]);
  });

  it("shouldSkipMarketSearchTick prevents catalog tick from preempting an in-flight fresh search (F2)", () => {
    expect(shouldSkipMarketSearchTick("tick", true)).toBe(true);
    expect(shouldSkipMarketSearchTick("tick", false)).toBe(false);
    expect(shouldSkipMarketSearchTick("fresh", true)).toBe(false);
    expect(shouldSkipMarketSearchTick("fresh", false)).toBe(false);
  });
});
