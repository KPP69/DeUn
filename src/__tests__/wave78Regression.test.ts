// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { readFileSync } from "node:fs";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { dirname, resolve } from "node:path";
// @ts-expect-error Vitest runs in Node; @types/node is intentionally omitted from browser tsconfig
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { computeMultiSelectClear } from "../components/ui/MultiSelectDropdown";
import { summarizeGroupMetrics } from "../components/trading/PositionsSection";
import type { PositionRow } from "../hooks/useTradingData";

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

  it("useTradingData debounced WS-fill refresh sets fillsError/strategyRecordsError per-call via Promise.allSettled", () => {
    const src = readFileSync(
      resolve(HERE, "../hooks/useTradingData.ts"),
      "utf-8",
    );
    expect(src).toContain("void Promise.allSettled(tasks);");
    expect(src).toContain("setFillsError(message);");
    expect(src).toContain("setStrategyRecordsError(message);");
  });
});
