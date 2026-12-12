import { describe, expect, it } from "vitest";
import fc from "fast-check";
import { DEFAULT_PARAMS } from "../src/lib/types";

/** Mirrors StrategyEditor integer-only input sanitizer. */
function sanitizeIntegerInput(raw: string): string {
  return raw.replace(/[^0-9]/g, "");
}

/** Mirrors backend SpreadParams::effective_auto_pool_size & frontend validation bounds. */
function effectiveAutoPoolSize(n: number): number {
  if (!Number.isFinite(n) || n <= 0) return 200;
  return Math.min(200, Math.max(1, Math.trunc(n)));
}

function isValidAutoPoolSize(n: number): boolean {
  return Number.isInteger(n) && n >= 0 && n <= 200;
}

describe("Stage 1 strategy form property tests (P10)", () => {
  it("integer-only sanitizer strips decimals, signs, and all non-digits", () => {
    fc.assert(
      fc.property(fc.string(), (raw) => {
        const cleaned = sanitizeIntegerInput(raw);
        expect(/^[0-9]*$/.test(cleaned)).toBe(true);
        expect(cleaned.includes(".")).toBe(false);
        expect(cleaned.includes("-")).toBe(false);
      }),
      { numRuns: 300 },
    );
  });

  it("valid autoPoolSize values match backend effective_auto_pool_size identically", () => {
    fc.assert(
      fc.property(fc.integer({ min: -50, max: 350 }), (n) => {
        if (isValidAutoPoolSize(n)) {
          expect(effectiveAutoPoolSize(n)).toBe(n === 0 ? 200 : n);
        } else {
          const eff = effectiveAutoPoolSize(n);
          expect(eff).toBeGreaterThanOrEqual(1);
          expect(eff).toBeLessThanOrEqual(200);
        }
      }),
      { numRuns: 300 },
    );
  });

  it("DEFAULT_PARAMS reflects updated Stage 1 defaults", () => {
    expect(DEFAULT_PARAMS.marginPerLegUsd).toBe(10);
    expect(DEFAULT_PARAMS.autoPoolSize).toBe(200);
    expect(DEFAULT_PARAMS.upperBps).toBe(10);
    expect(DEFAULT_PARAMS.lowerBps).toBe(10);
    expect(DEFAULT_PARAMS.legSlippageBps).toBe(20);
    expect(DEFAULT_PARAMS.hedgeSlippageBps).toBe(20);
    expect(DEFAULT_PARAMS.autoMinUpperBps).toBe(4);
    expect(DEFAULT_PARAMS.autoMinLowerBps).toBe(4);
    expect(DEFAULT_PARAMS.orderSliceFrac).toBe(0.5);
    expect(DEFAULT_PARAMS.inventoryFloorFrac).toBe(0);
    expect(DEFAULT_PARAMS.inventoryScaleBps).toBe(5);
  });
});

describe("Strategy warmup & calibrated phase display", () => {
  it("recognizes warmup and recording phases consistently", () => {
    const isWarmup = (phase: string, note?: string | null) =>
      phase === "warmup" || (phase === "recording" && Boolean(note?.includes("预热 ")));
    expect(isWarmup("warmup", "预热 12/30m")).toBe(true);
    expect(isWarmup("recording", "仅记录模式（预热 8/30m · 中线溢价 1.20 bps）")).toBe(true);
    expect(isWarmup("watching", "监控中")).toBe(false);
  });
});
