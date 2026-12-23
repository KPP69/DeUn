import fc from "fast-check";
import { describe, expect, it } from "vitest";
import {
  fmtBps,
  fmtFeePair,
  fmtFixed,
  fmtNum1,
  fmtQty,
  fmtSig,
  fmtSignedUsdEv,
  fmtUsd,
} from "../../lib/format";
import { buildRotationVerdict, shortBlockLabel } from "../strategy/rotation/RotationSignalView";
import type { RotationSignalRow } from "../../lib/types";

const BANNED_SUBSTRINGS = ["NaN", "Infinity", "-$0.00", "-0 bps", "null", "undefined"];

const weirdNumberArb = fc.oneof(
  fc.double({ noNaN: false, noDefaultInfinity: false }),
  fc.constantFrom(
    Number.NaN,
    Number.POSITIVE_INFINITY,
    Number.NEGATIVE_INFINITY,
    -0,
    -0.001,
    -0.004,
    0,
    12345.67,
    null as unknown as number,
    undefined as unknown as number,
  ),
);

describe("PairSignalPanel / RotationSignalView formatting safety (P1-9 / P1-11)", () => {
  it("never throws and never emits NaN/Infinity/-$0.00/-0 bps/null across arbitrary numeric inputs", () => {
    fc.assert(
      fc.property(weirdNumberArb, fc.integer({ min: 0, max: 4 }), (val, digits) => {
        const outputs = [
          fmtFixed(val, digits),
          fmtFixed(val, digits, "%", true),
          fmtUsd(val, true),
          fmtSignedUsdEv(val),
          fmtSig(val, 4),
          fmtQty(val),
          fmtBps(val, 1),
          fmtBps(val, 1, true),
          fmtNum1(val),
          fmtFeePair(val, val),
        ];
        for (const out of outputs) {
          expect(typeof out).toBe("string");
          for (const banned of BANNED_SUBSTRINGS) {
            expect(out, `output ${out} contained banned token ${banned}`).not.toContain(banned);
          }
          expect(out, `output ${out} must not be negative zero`).not.toMatch(/^-\$?0(?:\.0+)?(?:%| bps)?$/);
        }
      }),
    );
  });

  it("fmtSig avoids scientific notation for [1, 1e21) and fmtBps clamps tiny negatives to 0 bps", () => {
    expect(fmtSig(12345, 4)).toBe("12345");
    expect(fmtSig(0.012345, 4)).toBe("0.01235");
    expect(fmtBps(-0.04, 1)).toBe("0 bps");
    expect(fmtBps(-0.04, 1, true)).toBe("0 bps");
  });
});

describe("fmtSignedUsdEv micro-loss clarity & RotationSignalView verdict (P1-9)", () => {
  it("distinguishes tiny negative EV (<-$0.01) from true zero ($0.00)", () => {
    expect(fmtSignedUsdEv(-0.0043)).toBe("<-$0.01");
    expect(fmtSignedUsdEv(-0.0001)).toBe("<-$0.01");
    expect(fmtSignedUsdEv(0)).toBe("$0.00");
    expect(fmtSignedUsdEv(-0)).toBe("$0.00");
    expect(fmtSignedUsdEv(0.012)).toBe("+$0.01");
    expect(fmtSignedUsdEv(-0.012)).toBe("-$0.01");
  });

  it("prioritizes missing book / zero gross APR before unfeasible and avoids double-negative wording", () => {
    const baseRow = {
      symbol: "BTC",
      legASymbol: "BTC",
      legBSymbol: "BTC-USD",
      direction: "longAShortB",
      directionLabel: "多A空B",
      tradable: false,
      hasFreshBook: false,
      grossAprPct: 0,
      netAprPct: 0,
      grossSpread1hBps: 0.1,
      effectiveCostBps: 10,
      roundTripFeeBps: 8,
      depthCostBps: 2,
      expectedNetBps: -5,
      expectedNetUsd: -12.34,
      breakevenHours: null,
      optimalHoldHours: null,
      diffusionHorizonHours: 10,
      safeLeverage: 3,
      corridorPct: 5,
      closeCorridorPct: 2.5,
      markPx: 50000,
      targetNotionalUsd: 3000,
      targetQty: 0.06,
      lowerLiqPx: 45000,
      upperLiqPx: 55000,
      basisBps: 1,
      makerLegLabel: "A 腿 Maker",
      volume24hUsd: 1e7,
      nextAprPct: null,
      rateA1hBps: 0.1,
      rateB1hBps: 0.0,
      blockReasons: ["盘口缺失或过期"],
    } as unknown as RotationSignalRow;

    expect(shortBlockLabel(baseRow)).toBe("缺盘口");
    expect(buildRotationVerdict(baseRow, true)).toContain("盘口缺失或过期");

    const unfeasRow = {
      ...baseRow,
      hasFreshBook: true,
      grossAprPct: 12,
      blockReasons: ["回本 30h > 生存期 10h"],
    };
    const verdict = buildRotationVerdict(unfeasRow, true);
    expect(verdict).toContain("预计亏损 $12.34");
    expect(verdict).not.toContain("预计亏 -$");
    expect(verdict).toContain("回本 30h > 生存期 10h");

    expect(
      shortBlockLabel({
        ...unfeasRow,
        blockReasons: ["基差过大 30 bps"],
      }),
    ).toBe("基差大");
    expect(
      shortBlockLabel({
        ...unfeasRow,
        blockReasons: ["低于最小下单量"],
      }),
    ).toBe("仓位小");
    expect(
      shortBlockLabel({
        ...unfeasRow,
        blockReasons: ["深度不足"],
      }),
    ).toBe("深度缺");
  });
});
