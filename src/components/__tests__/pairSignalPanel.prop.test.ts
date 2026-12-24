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
import { shouldHideEv, tierBadge } from "../strategy/PairSignalPanel";
import { buildRotationVerdict, isRowUnfeasible, shortBlockLabel } from "../strategy/rotation/RotationSignalView";
import type { ArbiterCandidate } from "../../lib/types";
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

    // Unified 5-tier priority: unfeasible (Tier 3) outranks risk gates (Tier 4)
    expect(
      shortBlockLabel({
        ...unfeasRow,
        blockReasons: ["基差过大 30 bps"],
      }),
    ).toBe("无法回本");

    // Feasible row blocked only by Tier 4 risk gates (scans ALL blockReasons, not just [0])
    const feasibleBlocked = {
      ...unfeasRow,
      expectedNetBps: 5,
      breakevenHours: 2,
      diffusionHorizonHours: 24,
    };
    expect(
      shortBlockLabel({
        ...feasibleBlocked,
        blockReasons: ["净年化 2.0% < 门槛 5.0%", "安全走廊 2.00% < 下限 3.00%"],
      }),
    ).toBe("走廊不足");
    expect(
      shortBlockLabel({
        ...feasibleBlocked,
        blockReasons: ["净年化 2.0% < 门槛 5.0%", "基差过大 30 bps"],
      }),
    ).toBe("基差大");
    expect(
      shortBlockLabel({
        ...feasibleBlocked,
        blockReasons: ["低于最小下单量"],
      }),
    ).toBe("仓位小");
    expect(
      shortBlockLabel({
        ...feasibleBlocked,
        blockReasons: ["未知原因"],
      }),
    ).toBe("风控拦截");

    // Tier 2 missing depth (hasFreshBook === true && depthCostBps == null) is NOT unfeasible
    const missingDepthRow = {
      ...unfeasRow,
      hasFreshBook: true,
      depthCostBps: null,
      blockReasons: ["深度不足"],
    };
    expect(isRowUnfeasible(missingDepthRow)).toBe(false);
    expect(shortBlockLabel(missingDepthRow)).toBe("深度缺");
    expect(buildRotationVerdict(missingDepthRow, isRowUnfeasible(missingDepthRow))).toContain("深度不足");

    // PairSignalPanel shouldHideEv: show real EV for 无法回本, hide only for 预热中 / 缺盘口 / 深度缺
    const candBase = {
      strategyId: "rot-1",
      strategyKind: "rotation",
      symbol: "NVDA",
      tier: "C",
      statusLabel: "无法回本",
      blockReason: "每小时净费率差 +0.003 bps，覆盖不了 7.8 bps 开平总成本，无法回本",
      expectedHoldHours: 0,
      expectedNetUsd: -0.08,
    } as unknown as ArbiterCandidate;
    expect(shouldHideEv(candBase)).toBe(false);
    expect(shouldHideEv({ ...candBase, statusLabel: "预热中", tier: "D" })).toBe(true);
    expect(shouldHideEv({ ...candBase, statusLabel: "缺盘口", blockReason: "实时盘口缺失或过期" })).toBe(true);
    expect(shouldHideEv({ ...candBase, statusLabel: "深度缺", blockReason: "实时盘口深度不足" })).toBe(true);

    // Tier C 无触发 with null hold / efficiency metrics
    const noTriggerCand = {
      ...candBase,
      strategyKind: "spread",
      tier: "C",
      statusLabel: "无触发",
      blockReason: "当前价差在通道内，无触发",
      expectedHoldHours: null,
      rVol: null,
      rProfit: null,
      expectedNetUsd: 0,
    } as unknown as ArbiterCandidate;
    expect(tierBadge(noTriggerCand)).toEqual({ label: "无触发", tone: "neutral" });
    expect(shouldHideEv(noTriggerCand)).toBe(false);
  });
});
