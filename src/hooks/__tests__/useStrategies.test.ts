import { describe, expect, it } from "vitest";
import { resolveStrategyFeesBps } from "../useStrategies";

describe("useStrategies per-leg fee fallback (P0-3b)", () => {
  const baseView = {
    legA: { accountId: "acc-a", exchangeId: "hyperliquid", symbol: "BTC", accountLabel: "A" },
    legB: { accountId: "acc-b", exchangeId: "entropy", symbol: "BTC", accountLabel: "B" },
    params: { feeBpsA: 3.5, feeBpsB: 4.5 },
  };

  it("uses both accounts' takerFeePct when both are loaded", () => {
    const accounts = [
      { id: "acc-a", takerFeePct: 0.02 },
      { id: "acc-b", takerFeePct: 0.05 },
    ];
    expect(resolveStrategyFeesBps(baseView, accounts)).toBeCloseTo(7.0, 10);
  });

  it("falls back to params.feeBpsB when accA is loaded and accB is missing", () => {
    const accounts = [{ id: "acc-a", takerFeePct: 0.02 }];
    expect(resolveStrategyFeesBps(baseView, accounts)).toBeCloseTo(2.0 + 4.5, 10);
  });

  it("falls back to params.feeBpsA when accB is loaded and accA is missing", () => {
    const accounts = [{ id: "acc-b", takerFeePct: 0.05 }];
    expect(resolveStrategyFeesBps(baseView, accounts)).toBeCloseTo(3.5 + 5.0, 10);
  });

  it("falls back to both params fees when neither account is loaded", () => {
    expect(resolveStrategyFeesBps(baseView, [])).toBeCloseTo(3.5 + 4.5, 10);
  });
});
