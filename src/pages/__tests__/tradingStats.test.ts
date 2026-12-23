import { describe, expect, it } from "vitest";
import {
  RESCUE_CLOSE_REASONS,
  formatTodayRealizedCard,
  isRescueCloseReason,
  summarizeTodayStrategyRecords,
} from "../TradingPage";
import { REASON_LABEL } from "../../components/trading/StrategyRecordsSection";

describe("TradingPage today realized PnL & rescue counter", () => {
  const startMs = Date.UTC(2026, 11, 23, 0, 0, 0);

  it("classifies canonical rescue close reasons accurately and keeps them in REASON_LABEL", () => {
    expect(isRescueCloseReason("orphan_flatten")).toBe(true);
    expect(isRescueCloseReason("imbalance_reconcile")).toBe(true);
    expect(isRescueCloseReason("signal_close")).toBe(false);
    expect(isRescueCloseReason("take_profit")).toBe(false);
    expect(isRescueCloseReason("manual_strategy_close")).toBe(false);
    expect(isRescueCloseReason("external_flat")).toBe(false);

    for (const reason of RESCUE_CLOSE_REASONS) {
      expect(REASON_LABEL[reason]).toBeDefined();
    }
  });

  it("sums normal rounds, orphan_flatten, and imbalance_reconcile into realized while splitting counters", () => {
    const summary = summarizeTodayStrategyRecords(
      [
        // Yesterday record must be ignored
        { closedAt: startMs - 1, netPnlUsd: 999, closeReason: "take_profit" },
        { closedAt: startMs - 1000, netPnlUsd: -50, closeReason: "orphan_flatten" },
        // Today normal rounds
        { closedAt: startMs, netPnlUsd: 12.5, closeReason: "take_profit" },
        { closedAt: startMs + 1000, netPnlUsd: -2.25, closeReason: "signal_close" },
        // Today rescues
        { closedAt: startMs + 2000, netPnlUsd: -4.0, closeReason: "orphan_flatten" },
        { closedAt: startMs + 3000, netPnlUsd: 1.75, closeReason: "imbalance_reconcile" },
      ],
      startMs,
    );

    expect(summary.roundCount).toBe(2);
    expect(summary.rescueCount).toBe(2);
    expect(summary.hasRecords).toBe(true);
    expect(summary.realized).toBeCloseTo(8.0, 6);

    const card = formatTodayRealizedCard({
      ...summary,
      unrealized: 3.5,
      rotationFunding: 0,
      hasRotation: false,
    });
    expect(card.value).toBe("+$8.00");
    expect(card.tone).toBe("profit");
    expect(card.sub).toBe("今日 2 轮 · 2 次补平 · 未实现 +$3.50");
  });

  it("displays non-zero realized value and profit/loss tone on a rescue-only day (0 normal rounds)", () => {
    const lossSummary = summarizeTodayStrategyRecords(
      [{ closedAt: startMs + 5000, netPnlUsd: -6.4, closeReason: "orphan_flatten" }],
      startMs,
    );
    expect(lossSummary.roundCount).toBe(0);
    expect(lossSummary.rescueCount).toBe(1);
    expect(lossSummary.hasRecords).toBe(true);

    const lossCard = formatTodayRealizedCard({
      ...lossSummary,
      unrealized: -1.2,
      rotationFunding: 0.35,
      hasRotation: true,
    });
    expect(lossCard.value).toBe("-$6.40");
    expect(lossCard.tone).toBe("loss");
    expect(lossCard.sub).toBe("今日 0 轮 · 1 次补平 · 未实现 -$1.20 (费率 +$0.35)");

    const profitSummary = summarizeTodayStrategyRecords(
      [{ closedAt: startMs + 6000, netPnlUsd: 3.25, closeReason: "imbalance_reconcile" }],
      startMs,
    );
    const profitCard = formatTodayRealizedCard({
      ...profitSummary,
      unrealized: 0,
      rotationFunding: 0,
      hasRotation: false,
    });
    expect(profitCard.value).toBe("+$3.25");
    expect(profitCard.tone).toBe("profit");
    expect(profitCard.sub).toBe("今日 0 轮 · 1 次补平 · 未实现 $0.00");
  });

  it("keeps default tone when empty or when realized PnL is below the $0.005 threshold", () => {
    const empty = summarizeTodayStrategyRecords([], startMs);
    expect(empty.hasRecords).toBe(false);
    expect(empty.roundCount).toBe(0);
    expect(empty.rescueCount).toBe(0);

    const emptyCard = formatTodayRealizedCard({
      ...empty,
      unrealized: 0,
      rotationFunding: 0,
      hasRotation: false,
    });
    expect(emptyCard.value).toBe("$0.00");
    expect(emptyCard.tone).toBe("default");
    expect(emptyCard.sub).toBe("今日 0 轮 · 0 次补平 · 未实现 $0.00");

    const tiny = summarizeTodayStrategyRecords(
      [{ closedAt: startMs + 100, netPnlUsd: 0.004, closeReason: "orphan_flatten" }],
      startMs,
    );
    const tinyCard = formatTodayRealizedCard({
      ...tiny,
      unrealized: 0,
      rotationFunding: 0,
      hasRotation: false,
    });
    expect(tinyCard.tone).toBe("default");
  });

  it("ignores non-finite netPnlUsd values so a NaN record does not poison realized PnL", () => {
    const summary = summarizeTodayStrategyRecords(
      [
        { closedAt: startMs + 100, netPnlUsd: 5.5, closeReason: "take_profit" },
        { closedAt: startMs + 200, netPnlUsd: Number.NaN, closeReason: "signal_close" },
        { closedAt: startMs + 300, netPnlUsd: -1.5, closeReason: "orphan_flatten" },
      ],
      startMs,
    );

    expect(summary.roundCount).toBe(2);
    expect(summary.rescueCount).toBe(1);
    expect(summary.hasRecords).toBe(true);
    expect(Number.isFinite(summary.realized)).toBe(true);
    expect(summary.realized).toBeCloseTo(4.0, 6);
  });
});
