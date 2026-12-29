import { Suspense, lazy, useLayoutEffect, useMemo, useState } from "react";
import { RefreshButton, SegmentedControl, StatCard } from "../components/ui";
import {
  useTradingData,
  type CloseTarget,
  type PositionRow,
  type TradingSegment,
} from "../hooks/useTradingData";
import PositionsSection from "../components/trading/PositionsSection";

const CloseConfirm = lazy(() => import("../components/trading/CloseConfirm"));
const OrdersSection = lazy(() => import("../components/trading/OrdersSection"));
const ProtectionModal = lazy(() => import("../components/trading/ProtectionModal"));
const StrategyRecordsSection = lazy(() => import("../components/trading/StrategyRecordsSection"));
const TradesSection = lazy(() => import("../components/trading/TradesSection"));
import { fmtFeeUsd, fmtUsd } from "../lib/format";
import type { TodayTradingSummary } from "../lib/types";
import { useShellActions } from "../store/useShellActions";

/** Canonical close reasons for automated rescue/flatten records (synced with StrategyRecordsSection REASON_LABEL). */
export const RESCUE_CLOSE_REASONS = new Set(["orphan_flatten", "imbalance_reconcile"]);

export function isRescueCloseReason(closeReason: string): boolean {
  return RESCUE_CLOSE_REASONS.has(closeReason);
}

export function summarizeTodayStrategyRecords(
  records: ReadonlyArray<{ closedAt: number; netPnlUsd: number; closeReason: string }>,
  startMs: number,
) {
  let realized = 0;
  let roundCount = 0;
  let rescueCount = 0;
  for (const r of records) {
    if (r.closedAt < startMs) continue;
    if (Number.isFinite(r.netPnlUsd)) realized += r.netPnlUsd;
    if (isRescueCloseReason(r.closeReason)) {
      rescueCount++;
    } else {
      roundCount++;
    }
  }
  return {
    realized,
    roundCount,
    rescueCount,
    hasRecords: roundCount + rescueCount > 0,
  };
}

export function formatTodayRealizedCard(stats: {
  realized: number;
  roundCount: number;
  rescueCount: number;
  hasRecords: boolean;
}): { value: string; tone: "default" | "profit" | "loss"; sub: string } {
  return {
    value: stats.hasRecords ? fmtUsd(stats.realized, true) : fmtUsd(0),
    tone:
      stats.hasRecords && Math.abs(stats.realized) >= 0.005
        ? stats.realized > 0
          ? "profit"
          : "loss"
        : "default",
    sub: `今日 ${stats.roundCount} 轮 · ${stats.rescueCount} 次补平`,
  };
}

export function formatTodayVolumeCard(summary: TodayTradingSummary | null): { value: string; sub: string } {
  if (!summary) {
    return { value: fmtUsd(0), sub: "今日暂无成交" };
  }
  const volume = Number.isFinite(summary.volumeUsd) ? summary.volumeUsd : 0;
  const fillCount = Math.max(0, summary.fillCount);
  if (fillCount === 0) {
    return { value: fmtUsd(volume), sub: "今日暂无成交" };
  }
  if (summary.feeKnownCount === 0 && summary.feeMissingCount > 0) {
    return {
      value: fmtUsd(volume),
      sub: `${fillCount} 笔 · 手续费 —（交易所未回报）`,
    };
  }
  const feeText = fmtFeeUsd(summary.totalFeeUsd);
  const avgFeeBps =
    summary.feeKnownVolumeUsd > 0 && Number.isFinite(summary.totalFeeUsd)
      ? (summary.totalFeeUsd / summary.feeKnownVolumeUsd) * 10_000
      : null;
  const bpsPart = avgFeeBps != null && Number.isFinite(avgFeeBps) ? ` (${avgFeeBps.toFixed(1)} bps)` : "";
  const missingPart = summary.feeMissingCount > 0 ? ` · ${summary.feeMissingCount} 笔未回报` : "";
  return {
    value: fmtUsd(volume),
    sub: `${fillCount} 笔 · 费 ${feeText}${bpsPart}${missingPart}`,
  };
}

export default function TradingPage() {
  const [segment, setSegment] = useState<TradingSegment>("positions");
  const data = useTradingData(segment);
  const [closeTarget, setCloseTarget] = useState<CloseTarget | null>(null);
  const [protectTarget, setProtectTarget] = useState<PositionRow | null>(null);
  const [expandedKey, setExpandedKey] = useState<string | null>(null);

  const register = useShellActions((s) => s.register);
  const unregister = useShellActions((s) => s.unregister);
  const segmentOptions = useMemo(
    () => [
      { value: "positions", label: "持仓", count: data.positions.length },
      { value: "open", label: "委托", count: data.openOrders.length },
      {
        value: "records",
        label: "策略记录",
        count: data.strategyRecordsLoaded
          ? data.strategyRecords.length
          : data.todaySummary
            ? Math.max(0, data.todaySummary.roundCount) + Math.max(0, data.todaySummary.rescueCount)
            : undefined,
      },
      {
        value: "fills",
        label: "成交",
        count: data.fillsLoaded
          ? data.fills.length
          : data.todaySummary
            ? Math.max(0, data.todaySummary.fillCount)
            : undefined,
      },
    ],
    [
      data.positions.length,
      data.openOrders.length,
      data.strategyRecordsLoaded,
      data.strategyRecords.length,
      data.fillsLoaded,
      data.fills.length,
      data.todaySummary,
    ],
  );

  useLayoutEffect(() => {
    register("trading", {
      left: (
        <>
          <SegmentedControl ariaLabel="交易视图" options={segmentOptions} value={segment} onChange={(v) => setSegment(v as TradingSegment)} />
          <RefreshButton loading={data.manualRefreshing} onClick={data.refreshManual} />
        </>
      ),
    });
    return () => unregister("trading");
  }, [register, unregister, segment, segmentOptions, data.manualRefreshing, data.refreshManual]);

  const unrealizedStats = useMemo(() => {
    let rotationFunding = 0;
    const seenRotationIds = new Set<string>();
    const priceUnrealized = data.positions.reduce((s, p) => {
      const strat = data.strategyFor(p.accountId, p.symbol);
      if (
        strat?.kind === "rotation" &&
        strat.rotationLive != null &&
        Number.isFinite(strat.rotationLive.accruedFundingUsd) &&
        !seenRotationIds.has(strat.id)
      ) {
        seenRotationIds.add(strat.id);
        rotationFunding += strat.rotationLive.accruedFundingUsd;
      }
      return s + (Number.isFinite(p.unrealizedPnl) ? p.unrealizedPnl : 0);
    }, 0);
    const total = priceUnrealized + rotationFunding;
    const hasPositions = data.positions.length > 0;
    const tone: "default" | "profit" | "loss" =
      hasPositions && Math.abs(total) >= 0.005 ? (total > 0 ? "profit" : "loss") : "default";
    const sub = !hasPositions
      ? "当前空仓"
      : `${data.positions.length} 条持仓${seenRotationIds.size > 0 ? ` · 含费率 ${fmtUsd(rotationFunding, true)}` : ""}`;
    return {
      value: hasPositions ? fmtUsd(total, true) : fmtUsd(0),
      tone,
      sub,
    };
  }, [data.positions, data.strategyFor]);

  const realizedCard = useMemo(() => {
    const s = data.todaySummary;
    if (s) {
      return formatTodayRealizedCard({
        realized: Number.isFinite(s.realizedPnlUsd) ? s.realizedPnlUsd : 0,
        roundCount: Math.max(0, s.roundCount),
        rescueCount: Math.max(0, s.rescueCount),
        hasRecords: s.roundCount + s.rescueCount > 0,
      });
    }
    void data.dayKey;
    const startMs = new Date().setHours(0, 0, 0, 0);
    return formatTodayRealizedCard(summarizeTodayStrategyRecords(data.strategyRecords, startMs));
  }, [data.todaySummary, data.strategyRecords, data.dayKey]);

  const volumeCard = useMemo(() => formatTodayVolumeCard(data.todaySummary), [data.todaySummary]);
  const sharedListProps = { loading: data.listsLoading, error: data.listsError, onRetry: data.refresh, venueName: data.venueName };

  return (
    <div className="flex flex-col">
      <div className="grid grid-cols-3 gap-3 mb-4">
        <StatCard
          title="持仓浮盈"
          value={unrealizedStats.value}
          sub={unrealizedStats.sub}
          tone={unrealizedStats.tone}
          compact
        />
        <StatCard
          title="今日已结案"
          value={realizedCard.value}
          sub={realizedCard.sub}
          tone={realizedCard.tone}
          compact
        />
        <StatCard
          title="今日成交额"
          value={volumeCard.value}
          sub={volumeCard.sub}
          compact
        />
      </div>

      {segment === "positions" && (
        <PositionsSection
          positions={data.positions}
          openOrders={data.openOrders}
          listsLoading={data.listsLoading}
          tradable={data.tradable}
          venueName={data.venueName}
          strategyFor={data.strategyFor}
          expandedKey={expandedKey}
          onToggleExpand={(key) => setExpandedKey((cur) => (cur === key ? null : key))}
          onClose={(p) => setCloseTarget(data.askClose(p))}
          onProtect={setProtectTarget}
          onCloseStrategy={data.closeStrategy}
          closingStrategyId={data.closingStrategyId}
          cancelingIds={data.cancelingIds}
          onCancelOrder={(o) => void data.cancel(o)}
        />
      )}

      <Suspense fallback={null}>
        {segment === "open" && (
          <OrdersSection {...sharedListProps} error={data.listsError ?? data.openOrdersError} openOrders={data.openOrders} tradeAccounts={data.tradeAccounts} labelOf={data.labelOf} cancelingIds={data.cancelingIds} onCancel={data.cancel} />
        )}
        {segment === "records" && <StrategyRecordsSection {...sharedListProps} error={data.listsError ?? data.strategyRecordsError} records={data.strategyRecords} />}
        {segment === "fills" && <TradesSection {...sharedListProps} error={data.listsError ?? data.fillsError} fills={data.fills} records={data.records} labelOf={data.labelOf} />}
      </Suspense>

      {closeTarget !== null && (
        <Suspense fallback={null}>
          <CloseConfirm target={closeTarget} onClose={() => setCloseTarget(null)} onSuccess={data.refresh} />
        </Suspense>
      )}
      {protectTarget !== null && (
        <Suspense fallback={null}>
          <ProtectionModal target={protectTarget} openOrders={data.openOrders} onClose={() => setProtectTarget(null)} onSaved={data.refresh} />
        </Suspense>
      )}
    </div>
  );
}
