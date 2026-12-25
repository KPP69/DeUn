import { Suspense, lazy, useEffect, useLayoutEffect, useMemo, useState } from "react";
import { RefreshButton, SegmentedControl, StatCard } from "../components/ui";
import {
  useTradingData,
  type CloseTarget,
  type PositionRow,
} from "../hooks/useTradingData";
import PositionsSection from "../components/trading/PositionsSection";

const CloseConfirm = lazy(() => import("../components/trading/CloseConfirm"));
const OrdersSection = lazy(() => import("../components/trading/OrdersSection"));
const ProtectionModal = lazy(() => import("../components/trading/ProtectionModal"));
const StrategyRecordsSection = lazy(() => import("../components/trading/StrategyRecordsSection"));
const TradesSection = lazy(() => import("../components/trading/TradesSection"));
import { fmtUsd } from "../lib/format";
import { useShellActions } from "../store/useShellActions";

type Segment = "positions" | "open" | "records" | "fills";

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
  unrealized: number;
  rotationFunding: number;
  hasRotation: boolean;
}): { value: string; tone: "default" | "profit" | "loss"; sub: string } {
  return {
    value: stats.hasRecords ? fmtUsd(stats.realized, true) : fmtUsd(0),
    tone:
      stats.hasRecords && Math.abs(stats.realized) >= 0.005
        ? stats.realized > 0
          ? "profit"
          : "loss"
        : "default",
    sub: `今日 ${stats.roundCount} 轮 · ${stats.rescueCount} 次补平 · 未实现 ${fmtUsd(stats.unrealized, true)}${stats.hasRotation ? ` (费率 ${fmtUsd(stats.rotationFunding, true)})` : ""}`,
  };
}

export default function TradingPage() {
  const [segment, setSegment] = useState<Segment>("positions");
  const data = useTradingData();
  const [closeTarget, setCloseTarget] = useState<CloseTarget | null>(null);
  const [protectTarget, setProtectTarget] = useState<PositionRow | null>(null);
  const [expandedKey, setExpandedKey] = useState<string | null>(null);

  const register = useShellActions((s) => s.register);
  const unregister = useShellActions((s) => s.unregister);
  const segmentOptions = useMemo(
    () => [
      { value: "positions", label: "持仓", count: data.positions.length },
      { value: "open", label: "委托", count: data.openOrders.length },
      { value: "records", label: "策略记录", count: data.strategyRecords.length },
      { value: "fills", label: "成交", count: data.fills.length },
    ],
    [data.positions.length, data.openOrders.length, data.strategyRecords.length, data.fills.length],
  );

  useLayoutEffect(() => {
    register("trading", {
      left: (
        <>
          <SegmentedControl ariaLabel="交易视图" options={segmentOptions} value={segment} onChange={(v) => setSegment(v as Segment)} />
          <RefreshButton loading={data.manualRefreshing} onClick={data.refreshManual} />
        </>
      ),
    });
    return () => unregister("trading");
  }, [register, unregister, segment, segmentOptions, data.manualRefreshing, data.refreshManual]);

  const [dayKey, setDayKey] = useState(() => new Date().toDateString());
  useEffect(() => {
    const t = setInterval(() => {
      const next = new Date().toDateString();
      setDayKey((prev) => (prev === next ? prev : next));
    }, 60_000);
    return () => clearInterval(t);
  }, []);

  const stats = useMemo(() => {
    const startMs = new Date().setHours(0, 0, 0, 0);
    let volume = 0, fees = 0, fillCount = 0, rotationFunding = 0;
    for (const f of data.fills) {
      if (f.timestamp < startMs) continue;
      volume += Math.abs(f.price * f.quantity);
      const cur = (f.feeCurrency ?? "").trim().toUpperCase();
      if (f.fee != null && Number.isFinite(f.fee) && (cur === "" || ["USD", "USDC", "USDT", "USDG", "AUSD"].includes(cur))) fees += f.fee;
      fillCount++;
    }
    const { realized, roundCount, rescueCount, hasRecords } = summarizeTodayStrategyRecords(
      data.strategyRecords,
      startMs,
    );
    const seenRotationIds = new Set<string>();
    const priceUnrealized = data.positions.reduce((s, p) => {
      const strat = data.strategyFor(p.accountId, p.symbol);
      if (strat?.kind === "rotation" && !seenRotationIds.has(strat.id)) {
        seenRotationIds.add(strat.id);
        const rawFund = strat.rotationLive?.accruedFundingUsd ?? 0;
        if (Number.isFinite(rawFund)) rotationFunding += rawFund;
      }
      return s + p.unrealizedPnl;
    }, 0);
    return {
      volume, fees, fillCount, realized, roundCount, rescueCount, hasRecords,
      unrealized: priceUnrealized + rotationFunding,
      rotationFunding,
      hasRotation: seenRotationIds.size > 0,
    };
  }, [data.fills, data.strategyRecords, data.positions, data.strategyFor, dayKey]);

  const realizedCard = formatTodayRealizedCard(stats);
  const sharedListProps = { loading: data.listsLoading, error: data.listsError, onRetry: data.refresh, venueName: data.venueName };

  return (
    <div className="flex flex-col">
      <div className="grid grid-cols-3 gap-3 mb-4">
        <StatCard title="今日成交额" value={fmtUsd(stats.volume)} sub={`今日成交 ${stats.fillCount} 笔`} compact />
        <StatCard
          title="今日已实现盈亏"
          value={realizedCard.value}
          sub={realizedCard.sub}
          tone={realizedCard.tone}
          compact
        />
        <StatCard title="今日手续费" value={fmtUsd(stats.fees)} sub="按今日成交累计" compact />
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
        {segment === "records" && <StrategyRecordsSection {...sharedListProps} records={data.strategyRecords} />}
        {segment === "fills" && <TradesSection {...sharedListProps} fills={data.fills} records={data.records} labelOf={data.labelOf} />}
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
