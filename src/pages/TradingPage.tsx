import { Suspense, lazy, useLayoutEffect, useMemo, useState } from "react";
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

export default function TradingPage() {
  const [segment, setSegment] = useState<Segment>("positions");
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
      { value: "records", label: "策略记录", count: data.strategyRecords.length },
      { value: "fills", label: "成交", count: data.fills.length },
    ],
    [data.positions.length, data.openOrders.length, data.strategyRecords.length, data.fills.length],
  );

  useLayoutEffect(() => {
    register("trading", {
      left: (
        <>
          <SegmentedControl
            ariaLabel="交易视图"
            options={segmentOptions}
            value={segment}
            onChange={(v) => setSegment(v as Segment)}
          />
          <RefreshButton loading={data.manualRefreshing} onClick={data.refreshManual} />
        </>
      ),
    });
    return () => unregister("trading");
  }, [register, unregister, segment, segmentOptions, setSegment, data.manualRefreshing, data.refreshManual]);

  const stats = useMemo(() => {
    const start = new Date();
    start.setHours(0, 0, 0, 0);
    const startMs = start.getTime();
    let volume = 0;
    let fees = 0;
    let fillCount = 0;
    for (const f of data.fills) {
      if (f.timestamp >= startMs) {
        volume += Math.abs(f.price * f.quantity);
        const cur = (f.feeCurrency ?? "").trim().toUpperCase();
        if (f.fee != null && Number.isFinite(f.fee) && (cur === "" || cur === "USD" || cur === "USDC" || cur === "USDT" || cur === "USDG")) {
          fees += f.fee;
        }
        fillCount++;
      }
    }
    let realized = 0;
    let roundCount = 0;
    for (const r of data.strategyRecords) {
      if (r.closedAt >= startMs) {
        realized += r.netPnlUsd;
        roundCount++;
      }
    }
    const priceUnrealized = data.positions.reduce((s, p) => s + p.unrealizedPnl, 0);
    const seenRotationIds = new Set<string>();
    let rotationFunding = 0;
    for (const p of data.positions) {
      const strat = data.strategyFor(p.accountId, p.symbol);
      if (strat && strat.kind === "rotation" && !seenRotationIds.has(strat.id)) {
        seenRotationIds.add(strat.id);
        const rawFund = strat.rotationLive?.accruedFundingUsd ?? 0;
        if (Number.isFinite(rawFund)) rotationFunding += rawFund;
      }
    }
    const unrealized = priceUnrealized + rotationFunding;
    const hasRotation = seenRotationIds.size > 0;
    return { volume, fees, fillCount, realized, roundCount, unrealized, rotationFunding, hasRotation };
  }, [data.fills, data.strategyRecords, data.positions, data.strategyFor]);

  const askClose = (p: PositionRow) => setCloseTarget(data.askClose(p));

  return (
    <div className="flex flex-col">
      <div className="grid grid-cols-3 gap-3 mb-4">
        <StatCard
          title="今日成交额"
          value={fmtUsd(stats.volume)}
          sub={`今日成交 ${stats.fillCount} 笔`}
          compact
        />
        <StatCard
          title="今日已实现盈亏"
          value={stats.roundCount > 0 ? fmtUsd(stats.realized, true) : fmtUsd(0)}
          sub={
            stats.hasRotation
              ? `今日 ${stats.roundCount} 轮 · 未实现 ${fmtUsd(stats.unrealized, true)}（含费率 ${fmtUsd(stats.rotationFunding, true)}）`
              : `今日 ${stats.roundCount} 轮 · 未实现 ${fmtUsd(stats.unrealized, true)}`
          }
          tone={
            stats.roundCount > 0 && Math.abs(stats.realized) >= 0.005
              ? stats.realized > 0
                ? "profit"
                : "loss"
              : "default"
          }
          compact
        />
        <StatCard
          title="今日手续费"
          value={fmtUsd(stats.fees)}
          sub="按今日成交累计"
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
          onClose={askClose}
          onProtect={setProtectTarget}
          onCloseStrategy={data.closeStrategy}
          closingStrategyId={data.closingStrategyId}
          cancelingIds={data.cancelingIds}
          onCancelOrder={(o) => void data.cancel(o)}
        />
      )}

      <Suspense fallback={null}>
      {segment === "open" && (
        <OrdersSection
          openOrders={data.openOrders}
          tradeAccounts={data.tradeAccounts}
          loading={data.listsLoading}
          error={data.listsError}
          onRetry={data.refresh}
          labelOf={data.labelOf}
          venueName={data.venueName}
          cancelingIds={data.cancelingIds}
          onCancel={data.cancel}
        />
      )}

      {segment === "records" && (
        <StrategyRecordsSection
          records={data.strategyRecords}
          loading={data.listsLoading}
          error={data.listsError}
          onRetry={data.refresh}
          venueName={data.venueName}
        />
      )}

      {segment === "fills" && (
        <TradesSection
          fills={data.fills}
          records={data.records}
          loading={data.listsLoading}
          error={data.listsError}
          onRetry={data.refresh}
          labelOf={data.labelOf}
          venueName={data.venueName}
        />
      )}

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
