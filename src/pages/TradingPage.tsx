import React, { useLayoutEffect, useMemo, useState } from "react";
import { RefreshButton, SegmentedControl, StatCard } from "../components/ui";
import {
  useTradingData,
  type CloseTarget,
  type PositionRow,
} from "../hooks/useTradingData";
import CloseConfirm from "../components/trading/CloseConfirm";
import OrdersSection from "../components/trading/OrdersSection";
import PositionsSection from "../components/trading/PositionsSection";
import ProtectionModal from "../components/trading/ProtectionModal";
import StrategyRecordsSection from "../components/trading/StrategyRecordsSection";
import TradesSection from "../components/trading/TradesSection";
import { fmtUsd } from "../lib/format";
import { useShellActions } from "../store/useShellActions";

type Segment = "positions" | "open" | "records" | "fills";

export default function TradingPage() {
  const data = useTradingData();
  const [segment, setSegment] = useState<Segment>("positions");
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
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [register, unregister, segment, segmentOptions, data.manualRefreshing, data.refreshManual]);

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
        if (f.fee != null) fees += Math.abs(f.fee);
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
    const unrealized = data.positions.reduce((s, p) => s + p.unrealizedPnl, 0);
    return { volume, fees, fillCount, realized, roundCount, unrealized };
  }, [data.fills, data.strategyRecords, data.positions]);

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
          sub={`今日 ${stats.roundCount} 轮 · 未实现 ${fmtUsd(stats.unrealized, true)}`}
          tone={stats.realized > 0 ? "profit" : stats.realized < 0 ? "loss" : "default"}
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
          tradable={data.tradable}
          venueName={data.venueName}
          strategyFor={data.strategyFor}
          expandedKey={expandedKey}
          onToggleExpand={(key) => setExpandedKey((cur) => (cur === key ? null : key))}
          onClose={askClose}
          onProtect={setProtectTarget}
          onCloseStrategy={data.closeStrategy}
          closingStrategyId={data.closingStrategyId}
          cancelingId={data.cancelingId}
          onCancelOrder={(o) => void data.cancel(o)}
        />
      )}

      {segment === "open" && (
        <OrdersSection
          openOrders={data.openOrders}
          tradeAccounts={data.tradeAccounts}
          loading={data.listsLoading}
          error={data.listsError}
          onRetry={data.refresh}
          labelOf={data.labelOf}
          venueName={data.venueName}
          cancelingId={data.cancelingId}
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

      <CloseConfirm target={closeTarget} onClose={() => setCloseTarget(null)} onSuccess={data.refresh} />
      <ProtectionModal target={protectTarget} openOrders={data.openOrders} onClose={() => setProtectTarget(null)} onSaved={data.refresh} />
    </div>
  );
}
