import React from "react";
import { Badge, DataTable, EmptyState, SymbolLabel } from "../ui";
import PageState from "../PageState";
import { fmtPct, fmtTimeSmart, fmtUsd } from "../../lib/format";
import type { StrategyRecord } from "../../lib/types";

export const KIND_LABEL: Record<string, string> = {
  spread: "均值回归",
};

export const REASON_LABEL: Record<string, string> = {
  signal_close: "信号平仓",
  reversion: "均值回归",
  mean_reversion: "均值回归",
  mean_revert: "均值回归",
  orphan_flatten: "敞口补平",
  manual: "手动平仓",
  manual_strategy_close: "策略平仓",
};

function fmtDuration(openedAt: number, closedAt: number): string {
  const sec = Math.max(0, Math.round((closedAt - openedAt) / 1000));
  if (sec < 60) return `${sec}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m ${sec % 60}s`;
  const hr = Math.floor(min / 60);
  return `${hr}h ${min % 60}m`;
}

export default function StrategyRecordsSection({
  records,
  loading,
  error,
  onRetry,
  venueName,
}: {
  records: StrategyRecord[];
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  venueName: (id: string) => string;
}) {
  if (loading) {
    return <PageState loading loadingText="加载策略记录…" />;
  }
  if (error) {
    return <PageState error={`策略记录加载失败：${error}`} onRetry={onRetry} />;
  }

  return records.length === 0 ? (
    <EmptyState>暂无策略记录 — 策略完成一轮开平仓后，完整收益明细会记录在这里。</EmptyState>
  ) : (
    <DataTable
      headers={["完成时间", "策略", "标的 · 双所", "持仓时长", "成交额", "手续费", "净收益", "结束方式"]}
      minWidth={860}
      colWidths={["12%", "11%", "22%", "10%", "11%", "10%", "13%", "11%"]}
      rows={records.map((r) => {
        const pnlCls =
          r.netPnlUsd > 0 ? "text-ds-up" : r.netPnlUsd < 0 ? "text-ds-down" : "text-ds-text-1";
        return [
          <span key="t" className="num whitespace-nowrap">{fmtTimeSmart(r.closedAt)}</span>,
          <span key="st" className="block truncate font-medium">
            {KIND_LABEL[r.strategyKind] ?? r.strategyKind}
          </span>,
          <span key="sym" className="block truncate">
            <SymbolLabel symbol={r.symbol} showQuote={false} />
            <span className="block text-xs text-ds-text-2 truncate">
              {venueName(r.exchangeA)} ↔ {venueName(r.exchangeB)}
            </span>
          </span>,
          <span key="dur" className="num whitespace-nowrap">{fmtDuration(r.openedAt, r.closedAt)}</span>,
          <span key="not" className="num font-medium whitespace-nowrap">{fmtUsd(r.notionalUsd)}</span>,
          <span key="fee" className="num whitespace-nowrap">{fmtUsd(r.feeUsd)}</span>,
          <span key="pnl" className={`num font-medium whitespace-nowrap ${pnlCls}`}>
            <span className="block">{fmtUsd(r.netPnlUsd, true)}</span>
            <span className="block text-xs">{fmtPct(r.returnPct, 2, true)}</span>
          </span>,
          <span key="res" className="whitespace-nowrap">
            <Badge variant="tag" tone={r.closeReason === "orphan_flatten" ? "warn" : "neutral"}>
              {REASON_LABEL[r.closeReason] ?? r.closeReason}
            </Badge>
          </span>,
        ];
      })}
    />
  );
}
