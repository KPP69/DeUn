import { Badge, DataTable, SymbolLabel, Tooltip } from "../ui";
import { fmtFeeUsd, fmtPct, fmtTimeSmart, fmtUsd } from "../../lib/format";
import type { StrategyRecord } from "../../lib/types";
import { TradingTableSection } from "./tradingShared";

export const KIND_LABEL: Record<string, string> = {
  spread: "均值回归",
  rotation: "费率轮换",
};

export const REASON_LABEL: Record<string, string> = {
  signal_close: "信号平仓",
  signal_close_partial: "部分信号平仓",
  auto_flat_reconcile: "自动归零平仓",
  reversion: "均值回归",
  mean_reversion: "均值回归",
  mean_revert: "均值回归",
  orphan_flatten: "敞口补平",
  manual: "手动平仓",
  manual_strategy_close: "策略平仓",
  corridor_breach: "突破价格走廊",
  adverse_basis_stop: "逆向基差止损",
  negative_funding: "费率转负退出",
  stale_yield_escape: "低收益久持退出",
  take_profit: "达到止盈目标",
  omega_elastic_tp: "弹性止盈",
  breakeven_decay: "保本衰减退出",
  migration_switch: "费率迁移轮换",
  arbiter_preempt: "跨策略优先让位",
  max_hold: "到达最大持仓",
  external_flat: "外部平仓归零",
  imbalance_reconcile: "不平衡补平",
  emergency_stop: "紧急停止",
  risk_stop: "风控止损",
};

/** Map canonical keys and legacy verbose DB sentences to a canonical close-reason key. */
export function canonicalCloseReasonKey(raw: string): string {
  if (REASON_LABEL[raw]) return raw;
  if (raw.includes("费率差反转")) return "negative_funding";
  if (raw.includes("平仓走廊")) return "corridor_breach";
  if (raw.includes("浮盈止盈")) return "take_profit";
  if (raw.includes("净年化低于门槛")) return "breakeven_decay";
  if (raw.includes("迁移回本") || raw.includes("更优标的")) return "migration_switch";
  if (raw.includes("轮换周期上限")) return "max_hold";
  if (raw.includes("保护单或外部已平仓") || raw.includes("外部平仓")) return "external_flat";
  if (raw.includes("不平衡") || raw.includes("重试")) return "imbalance_reconcile";
  if (raw.includes("孤儿") || raw.includes("单腿")) return "orphan_flatten";
  return raw;
}

/** Normalize canonical keys and legacy verbose DB sentences into compact labels. */
function formatCloseReason(raw: string): string {
  const key = canonicalCloseReasonKey(raw);
  return REASON_LABEL[key] ?? raw;
}

function closeReasonTone(raw: string): "up" | "info" | "warn" | "down" | "neutral" {
  if (
    raw === "take_profit" ||
    raw === "omega_elastic_tp" ||
    raw.startsWith("reversion") ||
    raw === "mean_reversion" ||
    raw === "mean_revert" ||
    raw.includes("浮盈止盈")
  ) {
    return "up";
  }
  if (
    raw === "migration_switch" ||
    raw === "arbiter_preempt" ||
    raw.startsWith("signal_close") ||
    raw === "auto_flat_reconcile" ||
    raw.includes("迁移回本") ||
    raw.includes("更优标的")
  ) {
    return "info";
  }
  if (
    raw === "orphan_flatten" ||
    raw === "imbalance_reconcile" ||
    raw === "breakeven_decay" ||
    raw === "max_hold" ||
    raw === "negative_funding" ||
    raw === "stale_yield_escape" ||
    raw.includes("费率差反转") ||
    raw.includes("净年化低于门槛") ||
    raw.includes("轮换周期上限")
  ) {
    return "warn";
  }
  if (
    raw === "corridor_breach" ||
    raw === "adverse_basis_stop" ||
    raw === "emergency_stop" ||
    raw === "risk_stop" ||
    raw.includes("平仓走廊")
  ) {
    return "down";
  }
  return "neutral";
}

function fmtDuration(openedAt: number, closedAt: number): string {
  if (!Number.isFinite(openedAt) || !Number.isFinite(closedAt) || openedAt <= 0 || closedAt < openedAt) return "—";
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
  return (
    <TradingTableSection
      loading={loading}
      loadingText="加载策略记录…"
      error={error}
      errorPrefix="策略记录加载失败："
      stalePrefix="策略记录刷新暂时失败（保留上次数据）："
      onRetry={onRetry}
      isEmpty={records.length === 0}
      emptyMessage="暂无策略记录 — 策略完成一轮开平仓后，完整收益明细会记录在这里。"
    >
      <DataTable
        headers={["完成时间", "策略", "标的 · 双所", "持仓时长", "成交额", "手续费", "净收益", "结束方式"]}
        minWidth={920}
        colWidths={["13%", "9%", "20%", "9%", "11%", "9%", "14%", "15%"]}
        rows={records.map((r) => {
          const pnlCls =
            !Number.isFinite(r.netPnlUsd) || Math.abs(r.netPnlUsd) < 0.005
              ? "text-ds-text-1"
              : r.netPnlUsd > 0
                ? "text-ds-up"
                : "text-ds-down";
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
            <Tooltip
              key="not"
              content={(() => {
                const ck = canonicalCloseReasonKey(r.closeReason);
                return ck === "orphan_flatten" ||
                  ck === "signal_close_partial" ||
                  ck === "imbalance_reconcile"
                  ? `单腿名义 ${fmtUsd(r.notionalUsd)}（单边开平 2 腿总成交额）`
                  : `单腿名义 ${fmtUsd(r.notionalUsd)}（开平 4 腿总成交额）`;
              })()}
            >
              <span className="num font-medium whitespace-nowrap">
                {fmtUsd(
                  r.notionalUsd *
                    ((() => {
                      const ck = canonicalCloseReasonKey(r.closeReason);
                      return ck === "orphan_flatten" ||
                        ck === "signal_close_partial" ||
                        ck === "imbalance_reconcile"
                        ? 2
                        : 4;
                    })()),
                )}
              </span>
            </Tooltip>,
            <span key="fee" className="num whitespace-nowrap">{fmtFeeUsd(r.feeUsd)}</span>,
            <span key="pnl" className={`num font-medium whitespace-nowrap ${pnlCls}`}>
              <span className="block">{fmtUsd(r.netPnlUsd, true)}</span>
              <span className="block text-xs">{fmtPct(r.returnPct, 2, true)}</span>
            </span>,
            <Tooltip key="res" content={r.closeReason}>
              <span className="block max-w-full min-w-0">
                <Badge
                  variant="tag"
                  tone={closeReasonTone(r.closeReason)}
                  className="max-w-full"
                >
                  {formatCloseReason(r.closeReason)}
                </Badge>
              </span>
            </Tooltip>,
          ];
        })}
      />
    </TradingTableSection>
  );
}
