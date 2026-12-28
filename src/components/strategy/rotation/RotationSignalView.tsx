import React, { useMemo, useState } from "react";
import { useFixedVirtualList } from "../../../hooks/useFixedVirtualList";
import { Badge } from "../../ui";
import { fmtFixed, fmtPrice, fmtQty, fmtSignedUsdEv, fmtUsd, fmtUsdCompact } from "../../../lib/format";
import type { RotationSignalReport, RotationSignalRow } from "../../../lib/types";
import { KvCard, KvRow } from "../SignalKv";
import {
  EmptyTableRow,
  ExpandableChevronCell,
  SignalKpiTile,
  SignalTableShell,
  VerdictBanner,
  VirtualSpacerRow,
  expandRowKeyDown,
  useFocusSymbolScroll,
  type SignalColumnSpec,
} from "../shared/SignalTablePrimitives";

type RotationSignalViewProps = {
  legs: string;
  report: RotationSignalReport;
  focusSymbol?: string | null;
  embedded?: boolean;
};

const ROTATION_COLUMNS: readonly SignalColumnSpec[] = [
  { label: "排名", colClassName: "w-[7%]", className: "py-2 pl-3 pr-2 font-medium whitespace-nowrap" },
  { label: "标的", colClassName: "w-[11%]", className: "py-2 px-2 font-medium whitespace-nowrap" },
  { label: "方向", colClassName: "w-[10%]", className: "py-2 px-2 font-medium whitespace-nowrap" },
  { label: "净年化", colClassName: "w-[10%]", className: "py-2 px-2 font-medium whitespace-nowrap" },
  { label: "毛年化", colClassName: "w-[9%]", className: "py-2 px-2 font-medium whitespace-nowrap" },
  { label: "安全杠杆", colClassName: "w-[9%]", className: "py-2 px-2 font-medium whitespace-nowrap" },
  { label: "安全走廊", colClassName: "w-[10%]", className: "py-2 px-2 font-medium whitespace-nowrap" },
  { label: "深度成本", colClassName: "w-[11%]", className: "py-2 px-2 font-medium whitespace-nowrap" },
  { label: "回本时长", colClassName: "w-[11%]", className: "py-2 px-2 font-medium whitespace-nowrap" },
  { label: "状态", colClassName: "w-[12%]", className: "py-2 pl-2 pr-3 font-medium whitespace-nowrap" },
];

const fmtPx = (v: number | null | undefined) => (v == null || !Number.isFinite(v) || v <= 0 ? "—" : `$${fmtPrice(v)}`);

function fmtRate1h(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return "—";
  return fmtFixed(v, Math.abs(v) > 0 && Math.abs(v) < 0.1 ? 3 : 2, "", true);
}

function isMissingDepthOrBook(row: RotationSignalRow): boolean {
  return row.hasFreshBook === false || row.depthCostBps == null || !Number.isFinite(row.depthCostBps);
}

export function isRowUnfeasible(row: RotationSignalRow): boolean {
  if (row.tradable || isMissingDepthOrBook(row)) return false;
  const netBps = row.expectedNetBps;
  const diffH = row.diffusionHorizonHours;
  return (
    netBps == null || !Number.isFinite(netBps) || netBps < 0 || row.breakevenHours == null ||
    (diffH != null && Number.isFinite(diffH) && diffH > 0 && row.breakevenHours > diffH)
  );
}

export function shortBlockLabel(row: RotationSignalRow): string {
  const hasReason = (needle: string) => row.blockReasons.some((s) => s.includes(needle));
  // Tier 2 (Data completeness): 缺盘口 > 深度缺
  if (row.hasFreshBook === false || hasReason("盘口缺失") || hasReason("过期")) return "缺盘口";
  if (row.depthCostBps == null || !Number.isFinite(row.depthCostBps) || hasReason("深度不足")) return "深度缺";
  // Tier 3 (Economic feasibility): 无正差 > 无法回本
  if ((row.grossAprPct != null && Number.isFinite(row.grossAprPct) && row.grossAprPct <= 0) || hasReason("毛年化")) return "无正差";
  if (isRowUnfeasible(row) || hasReason("回本") || hasReason("预期净值")) return "无法回本";
  // Tier 4 (Risk & parameter gates, scanning all blockReasons): 超走廊 > 走廊不足 > 基差大 > 仓位小 > 年化低 > 风控拦截
  if (hasReason("极端滑点") || hasReason("偿付")) return "超走廊";
  if (hasReason("安全走廊") || hasReason("走廊")) return "走廊不足";
  if (hasReason("基差")) return "基差大";
  if (hasReason("最小下单") || hasReason("步长")) return "仓位小";
  if (hasReason("净年化")) return "年化低";
  return "风控拦截";
}

const makerWayLabel = (raw: string) =>
  raw === "A 腿 Maker" ? "A 腿 Maker + B 腿 Taker" : raw === "B 腿 Maker" ? "A 腿 Taker + B 腿 Maker" : raw || "—";

export function buildRotationVerdict(row: RotationSignalRow, unfeasible: boolean): string {
  const spreadStr = fmtRate1h(row.grossSpread1hBps);
  const costStr = fmtFixed(row.effectiveCostBps, 1, " bps");
  if (row.isActiveHolding) {
    return `持仓中：当前实盘持仓 ${fmtQty(row.activeHoldingQty)} ${row.symbol}（约 $${fmtFixed(row.activeHoldingNotionalUsd, 0)}，实际杠杆 ${fmtFixed(row.activeEffectiveLeverage, 1, "x")}），按指数衰减模型持续评估平仓与换仓时机`;
  }
  if (row.tradable) {
    return `可开仓：每小时净赚 ${spreadStr} bps 费率差，按指数衰减估算约 ${fmtFixed(row.breakevenHours, 1, " 小时")}覆盖 ${costStr} 开平成本，建议持仓 ${fmtFixed(row.optimalHoldHours, 1, " 小时")}`;
  }
  if (row.hasFreshBook === false) return `无法开仓：${row.blockReasons.join("；") || "盘口缺失或过期，无法评估深度成本"}`;
  if (row.depthCostBps == null || !Number.isFinite(row.depthCostBps)) {
    return `无法开仓：${row.blockReasons.join("；") || "实时盘口深度不足，无法评估深度成本"}`;
  }
  if (row.grossAprPct != null && Number.isFinite(row.grossAprPct) && row.grossAprPct <= 0) {
    return `无法开仓：${row.blockReasons.join("；") || "双腿费率差无正向收益"}`;
  }
  if (unfeasible) {
    const ev = row.expectedNetUsd;
    const evDesc =
      ev != null && Number.isFinite(ev) && ev < -1e-6
        ? `预计亏损 ${ev > -0.005 ? "<$0.01" : fmtUsd(Math.abs(ev))}`
        : `预计净赚 ${fmtSignedUsdEv(ev)}`;
    return `无法开仓：每小时净费率差 ${spreadStr} bps，按指数衰减估算覆盖不了 ${costStr} 开平总成本，${evDesc}${row.blockReasons.length > 0 ? `（${row.blockReasons.join("；")}）` : ""}`;
  }
  return `无法开仓：${row.blockReasons.join("；") || "未通过风控门槛"}`;
}

function StatusBadge({ row }: { row: RotationSignalRow }) {
  if (row.isActiveHolding) return <Badge tone="up">持仓中</Badge>;
  if (row.tradable) return <Badge tone="up">可开仓</Badge>;
  return <span title={row.blockReasons.join("；")}><Badge tone="warn">{shortBlockLabel(row)}</Badge></span>;
}

const ROT_TILE_CLS = "rounded-ds-md border border-ds-line bg-ds-panel px-3.5 py-2.5 min-w-0";

export default function RotationSignalView({ legs, report, focusSymbol, embedded = false }: RotationSignalViewProps) {
  const [expandedSymbol, setExpandedSymbol] = useState<string | null>(focusSymbol ?? null);
  const hasExpandedRow = expandedSymbol != null;
  const bestRow = report.bestSymbol ? (report.rows.find((r) => r.symbol === report.bestSymbol) ?? null) : null;
  const virtual = useFixedVirtualList(report.rows.length, 40, { threshold: hasExpandedRow ? Number.POSITIVE_INFINITY : 120, overscan: 12 });
  const rowRefs = useFocusSymbolScroll(report.rows, focusSymbol, virtual.scrollToIndex, setExpandedSymbol, undefined, virtual.containerRef);
  const hasHolding = useMemo(() => report.rows.some((r) => r.isActiveHolding), [report.rows]);
  const tradableRanks = useMemo(() => {
    let rank = 0;
    return report.rows.map((r) => (r.tradable && !r.isActiveHolding ? ++rank : 0));
  }, [report.rows]);

  return (
    <div className="h-full flex flex-col min-h-0 gap-2.5">
      {!embedded && (
        <div className="shrink-0 flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-ds-line">
          <div className="flex flex-wrap items-center gap-2.5">
            <div className="text-base font-semibold text-ds-text-1">信号数据</div>
            <Badge variant="tag" tone="neutral">{legs}</Badge>
            <span className="text-xs text-ds-text-3">按 24h 生存窗净年化排序</span>
          </div>
        </div>
      )}

      <div className="shrink-0 grid grid-cols-2 lg:grid-cols-4 gap-2.5">
        <SignalKpiTile label="共同标的池" className={ROT_TILE_CLS}>
          <div className="mt-1 num text-base font-semibold text-ds-text-1">{report.totalCommon}</div>
          <div className="mt-0.5 text-xs text-ds-text-3 truncate">全部纳入实时费率扫描</div>
        </SignalKpiTile>
        <SignalKpiTile label="当前可交易" className={ROT_TILE_CLS}>
          <div className={`mt-1 num text-base font-semibold ${report.tradableCount > 0 ? "text-ds-up" : "text-ds-text-1"}`}>{report.tradableCount}</div>
          <div className="mt-0.5 text-xs text-ds-text-3 truncate">{hasHolding ? "含达标持仓 · " : ""}拦截 {Math.max(0, report.totalCommon - report.tradableCount)} 个</div>
        </SignalKpiTile>
        <SignalKpiTile label="首选最优标的" className={ROT_TILE_CLS}>
          <div
            className="mt-1 text-base font-semibold text-ds-text-1 truncate"
            title={report.bestSymbol && bestRow ? `${report.bestSymbol} · ${bestRow.directionLabel}` : "暂无可交易"}
          >
            {report.bestSymbol && bestRow ? `${report.bestSymbol} · ${bestRow.directionLabel}` : "暂无可交易"}
          </div>
          <div
            className="mt-0.5 text-xs num text-ds-text-3 truncate"
            title={report.bestSymbol && bestRow ? `净年化 ${fmtFixed(bestRow.netAprPct, 1, "%", true)} · ${fmtFixed(bestRow.breakevenHours, 1, "h")} 回本` : "等待费率差扩大"}
          >
            {report.bestSymbol && bestRow ? `净年化 ${fmtFixed(bestRow.netAprPct, 1, "%", true)} · ${fmtFixed(bestRow.breakevenHours, 1, "h")} 回本` : "等待费率差扩大"}
          </div>
        </SignalKpiTile>
        <SignalKpiTile label="排序规则" className={ROT_TILE_CLS}>
          <div className="mt-1 text-base font-semibold text-ds-text-1 truncate">24h 生存窗净年化</div>
          <div className="mt-0.5 text-xs text-ds-text-3 truncate" title="仅缺盘口/深度时隐藏数值，无法回本如实显示负净年化">缺盘口/深度时隐藏数值</div>
        </SignalKpiTile>
      </div>

      <SignalTableShell
        containerRef={virtual.containerRef}
        onScroll={virtual.onScroll}
        columns={ROTATION_COLUMNS}
        useColGroup
        disableVirtualization={hasExpandedRow}
        tableClassName="w-full table-fixed min-w-[960px] text-left border-separate border-spacing-0 text-xs [&_tbody>tr>td]:border-b [&_tbody>tr>td]:border-ds-line/55"
        theadClassName="bg-ds-panel-2"
        headerRowClassName="text-[11px] text-ds-text-3 bg-ds-panel-2"
      >
        <tbody>
          {report.rows.length === 0 ? (
            <EmptyTableRow colSpan={10} message="暂无共同标的信号数据" />
          ) : (
            <>
              <VirtualSpacerRow colSpan={10} height={virtual.window.offsetBefore} />
              {report.rows.slice(virtual.window.start, virtual.window.end).map((row, sliceIdx) => {
                const idx = virtual.window.start + sliceIdx;
                const expanded = expandedSymbol === row.symbol;
                const unfeasible = isRowUnfeasible(row);
                const missingDepth = isMissingDepthOrBook(row);
                const rankNum = tradableRanks[idx];
                const normNetApr = Number.isFinite(row.netAprPct) && Math.abs(row.netAprPct) < 0.05 ? 0 : row.netAprPct;
                const netAprCls = missingDepth ? "text-ds-text-3" : Number.isFinite(normNetApr) && normNetApr > 0 ? "text-ds-up" : Number.isFinite(normNetApr) && normNetApr < 0 ? "text-ds-down" : "text-ds-text-3";
                const netTone = missingDepth ? "muted" : row.expectedNetUsd != null && Number.isFinite(row.expectedNetUsd) && row.expectedNetUsd < -1e-6 ? "down" : row.expectedNetUsd != null && Number.isFinite(row.expectedNetUsd) && row.expectedNetUsd > 1e-6 ? "up" : "muted";
                const corridorText = fmtFixed(row.corridorPct, 2, "%");
                return (
                  <React.Fragment key={row.symbol}>
                    <tr
                      ref={(el) => { if (el) rowRefs.current.set(row.symbol, el); else rowRefs.current.delete(row.symbol); }}
                      tabIndex={0}
                      aria-expanded={expanded}
                      onClick={() => setExpandedSymbol(expanded ? null : row.symbol)}
                      onKeyDown={(e) => expandRowKeyDown(e, () => setExpandedSymbol(expanded ? null : row.symbol))}
                      className={`border-b border-ds-line/55 hover:bg-ds-hover/50 cursor-pointer transition-colors ds-focus-ring ${expanded ? "bg-ds-hover/40" : ""} ${!row.tradable && !row.isActiveHolding ? "opacity-85" : ""}`}
                    >
                      <td className={`py-2.5 pl-3 pr-2 num whitespace-nowrap overflow-hidden ${row.tradable || row.isActiveHolding ? "font-semibold text-ds-text-1" : "text-ds-text-3"}`}>
                        {row.isActiveHolding ? <Badge tone="up">持仓</Badge> : rankNum > 0 ? `#${rankNum}` : "—"}
                      </td>
                      <td className="py-2.5 px-2 font-semibold text-ds-text-1 whitespace-nowrap overflow-hidden">
                        <ExpandableChevronCell expanded={expanded} label={row.symbol} textClassName="num" />
                      </td>
                      <td className="py-2.5 px-2 text-ds-text-2 whitespace-nowrap overflow-hidden truncate" title={row.directionLabel}>{row.directionLabel}</td>
                      <td className={`py-2.5 px-2 num font-semibold whitespace-nowrap overflow-hidden ${netAprCls}`}>{missingDepth ? "—" : fmtFixed(row.netAprPct, 1, "%", true)}</td>
                      <td className="py-2.5 px-2 num text-ds-text-2 whitespace-nowrap overflow-hidden">{fmtFixed(row.grossAprPct, 1, "%", true)}</td>
                      <td className="py-2.5 px-2 num text-ds-text-2 whitespace-nowrap overflow-hidden">{fmtFixed(row.safeLeverage, 0, "x")}</td>
                      <td className="py-2.5 px-2 num text-ds-text-2 whitespace-nowrap overflow-hidden">{corridorText === "—" ? "—" : `±${corridorText}`}</td>
                      <td className="py-2.5 px-2 num text-ds-text-2 whitespace-nowrap overflow-hidden">{row.hasFreshBook === false ? "—" : fmtFixed(row.depthCostBps, 1, " bps")}</td>
                      <td className={`py-2.5 px-2 num whitespace-nowrap overflow-hidden ${unfeasible || missingDepth ? "text-ds-text-3" : "text-ds-text-1"}`}>{missingDepth ? "—" : unfeasible ? "无法回本" : fmtFixed(row.breakevenHours, 1, "h")}</td>
                      <td className="py-2.5 pl-2 pr-3 whitespace-nowrap overflow-hidden"><StatusBadge row={row} /></td>
                    </tr>
                    {expanded && (
                      <tr className="bg-ds-bg-2/75 border-b border-ds-line">
                        <td colSpan={10} className="px-4 py-3">
                          <div className="space-y-2.5">
                            <VerdictBanner tone={row.isActiveHolding || row.tradable ? "up" : "warn"} className="leading-relaxed">
                              {buildRotationVerdict(row, unfeasible)}
                            </VerdictBanner>
                            <div className="grid grid-cols-1 lg:grid-cols-3 gap-3 text-xs">
                              <KvCard title="收支账本" sub="能不能赚">
                                <KvRow label="A / B 腿 1h 费率" value={`${fmtRate1h(row.rateA1hBps)} / ${fmtRate1h(row.rateB1hBps)} bps/h（净 ${fmtRate1h(row.grossSpread1hBps)}）`} tone={row.tradable ? "up" : "default"} />
                                <KvRow label="开平总成本" value={`${fmtFixed(row.effectiveCostBps, 1, " bps")}（手续费 ${fmtFixed(row.roundTripFeeBps, 1)} + 滑点 ${row.hasFreshBook === false ? "—" : fmtFixed(row.depthCostBps, 1)}）`} />
                                <KvRow label="回本 / 建议持仓" value={missingDepth ? "—" : unfeasible ? "无法回本" : `${fmtFixed(row.breakevenHours, 1, "h")} 回本 · 建议拿 ${fmtFixed(row.optimalHoldHours, 1, "h")}`} tone={unfeasible ? "warn" : "default"} />
                                <KvRow label="预计单次净赚" value={missingDepth ? "—" : `${fmtSignedUsdEv(row.expectedNetUsd)}（${fmtFixed(row.expectedNetBps, 1, " bps", true)}）`} tone={netTone} />
                              </KvCard>
                              <KvCard title="仓位与防爆" sub="安不安全">
                                <KvRow label="当前标记价" value={fmtPx(row.markPx)} />
                                {row.isActiveHolding && (
                                  <KvRow
                                    label="当前实盘持仓"
                                    value={`${row.activeHoldingNotionalUsd != null && Number.isFinite(row.activeHoldingNotionalUsd) ? `$${fmtFixed(row.activeHoldingNotionalUsd, 0)}` : "—"}（${fmtQty(row.activeHoldingQty)} ${row.symbol} · ${fmtFixed(row.activeEffectiveLeverage, 1, "x")}）`}
                                    tone="up"
                                  />
                                )}
                                <KvRow
                                  label={row.isActiveHolding ? "新开目标仓位（L2）" : "单腿仓位"}
                                  value={`${row.targetNotionalUsd != null && Number.isFinite(row.targetNotionalUsd) ? `$${fmtFixed(row.targetNotionalUsd, 0)}` : "—"}（${fmtQty(row.targetQty)} ${row.symbol} · ${fmtFixed(row.safeLeverage, 0, "x")}）`}
                                />
                                <KvRow label="安全波动区间" value={`${fmtPx(row.lowerLiqPx)} ~ ${fmtPx(row.upperLiqPx)} (±${fmtFixed(row.corridorPct, 2, "%")})`} />
                                <KvRow label="触发保护平仓" value={row.closeCorridorPct != null && Number.isFinite(row.closeCorridorPct) ? `涨跌超 ±${fmtFixed(row.closeCorridorPct, 2, "%")} 自动平仓` : "—"} />
                              </KvCard>
                              <KvCard title="盘口与成交" sub="好不好进出">
                                <KvRow label="当前实时基差" value={fmtFixed(row.basisBps, 2, " bps", true)} />
                                <KvRow label="挂单方式" value={makerWayLabel(row.makerLegLabel)} />
                                <KvRow label="24h 较薄腿成交额" value={fmtUsdCompact(row.volume24hUsd)} />
                                <KvRow label="下期预测年化" value={row.nextAprPct != null && Number.isFinite(row.nextAprPct) ? fmtFixed(row.nextAprPct, 1, "%", true) : "—"} />
                              </KvCard>
                            </div>
                          </div>
                        </td>
                      </tr>
                    )}
                  </React.Fragment>
                );
              })}
              <VirtualSpacerRow colSpan={10} height={virtual.window.offsetAfter} />
            </>
          )}
        </tbody>
      </SignalTableShell>
    </div>
  );
}
