import React, { useEffect, useMemo, useRef, useState } from "react";
import { useFixedVirtualList } from "../../../hooks/useFixedVirtualList";
import { Badge, Icon } from "../../ui";
import {
  fmtFixed,
  fmtNum1,
  fmtPrice,
  fmtQty,
  fmtSignedUsdEv,
  fmtUsd,
  fmtUsdCompact,
} from "../../../lib/format";
import type { RotationSignalReport, RotationSignalRow } from "../../../lib/types";
import { KvCard, KvRow } from "../SignalKv";

type RotationSignalViewProps = {
  legs: string;
  report: RotationSignalReport;
  focusSymbol?: string | null;
  embedded?: boolean;
};

function fmtPx(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v) || v <= 0) return "—";
  return `$${fmtPrice(v)}`;
}

function fmtRate1h(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return "—";
  const digits = Math.abs(v) > 0 && Math.abs(v) < 0.1 ? 3 : 2;
  return fmtFixed(v, digits, "", true);
}

function isRowUnfeasible(row: RotationSignalRow): boolean {
  if (row.tradable) return false;
  const netBps = row.expectedNetBps;
  const diffH = row.diffusionHorizonHours;
  return (
    netBps == null ||
    !Number.isFinite(netBps) ||
    netBps < 0 ||
    row.breakevenHours == null ||
    (diffH != null && Number.isFinite(diffH) && diffH > 0 && row.breakevenHours > diffH)
  );
}

export function shortBlockLabel(row: RotationSignalRow): string {
  const first = row.blockReasons[0] ?? "";
  if (row.hasFreshBook === false || first.includes("盘口缺失") || first.includes("过期")) {
    return "缺盘口";
  }
  if (
    (row.grossAprPct != null && Number.isFinite(row.grossAprPct) && row.grossAprPct <= 0) ||
    first.includes("毛年化")
  ) {
    return "无正差";
  }
  if (first.includes("极端滑点") || first.includes("偿付")) return "超走廊";
  if (first.includes("深度不足")) return "深度缺";
  if (first.includes("基差")) return "基差大";
  if (first.includes("最小下单") || first.includes("步长")) return "仓位小";
  if (isRowUnfeasible(row) || first.includes("回本") || first.includes("预期净值")) {
    return "无法回本";
  }
  if (first.includes("净年化")) return "年化低";
  return "已拦截";
}

function makerWayLabel(raw: string): string {
  if (raw === "A 腿 Maker") return "A 腿 Maker + B 腿 Taker";
  if (raw === "B 腿 Maker") return "A 腿 Taker + B 腿 Maker";
  return raw || "—";
}

export function buildRotationVerdict(row: RotationSignalRow, unfeasible: boolean): string {
  const spreadStr = fmtRate1h(row.grossSpread1hBps);
  const costStr = fmtFixed(row.effectiveCostBps, 1, " bps");
  if (row.tradable) {
    return `可开仓：每小时净赚 ${spreadStr} bps 费率差，预计 ${fmtFixed(row.breakevenHours, 1, " 小时")}覆盖 ${costStr} 开平成本，建议持仓 ${fmtFixed(row.optimalHoldHours, 1, " 小时")}`;
  }
  if (row.hasFreshBook === false) {
    return `无法开仓：${row.blockReasons.join("；") || "盘口缺失或过期，无法评估深度成本"}`;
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
    const extra = row.blockReasons.length > 0 ? `（${row.blockReasons.join("；")}）` : "";
    return `无法开仓：每小时净费率差 ${spreadStr} bps，覆盖不了 ${costStr} 开平总成本，${evDesc}${extra}`;
  }
  return `无法开仓：${row.blockReasons.join("；") || "未通过风控门槛"}`;
}

function StatusBadge({ row }: { row: RotationSignalRow }) {
  if (row.tradable) {
    return <Badge tone="up">可开仓</Badge>;
  }
  return (
    <span title={row.blockReasons.join("；")}>
      <Badge tone="warn">{shortBlockLabel(row)}</Badge>
    </span>
  );
}

export default function RotationSignalView({
  legs,
  report,
  focusSymbol,
  embedded = false,
}: RotationSignalViewProps) {
  const [expandedSymbol, setExpandedSymbol] = useState<string | null>(focusSymbol ?? null);
  const appliedFocusRef = useRef<string | null>(null);
  const rowRefs = useRef<Map<string, HTMLTableRowElement>>(new Map());
  const bestRow = report.bestSymbol
    ? (report.rows.find((r) => r.symbol === report.bestSymbol) ?? null)
    : null;

  const virtual = useFixedVirtualList(report.rows.length, 40, { threshold: 40, overscan: 12 });
  const scrollToIndex = virtual.scrollToIndex;

  const tradableRanks = useMemo(() => {
    let rank = 0;
    return report.rows.map((r) => (r.tradable ? ++rank : 0));
  }, [report.rows]);

  useEffect(() => {
    if (!focusSymbol) {
      appliedFocusRef.current = null;
      return;
    }
    const key = focusSymbol.toUpperCase();
    if (appliedFocusRef.current === key) return;
    const idx = report.rows.findIndex((r) => r.symbol.toUpperCase() === key);
    if (idx < 0) return;
    const match = report.rows[idx];
    appliedFocusRef.current = key;
    setExpandedSymbol(match.symbol);
    scrollToIndex(idx);
    requestAnimationFrame(() => {
      rowRefs.current.get(match.symbol)?.scrollIntoView?.({ block: "center" });
    });
  }, [focusSymbol, report.rows, scrollToIndex]);

  return (
    <div className="h-full flex flex-col min-h-0 gap-2.5">
      {!embedded && (
        <div className="shrink-0 flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-ds-line">
          <div className="flex flex-wrap items-center gap-2.5">
            <div className="text-base font-semibold text-ds-text-1">信号数据</div>
            <Badge variant="tag" tone="neutral">
              {legs}
            </Badge>
            <span className="text-xs text-ds-text-3">按综合最优自动排序</span>
          </div>
        </div>
      )}

      {/* 4 KPI Tiles */}
      <div className="shrink-0 grid grid-cols-2 lg:grid-cols-4 gap-2.5">
        <div className="rounded-ds-md border border-ds-line bg-ds-panel px-3.5 py-2.5 min-w-0">
          <div className="text-xs text-ds-text-3">共同标的池</div>
          <div className="mt-1 num text-base font-semibold text-ds-text-1">
            {report.totalCommon}
          </div>
          <div className="mt-0.5 text-xs text-ds-text-3 truncate">全部纳入实时费率扫描</div>
        </div>
        <div className="rounded-ds-md border border-ds-line bg-ds-panel px-3.5 py-2.5 min-w-0">
          <div className="text-xs text-ds-text-3">当前可交易</div>
          <div
            className={`mt-1 num text-base font-semibold ${
              report.tradableCount > 0 ? "text-ds-up" : "text-ds-text-1"
            }`}
          >
            {report.tradableCount}
          </div>
          <div className="mt-0.5 text-xs text-ds-text-3 truncate">
            拦截 {Math.max(0, report.totalCommon - report.tradableCount)} 个
          </div>
        </div>
        <div className="rounded-ds-md border border-ds-line bg-ds-panel px-3.5 py-2.5 min-w-0">
          <div className="text-xs text-ds-text-3">首选最优标的</div>
          <div className="mt-1 text-base font-semibold text-ds-text-1 truncate">
            {report.bestSymbol && bestRow
              ? `${report.bestSymbol} · ${bestRow.directionLabel}`
              : "暂无可交易"}
          </div>
          <div className="mt-0.5 text-xs num text-ds-text-3 truncate">
            {report.bestSymbol && bestRow
              ? `净年化 ${fmtFixed(bestRow.netAprPct, 1, "%", true)} · ${fmtFixed(bestRow.breakevenHours, 1, "h")} 回本`
              : "等待费率差扩大"}
          </div>
        </div>
        <div className="rounded-ds-md border border-ds-line bg-ds-panel px-3.5 py-2.5 min-w-0">
          <div className="text-xs text-ds-text-3">排序规则</div>
          <div className="mt-1 text-base font-semibold text-ds-text-1 truncate">
            先保本，再 60/40
          </div>
          <div className="mt-0.5 text-xs text-ds-text-3 truncate">无法回本不显示假年化</div>
        </div>
      </div>

      {/* Full Symbol Table */}
      <div className="flex-1 min-h-0 flex flex-col rounded-ds-md border border-ds-line bg-ds-panel overflow-hidden">
        <div ref={virtual.containerRef} onScroll={virtual.onScroll} className="flex-1 min-h-0 overflow-auto">
          <table className="w-full text-left border-collapse text-xs">
            <thead>
              <tr className="text-[11px] text-ds-text-3 bg-ds-bg-2/55 border-b border-ds-line">
                <th className="py-2 pl-3 pr-2 font-medium w-[58px]">排名</th>
                <th className="py-2 px-2 font-medium w-[100px]">标的</th>
                <th className="py-2 px-2 font-medium w-[84px]">方向</th>
                <th className="py-2 px-2 font-medium w-[92px]">净年化</th>
                <th className="py-2 px-2 font-medium w-[86px]">毛年化</th>
                <th className="py-2 px-2 font-medium w-[80px]">安全杠杆</th>
                <th className="py-2 px-2 font-medium w-[88px]">安全走廊</th>
                <th className="py-2 px-2 font-medium w-[90px]">深度成本</th>
                <th className="py-2 px-2 font-medium w-[92px]">回本时长</th>
                <th className="py-2 pl-2 pr-3 font-medium w-[94px]">状态</th>
              </tr>
            </thead>
            <tbody>
              {report.rows.length === 0 ? (
                <tr>
                  <td colSpan={10} className="py-10 text-center text-xs text-ds-text-3">
                    暂无共同标的信号数据
                  </td>
                </tr>
              ) : (
                <>
                {virtual.window.offsetBefore > 0 && (
                  <tr aria-hidden="true">
                    <td colSpan={10} style={{ height: virtual.window.offsetBefore, padding: 0, border: 0 }} />
                  </tr>
                )}
                {report.rows.slice(virtual.window.start, virtual.window.end).map((row, sliceIdx) => {
                  const idx = virtual.window.start + sliceIdx;
                  const expanded = expandedSymbol === row.symbol;
                  const unfeasible = isRowUnfeasible(row);
                  const rankNum = tradableRanks[idx];
                  const rankLabel = rankNum > 0 ? `#${rankNum}` : "—";
                  const netAprDisplay = unfeasible
                    ? "—"
                    : fmtFixed(row.netAprPct, 1, "%", true);
                  const netAprCls = unfeasible
                    ? "text-ds-text-3"
                    : Number.isFinite(row.netAprPct) && row.netAprPct > 0
                      ? "text-ds-up"
                      : Number.isFinite(row.netAprPct) && row.netAprPct < 0
                        ? "text-ds-down"
                        : "text-ds-text-3";
                  const breakevenDisplay = unfeasible
                    ? "无法回本"
                    : fmtFixed(row.breakevenHours, 1, "h");

                  return (
                    <React.Fragment key={row.symbol}>
                      <tr
                        ref={(el) => {
                          if (el) rowRefs.current.set(row.symbol, el);
                          else rowRefs.current.delete(row.symbol);
                        }}
                        tabIndex={0}
                        aria-expanded={expanded}
                        onClick={() => setExpandedSymbol(expanded ? null : row.symbol)}
                        onKeyDown={(e) => {
                          if (e.key === "Enter" || e.key === " ") {
                            e.preventDefault();
                            setExpandedSymbol(expanded ? null : row.symbol);
                          }
                        }}
                        className={`border-b border-ds-line/55 hover:bg-ds-hover/50 cursor-pointer transition-colors ds-focus-ring ${
                          expanded ? "bg-ds-hover/40" : ""
                        } ${!row.tradable ? "opacity-85" : ""}`}
                      >
                        <td
                          className={`py-2.5 pl-3 pr-2 num whitespace-nowrap ${
                            row.tradable ? "font-semibold text-ds-text-1" : "text-ds-text-3"
                          }`}
                        >
                          {rankLabel}
                        </td>
                        <td className="py-2.5 px-2 font-semibold text-ds-text-1 whitespace-nowrap">
                          <span className="inline-flex items-center gap-1.5">
                            <Icon
                              name={expanded ? "chevron-down" : "chevron-right"}
                              size={12}
                              className="text-ds-text-3 shrink-0"
                            />
                            <span className="num">{row.symbol}</span>
                          </span>
                        </td>
                        <td className="py-2.5 px-2 text-ds-text-2 whitespace-nowrap">
                          {row.directionLabel}
                        </td>
                        <td className={`py-2.5 px-2 num font-semibold whitespace-nowrap ${netAprCls}`}>
                          {netAprDisplay}
                        </td>
                        <td className="py-2.5 px-2 num text-ds-text-2 whitespace-nowrap">
                          {row.grossAprPct != null && Number.isFinite(row.grossAprPct) ? `${fmtNum1(row.grossAprPct)}%` : "—"}
                        </td>
                        <td className="py-2.5 px-2 num text-ds-text-2 whitespace-nowrap">
                          {fmtFixed(row.safeLeverage, 0, "x")}
                        </td>
                        <td className="py-2.5 px-2 num text-ds-text-2 whitespace-nowrap">
                          {fmtFixed(row.corridorPct, 2, "%")}
                        </td>
                        <td className="py-2.5 px-2 num text-ds-text-2 whitespace-nowrap">
                          {row.hasFreshBook === false
                            ? "—"
                            : fmtFixed(row.depthCostBps, 1, " bps")}
                        </td>
                        <td
                          className={`py-2.5 px-2 num whitespace-nowrap ${
                            unfeasible ? "text-ds-text-3" : "text-ds-text-1"
                          }`}
                        >
                          {breakevenDisplay}
                        </td>
                        <td className="py-2.5 pl-2 pr-3 whitespace-nowrap">
                          <StatusBadge row={row} />
                        </td>
                      </tr>
                      {expanded && (
                        <tr className="bg-ds-bg-2/75 border-b border-ds-line">
                          <td colSpan={10} className="px-4 py-3">
                            <div className="space-y-2.5">
                              <div
                                className={`rounded-ds-sm border px-3 py-2 text-xs leading-relaxed ${
                                  row.tradable
                                    ? "border-ds-up/30 bg-ds-up/10 text-ds-up"
                                    : "border-ds-warn/30 bg-ds-warn/10 text-ds-warn"
                                }`}
                              >
                                {buildRotationVerdict(row, unfeasible)}
                              </div>

                              <div className="grid grid-cols-1 md:grid-cols-3 gap-3 text-xs">
                                <KvCard title="收支账本" sub="能不能赚">
                                  <KvRow
                                    label="A / B 腿 1h 费率"
                                    value={`${fmtRate1h(row.rateA1hBps)} / ${fmtRate1h(row.rateB1hBps)} bps/h（净 ${fmtRate1h(row.grossSpread1hBps)}）`}
                                    tone={row.tradable ? "up" : "default"}
                                  />
                                  <KvRow
                                    label="开平总成本"
                                    value={`${fmtFixed(row.effectiveCostBps, 1, " bps")}（手续费 ${fmtFixed(row.roundTripFeeBps, 1)} + 滑点 ${row.hasFreshBook === false ? "—" : fmtFixed(row.depthCostBps, 1)}）`}
                                  />
                                  <KvRow
                                    label="回本 / 建议持仓"
                                    value={
                                      unfeasible
                                        ? "无法回本"
                                        : `${fmtFixed(row.breakevenHours, 1, "h")} 回本 · 建议拿 ${fmtFixed(row.optimalHoldHours, 1, "h")}`
                                    }
                                    tone={unfeasible ? "warn" : "default"}
                                  />
                                  <KvRow
                                    label="预计单次净赚"
                                    value={`${fmtSignedUsdEv(row.expectedNetUsd)}（${fmtFixed(row.expectedNetBps, 1, " bps", true)}）`}
                                    tone={
                                      row.expectedNetUsd != null && Number.isFinite(row.expectedNetUsd) && row.expectedNetUsd < -1e-6
                                        ? "down"
                                        : row.expectedNetUsd != null && Number.isFinite(row.expectedNetUsd) && row.expectedNetUsd >= 0.005
                                          ? "up"
                                          : "muted"
                                    }
                                  />
                                </KvCard>

                                <KvCard title="仓位与防爆" sub="安不安全">
                                  <KvRow label="当前标记价" value={fmtPx(row.markPx)} />
                                  <KvRow
                                    label="单腿仓位"
                                    value={`${row.targetNotionalUsd != null && Number.isFinite(row.targetNotionalUsd) ? `$${fmtFixed(row.targetNotionalUsd, 0)}` : "—"}（${fmtQty(row.targetQty)} ${row.symbol} · ${fmtFixed(row.safeLeverage, 0, "x")}）`}
                                  />
                                  <KvRow
                                    label="安全波动区间"
                                    value={`${fmtPx(row.lowerLiqPx)} ~ ${fmtPx(row.upperLiqPx)}（宽 ${fmtFixed(row.corridorPct, 2, "%")}）`}
                                  />
                                  <KvRow
                                    label="触发保护平仓"
                                    value={row.closeCorridorPct != null && Number.isFinite(row.closeCorridorPct) ? `涨跌超 ±${fmtFixed(row.closeCorridorPct, 2, "%")} 自动平仓` : "—"}
                                  />
                                </KvCard>

                                <KvCard title="盘口与成交" sub="好不好进出">
                                  <KvRow
                                    label="当前实时基差"
                                    value={fmtFixed(row.basisBps, 2, " bps", true)}
                                  />
                                  <KvRow
                                    label="挂单方式"
                                    value={makerWayLabel(row.makerLegLabel)}
                                  />
                                  <KvRow
                                    label="24h 较薄腿成交额"
                                    value={fmtUsdCompact(row.volume24hUsd)}
                                  />
                                  <KvRow
                                    label="下期预测年化"
                                    value={
                                      row.nextAprPct != null && Number.isFinite(row.nextAprPct)
                                        ? fmtFixed(row.nextAprPct, 1, "%", true)
                                        : "—"
                                    }
                                  />
                                </KvCard>
                              </div>
                            </div>
                          </td>
                        </tr>
                      )}
                    </React.Fragment>
                  );
                })}
                {virtual.window.offsetAfter > 0 && (
                  <tr aria-hidden="true">
                    <td colSpan={10} style={{ height: virtual.window.offsetAfter, padding: 0, border: 0 }} />
                  </tr>
                )}
                </>
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
