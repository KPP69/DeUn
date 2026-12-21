import React, { useEffect, useState } from "react";
import { Icon } from "../../ui";
import {
  fmtFixed as fmtFixedBase,
  fmtNum1,
  fmtPrice,
  fmtSig,
  fmtUsd,
  fmtUsdCompact,
} from "../../../lib/format";
import type { RotationSignalReport, RotationSignalRow } from "../../../lib/types";

type RotationSignalViewProps = {
  legs: string;
  report: RotationSignalReport;
  focusSymbol?: string | null;
  embedded?: boolean;
};

export function fmtFixed(
  v: number | null | undefined,
  digits: number,
  suffix = "",
  prefix = "",
): string {
  if (v == null || !Number.isFinite(v)) return "—";
  return `${prefix}${fmtFixedBase(v, digits, suffix)}`;
}

export function fmtSignedUsd(v: number | null | undefined, digits = 2): string {
  if (v == null || !Number.isFinite(v)) return "—";
  if (digits === 2) return fmtUsd(v, false);
  const abs = fmtFixedBase(Math.abs(v), digits);
  return v < 0 && abs !== "0" && !/^0\.0+$/.test(abs) ? `-$${abs}` : `$${abs}`;
}

export function fmtPct1(v: number | null | undefined): string {
  return v != null && Number.isFinite(v) ? `${fmtNum1(v)}%` : "—";
}

export function fmtPrec(v: number | null | undefined, sigFigs = 4): string {
  return fmtSig(v, sigFigs);
}

function fmtPx(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v) || v <= 0) return "—";
  return fmtPrice(v);
}

function shortBlockLabel(reasons: string[]): string {
  const first = reasons[0] ?? "";
  if (first.includes("盘口缺失") || first.includes("过期")) return "缺盘口";
  if (first.includes("回本") || first.includes("预期净值")) return "EV<0";
  if (first.includes("极端滑点") || first.includes("偿付")) return "超走廊";
  if (first.includes("深度不足")) return "深度缺";
  if (first.includes("净年化")) return "年化低";
  if (first.includes("毛年化")) return "无正差";
  if (first.includes("基差")) return "基差大";
  if (first.includes("最小下单") || first.includes("步长")) return "仓位小";
  return "已拦截";
}

function StatusBadge({ row }: { row: RotationSignalRow }) {
  if (row.tradable) {
    return (
      <span className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs font-semibold bg-ds-accent/12 text-ds-accent border border-ds-accent whitespace-nowrap">
        可交易
      </span>
    );
  }
  return (
    <span
      title={row.blockReasons.join("；")}
      className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs text-ds-text-3 border border-ds-line whitespace-nowrap"
    >
      {shortBlockLabel(row.blockReasons)}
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
  const bestRow = report.bestSymbol
    ? (report.rows.find((r) => r.symbol === report.bestSymbol) ?? null)
    : null;

  useEffect(() => {
    if (!focusSymbol) return;
    const match = report.rows.find(
      (r) => r.symbol.toUpperCase() === focusSymbol.toUpperCase(),
    );
    if (match) setExpandedSymbol(match.symbol);
  }, [focusSymbol, report.rows]);

  return (
    <div className="h-full flex flex-col min-h-0 gap-2.5">
      {!embedded && (
        <div className="shrink-0 flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-ds-line">
          <div className="flex flex-wrap items-center gap-2.5">
            <div className="text-base font-semibold text-ds-text-1">信号数据</div>
            <span className="text-xs px-2 py-0.5 rounded-ds-xs font-medium bg-ds-panel-2 text-ds-text-2 border border-ds-line-strong">
              {legs}
            </span>
            <span className="text-xs text-ds-text-3">按综合最优自动排序</span>
          </div>
        </div>
      )}

      {/* 4 KPI Tiles */}
      <div className="shrink-0 grid grid-cols-2 lg:grid-cols-4 gap-2.5">
        <div className="rounded-ds-md border border-ds-line bg-ds-panel px-3 py-2 min-w-0">
          <div className="text-xs text-ds-text-3">共同标的池</div>
          <div className="mt-0.5 flex items-baseline gap-1.5">
            <span className="num text-base font-semibold text-ds-text-1">
              {report.totalCommon}
            </span>
            <span className="text-xs text-ds-text-3 truncate">全部纳入综合排序</span>
          </div>
        </div>
        <div className="rounded-ds-md border border-ds-line bg-ds-panel px-3 py-2 min-w-0">
          <div className="text-xs text-ds-text-3">当前可交易</div>
          <div className="mt-0.5 flex items-baseline gap-1.5">
            <span className="num text-base font-semibold text-ds-up">
              {report.tradableCount}
            </span>
            <span className="text-xs text-ds-text-3 truncate">
              拦截 {Math.max(0, report.totalCommon - report.tradableCount)} 个
            </span>
          </div>
        </div>
        <div className="rounded-ds-md border border-ds-line bg-ds-panel px-3 py-2 min-w-0">
          <div className="text-xs text-ds-text-3">首选最优标的</div>
          <div className="mt-0.5 flex items-baseline gap-1.5 min-w-0">
            {report.bestSymbol && bestRow ? (
              <>
                <span className="text-base font-semibold text-ds-accent shrink-0">
                  {report.bestSymbol}
                </span>
                <span className="text-xs num text-ds-text-3 truncate">
                  净年化 {fmtPct1(bestRow.netAprPct)} · {bestRow.directionLabel}
                </span>
              </>
            ) : (
              <span className="text-base font-semibold text-ds-text-2 truncate">暂无可交易</span>
            )}
          </div>
        </div>
        <div className="rounded-ds-md border border-ds-line bg-ds-panel px-3 py-2 min-w-0">
          <div className="text-xs text-ds-text-3">排序规则</div>
          <div className="mt-0.5 flex items-baseline gap-1.5">
            <span className="text-base font-semibold text-ds-text-1 truncate">保本 60/40（量/费）</span>
          </div>
        </div>
      </div>

      {/* Full Symbol Table (zero filter pills, zero sort selector, inline 3-column expand) */}
      <div className="flex-1 min-h-0 flex flex-col rounded-ds-md border border-ds-line bg-ds-panel overflow-hidden">
        <div className="flex-1 min-h-0 overflow-auto">
          <table className="w-full text-left border-collapse text-xs">
            <thead className="sticky top-0 z-ds-sticky bg-ds-panel-2">
              <tr className="text-ds-text-3 border-b border-ds-line">
                <th className="py-2.5 px-3 font-medium w-12">排名</th>
                <th className="py-2.5 px-3 font-medium">标的</th>
                <th className="py-2.5 px-3 font-medium">方向</th>
                <th className="py-2.5 px-3 font-medium">净年化</th>
                <th className="py-2.5 px-3 font-medium">毛年化</th>
                <th className="py-2.5 px-3 font-medium">安全杠杆</th>
                <th className="py-2.5 px-3 font-medium">安全走廊</th>
                <th className="py-2.5 px-3 font-medium">深度成本</th>
                <th className="py-2.5 px-3 font-medium">回本时长</th>
                <th className="py-2.5 px-3 font-medium">状态</th>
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
                report.rows.map((row, idx) => {
                  const expanded = expandedSymbol === row.symbol;
                  return (
                    <React.Fragment key={row.symbol}>
                      <tr
                        onClick={() => setExpandedSymbol(expanded ? null : row.symbol)}
                        className="border-b border-ds-line/60 hover:bg-ds-hover cursor-pointer transition-colors"
                      >
                        <td className="py-2.5 px-3 num text-ds-text-3">#{idx + 1}</td>
                        <td className="py-2.5 px-3 font-semibold text-ds-text-1">
                          <span className="inline-flex items-center gap-1.5">
                            <Icon
                              name={expanded ? "chevron-down" : "chevron-right"}
                              size={12}
                              className="text-ds-text-3"
                            />
                            {row.symbol}
                          </span>
                        </td>
                        <td className="py-2.5 px-3 text-ds-text-2">{row.directionLabel}</td>
                        <td
                          className={`py-2.5 px-3 num font-semibold ${
                            row.netAprPct >= 0 ? "text-ds-up" : "text-ds-down"
                          }`}
                        >
                          {fmtPct1(row.netAprPct)}
                        </td>
                        <td className="py-2.5 px-3 num text-ds-text-2">
                          {fmtPct1(row.grossAprPct)}
                        </td>
                        <td className="py-2.5 px-3 num text-ds-text-1">{row.safeLeverage}x</td>
                        <td className="py-2.5 px-3 num text-ds-text-1">
                          {fmtFixed(row.corridorPct, 2, "%")}
                        </td>
                        <td
                          className="py-2.5 px-3 num text-ds-text-2"
                          title={`有效成本 ${fmtFixed(row.effectiveCostBps, 1, " bps")} / 极端4x ${fmtFixed(row.stressCostBps, 1, " bps")}`}
                        >
                          {row.hasFreshBook === false
                            ? "—"
                            : fmtFixed(row.depthCostBps, 1, " bps")}
                        </td>
                        <td
                          className="py-2.5 px-3 num text-ds-text-2"
                          title={`回本 ${fmtFixed(row.breakevenHours, 1, "h")} / 最优持仓 ${fmtFixed(row.optimalHoldHours, 1, "h")} / 生存期 ${fmtFixed(row.diffusionHorizonHours, 1, "h")}`}
                        >
                          {fmtFixed(row.breakevenHours, 1, "h")}
                        </td>
                        <td className="py-2.5 px-3">
                          <StatusBadge row={row} />
                        </td>
                      </tr>
                      {expanded && (
                        <tr className="bg-ds-panel-2/50 border-b border-ds-line">
                          <td colSpan={10} className="px-4 py-3">
                            <div className="grid grid-cols-1 md:grid-cols-3 gap-3 text-xs">
                              {/* Col 1: Funding */}
                              <div className="rounded-ds-sm border border-ds-line bg-ds-panel p-2.5 space-y-1">
                                <div className="font-semibold text-ds-text-1 mb-1">
                                  费率与收益拆解
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">A 腿 1h 费率</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.rateA1hBps, 3, " bps/h")}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">B 腿 1h 费率</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.rateB1hBps, 3, " bps/h")}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">双边来回手续费</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.roundTripFeeBps, 2, " bps")} ({row.makerLegLabel})
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">下期预测年化</span>
                                  <span className="num text-ds-text-1">
                                    {fmtPct1(row.nextAprPct)}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">预期净值 (EV)</span>
                                  <span className="num text-ds-text-1">
                                    {fmtSignedUsd(row.expectedNetUsd, 2)} ({fmtFixed(row.expectedNetBps, 1, " bps")})
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">最优持仓 / 生存期</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.optimalHoldHours, 1, "h")} / {fmtFixed(row.diffusionHorizonHours, 1, "h")}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">弹性止盈 / 节奏</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.elasticTpBps, 1, " bps")} · {fmtFixed(row.autoHoldMin, 0)}~{fmtFixed(row.autoHoldMax, 0, "m")}
                                  </span>
                                </div>
                              </div>

                              {/* Col 2: Corridor */}
                              <div className="rounded-ds-sm border border-ds-line bg-ds-panel p-2.5 space-y-1">
                                <div className="font-semibold text-ds-text-1 mb-1">
                                  走廊与仓位测算
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">当前标记价</span>
                                  <span className="num text-ds-text-1">{fmtPx(row.markPx)}</span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">安全走廊区间</span>
                                  <span className="num text-ds-text-1">
                                    {fmtPx(row.lowerLiqPx)} ~ {fmtPx(row.upperLiqPx)}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">触发平仓线</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.closeCorridorPct, 2, "%", "±")}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">单腿名义 / 数量</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.targetNotionalUsd, 0, "", "$")} / {fmtPrec(row.targetQty, 4)}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">L2 最优缩仓比</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed((row.optimalQtyRatio ?? 1) * 100, 0, "%")}
                                  </span>
                                </div>
                              </div>

                              {/* Col 3: Depth & Reasons */}
                              <div className="rounded-ds-sm border border-ds-line bg-ds-panel p-2.5 space-y-1">
                                <div className="font-semibold text-ds-text-1 mb-1">
                                  盘口与风控诊断
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">实时基差</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.basisBps, 2, " bps")}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">有效 / 极端成本</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.effectiveCostBps, 1)} / {fmtFixed(row.stressCostBps, 1, " bps")}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">走廊偿付上限</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed(row.autoDepthCapBps, 1, " bps")}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">60/40 量费分</span>
                                  <span className="num text-ds-text-1">
                                    {fmtFixed((row.volumeScore ?? 0) * 100, 0)} / {fmtFixed((row.fundingScore ?? 0) * 100, 0)}
                                  </span>
                                </div>
                                <div className="flex justify-between">
                                  <span className="text-ds-text-3">24h 最小成交额</span>
                                  <span className="num text-ds-text-1">
                                    {fmtUsdCompact(row.volume24hUsd)}
                                  </span>
                                </div>
                                <div className="pt-1 border-t border-ds-line/60">
                                  {row.blockReasons.length === 0 ? (
                                    <span className="text-ds-up">全部风控门槛通过</span>
                                  ) : (
                                    <div className="space-y-0.5 text-ds-warn">
                                      {row.blockReasons.map((r) => (
                                        <div key={r}>· {r}</div>
                                      ))}
                                    </div>
                                  )}
                                </div>
                              </div>
                            </div>
                          </td>
                        </tr>
                      )}
                    </React.Fragment>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
