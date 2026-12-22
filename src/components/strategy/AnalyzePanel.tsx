import { useFixedVirtualList } from "../../hooks/useFixedVirtualList";
import React, { useEffect, useMemo, useRef, useState } from "react";
import { Icon } from "../ui";
import { fmtNum1 } from "../../lib/format";
import type { AutoPoolAnalysis, AutoPoolEntry, PremiumAnalysis, TriggerTier } from "../../lib/types";

export type SpreadAnalyzeTarget =
  | { mode: "auto"; id?: string; legs: string; pool: AutoPoolAnalysis }
  | { mode: "manual"; id?: string; legs: string; result: PremiumAnalysis };

type AnalyzePanelProps = {
  analysis: SpreadAnalyzeTarget;
  focusSymbol?: string | null;
  embedded?: boolean;
};

function AnalyzeHeader({
  legs,
  subtitle,
}: {
  legs: string;
  subtitle?: React.ReactNode;
}) {
  return (
    <div className="shrink-0 flex flex-wrap items-center justify-between gap-2 pb-2.5 border-b border-ds-line">
      <div className="flex flex-wrap items-center gap-2.5">
        <div className="text-base font-semibold text-ds-text-1">信号数据</div>
        <span className="text-xs px-2 py-0.5 rounded-ds-xs font-medium bg-ds-panel-2 text-ds-text-2 border border-ds-line-strong">
          {legs}
        </span>
        {subtitle}
      </div>
    </div>
  );
}

function KpiTile({
  label,
  title,
  children,
}: {
  label: string;
  title?: string;
  children: React.ReactNode;
}) {
  return (
    <div
      className="rounded-ds-md border border-ds-line bg-ds-panel px-3 py-2 min-w-0"
      title={title}
    >
      <div className="text-xs text-ds-text-3">{label}</div>
      <div className="mt-0.5 flex items-baseline gap-1.5 min-w-0">{children}</div>
    </div>
  );
}

function StatusTag({ row }: { row: AutoPoolEntry }) {
  if (row.isWarmup) {
    return (
      <span className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs text-ds-text-3 border border-ds-line">
        预热 {row.minutes}/30m
      </span>
    );
  }
  if (row.isTopHit) {
    return (
      <span className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs font-semibold bg-ds-accent/12 text-ds-accent border border-ds-accent">
        首选命中
      </span>
    );
  }
  if (row.qualified) {
    return (
      <span className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs font-medium bg-ds-panel-2 text-ds-text-1 border border-ds-line-strong">
        合格
      </span>
    );
  }
  if (row.drifting) {
    const drift = fmtNum1(row.driftBps ?? 0);
    return (
      <span
        title={`近 2h 中枢相对 24h 偏离 ${drift} bps`}
        className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs text-ds-text-3"
      >
        漂移 {drift}
      </span>
    );
  }
  const label = !row.upperOk && !row.lowerOk ? "双轨不足" : !row.upperOk ? "上轨不足" : "下轨不足";
  return (
    <span className="inline-flex items-center px-2 py-0.5 rounded-ds-xs text-xs text-ds-text-3">
      {label}
    </span>
  );
}

function TierMatrix({
  tiers,
  minUpper,
  minLower,
}: {
  tiers: TriggerTier[];
  minUpper?: number;
  minLower?: number;
}) {
  const safeNum = (v: number | null | undefined) => (v != null && Number.isFinite(v) ? v : 0);
  const maxVal = Math.max(
    1,
    ...tiers.map((t) => Math.max(safeNum(t.sellPerDay), safeNum(t.buyPerDay))),
  );
  return (
    <div className="grid grid-cols-4 sm:grid-cols-6 lg:grid-cols-11 gap-1.5">
      {tiers.map((t, idx) => {
        const s = Math.round(safeNum(t.sellPerDay));
        const b = Math.round(safeNum(t.buyPerDay));
        const isGate =
          (minUpper != null && Math.abs(t.bandwidth - minUpper) < 1e-6) ||
          (minLower != null && Math.abs(t.bandwidth - minLower) < 1e-6);
        const sPct = Math.min(100, Math.max(0, (s / maxVal) * 100));
        const bPct = Math.min(100, Math.max(0, (b / maxVal) * 100));
        const bw = fmtNum1(t.bandwidth);
        return (
          <div
            key={t.bandwidth}
            title={`带宽 ${bw} bps · 卖 ${s} / 买 ${b} 分/天`}
            className={`rounded-ds-xs px-1.5 py-1.5 text-center min-w-0 ${
              isGate
                ? "ring-1 ring-inset ring-ds-accent bg-ds-accent/12"
                : "bg-ds-panel-2/70"
            }`}
          >
            <div
              className={`num text-xs font-semibold ${
                isGate ? "text-ds-accent" : "text-ds-text-2"
              }`}
            >
              {bw}
            </div>
            <div className="num text-xs mt-1 font-medium text-ds-down">
              {idx === 0 ? <span className="text-xs mr-0.5">卖</span> : null}
              {s}
            </div>
            <div className="num text-xs font-medium text-ds-up">
              {idx === 0 ? <span className="text-xs mr-0.5">买</span> : null}
              {b}
            </div>
            <div className="mt-1.5 space-y-0.5">
              <div className="h-1 rounded-full overflow-hidden bg-ds-bg-2">
                <div className="h-full bg-ds-down" style={{ width: `${sPct}%` }} />
              </div>
              <div className="h-1 rounded-full overflow-hidden bg-ds-bg-2">
                <div className="h-full bg-ds-up" style={{ width: `${bPct}%` }} />
              </div>
            </div>
          </div>
        );
      })}
    </div>
  );
}

function AutoPoolView({
  legs,
  pool,
  focusSymbol,
  embedded = false,
}: {
  legs: string;
  pool: AutoPoolAnalysis;
  focusSymbol?: string | null;
  embedded?: boolean;
}) {
  const [expandedSymbol, setExpandedSymbol] = useState<string | null>(focusSymbol ?? null);
  const appliedFocusRef = useRef<string | null>(null);
  const rowRefs = useRef<Map<string, HTMLTableRowElement>>(new Map());
  const topHit = useMemo(() => pool.entries.find((e) => e.isTopHit) ?? null, [pool.entries]);
  const highestReady = useMemo(() => pool.entries.find((e) => !e.isWarmup) ?? null, [pool.entries]);

  const virtual = useFixedVirtualList(pool.entries.length, 40, { threshold: 40, overscan: 12 });
  const scrollToIndex = virtual.scrollToIndex;

  useEffect(() => {
    if (!focusSymbol) {
      appliedFocusRef.current = null;
      return;
    }
    const key = focusSymbol.toUpperCase();
    if (appliedFocusRef.current === key) return;
    const idx = pool.entries.findIndex(
      (e) => !e.isWarmup && e.symbol.toUpperCase() === key,
    );
    if (idx < 0) return;
    const match = pool.entries[idx];
    appliedFocusRef.current = key;
    setExpandedSymbol(match.symbol);
    scrollToIndex(idx);
    requestAnimationFrame(() => {
      rowRefs.current.get(match.symbol)?.scrollIntoView?.({ block: "center" });
    });
  }, [focusSymbol, pool.entries, scrollToIndex]);

  return (
    <div className="h-full flex flex-col min-h-0 gap-2.5">
      {!embedded && (
        <AnalyzeHeader
          legs={legs}
          subtitle={
            <span className="text-xs num text-ds-text-3">
              参数门槛：上轨 ≥ {fmtNum1(pool.minUpperBps)} / 下轨 ≥ {fmtNum1(pool.minLowerBps)} bps · 费率{" "}
              {fmtNum1(pool.feesBps)} bps
            </span>
          }
        />
      )}

      <div className="shrink-0 grid grid-cols-2 lg:grid-cols-4 gap-2.5">
        <KpiTile label="录制池状态">
          <span className="num text-base font-semibold text-ds-text-1 shrink-0">{pool.readyCount}</span>
          <span className="text-xs text-ds-text-3 truncate">
            已录 / 共 {pool.totalPool}（{pool.warmupCount} 预热）
          </span>
        </KpiTile>

        <KpiTile label="当前合格标的">
          <span className="num text-base font-semibold text-ds-text-1 shrink-0">{pool.qualifiedCount}</span>
          <span className="text-xs num text-ds-text-3 truncate">
            {pool.qualifiedCount > 0
              ? `上轨 ≥ ${fmtNum1(pool.minUpperBps)} · 下轨 ≥ ${fmtNum1(pool.minLowerBps)}`
              : highestReady && highestReady.upperBps != null && highestReady.lowerBps != null
                ? `榜首 #1：${fmtNum1(highestReady.upperBps)} / ${fmtNum1(highestReady.lowerBps)} bps`
                : "等待录满 30 分钟"}
          </span>
        </KpiTile>

        <KpiTile
          label="首选自动回填标的"
          title={
            topHit && topHit.midlineBps != null && topHit.upperBps != null && topHit.lowerBps != null
              ? `回填：中线 ${fmtNum1(topHit.midlineBps, true)} / 上轨 ${fmtNum1(topHit.upperBps)} / 下轨 ${fmtNum1(topHit.lowerBps)} bps`
              : "可继续录制或在策略参数中调整门槛"
          }
        >
          {topHit && topHit.midlineBps != null && topHit.upperBps != null && topHit.lowerBps != null ? (
            <>
              <span className="text-base font-semibold text-ds-accent shrink-0">
                #{topHit.rank} {topHit.symbol}
              </span>
              <span className="text-xs num text-ds-text-3 truncate">
                {fmtNum1(topHit.midlineBps, true)} / {fmtNum1(topHit.upperBps)} / {fmtNum1(topHit.lowerBps)}
              </span>
            </>
          ) : (
            <span className="text-base font-semibold text-ds-text-2 truncate">暂无命中标的</span>
          )}
        </KpiTile>

        <KpiTile
          label="排序与匹配规则"
          title="池内百分位：先全池排序，再按参数门槛从上往下匹配"
        >
          <span className="text-base font-semibold text-ds-text-1 truncate">空间 50% + 频次 50%</span>
        </KpiTile>
      </div>

      <div className="flex-1 min-h-0 flex flex-col rounded-ds-md border border-ds-line bg-ds-panel overflow-hidden">
        <div ref={virtual.containerRef} onScroll={virtual.onScroll} className="flex-1 min-h-0 overflow-auto">
          <table className="w-full text-left border-collapse text-xs">
            <thead className="sticky top-0 z-ds-sticky bg-ds-panel-2">
              <tr className="text-ds-text-3 border-b border-ds-line">
                <th className="py-2.5 px-3 font-medium w-12">排名</th>
                <th className="py-2.5 px-3 font-medium">标的</th>
                <th className="py-2.5 px-3 font-medium">已录</th>
                <th className="py-2.5 px-3 font-medium">中线</th>
                <th className="py-2.5 px-3 font-medium">上轨 (p90)</th>
                <th className="py-2.5 px-3 font-medium">下轨 (p90)</th>
                <th className="py-2.5 px-3 font-medium">来回空间</th>
                <th className="py-2.5 px-3 font-medium">日触发 (卖/买)</th>
                <th className="py-2.5 px-3 font-medium w-32">综合分</th>
                <th className="py-2.5 px-3 font-medium">状态</th>
              </tr>
            </thead>
            <tbody>
              {pool.entries.length === 0 ? (
                <tr>
                  <td colSpan={10} className="py-10 text-center text-xs text-ds-text-3">
                    暂无录制标的
                  </td>
                </tr>
              ) : (
                <>
                {virtual.window.offsetBefore > 0 && (
                  <tr aria-hidden="true">
                    <td colSpan={10} style={{ height: virtual.window.offsetBefore, padding: 0, border: 0 }} />
                  </tr>
                )}
                {pool.entries.slice(virtual.window.start, virtual.window.end).map((r) => {
                  if (r.isWarmup) {
                    return (
                      <tr key={r.pairKey} className="border-t border-ds-line">
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 font-medium text-ds-text-2">{r.symbol}</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">{r.minutes}/30m</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 text-ds-text-3">等待录满 30m</td>
                        <td className="py-2.5 px-3">
                          <StatusTag row={r} />
                        </td>
                      </tr>
                    );
                  }

                  const expanded = expandedSymbol === r.symbol;
                  const primaryCls = r.qualified ? "text-ds-text-1" : "text-ds-text-2";
                  const barCls = r.isTopHit
                    ? "bg-ds-accent"
                    : r.qualified
                      ? "bg-ds-text-2"
                      : "bg-ds-line-strong";
                  const minTrip = Math.min(
                    (r.upperBps ?? 0) + 0.5 * (r.lowerBps ?? 0),
                    (r.lowerBps ?? 0) + 0.5 * (r.upperBps ?? 0),
                  );
                  return (
                    <React.Fragment key={r.pairKey}>
                      <tr
                        ref={(el) => {
                          if (el) rowRefs.current.set(r.symbol, el);
                          else rowRefs.current.delete(r.symbol);
                        }}
                        tabIndex={0}
                        aria-expanded={expanded}
                        onClick={() => setExpandedSymbol(expanded ? null : r.symbol)}
                        onKeyDown={(ev) => {
                          if (ev.key === "Enter" || ev.key === " ") {
                            ev.preventDefault();
                            setExpandedSymbol(expanded ? null : r.symbol);
                          }
                        }}
                        className={`border-t border-ds-line cursor-pointer transition-colors hover:bg-ds-hover ds-focus-ring ${
                          expanded ? "bg-ds-hover" : ""
                        } ${r.isTopHit ? "shadow-[inset_2px_0_0_rgb(var(--ds-accent))]" : ""}`}
                      >
                        <td className={`py-2.5 px-3 num font-medium ${r.isTopHit ? "text-ds-accent" : "text-ds-text-3"}`}>
                          #{r.rank}
                        </td>
                        <td className={`py-2.5 px-3 font-semibold ${primaryCls}`}>
                          <span className="inline-flex items-center gap-1.5">
                            <Icon
                              name={expanded ? "chevron-down" : "chevron-right"}
                              size={12}
                              className="text-ds-text-3"
                            />
                            <span>{r.symbol}</span>
                          </span>
                        </td>
                        <td className="py-2.5 px-3 num text-ds-text-3">{r.minutes}m</td>
                        <td className="py-2.5 px-3 num text-ds-text-2">{fmtNum1(r.midlineBps, true)}</td>
                        <td className={`py-2.5 px-3 num font-medium ${r.upperOk ? "text-ds-text-1" : "text-ds-text-3"}`}>
                          {fmtNum1(r.upperBps)}
                        </td>
                        <td className={`py-2.5 px-3 num font-medium ${r.lowerOk ? "text-ds-text-1" : "text-ds-text-3"}`}>
                          {fmtNum1(r.lowerBps)}
                        </td>
                        <td className={`py-2.5 px-3 num font-semibold ${primaryCls}`}>{fmtNum1(r.rtRoomBps)}</td>
                        <td className="py-2.5 px-3 num">
                          <span className="text-ds-down">
                            {Number.isFinite(r.sellMinPerDay) ? Math.round(r.sellMinPerDay) : "—"}
                          </span>
                          <span className="text-ds-text-3"> / </span>
                          <span className="text-ds-up">
                            {Number.isFinite(r.buyMinPerDay) ? Math.round(r.buyMinPerDay) : "—"}
                          </span>
                        </td>
                        <td className="py-2.5 px-3">
                          <div className="flex items-center gap-2">
                            <div className="flex-1 h-1.5 rounded-full overflow-hidden bg-ds-bg-2">
                              <div
                                className={`h-full rounded-full ${barCls}`}
                                style={{
                                  width: `${Number.isFinite(r.totalScore) ? Math.min(100, Math.max(0, r.totalScore)) : 0}%`,
                                }}
                              />
                            </div>
                            <span className={`num w-8 font-medium ${primaryCls}`}>
                              {fmtNum1(r.totalScore)}
                            </span>
                          </div>
                        </td>
                        <td className="py-2.5 px-3">
                          <StatusTag row={r} />
                        </td>
                      </tr>
                      {expanded && (
                        <tr>
                          <td colSpan={10} className="p-0">
                            <div className="px-3.5 py-2.5 space-y-2 bg-ds-bg-2 border-t border-ds-line">
                              <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
                                <div className="flex flex-wrap items-center gap-x-3.5 gap-y-1 text-ds-text-3">
                                  <span>各档日触发（分/天）</span>
                                  <span className="inline-flex items-center gap-1 text-ds-text-2">
                                    <span className="w-2 h-2 rounded-full bg-ds-down inline-block" />
                                    卖 A（上轨）
                                  </span>
                                  <span className="inline-flex items-center gap-1 text-ds-text-2">
                                    <span className="w-2 h-2 rounded-full bg-ds-up inline-block" />
                                    买 A（下轨）
                                  </span>
                                  <span className="text-ds-accent">青框 = 门槛档</span>
                                </div>
                                <div className="num flex flex-wrap items-center gap-x-3 gap-y-1 text-ds-text-3">
                                  <span>
                                    空间分 <strong className="text-ds-text-1">{fmtNum1(r.spaceScore)}</strong>
                                  </span>
                                  <span>
                                    频次分 <strong className="text-ds-text-1">{fmtNum1(r.freqScore)}</strong>
                                  </span>
                                  <span>
                                    采样 <strong className="text-ds-text-2">{r.samples.toLocaleString()}s</strong>
                                  </span>
                                  <span>
                                    单趟保底净赚{" "}
                                    <strong className="text-ds-text-1">≥ {fmtNum1(minTrip)} bps（50%平仓）</strong>
                                  </span>
                                </div>
                              </div>
                              <TierMatrix
                                tiers={r.tiers}
                                minUpper={pool.minUpperBps}
                                minLower={pool.minLowerBps}
                              />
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

      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-ds-text-3">
        <span>点击任意已录行展开 1.0 ~ 20.0 bps 双向日触发档位矩阵（卖红买绿）。</span>
        <span>上/下轨门槛读取自策略参数配置</span>
      </div>
    </div>
  );
}

function ManualSingleView({
  legs,
  result,
  embedded = false,
}: {
  legs: string;
  result: PremiumAnalysis;
  embedded?: boolean;
}) {
  const minTrip = Math.min(result.upper + 0.5 * result.lower, result.lower + 0.5 * result.upper);
  return (
    <div className="max-h-full overflow-y-auto space-y-3">
      {!embedded && <AnalyzeHeader legs={legs} />}

      <div className="grid grid-cols-2 gap-2.5 lg:grid-cols-4 text-[13px]">
        <KpiTile label="24h 建议中线">
          <span className="num text-base font-semibold text-ds-text-1">
            {fmtNum1(result.midline, true)} bps
          </span>
        </KpiTile>
        <KpiTile label="建议上轨 (p90 · 卖 A)">
          <span className="num text-base font-semibold text-ds-text-1">
            {fmtNum1(result.upper)} bps
          </span>
        </KpiTile>
        <KpiTile label="建议下轨 (p90 · 买 A)">
          <span className="num text-base font-semibold text-ds-text-1">
            {fmtNum1(result.lower)} bps
          </span>
        </KpiTile>
        <KpiTile label="样本规模">
          <span className="num text-base font-semibold text-ds-text-1">{result.minutes} 分</span>
          <span className="num text-xs text-ds-text-3">({result.samples.toLocaleString()}s)</span>
        </KpiTile>
      </div>

      <div className="rounded-ds-md border border-ds-line bg-ds-panel p-3.5 space-y-2.5">
        <div className="flex flex-wrap items-center justify-between gap-2 text-xs">
          <div className="flex items-center gap-3">
            <span className="font-semibold text-ds-text-1">1.0 ~ 20.0 bps 每日触发（分/天）</span>
            <span className="inline-flex items-center gap-1 text-xs text-ds-text-2">
              <span className="w-2 h-2 rounded-full bg-ds-down inline-block" />
              卖 A
            </span>
            <span className="inline-flex items-center gap-1 text-xs text-ds-text-2">
              <span className="w-2 h-2 rounded-full bg-ds-up inline-block" />
              买 A
            </span>
          </div>
          <div className="text-xs text-ds-text-3">
            单趟保底净赚：
            <span className="num font-semibold text-ds-text-1">≥ {fmtNum1(minTrip)} bps（50%平仓）</span>
          </div>
        </div>
        <TierMatrix tiers={result.triggerPerDay} />
      </div>

      {result.warnings.length > 0 && (
        <div className="rounded-ds-md border border-ds-line-strong bg-ds-panel px-3 py-2 text-xs text-ds-text-2">
          {result.warnings.join("；")}
        </div>
      )}

      <div className="pt-2 border-t border-ds-line flex items-center justify-between gap-3">
        <span className="text-xs text-ds-text-3">
          价差均值回归按近 24h 录制数据自动标定中线与上下轨，无需手动填入。
        </span>
      </div>
    </div>
  );
}

/** In-page 24h calibration analysis view (Auto ranked pool + Manual single-symbol). */
export default function AnalyzePanel({
  analysis,
  focusSymbol,
  embedded = false,
}: AnalyzePanelProps) {
  if (analysis.mode === "auto") {
    return (
      <AutoPoolView
        legs={analysis.legs}
        pool={analysis.pool}
        focusSymbol={focusSymbol}
        embedded={embedded}
      />
    );
  }
  return <ManualSingleView legs={analysis.legs} result={analysis.result} embedded={embedded} />;
}
