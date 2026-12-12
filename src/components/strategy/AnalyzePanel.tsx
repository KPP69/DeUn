import React, { useMemo, useState } from "react";
import { Button } from "../ui";
import type { AutoPoolAnalysis, AutoPoolEntry, PremiumAnalysis, TriggerTier } from "../../lib/types";
import type { AnalyzeTarget } from "../../store/useStrategyUiStore";

type AnalyzePanelProps = {
  analysis: AnalyzeTarget;
  onBack: () => void;
  onRefresh?: () => void;
  refreshing?: boolean;
};

type PoolFilter = "all" | "qualified" | "unqualified" | "warmup";

function fmtSigned(v: number): string {
  return `${v >= 0 ? "+" : ""}${v.toFixed(1)}`;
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
  const maxVal = Math.max(
    1,
    ...tiers.map((t) => Math.max(t.sellPerDay ?? 0, t.buyPerDay ?? 0)),
  );
  return (
    <div className="grid grid-cols-4 sm:grid-cols-6 lg:grid-cols-11 gap-1.5">
      {tiers.map((t, idx) => {
        const s = Math.round(t.sellPerDay ?? 0);
        const b = Math.round(t.buyPerDay ?? 0);
        const isGate =
          (minUpper != null && Math.abs(t.bandwidth - minUpper) < 1e-6) ||
          (minLower != null && Math.abs(t.bandwidth - minLower) < 1e-6);
        const sPct = Math.min(100, (s / maxVal) * 100);
        const bPct = Math.min(100, (b / maxVal) * 100);
        return (
          <div
            key={t.bandwidth}
            title={`带宽 ${t.bandwidth.toFixed(1)} bps · 卖 ${s} / 买 ${b} 分/天`}
            className={`rounded-ds-sm border px-1 py-1.5 text-center min-w-0 ${
              isGate
                ? "border-ds-accent bg-ds-accent/12"
                : "border-ds-line bg-ds-panel"
            }`}
          >
            <div
              className={`num text-xs font-semibold ${
                isGate ? "text-ds-accent" : "text-ds-text-2"
              }`}
            >
              {t.bandwidth.toFixed(1)}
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
  onBack,
  onRefresh,
  refreshing,
}: {
  legs: string;
  pool: AutoPoolAnalysis;
  onBack: () => void;
  onRefresh?: () => void;
  refreshing?: boolean;
}) {
  const [filter, setFilter] = useState<PoolFilter>("all");
  const [search, setSearch] = useState("");
  const [expandedSymbol, setExpandedSymbol] = useState<string | null>(null);

  const topHit = useMemo(() => pool.entries.find((e) => e.isTopHit) ?? null, [pool.entries]);
  const highestReady = useMemo(() => pool.entries.find((e) => !e.isWarmup) ?? null, [pool.entries]);
  const unqualifiedCount = Math.max(0, pool.readyCount - pool.qualifiedCount);

  const filtered = useMemo(() => {
    const q = search.trim().toUpperCase();
    return pool.entries.filter((e) => {
      if (filter === "qualified" && (e.isWarmup || !e.qualified)) return false;
      if (filter === "unqualified" && (e.isWarmup || e.qualified)) return false;
      if (filter === "warmup" && !e.isWarmup) return false;
      if (q && !e.symbol.toUpperCase().includes(q)) return false;
      return true;
    });
  }, [pool.entries, filter, search]);

  const pills: { key: PoolFilter; label: string }[] = [
    { key: "all", label: `全部 (${pool.entries.length})` },
    { key: "qualified", label: `合格 (${pool.qualifiedCount})` },
    { key: "unqualified", label: `未达标 (${unqualifiedCount})` },
    { key: "warmup", label: `预热中 (${pool.warmupCount})` },
  ];

  return (
    <div className="rounded-ds-md border border-ds-line bg-ds-panel p-4 sm:p-5 space-y-3.5 shadow-ds-card">
      {/* Header */}
      <div className="flex flex-wrap items-center justify-between gap-3 pb-3 border-b border-ds-line">
        <div className="flex flex-wrap items-center gap-2.5">
          <div className="text-base font-semibold text-ds-text-1">24h 标定分析</div>
          <span className="text-xs px-2 py-0.5 rounded-ds-xs font-medium bg-ds-panel-2 text-ds-text-2 border border-ds-line-strong">
            {legs}
          </span>
          <span className="text-xs num text-ds-text-3">
            参数门槛：上轨 ≥ {pool.minUpperBps.toFixed(1)} / 下轨 ≥ {pool.minLowerBps.toFixed(1)} bps · 费率{" "}
            {pool.feesBps.toFixed(1)} bps
          </span>
        </div>
        <div className="flex items-center gap-2">
          {onRefresh && (
            <Button variant="secondary" size="sm" onClick={onRefresh} loading={refreshing}>
              刷新分析
            </Button>
          )}
          <Button variant="secondary" size="sm" onClick={onBack}>
            返回列表
          </Button>
        </div>
      </div>

      {/* 4 KPI Cards */}
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        <div className="rounded-ds-md border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-3">录制池状态</div>
          <div className="mt-1 flex items-baseline gap-2">
            <span className="num text-lg font-semibold text-ds-text-1">{pool.readyCount}</span>
            <span className="text-xs text-ds-text-3">
              已录 / 共 {pool.totalPool}（{pool.warmupCount} 预热）
            </span>
          </div>
        </div>

        <div className="rounded-ds-md border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-3">当前合格标的</div>
          <div className="mt-1 flex items-baseline gap-2">
            <span className="num text-lg font-semibold text-ds-text-1">{pool.qualifiedCount}</span>
            <span className="text-xs num text-ds-text-3 truncate">
              {pool.qualifiedCount > 0
                ? `上轨 ≥ ${pool.minUpperBps.toFixed(1)} · 下轨 ≥ ${pool.minLowerBps.toFixed(1)} bps`
                : highestReady && highestReady.upperBps != null && highestReady.lowerBps != null
                  ? `榜首 #1：${highestReady.upperBps.toFixed(1)} / ${highestReady.lowerBps.toFixed(1)} bps`
                  : "等待录满 30 分钟"}
            </span>
          </div>
        </div>

        <div className="rounded-ds-md border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-3">首选自动回填标的</div>
          {topHit && topHit.midlineBps != null && topHit.upperBps != null && topHit.lowerBps != null ? (
            <>
              <div className="mt-1 text-sm font-semibold truncate">
                <span className="text-ds-accent">
                  #{topHit.rank} {topHit.symbol}
                </span>{" "}
                <span className="text-xs font-normal num text-ds-text-3">
                  综合 {topHit.totalScore.toFixed(1)} 分
                </span>
              </div>
              <div className="num text-xs mt-0.5 truncate text-ds-text-2">
                回填：中线 {fmtSigned(topHit.midlineBps)} / 上轨 {topHit.upperBps.toFixed(1)} / 下轨{" "}
                {topHit.lowerBps.toFixed(1)} bps
              </div>
            </>
          ) : (
            <>
              <div className="mt-1 text-sm font-semibold text-ds-text-2">暂无命中标的</div>
              <div className="text-xs mt-0.5 text-ds-text-3">
                可继续录制或在策略参数中调整门槛
              </div>
            </>
          )}
        </div>

        <div className="rounded-ds-md border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-3">排序与匹配规则</div>
          <div className="mt-1 text-xs font-medium text-ds-text-1">
            空间 50% + 频次 50%（池内百分位）
          </div>
          <div className="text-xs mt-0.5 text-ds-text-3">
            先全池排序，再按参数门槛从上往下匹配
          </div>
        </div>
      </div>

      {/* Filter & Search Bar */}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="inline-flex flex-wrap items-center gap-1">
          {pills.map((p) => (
            <button
              key={p.key}
              type="button"
              onClick={() => setFilter(p.key)}
              className={`text-xs px-2.5 py-1 rounded-ds-sm border transition-colors ${
                filter === p.key
                  ? "bg-ds-panel-2 border-ds-line-strong text-ds-text-1 font-semibold"
                  : "border-transparent text-ds-text-2 hover:bg-ds-hover hover:text-ds-text-1"
              }`}
            >
              {p.label}
            </button>
          ))}
        </div>
        <input
          type="text"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          placeholder="搜索标的..."
          className="h-7 w-36 rounded-ds-sm border border-ds-control-line bg-ds-bg-2 px-2.5 text-xs text-ds-text-1 placeholder:text-ds-text-3 outline-none focus:border-ds-accent"
        />
      </div>

      {/* Ranked Pool Table */}
      <div className="rounded-ds-md border border-ds-line overflow-hidden">
        <div className="overflow-auto max-h-[65vh]">
          <table className="w-full text-left border-collapse text-xs">
            <thead className="sticky top-0 z-ds-sticky bg-ds-panel-2">
              <tr className="text-ds-text-3 border-b border-ds-line">
                <th className="py-2.5 px-3 font-medium w-12">排名</th>
                <th className="py-2.5 px-3 font-medium">标的</th>
                <th className="py-2.5 px-3 font-medium">已录</th>
                <th className="py-2.5 px-3 font-medium">中线</th>
                <th className="py-2.5 px-3 font-medium">净上轨 (p90)</th>
                <th className="py-2.5 px-3 font-medium">净下轨 (p90)</th>
                <th className="py-2.5 px-3 font-medium">净往返空间</th>
                <th className="py-2.5 px-3 font-medium">日触发 (卖/买)</th>
                <th className="py-2.5 px-3 font-medium w-32">综合分</th>
                <th className="py-2.5 px-3 font-medium">状态</th>
              </tr>
            </thead>
            <tbody>
              {filtered.length === 0 ? (
                <tr>
                  <td colSpan={10} className="py-10 text-center text-xs text-ds-text-3">
                    当前筛选条件下暂无标的
                  </td>
                </tr>
              ) : (
                filtered.map((r) => {
                  if (r.isWarmup) {
                    return (
                      <tr key={r.pairKey} className="border-t border-ds-line">
                        <td className="py-2.5 px-3 num text-ds-text-3">—</td>
                        <td className="py-2.5 px-3 font-medium text-ds-text-2">{r.symbol}</td>
                        <td className="py-2.5 px-3 num text-ds-text-3">
                          {r.minutes}/30m
                        </td>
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
                  return (
                    <React.Fragment key={r.pairKey}>
                      <tr
                        onClick={() => setExpandedSymbol(expanded ? null : r.symbol)}
                        className={`border-t border-ds-line cursor-pointer transition-colors hover:bg-ds-hover ${
                          expanded ? "bg-ds-hover" : ""
                        } ${r.isTopHit ? "shadow-[inset_2px_0_0_rgb(var(--ds-accent))]" : ""}`}
                      >
                        <td
                          className={`py-2.5 px-3 num font-medium ${
                            r.isTopHit ? "text-ds-accent" : "text-ds-text-3"
                          }`}
                        >
                          #{r.rank}
                        </td>
                        <td className={`py-2.5 px-3 font-semibold ${primaryCls}`}>
                          <span className="inline-flex items-center gap-1.5">
                            <span>{r.symbol}</span>
                            <span className="text-[10px] text-ds-text-3">
                              {expanded ? "▾" : "▸"}
                            </span>
                          </span>
                        </td>
                        <td className="py-2.5 px-3 num text-ds-text-3">{r.minutes}m</td>
                        <td className="py-2.5 px-3 num text-ds-text-2">
                          {r.midlineBps != null ? fmtSigned(r.midlineBps) : "—"}
                        </td>
                        <td
                          className={`py-2.5 px-3 num font-medium ${
                            r.upperOk ? "text-ds-text-1" : "text-ds-text-3"
                          }`}
                        >
                          {r.upperBps != null ? r.upperBps.toFixed(1) : "—"}
                        </td>
                        <td
                          className={`py-2.5 px-3 num font-medium ${
                            r.lowerOk ? "text-ds-text-1" : "text-ds-text-3"
                          }`}
                        >
                          {r.lowerBps != null ? r.lowerBps.toFixed(1) : "—"}
                        </td>
                        <td className={`py-2.5 px-3 num font-semibold ${primaryCls}`}>
                          {r.rtRoomBps != null ? r.rtRoomBps.toFixed(1) : "—"}
                        </td>
                        <td className="py-2.5 px-3 num">
                          <span className="text-ds-down">{Math.round(r.sellMinPerDay)}</span>
                          <span className="text-ds-text-3"> / </span>
                          <span className="text-ds-up">{Math.round(r.buyMinPerDay)}</span>
                        </td>
                        <td className="py-2.5 px-3">
                          <div className="flex items-center gap-2">
                            <div className="flex-1 h-1.5 rounded-full overflow-hidden bg-ds-bg-2">
                              <div
                                className={`h-full rounded-full ${barCls}`}
                                style={{ width: `${Math.min(100, Math.max(0, r.totalScore))}%` }}
                              />
                            </div>
                            <span className={`num w-8 font-medium ${primaryCls}`}>
                              {r.totalScore.toFixed(1)}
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
                                    空间分{" "}
                                    <strong className="text-ds-text-1">
                                      {r.spaceScore.toFixed(1)}
                                    </strong>
                                  </span>
                                  <span>
                                    频次分{" "}
                                    <strong className="text-ds-text-1">
                                      {r.freqScore.toFixed(1)}
                                    </strong>
                                  </span>
                                  <span>
                                    采样{" "}
                                    <strong className="text-ds-text-2">
                                      {r.samples.toLocaleString()}s
                                    </strong>
                                  </span>
                                  <span>
                                    往返净赚{" "}
                                    <strong className="text-ds-text-1">
                                      ≥ {(r.rtRoomBps ?? 0).toFixed(1)} bps
                                    </strong>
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
                })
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
  onBack,
  onRefresh,
  refreshing,
}: {
  legs: string;
  result: PremiumAnalysis;
  onBack: () => void;
  onRefresh?: () => void;
  refreshing?: boolean;
}) {
  const rtRoom = result.upper + result.lower;
  return (
    <div className="rounded-ds-md border border-ds-line bg-ds-panel p-4 sm:p-5 space-y-3.5 shadow-ds-card">
      <div className="flex flex-wrap items-center justify-between gap-3 pb-3 border-b border-ds-line">
        <div className="flex flex-wrap items-center gap-2.5">
          <div className="text-base font-semibold text-ds-text-1">24h 标定分析</div>
          <span className="text-xs px-2 py-0.5 rounded-ds-xs font-medium bg-ds-panel-2 text-ds-text-2 border border-ds-line-strong">
            {legs}
          </span>
        </div>
        <div className="flex items-center gap-2">
          {onRefresh && (
            <Button variant="secondary" size="sm" onClick={onRefresh} loading={refreshing}>
              刷新分析
            </Button>
          )}
          <Button variant="secondary" size="sm" onClick={onBack}>
            返回列表
          </Button>
        </div>
      </div>

      <div className="grid grid-cols-2 gap-3 lg:grid-cols-4 text-[13px]">
        <div className="rounded-ds-md border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-3">24h 建议中线</div>
          <div className="num text-base font-semibold text-ds-text-1 mt-1">
            {fmtSigned(result.midline)} bps
          </div>
        </div>
        <div className="rounded-ds-md border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-3">建议上轨 (p90 · 卖 A)</div>
          <div className="num text-base font-semibold text-ds-text-1 mt-1">
            {result.upper.toFixed(1)} bps
          </div>
        </div>
        <div className="rounded-ds-md border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-3">建议下轨 (p90 · 买 A)</div>
          <div className="num text-base font-semibold text-ds-text-1 mt-1">
            {result.lower.toFixed(1)} bps
          </div>
        </div>
        <div className="rounded-ds-md border border-ds-line bg-ds-panel-2 p-3">
          <div className="text-xs text-ds-text-3">样本规模</div>
          <div className="num text-base font-semibold text-ds-text-1 mt-1">
            {result.minutes} 分{" "}
            <span className="text-xs font-normal text-ds-text-3">
              ({result.samples.toLocaleString()}s)
            </span>
          </div>
        </div>
      </div>

      <div className="rounded-ds-md border border-ds-line bg-ds-panel-2 p-3.5 space-y-2.5">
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
            完整往返净赚：<span className="num font-semibold text-ds-text-1">≥ {rtRoom.toFixed(1)} bps</span>
          </div>
        </div>
        <TierMatrix tiers={result.triggerPerDay} />
      </div>

      {result.warnings.length > 0 && (
        <div className="rounded-ds-md border border-ds-line-strong bg-ds-panel-2 px-3 py-2 text-xs text-ds-text-2">
          {result.warnings.join("；")}
        </div>
      )}

      <div className="pt-2 border-t border-ds-line flex items-center justify-between gap-3">
        <span className="text-xs text-ds-text-3">
          价差均值回归按近 24h 录制数据自动标定中线与上下轨，无需手动填入。
        </span>
        <Button variant="secondary" size="sm" onClick={onBack}>
          返回列表
        </Button>
      </div>
    </div>
  );
}

/** In-page 24h calibration analysis view (Auto ranked pool + Manual single-symbol). */
export default function AnalyzePanel({ analysis, onBack, onRefresh, refreshing }: AnalyzePanelProps) {
  if (analysis.mode === "auto") {
    return (
      <AutoPoolView
        legs={analysis.legs}
        pool={analysis.pool}
        onBack={onBack}
        onRefresh={onRefresh}
        refreshing={refreshing}
      />
    );
  }
  return (
    <ManualSingleView
      legs={analysis.legs}
      result={analysis.result}
      onBack={onBack}
      onRefresh={onRefresh}
      refreshing={refreshing}
    />
  );
}
