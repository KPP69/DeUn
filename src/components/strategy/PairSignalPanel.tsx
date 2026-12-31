import { useFixedVirtualList } from "../../hooks/useFixedVirtualList";
import { Fragment, useEffect, useMemo, useState } from "react";
import { Badge, Button, SegmentedControl, StatCard } from "../ui";
import { fmtClock, fmtFixed, fmtSignedUsdEv } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import { strategyKindShort, type ArbiterCandidate, type PairSignalBundle } from "../../lib/types";
import type { SignalTabKey } from "../../store/useStrategyUiStore";
import AnalyzePanel from "./AnalyzePanel";
import RotationSignalView from "./rotation/RotationSignalView";
import { KvCard, KvRow } from "./SignalKv";
import {
  EmptyTableRow,
  ExpandableChevronCell,
  SignalTableShell,
  VerdictBanner,
  VirtualSpacerRow,
  expandRowKeyDown,
  type SignalColumnSpec,
} from "./shared/SignalTablePrimitives";

const ARBITER_COLUMNS: readonly SignalColumnSpec[] = [
  { label: "排名", colClassName: "w-[7%]", className: "py-2 pl-3 pr-2" },
  { label: "标的", colClassName: "w-[10%]", className: "py-2 px-2" },
  { label: "策略", colClassName: "w-[8%]", className: "py-2 px-2" },
  { label: "触发与现状", colClassName: "w-[19%]", className: "py-2 pl-2 pr-4" },
  { label: "预计净赚", colClassName: "w-[8%]", className: "py-2 px-2" },
  { label: "保证金·持仓", colClassName: "w-[12%]", className: "py-2 px-2" },
  { label: "刷量效率", colClassName: "w-[8%]", className: "py-2 px-2" },
  { label: "净赚效率", colClassName: "w-[8%]", className: "py-2 px-2" },
  { label: "预期时薪", title: "扣费后预期每小时净收益（$/h），同单位直比用于 AB 组槽位调度（15% 防震荡缓冲）", colClassName: "w-[9%]", className: "py-2 px-2" },
  { label: "状态", colClassName: "w-[11%]", className: "py-2 pl-2 pr-3" },
];

const fmtHold = (hours: number | null | undefined, unfeasible: boolean) =>
  unfeasible ? "无法回本" : hours == null || !Number.isFinite(hours) || hours <= 0 ? "—" : hours < 1 ? `${Math.round(hours * 60)}m` : fmtFixed(hours, 1, "h");

const fmtHoldVerbose = (hours: number | null | undefined, unfeasible: boolean) =>
  unfeasible ? "无法回本" : hours == null || !Number.isFinite(hours) || hours <= 0 ? "—" : hours < 1 ? `约 ${Math.round(hours * 60)} 分钟` : `约 ${fmtFixed(hours, 1, " 小时")}`;

const isWarmupCandidate = (c: ArbiterCandidate) => c.statusLabel === "预热中";

const isNoTriggerCandidate = (c: ArbiterCandidate) => c.statusLabel === "无触发";

const isUnfeasibleCandidate = (c: ArbiterCandidate) => {
  if (isWarmupCandidate(c) || isNoTriggerCandidate(c) || c.tier === "D") return false;
  return (
    c.statusLabel === "无法回本" ||
    (c.tier === "C" && c.expectedHoldHours != null && (!Number.isFinite(c.expectedHoldHours) || c.expectedHoldHours <= 0))
  );
};

export function tierBadge(c: ArbiterCandidate): { label: string; tone: "up" | "info" | "warn" | "down" | "neutral" } {
  if (c.tier === "P") {
    return c.statusLabel === "挂单中"
      ? { label: "挂单中", tone: "info" }
      : { label: "持仓中", tone: "up" };
  }
  if (c.tier === "A") {
    const label = c.statusLabel || (c.actionableNow ? "可开仓" : "达标待触发");
    return { label, tone: c.actionableNow ? "up" : "info" };
  }
  if (c.tier === "B") return { label: c.statusLabel || "观察中", tone: "neutral" };
  if (c.tier === "D") return { label: c.statusLabel || "未参竞", tone: "neutral" };
  if (isNoTriggerCandidate(c)) return { label: "无触发", tone: "neutral" };
  return { label: c.statusLabel || "未达门槛", tone: "warn" };
}

const rowKey = (c: ArbiterCandidate) => `${c.strategyId}:${c.symbol}`;

const isMissingDepthOrBook = (c: ArbiterCandidate) => {
  const s = `${c.statusLabel ?? ""} ${c.blockReason ?? ""}`;
  return s.includes("缺盘口") || s.includes("盘口缺失") || s.includes("盘口过期") || s.includes("深度不足") || s.includes("深度缺");
};

export const shouldHideEv = (c: ArbiterCandidate) =>
  isWarmupCandidate(c) || isMissingDepthOrBook(c);

const evTone = (v: number, hide: boolean): "up" | "down" | "muted" =>
  hide || !Number.isFinite(v) ? "muted" : v < -1e-6 ? "down" : v > 1e-6 ? "up" : "muted";

const EV_TEXT_CLS = { up: "text-ds-up", down: "text-ds-down", muted: "text-ds-text-3" } as const;

function fmtMarginHold(marginUsd: number, holdHours: number | null | undefined, unfeasible: boolean): string {
  const m = fmtFixed(marginUsd, 0);
  return `${m === "—" ? "—" : `$${m}`} · ${fmtHold(holdHours, unfeasible)}`;
}

function fmtHourlyPay(v: number): string {
  if (!Number.isFinite(v) || v <= 0) return "—";
  if (v < 0.005) return "<$0.01/h";
  return `$${fmtFixed(v, 2)}/h`;
}

function buildVerdict(c: ArbiterCandidate, activeStrategyCount: number): { text: string; tone: "up" | "info" | "warn" } {
  if (c.tier === "P") {
    if (c.statusLabel === "挂单中") {
      return { text: "当前开仓挂单等待成交 · 已锁定本组 AB 腿仓位，其他策略暂停新开仓", tone: "info" };
    }
    return { text: "当前持仓中 · 独占本组 AB 腿仓位，其他策略暂停新开仓", tone: "up" };
  }
  if (c.tier === "A") {
    const rankStr = c.rank != null ? `第 ${c.rank}` : "";
    const hourly = fmtHourlyPay(c.compositeScore);
    if (c.actionableNow) {
      if (activeStrategyCount === 1) {
        return { text: `此刻可开仓 · 单策略达标 ${rankStr}，预期时薪 ${hourly}`, tone: "up" };
      }
      return {
        text: `此刻可开仓 · 跨策略 ${rankStr}（预期时薪 ${hourly}，高出 15% 防震荡缓冲即可优先抢占租约）`,
        tone: "up",
      };
    }
    return { text: `已达标待触发 · ${rankStr}（预期时薪 ${hourly}），按时薪动态预留或等触发进场`, tone: "info" };
  }
  return { text: `未开仓原因：${c.blockReason || c.statusLabel || "暂未满足开仓条件"}`, tone: "warn" };
}

type PairSignalPanelProps = {
  bundle: PairSignalBundle;
  activeTab: SignalTabKey;
  focusSymbol: string | null;
  onTabChange: (tab: SignalTabKey, focusSymbol?: string | null) => void;
  names: Record<string, string>;
  updatedAt?: number | null;
};

export function PairSignalPanel({ bundle, activeTab, focusSymbol, onTabChange, names, updatedAt }: PairSignalPanelProps) {
  const { pair, arbiter } = bundle;
  const [expandedKey, setExpandedKey] = useState<string | null>(null);

  const hasSpread = Boolean(bundle.spreadStrategyId);
  const hasRotation = Boolean(bundle.rotationStrategyId);
  const tabOptions: { value: SignalTabKey; label: string }[] = [
    { value: "arbiter", label: "综合排行" },
    ...(hasSpread ? [{ value: "spread" as const, label: "价差均值回归" }] : []),
    ...(hasRotation ? [{ value: "rotation" as const, label: "费率对冲轮换" }] : []),
  ];
  const effectiveTab: SignalTabKey = tabOptions.some((o) => o.value === activeTab) ? activeTab : "arbiter";

  useEffect(() => setExpandedKey(null), [pair.id, effectiveTab]);

  const exA = names[pair.legA.exchangeId] ?? pair.legA.exchangeId;
  const exB = names[pair.legB.exchangeId] ?? pair.legB.exchangeId;
  const allRows = useMemo(
    () => [...arbiter.rows, ...arbiter.tierDRows],
    [arbiter.rows, arbiter.tierDRows],
  );
  const hasExpandedRow = expandedKey != null;
  const tableVirtual = useFixedVirtualList(allRows.length, 44, { threshold: hasExpandedRow ? Number.POSITIVE_INFINITY : 120, overscan: 12 });
  const tierACount = arbiter.rows.filter((r) => r.tier === "A").length;
  const topCandidate = arbiter.rows.find((r) => r.tier === "P") ?? arbiter.rows.find((r) => r.tier === "A") ?? null;
  const activeStratCount = arbiter.anchor.activeStrategyCount;

  const renderExpandedDetail = (c: ArbiterCandidate) => {
    const targetTab: SignalTabKey =
      c.nativeTab === "spread" && hasSpread ? "spread" : c.nativeTab === "rotation" && hasRotation ? "rotation" : "arbiter";
    const unfeasible = isUnfeasibleCandidate(c);
    const warmup = isWarmupCandidate(c);
    const hideEv = shouldHideEv(c);
    const verdict = buildVerdict(c, activeStratCount);
    const halfMargin = fmtFixed(c.requiredMarginUsd / 2, 0);
    const fullMargin = fmtFixed(c.requiredMarginUsd, 0);
    const volUsd = fmtFixed(c.expectedVolumeUsd, 0);
    const legNotional = fmtFixed(c.expectedVolumeUsd / 4, 0);

    return (
      <div className="bg-ds-bg-2/75 border-b border-ds-line px-4 py-3 space-y-2.5">
        <VerdictBanner tone={verdict.tone} className="flex items-center justify-between gap-3">
          <span className="min-w-0 flex-1 leading-relaxed">{verdict.text}</span>
          {targetTab !== "arbiter" && (
            <Button size="sm" variant="secondary" className="shrink-0" onClick={(e) => { e.stopPropagation(); onTabChange(targetTab, c.symbol); }}>
              查看「{strategyKindShort(c.strategyKind)}」明细 →
            </Button>
          )}
        </VerdictBanner>

        <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
          <KvCard title="这笔账怎么算" sub="单次完整开平估算">
            <KvRow label="投入保证金" value={fullMargin === "—" ? "—" : `$${fullMargin}（$${halfMargin} / 腿）`} />
            <KvRow
              label={unfeasible ? "单腿满仓计划" : "单次往返成交量"}
              value={
                warmup || hideEv ? "—"
                  : unfeasible ? (legNotional === "—" ? "—" : `$${legNotional}（双向往返 $${volUsd}）`)
                  : volUsd === "—" ? "—" : `$${volUsd}（单腿 $${legNotional}）`
              }
            />
            <KvRow label={c.strategyKind === "rotation" ? "评估窗口 (≤24h)" : "预计持仓"} value={fmtHoldVerbose(c.expectedHoldHours, unfeasible)} tone={unfeasible ? "warn" : "default"} />
            <KvRow label="预计单次净赚" value={hideEv ? "—" : fmtSignedUsdEv(c.expectedNetUsd)} tone={evTone(c.expectedNetUsd, hideEv)} />
          </KvCard>

          <KvCard title="策略核心依据" sub={strategyKindShort(c.strategyKind)}>
            {c.proofItems.map((item) => (
              <KvRow
                key={item.label}
                label={item.label}
                value={item.value}
                tone={item.tone === "up" || item.tone === "down" || item.tone === "info" || item.tone === "warn" ? item.tone : "default"}
              />
            ))}
          </KvCard>
        </div>
      </div>
    );
  };

  const renderArbiterRow = (c: ArbiterCandidate) => {
    const k = rowKey(c);
    const expanded = expandedKey === k;
    const tb = tierBadge(c);
    const unfeasible = isUnfeasibleCandidate(c);
    const warmup = isWarmupCandidate(c);
    const hideEv = shouldHideEv(c);
    const noEff =
      unfeasible ||
      warmup ||
      c.expectedHoldHours == null ||
      !Number.isFinite(c.expectedHoldHours) ||
      c.expectedHoldHours <= 0;
    const effCls = `py-2.5 px-2 num text-xs whitespace-nowrap overflow-hidden ${noEff ? "text-ds-text-3" : "text-ds-text-1"}`;
    const sym = displaySymbol(c.symbol);

    return (
      <Fragment key={k}>
        <tr
          tabIndex={0}
          aria-expanded={expanded}
          onClick={() => setExpandedKey(expanded ? null : k)}
          onKeyDown={(e) => expandRowKeyDown(e, () => setExpandedKey(expanded ? null : k))}
          className={`cursor-pointer border-b border-ds-line/55 transition-colors hover:bg-ds-hover/50 ds-focus-ring ${expanded ? "bg-ds-hover/40" : ""} ${c.tier === "C" || c.tier === "D" ? "opacity-85" : ""}`}
        >
          <td className="py-2.5 pl-3 pr-2 num text-xs text-ds-text-3 whitespace-nowrap overflow-hidden">
            {c.tier === "P" ? <Badge tone={c.statusLabel === "挂单中" ? "info" : "up"}>{c.statusLabel === "挂单中" ? "挂单" : "持仓"}</Badge> : c.rank != null ? <span className="font-semibold text-ds-text-1">#{c.rank}</span> : "—"}
          </td>
          <td className="py-2.5 px-2 whitespace-nowrap overflow-hidden">
            <ExpandableChevronCell expanded={expanded} label={sym} title={sym} />
          </td>
          <td className="py-2.5 px-2 whitespace-nowrap overflow-hidden">
            <Badge variant="tag" tone={c.strategyKind === "spread" ? "info" : "neutral"}>{strategyKindShort(c.strategyKind)}</Badge>
          </td>
          <td className="py-2.5 pl-2 pr-4 text-xs text-ds-text-2 truncate max-w-0 overflow-hidden" title={c.triggerSummary}>{c.triggerSummary}</td>
          <td className={`py-2.5 px-2 num text-xs font-semibold whitespace-nowrap overflow-hidden ${EV_TEXT_CLS[evTone(c.expectedNetUsd, hideEv)]}`}>
            {hideEv ? "—" : fmtSignedUsdEv(c.expectedNetUsd)}
          </td>
          <td className="py-2.5 px-2 num text-xs text-ds-text-2 whitespace-nowrap overflow-hidden">
            {fmtMarginHold(c.requiredMarginUsd, c.expectedHoldHours, unfeasible)}
          </td>
          <td className={effCls}>{noEff || c.rVol == null ? "—" : fmtFixed(c.rVol, 1, "x/h")}</td>
          <td className={effCls}>{noEff || c.rProfit == null ? "—" : fmtFixed(c.rProfit, 1, " bp/h")}</td>
          <td className={`py-2.5 px-2 num text-xs font-semibold whitespace-nowrap overflow-hidden ${Number.isFinite(c.compositeScore) && c.compositeScore > 0 ? "text-ds-accent" : "text-ds-text-3"}`}>
            {fmtHourlyPay(c.compositeScore)}
          </td>
          <td className="py-2.5 pl-2 pr-3 whitespace-nowrap overflow-hidden"><Badge tone={tb.tone}>{tb.label}</Badge></td>
        </tr>
        {expanded && (
          <tr><td colSpan={10} className="p-0">{renderExpandedDetail(c)}</td></tr>
        )}
      </Fragment>
    );
  };

  return (
    <div className="flex flex-col gap-3 h-full min-h-0">
      <div className="flex items-center justify-between gap-3 pb-2 border-b border-ds-line">
        <div className="flex items-center gap-2.5 min-w-0">
          <div className="text-base font-semibold text-ds-text-1 shrink-0">信号数据</div>
          <Badge variant="tag" tone="neutral" className="truncate">{exA} ↔ {exB}</Badge>
          {updatedAt != null && (
            <span className="text-xs text-ds-text-3 num whitespace-nowrap shrink-0">更新于 {fmtClock(updatedAt)}</span>
          )}
        </div>
        <div className="shrink-0">
          <SegmentedControl ariaLabel="信号数据视图切换" options={tabOptions} value={effectiveTab} onChange={(v) => onTabChange(v as SignalTabKey, null)} />
        </div>
      </div>

      {effectiveTab === "arbiter" && (
        <div className="flex-1 min-h-0 flex flex-col gap-3">
          <div className="shrink-0 grid grid-cols-2 gap-3 lg:grid-cols-4">
            <StatCard
              compact
              title="可开仓竞标"
              value={`${tierACount} / ${arbiter.rows.length}`}
              sub={
                arbiter.rows.some((r) => r.tier === "P")
                  ? tierACount > 0
                    ? "不含当前持仓 · 达标参与排名"
                    : "不含当前持仓 · 暂无达标"
                  : tierACount > 0
                    ? "达标参与 #1/#2 排名"
                    : "暂无达标标的"
              }
            />
            <StatCard
              compact
              title="当前榜首 / 持仓"
              value={topCandidate ? `${displaySymbol(topCandidate.symbol)} · ${strategyKindShort(topCandidate.strategyKind)}` : "暂无合格标的"}
              sub={
                topCandidate
                  ? topCandidate.tier === "P"
                    ? topCandidate.statusLabel === "挂单中"
                      ? topCandidate.triggerSummary
                      : `独占持仓 · ${topCandidate.triggerSummary.replace(/^持仓\s*/, "")}`
                    : `${Number.isFinite(topCandidate.compositeScore) && topCandidate.compositeScore > 0 ? `时薪 ${fmtHourlyPay(topCandidate.compositeScore)}` : "等待合格信号"} · ${shouldHideEv(topCandidate) ? "—" : fmtSignedUsdEv(topCandidate.expectedNetUsd)}`
                  : "等待合格信号"
              }
            />
            <StatCard compact title="跨策略调度规则" value="按时薪动态优先" sub="赚钱优先 · 同档比刷量 · 15% 防震荡缓冲" />
            <StatCard compact title="容器调度状态" value={arbiter.dispatchStatus} sub={pair.masterEnabled ? "总闸开 · 合格抢租约" : "总闸关 · 仅护仓"} />
          </div>

          <SignalTableShell
            containerRef={tableVirtual.containerRef}
            onScroll={tableVirtual.onScroll}
            columns={ARBITER_COLUMNS}
            useColGroup
            disableVirtualization={hasExpandedRow}
            wrapperClassName="flex-1 min-h-0 flex flex-col rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card overflow-hidden"
            scrollClassName="flex-1 min-h-0 overflow-auto [overflow-anchor:none]"
            theadClassName="bg-ds-panel-2"
            tableClassName="w-full min-w-[980px] table-fixed border-separate border-spacing-0 text-left [&_tbody>tr>td]:border-b [&_tbody>tr>td]:border-ds-line/55"
          >
            <tbody>
              {allRows.length === 0 ? (
                <EmptyTableRow colSpan={10} message="当前无实盘竞标或拦截信号。" className="py-8 text-center text-xs text-ds-text-3" />
              ) : (
                <>
                  <VirtualSpacerRow colSpan={10} height={tableVirtual.window.offsetBefore} />
                  {allRows.slice(tableVirtual.window.start, tableVirtual.window.end).map(renderArbiterRow)}
                  <VirtualSpacerRow colSpan={10} height={tableVirtual.window.offsetAfter} />
                </>
              )}
            </tbody>
          </SignalTableShell>
        </div>
      )}

      {effectiveTab === "spread" && (
        <div className="flex-1 min-h-0">
          {bundle.spreadAuto || bundle.spreadManual ? (
            <AnalyzePanel
              analysis={
                bundle.spreadAuto
                  ? { mode: "auto", id: bundle.spreadStrategyId ?? "", legs: bundle.spreadLegsLabel ?? `${exA} ↔ ${exB}`, pool: bundle.spreadAuto }
                  : { mode: "manual", id: bundle.spreadStrategyId ?? "", legs: bundle.spreadLegsLabel ?? `${exA} ↔ ${exB}`, result: bundle.spreadManual! }
              }
              focusSymbol={focusSymbol}
              embedded
            />
          ) : (
            <div className="rounded-ds-md border border-ds-line bg-ds-panel p-6 text-center text-xs text-ds-text-3">暂无价差均值回归信号数据。</div>
          )}
        </div>
      )}

      {effectiveTab === "rotation" && (
        <div className="flex-1 min-h-0">
          {bundle.rotationReport ? (
            <RotationSignalView report={bundle.rotationReport} legs={exA && exB ? `${exA} ↔ ${exB}` : ""} focusSymbol={focusSymbol} embedded />
          ) : (
            <div className="rounded-ds-md border border-ds-line bg-ds-panel p-6 text-center text-xs text-ds-text-3">暂无费率对冲轮换信号数据。</div>
          )}
        </div>
      )}
    </div>
  );
}

export default PairSignalPanel;
