import { useFixedVirtualList } from "../../hooks/useFixedVirtualList";
import { Fragment, useEffect, useState } from "react";
import { Badge, Button, Icon, SegmentedControl, StatCard, UnstyledButton } from "../ui";
import { fmtFixed, fmtSignedUsdEv } from "../../lib/format";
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
  { label: "排名", colClassName: "w-[54px]", className: "py-2 pl-3 pr-2" },
  { label: "标的", colClassName: "w-[96px]", className: "py-2 px-2" },
  { label: "策略", colClassName: "w-[86px]", className: "py-2 px-2" },
  { label: "触发与现状", className: "py-2 px-2" },
  { label: "预计净赚", colClassName: "w-[82px]", className: "py-2 px-2" },
  { label: "保证金·持仓", colClassName: "w-[116px]", className: "py-2 px-2" },
  { label: "刷量效率", colClassName: "w-[80px]", className: "py-2 px-2" },
  { label: "净赚效率", colClassName: "w-[84px]", className: "py-2 px-2" },
  { label: "综合分", colClassName: "w-[62px]", className: "py-2 px-2" },
  { label: "状态", colClassName: "w-[104px]", className: "py-2 pl-2 pr-3" },
];

const fmtHold = (hours: number, unfeasible: boolean) =>
  unfeasible ? "无法回本" : !Number.isFinite(hours) || hours <= 0 ? "—" : hours < 1 ? `${Math.round(hours * 60)}m` : fmtFixed(hours, 1, "h");

const fmtHoldVerbose = (hours: number, unfeasible: boolean) =>
  unfeasible ? "无法回本" : !Number.isFinite(hours) || hours <= 0 ? "—" : hours < 1 ? `约 ${Math.round(hours * 60)} 分钟` : `约 ${fmtFixed(hours, 1, " 小时")}`;

const isUnfeasibleCandidate = (c: ArbiterCandidate) =>
  c.statusLabel === "无法回本" || ((c.tier === "C" || c.tier === "D") && (!Number.isFinite(c.expectedHoldHours) || c.expectedHoldHours <= 0));

const isWarmupCandidate = (c: ArbiterCandidate) => c.statusLabel === "预热中";

function tierBadge(c: ArbiterCandidate): { label: string; tone: "up" | "info" | "warn" | "down" | "neutral" } {
  if (c.tier === "P") return { label: "持仓中", tone: "up" };
  if (c.tier === "A") return { label: c.statusLabel || (c.actionableNow ? "可开仓" : "达标待触发"), tone: c.actionableNow ? "up" : "info" };
  if (c.tier === "B") return { label: c.statusLabel || "观察中", tone: "neutral" };
  if (c.tier === "D") return { label: c.statusLabel || "未参竞", tone: "neutral" };
  return { label: c.statusLabel || "未达门槛", tone: "warn" };
}

const rowKey = (c: ArbiterCandidate) => `${c.strategyId}:${c.symbol}`;

const evTone = (v: number, warmup: boolean): "up" | "down" | "muted" =>
  warmup || !Number.isFinite(v) ? "muted" : v < -1e-6 ? "down" : v >= 0.005 ? "up" : "muted";

const EV_TEXT_CLS = { up: "text-ds-up", down: "text-ds-down", muted: "text-ds-text-3" } as const;

function fmtMarginHold(marginUsd: number, holdHours: number, unfeasible: boolean): string {
  const m = fmtFixed(marginUsd, 0);
  return `${m === "—" ? "—" : `$${m}`} · ${fmtHold(holdHours, unfeasible)}`;
}

function buildVerdict(c: ArbiterCandidate, activeStrategyCount: number): { text: string; tone: "up" | "info" | "warn" } {
  if (c.tier === "P") return { text: "当前持仓中 · 独占本组 AB 腿仓位，其他策略暂停新开仓", tone: "up" };
  if (c.tier === "A") {
    const scoreStr = fmtFixed(c.compositeScore, 1);
    const rankStr = c.rank != null ? `第 ${c.rank}` : "";
    if (c.actionableNow) {
      if (activeStrategyCount === 1) {
        return { text: `此刻可开仓 · 单策略达标 ${rankStr}，按绝对基准（10x/h · 10 bp/h）评得 ${scoreStr} 分`, tone: "up" };
      }
      return {
        text: `此刻可开仓 · 跨策略 ${rankStr}（刷量 ${fmtFixed(c.sVol * 100, 0)} 分 × 60% + 收益 ${fmtFixed(c.sProfit * 100, 0)} 分 × 40% = ${scoreStr} 分，可直接抢占租约）`,
        tone: "up",
      };
    }
    return { text: `已达标待触发 · 综合 ${rankStr}（${scoreStr} 分），不空占租约，等价格触发后再进场`, tone: "info" };
  }
  return { text: `未开仓原因：${c.blockReason || c.statusLabel || "暂未满足开仓条件"}`, tone: "warn" };
}

type PairSignalPanelProps = {
  bundle: PairSignalBundle;
  activeTab: SignalTabKey;
  focusSymbol: string | null;
  onTabChange: (tab: SignalTabKey, focusSymbol?: string | null) => void;
  names: Record<string, string>;
};

export function PairSignalPanel({ bundle, activeTab, focusSymbol, onTabChange, names }: PairSignalPanelProps) {
  const { pair, arbiter } = bundle;
  const [expandedKey, setExpandedKey] = useState<string | null>(null);
  const [showTierD, setShowTierD] = useState(false);

  const hasSpread = Boolean(bundle.spreadStrategyId);
  const hasRotation = Boolean(bundle.rotationStrategyId);
  const tabOptions: { value: SignalTabKey; label: string }[] = [
    { value: "arbiter", label: "综合排行" },
    ...(hasSpread ? [{ value: "spread" as const, label: "价差均值回归" }] : []),
    ...(hasRotation ? [{ value: "rotation" as const, label: "费率对冲轮换" }] : []),
  ];
  const effectiveTab: SignalTabKey = tabOptions.some((o) => o.value === activeTab) ? activeTab : "arbiter";

  useEffect(() => setExpandedKey(null), [pair.id, effectiveTab]);
  useEffect(() => setShowTierD(false), [pair.id]);

  const exA = names[pair.legA.exchangeId] ?? pair.legA.exchangeId;
  const exB = names[pair.legB.exchangeId] ?? pair.legB.exchangeId;
  const activeRows = arbiter.rows.filter((r) => r.tier !== "C");
  const blockedRows = arbiter.rows.filter((r) => r.tier === "C");
  const blockedVirtual = useFixedVirtualList(blockedRows.length, 46, { threshold: 40, overscan: 12 });
  const tierACount = arbiter.rows.filter((r) => r.tier === "A").length;
  const topCandidate = arbiter.rows.find((r) => r.tier === "P") ?? arbiter.rows.find((r) => r.tier === "A") ?? null;
  const activeStratCount = arbiter.anchor.activeStrategyCount;
  const ruleSub =
    activeStratCount >= 2
      ? `${activeStratCount} 个策略各派第 1 名等权定基准`
      : activeStratCount === 1
        ? "单策略合格 · 绝对基准 (10x/h · 10 bp/h)"
        : "当前暂无合格标的，等待触发";

  const renderExpandedDetail = (c: ArbiterCandidate) => {
    const targetTab: SignalTabKey =
      c.nativeTab === "spread" && hasSpread ? "spread" : c.nativeTab === "rotation" && hasRotation ? "rotation" : "arbiter";
    const unfeasible = isUnfeasibleCandidate(c);
    const warmup = isWarmupCandidate(c);
    const verdict = buildVerdict(c, activeStratCount);
    const halfMargin = fmtFixed(c.requiredMarginUsd / 2, 0);
    const fullMargin = fmtFixed(c.requiredMarginUsd, 0);
    const volUsd = fmtFixed(c.expectedVolumeUsd, 0);
    const legNotional = fmtFixed(c.expectedVolumeUsd / 4, 0);

    return (
      <div className="bg-ds-bg-2/75 border-b border-ds-line px-4 py-3 space-y-2.5">
        <VerdictBanner tone={verdict.tone} className="flex flex-wrap items-center justify-between gap-2">
          <span className="leading-relaxed">{verdict.text}</span>
          {targetTab !== "arbiter" && (
            <Button size="sm" variant="secondary" onClick={(e) => { e.stopPropagation(); onTabChange(targetTab, c.symbol); }}>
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
                warmup ? "—"
                  : unfeasible ? (legNotional === "—" ? "—" : `$${legNotional}（双向往返 $${volUsd}）`)
                  : volUsd === "—" ? "—" : `$${volUsd}（单腿 $${legNotional}）`
              }
            />
            <KvRow label="预计持仓" value={fmtHoldVerbose(c.expectedHoldHours, unfeasible)} tone={unfeasible ? "warn" : "default"} />
            <KvRow label="预计单次净赚" value={warmup ? "—" : fmtSignedUsdEv(c.expectedNetUsd)} tone={evTone(c.expectedNetUsd, warmup)} />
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
    const noEff = unfeasible || warmup || !Number.isFinite(c.expectedHoldHours) || c.expectedHoldHours <= 0;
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
            {c.tier === "P" ? <Badge tone="up">持仓</Badge> : c.rank != null ? <span className="font-semibold text-ds-text-1">#{c.rank}</span> : "—"}
          </td>
          <td className="py-2.5 px-2 whitespace-nowrap overflow-hidden">
            <ExpandableChevronCell expanded={expanded} label={sym} title={sym} />
          </td>
          <td className="py-2.5 px-2 whitespace-nowrap overflow-hidden">
            <Badge variant="tag" tone={c.strategyKind === "spread" ? "info" : "neutral"}>{strategyKindShort(c.strategyKind)}</Badge>
          </td>
          <td className="py-2.5 px-2 text-xs text-ds-text-2 truncate max-w-0 overflow-hidden" title={c.triggerSummary}>{c.triggerSummary}</td>
          <td className={`py-2.5 px-2 num text-xs font-semibold whitespace-nowrap overflow-hidden ${EV_TEXT_CLS[evTone(c.expectedNetUsd, warmup)]}`}>
            {warmup ? "—" : fmtSignedUsdEv(c.expectedNetUsd)}
          </td>
          <td className="py-2.5 px-2 num text-xs text-ds-text-2 whitespace-nowrap overflow-hidden">
            {fmtMarginHold(c.requiredMarginUsd, c.expectedHoldHours, unfeasible)}
          </td>
          <td className={effCls}>{noEff ? "—" : fmtFixed(c.rVol, 1, "x/h")}</td>
          <td className={effCls}>{noEff ? "—" : fmtFixed(c.rProfit, 1, " bp/h")}</td>
          <td className={`py-2.5 px-2 num text-xs font-semibold whitespace-nowrap overflow-hidden ${c.compositeScore > 0 ? "text-ds-accent" : "text-ds-text-3"}`}>
            {c.compositeScore > 0 ? fmtFixed(c.compositeScore, 1) : "—"}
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
      <div className="flex flex-wrap items-center justify-between gap-3 pb-2 border-b border-ds-line">
        <div className="flex items-center gap-2.5 min-w-0">
          <div className="text-base font-semibold text-ds-text-1">信号数据</div>
          <Badge variant="tag" tone="neutral">{exA} ↔ {exB}</Badge>
        </div>
        <SegmentedControl ariaLabel="信号数据视图切换" options={tabOptions} value={effectiveTab} onChange={(v) => onTabChange(v as SignalTabKey, null)} />
      </div>

      {effectiveTab === "arbiter" && (
        <div className="flex-1 min-h-0 overflow-y-auto space-y-3">
          <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
            <StatCard title="可开仓竞标" value={`${tierACount} / ${arbiter.rows.length}`} sub={tierACount > 0 ? "仅达标标的参与 #1/#2 排名" : "当前均未达各策略门槛"} />
            <StatCard
              title="当前榜首 / 持仓"
              value={topCandidate ? `${displaySymbol(topCandidate.symbol)} · ${strategyKindShort(topCandidate.strategyKind)}` : "暂无合格标的"}
              sub={
                topCandidate
                  ? `${topCandidate.compositeScore > 0 ? `综合 ${fmtFixed(topCandidate.compositeScore, 1)} 分` : topCandidate.tier === "P" ? "当前独占租约持仓" : "综合 —"} · ${isWarmupCandidate(topCandidate) ? "—" : fmtSignedUsdEv(topCandidate.expectedNetUsd)}`
                  : "等待策略产生合格信号"
              }
            />
            <StatCard title="跨策略排序规则" value="60% 刷量 + 40% 收益" sub={ruleSub} />
            <StatCard title="容器调度状态" value={arbiter.dispatchStatus} sub={pair.masterEnabled ? "总闸开启 · 仅此刻可开标的抢租约" : "总闸关闭 · 已有持仓仅护仓"} />
          </div>

          <SignalTableShell
            containerRef={blockedVirtual.containerRef}
            onScroll={blockedVirtual.onScroll}
            columns={ARBITER_COLUMNS}
            useColGroup
            wrapperClassName="rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card overflow-hidden"
            scrollClassName={blockedVirtual.active ? "overflow-auto max-h-[70vh]" : "overflow-x-auto"}
            tableClassName="w-full min-w-[960px] table-fixed border-collapse text-left"
          >
            <tbody>
              {arbiter.rows.length === 0 ? (
                <EmptyTableRow colSpan={10} message="当前无实盘竞标或拦截信号。" className="py-8 text-center text-xs text-ds-text-3" />
              ) : (
                <>
                  {activeRows.map(renderArbiterRow)}
                  {blockedRows.length > 0 && (
                    <tr className="border-b border-ds-line/70 bg-ds-bg-2/50">
                      <td colSpan={10} className="px-3 py-1.5 text-[11px] font-medium text-ds-text-3">
                        未达门槛 / 无法回本（不参与实盘竞标：先按净赚效率排，再按距回本 bps 排）
                      </td>
                    </tr>
                  )}
                  <VirtualSpacerRow colSpan={10} height={blockedVirtual.window.offsetBefore} />
                  {blockedRows.slice(blockedVirtual.window.start, blockedVirtual.window.end).map(renderArbiterRow)}
                  <VirtualSpacerRow colSpan={10} height={blockedVirtual.window.offsetAfter} />
                </>
              )}
            </tbody>
            {arbiter.tierDRows.length > 0 && (
              <tbody className="border-t border-ds-line bg-ds-bg-2/30">
                <tr>
                  <td colSpan={10} className="p-0">
                    <UnstyledButton
                      onClick={() => setShowTierD((s) => !s)}
                      className="w-full flex items-center justify-between px-3 py-2 text-xs text-ds-text-2 hover:bg-ds-hover/45 cursor-pointer"
                    >
                      <span className="inline-flex items-center gap-1.5">
                        <Icon name={showTierD ? "chevron-down" : "chevron-right"} size={12} className="text-ds-text-3" />
                        <span>预热中 / 演练 / 已停用（{arbiter.tierDRows.length} 条，默认折叠不刷屏）</span>
                      </span>
                      <span className="text-ds-text-3">{showTierD ? "收起" : "展开查看"}</span>
                    </UnstyledButton>
                  </td>
                </tr>
                {showTierD && arbiter.tierDRows.map(renderArbiterRow)}
              </tbody>
            )}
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
