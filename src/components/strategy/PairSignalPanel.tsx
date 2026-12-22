import { useFixedVirtualList } from "../../hooks/useFixedVirtualList";
import { Fragment, useEffect, useState } from "react";
import { Badge, Button, Icon, SegmentedControl, StatCard, UnstyledButton } from "../ui";
import { fmtFixed, fmtSignedUsdEv } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import {
  strategyKindShort,
  type ArbiterCandidate,
  type PairSignalBundle,
} from "../../lib/types";
import type { SignalTabKey } from "../../store/useStrategyUiStore";
import AnalyzePanel from "./AnalyzePanel";
import RotationSignalView from "./rotation/RotationSignalView";
import { KvCard, KvRow } from "./SignalKv";

function fmtHold(hours: number, isUnfeasible: boolean): string {
  if (isUnfeasible) return "无法回本";
  if (!Number.isFinite(hours) || hours <= 0) return "—";
  if (hours < 1) return `${Math.round(hours * 60)}m`;
  return fmtFixed(hours, 1, "h");
}

function fmtHoldVerbose(hours: number, isUnfeasible: boolean): string {
  if (isUnfeasible) return "无法回本";
  if (!Number.isFinite(hours) || hours <= 0) return "—";
  if (hours < 1) return `约 ${Math.round(hours * 60)} 分钟`;
  return `约 ${fmtFixed(hours, 1, " 小时")}`;
}

function isUnfeasibleCandidate(c: ArbiterCandidate): boolean {
  return (
    c.statusLabel === "无法回本" ||
    ((c.tier === "C" || c.tier === "D") &&
      (!Number.isFinite(c.expectedHoldHours) || c.expectedHoldHours <= 0))
  );
}

function isWarmupCandidate(c: ArbiterCandidate): boolean {
  return c.statusLabel === "预热中";
}

function tierBadge(c: ArbiterCandidate): {
  label: string;
  tone: "up" | "info" | "warn" | "down" | "neutral";
} {
  if (c.tier === "P") return { label: "持仓中", tone: "up" };
  if (c.tier === "A") {
    return {
      label: c.statusLabel || (c.actionableNow ? "可开仓" : "达标待触发"),
      tone: c.actionableNow ? "up" : "info",
    };
  }
  if (c.tier === "B") return { label: c.statusLabel || "观察中", tone: "neutral" };
  if (c.tier === "D") return { label: c.statusLabel || "未参竞", tone: "neutral" };
  return { label: c.statusLabel || "未达门槛", tone: "warn" };
}

function rowKey(c: ArbiterCandidate): string {
  return `${c.strategyId}:${c.symbol}`;
}

function evTone(v: number, warmup: boolean): "up" | "down" | "muted" {
  if (warmup || !Number.isFinite(v)) return "muted";
  if (v < -1e-6) return "down";
  if (v >= 0.005) return "up";
  return "muted";
}

function evTextClass(tone: "up" | "down" | "muted"): string {
  if (tone === "up") return "text-ds-up";
  if (tone === "down") return "text-ds-down";
  return "text-ds-text-3";
}

function fmtMarginHold(marginUsd: number, holdHours: number, isUnfeasible: boolean): string {
  const m = fmtFixed(marginUsd, 0);
  return `${m === "—" ? "—" : `$${m}`} · ${fmtHold(holdHours, isUnfeasible)}`;
}

function buildVerdict(
  c: ArbiterCandidate,
  activeStrategyCount: number,
): { text: string; tone: "up" | "info" | "warn" } {
  if (c.tier === "P") {
    return {
      text: `当前持仓中 · 独占本组 AB 腿仓位，其他策略暂停新开仓`,
      tone: "up",
    };
  }
  if (c.tier === "A") {
    const scoreStr = fmtFixed(c.compositeScore, 1);
    const rankStr = c.rank != null ? `第 ${c.rank}` : "";
    if (c.actionableNow) {
      if (activeStrategyCount === 1) {
        return {
          text: `此刻可开仓 · 单策略达标 ${rankStr}，按绝对基准（10x/h · 10 bp/h）评得 ${scoreStr} 分`,
          tone: "up",
        };
      }
      const volPts = fmtFixed(c.sVol * 100, 0);
      const profPts = fmtFixed(c.sProfit * 100, 0);
      return {
        text: `此刻可开仓 · 跨策略 ${rankStr}（刷量 ${volPts} 分 × 60% + 收益 ${profPts} 分 × 40% = ${scoreStr} 分，可直接抢占租约）`,
        tone: "up",
      };
    }
    return {
      text: `已达标待触发 · 综合 ${rankStr}（${scoreStr} 分），不空占租约，等价格触发后再进场`,
      tone: "info",
    };
  }
  const reason = c.blockReason || c.statusLabel || "暂未满足开仓条件";
  return {
    text: `未开仓原因：${reason}`,
    tone: "warn",
  };
}

type PairSignalPanelProps = {
  bundle: PairSignalBundle;
  activeTab: SignalTabKey;
  focusSymbol: string | null;
  onTabChange: (tab: SignalTabKey, focusSymbol?: string | null) => void;
  names: Record<string, string>;
};

export function PairSignalPanel({
  bundle,
  activeTab,
  focusSymbol,
  onTabChange,
  names,
}: PairSignalPanelProps) {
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

  // If activeTab is unavailable in this pair, fall back to arbiter.
  const effectiveTab: SignalTabKey = tabOptions.some((o) => o.value === activeTab)
    ? activeTab
    : "arbiter";

  useEffect(() => {
    setExpandedKey(null);
  }, [pair.id, effectiveTab]);

  useEffect(() => {
    setShowTierD(false);
  }, [pair.id]);

  const exA = names[pair.legA.exchangeId] ?? pair.legA.exchangeId;
  const exB = names[pair.legB.exchangeId] ?? pair.legB.exchangeId;

  const activeRows = arbiter.rows.filter((r) => r.tier !== "C");
  const blockedRows = arbiter.rows.filter((r) => r.tier === "C");
  const blockedVirtual = useFixedVirtualList(blockedRows.length, 46, { threshold: 40, overscan: 12 });
  const tierACount = arbiter.rows.filter((r) => r.tier === "A").length;
  const totalMain = arbiter.rows.length;
  const topCandidate =
    arbiter.rows.find((r) => r.tier === "P") ??
    arbiter.rows.find((r) => r.tier === "A") ??
    null;

  const activeStratCount = arbiter.anchor.activeStrategyCount;
  const ruleSub =
    activeStratCount >= 2
      ? `${activeStratCount} 个策略各派第 1 名等权定基准`
      : activeStratCount === 1
        ? "单策略合格 · 绝对基准 (10x/h · 10 bp/h)"
        : "当前暂无合格标的，等待触发";

  const renderExpandedDetail = (c: ArbiterCandidate) => {
    const targetTab: SignalTabKey =
      c.nativeTab === "spread"
        ? hasSpread
          ? "spread"
          : "arbiter"
        : c.nativeTab === "rotation"
          ? hasRotation
            ? "rotation"
            : "arbiter"
          : "arbiter";
    const unfeasible = isUnfeasibleCandidate(c);
    const warmup = isWarmupCandidate(c);
    const verdict = buildVerdict(c, activeStratCount);
    const verdictCls =
      verdict.tone === "up"
        ? "border-ds-up/30 bg-ds-up/10 text-ds-up"
        : verdict.tone === "info"
          ? "border-ds-info/30 bg-ds-info/10 text-ds-info"
          : "border-ds-warn/30 bg-ds-warn/10 text-ds-warn";
    const halfMargin = fmtFixed(c.requiredMarginUsd / 2, 0);
    const fullMargin = fmtFixed(c.requiredMarginUsd, 0);
    const volUsd = fmtFixed(c.expectedVolumeUsd, 0);
    const legNotional = fmtFixed(c.expectedVolumeUsd / 4, 0);
    const netTone = evTone(c.expectedNetUsd, warmup);

    return (
      <div className="bg-ds-bg-2/75 border-b border-ds-line px-4 py-3 space-y-2.5">
        <div
          className={`flex flex-wrap items-center justify-between gap-2 rounded-ds-sm border px-3 py-2 text-xs ${verdictCls}`}
        >
          <span className="leading-relaxed">{verdict.text}</span>
          {targetTab !== "arbiter" && (
            <Button
              size="sm"
              variant="secondary"
              onClick={(e) => {
                e.stopPropagation();
                onTabChange(targetTab, c.symbol);
              }}
            >
              查看「{strategyKindShort(c.strategyKind)}」明细 →
            </Button>
          )}
        </div>

        <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
          <KvCard title="这笔账怎么算" sub="单次完整开平估算">
            <KvRow
              label="投入保证金"
              value={
                fullMargin === "—" ? "—" : `$${fullMargin}（$${halfMargin} / 腿）`
              }
            />
            <KvRow
              label={unfeasible ? "单腿满仓计划" : "单次往返成交量"}
              value={
                warmup
                  ? "—"
                  : unfeasible
                    ? legNotional === "—"
                      ? "—"
                      : `$${legNotional}（双向往返 $${volUsd}）`
                    : volUsd === "—"
                      ? "—"
                      : `$${volUsd}（单腿 $${legNotional}）`
              }
            />
            <KvRow
              label="预计持仓"
              value={fmtHoldVerbose(c.expectedHoldHours, unfeasible)}
              tone={unfeasible ? "warn" : "default"}
            />
            <KvRow
              label="预计单次净赚"
              value={warmup ? "—" : fmtSignedUsdEv(c.expectedNetUsd)}
              tone={netTone}
            />
          </KvCard>

          <KvCard title="策略核心依据" sub={strategyKindShort(c.strategyKind)}>
            {c.proofItems.map((item) => (
              <KvRow
                key={item.label}
                label={item.label}
                value={item.value}
                tone={
                  item.tone === "up" ||
                  item.tone === "down" ||
                  item.tone === "info" ||
                  item.tone === "warn"
                    ? item.tone
                    : "default"
                }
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
    const dim = c.tier === "C" || c.tier === "D";
    const netTone = evTone(c.expectedNetUsd, warmup);

    return (
      <Fragment key={k}>
        <tr
          tabIndex={0}
          aria-expanded={expanded}
          onClick={() => setExpandedKey(expanded ? null : k)}
          onKeyDown={(e) => {
            if (e.key === "Enter" || e.key === " ") {
              e.preventDefault();
              setExpandedKey(expanded ? null : k);
            }
          }}
          className={`cursor-pointer border-b border-ds-line/55 transition-colors hover:bg-ds-hover/50 ds-focus-ring ${
            expanded ? "bg-ds-hover/40" : ""
          } ${dim ? "opacity-85" : ""}`}
        >
          <td className="py-2.5 pl-3 pr-2 num text-xs text-ds-text-3 whitespace-nowrap overflow-hidden">
            {c.tier === "P" ? (
              <Badge tone="up">持仓</Badge>
            ) : c.rank != null ? (
              <span className="font-semibold text-ds-text-1">#{c.rank}</span>
            ) : (
              "—"
            )}
          </td>
          <td className="py-2.5 px-2 whitespace-nowrap overflow-hidden">
            <span className="inline-flex items-center gap-1.5 max-w-full min-w-0">
              <Icon
                name={expanded ? "chevron-down" : "chevron-right"}
                size={12}
                className="text-ds-text-3 shrink-0"
              />
              <span className="font-semibold text-xs text-ds-text-1 num truncate" title={displaySymbol(c.symbol)}>
                {displaySymbol(c.symbol)}
              </span>
            </span>
          </td>
          <td className="py-2.5 px-2 whitespace-nowrap overflow-hidden">
            <Badge variant="tag" tone={c.strategyKind === "spread" ? "info" : "neutral"}>
              {strategyKindShort(c.strategyKind)}
            </Badge>
          </td>
          <td className="py-2.5 px-2 text-xs text-ds-text-2 truncate max-w-0 overflow-hidden" title={c.triggerSummary}>
            {c.triggerSummary}
          </td>
          <td
            className={`py-2.5 px-2 num text-xs font-semibold whitespace-nowrap overflow-hidden ${evTextClass(netTone)}`}
          >
            {warmup ? "—" : fmtSignedUsdEv(c.expectedNetUsd)}
          </td>
          <td className="py-2.5 px-2 num text-xs text-ds-text-2 whitespace-nowrap overflow-hidden">
            {fmtMarginHold(c.requiredMarginUsd, c.expectedHoldHours, unfeasible)}
          </td>
          <td
            className={`py-2.5 px-2 num text-xs whitespace-nowrap overflow-hidden ${
              noEff ? "text-ds-text-3" : "text-ds-text-1"
            }`}
          >
            {noEff ? "—" : fmtFixed(c.rVol, 1, "x/h")}
          </td>
          <td
            className={`py-2.5 px-2 num text-xs whitespace-nowrap overflow-hidden ${
              noEff ? "text-ds-text-3" : "text-ds-text-1"
            }`}
          >
            {noEff ? "—" : fmtFixed(c.rProfit, 1, " bp/h")}
          </td>
          <td
            className={`py-2.5 px-2 num text-xs font-semibold whitespace-nowrap overflow-hidden ${
              c.compositeScore > 0 ? "text-ds-accent" : "text-ds-text-3"
            }`}
          >
            {c.compositeScore > 0 ? fmtFixed(c.compositeScore, 1) : "—"}
          </td>
          <td className="py-2.5 pl-2 pr-3 whitespace-nowrap overflow-hidden">
            <Badge tone={tb.tone}>{tb.label}</Badge>
          </td>
        </tr>
        {expanded && (
          <tr>
            <td colSpan={10} className="p-0">
              {renderExpandedDetail(c)}
            </td>
          </tr>
        )}
      </Fragment>
    );
  };

  return (
    <div className="flex flex-col gap-3 h-full min-h-0">
      {/* Body Header + Unified Tab Bar */}
      <div className="flex flex-wrap items-center justify-between gap-3 pb-2 border-b border-ds-line">
        <div className="flex items-center gap-2.5 min-w-0">
          <div className="text-base font-semibold text-ds-text-1">信号数据</div>
          <Badge variant="tag" tone="neutral">
            {exA} ↔ {exB}
          </Badge>
        </div>
        <SegmentedControl
          ariaLabel="信号数据视图切换"
          options={tabOptions}
          value={effectiveTab}
          onChange={(v) => onTabChange(v as SignalTabKey, null)}
        />
      </div>

      {effectiveTab === "arbiter" && (
        <div className="flex-1 min-h-0 overflow-y-auto space-y-3">
          {/* 4 KPI Tiles */}
          <div className="grid grid-cols-2 gap-3 lg:grid-cols-4">
            <StatCard
              title="可开仓竞标"
              value={`${tierACount} / ${totalMain}`}
              sub={tierACount > 0 ? "仅达标标的参与 #1/#2 排名" : "当前均未达各策略门槛"}
            />
            <StatCard
              title="当前榜首 / 持仓"
              value={
                topCandidate
                  ? `${displaySymbol(topCandidate.symbol)} · ${strategyKindShort(topCandidate.strategyKind)}`
                  : "暂无合格标的"
              }
              sub={
                topCandidate
                  ? `${
                      topCandidate.compositeScore > 0
                        ? `综合 ${fmtFixed(topCandidate.compositeScore, 1)} 分`
                        : topCandidate.tier === "P"
                          ? "当前独占租约持仓"
                          : "综合 —"
                    } · ${isWarmupCandidate(topCandidate) ? "—" : fmtSignedUsdEv(topCandidate.expectedNetUsd)}`
                  : "等待策略产生合格信号"
              }
            />
            <StatCard
              title="跨策略排序规则"
              value="60% 刷量 + 40% 收益"
              sub={ruleSub}
            />
            <StatCard
              title="容器调度状态"
              value={arbiter.dispatchStatus}
              sub={
                pair.masterEnabled
                  ? "总闸开启 · 仅此刻可开标的抢租约"
                  : "总闸关闭 · 已有持仓仅护仓"
              }
            />
          </div>

          {/* 10-Column Unified Arbiter Table */}
          <div className="rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card overflow-hidden">
            <div ref={blockedVirtual.containerRef} onScroll={blockedVirtual.onScroll} className={blockedVirtual.active ? "overflow-auto max-h-[70vh]" : "overflow-x-auto"}>
              <table className="w-full min-w-[960px] table-fixed border-collapse text-left">
                <colgroup>
                  <col className="w-[54px]" />
                  <col className="w-[96px]" />
                  <col className="w-[86px]" />
                  <col />
                  <col className="w-[82px]" />
                  <col className="w-[116px]" />
                  <col className="w-[80px]" />
                  <col className="w-[84px]" />
                  <col className="w-[62px]" />
                  <col className="w-[104px]" />
                </colgroup>
                <thead>
                  <tr className="border-b border-ds-line bg-ds-bg-2/55 text-[11px] font-medium text-ds-text-3">
                    <th className="py-2 pl-3 pr-2">排名</th>
                    <th className="py-2 px-2">标的</th>
                    <th className="py-2 px-2">策略</th>
                    <th className="py-2 px-2">触发与现状</th>
                    <th className="py-2 px-2">预计净赚</th>
                    <th className="py-2 px-2">保证金·持仓</th>
                    <th className="py-2 px-2">刷量效率</th>
                    <th className="py-2 px-2">净赚效率</th>
                    <th className="py-2 px-2">综合分</th>
                    <th className="py-2 pl-2 pr-3">状态</th>
                  </tr>
                </thead>
                <tbody>
                  {arbiter.rows.length === 0 ? (
                    <tr>
                      <td colSpan={10} className="py-8 text-center text-xs text-ds-text-3">
                        当前无实盘竞标或拦截信号。
                      </td>
                    </tr>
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
                      {blockedVirtual.window.offsetBefore > 0 && (
                        <tr aria-hidden="true">
                          <td colSpan={10} style={{ height: blockedVirtual.window.offsetBefore, padding: 0, border: 0 }} />
                        </tr>
                      )}
                      {blockedRows.slice(blockedVirtual.window.start, blockedVirtual.window.end).map(renderArbiterRow)}
                      {blockedVirtual.window.offsetAfter > 0 && (
                        <tr aria-hidden="true">
                          <td colSpan={10} style={{ height: blockedVirtual.window.offsetAfter, padding: 0, border: 0 }} />
                        </tr>
                      )}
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
                            <Icon
                              name={showTierD ? "chevron-down" : "chevron-right"}
                              size={12}
                              className="text-ds-text-3"
                            />
                            <span>
                              预热中 / 演练 / 已停用（{arbiter.tierDRows.length} 条，默认折叠不刷屏）
                            </span>
                          </span>
                          <span className="text-ds-text-3">
                            {showTierD ? "收起" : "展开查看"}
                          </span>
                        </UnstyledButton>
                      </td>
                    </tr>
                    {showTierD && arbiter.tierDRows.map(renderArbiterRow)}
                  </tbody>
                )}
              </table>
            </div>
          </div>
        </div>
      )}

      {effectiveTab === "spread" && (
        <div className="flex-1 min-h-0">
          {bundle.spreadAuto ? (
            <AnalyzePanel
              analysis={{
                mode: "auto",
                id: bundle.spreadStrategyId ?? "",
                legs: bundle.spreadLegsLabel ?? `${exA} ↔ ${exB}`,
                pool: bundle.spreadAuto,
              }}
              focusSymbol={focusSymbol}
              embedded
            />
          ) : bundle.spreadManual ? (
            <AnalyzePanel
              analysis={{
                mode: "manual",
                id: bundle.spreadStrategyId ?? "",
                legs: bundle.spreadLegsLabel ?? `${exA} ↔ ${exB}`,
                result: bundle.spreadManual,
              }}
              focusSymbol={focusSymbol}
              embedded
            />
          ) : (
            <div className="rounded-ds-md border border-ds-line bg-ds-panel p-6 text-center text-xs text-ds-text-3">
              暂无价差均值回归信号数据。
            </div>
          )}
        </div>
      )}

      {effectiveTab === "rotation" && (
        <div className="flex-1 min-h-0">
          {bundle.rotationReport ? (
            <RotationSignalView
              report={bundle.rotationReport}
              legs={exA && exB ? `${exA} ↔ ${exB}` : ""}
              focusSymbol={focusSymbol}
              embedded
            />
          ) : (
            <div className="rounded-ds-md border border-ds-line bg-ds-panel p-6 text-center text-xs text-ds-text-3">
              暂无费率对冲轮换信号数据。
            </div>
          )}
        </div>
      )}
    </div>
  );
}

export default PairSignalPanel;
