import { Fragment, useEffect, useState } from "react";
import { Badge, Button, Icon, SegmentedControl, StatCard, UnstyledButton } from "../ui";
import { fmtFixed, fmtSignedUsd } from "../../lib/format";
import { displaySymbol } from "../../lib/symbol";
import {
  strategyKindLabel,
  strategyKindShort,
  type ArbiterCandidate,
  type PairSignalBundle,
} from "../../lib/types";
import type { SignalTabKey } from "../../store/useStrategyUiStore";
import AnalyzePanel from "./AnalyzePanel";
import RotationSignalView from "./rotation/RotationSignalView";
import { KvCard, KvRow } from "./SignalKv";

function fmtHold(hours: number): string {
  if (!Number.isFinite(hours) || hours <= 0) return "—";
  if (hours < 1) return `${Math.round(hours * 60)}m`;
  return fmtFixed(hours, 1, "h");
}

function tierBadge(c: ArbiterCandidate): {
  label: string;
  tone: "up" | "info" | "warn" | "down" | "neutral";
} {
  if (c.tier === "P") return { label: "持仓中", tone: "up" };
  if (c.tier === "A") return { label: c.statusLabel || "竞标中", tone: "info" };
  if (c.tier === "B") return { label: c.statusLabel || "观察中", tone: "neutral" };
  if (c.tier === "D") return { label: c.statusLabel || "未参竞", tone: "neutral" };
  return { label: c.statusLabel || "拦截", tone: "warn" };
}

function rowKey(c: ArbiterCandidate): string {
  return `${c.strategyId}:${c.symbol}`;
}

function fmtMarginHold(marginUsd: number, holdHours: number): string {
  const m = fmtFixed(marginUsd, 0);
  return `${m === "—" ? "—" : `$${m}`} · ${fmtHold(holdHours)}`;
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

  const tierACount = arbiter.rows.filter((r) => r.tier === "A").length;
  const totalEvaluated = arbiter.rows.length + arbiter.tierDRows.length;
  const topCandidate =
    arbiter.rows.find((r) => r.tier === "P") ??
    arbiter.rows.find((r) => r.tier === "A") ??
    null;

  const renderExpandedDetail = (c: ArbiterCandidate) => {
    const targetTab: SignalTabKey =
      c.nativeTab === "spread"
        ? hasSpread
          ? "spread"
          : "arbiter"
        : hasRotation
          ? "rotation"
          : "arbiter";
    const volUsd = fmtFixed(c.expectedVolumeUsd, 0);
    return (
      <div className="bg-ds-bg-2/70 border-t border-ds-line/60 px-4 py-3 space-y-2.5">
        <div className="grid grid-cols-1 gap-3 lg:grid-cols-3">
          <KvCard title="跨策略评分与对位">
            <KvRow
              label="综合仲裁分 (60/40)"
              value={c.compositeScore > 0 ? fmtFixed(c.compositeScore, 1) : "—"}
              tone="accent"
            />
            <KvRow
              label="量效饱和 S_vol"
              value={fmtFixed(Number.isFinite(c.sVol) ? c.sVol * 100 : null, 1, "%")}
            />
            <KvRow
              label="利效饱和 S_profit"
              value={fmtFixed(Number.isFinite(c.sProfit) ? c.sProfit * 100 : null, 1, "%")}
            />
            <KvRow
              label="策略等权锚点"
              value={`${fmtFixed(arbiter.anchor.mVol, 2, "x/h")} · ${fmtFixed(arbiter.anchor.mProfit, 1, " bp/h")}`}
              tone="muted"
            />
          </KvCard>

          <KvCard title="单位小时经济性">
            <KvRow
              label="单次期望净赚 EV"
              value={fmtSignedUsd(c.expectedNetUsd)}
              tone={c.expectedNetUsd >= 0 ? "up" : "down"}
            />
            <KvRow
              label="双腿保证金 / 预计持仓"
              value={fmtMarginHold(c.requiredMarginUsd, c.expectedHoldHours)}
            />
            <KvRow
              label="预计往返成交量"
              value={volUsd === "—" ? "—" : `$${volUsd}`}
            />
            <KvRow
              label="效率 (量效 / 利效)"
              value={`${fmtFixed(c.rVol, 2, "x/h")} · ${fmtFixed(c.rProfit, 1, " bp/h")}`}
              tone="muted"
            />
          </KvCard>

          <KvCard title={c.blockReason ? "拦截原因与诊断" : "策略核心佐证"}>
            {c.blockReason && (
              <div className="rounded-ds-xs border border-ds-warn/30 bg-ds-bg-2 px-2 py-1 text-xs text-ds-warn">
                {c.blockReason}
              </div>
            )}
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

        {targetTab !== "arbiter" && (
          <div className="flex items-center justify-end">
            <Button
              size="sm"
              variant="secondary"
              onClick={() => onTabChange(targetTab, c.symbol)}
            >
              跳转至「{strategyKindLabel(c.strategyKind)}」原生明细
            </Button>
          </div>
        )}
      </div>
    );
  };

  const renderArbiterRow = (c: ArbiterCandidate) => {
    const k = rowKey(c);
    const expanded = expandedKey === k;
    const tb = tierBadge(c);
    const dim = c.tier === "C" || c.tier === "D";
    return (
      <Fragment key={k}>
        <tr
          onClick={() => setExpandedKey(expanded ? null : k)}
          className={`cursor-pointer border-b border-ds-line/50 transition-colors hover:bg-ds-hover/50 ${
            expanded ? "bg-ds-hover/35" : ""
          } ${dim ? "opacity-75" : ""}`}
        >
          <td className="py-2 pl-3 pr-2 num text-xs text-ds-text-2 whitespace-nowrap">
            {c.tier === "P" ? (
              <Badge tone="up">持仓</Badge>
            ) : c.rank != null ? (
              <span className="font-semibold text-ds-text-1">#{c.rank}</span>
            ) : (
              "—"
            )}
          </td>
          <td className="py-2 px-2 whitespace-nowrap">
            <span className="inline-flex items-center gap-1.5">
              <Icon
                name={expanded ? "chevron-down" : "chevron-right"}
                size={12}
                className="text-ds-text-3 shrink-0"
              />
              <span className="font-semibold text-xs text-ds-text-1 num">
                {displaySymbol(c.symbol)}
              </span>
            </span>
          </td>
          <td className="py-2 px-2 whitespace-nowrap">
            <Badge variant="tag" tone={c.strategyKind === "spread" ? "info" : "neutral"}>
              {strategyKindShort(c.strategyKind)}
            </Badge>
          </td>
          <td className="py-2 px-2 text-xs text-ds-text-2 max-w-[190px] truncate">
            {c.triggerSummary}
          </td>
          <td
            className={`py-2 px-2 num text-xs font-medium whitespace-nowrap ${
              c.expectedNetUsd >= 0 ? "text-ds-up" : "text-ds-down"
            }`}
          >
            {fmtSignedUsd(c.expectedNetUsd)}
          </td>
          <td className="py-2 px-2 num text-xs text-ds-text-2 whitespace-nowrap">
            {fmtMarginHold(c.requiredMarginUsd, c.expectedHoldHours)}
          </td>
          <td className="py-2 px-2 num text-xs text-ds-text-1 whitespace-nowrap">
            {fmtFixed(c.rVol, 2, "x/h")}
          </td>
          <td className="py-2 px-2 num text-xs text-ds-text-1 whitespace-nowrap">
            {fmtFixed(c.rProfit, 1, " bp/h")}
          </td>
          <td className="py-2 px-2 num text-xs font-semibold text-ds-accent whitespace-nowrap">
            {c.compositeScore > 0 ? fmtFixed(c.compositeScore, 1) : "—"}
          </td>
          <td className="py-2 pl-2 pr-3 whitespace-nowrap text-right">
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
              title="竞标池覆盖"
              value={`${tierACount} / ${totalEvaluated}`}
              sub={`${arbiter.anchor.activeStrategyCount} 个活跃策略参与等权竞标`}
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
                  ? `综合分 ${fmtFixed(topCandidate.compositeScore, 1)} · EV ${fmtSignedUsd(topCandidate.expectedNetUsd)}`
                  : "等待策略产生合格信号"
              }
            />
            <StatCard
              title="策略等权锚点"
              value={fmtFixed(arbiter.anchor.mVol, 2, "x/h")}
              sub={`利效锚点 ${fmtFixed(arbiter.anchor.mProfit, 1, " bp/h")}（60/40 饱和）`}
            />
            <StatCard
              title="容器调度状态"
              value={arbiter.dispatchStatus}
              sub={pair.masterEnabled ? "总闸开启 · 独立拉取仲裁" : "总闸关闭 · 已有持仓仅护仓"}
            />
          </div>

          {/* 10-Column Unified Arbiter Table (shared colgroup for Tier D) */}
          <div className="rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card overflow-hidden">
            <div className="overflow-x-auto">
              <table className="w-full border-collapse text-left">
                <colgroup>
                  <col className="w-[62px]" />
                  <col className="w-[108px]" />
                  <col className="w-[88px]" />
                  <col />
                  <col className="w-[82px]" />
                  <col className="w-[112px]" />
                  <col className="w-[80px]" />
                  <col className="w-[88px]" />
                  <col className="w-[68px]" />
                  <col className="w-[84px]" />
                </colgroup>
                <thead>
                  <tr className="border-b border-ds-line bg-ds-bg-2/50 text-[11px] font-medium text-ds-text-3">
                    <th className="py-2 pl-3 pr-2">排名</th>
                    <th className="py-2 px-2">标的</th>
                    <th className="py-2 px-2">策略</th>
                    <th className="py-2 px-2">方向 / 触发</th>
                    <th className="py-2 px-2">单次EV</th>
                    <th className="py-2 px-2">保证金·持仓</th>
                    <th className="py-2 px-2">量效</th>
                    <th className="py-2 px-2">利效</th>
                    <th className="py-2 px-2">综合分</th>
                    <th className="py-2 pl-2 pr-3 text-right">状态</th>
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
                    arbiter.rows.map(renderArbiterRow)
                  )}
                </tbody>
                {arbiter.tierDRows.length > 0 && (
                  <tbody className="border-t border-ds-line bg-ds-bg-2/30">
                    <tr>
                      <td colSpan={10} className="p-0">
                        <UnstyledButton
                          onClick={() => setShowTierD((s) => !s)}
                          className="w-full flex items-center justify-between px-3 py-2 text-xs text-ds-text-2 hover:bg-ds-hover/40 cursor-pointer"
                        >
                          <span className="inline-flex items-center gap-1.5">
                            <Icon
                              name={showTierD ? "chevron-down" : "chevron-right"}
                              size={12}
                              className="text-ds-text-3"
                            />
                            <span>
                              演练 / 已停用策略信号（{arbiter.tierDRows.length} 条，不参与实盘竞标）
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
