import { useState } from "react";
import { Badge, Button, ConfirmDialog, Switch, Tooltip } from "../ui";
import PageState from "../PageState";
import { displaySymbol } from "../../lib/symbol";
import { fmtClock } from "../../lib/format";
import type { AccountView, LegRef, StrategyPairView, StrategyView } from "../../lib/types";

const KIND_NAMES: Record<string, string> = {
  spread: "均值回归",
  rotation: "费率轮换",
};
const kindName = (kind: string) => KIND_NAMES[kind] ?? kind;

function fmtFeePair(acc?: AccountView): string {
  if (!acc) return "";
  const m = (acc.makerFeePct * 100).toFixed(1).replace(/\.0$/, "");
  const t = (acc.takerFeePct * 100).toFixed(1).replace(/\.0$/, "");
  return `(${m}/${t} bps)`;
}

function legLine(
  tag: "A 腿" | "B 腿",
  leg: LegRef,
  names: Record<string, string>,
  accounts: AccountView[],
  dim: boolean,
) {
  const acc = accounts.find((a) => a.id === leg.accountId);
  const feeText = fmtFeePair(acc);
  return (
    <div className="grid grid-cols-[36px_minmax(150px,auto)_auto] items-center gap-2 text-xs min-w-0">
      <span className="text-ds-text-3 font-medium whitespace-nowrap">{tag}：</span>
      <span className="truncate">
        <span className={`font-semibold ${dim ? "text-ds-text-2" : "text-ds-text-1"}`}>
          {names[leg.exchangeId] ?? leg.exchangeId}
        </span>
        <span className={`ml-1.5 ${dim ? "text-ds-text-3" : "text-ds-text-2"}`}>
          {acc?.label ?? leg.accountId}
        </span>
      </span>
      {feeText && (
        <span className="num text-ds-text-3 whitespace-nowrap">{feeText}</span>
      )}
    </div>
  );
}

export function phaseMeta(
  v: Pick<StrategyView, "enabled" | "statusPhase" | "lastError" | "statusNote">,
  masterEnabled = true,
): {
  label: string;
  tone: "neutral" | "info" | "up" | "down" | "warn";
  sub: string | null;
} {
  const isHolding = v.statusPhase === "holding";
  if (!masterEnabled) {
    if (isHolding) {
      return { label: "总关·护仓", tone: "warn", sub: "只平不开，保护单维持" };
    }
    if (!v.enabled) return { label: "已停用", tone: "neutral", sub: null };
    return { label: "整组暂停", tone: "neutral", sub: null };
  }
  if (!v.enabled) {
    if (isHolding) {
      return { label: "停用·护仓", tone: "warn", sub: "只平不开，保护单维持" };
    }
    return { label: "已停用", tone: "neutral", sub: null };
  }
  if (v.statusPhase === "rescuing") {
    return { label: "补平中", tone: "warn", sub: v.statusNote || "正在对冲残余敞口" };
  }
  if (v.statusPhase === "reconciling") {
    return { label: "对账中", tone: "warn", sub: v.statusNote || null };
  }
  if (v.statusPhase === "paused") {
    return { label: "暂停保护", tone: "warn", sub: v.lastError || v.statusNote || null };
  }
  if (Boolean(v.lastError)) {
    return { label: "异常", tone: "down", sub: v.lastError || v.statusNote || null };
  }
  if (isHolding) {
    return { label: "持仓中", tone: "up", sub: null };
  }
  if (v.statusPhase === "trading") {
    return { label: "下单中", tone: "info", sub: null };
  }
  if (v.statusPhase === "recording") {
    return {
      label: v.statusNote?.startsWith("预热 ") ? "预热中" : "录制中",
      tone: "info",
      sub: v.statusNote || null,
    };
  }
  return { label: "监控中", tone: "info", sub: null };
}

function pairHeaderStatus(p: StrategyPairView): {
  label: string;
  tone: "neutral" | "info" | "up" | "warn";
} {
  const hasHolding =
    Boolean(p.leaseSymbol) || p.strategies.some((s) => s.statusPhase === "holding");
  if (!p.masterEnabled) {
    return hasHolding
      ? { label: "总关·护仓", tone: "warn" }
      : { label: "整组暂停", tone: "neutral" };
  }
  if (p.leaseSymbol) {
    const owner = p.leaseOwnerKind ? kindName(p.leaseOwnerKind) : "子策略";
    return { label: `持仓·${owner}`, tone: "up" };
  }
  const activeCount = p.strategies.filter((s) => s.enabled).length;
  if (activeCount > 0) {
    return { label: "运行中", tone: "info" };
  }
  return { label: "空仓待命", tone: "neutral" };
}

type StrategyListProps = {
  pairs?: StrategyPairView[] | null;
  data: StrategyView[] | null;
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  togglingId: string | null;
  togglingPairId?: string | null;
  deletingId?: string | null;
  deletingPairId?: string | null;
  onToggle: (v: StrategyView, next: boolean) => void;
  onTogglePair?: (pairId: string, next: boolean) => void;
  onDelete: (v: StrategyView) => void;
  onDeletePair?: (pairId: string) => void;
  onAddStrategy?: (pair: StrategyPairView) => void;
  onEdit: (v: StrategyView) => void;
  analyzingId: string | null;
  onAnalyze?: (v: StrategyView) => void;
  onAnalyzePair?: (pair: StrategyPairView) => void;
  names: Record<string, string>;
  accounts: AccountView[];
};

export default function StrategyList({
  pairs,
  data,
  loading,
  error,
  onRetry,
  togglingId,
  togglingPairId = null,
  deletingId = null,
  deletingPairId = null,
  onToggle,
  onTogglePair,
  onDelete,
  onDeletePair,
  onAddStrategy,
  onEdit,
  analyzingId,
  onAnalyzePair,
  names,
  accounts,
}: StrategyListProps) {
  const [pendingDisableSub, setPendingDisableSub] = useState<StrategyView | null>(null);
  const [pendingDeleteSub, setPendingDeleteSub] = useState<StrategyView | null>(null);
  const [pendingDisablePair, setPendingDisablePair] = useState<StrategyPairView | null>(null);
  const [pendingDeletePair, setPendingDeletePair] = useState<StrategyPairView | null>(null);

  // Derive pairs from flat `data` if `pairs` prop is not passed (test compatibility).
  const resolvedPairs: StrategyPairView[] =
    pairs ??
    (data ?? []).reduce<StrategyPairView[]>((acc, s) => {
      const key =
        s.pairId ??
        [s.legA.accountId, s.legB.accountId].sort().join("|");
      let group = acc.find((g) => g.id === key);
      if (!group) {
        group = {
          id: key,
          legA: { ...s.legA, symbol: "" },
          legB: { ...s.legB, symbol: "" },
          masterEnabled: true,
          createdAt: s.createdAt,
          leaseOwnerStrategyId: s.activeSymbol ? s.id : null,
          leaseOwnerKind: s.activeSymbol ? s.kind : null,
          leaseSymbol: s.activeSymbol ?? null,
          strategies: [],
        };
        acc.push(group);
      }
      group.strategies.push(s);
      return acc;
    }, []);

  const isNullData = pairs === undefined ? data === null : pairs === null;

  if (loading && isNullData) {
    return <PageState loading loadingText="加载策略…" />;
  }
  if (error && isNullData) {
    return <PageState error={`策略列表加载失败：${error}`} onRetry={onRetry} />;
  }
  if (resolvedPairs.length === 0) {
    return (
      <PageState empty>
        <div>
          <div className="text-[13px] font-semibold text-ds-text-1">当前没有 AB 腿策略组</div>
          <div className="mt-1">点击上方「新建策略」绑定 AB 双腿后添加子策略。</div>
        </div>
      </PageState>
    );
  }

  return (
    <div className="space-y-3">
      {error && (
        <div className="flex items-center justify-between gap-2 rounded-[var(--r-md)] border border-[var(--amber-bdr)] bg-[var(--amber-bg)] px-3 py-1.5 text-[11.5px] text-[var(--amber)]">
          <span className="truncate">轮询暂时失败（保留上次数据）：{error}</span>
          <Button size="sm" variant="secondary" onClick={onRetry}>
            重试
          </Button>
        </div>
      )}

      {resolvedPairs.map((pair) => {
        const hdr = pairHeaderStatus(pair);
        const dimPair = !pair.masterEnabled;
        const enabledSubCount = pair.strategies.filter((s) => s.enabled).length;
        const totalSubCount = pair.strategies.length;
        const isDeletingPair = deletingPairId === pair.id;
        const isTogglingPair = togglingPairId === pair.id;
        const canAnalyzePair = totalSubCount > 0 && !isDeletingPair;

        return (
          <div
            key={pair.id}
            className="rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card overflow-hidden"
          >
            {/* Container Header */}
            <div className="flex flex-wrap items-center justify-between gap-3 px-4 py-3 border-b border-ds-line bg-ds-bg-2/40">
              <div className="flex items-center gap-3 min-w-0">
                <Switch
                  checked={pair.masterEnabled}
                  disabled={isTogglingPair || isDeletingPair || !onTogglePair}
                  label={pair.masterEnabled ? "关闭策略组总闸" : "开启策略组总闸"}
                  onChange={(next) => {
                    if (!onTogglePair) return;
                    if (next) void onTogglePair(pair.id, true);
                    else setPendingDisablePair(pair);
                  }}
                />
                <Badge tone={hdr.tone}>{hdr.label}</Badge>
                <div className="space-y-0.5 min-w-0">
                  {legLine("A 腿", pair.legA, names, accounts, dimPair)}
                  {legLine("B 腿", pair.legB, names, accounts, dimPair)}
                </div>
              </div>

              <div className="flex items-center gap-4 shrink-0">
                <div className="text-right text-xs leading-tight">
                  <div className={`num font-medium ${dimPair ? "text-ds-text-3" : "text-ds-text-1"}`}>
                    {enabledSubCount}/{totalSubCount} 运行
                  </div>
                  <div className="num text-ds-text-3 mt-0.5">
                    {pair.leaseSymbol ? `持仓 ${displaySymbol(pair.leaseSymbol)}` : "空仓"}
                  </div>
                </div>
                <div className="flex items-center gap-1.5">
                  <Button
                    size="sm"
                    variant="secondary"
                    disabled={isDeletingPair || !onAddStrategy}
                    onClick={() => onAddStrategy?.(pair)}
                  >
                    添加策略
                  </Button>
                  <Button
                    size="sm"
                    variant="secondary"
                    loading={analyzingId === pair.id}
                    disabled={!canAnalyzePair || !onAnalyzePair}
                    onClick={() => onAnalyzePair?.(pair)}
                  >
                    信号数据
                  </Button>
                  <Button
                    size="sm"
                    variant="ghost-danger"
                    disabled={isDeletingPair || !onDeletePair}
                    onClick={() => setPendingDeletePair(pair)}
                  >
                    {isDeletingPair ? "删除中..." : "删除"}
                  </Button>
                </div>
              </div>
            </div>

            {/* Child Strategies Table */}
            {pair.strategies.length === 0 ? (
              <div className="px-4 py-4 text-xs text-ds-text-3">
                当前策略组暂无子策略，请点击右上角「添加策略」进行配置。
              </div>
            ) : (
              <div className="overflow-x-auto">
                <table className="w-full border-collapse text-left">
                  <thead>
                    <tr className="border-b border-ds-line/70 text-[11px] font-medium text-ds-text-3">
                      <th className="py-2 pl-4 pr-2 w-[64px]">启用</th>
                      <th className="py-2 px-2 w-[170px]">状态</th>
                      <th className="py-2 px-2">策略与核心参数摘要</th>
                      <th className="py-2 px-2 w-[110px]">执行</th>
                      <th className="py-2 pl-2 pr-4 w-[132px] text-right">操作</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-ds-line/50">
                    {pair.strategies.map((v) => {
                      const pm = phaseMeta(v, pair.masterEnabled);
                      const isRotation = v.kind === "rotation";
                      const isAuto = isRotation || v.mode === "auto";
                      const rp = v.rotationParams;
                      const poolSize = isRotation
                        ? rp?.autoPoolSize ?? 200
                        : v.params.autoPoolSize || 200;
                      const marginUsd = isRotation
                        ? rp?.marginPerLegUsd ?? 1000
                        : v.params.marginPerLegUsd;
                      const symbolLabel = isAuto
                        ? v.activeSymbol
                          ? displaySymbol(v.activeSymbol)
                          : `${poolSize} 池`
                        : displaySymbol(v.legA.symbol);
                      const levText = isRotation
                        ? "自动安全杠杆"
                        : "自动双边最大";
                      const ruleText = isRotation
                        ? `净年化 ≥ ${rp?.minAprPct ?? 0}% · 走廊 ≥ ${rp?.minCorridorPct ?? 3}% · 防强平 ${rp?.protectLiqBufferPct ?? 1}%`
                        : `上轨 ≥ ${v.params.autoMinUpperBps || 4} / 下轨 ≥ ${v.params.autoMinLowerBps || 4} bps · 持续 ${v.params.persistSec}s`;
                      const fullParamText = `$${marginUsd}/腿 · ${levText} · ${ruleText}`;
                      const isDeleting = deletingId === v.id || isDeletingPair;
                      const dim = !pair.masterEnabled || !v.enabled;

                      return (
                        <tr
                          key={v.id}
                          className={`transition-colors hover:bg-ds-hover/40 ${dim ? "opacity-70" : ""}`}
                        >
                          <td className="py-2.5 pl-4 pr-2 align-middle">
                            <Switch
                              checked={v.enabled}
                              disabled={togglingId === v.id || isDeleting}
                              label={v.enabled ? `停用策略 ${v.id}` : `启用策略 ${v.id}`}
                              onChange={(next) => {
                                if (next) void onToggle(v, true);
                                else setPendingDisableSub(v);
                              }}
                            />
                          </td>
                          <td className="py-2.5 px-2 align-middle">
                            <div className="flex items-center gap-1.5 min-w-0">
                              <span className="shrink-0">
                                <Badge tone={pm.tone}>{pm.label}</Badge>
                              </span>
                              {pm.sub && (
                                <Tooltip content={pm.sub}>
                                  <span
                                    className={`truncate text-xs ${
                                      pm.tone === "down"
                                        ? "text-ds-down"
                                        : pm.tone === "warn"
                                          ? "text-ds-warn"
                                          : "text-ds-text-3"
                                    }`}
                                  >
                                    {pm.sub}
                                  </span>
                                </Tooltip>
                              )}
                            </div>
                          </td>
                          <td className="py-2.5 px-2 align-middle min-w-0">
                            <div className="flex items-center gap-1.5 whitespace-nowrap">
                              <span
                                className={`text-[13px] font-semibold ${
                                  dim ? "text-ds-text-2" : "text-ds-text-1"
                                }`}
                              >
                                {kindName(v.kind)}
                              </span>
                              <Badge variant="tag" tone={isAuto ? "info" : "neutral"}>
                                {isAuto ? `自动·${symbolLabel}` : `手动·${symbolLabel}`}
                              </Badge>
                              {v.recordOnly && (
                                <Badge variant="tag" tone="warn">
                                  演练
                                </Badge>
                              )}
                            </div>
                            <Tooltip content={fullParamText}>
                              <div className="truncate text-xs num text-ds-text-3 mt-0.5 max-w-[520px]">
                                <span className={dim ? "text-ds-text-3" : "text-ds-text-2 font-medium"}>
                                  ${marginUsd}/腿
                                </span>
                                <span className="mx-1">·</span>
                                <span>{levText}</span>
                                <span className="mx-1">·</span>
                                <span>{ruleText}</span>
                              </div>
                            </Tooltip>
                          </td>
                          <td className="py-2.5 px-2 align-middle">
                            <div
                              className={`num text-[13px] ${
                                v.ordersPlaced > 0
                                  ? `font-semibold ${dim ? "text-ds-text-2" : "text-ds-text-1"}`
                                  : "text-ds-text-3"
                              }`}
                            >
                              {v.ordersPlaced}
                            </div>
                            <div className="num text-xs text-ds-text-3 whitespace-nowrap">
                              {fmtClock(v.lastEvalMs)}
                            </div>
                          </td>
                          <td className="py-2.5 pl-2 pr-4 align-middle text-right whitespace-nowrap">
                            <span className="inline-flex items-center gap-1">
                              <Button
                                size="sm"
                                variant="ghost"
                                onClick={() => onEdit(v)}
                                disabled={isDeleting}
                              >
                                编辑
                              </Button>
                              <Button
                                size="sm"
                                variant="ghost-danger"
                                disabled={isDeleting}
                                onClick={() => setPendingDeleteSub(v)}
                              >
                                {deletingId === v.id ? "删除中..." : "删除"}
                              </Button>
                            </span>
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        );
      })}

      {/* Confirm Disable Pair Master */}
      <ConfirmDialog
        open={pendingDisablePair !== null}
        title="确认关闭策略组总闸"
        confirmText="确认关闭"
        message={
          pendingDisablePair && (
            <>
              <div>关闭总闸后，该 AB 腿策略组将停止新开仓，并保留各子策略原本的开关记忆。</div>
              {(pendingDisablePair.leaseSymbol ||
                pendingDisablePair.strategies.some((s) => s.statusPhase === "holding")) && (
                <div className="mt-1.5 text-xs text-ds-warn">
                  当前存在持仓：关闭总闸不会自动撤保护单或市价强平，持仓策略将进入「只平不开 / 护仓」模式。
                </div>
              )}
            </>
          )
        }
        onConfirm={() => {
          if (pendingDisablePair && onTogglePair) {
            void onTogglePair(pendingDisablePair.id, false);
          }
          setPendingDisablePair(null);
        }}
        onCancel={() => setPendingDisablePair(null)}
      />

      {/* Confirm Delete Pair */}
      <ConfirmDialog
        open={pendingDeletePair !== null}
        title="确认删除策略组"
        confirmText="确认删除"
        message={
          pendingDeletePair && (
            <>
              删除 AB 腿策略组「
              {names[pendingDeletePair.legA.exchangeId] ?? pendingDeletePair.legA.exchangeId} ↔{" "}
              {names[pendingDeletePair.legB.exchangeId] ?? pendingDeletePair.legB.exchangeId}
              」及其下的 {pendingDeletePair.strategies.length} 个子策略？该操作不可撤销。
            </>
          )
        }
        onConfirm={() => {
          if (pendingDeletePair && onDeletePair) {
            void onDeletePair(pendingDeletePair.id);
          }
          setPendingDeletePair(null);
        }}
        onCancel={() => setPendingDeletePair(null)}
      />

      {/* Confirm Disable Sub Strategy */}
      <ConfirmDialog
        open={pendingDisableSub !== null}
        title="确认停用子策略"
        confirmText="确认停用"
        message={
          pendingDisableSub && (
            <>
              <div>停用后该子策略不再参与开仓竞标，并撤销该策略挂出的非保护活动委托。</div>
              {pendingDisableSub.statusPhase === "holding" && (
                <div className="mt-1.5 text-xs text-ds-warn">
                  当前子策略存在持仓，停用不会自动撤保护单或市价平仓，请在交易页处理。
                </div>
              )}
            </>
          )
        }
        onConfirm={() => {
          if (pendingDisableSub) {
            void onToggle(pendingDisableSub, false);
          }
          setPendingDisableSub(null);
        }}
        onCancel={() => setPendingDisableSub(null)}
      />

      {/* Confirm Delete Sub Strategy */}
      <ConfirmDialog
        open={pendingDeleteSub !== null}
        title="确认删除子策略"
        confirmText="确认删除"
        message={
          pendingDeleteSub && (
            <>
              删除子策略「{kindName(pendingDeleteSub.kind)}」？该操作不可撤销。
            </>
          )
        }
        onConfirm={() => {
          if (pendingDeleteSub) {
            void onDelete(pendingDeleteSub);
          }
          setPendingDeleteSub(null);
        }}
        onCancel={() => setPendingDeleteSub(null)}
      />
    </div>
  );
}
