import { useEffect, useMemo, useState } from "react";
import { Badge, Button, ConfirmDialog, Switch, Tooltip } from "../ui";
import PageState from "../PageState";
import { displaySymbol } from "../../lib/symbol";
import { fmtClock, fmtFeePair } from "../../lib/format";
import {
  strategyKindShort,
  type AccountView,
  type LegRef,
  type StrategyPairView,
  type StrategyView,
} from "../../lib/types";

const PAIR_GRID =
  "grid grid-cols-[48px_148px_184px_minmax(0,1fr)_112px_204px] items-center gap-x-4 px-4";

function legLine(
  tag: "A 腿" | "B 腿",
  leg: LegRef,
  names: Record<string, string>,
  accountMap: Map<string, AccountView>,
  dim: boolean,
) {
  const acc = accountMap.get(leg.accountId);
  const feeText = fmtFeePair(acc?.makerFeePct, acc?.takerFeePct, true);
  return (
    <div className="flex items-center gap-2 text-xs min-w-0">
      <span className="text-ds-text-3 font-medium w-[30px] shrink-0 whitespace-nowrap">{tag}</span>
      <span className={`font-semibold whitespace-nowrap ${dim ? "text-ds-text-2" : "text-ds-text-1"}`}>
        {names[leg.exchangeId] ?? leg.exchangeId}
      </span>
      <span className={`truncate ${dim ? "text-ds-text-3" : "text-ds-text-2"}`}>
        {acc?.label ?? leg.accountId}
      </span>
      {feeText && (
        <span className="num text-xs text-ds-text-3 whitespace-nowrap shrink-0">
          {feeText}
        </span>
      )}
    </div>
  );
}

export function phaseMeta(
  v: Pick<StrategyView, "enabled" | "statusPhase" | "lastError" | "statusNote"> & {
    activeSymbol?: string | null;
  },
  masterEnabled = true,
  hasLease = false,
): {
  label: string;
  tone: "neutral" | "info" | "up" | "down" | "warn";
  sub: string | null;
} {
  // Priority 1: critical / abnormal states are NEVER masked by !masterEnabled or !v.enabled.
  if (v.statusPhase === "rescuing") {
    return { label: "补平中", tone: "warn", sub: v.statusNote || "正在对冲残余敞口" };
  }
  if (v.statusPhase === "reconciling") {
    return { label: "对账中", tone: "warn", sub: v.statusNote || "正在核对交易所仓位" };
  }
  if (v.statusPhase === "paused") {
    return { label: "暂停保护", tone: "warn", sub: v.lastError || v.statusNote || null };
  }
  if (Boolean(v.lastError)) {
    return { label: "异常", tone: "down", sub: v.lastError || v.statusNote || null };
  }

  // Priority 2: active holding / lease / in-flight trading.
  const isHolding =
    hasLease ||
    v.statusPhase === "holding" ||
    v.statusPhase === "trading" ||
    Boolean(v.activeSymbol);
  if (isHolding) {
    if (!masterEnabled) {
      return { label: "总关·护仓", tone: "warn", sub: "只平不开，保护单维持" };
    }
    if (!v.enabled) {
      return { label: "停用·护仓", tone: "warn", sub: "只平不开，保护单维持" };
    }
    if (v.statusPhase === "trading") {
      return { label: "下单中", tone: "info", sub: null };
    }
    return { label: "持仓中", tone: "up", sub: null };
  }

  // Priority 3: flat idle paused/disabled.
  if (!v.enabled) {
    return { label: "已停用", tone: "neutral", sub: null };
  }
  if (!masterEnabled) {
    return { label: "整组暂停", tone: "neutral", sub: null };
  }

  // Priority 4: normal monitoring / recording.
  if (v.statusPhase === "recording") {
    return {
      label: v.statusNote?.startsWith("预热 ") ? "预热中" : "录制中",
      tone: "info",
      sub: v.statusNote || null,
    };
  }
  return { label: "监控中", tone: "info", sub: null };
}

const DANGER_PHASES = new Set(["holding", "trading", "rescuing", "reconciling", "paused"]);

export const PHASE_LABELS: Record<string, string> = {
  holding: "持仓中",
  trading: "下单中",
  rescuing: "补平中",
  reconciling: "对账中",
  paused: "暂停保护",
  recording: "录制中",
  monitoring: "监控中",
  disabled: "已停用",
  idle: "空闲",
};

export function dangerExposureSummary(
  targets: readonly StrategyView[],
  pair?: StrategyPairView | null,
): string | null {
  const affected: string[] = [];
  for (const t of targets) {
    const ownsLease = Boolean(pair?.leaseOwnerStrategyId && pair.leaseOwnerStrategyId === t.id);
    const riskyPhase = Boolean(t.statusPhase && DANGER_PHASES.has(t.statusPhase));
    const hasSym = Boolean(t.activeSymbol);
    if (ownsLease || riskyPhase || hasSym) {
      const sym =
        t.activeSymbol || (ownsLease ? pair?.leaseSymbol : null) || t.legA.symbol || "";
      const symPart = sym ? `（${displaySymbol(sym)}）` : "";
      const phaseLabel = t.statusPhase ? (PHASE_LABELS[t.statusPhase] ?? t.statusPhase) : "";
      const phasePart = phaseLabel ? `[${phaseLabel}]` : "";
      affected.push(`${strategyKindShort(t.kind)}${symPart}${phasePart}`);
    }
  }
  if (affected.length === 0) return null;
  return `高危风险：${affected.join("、")} 当前存在持仓或救援/对账状态。停用或删除不会自动平仓，可能导致单边敞口失管，请先在交易页确认平仓后再操作。`;
}

export function pairHeaderStatus(p: StrategyPairView): {
  label: string;
  tone: "neutral" | "info" | "up" | "warn" | "down";
} {
  const hasCritical = p.strategies.some(
    (s) =>
      s.statusPhase === "rescuing" ||
      s.statusPhase === "reconciling" ||
      s.statusPhase === "paused" ||
      Boolean(s.lastError),
  );
  if (hasCritical) {
    return { label: "风险保护", tone: "down" };
  }
  const hasHolding =
    Boolean(p.leaseSymbol) ||
    Boolean(p.persistedActiveSymbol) ||
    p.strategies.some(
      (s) => s.statusPhase === "holding" || s.statusPhase === "trading" || Boolean(s.activeSymbol),
    );
  if (!p.masterEnabled) {
    return hasHolding
      ? { label: "总关·护仓", tone: "warn" }
      : { label: "整组暂停", tone: "neutral" };
  }
  if (p.leaseSymbol) {
    const owner = p.leaseOwnerKind ? strategyKindShort(p.leaseOwnerKind) : "子策略";
    return { label: `持仓·${owner}`, tone: "up" };
  }
  if (p.persistedActiveSymbol || hasHolding) {
    return { label: "残留待核", tone: "warn" };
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
  onToggle: (v: StrategyView, next: boolean) => void | Promise<void>;
  onTogglePair?: (pairId: string, next: boolean) => void | Promise<void>;
  onDelete: (v: StrategyView) => void | Promise<void>;
  onDeletePair?: (pairId: string) => void | Promise<void>;
  onAddStrategy?: (pair: StrategyPairView) => void;
  onEdit: (v: StrategyView) => void;
  analyzingId: string | null;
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
  type PendingAction =
    | { kind: "disablePair"; pairId: string }
    | { kind: "deletePair"; pairId: string }
    | { kind: "disableSub"; pairId: string; subId: string }
    | { kind: "deleteSub"; pairId: string; subId: string };
  const [pendingAction, setPendingAction] = useState<PendingAction | null>(null);

  const accountMap = useMemo(
    () => new Map(accounts.map((a) => [a.id, a])),
    [accounts],
  );

  // Derive pairs from flat `data` if `pairs` prop is not passed (test compatibility).
  const resolvedPairs: StrategyPairView[] = useMemo(
    () =>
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
      }, []),
    [pairs, data],
  );

  const resolvedPending = useMemo(() => {
    if (!pendingAction) return null;
    const pair = resolvedPairs.find((p) => p.id === pendingAction.pairId);
    if (!pair) return null;
    if (pendingAction.kind === "disablePair" || pendingAction.kind === "deletePair") {
      return { kind: pendingAction.kind, pair, sub: null as StrategyView | null };
    }
    const sub = pair.strategies.find((s) => s.id === pendingAction.subId);
    return sub ? { kind: pendingAction.kind, pair, sub } : null;
  }, [pendingAction, resolvedPairs]);

  useEffect(() => {
    if (pendingAction && !resolvedPending) setPendingAction(null);
  }, [pendingAction, resolvedPending]);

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

  const pendingWarn = resolvedPending
    ? dangerExposureSummary(
        resolvedPending.sub ? [resolvedPending.sub] : resolvedPending.pair.strategies,
        resolvedPending.pair,
      )
    : null;

  return (
    <div className="space-y-3">
      {error && (
        <div className="flex items-center justify-between gap-2 rounded-ds-md border border-ds-warn/40 bg-ds-warn/10 px-3 py-1.5 text-xs text-ds-warn">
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
            <div className="overflow-x-auto">
              <div className="min-w-[992px]">
                {/* Container Header (shares exact 6-column grid with sub-strategy rows) */}
                <div className={`${PAIR_GRID} py-3 border-b border-ds-line bg-ds-bg-2/40`}>
                  <div>
                    <Switch
                      checked={pair.masterEnabled}
                      disabled={isTogglingPair || isDeletingPair || !onTogglePair}
                      label={pair.masterEnabled ? "关闭策略组总闸" : "开启策略组总闸"}
                      onChange={(next) => {
                        if (!onTogglePair) return;
                        if (next) void onTogglePair(pair.id, true);
                        else setPendingAction({ kind: "disablePair", pairId: pair.id });
                      }}
                    />
                  </div>
                  <div className="min-w-0">
                    <Badge tone={hdr.tone}>{hdr.label}</Badge>
                  </div>
                  <div className="col-span-2 space-y-0.5 min-w-0">
                    {legLine("A 腿", pair.legA, names, accountMap, dimPair)}
                    {legLine("B 腿", pair.legB, names, accountMap, dimPair)}
                  </div>
                  <div className="text-left text-xs leading-tight min-w-0">
                    <div className={`num font-medium ${dimPair ? "text-ds-text-3" : "text-ds-text-1"}`}>
                      {enabledSubCount}/{totalSubCount} 运行
                    </div>
                    <div className="num text-ds-text-3 mt-0.5 truncate">
                      {pair.leaseSymbol
                        ? `持仓 ${displaySymbol(pair.leaseSymbol)}`
                        : pair.persistedActiveSymbol
                          ? `残留 ${displaySymbol(pair.persistedActiveSymbol)}`
                          : "空仓"}
                    </div>
                  </div>
                  <div className="flex items-center justify-end gap-1.5 whitespace-nowrap">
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
                      loading={isDeletingPair}
                      disabled={isDeletingPair || !onDeletePair}
                      onClick={() => setPendingAction({ kind: "deletePair", pairId: pair.id })}
                    >
                      删除
                    </Button>
                  </div>
                </div>

                {/* Child Strategies */}
                {pair.strategies.length === 0 ? (
                  <div className="px-4 py-3.5 text-xs text-ds-text-3">
                    当前策略组暂无子策略，请点击右上角「添加策略」进行配置。
                  </div>
                ) : (
                  <div>
                    <div
                      className={`${PAIR_GRID} py-2 border-b border-ds-line/70 bg-ds-bg-2/20 text-[11px] font-medium text-ds-text-3`}
                    >
                      <div>启用</div>
                      <div>状态</div>
                      <div>策略与标的</div>
                      <div>核心参数</div>
                      <div className="text-left">执行</div>
                      <div>操作</div>
                    </div>
                    <div className="divide-y divide-ds-line/50">
                      {pair.strategies.map((v) => {
                        const hasLease = pair.leaseOwnerStrategyId === v.id;
                        const pm = phaseMeta(v, pair.masterEnabled, hasLease);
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
                        const levText = isRotation ? "自动安全杠杆" : "自动双边最大";
                        const ruleText = isRotation
                          ? `净年化 ≥ ${rp?.minAprPct ?? 0}% · 走廊 ≥ ${rp?.minCorridorPct ?? 3}% · 防强平 ${rp?.protectLiqBufferPct ?? 1}%`
                          : `上轨 ≥ ${v.params.autoMinUpperBps || 4} / 下轨 ≥ ${v.params.autoMinLowerBps || 4} bps · 持续 ${v.params.persistSec}s`;
                        const fullParamText = `$${marginUsd}/腿 · ${levText} · ${ruleText}`;
                        const isDeleting = deletingId === v.id || isDeletingPair;
                        const dim = !pair.masterEnabled || !v.enabled;

                        return (
                          <div
                            key={v.id}
                            className={`${PAIR_GRID} py-2.5 transition-colors hover:bg-ds-hover/40 ${dim ? "opacity-70" : ""}`}
                          >
                            <div>
                              <Switch
                                checked={v.enabled}
                                disabled={togglingId === v.id || isDeleting}
                                label={v.enabled ? `停用策略 ${v.id}` : `启用策略 ${v.id}`}
                                onChange={(next) => {
                                  if (next) void onToggle(v, true);
                                  else setPendingAction({ kind: "disableSub", pairId: pair.id, subId: v.id });
                                }}
                              />
                            </div>
                            <div className="flex items-center gap-1.5 min-w-0">
                              <span className="shrink-0">
                                <Badge tone={pm.tone}>{pm.label}</Badge>
                              </span>
                              {pm.sub && (
                                <Tooltip content={pm.sub}>
                                  <span
                                    className={`truncate text-xs num ${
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
                            <div className="flex items-center gap-1.5 min-w-0 overflow-hidden whitespace-nowrap">
                              <span
                                className={`text-[13px] font-semibold ${
                                  dim ? "text-ds-text-2" : "text-ds-text-1"
                                }`}
                              >
                                {strategyKindShort(v.kind)}
                              </span>
                              <Badge variant="tag" tone={isAuto ? "info" : "neutral"} className="min-w-0">
                                {isAuto ? `自动·${symbolLabel}` : `手动·${symbolLabel}`}
                              </Badge>
                              {v.recordOnly && (
                                <Badge variant="tag" tone="warn">
                                  演练
                                </Badge>
                              )}
                            </div>
                            <div className="min-w-0">
                              <Tooltip content={fullParamText}>
                                <div className="text-xs num text-ds-text-3 leading-snug min-w-0">
                                  <div className="truncate">
                                    <span className={dim ? "text-ds-text-3" : "text-ds-text-2 font-medium"}>
                                      ${marginUsd}/腿
                                    </span>
                                    <span className="mx-1">·</span>
                                    <span>{levText}</span>
                                  </div>
                                  <div className="truncate mt-0.5">{ruleText}</div>
                                </div>
                              </Tooltip>
                            </div>
                            <div className="text-left min-w-0">
                              <div
                                className={`num text-[13px] leading-tight ${
                                  v.ordersPlaced > 0
                                    ? `font-semibold ${dim ? "text-ds-text-2" : "text-ds-text-1"}`
                                    : "text-ds-text-3"
                                }`}
                              >
                                {v.ordersPlaced}
                              </div>
                              <div className="num text-xs text-ds-text-3 mt-0.5 whitespace-nowrap">
                                {fmtClock(v.lastEvalMs)}
                              </div>
                            </div>
                            <div className="flex items-center justify-end gap-1 whitespace-nowrap">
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
                                loading={deletingId === v.id}
                                disabled={isDeleting}
                                onClick={() => setPendingAction({ kind: "deleteSub", pairId: pair.id, subId: v.id })}
                              >
                                删除
                              </Button>
                            </div>
                          </div>
                        );
                      })}
                    </div>
                  </div>
                )}
              </div>
            </div>
          </div>
        );
      })}

      <ConfirmDialog
        open={resolvedPending !== null}
        title={
          resolvedPending?.kind === "disablePair"
            ? "确认关闭策略组总闸"
            : resolvedPending?.kind === "deletePair"
              ? "确认删除策略组"
              : resolvedPending?.kind === "disableSub"
                ? "确认停用子策略"
                : "确认删除子策略"
        }
        confirmText={
          resolvedPending?.kind === "disablePair"
            ? "确认关闭"
            : resolvedPending?.kind === "disableSub"
              ? "确认停用"
              : "确认删除"
        }
        tone={
          resolvedPending?.kind === "deletePair" ||
          resolvedPending?.kind === "deleteSub" ||
          pendingWarn
            ? "danger"
            : "primary"
        }
        message={
          resolvedPending && (
            <>
              <div>
                {resolvedPending.kind === "disablePair" &&
                  "关闭总闸后，该 AB 腿策略组将停止新开仓，并保留各子策略原本的开关记忆。"}
                {resolvedPending.kind === "deletePair" &&
                  `删除 AB 腿策略组「${names[resolvedPending.pair.legA.exchangeId] ?? resolvedPending.pair.legA.exchangeId} ↔ ${names[resolvedPending.pair.legB.exchangeId] ?? resolvedPending.pair.legB.exchangeId}」及其下的 ${resolvedPending.pair.strategies.length} 个子策略？该操作不可撤销。`}
                {resolvedPending.kind === "disableSub" &&
                  "停用后该子策略不再参与开仓竞标，并撤销该策略挂出的非保护活动委托。"}
                {resolvedPending.kind === "deleteSub" &&
                  resolvedPending.sub &&
                  `删除子策略「${strategyKindShort(resolvedPending.sub.kind)}」？该操作不可撤销。`}
              </div>
              {pendingWarn && (
                <div className="mt-2 rounded-ds-sm border border-ds-down/40 bg-ds-panel-2 px-2.5 py-2 text-xs text-ds-down">
                  {pendingWarn}
                </div>
              )}
            </>
          )
        }
        onConfirm={async () => {
          if (resolvedPending) {
            if (resolvedPending.kind === "disablePair" && onTogglePair) {
              await onTogglePair(resolvedPending.pair.id, false);
            } else if (resolvedPending.kind === "deletePair" && onDeletePair) {
              await onDeletePair(resolvedPending.pair.id);
            } else if (resolvedPending.kind === "disableSub" && resolvedPending.sub) {
              await onToggle(resolvedPending.sub, false);
            } else if (resolvedPending.kind === "deleteSub" && resolvedPending.sub) {
              await onDelete(resolvedPending.sub);
            }
          }
          setPendingAction(null);
        }}
        onCancel={() => setPendingAction(null)}
      />
    </div>
  );
}
