import { useEffect, useMemo, useState } from "react";
import { Badge, Button, ConfirmDialog, Switch, Tooltip } from "../ui";
import PageState from "../PageState";
import StalePollBanner from "../ui/StalePollBanner";
import { displaySymbol } from "../../lib/symbol";
import { fmtClock, fmtFeePair } from "../../lib/format";
import { strategyKindShort, type AccountView, type LegRef, type StrategyPairView, type StrategyView } from "../../lib/types";

type PendingAction =
  | { kind: "disablePair"; pairId: string }
  | { kind: "deletePair"; pairId: string }
  | { kind: "disableSub"; pairId: string; subId: string }
  | { kind: "deleteSub"; pairId: string; subId: string };

const PENDING_ACTION_META = {
  disablePair: { title: "确认关闭策略组总闸", confirmText: "确认关闭", danger: false },
  deletePair: { title: "确认删除策略组", confirmText: "确认删除", danger: true },
  disableSub: { title: "确认停用子策略", confirmText: "确认停用", danger: false },
  deleteSub: { title: "确认删除子策略", confirmText: "确认删除", danger: true },
} as const;

const PAIR_GRID = "grid grid-cols-[48px_minmax(120px,1.1fr)_minmax(170px,1.6fr)_minmax(220px,2.2fr)_minmax(108px,1fr)_204px] items-center gap-x-3 px-4";
const ACTION_GRID = "grid grid-cols-[70px_70px_48px] items-center gap-x-2 whitespace-nowrap";

function legLine(tag: "A 腿" | "B 腿", leg: LegRef, names: Record<string, string>, accountMap: Map<string, AccountView>, dim: boolean) {
  const acc = accountMap.get(leg.accountId);
  const feeText = fmtFeePair(acc?.makerFeePct, acc?.takerFeePct, true);
  return (
    <div className="flex items-center gap-2 text-xs min-w-0">
      <span className="text-ds-text-3 font-medium w-[30px] shrink-0 whitespace-nowrap">{tag}</span>
      <span className={`font-semibold whitespace-nowrap ${dim ? "text-ds-text-2" : "text-ds-text-1"}`}>{names[leg.exchangeId] ?? leg.exchangeId}</span>
      <span className={`truncate ${dim ? "text-ds-text-3" : "text-ds-text-2"}`}>{acc?.label ?? leg.accountId}</span>
      {feeText && <span className="num text-xs text-ds-text-3 whitespace-nowrap shrink-0">{feeText}</span>}
    </div>
  );
}

export function phaseMeta(
  v: Pick<StrategyView, "enabled" | "statusPhase" | "lastError" | "statusNote"> & { activeSymbol?: string | null },
  masterEnabled = true,
  hasLease = false,
): { label: string; tone: "neutral" | "info" | "up" | "down" | "warn"; sub: string | null } {
  if (v.statusPhase === "rescuing") return { label: "补平中", tone: "warn", sub: v.statusNote || "正在对冲残余敞口" };
  if (v.statusPhase === "reconciling") return { label: "对账中", tone: "warn", sub: v.statusNote || "正在核对交易所仓位" };
  if (v.statusPhase === "paused") return { label: "暂停保护", tone: "warn", sub: v.lastError || v.statusNote || null };
  if (Boolean(v.lastError)) return { label: "异常", tone: "down", sub: v.lastError || v.statusNote || null };

  const isHolding = hasLease || v.statusPhase === "holding" || v.statusPhase === "trading" || Boolean(v.activeSymbol);
  if (isHolding) {
    if (!masterEnabled) return { label: "总关·护仓", tone: "warn", sub: "只平不开，保护单维持" };
    if (!v.enabled) return { label: "停用·护仓", tone: "warn", sub: "只平不开，保护单维持" };
    return v.statusPhase === "trading" ? { label: "下单中", tone: "info", sub: null } : { label: "持仓中", tone: "up", sub: null };
  }
  if (!v.enabled) return { label: "已停用", tone: "neutral", sub: null };
  if (!masterEnabled) return { label: "整组暂停", tone: "neutral", sub: null };
  if (v.statusPhase === "waiting") {
    return { label: "锁仓待命", tone: "info", sub: v.statusNote || "同组其他策略持仓中" };
  }
  if (v.statusPhase === "recording") {
    if (v.statusNote?.startsWith("预热 ")) {
      return { label: v.statusNote, tone: "info", sub: null };
    }
    return { label: "录制中", tone: "info", sub: v.statusNote || null };
  }
  return { label: "监控中", tone: "info", sub: v.statusNote || null };
}

const DANGER_PHASES = new Set(["holding", "trading", "rescuing", "reconciling", "paused"]);

const PHASE_LABELS: Record<string, string> = {
  holding: "持仓中", trading: "下单中", rescuing: "补平中", reconciling: "对账中",
  paused: "暂停保护", waiting: "锁仓待命", recording: "录制中", monitoring: "监控中", disabled: "已停用", idle: "空闲",
};

export function dangerExposureSummary(
  targets: readonly StrategyView[],
  pairOrPairs?: StrategyPairView | readonly StrategyPairView[] | null,
): string | null {
  const pairList: readonly StrategyPairView[] = Array.isArray(pairOrPairs)
    ? pairOrPairs
    : pairOrPairs
      ? [pairOrPairs]
      : [];
  const leaseByStrategy = new Map<string, StrategyPairView>();
  for (const p of pairList) {
    if (p.leaseOwnerStrategyId) leaseByStrategy.set(p.leaseOwnerStrategyId, p);
  }
  const affected: string[] = [];
  for (const t of targets) {
    const leasePair = leaseByStrategy.get(t.id) ?? null;
    const ownsLease = leasePair !== null;
    if (!ownsLease && !(t.statusPhase && DANGER_PHASES.has(t.statusPhase)) && !t.activeSymbol) continue;
    const sym = t.activeSymbol || (ownsLease ? leasePair.leaseSymbol : null) || t.legA.symbol || "";
    const phaseLabel = t.statusPhase ? (PHASE_LABELS[t.statusPhase] ?? t.statusPhase) : "";
    affected.push(`${strategyKindShort(t.kind)}${sym ? `（${displaySymbol(sym)}）` : ""}${phaseLabel ? `[${phaseLabel}]` : ""}`);
  }
  return affected.length === 0
    ? null
    : `高危风险：${affected.join("、")} 当前存在持仓或救援/对账状态。停用或删除不会自动平仓，可能导致单边敞口失管，请先在交易页确认平仓后再操作。`;
}

export function pairHeaderStatus(p: StrategyPairView): { label: string; tone: "neutral" | "info" | "up" | "warn" | "down" } {
  if (p.strategies.some((s) => s.statusPhase === "rescuing" || s.statusPhase === "reconciling" || s.statusPhase === "paused" || Boolean(s.lastError))) {
    return { label: "风险保护", tone: "down" };
  }
  const hasHolding =
    Boolean(p.leaseSymbol) || Boolean(p.persistedActiveSymbol) ||
    p.strategies.some((s) => s.statusPhase === "holding" || s.statusPhase === "trading" || Boolean(s.activeSymbol));
  if (!p.masterEnabled) return hasHolding ? { label: "总关·护仓", tone: "warn" } : { label: "整组暂停", tone: "neutral" };
  if (p.leaseSymbol) {
    const ownerExists = p.leaseOwnerStrategyId != null && p.strategies.some((s) => s.id === p.leaseOwnerStrategyId);
    if (!ownerExists) return { label: "孤儿持仓·待核", tone: "warn" };
    return { label: `持仓·${p.leaseOwnerKind ? strategyKindShort(p.leaseOwnerKind) : "子策略"}`, tone: "up" };
  }
  if (p.persistedActiveSymbol || hasHolding) return { label: "残留待核", tone: "warn" };
  return p.strategies.some((s) => s.enabled) ? { label: "运行中", tone: "info" } : { label: "空仓待命", tone: "neutral" };
}

function SubStrategyRow({
  pair,
  v,
  togglingId,
  deletingId,
  isDeletingPair,
  onToggle,
  onEdit,
  onPending,
}: {
  pair: StrategyPairView;
  v: StrategyView;
  togglingId: string | null;
  deletingId: string | null;
  isDeletingPair: boolean;
  onToggle: (v: StrategyView, next: boolean) => void | Promise<void>;
  onEdit: (v: StrategyView) => void;
  onPending: (a: PendingAction) => void;
}) {
  const pm = phaseMeta(v, pair.masterEnabled, pair.leaseOwnerStrategyId === v.id);
  const isRotation = v.kind === "rotation";
  const isAuto = isRotation || v.mode === "auto";
  const rp = v.rotationParams;
  const poolSize = isRotation ? rp?.autoPoolSize ?? 200 : v.params.autoPoolSize || 200;
  const marginUsd = isRotation ? rp?.marginPerLegUsd ?? 1000 : v.params.marginPerLegUsd;
  const symbolLabel = isAuto ? (v.activeSymbol ? displaySymbol(v.activeSymbol) : `${poolSize} 池`) : displaySymbol(v.legA.symbol);
  const levText = isRotation ? "自动安全杠杆" : "自动双边最大";
  const ruleText = isRotation
    ? `净年化 ≥ ${rp?.minAprPct ?? 0}% · 走廊 ≥ ${rp?.minCorridorPct ?? 3}% · 防强平 ${rp?.protectLiqBufferPct ?? 1}%`
    : `上轨 ${v.params.autoMinUpperBps > 0 ? `≥ ${v.params.autoMinUpperBps} bps` : "自适应"} / 下轨 ${v.params.autoMinLowerBps > 0 ? `≥ ${v.params.autoMinLowerBps} bps` : "自适应"} · 持续 ${v.params.persistSec}s`;
  const isDeleting = deletingId === v.id || isDeletingPair;
  const dim = !pair.masterEnabled || !v.enabled;

  return (
    <div className={`${PAIR_GRID} py-2.5 transition-colors hover:bg-ds-hover/40 ${dim ? "opacity-70" : ""}`}>
      <div>
        <Switch
          checked={v.enabled}
          disabled={togglingId === v.id || isDeleting}
          label={v.enabled ? `停用策略 ${strategyKindShort(v.kind)} ${symbolLabel}` : `启用策略 ${strategyKindShort(v.kind)} ${symbolLabel}`}
          onChange={(next) => (next ? void onToggle(v, true) : onPending({ kind: "disableSub", pairId: pair.id, subId: v.id }))}
        />
      </div>
      <div className="flex items-center min-w-0">
        {pm.sub ? (
          <Tooltip content={pm.sub}>
            <span className="inline-flex shrink-0 cursor-help"><Badge tone={pm.tone}>{pm.label}</Badge></span>
          </Tooltip>
        ) : (
          <span className="inline-flex shrink-0"><Badge tone={pm.tone}>{pm.label}</Badge></span>
        )}
      </div>
      <div className="flex flex-wrap items-center gap-1 min-w-0">
        <span className={`text-[13px] font-semibold ${dim ? "text-ds-text-2" : "text-ds-text-1"}`}>{strategyKindShort(v.kind)}</span>
        <Badge variant="tag" tone={isAuto ? "info" : "neutral"} className="min-w-0">{isAuto ? `自动·${symbolLabel}` : `手动·${symbolLabel}`}</Badge>
        {v.recordOnly && <Badge variant="tag" tone="warn">演练</Badge>}
        {(v.unreconciled || v.pnlValid === false) && (
          <Tooltip content="最近一次平仓盈亏缺少有效数据，待人工对账确认">
            <span className="inline-flex shrink-0 cursor-help"><Badge variant="tag" tone="warn">待对账</Badge></span>
          </Tooltip>
        )}
        {v.feeDriftWarning && (
          <Tooltip content={v.feeDriftWarning}>
            <span className="inline-flex shrink-0 cursor-help"><Badge variant="tag" tone="warn">费率漂移</Badge></span>
          </Tooltip>
        )}
      </div>
      <div className="min-w-0">
        <Tooltip content={`$${marginUsd}/腿 · ${levText} · ${ruleText}`}>
          <div className="text-xs num text-ds-text-3 leading-snug min-w-0">
            <div className="truncate">
              <span className={dim ? "text-ds-text-3" : "text-ds-text-2 font-medium"}>${marginUsd}/腿</span>
              <span className="mx-1">·</span>
              <span>{levText}</span>
            </div>
            <div className="truncate mt-0.5">{ruleText}</div>
          </div>
        </Tooltip>
      </div>
      <div className="text-left min-w-0">
        <div className={`num text-[13px] leading-tight ${v.ordersPlaced > 0 ? `font-semibold ${dim ? "text-ds-text-2" : "text-ds-text-1"}` : "text-ds-text-3"}`}>{v.ordersPlaced}</div>
        <div className="num text-xs text-ds-text-3 mt-0.5 whitespace-nowrap">{fmtClock(v.lastEvalMs)}</div>
      </div>
      <div className={ACTION_GRID}>
        <span />
        <div className="flex items-center">
          <Button size="sm" variant="ghost" onClick={() => onEdit(v)} disabled={isDeleting}>编辑</Button>
        </div>
        <div className="flex items-center justify-start">
          <Button size="sm" variant="ghost-danger" loading={deletingId === v.id} disabled={isDeleting} onClick={() => onPending({ kind: "deleteSub", pairId: pair.id, subId: v.id })}>删除</Button>
        </div>
      </div>
    </div>
  );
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
  const [pendingAction, setPendingAction] = useState<PendingAction | null>(null);
  const accountMap = useMemo(() => new Map(accounts.map((a) => [a.id, a])), [accounts]);

  const resolvedPairs: StrategyPairView[] = useMemo(
    () =>
      pairs ??
      (data ?? []).reduce<StrategyPairView[]>((acc, s) => {
        const key = s.pairId ?? [s.legA.accountId, s.legB.accountId].sort().join("|");
        let group = acc.find((g) => g.id === key);
        if (!group) {
          group = {
            id: key, legA: { ...s.legA, symbol: "" }, legB: { ...s.legB, symbol: "" }, masterEnabled: true, createdAt: s.createdAt,
            leaseOwnerStrategyId: s.activeSymbol ? s.id : null, leaseOwnerKind: s.activeSymbol ? s.kind : null,
            leaseSymbol: s.activeSymbol ?? null, strategies: [],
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
  if (loading && isNullData) return <PageState loading loadingText="加载策略…" />;
  if (error && isNullData) return <PageState error={`策略列表加载失败：${error}`} onRetry={onRetry} />;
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
    ? dangerExposureSummary(resolvedPending.sub ? [resolvedPending.sub] : resolvedPending.pair.strategies, resolvedPending.pair)
    : null;

  return (
    <div className="space-y-3">
      {error && <StalePollBanner error={error} onRetry={onRetry} prefix="轮询暂时失败（保留上次数据）：" />}

      {resolvedPairs.map((pair) => {
        const hdr = pairHeaderStatus(pair);
        const dimPair = !pair.masterEnabled;
        const enabledSubCount = pair.strategies.filter((s) => s.enabled).length;
        const isDeletingPair = deletingPairId === pair.id;
        return (
          <div key={pair.id} className="rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card overflow-hidden">
            <div className="overflow-x-auto">
              <div className="min-w-[962px]">
                <div className={`${PAIR_GRID} py-3 border-b border-ds-line bg-ds-bg-2/40`}>
                  <div>
                    <Switch
                      checked={pair.masterEnabled}
                      disabled={togglingPairId === pair.id || isDeletingPair || !onTogglePair}
                      label={pair.masterEnabled ? "关闭策略组总闸" : "开启策略组总闸"}
                      onChange={(next) => {
                        if (!onTogglePair) return;
                        if (next) void onTogglePair(pair.id, true);
                        else setPendingAction({ kind: "disablePair", pairId: pair.id });
                      }}
                    />
                  </div>
                  <div className="min-w-0"><Badge tone={hdr.tone}>{hdr.label}</Badge></div>
                  <div className="col-span-2 space-y-0.5 min-w-0">
                    {legLine("A 腿", pair.legA, names, accountMap, dimPair)}
                    {legLine("B 腿", pair.legB, names, accountMap, dimPair)}
                  </div>
                  <div className="text-left text-xs leading-tight min-w-0">
                    <div className={`num font-medium ${dimPair ? "text-ds-text-3" : "text-ds-text-1"}`}>{enabledSubCount}/{pair.strategies.length} 运行</div>
                    <div className="num text-ds-text-3 mt-0.5 truncate">
                      {pair.leaseSymbol ? `持仓 ${displaySymbol(pair.leaseSymbol)}` : pair.persistedActiveSymbol ? `残留 ${displaySymbol(pair.persistedActiveSymbol)}` : "空仓"}
                    </div>
                  </div>
                  <div className={ACTION_GRID}>
                    <div className="flex items-center">
                      <Button size="sm" variant="secondary" disabled={pair.strategies.length >= 2 || isDeletingPair || !onAddStrategy} onClick={() => onAddStrategy?.(pair)}>添加策略</Button>
                    </div>
                    <div className="flex items-center">
                      <Button size="sm" variant="secondary" loading={analyzingId === pair.id} disabled={pair.strategies.length === 0 || isDeletingPair || !onAnalyzePair} onClick={() => onAnalyzePair?.(pair)}>信号数据</Button>
                    </div>
                    <div className="flex items-center justify-start">
                      <Button size="sm" variant="ghost-danger" loading={isDeletingPair} disabled={isDeletingPair || !onDeletePair} onClick={() => setPendingAction({ kind: "deletePair", pairId: pair.id })}>删除</Button>
                    </div>
                  </div>
                </div>

                {pair.strategies.length === 0 ? (
                  <div className="px-4 py-3.5 text-xs text-ds-text-3">当前策略组暂无子策略，请点击右上角「添加策略」进行配置。</div>
                ) : (
                  <div>
                    <div className={`${PAIR_GRID} py-2 border-b border-ds-line/70 bg-ds-bg-2/20 text-[11px] font-medium text-ds-text-3`}>
                      <div>启用</div><div>状态</div><div>策略与标的</div><div>核心参数</div><div className="text-left">执行</div><div className={ACTION_GRID}><span /><span /><span className="text-left">操作</span></div>
                    </div>
                    <div className="divide-y divide-ds-line/50">
                      {pair.strategies.map((v) => (
                        <SubStrategyRow
                          key={v.id} pair={pair} v={v}
                          togglingId={togglingId} deletingId={deletingId} isDeletingPair={isDeletingPair}
                          onToggle={onToggle} onEdit={onEdit} onPending={setPendingAction}
                        />
                      ))}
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
        title={resolvedPending ? PENDING_ACTION_META[resolvedPending.kind].title : "确认删除子策略"}
        confirmText={resolvedPending ? PENDING_ACTION_META[resolvedPending.kind].confirmText : "确认删除"}
        tone={(resolvedPending && PENDING_ACTION_META[resolvedPending.kind].danger) || pendingWarn ? "danger" : "primary"}
        message={
          resolvedPending && (
            <>
              <div>
                {resolvedPending.kind === "disablePair"
                  ? "关闭总闸后，该 AB 腿策略组将停止新开仓，并保留各子策略原本的开关记忆。"
                  : resolvedPending.kind === "deletePair"
                    ? `删除 AB 腿策略组「${names[resolvedPending.pair.legA.exchangeId] ?? resolvedPending.pair.legA.exchangeId} ↔ ${names[resolvedPending.pair.legB.exchangeId] ?? resolvedPending.pair.legB.exchangeId}」及其下的 ${resolvedPending.pair.strategies.length} 个子策略？该操作不可撤销。`
                    : resolvedPending.kind === "disableSub"
                      ? "停用后该子策略不再参与开仓竞标，并撤销该策略挂出的非保护活动委托。"
                      : resolvedPending.sub ? `删除子策略「${strategyKindShort(resolvedPending.sub.kind)}」？该操作不可撤销。` : null}
              </div>
              {pendingWarn && (
                <div className="mt-2 rounded-ds-sm border border-ds-down/40 bg-ds-panel-2 px-2.5 py-2 text-xs text-ds-down">{pendingWarn}</div>
              )}
            </>
          )
        }
        onConfirm={async () => {
          if (resolvedPending) {
            const { kind, pair, sub } = resolvedPending;
            if (kind === "disablePair") await onTogglePair?.(pair.id, false);
            else if (kind === "deletePair") await onDeletePair?.(pair.id);
            else if (kind === "disableSub" && sub) await onToggle(sub, false);
            else if (kind === "deleteSub" && sub) await onDelete(sub);
          }
          setPendingAction(null);
        }}
        onCancel={() => setPendingAction(null)}
      />
    </div>
  );
}
