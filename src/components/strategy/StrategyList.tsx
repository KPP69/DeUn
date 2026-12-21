import { useState } from "react";
import { Badge, Button, ConfirmDialog, DataTable, Switch, Tooltip } from "../ui";
import PageState from "../PageState";
import { displaySymbol } from "../../lib/symbol";
import { fmtClock } from "../../lib/format";
import type { AccountView, LegRef, StrategyView } from "../../lib/types";

const KIND_NAMES: Record<string, string> = {
  spread: "均值回归",
  rotation: "费率轮换",
};
const kindName = (kind: string) => KIND_NAMES[kind] ?? kind;

function legRow(
  tag: "A" | "B",
  leg: LegRef,
  names: Record<string, string>,
  accounts: { id: string; label: string }[],
  dim: boolean,
) {
  const account = accounts.find((a) => a.id === leg.accountId);
  return (
    <div className="flex items-center gap-1.5 min-w-0">
      <span className="inline-flex h-4 w-4 shrink-0 items-center justify-center rounded-ds-xs border border-ds-line bg-ds-hover text-[11px] font-semibold num text-ds-text-2">
        {tag}
      </span>
      <span
        className={`font-medium whitespace-nowrap ${dim ? "text-ds-text-2" : "text-ds-text-1"}`}
      >
        {names[leg.exchangeId] ?? leg.exchangeId}
      </span>
      <span className={`text-xs truncate ${dim ? "text-ds-text-3" : "text-ds-text-2"}`}>
        {account?.label ?? leg.accountId}
      </span>
    </div>
  );
}

type StrategyListProps = {
  data: StrategyView[] | null;
  loading: boolean;
  error: string | null;
  onRetry: () => void;
  togglingId: string | null;
  deletingId?: string | null;
  onToggle: (v: StrategyView, next: boolean) => void;
  onDelete: (v: StrategyView) => void;
  onEdit: (v: StrategyView) => void;
  analyzingId: string | null;
  onAnalyze: (v: StrategyView) => void;
  names: Record<string, string>;
  accounts: AccountView[];
};

export function phaseMeta(
  v: Pick<StrategyView, "enabled" | "statusPhase" | "lastError" | "statusNote">,
): {
  label: string;
  tone: "neutral" | "info" | "up" | "down" | "warn";
  sub: string | null;
} {
  if (!v.enabled) return { label: "已停用", tone: "neutral", sub: null };
  if (v.statusPhase === "rescuing") {
    return {
      label: "补平中",
      tone: "warn",
      sub: v.statusNote || "正在对冲残余敞口",
    };
  }
  if (v.statusPhase === "reconciling") {
    return {
      label: "对账中",
      tone: "warn",
      sub: v.statusNote || null,
    };
  }
  if (v.statusPhase === "paused") {
    return {
      label: "暂停保护",
      tone: "warn",
      sub: v.lastError || v.statusNote || null,
    };
  }
  if (Boolean(v.lastError)) {
    return {
      label: "异常",
      tone: "down",
      sub: v.lastError || v.statusNote || null,
    };
  }
  if (v.statusPhase === "holding") {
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

export default function StrategyList({
  data,
  loading,
  error,
  onRetry,
  togglingId,
  deletingId = null,
  onToggle,
  onDelete,
  onEdit,
  analyzingId,
  onAnalyze,
  names,
  accounts,
}: StrategyListProps) {
  const [pendingDisable, setPendingDisable] = useState<StrategyView | null>(null);
  const [pendingDelete, setPendingDelete] = useState<StrategyView | null>(null);
  const instances = data ?? [];

  if (loading && data === null) {
    return <PageState loading loadingText="加载策略…" />;
  }
  if (error && data === null) {
    return <PageState error={`策略列表加载失败：${error}`} onRetry={onRetry} />;
  }
  if (instances.length === 0) {
    return (
      <PageState empty>
        <div>
          <div className="text-[13px] font-semibold text-ds-text-1">当前没有策略实例</div>
          <div className="mt-1">点击上方「新建策略」创建一个套利策略。</div>
        </div>
      </PageState>
    );
  }

  return (
    <>
      {error && (
        <div className="mb-2 flex items-center justify-between gap-2 rounded-[var(--r-md)] border border-[var(--amber-bdr)] bg-[var(--amber-bg)] px-3 py-1.5 text-[11.5px] text-[var(--amber)]">
          <span className="truncate">轮询暂时失败（保留上次数据）：{error}</span>
          <Button size="sm" variant="secondary" onClick={onRetry}>
            重试
          </Button>
        </div>
      )}
      <DataTable
        headers={["启用", "状态", "双腿通道", "策略与标的", "执行", "操作"]}
        minWidth={860}
        colWidths={[56, "19%", "18%", "29%", "10%", "18%"]}
        rows={instances.map((v) => {
          const pm = phaseMeta(v);
          const isRotation = v.kind === "rotation";
          const isAuto = isRotation || v.mode === "auto";
          const rp = v.rotationParams;
          const poolSize = isRotation ? (rp?.autoPoolSize ?? 200) : (v.params.autoPoolSize || 200);
          const marginUsd = isRotation ? (rp?.marginPerLegUsd ?? 1000) : v.params.marginPerLegUsd;
          const symbolLabel = isAuto
            ? v.activeSymbol
              ? displaySymbol(v.activeSymbol)
              : `${poolSize} 标的池`
            : displaySymbol(v.legA.symbol);
          const isLockedSymbol = !isAuto || Boolean(v.activeSymbol);

          const levText = isRotation
            ? "自动安全杠杆"
            : isAuto
              ? "自动杠杆"
              : v.params.leverageA === v.params.leverageB
                ? `${v.params.leverageA}x`
                : `${v.params.leverageA}x/${v.params.leverageB}x`;
          const ruleText = isRotation
            ? `净年化 ≥ ${rp?.minAprPct ?? 0}% / 走廊 ≥ ${rp?.minCorridorPct ?? 3}%`
            : !isAuto && v.params.upperBps > 0 && v.params.lowerBps > 0
              ? `上轨 ${v.params.upperBps} / 下轨 ${v.params.lowerBps} bps`
              : `上轨 ≥ ${v.params.autoMinUpperBps || 4} / 下轨 ≥ ${v.params.autoMinLowerBps || 4} bps`;
          const fullParamText = `$${marginUsd} · ${levText} · ${ruleText}`;

          const isDeleting = deletingId === v.id;
          const dim = !v.enabled;
          const canAnalyze = isAuto
            ? Boolean(v.legA.exchangeId && v.legB.exchangeId)
            : Boolean(v.legA.symbol && v.legB.symbol);

          return [
            <Switch
              key="sw"
              checked={v.enabled}
              disabled={togglingId === v.id || isDeleting}
              label={v.enabled ? `停用策略 ${v.id}` : `启用策略 ${v.id}`}
              onChange={(next) => {
                if (next) void onToggle(v, true);
                else setPendingDisable(v);
              }}
            />,
            <div key="st" className="flex items-center gap-2 min-w-0">
              <span className="shrink-0">
                <Badge tone={pm.tone}>{pm.label}</Badge>
              </span>
              {pm.sub && (
                <Tooltip content={pm.sub}>
                  <span
                    className={`block min-w-0 flex-1 whitespace-normal break-words line-clamp-3 leading-[1.25] text-xs ${
                      pm.tone === "down" ? "text-ds-down" : pm.tone === "warn" ? "text-ds-warn" : "text-ds-text-2"
                    }`}
                  >
                    {pm.sub}
                  </span>
                </Tooltip>
              )}
            </div>,
            <div key="legs" className="space-y-1 min-w-0">
              {legRow("A", v.legA, names, accounts, dim)}
              {legRow("B", v.legB, names, accounts, dim)}
            </div>,
            <div key="param" className="space-y-1 min-w-0">
              <div className="flex items-center gap-1.5 whitespace-nowrap min-w-0">
                <span
                  className={`text-[13px] font-semibold ${
                    dim ? "text-ds-text-2" : "text-ds-text-1"
                  }`}
                >
                  {kindName(v.kind)}
                </span>
                <Badge variant="tag" tone={isAuto ? "info" : "neutral"}>
                  {isAuto ? "自动" : "手动"}
                </Badge>
                <span
                  className={
                    isLockedSymbol
                      ? `num text-xs font-semibold truncate ${
                          dim ? "text-ds-text-2" : "text-ds-accent"
                        }`
                      : `text-xs font-medium truncate ${dim ? "text-ds-text-3" : "text-ds-text-2"}`
                  }
                >
                  {symbolLabel}
                </span>
                {v.recordOnly && (
                  <Badge variant="tag" tone="warn">
                    演练
                  </Badge>
                )}
              </div>
              <Tooltip content={fullParamText}>
                <div className={`truncate text-xs num ${dim ? "text-ds-text-3" : "text-ds-text-2"}`}>
                  <span className={`font-medium ${dim ? "text-ds-text-2" : "text-ds-text-1"}`}>
                    ${marginUsd}
                  </span>
                  <span className="mx-1 text-ds-text-3">·</span>
                  <span className={isAuto || dim ? "" : "font-medium text-ds-text-1"}>
                    {levText}
                  </span>
                  <span className="mx-1 text-ds-text-3">·</span>
                  <span>{ruleText}</span>
                </div>
              </Tooltip>
            </div>,
            <div key="exec" className="space-y-0.5 min-w-0">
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
            </div>,
            <span key="ops" className="flex items-center justify-start gap-1 whitespace-nowrap">
              <Button
                size="sm"
                variant="ghost"
                onClick={() => void onAnalyze(v)}
                disabled={analyzingId === v.id || !canAnalyze || isDeleting}
              >
                信号数据
              </Button>
              <Button size="sm" variant="ghost" onClick={() => onEdit(v)} disabled={isDeleting}>
                编辑
              </Button>
              <Button
                size="sm"
                variant="ghost-danger"
                disabled={isDeleting}
                onClick={() => setPendingDelete(v)}
              >
                {isDeleting ? "删除中..." : "删除"}
              </Button>
            </span>,
          ];
        })}
      />

      <ConfirmDialog
        open={pendingDisable !== null}
        title="确认停用策略"
        confirmText="确认停用"
        message={
          pendingDisable && (
            <>
              <div>停用后该策略不再开仓，正在执行的平仓逻辑也会停止，并撤销该策略挂出的活动委托。</div>
              {pendingDisable.statusPhase != null &&
                ["holding", "rescuing", "reconciling", "paused"].includes(
                  pendingDisable.statusPhase,
                ) && (
                <div className="mt-1.5 text-xs text-ds-warn">
                  当前策略存在持仓或异常状态（{pendingDisable.statusPhase}），停用不会自动平仓，请前往交易页处理。
                </div>
              )}
            </>
          )
        }
        onConfirm={() => {
          if (pendingDisable) {
            void onToggle(pendingDisable, false);
            setPendingDisable(null);
          }
        }}
        onCancel={() => setPendingDisable(null)}
      />

      <ConfirmDialog
        open={pendingDelete !== null}
        title="确认删除策略"
        confirmText="确认删除"
        message={
          pendingDelete && (
            <>
              <div>
                删除策略实例「
                {pendingDelete.mode === "auto"
                  ? "自动选标的"
                  : `${displaySymbol(pendingDelete.legA.symbol)} ↔ ${displaySymbol(pendingDelete.legB.symbol)}`}
                」？该操作不可撤销。
              </div>
              {pendingDelete.statusPhase != null &&
                ["holding", "rescuing", "reconciling", "paused"].includes(
                  pendingDelete.statusPhase,
                ) && (
                <div className="mt-1.5 text-xs text-ds-warn">
                  当前策略存在持仓或异常状态（{pendingDelete.statusPhase}），删除不会自动平仓，请确认持仓已妥善处理。
                </div>
              )}
            </>
          )
        }
        onConfirm={() => {
          if (pendingDelete) {
            onDelete(pendingDelete);
            setPendingDelete(null);
          }
        }}
        onCancel={() => setPendingDelete(null)}
      />
    </>
  );
}
