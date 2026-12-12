import React, { useState } from "react";
import { Badge, Button, ConfirmDialog, DataTable, Switch, Tooltip } from "../ui";
import PageState from "../PageState";
import { displaySymbol } from "../../lib/symbol";
import { fmtClock } from "../../lib/format";
import type { AccountView, LegRef, StrategyView } from "../../lib/types";

const KIND_NAMES: Record<string, string> = {
  spread: "均值回归",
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
      <span className="inline-flex h-4 w-4 shrink-0 items-center justify-center rounded-ds-xs border border-ds-line bg-ds-hover text-[10px] font-semibold num text-ds-text-2">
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
  onToggle: (v: StrategyView, next: boolean) => void;
  onDelete: (v: StrategyView) => void;
  onEdit: (v: StrategyView) => void;
  analyzingId: string | null;
  onAnalyze: (v: StrategyView) => void;
  names: Record<string, string>;
  accounts: AccountView[];
};

function phaseMeta(v: StrategyView): {
  label: string;
  tone: "neutral" | "info" | "up" | "down";
  sub: string | null;
} {
  if (!v.enabled) {
    if (v.statusPhase === "paused_rescue" || v.statusPhase === "auto_disabled") {
      return {
        label: "已暂停",
        tone: "down",
        sub: v.lastError || v.statusNote || null,
      };
    }
    return { label: "已停用", tone: "neutral", sub: null };
  }
  if (
    v.statusPhase === "rescuing" ||
    v.statusPhase === "paused" ||
    v.statusPhase === "paused_guard" ||
    v.statusPhase === "paused_rescue" ||
    v.statusPhase === "error" ||
    Boolean(v.lastError)
  ) {
    return {
      label: "异常",
      tone: "down",
      sub: v.lastError || v.statusNote || null,
    };
  }
  if (v.statusPhase === "holding") {
    return { label: "持仓中", tone: "up", sub: v.statusNote || null };
  }
  if (v.statusPhase === "warmup") {
    return { label: "预热中", tone: "info", sub: v.statusNote || "预热中" };
  }
  if (v.statusPhase === "recording") {
    return {
      label: v.statusNote?.includes("预热 ") ? "预热中" : "记录中",
      tone: "info",
      sub: v.statusNote || null,
    };
  }
  if (v.statusPhase === "cooldown" || v.statusPhase === "rate_limited") {
    return { label: "冷却中", tone: "neutral", sub: v.statusNote || null };
  }
  return { label: "运行中", tone: "info", sub: v.statusNote || null };
}

export default function StrategyList({
  data,
  loading,
  error,
  onRetry,
  togglingId,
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
  if (error) {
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
      <DataTable
        headers={["启用", "状态", "双腿通道", "策略与标的", "执行", "操作"]}
        minWidth={860}
        colWidths={[56, "19%", "18%", "29%", "10%", "18%"]}
        rows={instances.map((v) => {
          const pm = phaseMeta(v);
          const isAuto = v.mode === "auto";
          const poolSize = v.params.autoPoolSize || 200;
          const symbolLabel = isAuto
            ? v.activeSymbol
              ? displaySymbol(v.activeSymbol)
              : `${poolSize} 标的池`
            : displaySymbol(v.legA.symbol);
          const isLockedSymbol = !isAuto || Boolean(v.activeSymbol);

          const levText = isAuto
            ? "自动杠杆"
            : v.params.leverageA === v.params.leverageB
              ? `${v.params.leverageA}x`
              : `${v.params.leverageA}x/${v.params.leverageB}x`;
          const hasCalibrated =
            (!isAuto || Boolean(v.activeSymbol)) &&
            v.params.upperBps > 0 &&
            v.params.lowerBps > 0;
          const midSigned = `${v.params.midlineBps >= 0 ? "+" : ""}${v.params.midlineBps.toFixed(1)}`;
          const ruleText = hasCalibrated
            ? `中线 ${midSigned} · 净上轨 ${v.params.upperBps.toFixed(1)} / 净下轨 ${v.params.lowerBps.toFixed(1)} bps`
            : `门槛 净上轨 ≥ ${v.params.autoMinUpperBps || 4} / 净下轨 ≥ ${v.params.autoMinLowerBps || 4} bps`;
          const fullParamText = `$${v.params.marginPerLegUsd} · ${levText} · ${ruleText}`;

          const dim = !v.enabled;
          const canAnalyze = isAuto
            ? Boolean(v.legA.exchangeId && v.legB.exchangeId)
            : Boolean(v.legA.symbol && v.legB.symbol);

          return [
            <Switch
              key="sw"
              checked={v.enabled}
              disabled={togglingId === v.id}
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
                      pm.tone === "down" ? "text-ds-down" : "text-ds-text-2"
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
                    ${v.params.marginPerLegUsd}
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
                disabled={analyzingId === v.id || !canAnalyze}
              >
                分析
              </Button>
              <Button size="sm" variant="ghost" onClick={() => onEdit(v)}>
                编辑
              </Button>
              <Button
                size="sm"
                variant="ghost-danger"
                className="!text-ds-text-3 hover:!text-ds-down"
                onClick={() => setPendingDelete(v)}
              >
                删除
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
              停用后该实例不再开仓，正在执行的平仓逻辑也会停止。
              已有仓位的保护单在交易所不受影响，仍需手动处理。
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
              删除策略实例「
              {pendingDelete.mode === "auto"
                ? "自动选标的"
                : `${displaySymbol(pendingDelete.legA.symbol)} ↔ ${displaySymbol(pendingDelete.legB.symbol)}`}
              」？该操作不可撤销。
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
