import React, { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Badge, Button, ConfirmDialog, SegmentedControl, SelectDropdown, Switch } from "../../ui";
import { pushEscape } from "../../../lib/escapeStack";
import { fmtBps } from "../../../lib/format";
import { displaySymbol } from "../../../lib/symbol";
import type { SpreadParams } from "../../../lib/types";
import { useLiveStore } from "../../../store/useLiveStore";
import { useStrategyUiStore } from "../../../store/useStrategyUiStore";
import {
  AccountMiniSummary,
  EDITOR_LABEL_CLS,
  EditorField,
  ReadonlyBadgeField,
  type StrategyEditorProps,
} from "../shared/EditorPrimitives";

const GROUP_HEADER_CLS =
  "text-xs font-medium text-ds-text-3 pb-1 mb-2 border-b border-ds-line/60";

/**
 * Independent 2-column editor for Strategy 1 (`spread` — mean reversion).
 * Strictly isolated from `InstantStrategyEditor`.
 */
export default function SpreadStrategyEditor({
  instance,
  instances = [],
  onSaved,
  onCancel,
  onAnalyze,
  analyzing = false,
  tradable,
  names,
  accounts,
  rankedSymbols,
  symbolsLoading,
  loadRankedSymbols,
  save,
  saving,
}: StrategyEditorProps) {
  const live = useLiveStore((s) => s.live);
  const editingId = useStrategyUiStore((s) => s.editingId);
  const draft = useStrategyUiStore((s) => s.draft);
  const patchDraft = useStrategyUiStore((s) => s.patchDraft);
  const setParam = useStrategyUiStore((s) => s.setParam);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);
  const [confirmDiscard, setConfirmDiscard] = useState(false);
  const formBodyRef = useRef<HTMLDivElement>(null);
  const initialSnapRef = useRef<string>(JSON.stringify(draft));
  const isDirty = useMemo(() => JSON.stringify(draft) !== initialSnapRef.current, [draft]);

  const isEdit = editingId !== null;
  const venueName = (id: string) => names[id] ?? id;

  useEffect(() => {
    if (draft.mode !== "manual") return;
    void loadRankedSymbols(draft.exA, draft.exB, "spread");
  }, [draft.mode, draft.exA, draft.exB, loadRankedSymbols]);

  const selectedRank = useMemo(
    () => rankedSymbols?.find((r) => r.baseSymbol === draft.symbol) ?? null,
    [rankedSymbols, draft.symbol],
  );

  const symbolSelectOptions = useMemo(
    () =>
      (rankedSymbols ?? []).map((r) => {
        const lev = r.maxLeverage != null ? ` · 最大 ${r.maxLeverage}x` : "";
        return {
          value: r.baseSymbol,
          label: `${r.baseSymbol} · 价差 ${fmtBps(Math.abs(r.spreadBps))}${lev}`,
        };
      }),
    [rankedSymbols],
  );

  const usedAccountIds = useMemo(() => {
    const used = new Set<string>();
    for (const s of instances) {
      if (s.id === editingId) continue;
      if (s.legA.accountId) used.add(s.legA.accountId);
      if (s.legB.accountId) used.add(s.legB.accountId);
    }
    return used;
  }, [instances, editingId]);

  const allAccountsA = accounts.filter((a) => a.exchangeId === draft.exA);
  const allAccountsB = accounts.filter((a) => a.exchangeId === draft.exB);
  const accountsA = allAccountsA.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== draft.accB) || a.id === draft.accA,
  );
  const accountsB = allAccountsB.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== draft.accA) || a.id === draft.accB,
  );
  const accountAObj = accounts.find((a) => a.id === draft.accA) ?? null;
  const accountBObj = accounts.find((a) => a.id === draft.accB) ?? null;
  const availA = draft.accA ? live[draft.accA]?.availableUsd : undefined;
  const availB = draft.accB ? live[draft.accB]?.availableUsd : undefined;

  const handleSave = async () => {
    if (saving) return;
    setFieldErrors({});
    setFormWarning(null);
    const lev = draft.mode === "auto" ? "0" : draft.leverage;
    const params: Record<keyof SpreadParams, string> = {
      ...draft.params,
      leverageA: lev,
      leverageB: lev,
    };
    const out = await save(
      {
        id: editingId,
        kind: "spread",
        mode: draft.mode,
        legA: { exchangeId: draft.exA, accountId: draft.accA, symbol: draft.symbol },
        legB: { exchangeId: draft.exB, accountId: draft.accB, symbol: draft.symbol },
        params,
        enabled: draft.enabled,
        recordOnly: draft.recordOnly,
      },
      rankedSymbols,
    );
    if (out === null) return;
    if (!out.ok) {
      const mapped = { ...out.errors };
      if (mapped.leverageA || mapped.leverageB) {
        mapped.leverage = mapped.leverageA ?? mapped.leverageB;
      }
      setFieldErrors(mapped);
      requestAnimationFrame(() => {
        formBodyRef.current
          ?.querySelector<HTMLElement>('[aria-invalid="true"]')
          ?.scrollIntoView({ block: "center", behavior: "smooth" });
      });
      return;
    }
    if (out.warning) {
      setFormWarning(out.warning);
    } else {
      onSaved();
    }
  };

  const handleSaveRef = useRef(handleSave);
  handleSaveRef.current = handleSave;

  const requestCancel = useCallback(() => {
    if (saving) return;
    if (isDirty) setConfirmDiscard(true);
    else onCancel();
  }, [saving, isDirty, onCancel]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && !e.altKey && !e.shiftKey && e.key.toLowerCase() === "s") {
        e.preventDefault();
        void handleSaveRef.current();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  const requestCancelRef = useRef(requestCancel);
  requestCancelRef.current = requestCancel;

  useEffect(() => pushEscape(() => requestCancelRef.current()), []);

  return (
    <div className="max-h-full flex flex-col overflow-hidden rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card">
      <div className="shrink-0 flex flex-wrap items-center justify-between gap-2 px-4 py-3 border-b border-ds-line">
        <div className="flex items-center gap-3">
          <div className="text-base font-semibold text-ds-text-1">价差均值回归</div>
          <SegmentedControl
            ariaLabel="选标的模式"
            options={[
              { value: "manual", label: "手动" },
              { value: "auto", label: "自动" },
            ]}
            value={draft.mode}
            onChange={(v) => {
              const nextMode = v as "manual" | "auto";
              patchDraft({
                mode: nextMode,
                ...(nextMode === "auto" ? { leverage: "" } : {}),
              });
            }}
          />
        </div>
        <Button variant="secondary" size="sm" onClick={requestCancel}>
          返回列表
        </Button>
      </div>

      <div ref={formBodyRef} className="flex-1 min-h-0 overflow-y-auto p-4">
        <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        {/* Left column */}
        <div className="space-y-2.5">
          <div className="text-[13px] font-semibold text-ds-text-1">交易腿与仓位</div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className={EDITOR_LABEL_CLS}>A 腿交易所</label>
              <SelectDropdown
                options={tradable.map((s) => ({ value: s.id, label: s.name }))}
                value={draft.exA}
                onChange={(v) => patchDraft({ exA: v, accA: "", symbol: "" })}
              />
            </div>
            <div>
              <label className={EDITOR_LABEL_CLS}>A 腿账户</label>
              <SelectDropdown
                options={accountsA.map((a) => ({ value: a.id, label: a.label }))}
                value={draft.accA}
                onChange={(v) => patchDraft({ accA: v })}
                placeholder={
                  allAccountsA.length === 0
                    ? "暂无账户"
                    : accountsA.length === 0
                      ? "无可用账户"
                      : "请选择账户"
                }
                error={fieldErrors.legA}
              />
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3">
            <div>
              <label className={EDITOR_LABEL_CLS}>B 腿交易所</label>
              <SelectDropdown
                options={tradable.map((s) => ({ value: s.id, label: s.name }))}
                value={draft.exB}
                onChange={(v) => patchDraft({ exB: v, accB: "", symbol: "" })}
              />
            </div>
            <div>
              <label className={EDITOR_LABEL_CLS}>B 腿账户</label>
              <SelectDropdown
                options={accountsB.map((a) => ({ value: a.id, label: a.label }))}
                value={draft.accB}
                onChange={(v) => patchDraft({ accB: v })}
                placeholder={
                  allAccountsB.length === 0
                    ? "暂无账户"
                    : accountsB.length === 0
                      ? "无可用账户"
                      : "请选择账户"
                }
                error={fieldErrors.legB}
              />
            </div>
          </div>

          <div>
            <label className={EDITOR_LABEL_CLS}>标的</label>
            {draft.mode === "auto" ? (
              <div className="flex items-center gap-2 h-8">
                <Badge tone="info" size="md">
                  自动选择最优标的
                </Badge>
                {instance?.activeSymbol && (
                  <span className="text-xs text-ds-text-2">
                    当前锁定：<span className="num">{displaySymbol(instance.activeSymbol)}</span>
                  </span>
                )}
              </div>
            ) : (
              <>
                <SelectDropdown
                  options={symbolSelectOptions}
                  value={draft.symbol}
                  onChange={(v) => patchDraft({ symbol: v })}
                  disabled={symbolsLoading || symbolSelectOptions.length === 0}
                  placeholder={
                    symbolsLoading
                      ? "正在加载共同标的…"
                      : symbolSelectOptions.length === 0
                        ? "两所无共同标的"
                        : "请选择共同标的（按价差排序）"
                  }
                  error={fieldErrors.symbol}
                />
              </>
            )}
          </div>

          <AccountMiniSummary
            exAName={draft.exA ? venueName(draft.exA) : "—"}
            exBName={draft.exB ? venueName(draft.exB) : "—"}
            accALabel={accountAObj?.label ?? "—"}
            accBLabel={accountBObj?.label ?? "—"}
            feeTypeA="Taker"
            feeA={accountAObj?.takerFeePct ?? 0}
            feeB={accountBObj?.takerFeePct ?? 0}
            availA={availA}
            availB={availB}
            maxLevA={selectedRank?.maxLeverageA}
            maxLevB={selectedRank?.maxLeverageB}
            marginPerLegUsd={Number(draft.params.marginPerLegUsd) || null}
          />

          <div className="rounded-ds-sm bg-ds-bg-2/40 p-3 grid grid-cols-2 gap-x-3 gap-y-2">
            <EditorField
              label="每腿保证金"
              unit="USD"
              hint="每条腿投入的最大保证金本金"
              value={draft.params.marginPerLegUsd}
              onChange={(v) => setParam("marginPerLegUsd", v)}
              placeholder="默认 10"
              error={fieldErrors.marginPerLegUsd}
            />
            {draft.mode === "auto" ? (
              <ReadonlyBadgeField
                label="两腿杠杆"
                unit="x"
                hint="按两所该标的允许的较小最大杠杆执行"
                badge="双边最大杠杆"
                tone="info"
              />
            ) : (
              <EditorField
                label="两腿杠杆"
                unit="x"
                hint="手动模式下两腿共用的合约杠杆倍数"
                value={draft.leverage}
                onChange={(v) => patchDraft({ leverage: v })}
                placeholder="默认 1"
                error={fieldErrors.leverage}
              />
            )}
            <EditorField
              label="最大价差保护"
              unit="bps"
              hint="两所实时价差超过此值拒绝开仓，防极端行情"
              value={draft.params.maxPriceDiffBps ?? ""}
              onChange={(v) => setParam("maxPriceDiffBps", v)}
              placeholder="默认 500"
              error={fieldErrors.maxPriceDiffBps}
            />
            {draft.mode === "auto" && (
              <EditorField
                label="标的池上限"
                unit="个"
                hint="最多同时监控录制的共同标的数，0 为 200"
                value={draft.params.autoPoolSize ?? ""}
                onChange={(v) => setParam("autoPoolSize", v)}
                placeholder="默认 200"
                error={fieldErrors.autoPoolSize}
                integerOnly
              />
            )}
          </div>
        </div>

        {/* Right column: 3 lightweight parameter groups */}
        <div className="space-y-3">
          <div className="flex items-center justify-between">
            <div className="text-[13px] font-semibold text-ds-text-1">参数</div>
            {isEdit && instance && onAnalyze && (
              <Button
                variant="secondary"
                size="sm"
                loading={analyzing}
                disabled={
                  instance.mode === "auto"
                    ? !instance.legA.exchangeId || !instance.legB.exchangeId
                    : !instance.legA.symbol || !instance.legB.symbol
                }
                onClick={() => onAnalyze(instance)}
              >
                24h 标定分析
              </Button>
            )}
          </div>

          <div className="rounded-ds-sm bg-ds-bg-2/40 p-3">
            <div className={GROUP_HEADER_CLS}>标定与信号</div>
            <div className="grid grid-cols-2 gap-x-2.5 gap-y-2">
              <EditorField
                label="上轨门槛"
                unit="bps"
                hint="筛选标的的 90 分位上轨净空间下限"
                value={draft.params.autoMinUpperBps ?? ""}
                onChange={(v) => setParam("autoMinUpperBps", v)}
                placeholder="默认 4"
                error={fieldErrors.autoMinUpperBps}
              />
              <EditorField
                label="下轨门槛"
                unit="bps"
                hint="筛选标的的 90 分位下轨净空间下限"
                value={draft.params.autoMinLowerBps ?? ""}
                onChange={(v) => setParam("autoMinLowerBps", v)}
                placeholder="默认 4"
                error={fieldErrors.autoMinLowerBps}
              />
              <ReadonlyBadgeField
                label="轨线与中线"
                hint="按近 24h 录制数据自动标定中线与上下轨"
                badge="24h 自动标定"
                tone="info"
              />
              <EditorField
                label="持续秒数"
                unit="秒"
                hint="信号连续满足该时长才下单防毛刺，0 为不等待"
                value={draft.params.persistSec}
                onChange={(v) => setParam("persistSec", v)}
                placeholder="默认 0.3"
                error={fieldErrors.persistSec}
              />
            </div>
          </div>

          <div className="rounded-ds-sm bg-ds-bg-2/40 p-3">
            <div className={GROUP_HEADER_CLS}>仓位与加仓</div>
            <div className="grid grid-cols-2 gap-x-2.5 gap-y-2">
              <EditorField
                label="吃深度比例"
                hint="按盘口可用深度比例拆单，大于 0 不超过 1"
                value={draft.params.takeFraction}
                onChange={(v) => setParam("takeFraction", v)}
                placeholder="默认 0.5"
                error={fieldErrors.takeFraction}
              />
              <EditorField
                label="单笔比例"
                hint="单笔开仓占总仓上限比例，大于 0 不超 1"
                value={draft.params.orderSliceFrac ?? ""}
                onChange={(v) => setParam("orderSliceFrac", v)}
                placeholder="默认 0.5"
                error={fieldErrors.orderSliceFrac}
              />
              <EditorField
                label="加仓步进"
                unit="bps"
                hint="每加仓一份多抬的门槛，0 为不抬高"
                value={draft.params.inventoryScaleBps ?? ""}
                onChange={(v) => setParam("inventoryScaleBps", v)}
                placeholder="默认 5"
                error={fieldErrors.inventoryScaleBps}
              />
              <EditorField
                label="偏移起点"
                hint="持仓超该比例起抬门槛，0 全程 1 关"
                value={draft.params.inventoryFloorFrac ?? ""}
                onChange={(v) => setParam("inventoryFloorFrac", v)}
                placeholder="默认 0"
                error={fieldErrors.inventoryFloorFrac}
              />
            </div>
          </div>

          <div className="rounded-ds-sm bg-ds-bg-2/40 p-3">
            <div className={GROUP_HEADER_CLS}>滑点与风控</div>
            <div className="grid grid-cols-2 gap-x-2.5 gap-y-2">
              <EditorField
                label="滑点保护"
                unit="bps"
                hint="双腿 IOC 限价下单允许的最大滑点"
                value={draft.params.legSlippageBps ?? ""}
                onChange={(v) => setParam("legSlippageBps", v)}
                placeholder="默认 20"
                error={fieldErrors.legSlippageBps}
              />
              <EditorField
                label="补平滑点"
                unit="bps"
                hint="单腿成交后敞口补平的起始滑点"
                value={draft.params.hedgeSlippageBps ?? ""}
                onChange={(v) => setParam("hedgeSlippageBps", v)}
                placeholder="默认 20"
                error={fieldErrors.hedgeSlippageBps}
              />
              <EditorField
                label="冷却时间"
                unit="秒"
                hint={
                  draft.mode === "auto"
                    ? "标的连 3 次未成交或补平后冷却，0 关闭"
                    : "连 3 次未成交或补平后冷却，0 关闭"
                }
                value={draft.params.cooldownSec ?? ""}
                onChange={(v) => setParam("cooldownSec", v)}
                placeholder="默认 10"
                error={fieldErrors.cooldownSec}
              />
              <EditorField
                label="连续失败停用"
                unit="次"
                hint="连续下单失败达此次数自动停用，0 为关闭"
                value={draft.params.maxConsecutiveFailures ?? ""}
                onChange={(v) => setParam("maxConsecutiveFailures", v)}
                placeholder="默认 3"
                error={fieldErrors.maxConsecutiveFailures}
                integerOnly
              />
            </div>
          </div>

          <div className="border-t border-ds-line pt-2.5 grid grid-cols-2 gap-3">
            <div className="flex items-center justify-between gap-2 rounded-ds-sm bg-ds-bg-2/60 px-2.5 py-2">
              <div className="min-w-0">
                <div className="text-xs font-medium text-ds-text-1 truncate">演练</div>
                <div className="text-xs text-ds-text-3 truncate">只录不下单</div>
              </div>
              <Switch
                checked={draft.recordOnly}
                onChange={(v) => patchDraft({ recordOnly: v })}
                label="演练"
              />
            </div>
            <div className="flex items-center justify-between gap-2 rounded-ds-sm bg-ds-bg-2/60 px-2.5 py-2">
              <div className="min-w-0">
                <div className="text-xs font-medium text-ds-text-1 truncate">保存后启用</div>
              </div>
              <Switch
                checked={draft.enabled}
                onChange={(v) => patchDraft({ enabled: v })}
                label="保存后启用"
              />
            </div>
          </div>

          {formWarning && (
            <div className="rounded-ds-sm border border-ds-warn/50 bg-ds-panel-2 px-3 py-2 text-xs text-ds-warn">
              {formWarning}
            </div>
          )}
        </div>
      </div>

      </div>

      <div className="shrink-0 px-4 py-3 border-t border-ds-line bg-ds-panel flex items-center justify-end gap-2">
        <Button variant="secondary" onClick={requestCancel} disabled={saving}>
          取消
        </Button>
        <Button onClick={() => void handleSave()} loading={saving}>
          保存
        </Button>
      </div>
      <ConfirmDialog
        open={confirmDiscard}
        title="放弃未保存的修改"
        confirmText="确认放弃"
        message="当前策略参数有未保存的改动，返回列表将丢失这些修改。"
        onCancel={() => setConfirmDiscard(false)}
        onConfirm={() => {
          setConfirmDiscard(false);
          onCancel();
        }}
      />
    </div>
  );
}
