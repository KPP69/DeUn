import { useEffect, useMemo, useState } from "react";
import { Badge, Button, SegmentedControl, SelectDropdown } from "../../ui";
import { fmtBps, fmtUsd } from "../../../lib/format";
import { displaySymbol } from "../../../lib/symbol";
import type { SpreadParams } from "../../../lib/types";
import { useLiveStore } from "../../../store/useLiveStore";
import { useStrategyUiStore } from "../../../store/useStrategyUiStore";
import {
  EditorActionBar,
  EditorField,
  LegPairCard,
  PARAM_ROW_CLS,
  ReadonlyBadgeField,
  SECTION_CARD_CLS,
  resolveStrategyEditTarget,
  strategyTargetId,
  useStrategyEditorGuards,
  type StrategyEditorProps,
} from "../shared/EditorPrimitives";

function fmtFeePair(makerPct?: number, takerPct?: number): string {
  if (makerPct == null || takerPct == null) return "—";
  const m = (makerPct * 100).toFixed(1).replace(/\.0$/, "");
  const t = (takerPct * 100).toFixed(1).replace(/\.0$/, "");
  return `${m}/${t} bps`;
}

/**
 * Independent editor for the mean-reversion spread (`spread`) strategy:
 * - Locked AB-leg summary strip when scoped to an AB pair (or editable LegPairCard fallback)
 * - `手动 | 自动` segmented toggle directly above `选择标的`
 * - `两腿杠杆(x)` is always readonly bilateral max leverage in both manual & auto modes
 * - Uniform 4-column strategy parameter rows + footer action bar
 */
export default function SpreadStrategyEditor({
  instance,
  instances = [],
  onSaved,
  onCancel,
  registerBack,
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
  const initialDraftSnap = useStrategyUiStore((s) => s.initialDraftSnap);
  const patchDraft = useStrategyUiStore((s) => s.patchDraft);
  const setParam = useStrategyUiStore((s) => s.setParam);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);
  const [pendingDiscard, setPendingDiscard] = useState<"cancel" | "analyze" | null>(null);
  const isDirty = useMemo(
    () => JSON.stringify(draft) !== initialDraftSnap,
    [draft, initialDraftSnap],
  );

  const editTarget = resolveStrategyEditTarget(editingId);
  const isEdit = editTarget.kind === "edit";
  const isAuto = draft.mode === "auto";
  const isPairScoped = draft.pairId != null;

  useEffect(() => {
    if (draft.mode !== "manual") return;
    if (!draft.exA || !draft.exB) return;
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

  const exchangeOptions = useMemo(
    () => tradable.map((s) => ({ value: s.id, label: s.name })),
    [tradable],
  );

  const handleSave = async () => {
    if (saving) return;
    setFieldErrors({});
    setFormWarning(null);
    // Both auto and manual modes use automatic bilateral max leverage (0/0).
    const params: Record<keyof SpreadParams, string> = {
      ...draft.params,
      leverageA: "0",
      leverageB: "0",
    };
    const out = await save(
      {
        id: strategyTargetId(editTarget),
        pairId: draft.pairId,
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
      scrollToFirstInvalid();
      return;
    }
    if (out.warning) setFormWarning(out.warning);
    else onSaved();
  };

  const { formBodyRef, usedAccountIds, scrollToFirstInvalid, requestCancel } =
    useStrategyEditorGuards({
      instances,
      editingId: strategyTargetId(editTarget),
      saving,
      isDirty,
      onCancel,
      onDiscardPrompt: () => setPendingDiscard("cancel"),
      onSave: handleSave,
      registerBack,
    });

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
  const parsedMargin = Number(draft.params.marginPerLegUsd);
  const marginUsd = Number.isFinite(parsedMargin) && parsedMargin > 0 ? parsedMargin : null;

  const exAName = names[draft.exA] ?? draft.exA;
  const exBName = names[draft.exB] ?? draft.exB;

  const manualLeverageBadge =
    selectedRank?.maxLeverage != null
      ? `${selectedRank.maxLeverage}x（自动双边最大）`
      : draft.symbol
        ? "自动双边最大"
        : "选择标的后自动匹配";

  return (
    <div className="max-h-full flex flex-col overflow-hidden rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card">
      <div className="shrink-0 min-h-[55px] flex flex-wrap items-center justify-between gap-2 px-4 py-3 border-b border-ds-line">
        <div className="flex items-center gap-2.5">
          <div className="text-base font-semibold text-ds-text-1">价差均值回归</div>
          {draft.exA && draft.exB && (
            <Badge tone="neutral">
              {exAName} ↔ {exBName}
            </Badge>
          )}
        </div>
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
            onClick={() => (isDirty ? setPendingDiscard("analyze") : onAnalyze(instance))}
          >
            信号数据
          </Button>
        )}
      </div>

      <div ref={formBodyRef} className="flex-1 min-h-0 overflow-y-auto p-4 space-y-3">
        {isPairScoped ? (
          <div className={`${SECTION_CARD_CLS} grid grid-cols-1 gap-3 sm:grid-cols-2`}>
            <div className="flex items-center justify-between gap-3 text-xs min-w-0">
              <div className="truncate">
                <span className="text-ds-text-3 mr-1.5">A 腿</span>
                <span className="font-semibold text-ds-text-1">{exAName}</span>
                <span className="text-ds-text-2 ml-1.5">
                  {accountAObj?.label ?? draft.accA}
                </span>
              </div>
              <div className="num flex items-center gap-2.5 shrink-0 text-ds-text-3">
                <span
                  className={
                    availA != null && marginUsd != null && availA < marginUsd
                      ? "text-ds-warn font-medium"
                      : "text-ds-text-1"
                  }
                >
                  {availA != null ? fmtUsd(availA) : "—"}
                </span>
                <span>{fmtFeePair(accountAObj?.makerFeePct, accountAObj?.takerFeePct)}</span>
                {selectedRank?.maxLeverageA != null && (
                  <span className="text-ds-text-2">上限 {selectedRank.maxLeverageA}x</span>
                )}
              </div>
            </div>
            <div className="flex items-center justify-between gap-3 text-xs min-w-0 sm:border-l sm:border-ds-line/70 sm:pl-3">
              <div className="truncate">
                <span className="text-ds-text-3 mr-1.5">B 腿</span>
                <span className="font-semibold text-ds-text-1">{exBName}</span>
                <span className="text-ds-text-2 ml-1.5">
                  {accountBObj?.label ?? draft.accB}
                </span>
              </div>
              <div className="num flex items-center gap-2.5 shrink-0 text-ds-text-3">
                <span
                  className={
                    availB != null && marginUsd != null && availB < marginUsd
                      ? "text-ds-warn font-medium"
                      : "text-ds-text-1"
                  }
                >
                  {availB != null ? fmtUsd(availB) : "—"}
                </span>
                <span>{fmtFeePair(accountBObj?.makerFeePct, accountBObj?.takerFeePct)}</span>
                {selectedRank?.maxLeverageB != null && (
                  <span className="text-ds-text-2">上限 {selectedRank.maxLeverageB}x</span>
                )}
              </div>
            </div>
          </div>
        ) : (
          <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
            <LegPairCard
              title="A 腿"
              exchangeOptions={exchangeOptions}
              exchangeValue={draft.exA}
              onExchangeChange={(v) => patchDraft({ exA: v, accA: "", symbol: "" })}
              availableAccounts={accountsA}
              allAccountsCount={allAccountsA.length}
              accountValue={draft.accA}
              onAccountChange={(v) => patchDraft({ accA: v })}
              accountError={fieldErrors.legA}
              availableUsd={availA}
              lowMargin={availA != null && marginUsd != null && availA < marginUsd}
              takerFeePct={accountAObj?.takerFeePct ?? 0}
              maxLeverage={selectedRank?.maxLeverageA}
            />
            <LegPairCard
              title="B 腿"
              exchangeOptions={exchangeOptions}
              exchangeValue={draft.exB}
              onExchangeChange={(v) => patchDraft({ exB: v, accB: "", symbol: "" })}
              availableAccounts={accountsB}
              allAccountsCount={allAccountsB.length}
              accountValue={draft.accB}
              onAccountChange={(v) => patchDraft({ accB: v })}
              accountError={fieldErrors.legB}
              availableUsd={availB}
              lowMargin={availB != null && marginUsd != null && availB < marginUsd}
              takerFeePct={accountBObj?.takerFeePct ?? 0}
              maxLeverage={selectedRank?.maxLeverageB}
            />
          </div>
        )}

        {/* Position Params Card: `手动 | 自动` directly above `选择标的` */}
        <div className={`${SECTION_CARD_CLS} space-y-3`}>
          <div className="flex flex-wrap items-center justify-between gap-2">
            <div className="text-[13px] font-semibold text-ds-text-1">仓位参数</div>
          </div>

          <div className="grid grid-cols-1 gap-3 sm:grid-cols-3 items-end">
            <div className="space-y-1.5">
              <div className="flex items-center justify-between gap-2">
                <label className="block text-xs font-medium text-ds-text-1">选择标的</label>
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
                      leverage: "0",
                      ...(nextMode === "manual"
                        ? { params: { ...draft.params, autoPoolSize: "" } }
                        : {}),
                    });
                  }}
                />
              </div>
              {isAuto ? (
                <div className="h-8 px-3 rounded-ds-sm border border-ds-info/30 bg-ds-info-soft/10 text-ds-info flex items-center text-[13px] font-medium select-none truncate">
                  {instance?.activeSymbol
                    ? `自动选标的 — 当前锁定：${displaySymbol(instance.activeSymbol)}`
                    : "自动选标的"}
                </div>
              ) : (
                <SelectDropdown
                  options={symbolSelectOptions}
                  value={draft.symbol}
                  onChange={(v) => patchDraft({ symbol: v })}
                  searchable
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
              )}
            </div>

            <ReadonlyBadgeField
              label="两腿杠杆"
              unit="x"
              hint={
                isAuto
                  ? "按两所该标的较小最大杠杆自动执行"
                  : "选择标的后自动按双边最大杠杆执行"
              }
              badge={isAuto ? "自动双边最大" : manualLeverageBadge}
              tone="info"
            />

            <EditorField
              label="每腿保证金"
              unit="USD"
              hint="每条腿投入的最大保证金本金"
              value={draft.params.marginPerLegUsd}
              onChange={(v) => setParam("marginPerLegUsd", v)}
              placeholder="默认 10"
              error={fieldErrors.marginPerLegUsd}
            />
          </div>
        </div>

        <div className={`${SECTION_CARD_CLS} space-y-3`}>
          <div className="text-[13px] font-semibold text-ds-text-1">策略参数</div>

          <div className={PARAM_ROW_CLS}>
            <EditorField
              label="最大价差保护"
              unit="bps"
              hint="两所实时价差超过此值拒绝开仓，0 按默认 500"
              value={draft.params.maxPriceDiffBps ?? ""}
              onChange={(v) => setParam("maxPriceDiffBps", v)}
              placeholder="默认 500"
              error={fieldErrors.maxPriceDiffBps}
            />
            {isAuto ? (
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
            ) : (
              <ReadonlyBadgeField
                label="标的池上限"
                unit="个"
                hint="仅自动模式生效，手动模式固定单一标的"
                badge="不可用"
                tone="warn"
              />
            )}
          </div>

          <div className={PARAM_ROW_CLS}>
            <EditorField
              label="上轨门槛"
              unit="bps"
              hint="筛选标的的 90 分位上轨净空间下限，0 按默认 4"
              value={draft.params.autoMinUpperBps ?? ""}
              onChange={(v) => setParam("autoMinUpperBps", v)}
              placeholder="默认 4"
              error={fieldErrors.autoMinUpperBps}
            />
            <EditorField
              label="下轨门槛"
              unit="bps"
              hint="筛选标的的 90 分位下轨净空间下限，0 按默认 4"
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
              placeholder="默认 1"
              error={fieldErrors.persistSec}
            />
          </div>

          <div className={PARAM_ROW_CLS}>
            <EditorField
              label="滑点保护"
              unit="bps"
              hint="双腿 IOC 限价下单允许的最大滑点，0 按默认 15"
              value={draft.params.legSlippageBps ?? ""}
              onChange={(v) => setParam("legSlippageBps", v)}
              placeholder="默认 15"
              error={fieldErrors.legSlippageBps}
            />
            <EditorField
              label="补平滑点"
              unit="bps"
              hint="单腿成交后敞口补平的起始滑点，0 按默认 20"
              value={draft.params.hedgeSlippageBps ?? ""}
              onChange={(v) => setParam("hedgeSlippageBps", v)}
              placeholder="默认 20"
              error={fieldErrors.hedgeSlippageBps}
            />
          </div>

          <div className={PARAM_ROW_CLS}>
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

          <div className={PARAM_ROW_CLS}>
            <EditorField
              label="冷却时间"
              unit="秒"
              hint={
                isAuto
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

          {formWarning && (
            <div className="rounded-ds-sm border border-ds-warn/50 bg-ds-panel-2 px-3 py-2 text-xs text-ds-warn">
              {formWarning}
            </div>
          )}
        </div>
      </div>

      <EditorActionBar
        switches={[
          {
            checked: draft.recordOnly,
            onChange: (v) => patchDraft({ recordOnly: v }),
            label: "演练（只录不下单）",
          },
          {
            checked: draft.enabled,
            onChange: (v) => patchDraft({ enabled: v }),
            label: "保存后启用",
          },
        ]}
        saving={saving}
        onCancel={requestCancel}
        onSave={() => void handleSave()}
        discardAction={pendingDiscard}
        onDismissDiscard={() => setPendingDiscard(null)}
        onConfirmDiscard={() => {
          const action = pendingDiscard;
          setPendingDiscard(null);
          if (action === "analyze" && instance && onAnalyze) onAnalyze(instance);
          else onCancel();
        }}
      />
    </div>
  );
}
