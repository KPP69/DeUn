import { useEffect, useMemo, useState } from "react";
import { SegmentedControl, SelectDropdown } from "../../ui";
import { fmtBps } from "../../../lib/format";
import { displaySymbol } from "../../../lib/symbol";
import type { SpreadParams } from "../../../lib/types";
import { useStrategyUiStore } from "../../../store/useStrategyUiStore";
import {
  EditorField,
  ParamFieldGrid,
  ReadonlyBadgeField,
  SECTION_CARD_CLS,
  StrategyEditorShell,
  resolveStrategyEditTarget,
  strategyTargetId,
  useLegPairState,
  useStrategyEditorGuards,
  type ParamFieldSpec,
  type StrategyEditorProps,
} from "../shared/EditorPrimitives";

type SpreadKey = keyof SpreadParams;

const BUILD_SPREAD_ROWS = (isAuto: boolean): ParamFieldSpec<SpreadKey>[][] => [
  [
    { key: "maxPriceDiffBps", label: "最大价差保护", hint: "两所实时价差超过此值拒绝开仓，0 按默认 500（上限 10000）", placeholder: "默认 500", unit: "bps" },
    isAuto
      ? { key: "autoPoolSize", label: "标的池上限", hint: "最多同时监控录制的共同标的数，0 为 200", placeholder: "默认 200", unit: "个", integerOnly: true }
      : { kind: "badge", id: "autoPoolSize", label: "标的池上限", unit: "个", hint: "仅自动模式生效，手动模式固定单一标的", badge: "不可用", tone: "warn" },
  ],
  [
    { key: "autoMinUpperBps", label: "上轨门槛", hint: "筛选标的的 90 分位上轨净空间下限，0 为自适应", placeholder: "默认 0", unit: "bps" },
    { key: "autoMinLowerBps", label: "下轨门槛", hint: "筛选标的的 90 分位下轨净空间下限，0 为自适应", placeholder: "默认 0", unit: "bps" },
    { kind: "badge", id: "bands", label: "轨线与中线", hint: "按近 24h 录制数据自动标定中线与上下轨", badge: "24h 自动标定", tone: "info" },
    { key: "persistSec", label: "持续秒数", hint: "信号连续满足该时长才下单防毛刺，0 为不等待", placeholder: "默认 1", unit: "秒" },
  ],
  [
    { key: "legSlippageBps", label: "滑点保护", hint: "双腿 IOC 限价下单允许的最大滑点，0 为自动保护（上限 1000）", placeholder: "默认 0", unit: "bps" },
    { key: "hedgeSlippageBps", label: "补平滑点", hint: "单腿成交后敞口补平的起始滑点，0 按默认 20（上限 1000）", placeholder: "默认 20", unit: "bps" },
  ],
  [
    { key: "takeFraction", label: "吃深度比例", hint: "按盘口可用深度比例拆单，大于 0 不超过 1", placeholder: "默认 0.5" },
    { key: "orderSliceFrac", label: "单笔比例", hint: "单笔开仓占总仓上限比例，大于 0 不超 1", placeholder: "默认 0.5" },
    { key: "inventoryScaleBps", label: "加仓步进", hint: "每加仓一份多抬的门槛，0 为不抬高", placeholder: "默认 5", unit: "bps" },
    { key: "inventoryFloorFrac", label: "偏移起点", hint: "持仓超该比例起抬门槛，0 全程 1 关", placeholder: "默认 0" },
  ],
  [
    {
      key: "cooldownSec",
      label: "冷却时间",
      hint: isAuto ? "标的连 3 次未成交或补平后冷却，0 关闭（上限 3600）" : "连 3 次未成交或补平后冷却，0 关闭（上限 3600）",
      placeholder: "默认 10",
      unit: "秒",
    },
    { key: "maxConsecutiveFailures", label: "连续失败停用", hint: "连续下单失败达此次数自动停用，0 为关闭", placeholder: "默认 3", unit: "次", integerOnly: true },
  ],
];

/**
 * Independent editor for the mean-reversion spread (`spread`) strategy.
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
  const editingId = useStrategyUiStore((s) => s.editingId);
  const draft = useStrategyUiStore((s) => s.draft);
  const initialDraftSnap = useStrategyUiStore((s) => s.initialDraftSnap);
  const patchDraft = useStrategyUiStore((s) => s.patchDraft);
  const setParam = useStrategyUiStore((s) => s.setParam);

  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);
  const [pendingDiscard, setPendingDiscard] = useState<"cancel" | "analyze" | null>(null);
  const isDirty = useMemo(() => JSON.stringify(draft) !== initialDraftSnap, [draft, initialDraftSnap]);

  const editTarget = resolveStrategyEditTarget(editingId);
  const isEdit = editTarget.kind === "edit";
  const isAuto = draft.mode === "auto";
  const isPairScoped = draft.pairId != null;

  useEffect(() => {
    if (draft.mode !== "manual" || !draft.exA || !draft.exB) return;
    void loadRankedSymbols(draft.exA, draft.exB, "spread");
  }, [draft.mode, draft.exA, draft.exB, loadRankedSymbols]);

  const selectedRank = useMemo(
    () => rankedSymbols?.find((r) => r.baseSymbol === draft.symbol) ?? null,
    [rankedSymbols, draft.symbol],
  );
  const symbolSelectOptions = useMemo(() => {
    const opts = (rankedSymbols ?? []).map((r) => ({
      value: r.baseSymbol,
      label: `${r.baseSymbol} · 价差 ${fmtBps(Math.abs(r.spreadBps))}${r.maxLeverage != null ? ` · 最大 ${r.maxLeverage}x` : ""}`,
    }));
    if (isEdit && draft.symbol && !opts.some((o) => o.value === draft.symbol)) {
      opts.unshift({ value: draft.symbol, label: `${draft.symbol}（当前已配置）` });
    }
    return opts;
  }, [rankedSymbols, isEdit, draft.symbol]);
  const clearFieldError = (...keys: string[]) =>
    setFieldErrors((prev) => {
      if (!keys.some((k) => k in prev)) return prev;
      const next = { ...prev };
      for (const k of keys) delete next[k];
      return next;
    });
  const paramRows = useMemo(() => BUILD_SPREAD_ROWS(isAuto), [isAuto]);

  const handleSave = async () => {
    if (saving) return;
    setFieldErrors({});
    setFormWarning(null);
    const params: Record<SpreadKey, string> = { ...draft.params, leverageA: "0", leverageB: "0" };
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
      if (mapped.leverageA || mapped.leverageB) mapped.leverage = mapped.leverageA ?? mapped.leverageB;
      setFieldErrors(mapped);
      scrollToFirstInvalid();
      return;
    }
    if (out.warning) {
      setFormWarning(out.warning);
      useStrategyUiStore.setState({ initialDraftSnap: JSON.stringify(draft) });
      if (editTarget.kind === "create" && out.savedId) useStrategyUiStore.setState({ editingId: out.savedId });
    } else {
      onSaved();
    }
  };

  const { formBodyRef, usedAccountIds, scrollToFirstInvalid, requestCancel } = useStrategyEditorGuards({
    instances,
    editingId: strategyTargetId(editTarget),
    saving,
    isDirty,
    onCancel,
    onDiscardPrompt: () => setPendingDiscard("cancel"),
    onSave: handleSave,
    registerBack,
  });
  const legState = useLegPairState({
    exA: draft.exA, exB: draft.exB, accA: draft.accA, accB: draft.accB,
    accounts, usedAccountIds, tradable, names,
  });

  const parsedMargin = Number(draft.params.marginPerLegUsd);
  const marginUsd = Number.isFinite(parsedMargin) && parsedMargin > 0 ? parsedMargin : null;
  const manualLeverageBadge =
    selectedRank?.maxLeverage != null
      ? `${selectedRank.maxLeverage}x（自动双边最大）`
      : draft.symbol ? "自动双边最大" : "选择标的后自动匹配";

  return (
    <StrategyEditorShell
      title="价差均值回归"
      exA={draft.exA} exB={draft.exB} accA={draft.accA} accB={draft.accB}
      legState={legState}
      isPairScoped={isPairScoped}
      isEdit={isEdit}
      instance={instance}
      onAnalyze={onAnalyze}
      analyzing={analyzing}
      analyzeDisabled={
        instance?.mode === "auto"
          ? !instance.legA.exchangeId || !instance.legB.exchangeId
          : !instance?.legA.symbol || !instance?.legB.symbol
      }
      isDirty={isDirty}
      onPromptAnalyze={() => setPendingDiscard("analyze")}
      formBodyRef={formBodyRef}
      requiredMarginUsd={marginUsd}
      maxLeverageA={selectedRank?.maxLeverageA}
      maxLeverageB={selectedRank?.maxLeverageB}
      onExchangeAChange={(v) => { clearFieldError("legA", "symbol"); patchDraft({ exA: v, accA: "", symbol: "" }); }}
      onAccountAChange={(v) => { clearFieldError("legA", "legB"); patchDraft({ accA: v }); }}
      onExchangeBChange={(v) => { clearFieldError("legB", "symbol"); patchDraft({ exB: v, accB: "", symbol: "" }); }}
      onAccountBChange={(v) => { clearFieldError("legA", "legB"); patchDraft({ accB: v }); }}
      accountAError={fieldErrors.legA}
      accountBError={fieldErrors.legB}
      switches={[
        { checked: draft.recordOnly, onChange: (v) => patchDraft({ recordOnly: v }), label: "演练（只录不下单）" },
        { checked: draft.enabled, onChange: (v) => patchDraft({ enabled: v }), label: "保存后启用" },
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
    >
      <div className={`${SECTION_CARD_CLS} space-y-3`}>
        <div className="text-[13px] font-semibold text-ds-text-1">仓位参数</div>
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-3 items-end">
          <div className="space-y-1.5">
            <div className="flex items-center justify-between gap-2">
              <label className="block text-xs font-medium text-ds-text-1">选择标的</label>
              <SegmentedControl
                ariaLabel="选标的模式"
                options={[{ value: "manual", label: "手动" }, { value: "auto", label: "自动" }]}
                value={draft.mode}
                onChange={(v) => {
                  const nextMode = v as "manual" | "auto";
                  patchDraft({
                    mode: nextMode,
                    leverage: "0",
                    ...(nextMode === "manual" ? { params: { ...draft.params, autoPoolSize: "" } } : {}),
                  });
                }}
              />
            </div>
            {isAuto ? (
              <div className="h-8 px-3 rounded-ds-sm border border-ds-info/30 bg-ds-info-soft/10 text-ds-info flex items-center text-[13px] font-medium select-none truncate">
                {instance?.activeSymbol ? `自动选标的 — 当前锁定：${displaySymbol(instance.activeSymbol)}` : "自动选标的"}
              </div>
            ) : (
              <SelectDropdown
                options={symbolSelectOptions}
                value={draft.symbol}
                onChange={(v) => { clearFieldError("symbol"); patchDraft({ symbol: v }); }}
                searchable
                disabled={symbolsLoading || symbolSelectOptions.length === 0}
                placeholder={
                  symbolsLoading ? "正在加载共同标的…" : symbolSelectOptions.length === 0 ? "两所无共同标的" : "请选择共同标的（按价差排序）"
                }
                error={fieldErrors.symbol}
              />
            )}
          </div>
          <ReadonlyBadgeField
            label="两腿杠杆"
            unit="x"
            hint={isAuto ? "按两所该标的较小最大杠杆自动执行" : "选择标的后自动按双边最大杠杆执行"}
            badge={isAuto ? "自动双边最大" : manualLeverageBadge}
            tone="info"
          />
          <EditorField
            label="每腿保证金"
            unit="USD"
            hint="每条腿投入的最大保证金本金"
            value={draft.params.marginPerLegUsd ?? ""}
            onChange={(v) => { clearFieldError("marginPerLegUsd"); setParam("marginPerLegUsd", v); }}
            placeholder="默认 10"
            error={fieldErrors.marginPerLegUsd}
          />
        </div>
      </div>

      <div className={`${SECTION_CARD_CLS} space-y-3`}>
        <div className="text-[13px] font-semibold text-ds-text-1">策略参数</div>
        {paramRows.map((row, idx) => (
          <ParamFieldGrid
            key={idx}
            fields={row}
            values={draft.params}
            errors={fieldErrors}
            onChange={(key, value) => {
              clearFieldError(key);
              setParam(key, value);
            }}
          />
        ))}
        {formWarning && (
          <div className="rounded-ds-sm border border-ds-warn/50 bg-ds-panel-2 px-3 py-2 text-xs text-ds-warn">
            {formWarning}
          </div>
        )}
      </div>
    </StrategyEditorShell>
  );
}
