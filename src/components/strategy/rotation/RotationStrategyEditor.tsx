import { useMemo, useState } from "react";
import { SelectDropdown } from "../../ui";
import { displaySymbol } from "../../../lib/symbol";
import { DEFAULT_ROTATION_PARAMS } from "../../../lib/types";
import type {
  AccountView,
  MakerLegMode,
  RotationFormValues,
  RotationNumericParamKey,
  SaveOutcome,
  StrategyView,
  VenueSchema,
} from "../../../lib/types";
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
} from "../shared/EditorPrimitives";

const MAKER_LEG_OPTIONS: { value: MakerLegMode; label: string }[] = [
  { value: "AutoLowFee", label: "自动低费腿" },
  { value: "LegA", label: "固定 A 腿 Maker" },
  { value: "LegB", label: "固定 B 腿 Maker" },
  { value: "BothMaker", label: "双腿 Maker（条件）" },
  { value: "None", label: "双腿吃单 IOC" },
];

const ROTATION_ROWS: ParamFieldSpec<RotationNumericParamKey>[][] = [
  [
    { key: "autoPoolSize", label: "标的池上限", hint: "参与费率排序的共同标的数量上限", unit: "个", integerOnly: true },
    { key: "minAprPct", label: "净年化门槛", hint: "扣减轮换手续费后的最低开仓年化", unit: "%" },
    { key: "minCorridorPct", label: "开仓走廊下限", hint: "双腿强平距离下限，用于反推安全杠杆", unit: "%" },
    { key: "protectLiqBufferPct", label: "防强平缓冲", hint: "保护止损单距强平价向内预留的缓冲", unit: "%" },
  ],
  [
    { key: "entryEdgeBps", label: "开仓基差优势", hint: "开仓需相对基差中线占优的最低点数", unit: "bps" },
    { key: "exitEdgeBps", label: "平仓基差优势", hint: "常规平仓需相对基差中线占优的点数", unit: "bps" },
    { key: "timingTimeoutMin", label: "择时超时", hint: "等待基差优势超过此时长后直接执行", unit: "分钟" },
    { key: "basisWindowHours", label: "基差均值窗口", hint: "计算开平仓基差中线的滚动窗口", unit: "小时" },
  ],
  [
    { key: "orderSlippageBps", label: "吃单滑点上限", hint: "IOC 吃单允许的最大价格偏移上限", unit: "bps" },
    { key: "tpBufferBps", label: "浮盈止盈缓冲", hint: "浮盈止盈额外覆盖的滑点与成本缓冲", unit: "bps" },
    { key: "takeProfitMinUsd", label: "止盈最低净赚", hint: "净浮盈达到此金额触发提前止盈，0 关闭", unit: "USD" },
  ],
  [
    { key: "cooldownSeconds", label: "轮换冷却", hint: "平仓或修复结束后进入下轮扫描间隔", unit: "秒" },
  ],
];

type RotationStrategyEditorProps = {
  instance: StrategyView | null;
  instances?: StrategyView[];
  onSaved: () => void;
  onCancel: () => void;
  registerBack?: (fn: (() => void) | null) => void;
  onAnalyze?: (v: StrategyView) => void;
  analyzing?: boolean;
  tradable: VenueSchema[];
  names: Record<string, string>;
  accounts: AccountView[];
  saveRotation: (form: RotationFormValues) => Promise<SaveOutcome>;
  saving: boolean;
};

export default function RotationStrategyEditor({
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
  saveRotation,
  saving,
}: RotationStrategyEditorProps) {
  const editingId = useStrategyUiStore((x) => x.editingId);
  const rotDraft = useStrategyUiStore((x) => x.rotationDraft);
  const initialSnap = useStrategyUiStore((x) => x.initialRotationSnap);
  const patchRot = useStrategyUiStore((x) => x.patchRotationDraft);
  const setRotParam = useStrategyUiStore((x) => x.setRotationParam);

  const [errors, setErrors] = useState<Record<string, string>>({});
  const [formWarning, setFormWarning] = useState<string | null>(null);
  const [confirmDiscard, setConfirmDiscard] = useState<"cancel" | "analyze" | null>(null);

  const isDirty = useMemo(() => JSON.stringify(rotDraft) !== initialSnap, [rotDraft, initialSnap]);
  const editTarget = resolveStrategyEditTarget(editingId);
  const isEdit = editTarget.kind === "edit";
  const isPairScoped = rotDraft.pairId != null;

  const handleParamChange = (k: RotationNumericParamKey, v: string) => {
    setRotParam(k, v);
    if (errors[k]) {
      setErrors((prev) => {
        const next = { ...prev };
        delete next[k];
        return next;
      });
    }
  };

  const handleSubmit = async () => {
    if (saving) return;
    setFormWarning(null);
    const res = await saveRotation({
      id: strategyTargetId(editTarget),
      pairId: rotDraft.pairId,
      legA: { exchangeId: rotDraft.exA, accountId: rotDraft.accA, symbol: "" },
      legB: { exchangeId: rotDraft.exB, accountId: rotDraft.accB, symbol: "" },
      params: rotDraft.params,
      makerLegMode: rotDraft.makerLegMode,
      protectOrders: rotDraft.protectOrders,
      enabled: rotDraft.enabled,
      recordOnly: rotDraft.recordOnly,
    });
    if (!res) return;
    if (!res.ok) {
      setErrors(res.errors);
      scrollToFirstInvalid();
      return;
    }
    setErrors({});
    if (res.warning) {
      setFormWarning(res.warning);
      useStrategyUiStore.setState({ initialRotationSnap: JSON.stringify(rotDraft) });
      if (editTarget.kind === "create" && res.savedId) useStrategyUiStore.setState({ editingId: res.savedId });
      return;
    }
    onSaved();
  };

  const { formBodyRef, usedAccountIds, scrollToFirstInvalid, requestCancel } = useStrategyEditorGuards({
    instances,
    editingId: strategyTargetId(editTarget),
    saving,
    isDirty,
    onCancel,
    onDiscardPrompt: () => setConfirmDiscard("cancel"),
    onSave: handleSubmit,
    registerBack,
  });
  const legState = useLegPairState({
    exA: rotDraft.exA, exB: rotDraft.exB, accA: rotDraft.accA, accB: rotDraft.accB,
    accounts, usedAccountIds, tradable, names,
  });

  const supportsPostOnly = (exId: string) => {
    if (!exId) return true;
    const schema = tradable.find((t) => t.id === exId);
    return schema ? schema.capabilities.postOnlyOrders : true;
  };
  const aSupportsPostOnly = supportsPostOnly(rotDraft.exA);
  const bSupportsPostOnly = supportsPostOnly(rotDraft.exB);
  const makerLegUnsupportedReason = (mode: MakerLegMode, aOk: boolean, bOk: boolean, exA: string, exB: string): string | null => {
    if (mode === "LegA" && !aOk) return `${names[exA] ?? exA} 不支持 Post-Only 挂单`;
    if (mode === "LegB" && !bOk) return `${names[exB] ?? exB} 不支持 Post-Only 挂单`;
    if (mode === "BothMaker" && (!aOk || !bOk)) {
      const missing = [!aOk ? (names[exA] ?? exA) : null, !bOk ? (names[exB] ?? exB) : null].filter(Boolean).join(" / ");
      return `${missing} 不支持 Post-Only 挂单`;
    }
    return null;
  };
  const makerLegOptions = useMemo(
    () =>
      MAKER_LEG_OPTIONS.map((opt) => {
        const reason = makerLegUnsupportedReason(opt.value, aSupportsPostOnly, bSupportsPostOnly, rotDraft.exA, rotDraft.exB);
        return reason ? { ...opt, disabled: true, title: reason } : opt;
      }),
    [aSupportsPostOnly, bSupportsPostOnly, rotDraft.exA, rotDraft.exB, names],
  );
  const legacyMakerWarning = makerLegUnsupportedReason(
    rotDraft.makerLegMode,
    aSupportsPostOnly,
    bSupportsPostOnly,
    rotDraft.exA,
    rotDraft.exB,
  );

  const parsedMargin = Number(rotDraft.params.marginPerLegUsd);
  const requiredMarginUsd = Number.isFinite(parsedMargin) && parsedMargin > 0 ? parsedMargin * 1.05 : null;
  const lockedBadge = instance?.activeSymbol ? `自动选标的 — 当前锁定：${displaySymbol(instance.activeSymbol)}` : "自动选标的";
  const defaultPh = (k: RotationNumericParamKey) => `默认 ${DEFAULT_ROTATION_PARAMS[k]}`;

  const row3WithMaker: ParamFieldSpec<RotationNumericParamKey>[] = [
    {
      kind: "custom",
      id: "makerLegMode",
      node: (
        <div className="h-full flex flex-col justify-between">
          <div>
            <label className="block text-xs font-medium text-ds-text-1">Maker 挂单腿</label>
            <p className="text-xs leading-snug text-ds-text-3 mt-0.5 mb-1">优先以 Post-Only 挂单执行的一侧</p>
            {legacyMakerWarning && (
              <span className="mb-1 block text-xs text-ds-warn">
                当前配置「{legacyMakerWarning}」，建议改选「自动低费腿」或「双腿吃单 IOC」
              </span>
            )}
          </div>
          <SelectDropdown
            options={makerLegOptions}
            value={rotDraft.makerLegMode}
            onChange={(v) => patchRot({ makerLegMode: v as MakerLegMode })}
          />
        </div>
      ),
    },
    ...ROTATION_ROWS[2],
  ];
  const allRows = [ROTATION_ROWS[0], ROTATION_ROWS[1], row3WithMaker, ROTATION_ROWS[3]];

  return (
    <StrategyEditorShell
      title="费率对冲轮换"
      exA={rotDraft.exA} exB={rotDraft.exB} accA={rotDraft.accA} accB={rotDraft.accB}
      legState={legState}
      isPairScoped={isPairScoped}
      isEdit={isEdit}
      instance={instance}
      onAnalyze={onAnalyze}
      analyzing={analyzing}
      analyzeDisabled={!instance?.legA.exchangeId || !instance?.legB.exchangeId}
      isDirty={isDirty}
      onPromptAnalyze={() => setConfirmDiscard("analyze")}
      formBodyRef={formBodyRef}
      requiredMarginUsd={requiredMarginUsd}
      onExchangeAChange={(v) => {
        const nextAOk = supportsPostOnly(v);
        const invalid = makerLegUnsupportedReason(rotDraft.makerLegMode, nextAOk, bSupportsPostOnly, v, rotDraft.exB) != null;
        patchRot({ exA: v, accA: "", ...(invalid ? { makerLegMode: "AutoLowFee" } : {}) });
        setErrors((e) => {
          if (!e.accA && !e.legA) return e;
          const next = { ...e };
          delete next.accA;
          delete next.legA;
          return next;
        });
      }}
      onAccountAChange={(v) => {
        patchRot({ accA: v });
        setErrors((e) => {
          if (!e.accA && !e.legA) return e;
          const next = { ...e };
          delete next.accA;
          delete next.legA;
          return next;
        });
      }}
      onExchangeBChange={(v) => {
        const nextBOk = supportsPostOnly(v);
        const invalid = makerLegUnsupportedReason(rotDraft.makerLegMode, aSupportsPostOnly, nextBOk, rotDraft.exA, v) != null;
        patchRot({ exB: v, accB: "", ...(invalid ? { makerLegMode: "AutoLowFee" } : {}) });
        setErrors((e) => {
          if (!e.accB && !e.legB) return e;
          const next = { ...e };
          delete next.accB;
          delete next.legB;
          return next;
        });
      }}
      onAccountBChange={(v) => {
        patchRot({ accB: v });
        setErrors((e) => {
          if (!e.accB && !e.legB) return e;
          const next = { ...e };
          delete next.accB;
          delete next.legB;
          return next;
        });
      }}
      accountAError={errors.accA ?? errors.legA}
      accountBError={errors.accB ?? errors.legB}
      switches={[
        { checked: rotDraft.protectOrders, onChange: (v) => patchRot({ protectOrders: v }), label: "保护性 TP/SL" },
        { checked: rotDraft.recordOnly, onChange: (v) => patchRot({ recordOnly: v }), label: "演练（只录不下单）" },
        { checked: rotDraft.enabled, onChange: (v) => patchRot({ enabled: v }), label: "保存后启用" },
      ]}
      saving={saving}
      onCancel={requestCancel}
      onSave={() => void handleSubmit()}
      discardAction={confirmDiscard}
      onDismissDiscard={() => setConfirmDiscard(null)}
      onConfirmDiscard={() => {
        const mode = confirmDiscard;
        setConfirmDiscard(null);
        if (mode === "analyze" && instance && onAnalyze) onAnalyze(instance);
        else onCancel();
      }}
    >
      <div className={`${SECTION_CARD_CLS} space-y-3`}>
        <div className="text-[13px] font-semibold text-ds-text-1">仓位参数</div>
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
          <ReadonlyBadgeField label="选择标的" hint="自动扫描两所共同标的并择优轮换" badge={lockedBadge} tone="info" />
          <ReadonlyBadgeField label="两腿杠杆" unit="x" hint="按开仓走廊自动测算安全杠杆" badge="自动安全杠杆" tone="info" />
          <EditorField
            label="每腿保证金"
            unit="USD"
            hint="每条腿投入的最大保证金本金"
            value={rotDraft.params.marginPerLegUsd ?? ""}
            onChange={(v) => handleParamChange("marginPerLegUsd", v)}
            placeholder={defaultPh("marginPerLegUsd")}
            error={errors.marginPerLegUsd}
          />
        </div>
      </div>

      <div className={`${SECTION_CARD_CLS} space-y-3`}>
        <div className="text-[13px] font-semibold text-ds-text-1">策略参数</div>
        {allRows.map((row, idx) => (
          <ParamFieldGrid
            key={idx}
            fields={row}
            values={rotDraft.params}
            errors={errors}
            onChange={handleParamChange}
            defaultPlaceholder={defaultPh}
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
