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
  PARAM_ROW_CLS,
  ReadonlyBadgeField,
  SECTION_CARD_CLS,
  StrategyEditorShell,
  resolveStrategyEditTarget,
  strategyTargetId,
  useLegPairState,
  useStrategyEditorGuards,
} from "../shared/EditorPrimitives";

const MAKER_LEG_OPTIONS: { value: MakerLegMode; label: string }[] = [
  { value: "AutoLowFee", label: "自动低费腿" },
  { value: "LegA", label: "固定 A 腿 Maker" },
  { value: "LegB", label: "固定 B 腿 Maker" },
  { value: "BothMaker", label: "双腿 Maker（条件）" },
  { value: "None", label: "双腿吃单 IOC" },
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

  const isDirty = useMemo(
    () => JSON.stringify(rotDraft) !== initialSnap,
    [rotDraft, initialSnap],
  );
  const editTarget = resolveStrategyEditTarget(editingId);
  const isEdit = editTarget.kind === "edit";
  const isPairScoped = rotDraft.pairId != null;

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
      if (editTarget.kind === "create" && res.savedId) {
        useStrategyUiStore.setState({ editingId: res.savedId });
      }
      return;
    }
    onSaved();
  };

  const { formBodyRef, usedAccountIds, scrollToFirstInvalid, requestCancel } =
    useStrategyEditorGuards({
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
    exA: rotDraft.exA,
    exB: rotDraft.exB,
    accA: rotDraft.accA,
    accB: rotDraft.accB,
    accounts,
    usedAccountIds,
    tradable,
    names,
  });

  const PRE_OPEN_MARGIN_BUFFER = 1.05;
  const parsedMargin = Number(rotDraft.params.marginPerLegUsd);
  const marginUsd = Number.isFinite(parsedMargin) && parsedMargin > 0 ? parsedMargin : null;
  const requiredMarginUsd = marginUsd != null ? marginUsd * PRE_OPEN_MARGIN_BUFFER : null;

  const numField = (
    k: RotationNumericParamKey,
    label: string,
    hint: string,
    unit?: string,
    integerOnly?: boolean,
  ) => (
    <EditorField
      label={label}
      unit={unit}
      hint={hint}
      value={rotDraft.params[k] ?? ""}
      onChange={(v) => {
        setRotParam(k, v);
        if (errors[k]) {
          setErrors((prev) => {
            const next = { ...prev };
            delete next[k];
            return next;
          });
        }
      }}
      placeholder={`默认 ${DEFAULT_ROTATION_PARAMS[k]}`}
      integerOnly={integerOnly}
      error={errors[k]}
    />
  );

  const lockedBadge = instance?.activeSymbol
    ? `自动选标的 — 当前锁定：${displaySymbol(instance.activeSymbol)}`
    : "自动选标的";

  return (
    <StrategyEditorShell
      title="费率对冲轮换"
      exA={rotDraft.exA}
      exB={rotDraft.exB}
      accA={rotDraft.accA}
      accB={rotDraft.accB}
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
      onExchangeAChange={(v) => patchRot({ exA: v, accA: "" })}
      onAccountAChange={(v) => patchRot({ accA: v })}
      onExchangeBChange={(v) => patchRot({ exB: v, accB: "" })}
      onAccountBChange={(v) => patchRot({ accB: v })}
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
          <ReadonlyBadgeField
            label="选择标的"
            hint="自动扫描两所共同标的并择优轮换"
            badge={lockedBadge}
            tone="info"
          />
          <ReadonlyBadgeField
            label="两腿杠杆"
            unit="x"
            hint="按开仓走廊自动测算安全杠杆"
            badge="自动安全杠杆"
            tone="info"
          />
          {numField("marginPerLegUsd", "每腿保证金", "每条腿投入的最大保证金本金", "USD")}
        </div>
      </div>

      <div className={`${SECTION_CARD_CLS} space-y-3`}>
        <div className="text-[13px] font-semibold text-ds-text-1">策略参数</div>

        <div className={PARAM_ROW_CLS}>
          {numField("autoPoolSize", "标的池上限", "参与费率排序的共同标的数量上限", "个", true)}
          {numField("minAprPct", "净年化门槛", "扣减轮换手续费后的最低开仓年化", "%")}
        </div>

        <div className={PARAM_ROW_CLS}>
          {numField("entryEdgeBps", "开仓基差优势", "开仓需相对基差中线占优的最低点数", "bps")}
          {numField("exitEdgeBps", "平仓基差优势", "常规平仓需相对基差中线占优的点数", "bps")}
          {numField("timingTimeoutMin", "择时超时", "等待基差优势超过此时长后直接执行", "分钟")}
          {numField("basisWindowHours", "基差均值窗口", "计算开平仓基差中线的滚动窗口", "小时")}
        </div>

        <div className={PARAM_ROW_CLS}>
          <div className="flex flex-col justify-between">
            <div>
              <label className="block text-xs font-medium text-ds-text-1">Maker 挂单腿</label>
              <p className="text-xs leading-snug text-ds-text-3 mt-0.5 mb-1">
                优先以 Post-Only 挂单执行的一侧
              </p>
            </div>
            <SelectDropdown
              options={MAKER_LEG_OPTIONS}
              value={rotDraft.makerLegMode}
              onChange={(v) => patchRot({ makerLegMode: v as MakerLegMode })}
            />
          </div>
          {numField("orderSlippageBps", "吃单滑点上限", "IOC 吃单允许的最大价格偏移上限", "bps")}
          {numField("tpBufferBps", "浮盈止盈缓冲", "浮盈止盈额外覆盖的滑点与成本缓冲", "bps")}
          {numField("takeProfitMinUsd", "止盈最低净赚", "净浮盈达到此金额触发提前止盈，0 关闭", "USD")}
        </div>

        <div className={PARAM_ROW_CLS}>
          {numField("minCorridorPct", "开仓走廊下限", "双腿强平距离下限，用于反推安全杠杆", "%")}
          {numField("protectLiqBufferPct", "防强平缓冲", "保护止损单距强平价向内预留的缓冲", "%")}
          {numField("cooldownSeconds", "轮换冷却", "平仓或修复结束后进入下轮扫描间隔", "秒")}
        </div>

        {formWarning && (
          <div className="rounded-ds-sm border border-ds-warn/50 bg-ds-panel-2 px-3 py-2 text-xs text-ds-warn">
            {formWarning}
          </div>
        )}
      </div>
    </StrategyEditorShell>
  );
}
