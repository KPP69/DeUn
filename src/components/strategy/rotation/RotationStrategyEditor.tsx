import { useMemo, useState } from "react";
import { Badge, Button, SelectDropdown } from "../../ui";
import { fmtUsd } from "../../../lib/format";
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
} from "../shared/EditorPrimitives";

const MAKER_LEG_OPTIONS: { value: MakerLegMode; label: string }[] = [
  { value: "AutoLowFee", label: "自动低费腿" },
  { value: "LegA", label: "固定 A 腿 Maker" },
  { value: "LegB", label: "固定 B 腿 Maker" },
  { value: "BothMaker", label: "双腿 Maker（条件）" },
  { value: "None", label: "双腿吃单 IOC" },
];

function fmtFeePair(makerPct?: number, takerPct?: number): string {
  if (makerPct == null || takerPct == null) return "—";
  const m = (makerPct * 100).toFixed(1).replace(/\.0$/, "");
  const t = (takerPct * 100).toFixed(1).replace(/\.0$/, "");
  return `${m}/${t} bps`;
}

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
  const live = useLiveStore((s) => s.live);
  const editingId = useStrategyUiStore((x) => x.editingId);
  const rotDraft = useStrategyUiStore((x) => x.rotationDraft);
  const initialSnap = useStrategyUiStore((x) => x.initialRotationSnap);
  const patchRot = useStrategyUiStore((x) => x.patchRotationDraft);
  const setRotParam = useStrategyUiStore((x) => x.setRotationParam);

  const [errors, setErrors] = useState<Record<string, string>>({});
  const [confirmDiscard, setConfirmDiscard] = useState<"cancel" | "analyze" | null>(null);

  const isDirty = useMemo(
    () => JSON.stringify(rotDraft) !== initialSnap,
    [rotDraft, initialSnap],
  );
  const editTarget = resolveStrategyEditTarget(editingId);
  const isEdit = editTarget.kind === "edit";
  const isPairScoped = rotDraft.pairId != null;

  const exchangeOptions = useMemo(
    () => tradable.map((v) => ({ value: v.id, label: names[v.id] ?? v.name })),
    [tradable, names],
  );

  const handleSubmit = async () => {
    if (saving) return;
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

  const allAccountsA = accounts.filter((a) => a.exchangeId === rotDraft.exA);
  const allAccountsB = accounts.filter((a) => a.exchangeId === rotDraft.exB);
  const accountsA = allAccountsA.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== rotDraft.accB) || a.id === rotDraft.accA,
  );
  const accountsB = allAccountsB.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== rotDraft.accA) || a.id === rotDraft.accB,
  );
  const accountAObj = accounts.find((a) => a.id === rotDraft.accA) ?? null;
  const accountBObj = accounts.find((a) => a.id === rotDraft.accB) ?? null;
  const availA = rotDraft.accA ? live[rotDraft.accA]?.availableUsd : undefined;
  const availB = rotDraft.accB ? live[rotDraft.accB]?.availableUsd : undefined;
  const PRE_OPEN_MARGIN_BUFFER = 1.05;
  const parsedMargin = Number(rotDraft.params.marginPerLegUsd);
  const marginUsd = Number.isFinite(parsedMargin) && parsedMargin > 0 ? parsedMargin : null;
  const requiredMarginUsd =
    marginUsd != null ? marginUsd * PRE_OPEN_MARGIN_BUFFER : null;

  const exAName = names[rotDraft.exA] ?? rotDraft.exA;
  const exBName = names[rotDraft.exB] ?? rotDraft.exB;

  const p = (k: RotationNumericParamKey) => rotDraft.params[k] ?? "";
  const setP = (k: RotationNumericParamKey) => (v: string) => {
    setRotParam(k, v);
    if (errors[k]) {
      setErrors((prev) => {
        const next = { ...prev };
        delete next[k];
        return next;
      });
    }
  };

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
      value={p(k)}
      onChange={setP(k)}
      placeholder={`默认 ${DEFAULT_ROTATION_PARAMS[k]}`}
      integerOnly={integerOnly}
      error={errors[k]}
    />
  );

  const lockedBadge = instance?.activeSymbol
    ? `自动选标的 — 当前锁定：${displaySymbol(instance.activeSymbol)}`
    : "自动选标的";

  return (
    <div className="max-h-full flex flex-col overflow-hidden rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card">
      <div className="shrink-0 min-h-[55px] flex flex-wrap items-center justify-between gap-2 px-4 py-3 border-b border-ds-line">
        <div className="flex items-center gap-2.5">
          <div className="text-base font-semibold text-ds-text-1">费率对冲轮换</div>
          {rotDraft.exA && rotDraft.exB && (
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
            disabled={!instance.legA.exchangeId || !instance.legB.exchangeId}
            onClick={() => (isDirty ? setConfirmDiscard("analyze") : onAnalyze(instance))}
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
                  {accountAObj?.label ?? rotDraft.accA}
                </span>
              </div>
              <div className="num flex items-center gap-2.5 shrink-0 text-ds-text-3">
                <span
                  className={
                    availA != null && requiredMarginUsd != null && availA < requiredMarginUsd
                      ? "text-ds-warn font-medium"
                      : "text-ds-text-1"
                  }
                >
                  {availA != null ? fmtUsd(availA) : "—"}
                </span>
                <span>{fmtFeePair(accountAObj?.makerFeePct, accountAObj?.takerFeePct)}</span>
              </div>
            </div>
            <div className="flex items-center justify-between gap-3 text-xs min-w-0 sm:border-l sm:border-ds-line/70 sm:pl-3">
              <div className="truncate">
                <span className="text-ds-text-3 mr-1.5">B 腿</span>
                <span className="font-semibold text-ds-text-1">{exBName}</span>
                <span className="text-ds-text-2 ml-1.5">
                  {accountBObj?.label ?? rotDraft.accB}
                </span>
              </div>
              <div className="num flex items-center gap-2.5 shrink-0 text-ds-text-3">
                <span
                  className={
                    availB != null && requiredMarginUsd != null && availB < requiredMarginUsd
                      ? "text-ds-warn font-medium"
                      : "text-ds-text-1"
                  }
                >
                  {availB != null ? fmtUsd(availB) : "—"}
                </span>
                <span>{fmtFeePair(accountBObj?.makerFeePct, accountBObj?.takerFeePct)}</span>
              </div>
            </div>
          </div>
        ) : (
          <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
            <LegPairCard
              title="A 腿"
              exchangeOptions={exchangeOptions}
              exchangeValue={rotDraft.exA}
              onExchangeChange={(v) => patchRot({ exA: v, accA: "" })}
              availableAccounts={accountsA}
              allAccountsCount={allAccountsA.length}
              accountValue={rotDraft.accA}
              onAccountChange={(v) => patchRot({ accA: v })}
              accountError={errors.accA ?? errors.legA}
              availableUsd={availA}
              lowMargin={availA != null && requiredMarginUsd != null && availA < requiredMarginUsd}
              takerFeePct={accountAObj?.takerFeePct ?? 0}
            />
            <LegPairCard
              title="B 腿"
              exchangeOptions={exchangeOptions}
              exchangeValue={rotDraft.exB}
              onExchangeChange={(v) => patchRot({ exB: v, accB: "" })}
              availableAccounts={accountsB}
              allAccountsCount={allAccountsB.length}
              accountValue={rotDraft.accB}
              onAccountChange={(v) => patchRot({ accB: v })}
              accountError={errors.accB ?? errors.legB}
              availableUsd={availB}
              lowMargin={availB != null && requiredMarginUsd != null && availB < requiredMarginUsd}
              takerFeePct={accountBObj?.takerFeePct ?? 0}
            />
          </div>
        )}

        {/* Row 1 (3 fields): 选择标的 | 两腿杠杆(x) | 每腿保证金(USD) */}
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

        {/* Rows 2–5 (13 fields): exact locked order */}
        <div className={`${SECTION_CARD_CLS} space-y-3`}>
          <div className="text-[13px] font-semibold text-ds-text-1">策略参数</div>

          {/* Row 2: 标的池上限(个) | 净年化门槛(%) */}
          <div className={PARAM_ROW_CLS}>
            {numField("autoPoolSize", "标的池上限", "参与费率排序的共同标的数量上限", "个", true)}
            {numField("minAprPct", "净年化门槛", "扣减轮换手续费后的最低开仓年化", "%")}
          </div>

          {/* Row 3: 开仓基差优势(bps) | 平仓基差优势(bps) | 择时超时(分钟) | 基差均值窗口(小时) */}
          <div className={PARAM_ROW_CLS}>
            {numField("entryEdgeBps", "开仓基差优势", "开仓需相对基差中线占优的最低点数", "bps")}
            {numField("exitEdgeBps", "平仓基差优势", "常规平仓需相对基差中线占优的点数", "bps")}
            {numField("timingTimeoutMin", "择时超时", "等待基差优势超过此时长后直接执行", "分钟")}
            {numField("basisWindowHours", "基差均值窗口", "计算开平仓基差中线的滚动窗口", "小时")}
          </div>

          {/* Row 4: Maker 挂单腿 | 吃单滑点上限(bps) | 浮盈止盈缓冲(bps) | 止盈最低净赚(USD) */}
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

          {/* Row 5: 开仓走廊下限(%) | 防强平缓冲(%) | 轮换冷却(秒) */}
          <div className={PARAM_ROW_CLS}>
            {numField("minCorridorPct", "开仓走廊下限", "双腿强平距离下限，用于反推安全杠杆", "%")}
            {numField("protectLiqBufferPct", "防强平缓冲", "保护止损单距强平价向内预留的缓冲", "%")}
            {numField("cooldownSeconds", "轮换冷却", "平仓或修复结束后进入下轮扫描间隔", "秒")}
          </div>
        </div>
      </div>

      <EditorActionBar
        switches={[
          {
            checked: rotDraft.protectOrders,
            onChange: (v) => patchRot({ protectOrders: v }),
            label: "保护性 TP/SL",
          },
          {
            checked: rotDraft.recordOnly,
            onChange: (v) => patchRot({ recordOnly: v }),
            label: "演练（只录不下单）",
          },
          {
            checked: rotDraft.enabled,
            onChange: (v) => patchRot({ enabled: v }),
            label: "保存后启用",
          },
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
      />
    </div>
  );
}
