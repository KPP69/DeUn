import { useCallback, useEffect, useMemo, useRef, type ReactNode } from "react";
import { Badge, Button, ConfirmDialog, Input, SelectDropdown, Switch } from "../../ui";
import type { SelectOption } from "../../ui";
import { pushEscape } from "../../../lib/escapeStack";
import { hasOpenModal } from "../../ui/Modal";
import { fmtUsd } from "../../../lib/format";
import { useLiveStore } from "../../../store/useLiveStore";
import { PairLegSummaryStrip } from "../PairLegSummaryStrip";
import type {
  AccountView,
  CommonSymbolRank,
  SaveOutcome,
  StrategyFormValues,
  StrategyView,
  VenueSchema,
} from "../../../lib/types";

export type StrategyEditorProps = {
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
  rankedSymbols: CommonSymbolRank[] | null;
  symbolsLoading: boolean;
  loadRankedSymbols: (exA: string, exB: string, kind: string) => Promise<void>;
  save: (form: StrategyFormValues, ranked: CommonSymbolRank[] | null) => Promise<SaveOutcome>;
  saving: boolean;
};

/**
 * Discriminated create-vs-edit target derived solely from `useStrategyUiStore.editingId`.
 * Prevents editors from ever passing `instance?.id` (which can be null/stale during hydration)
 * into save/update payloads.
 */
export type StrategyEditTarget = { kind: "create" } | { kind: "edit"; id: string };

export function resolveStrategyEditTarget(editingId: string | null): StrategyEditTarget {
  return editingId !== null ? { kind: "edit", id: editingId } : { kind: "create" };
}

export function strategyTargetId(target: StrategyEditTarget): string | null {
  return target.kind === "edit" ? target.id : null;
}

export const EDITOR_LABEL_CLS = "block text-xs text-ds-text-2 mb-1";
export const SECTION_CARD_CLS = "rounded-ds-md border border-ds-line bg-ds-bg-2/40 p-3.5";
export const PARAM_ROW_CLS = "grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4";

export function useStrategyEditorGuards({
  instances,
  editingId,
  saving,
  isDirty,
  onCancel,
  onDiscardPrompt,
  onSave,
  registerBack,
}: {
  instances: StrategyView[];
  editingId: string | null;
  saving: boolean;
  isDirty: boolean;
  onCancel: () => void;
  onDiscardPrompt: () => void;
  onSave: () => Promise<void>;
  registerBack?: (fn: (() => void) | null) => void;
}) {
  const formBodyRef = useRef<HTMLDivElement>(null);

  const usedAccountIds = useMemo(() => {
    const used = new Set<string>();
    for (const s of instances) {
      if (s.id === editingId) continue;
      if (s.legA.accountId) used.add(s.legA.accountId);
      if (s.legB.accountId) used.add(s.legB.accountId);
    }
    return used;
  }, [instances, editingId]);

  const scrollToFirstInvalid = useCallback(() => {
    requestAnimationFrame(() => {
      formBodyRef.current
        ?.querySelector<HTMLElement>('[aria-invalid="true"]')
        ?.scrollIntoView({ block: "center", behavior: "smooth" });
    });
  }, []);

  const requestCancel = useCallback(() => {
    if (saving) return;
    if (isDirty) onDiscardPrompt();
    else onCancel();
  }, [saving, isDirty, onCancel, onDiscardPrompt]);

  const onSaveRef = useRef(onSave);
  onSaveRef.current = onSave;
  const requestCancelRef = useRef(requestCancel);
  requestCancelRef.current = requestCancel;

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && !e.altKey && !e.shiftKey && e.key.toLowerCase() === "s") {
        if (hasOpenModal()) return;
        e.preventDefault();
        void onSaveRef.current();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  useEffect(() => pushEscape(() => requestCancelRef.current()), []);

  useEffect(() => {
    if (!registerBack) return;
    registerBack(() => requestCancelRef.current());
    return () => registerBack(null);
  }, [registerBack]);

  return { formBodyRef, usedAccountIds, scrollToFirstInvalid, requestCancel };
}

export function LegPairCard({
  title,
  exchangeOptions,
  exchangeValue,
  onExchangeChange,
  availableAccounts,
  allAccountsCount,
  accountValue,
  onAccountChange,
  accountError,
  availableUsd,
  lowMargin,
  takerFeePct,
  maxLeverage,
}: {
  title: string;
  exchangeOptions: SelectOption[];
  exchangeValue: string;
  onExchangeChange: (v: string) => void;
  availableAccounts: AccountView[];
  allAccountsCount: number;
  accountValue: string;
  onAccountChange: (v: string) => void;
  accountError?: string;
  availableUsd?: number | null;
  lowMargin: boolean;
  takerFeePct: number;
  maxLeverage?: number | null;
}) {
  const placeholder =
    allAccountsCount === 0
      ? "暂无账户"
      : availableAccounts.length === 0
        ? "无可用账户"
        : "请选择账户";
  return (
    <div className={`${SECTION_CARD_CLS} flex flex-col justify-between gap-3`}>
      <div className="text-[13px] font-semibold text-ds-text-1">{title}</div>
      <div className="space-y-2.5 flex-1">
        <div>
          <label className={EDITOR_LABEL_CLS}>交易所</label>
          <SelectDropdown
            options={exchangeOptions}
            value={exchangeValue}
            onChange={onExchangeChange}
          />
        </div>
        <div>
          <label className={EDITOR_LABEL_CLS}>账户</label>
          <SelectDropdown
            options={availableAccounts.map((a) => ({ value: a.id, label: a.label }))}
            value={accountValue}
            onChange={onAccountChange}
            placeholder={placeholder}
            error={accountError}
          />
        </div>
      </div>
      <div className="mt-auto border-t border-ds-line/70 pt-2.5 grid grid-cols-3 gap-2 text-xs">
        <div className="text-left min-w-0">
          <div className="text-ds-text-3">可用资金</div>
          <div
            className={`num mt-0.5 truncate ${lowMargin ? "text-ds-warn font-medium" : "text-ds-text-1"}`}
            title={lowMargin ? "可用资金低于每腿保证金" : undefined}
          >
            {availableUsd != null ? fmtUsd(availableUsd) : "—"}
          </div>
        </div>
        <div className="text-left min-w-0">
          <div className="text-ds-text-3" title="Taker 手续费自动取自账户设置">
            手续费
          </div>
          <div className="num mt-0.5 truncate text-ds-text-2" title={`${takerFeePct}%`}>{takerFeePct}%</div>
        </div>
        <div className="text-left min-w-0">
          <div className="text-ds-text-3">最大杠杆</div>
          <div className="num mt-0.5 truncate text-ds-text-1" title={maxLeverage != null ? `${maxLeverage}x` : undefined}>
            {maxLeverage != null ? `${maxLeverage}x` : "—"}
          </div>
        </div>
      </div>
    </div>
  );
}

export function EditorActionBar({
  switches,
  saving,
  onCancel,
  onSave,
  discardAction,
  onDismissDiscard,
  onConfirmDiscard,
}: {
  switches: { checked: boolean; onChange: (v: boolean) => void; label: string }[];
  saving: boolean;
  onCancel: () => void;
  onSave: () => void;
  discardAction: "cancel" | "analyze" | null;
  onDismissDiscard: () => void;
  onConfirmDiscard: () => void;
}) {
  return (
    <>
      <div className="shrink-0 px-4 py-3 border-t border-ds-line bg-ds-panel flex items-center justify-between gap-4">
        <div className="flex flex-wrap items-center gap-4 min-w-0">
          {switches.map((sw) => (
            <div key={sw.label} className="flex items-center gap-2 shrink-0">
              <Switch checked={sw.checked} onChange={sw.onChange} label={sw.label} />
              <span className="text-xs text-ds-text-2 whitespace-nowrap">{sw.label}</span>
            </div>
          ))}
        </div>
        <div className="flex items-center gap-2 shrink-0">
          <Button variant="secondary" onClick={onCancel} disabled={saving}>
            取消
          </Button>
          <Button onClick={onSave} loading={saving}>
            保存
          </Button>
        </div>
      </div>
      <ConfirmDialog
        open={discardAction !== null}
        title="放弃未保存的修改"
        confirmText="确认放弃"
        tone="primary"
        message={
          discardAction === "analyze"
            ? "当前策略参数有未保存的改动，进入信号数据将丢失这些修改。"
            : "当前策略参数有未保存的改动，返回列表将丢失这些修改。"
        }
        onCancel={onDismissDiscard}
        onConfirm={onConfirmDiscard}
      />
    </>
  );
}

export function EditorField({
  label,
  hint,
  value,
  onChange,
  unit,
  placeholder,
  error,
  integerOnly = false,
  disabled = false,
}: {
  label: string;
  hint: string;
  value: string;
  onChange: (v: string) => void;
  unit?: string;
  placeholder?: string;
  error?: string;
  integerOnly?: boolean;
  disabled?: boolean;
}) {
  return (
    <div className="flex flex-col justify-between">
      <div>
        <label
          className={`block text-xs font-medium ${disabled ? "text-ds-text-3" : "text-ds-text-1"}`}
        >
          {label}
          {unit ? <span className="text-ds-text-3 font-normal ml-1">({unit})</span> : null}
        </label>
        <p className="text-xs leading-snug text-ds-text-3 mt-0.5 mb-1">{hint}</p>
      </div>
      <Input
        type={disabled || integerOnly ? "text" : "number"}
        inputMode={disabled ? undefined : integerOnly ? "numeric" : "decimal"}
        value={disabled ? "" : value}
        placeholder={placeholder}
        disabled={disabled}
        error={disabled ? undefined : error}
        onChange={(e) =>
          onChange(integerOnly ? e.target.value.replace(/[^0-9]/g, "") : e.target.value)
        }
      />
    </div>
  );
}

const READONLY_TONE_CLS: Record<"info" | "warn", string> = {
  info: "border-ds-info/30 bg-ds-info-soft/10 text-ds-info",
  warn: "border-ds-warn/30 bg-ds-bg-disabled text-ds-warn",
};

export function ReadonlyBadgeField({
  label,
  unit,
  hint,
  badge,
  tone,
}: {
  label: string;
  unit?: string;
  hint?: string;
  badge: string;
  tone: "info" | "warn";
}): ReactNode {
  return (
    <div className="flex flex-col justify-between">
      <div>
        <label className="block text-xs font-medium text-ds-text-1">
          {label}
          {unit ? <span className="text-ds-text-3 font-normal ml-1">({unit})</span> : null}
        </label>
        {hint ? (
          <p className="text-xs leading-snug text-ds-text-3 mt-0.5 mb-1">{hint}</p>
        ) : (
          <div className="mb-1" />
        )}
      </div>
      <div className={`h-8 px-3 rounded-ds-sm border flex items-center text-[13px] font-medium select-none truncate ${READONLY_TONE_CLS[tone]}`}>
        {badge}
      </div>
    </div>
  );
}

export type ParamFieldSpec<K extends string> =
  | {
      kind?: "num";
      key: K;
      label: string;
      hint: string;
      placeholder?: string;
      unit?: string;
      integerOnly?: boolean;
    }
  | { kind: "badge"; id: string; label: string; hint?: string; unit?: string; badge: string; tone: "info" | "warn" }
  | { kind: "custom"; id: string; node: ReactNode };

export function ParamFieldGrid<K extends string>({
  fields,
  values,
  errors,
  onChange,
  defaultPlaceholder,
  className = PARAM_ROW_CLS,
}: {
  fields: readonly ParamFieldSpec<K>[];
  values: Partial<Record<K, string>>;
  errors: Record<string, string>;
  onChange: (key: K, value: string) => void;
  defaultPlaceholder?: (key: K) => string;
  className?: string;
}) {
  return (
    <div className={className}>
      {fields.map((f) => {
        if (f.kind === "custom") return <div key={f.id}>{f.node}</div>;
        if (f.kind === "badge") {
          return <ReadonlyBadgeField key={f.id} label={f.label} unit={f.unit} hint={f.hint} badge={f.badge} tone={f.tone} />;
        }
        return (
          <EditorField
            key={f.key}
            label={f.label}
            unit={f.unit}
            hint={f.hint}
            value={values[f.key] ?? ""}
            onChange={(v) => onChange(f.key, v)}
            placeholder={f.placeholder ?? defaultPlaceholder?.(f.key)}
            error={errors[f.key]}
            integerOnly={f.integerOnly}
          />
        );
      })}
    </div>
  );
}

export function useLegPairState({
  exA,
  exB,
  accA,
  accB,
  accounts,
  usedAccountIds,
  tradable,
  names,
}: {
  exA: string;
  exB: string;
  accA: string;
  accB: string;
  accounts: AccountView[];
  usedAccountIds: ReadonlySet<string>;
  tradable: VenueSchema[];
  names: Record<string, string>;
}) {
  const exchangeOptions = useMemo(
    () => tradable.map((v) => ({ value: v.id, label: names[v.id] ?? v.name })),
    [tradable, names],
  );
  const allAccountsA = accounts.filter((a) => a.exchangeId === exA);
  const allAccountsB = accounts.filter((a) => a.exchangeId === exB);
  const accountsA = allAccountsA.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== accB) || a.id === accA,
  );
  const accountsB = allAccountsB.filter(
    (a) => (!usedAccountIds.has(a.id) && a.id !== accA) || a.id === accB,
  );
  const accountAObj = accounts.find((a) => a.id === accA) ?? null;
  const accountBObj = accounts.find((a) => a.id === accB) ?? null;
  const availA = useLiveStore((s) => (accA ? s.live[accA]?.availableUsd ?? null : null));
  const availB = useLiveStore((s) => (accB ? s.live[accB]?.availableUsd ?? null : null));
  const exAName = names[exA] ?? exA;
  const exBName = names[exB] ?? exB;

  return {
    exchangeOptions,
    allAccountsA,
    allAccountsB,
    accountsA,
    accountsB,
    accountAObj,
    accountBObj,
    availA,
    availB,
    exAName,
    exBName,
  };
}

export type EditorLegState = ReturnType<typeof useLegPairState>;

export function StrategyEditorShell({
  title,
  exA,
  exB,
  accA,
  accB,
  legState,
  isPairScoped,
  isEdit,
  instance,
  onAnalyze,
  analyzing,
  analyzeDisabled,
  isDirty,
  onPromptAnalyze,
  formBodyRef,
  requiredMarginUsd,
  maxLeverageA,
  maxLeverageB,
  onExchangeAChange,
  onAccountAChange,
  onExchangeBChange,
  onAccountBChange,
  accountAError,
  accountBError,
  switches,
  saving,
  onCancel,
  onSave,
  discardAction,
  onDismissDiscard,
  onConfirmDiscard,
  children,
}: {
  title: string;
  exA: string;
  exB: string;
  accA: string;
  accB: string;
  legState: EditorLegState;
  isPairScoped: boolean;
  isEdit: boolean;
  instance: StrategyView | null;
  onAnalyze?: (v: StrategyView) => void;
  analyzing: boolean;
  analyzeDisabled: boolean;
  isDirty: boolean;
  onPromptAnalyze: () => void;
  formBodyRef: React.RefObject<HTMLDivElement>;
  requiredMarginUsd: number | null;
  maxLeverageA?: number | null;
  maxLeverageB?: number | null;
  onExchangeAChange: (v: string) => void;
  onAccountAChange: (v: string) => void;
  onExchangeBChange: (v: string) => void;
  onAccountBChange: (v: string) => void;
  accountAError?: string;
  accountBError?: string;
  switches: { checked: boolean; onChange: (v: boolean) => void; label: string }[];
  saving: boolean;
  onCancel: () => void;
  onSave: () => void;
  discardAction: "cancel" | "analyze" | null;
  onDismissDiscard: () => void;
  onConfirmDiscard: () => void;
  children: ReactNode;
}) {
  const {
    exchangeOptions,
    allAccountsA,
    allAccountsB,
    accountsA,
    accountsB,
    accountAObj,
    accountBObj,
    availA,
    availB,
    exAName,
    exBName,
  } = legState;

  return (
    <div className="max-h-full flex flex-col overflow-hidden rounded-ds-md border border-ds-line bg-ds-panel shadow-ds-card">
      <div className="shrink-0 min-h-[55px] flex items-center justify-between gap-3 px-4 py-3 border-b border-ds-line">
        <div className="flex items-center gap-2.5 min-w-0">
          <div className="text-base font-semibold text-ds-text-1 shrink-0">{title}</div>
          {exA && exB && (
            <Badge tone="neutral" className="truncate">
              {exAName} ↔ {exBName}
            </Badge>
          )}
        </div>
        {isEdit && instance && onAnalyze && (
          <Button
            variant="secondary"
            size="sm"
            className="shrink-0"
            loading={analyzing}
            disabled={analyzeDisabled}
            onClick={() => (isDirty ? onPromptAnalyze() : onAnalyze(instance))}
          >
            信号数据
          </Button>
        )}
      </div>

      <div ref={formBodyRef} className="flex-1 min-h-0 overflow-y-auto [scrollbar-gutter:stable] p-4 space-y-3">
        {isPairScoped ? (
          <PairLegSummaryStrip
            exAName={exAName}
            exBName={exBName}
            accAId={accA}
            accBId={accB}
            accountA={accountAObj}
            accountB={accountBObj}
            availA={availA}
            availB={availB}
            requiredMarginUsd={requiredMarginUsd}
            maxLeverageA={maxLeverageA}
            maxLeverageB={maxLeverageB}
          />
        ) : (
          <div className="grid grid-cols-1 gap-3 lg:grid-cols-2">
            <LegPairCard
              title="A 腿"
              exchangeOptions={exchangeOptions}
              exchangeValue={exA}
              onExchangeChange={onExchangeAChange}
              availableAccounts={accountsA}
              allAccountsCount={allAccountsA.length}
              accountValue={accA}
              onAccountChange={onAccountAChange}
              accountError={accountAError}
              availableUsd={availA}
              lowMargin={availA != null && requiredMarginUsd != null && availA < requiredMarginUsd}
              takerFeePct={accountAObj?.takerFeePct ?? 0}
              maxLeverage={maxLeverageA}
            />
            <LegPairCard
              title="B 腿"
              exchangeOptions={exchangeOptions}
              exchangeValue={exB}
              onExchangeChange={onExchangeBChange}
              availableAccounts={accountsB}
              allAccountsCount={allAccountsB.length}
              accountValue={accB}
              onAccountChange={onAccountBChange}
              accountError={accountBError}
              availableUsd={availB}
              lowMargin={availB != null && requiredMarginUsd != null && availB < requiredMarginUsd}
              takerFeePct={accountBObj?.takerFeePct ?? 0}
              maxLeverage={maxLeverageB}
            />
          </div>
        )}
        {children}
      </div>

      <EditorActionBar
        switches={switches}
        saving={saving}
        onCancel={onCancel}
        onSave={onSave}
        discardAction={discardAction}
        onDismissDiscard={onDismissDiscard}
        onConfirmDiscard={onConfirmDiscard}
      />
    </div>
  );
}
