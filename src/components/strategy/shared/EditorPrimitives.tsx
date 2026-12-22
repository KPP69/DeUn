import { useCallback, useEffect, useMemo, useRef, type ReactNode } from "react";
import { Button, ConfirmDialog, Input, SelectDropdown, Switch } from "../../ui";
import type { SelectOption } from "../../ui";
import { pushEscape } from "../../../lib/escapeStack";
import { fmtUsd } from "../../../lib/format";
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
          <div className="num mt-0.5 truncate text-ds-text-2">{takerFeePct}%</div>
        </div>
        <div className="text-left min-w-0">
          <div className="text-ds-text-3">最大杠杆</div>
          <div className="num mt-0.5 truncate text-ds-text-1">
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
      <div className="shrink-0 px-4 py-3 border-t border-ds-line bg-ds-panel flex flex-wrap items-center justify-between gap-4">
        <div className="flex flex-wrap items-center gap-4">
          {switches.map((sw) => (
            <div key={sw.label} className="flex items-center gap-2">
              <Switch checked={sw.checked} onChange={sw.onChange} label={sw.label} />
              <span className="text-xs text-ds-text-2">{sw.label}</span>
            </div>
          ))}
        </div>
        <div className="flex items-center gap-2">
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
      <div
        className={`h-8 px-3 rounded-ds-sm border flex items-center text-[13px] font-medium select-none truncate ${READONLY_TONE_CLS[tone]}`}
      >
        {badge}
      </div>
    </div>
  );
}
