import React from "react";
import { Badge, Input } from "../../ui";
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

export const EDITOR_LABEL_CLS = "block text-xs text-ds-text-2 mb-1";

export function EditorField({
  label,
  hint,
  value,
  onChange,
  unit,
  placeholder,
  error,
  integerOnly = false,
}: {
  label: string;
  hint: string;
  value: string;
  onChange: (v: string) => void;
  unit?: string;
  placeholder?: string;
  error?: string;
  integerOnly?: boolean;
}) {
  return (
    <div className="flex flex-col justify-between">
      <div>
        <label className="block text-xs font-medium text-ds-text-1">
          {label}
          {unit ? <span className="text-ds-text-3 font-normal ml-1">({unit})</span> : null}
        </label>
        <p className="text-xs leading-snug text-ds-text-3 mt-0.5 mb-1 line-clamp-2">{hint}</p>
      </div>
      <Input
        type={integerOnly ? "text" : "number"}
        inputMode={integerOnly ? "numeric" : "decimal"}
        value={value}
        placeholder={placeholder}
        error={error}
        onChange={(e) =>
          onChange(integerOnly ? e.target.value.replace(/[^0-9]/g, "") : e.target.value)
        }
      />
    </div>
  );
}

export function ReadonlyBadgeField({
  label,
  unit,
  hint,
  badge,
  tone,
}: {
  label: string;
  unit?: string;
  hint: string;
  badge: string;
  tone: "info" | "neutral";
}) {
  return (
    <div className="flex flex-col justify-between">
      <div>
        <label className="block text-xs font-medium text-ds-text-1">
          {label}
          {unit ? <span className="text-ds-text-3 font-normal ml-1">({unit})</span> : null}
        </label>
        <p className="text-xs leading-snug text-ds-text-3 mt-0.5 mb-1 line-clamp-2">{hint}</p>
      </div>
      <div className="flex items-center h-8">
        <Badge tone={tone} size="md">
          {badge}
        </Badge>
      </div>
    </div>
  );
}

/**
 * Permanent 2-row account summary box (all columns left-aligned).
 */
export function AccountMiniSummary({
  exAName,
  exBName,
  accALabel,
  accBLabel,
  feeTypeA,
  feeA,
  feeB,
  availA,
  availB,
  maxLevA,
  maxLevB,
  marginPerLegUsd,
}: {
  exAName: string;
  exBName: string;
  accALabel: string;
  accBLabel: string;
  feeTypeA: "Maker" | "Taker";
  feeA: number;
  feeB: number;
  availA: number | null | undefined;
  availB: number | null | undefined;
  maxLevA: number | null | undefined;
  maxLevB: number | null | undefined;
  marginPerLegUsd?: number | null;
}) {
  const lowA =
    availA != null && marginPerLegUsd != null && marginPerLegUsd > 0 && availA < marginPerLegUsd;
  const lowB =
    availB != null && marginPerLegUsd != null && marginPerLegUsd > 0 && availB < marginPerLegUsd;

  return (
    <div className="rounded-ds-sm border-y border-ds-line bg-ds-bg-2 px-3 py-1.5 text-xs">
      <div className="grid grid-cols-5 gap-2 text-ds-text-3 pb-1 border-b border-ds-line/70">
        <span className="text-left">交易所</span>
        <span className="text-left">账户</span>
        <span className="text-left" title="手续费自动取自账户设置">
          手续费
        </span>
        <span className="text-left">可用资金</span>
        <span className="text-left">标的最大杠杆</span>
      </div>
      <div className="grid grid-cols-5 gap-2 pt-1 text-ds-text-1 items-center">
        <span className="truncate text-left">{exAName}</span>
        <span className="truncate text-left text-ds-text-2">{accALabel}</span>
        <span
          className="num text-left text-ds-text-2"
          title={`A 腿（${feeTypeA}）自动取自账户设置`}
        >
          {feeA}%
        </span>
        <span
          className={`num text-left ${lowA ? "text-ds-warn font-medium" : ""}`}
          title={lowA ? "可用资金低于每腿保证金" : undefined}
        >
          {availA != null ? fmtUsd(availA) : "—"}
        </span>
        <span className="num text-left">{maxLevA != null ? `${maxLevA}x` : "—"}</span>
      </div>
      <div className="grid grid-cols-5 gap-2 pt-1 text-ds-text-1 items-center">
        <span className="truncate text-left">{exBName}</span>
        <span className="truncate text-left text-ds-text-2">{accBLabel}</span>
        <span className="num text-left text-ds-text-2" title="B 腿（Taker）自动取自账户设置">
          {feeB}%
        </span>
        <span
          className={`num text-left ${lowB ? "text-ds-warn font-medium" : ""}`}
          title={lowB ? "可用资金低于每腿保证金" : undefined}
        >
          {availB != null ? fmtUsd(availB) : "—"}
        </span>
        <span className="num text-left">{maxLevB != null ? `${maxLevB}x` : "—"}</span>
      </div>
    </div>
  );
}
