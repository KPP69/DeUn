import type { ReactNode } from "react";
import { Button } from "../../ui";

export interface ParamFieldSpec {
  key: string;
  label: string;
  unit?: string;
  placeholder?: string;
  hint?: string;
  min?: number;
  max?: number;
  step?: number;
}

interface StrategyEditorShellProps {
  title: string;
  subtitle?: string;
  error?: string | null;
  saving?: boolean;
  saveLabel?: string;
  onSave: () => void;
  onCancel: () => void;
  children: ReactNode;
}

/**
 * Shared declarative shell for strategy editors (spread & rotation remain
 * strictly isolated; both compose this neutral layout container).
 */
export function StrategyEditorShell({
  title,
  subtitle,
  error,
  saving = false,
  saveLabel = "保存参数",
  onSave,
  onCancel,
  children,
}: StrategyEditorShellProps) {
  return (
    <div className="space-y-4">
      <div className="flex items-start justify-between gap-3">
        <div>
          <h3 className="text-[14px] font-semibold text-ds-text-1">{title}</h3>
          {subtitle && <p className="mt-0.5 text-xs text-ds-text-2">{subtitle}</p>}
        </div>
      </div>
      {error && (
        <div className="rounded-ds-sm border border-ds-down/40 bg-ds-down/10 px-3 py-2 text-xs text-ds-down">
          {error}
        </div>
      )}
      <div className="space-y-3">{children}</div>
      <div className="flex items-center justify-end gap-2 border-t border-ds-border pt-3">
        <Button variant="secondary" size="sm" onClick={onCancel} disabled={saving}>
          取消
        </Button>
        <Button variant="primary" size="sm" onClick={onSave} disabled={saving}>
          {saving ? "保存中…" : saveLabel}
        </Button>
      </div>
    </div>
  );
}
