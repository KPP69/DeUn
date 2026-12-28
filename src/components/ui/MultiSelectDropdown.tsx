import { useCallback } from "react";
import Badge from "./Badge";
import Icon from "./Icon";
import { DropdownPortal, DropdownTrigger, handleDropdownListKey, useDropdownMenu, type SelectOption } from "./SelectDropdown";

/**
 * Portal-mounted MultiSelectDropdown sharing portal, positioning, escape,
 * outside-click, and keyboard logic with `SelectDropdown`.
 */
export function computeMultiSelectClear(options: SelectOption[], values: string[]): string[] {
  return values.filter((v) => options.find((o) => o.value === v)?.disabled);
}

export default function MultiSelectDropdown({
  options,
  values,
  onChange,
  label = "选择",
  disabled = false,
  error,
}: {
  options: SelectOption[];
  values: string[];
  onChange: (values: string[]) => void;
  label?: string;
  disabled?: boolean;
  error?: string;
}) {
  const selected = new Set(values);
  const enabledOptions = options.filter((o) => !o.disabled);
  const disabledSelected = computeMultiSelectClear(options, values);
  const allSelected = enabledOptions.length > 0 && enabledOptions.every((o) => selected.has(o.value));
  const firstEnabledIdx = Math.max(0, options.findIndex((o) => !o.disabled));
  const { errId, btnRef, menuRef, open, highlight, setHighlight, openMenu, close, style } =
    useDropdownMenu({ disabled, onOpen: useCallback(() => setHighlight(firstEnabledIdx), [firstEnabledIdx]) });

  const toggle = (value: string) => {
    if (options.find((o) => o.value === value)?.disabled) return;
    onChange(selected.has(value) ? values.filter((v) => v !== value) : [...values, value]);
  };

  return (
    <span className="block">
      <DropdownTrigger
        btnRef={btnRef}
        errId={errId}
        open={open}
        disabled={disabled}
        error={error}
        label={`${label} (${values.length}/${options.length})`}
        onToggle={() => (open ? close() : openMenu())}
        onKeyDown={(e) =>
          handleDropdownListKey(e, {
            open,
            disabled,
            count: options.length,
            setHighlight,
            openMenu,
            confirmSpace: true,
            isDisabled: (i) => Boolean(options[i]?.disabled),
            onConfirm: () => {
              const opt = options[highlight];
              if (opt && !opt.disabled) toggle(opt.value);
            },
          })
        }
      />
      <DropdownPortal open={open} disabled={disabled} menuRef={menuRef} style={style} multi className="max-h-56 overflow-y-auto py-1">
        <div className="flex items-center justify-between px-3 py-1.5 border-b border-ds-line">
          <button
            type="button"
            onClick={() => onChange([...new Set([...values, ...enabledOptions.map((o) => o.value)])])}
            disabled={enabledOptions.length === 0 || allSelected}
            className="text-xs text-ds-accent hover:underline disabled:text-ds-text-disabled disabled:no-underline rounded-ds-xs ds-focus-ring"
          >
            全选
          </button>
          <button
            type="button"
            onClick={() => onChange(disabledSelected)}
            disabled={values.length === disabledSelected.length}
            className="text-xs text-ds-text-2 hover:text-ds-text-1 disabled:text-ds-text-disabled rounded-ds-xs ds-focus-ring"
          >
            清空
          </button>
        </div>
        {options.map((o, i) => {
          const isChecked = selected.has(o.value);
          return (
            <button
              key={o.value}
              type="button"
              role="option"
              aria-selected={isChecked}
              aria-disabled={o.disabled || undefined}
              disabled={o.disabled}
              onMouseEnter={() => { if (!o.disabled) setHighlight(i); }}
              onClick={() => { if (!o.disabled) toggle(o.value); }}
              className={`w-full text-left flex items-center gap-2 px-3 py-1.5 text-[13px] transition-colors duration-ds-fast ${
                o.disabled
                  ? "opacity-50 cursor-not-allowed text-ds-text-3"
                  : `cursor-pointer text-ds-text-1 ${i === highlight ? "bg-ds-hover" : isChecked ? "bg-ds-accent-soft/10" : ""}`
              }`}
            >
              <span
                aria-hidden="true"
                className={`w-4 h-4 shrink-0 rounded-ds-xs border flex items-center justify-center transition-colors duration-ds-fast ${
                  isChecked ? "bg-ds-accent border-ds-accent text-ds-accent-contrast" : "bg-ds-bg border-ds-line-strong"
                }`}
              >
                {isChecked && <Icon name="check" size={12} />}
              </span>
              <span className={`min-w-0 flex-1 truncate ${isChecked ? "font-medium" : ""}`}>{o.label}</span>
              {isChecked && <span className="shrink-0 ml-2"><Badge tone="up">已选</Badge></span>}
            </button>
          );
        })}
      </DropdownPortal>
    </span>
  );
}
