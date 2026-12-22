import React, { useCallback } from "react";
import { createPortal } from "react-dom";
import Badge from "./Badge";
import { DropdownTrigger, useDropdownMenu, type SelectOption } from "./SelectDropdown";

/**
 * Portal-mounted MultiSelectDropdown with viewport collision flip,
 * `z-ds-popover`, rotating `chevron-down` Icon, `error` state, and disabled tokens.
 */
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
  const allSelected = options.length > 0 && values.length === options.length;

  const { errId, btnRef, menuRef, open, highlight, setHighlight, openMenu, close, style } =
    useDropdownMenu({
      disabled,
      onOpen: useCallback(() => setHighlight(0), []),
    });

  const toggle = (value: string) => {
    onChange(
      selected.has(value) ? values.filter((v) => v !== value) : [...values, value],
    );
  };

  const onTriggerKey = (e: React.KeyboardEvent) => {
    if (disabled) return;
    if (!open && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
      e.preventDefault();
      openMenu();
      return;
    }
    if (!open) return;
    if (e.key === "ArrowDown") {
      e.preventDefault();
      setHighlight((h) => Math.min(h + 1, options.length - 1));
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      setHighlight((h) => Math.max(h - 1, 0));
    } else if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      const opt = options[highlight];
      if (opt) toggle(opt.value);
    }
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
        onKeyDown={onTriggerKey}
      />
      {open &&
        !disabled &&
        typeof document !== "undefined" &&
        createPortal(
          <div
            ref={menuRef}
            role="listbox"
            aria-multiselectable
            style={style}
            className="fixed z-ds-popover max-h-56 overflow-y-auto bg-ds-panel-2 border border-ds-line-strong rounded-ds-md shadow-ds-popover py-1"
          >
            <div className="flex items-center justify-between px-3 py-1.5 border-b border-ds-line">
              <button
                type="button"
                onClick={() => onChange(options.map((o) => o.value))}
                disabled={allSelected}
                className="text-xs text-ds-accent hover:underline disabled:text-ds-text-disabled disabled:no-underline rounded-ds-xs ds-focus-ring"
              >
                全选
              </button>
              <button
                type="button"
                onClick={() => onChange([])}
                disabled={values.length === 0}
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
                  onMouseEnter={() => setHighlight(i)}
                  onClick={() => toggle(o.value)}
                  className={`w-full text-left flex items-center gap-2 px-3 py-1.5 cursor-pointer text-[13px] text-ds-text-1 transition-colors duration-ds-fast ${
                    i === highlight
                      ? "bg-ds-hover"
                      : isChecked
                        ? "bg-ds-accent-soft/10"
                        : ""
                  }`}
                >
                  <span
                    aria-hidden="true"
                    className={`w-4 h-4 shrink-0 rounded-ds-xs border flex items-center justify-center transition-colors duration-ds-fast ${
                      isChecked
                        ? "bg-ds-accent border-ds-accent text-white"
                        : "bg-ds-bg-1 border-ds-line-strong"
                    }`}
                  >
                    {isChecked && (
                      <svg width="10" height="10" viewBox="0 0 12 12" fill="none">
                        <path
                          d="M2.5 6.5L5 9L9.5 3.5"
                          stroke="currentColor"
                          strokeWidth="1.75"
                          strokeLinecap="round"
                          strokeLinejoin="round"
                        />
                      </svg>
                    )}
                  </span>
                  <span className={`min-w-0 flex-1 truncate ${isChecked ? "font-medium" : ""}`}>
                    {o.label}
                  </span>
                  {isChecked && (
                    <span className="shrink-0 ml-2">
                      <Badge tone="up">已选</Badge>
                    </span>
                  )}
                </button>
              );
            })}
          </div>,
          document.body,
        )}
    </span>
  );
}
