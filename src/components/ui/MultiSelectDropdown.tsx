import React, { useCallback, useEffect, useId, useRef, useState } from "react";
import { createPortal } from "react-dom";
import Badge from "./Badge";
import Icon from "./Icon";
import type { SelectOption } from "./SelectDropdown";
import { useFloatingPosition } from "./useFloatingPosition";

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
  const errId = useId();
  const btnRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [highlight, setHighlight] = useState(0);

  const selected = new Set(values);
  const allSelected = options.length > 0 && values.length === options.length;

  const openMenu = useCallback(() => {
    if (disabled) return;
    setHighlight(0);
    setOpen(true);
  }, [disabled]);

  const close = useCallback(() => setOpen(false), []);

  const { style } = useFloatingPosition({
    open,
    triggerRef: btnRef,
    floatingRef: menuRef,
    placement: "bottom-start",
    offset: 4,
    matchWidth: true,
  });

  useEffect(() => {
    if (!open) return;
    const onPointerDown = (e: PointerEvent) => {
      const t = e.target as Node;
      if (!btnRef.current?.contains(t) && !menuRef.current?.contains(t)) close();
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") close();
    };
    window.addEventListener("pointerdown", onPointerDown, true);
    window.addEventListener("keydown", onKey);
    return () => {
      window.removeEventListener("pointerdown", onPointerDown, true);
      window.removeEventListener("keydown", onKey);
    };
  }, [open, close]);

  const toggle = (value: string) => {
    onChange(
      selected.has(value)
        ? values.filter((v) => v !== value)
        : [...values, value],
    );
  };

  const selectAll = () => onChange(options.map((o) => o.value));
  const clearAll = () => onChange([]);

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
      <button
        ref={btnRef}
        type="button"
        disabled={disabled}
        onClick={() => (open ? close() : openMenu())}
        onKeyDown={onTriggerKey}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-invalid={error ? true : undefined}
        aria-describedby={error ? errId : undefined}
        className={`w-full h-8 px-3 rounded-ds-sm border flex items-center justify-between gap-2 text-[13px] transition-colors duration-ds-fast ease-ds-out ds-focus-ring ${
          disabled
            ? "bg-ds-bg-disabled border-ds-line text-ds-text-disabled cursor-not-allowed"
            : error
              ? "bg-ds-panel-2 border-ds-down text-ds-text-1 active:bg-ds-active"
              : open
                ? "bg-ds-panel border-ds-accent text-ds-text-1"
                : "bg-ds-panel-2 border-ds-control-line text-ds-text-1 hover:border-ds-text-3/85 active:bg-ds-active"
        }`}
      >
        <span className="num truncate whitespace-nowrap">
          {label} ({values.length}/{options.length})
        </span>
        {!disabled && (
          <Icon
            name="chevron-down"
            size={14}
            className={`text-ds-text-3 transition-transform duration-ds-fast ease-ds-out ${
              open ? "rotate-180" : ""
            }`}
          />
        )}
      </button>
      {error && (
        <span id={errId} className="mt-1 block text-xs text-ds-down">
          {error}
        </span>
      )}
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
                onClick={selectAll}
                disabled={allSelected}
                className="text-xs text-ds-accent hover:underline disabled:text-ds-text-disabled disabled:no-underline rounded-ds-xs ds-focus-ring"
              >
                全选
              </button>
              <button
                type="button"
                onClick={clearAll}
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
                      ? "bg-ds-hover-strong"
                      : isChecked
                        ? "bg-ds-accent-soft/14"
                        : ""
                  }`}
                >
                  <span
                    aria-hidden="true"
                    className={`w-4 h-4 shrink-0 rounded-ds-xs border flex items-center justify-center transition-colors duration-ds-fast ${
                      isChecked
                        ? "bg-ds-accent border-ds-accent text-ds-accent-contrast"
                        : "bg-ds-panel border-ds-control-line"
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
