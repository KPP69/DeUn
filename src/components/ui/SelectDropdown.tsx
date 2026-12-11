import React, { useCallback, useEffect, useId, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";
import Icon from "./Icon";
import { useFloatingPosition } from "./useFloatingPosition";
import { pushEscape } from "../../lib/escapeStack";

export type SelectOption = { value: string; label: string };

/**
 * Portal-mounted SelectDropdown with automatic viewport collision flip,
 * `z-ds-popover`, rotating `chevron-down` Icon, optional search filter
 * (auto-enabled for >= 12 options), keyboard scroll-into-view, and external
 * scroll auto-close.
 */
export default function SelectDropdown({
  options,
  value,
  onChange,
  disabled = false,
  placeholder = "请选择",
  error,
  searchable,
}: {
  options: SelectOption[];
  value: string;
  onChange: (value: string) => void;
  disabled?: boolean;
  placeholder?: string;
  error?: string;
  searchable?: boolean;
}) {
  const errId = useId();
  const btnRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const searchRef = useRef<HTMLInputElement>(null);
  const optionRefs = useRef<Array<HTMLButtonElement | null>>([]);
  const [open, setOpen] = useState(false);
  const [highlight, setHighlight] = useState(0);
  const [query, setQuery] = useState("");

  const showSearch = searchable ?? options.length >= 12;
  const selected = options.find((o) => o.value === value);

  const visibleOptions = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!showSearch || !q) return options;
    return options.filter(
      (o) => o.label.toLowerCase().includes(q) || o.value.toLowerCase().includes(q),
    );
  }, [options, query, showSearch]);

  const openMenu = useCallback(() => {
    if (disabled) return;
    setQuery("");
    const idx = options.findIndex((o) => o.value === value);
    setHighlight(idx >= 0 ? idx : 0);
    setOpen(true);
  }, [disabled, options, value]);

  const close = useCallback(() => {
    setOpen(false);
    setQuery("");
  }, []);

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
    const onScroll = (e: Event) => {
      const t = e.target as Node | null;
      if (t && menuRef.current?.contains(t)) return;
      close();
    };
    const popEscape = pushEscape(close);
    window.addEventListener("pointerdown", onPointerDown, true);
    window.addEventListener("scroll", onScroll, true);
    return () => {
      popEscape();
      window.removeEventListener("pointerdown", onPointerDown, true);
      window.removeEventListener("scroll", onScroll, true);
    };
  }, [open, close]);

  useEffect(() => {
    if (!open || !showSearch) return;
    const id = requestAnimationFrame(() => searchRef.current?.focus({ preventScroll: true }));
    return () => cancelAnimationFrame(id);
  }, [open, showSearch]);

  useEffect(() => {
    if (!open) return;
    optionRefs.current[highlight]?.scrollIntoView?.({ block: "nearest" });
  }, [open, highlight, visibleOptions.length]);

  const handleNavKey = (e: React.KeyboardEvent) => {
    if (e.key === "ArrowDown") {
      e.preventDefault();
      if (visibleOptions.length > 0) {
        setHighlight((h) => Math.min(h + 1, visibleOptions.length - 1));
      }
    } else if (e.key === "ArrowUp") {
      e.preventDefault();
      if (visibleOptions.length > 0) {
        setHighlight((h) => Math.max(h - 1, 0));
      }
    } else if (e.key === "Enter") {
      e.preventDefault();
      const opt = visibleOptions[highlight];
      if (opt) {
        onChange(opt.value);
        close();
      }
    }
  };

  const onTriggerKey = (e: React.KeyboardEvent) => {
    if (disabled) return;
    if (!open && (e.key === "ArrowDown" || e.key === "ArrowUp")) {
      e.preventDefault();
      openMenu();
      return;
    }
    if (!open) return;
    handleNavKey(e);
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
        <span className={`truncate ${selected ? "" : "text-ds-text-3"}`}>
          {selected?.label ?? placeholder}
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
            style={style}
            className="fixed z-ds-popover bg-ds-panel-2 border border-ds-line-strong rounded-ds-md shadow-ds-popover overflow-hidden flex flex-col"
          >
            {showSearch && (
              <div className="shrink-0 p-1.5 border-b border-ds-line">
                <input
                  ref={searchRef}
                  type="text"
                  value={query}
                  onChange={(e) => {
                    setQuery(e.target.value);
                    setHighlight(0);
                  }}
                  onKeyDown={handleNavKey}
                  placeholder="搜索…"
                  aria-label="筛选选项"
                  className="w-full h-7 px-2 rounded-ds-xs border border-ds-control-line bg-ds-panel text-xs text-ds-text-1 placeholder:text-ds-text-3 outline-none focus:border-ds-accent"
                />
              </div>
            )}
            <div className="max-h-56 overflow-y-auto py-1">
              {visibleOptions.length === 0 ? (
                <div className="px-3 py-2 text-xs text-ds-text-3">无匹配项</div>
              ) : (
                visibleOptions.map((o, i) => (
                  <button
                    key={o.value}
                    ref={(el) => {
                      optionRefs.current[i] = el;
                    }}
                    type="button"
                    role="option"
                    tabIndex={-1}
                    aria-selected={o.value === value}
                    onMouseEnter={() => setHighlight(i)}
                    onClick={() => {
                      onChange(o.value);
                      close();
                    }}
                    className={`block w-full text-left px-3 py-1.5 text-[13px] transition-colors duration-ds-fast ${
                      i === highlight
                        ? "bg-ds-hover-strong"
                        : o.value === value
                          ? "bg-ds-accent-soft/14"
                          : ""
                    } ${o.value === value ? "font-medium text-ds-accent" : "text-ds-text-1"}`}
                  >
                    {o.label}
                  </button>
                ))
              )}
            </div>
          </div>,
          document.body,
        )}
    </span>
  );
}
