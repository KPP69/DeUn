import React, { useCallback, useEffect, useId, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";
import Icon from "./Icon";
import { useFloatingPosition } from "./useFloatingPosition";
import { pushEscape } from "../../lib/escapeStack";

export type SelectOption = { value: string; label: string; disabled?: boolean; title?: string };

export function useDropdownMenu({
  disabled,
  closeOnScroll = false,
  onOpen,
  onClose,
}: {
  disabled: boolean;
  closeOnScroll?: boolean;
  onOpen?: () => void;
  onClose?: () => void;
}) {
  const errId = useId();
  const btnRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [highlight, setHighlight] = useState(0);

  const openMenu = useCallback(() => {
    if (disabled) return;
    onOpen?.();
    setOpen(true);
  }, [disabled, onOpen]);

  const close = useCallback(() => {
    setOpen(false);
    onClose?.();
  }, [onClose]);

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
    const onScroll = closeOnScroll
      ? (e: Event) => {
          const t = e.target as Node | null;
          if (!t || !menuRef.current?.contains(t)) close();
        }
      : null;
    const popEscape = pushEscape(close);
    window.addEventListener("pointerdown", onPointerDown, true);
    if (onScroll) window.addEventListener("scroll", onScroll, true);
    return () => {
      popEscape();
      window.removeEventListener("pointerdown", onPointerDown, true);
      if (onScroll) window.removeEventListener("scroll", onScroll, true);
    };
  }, [open, close, closeOnScroll]);

  return { errId, btnRef, menuRef, open, highlight, setHighlight, openMenu, close, style };
}

export function DropdownPortal({
  open,
  disabled,
  menuRef,
  style,
  multi = false,
  className = "",
  children,
}: {
  open: boolean;
  disabled: boolean;
  menuRef: React.RefObject<HTMLDivElement>;
  style: React.CSSProperties;
  multi?: boolean;
  className?: string;
  children: React.ReactNode;
}) {
  if (!open || disabled || typeof document === "undefined") return null;
  return createPortal(
    <div
      ref={menuRef}
      role="listbox"
      aria-multiselectable={multi || undefined}
      style={style}
      className={`fixed z-ds-popover bg-ds-panel-2 border border-ds-line-strong rounded-ds-md shadow-ds-popover ${className}`}
    >
      {children}
    </div>,
    document.body,
  );
}

export function DropdownTrigger({
  btnRef,
  errId,
  open,
  disabled,
  error,
  label,
  muted = false,
  onToggle,
  onKeyDown,
}: {
  btnRef: React.RefObject<HTMLButtonElement>;
  errId: string;
  open: boolean;
  disabled: boolean;
  error?: string;
  label: string;
  muted?: boolean;
  onToggle: () => void;
  onKeyDown: (e: React.KeyboardEvent) => void;
}) {
  const toneCls = disabled
    ? "bg-ds-bg-disabled border-ds-line text-ds-text-disabled cursor-not-allowed"
    : error
      ? "bg-ds-panel-2 border-ds-down text-ds-text-1 active:bg-ds-active"
      : "bg-ds-panel-2 border-ds-control-line text-ds-text-1 hover:border-ds-text-3 active:bg-ds-active";
  return (
    <>
      <button
        ref={btnRef}
        type="button"
        disabled={disabled}
        onClick={onToggle}
        onKeyDown={onKeyDown}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-invalid={error ? true : undefined}
        aria-describedby={error ? errId : undefined}
        className={`w-full h-8 px-3 rounded-ds-sm border flex items-center justify-between gap-2 text-[13px] transition-colors duration-ds-fast ease-ds-out ds-focus-ring ${toneCls}`}
      >
        <span className={`truncate whitespace-nowrap ${muted ? "text-ds-text-3" : ""}`}>{label}</span>
        {!disabled && (
          <Icon
            name="chevron-down"
            size={14}
            className={`text-ds-text-3 transition-transform duration-ds-fast ease-ds-out ${open ? "rotate-180" : ""}`}
          />
        )}
      </button>
      {error && <span id={errId} className="mt-1 block text-xs text-ds-down">{error}</span>}
    </>
  );
}

function nextEnabledIndex(
  cur: number,
  step: 1 | -1,
  count: number,
  isDisabled?: (index: number) => boolean,
): number {
  if (count <= 0) return 0;
  let next = cur + step;
  while (next >= 0 && next < count) {
    if (!isDisabled?.(next)) return next;
    next += step;
  }
  return cur;
}

export function handleDropdownListKey(
  e: React.KeyboardEvent,
  opts: {
    open: boolean;
    disabled: boolean;
    count: number;
    setHighlight: React.Dispatch<React.SetStateAction<number>>;
    openMenu: () => void;
    onConfirm: () => void;
    confirmSpace?: boolean;
    isDisabled?: (index: number) => boolean;
  },
) {
  if (opts.disabled) return;
  if (!opts.open) {
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault();
      opts.openMenu();
    }
    return;
  }
  if (e.key === "ArrowDown" && opts.count > 0) {
    e.preventDefault();
    opts.setHighlight((h) => nextEnabledIndex(h, 1, opts.count, opts.isDisabled));
  } else if (e.key === "ArrowUp" && opts.count > 0) {
    e.preventDefault();
    opts.setHighlight((h) => nextEnabledIndex(h, -1, opts.count, opts.isDisabled));
  } else if (e.key === "Enter" || (opts.confirmSpace && e.key === " ")) {
    e.preventDefault();
    opts.onConfirm();
  }
}

/**
 * Portal-mounted SelectDropdown with viewport collision flip, `z-ds-popover`,
 * rotating `chevron-down` Icon, optional search filter (auto-enabled >= 12),
 * keyboard scroll-into-view, and external scroll auto-close.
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
  const searchRef = useRef<HTMLInputElement>(null);
  const optionRefs = useRef<Array<HTMLButtonElement | null>>([]);
  const [query, setQuery] = useState("");
  const showSearch = searchable ?? options.length >= 12;
  const selected = options.find((o) => o.value === value);

  const filterOptions = useCallback(
    (rawQuery: string) => {
      const q = rawQuery.trim().toLowerCase();
      return !showSearch || !q
        ? options
        : options.filter((o) => o.label.toLowerCase().includes(q) || o.value.toLowerCase().includes(q));
    },
    [options, showSearch],
  );
  const visibleOptions = useMemo(() => filterOptions(query), [filterOptions, query]);

  const { errId, btnRef, menuRef, open, highlight, setHighlight, openMenu, close, style } =
    useDropdownMenu({
      disabled,
      closeOnScroll: true,
      onOpen: useCallback(() => {
        setQuery("");
        const idx = options.findIndex((o) => o.value === value && !o.disabled);
        const firstEnabled = options.findIndex((o) => !o.disabled);
        setHighlight(idx >= 0 ? idx : firstEnabled >= 0 ? firstEnabled : 0);
      }, [options, value]),
      onClose: useCallback(() => setQuery(""), []),
    });

  useEffect(() => {
    if (!open || !showSearch) return;
    const id = requestAnimationFrame(() => searchRef.current?.focus({ preventScroll: true }));
    return () => cancelAnimationFrame(id);
  }, [open, showSearch]);

  useEffect(() => {
    if (open) optionRefs.current[highlight]?.scrollIntoView?.({ block: "nearest" });
  }, [open, highlight, visibleOptions.length]);

  const confirmHighlighted = () => {
    const opt = visibleOptions[highlight];
    if (opt && !opt.disabled) {
      onChange(opt.value);
      close();
    }
  };
  const keyOpts = {
    disabled,
    count: visibleOptions.length,
    setHighlight,
    openMenu,
    onConfirm: confirmHighlighted,
    isDisabled: (i: number) => Boolean(visibleOptions[i]?.disabled),
  };

  return (
    <span className="block">
      <DropdownTrigger
        btnRef={btnRef}
        errId={errId}
        open={open}
        disabled={disabled}
        error={error}
        label={selected?.label ?? placeholder}
        muted={!selected}
        onToggle={() => (open ? close() : openMenu())}
        onKeyDown={(e) => handleDropdownListKey(e, { ...keyOpts, open })}
      />
      <DropdownPortal open={open} disabled={disabled} menuRef={menuRef} style={style} className="overflow-hidden flex flex-col">
        {showSearch && (
          <div className="shrink-0 p-1.5 border-b border-ds-line">
            <input
              ref={searchRef}
              type="text"
              value={query}
              onChange={(e) => {
                const nextQuery = e.target.value;
                setQuery(nextQuery);
                const nextVisible = filterOptions(nextQuery);
                const firstEnabled = nextVisible.findIndex((o) => !o.disabled);
                setHighlight(firstEnabled >= 0 ? firstEnabled : 0);
              }}
              onKeyDown={(e) => handleDropdownListKey(e, { ...keyOpts, open: true })}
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
            visibleOptions.map((o, i) => {
              const active = o.value === value;
              const optDisabled = Boolean(o.disabled);
              return (
                <button
                  key={o.value}
                  ref={(el) => {
                    optionRefs.current[i] = el;
                  }}
                  type="button"
                  role="option"
                  tabIndex={-1}
                  disabled={optDisabled}
                  aria-disabled={optDisabled || undefined}
                  aria-selected={active}
                  title={o.title}
                  onMouseEnter={() => {
                    if (!optDisabled) setHighlight(i);
                  }}
                  onClick={() => {
                    if (optDisabled) return;
                    onChange(o.value);
                    close();
                  }}
                  className={`block w-full text-left px-3 py-1.5 text-[13px] transition-colors duration-ds-fast ${
                    optDisabled
                      ? "text-ds-text-3 opacity-55 cursor-not-allowed"
                      : `text-ds-text-1 ${i === highlight ? "bg-ds-hover" : active ? "bg-ds-accent-soft/10" : ""}`
                  } ${active ? "font-medium" : ""}`}
                >
                  {o.label}
                </button>
              );
            })
          )}
        </div>
      </DropdownPortal>
    </span>
  );
}
