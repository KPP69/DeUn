import { useRef } from "react";

export type SegmentedOption = { value: string; label: string; count?: number | string; reserveCount?: boolean };

/**
 * Segmented control (F5.1a): 2+ options in one pill group, the one
 * place a view / segment switch lives (DataPage view toggle,
 * TradingPage 持仓/记录）. Roving tabindex — Tab lands on the
 * selected option; ←/→ moves focus (wrapping); Enter / Space
 * selects the focused option.
 */
export default function SegmentedControl({
  options,
  value,
  onChange,
  ariaLabel,
  disabled = false,
}: {
  options: SegmentedOption[];
  value: string;
  onChange: (value: string) => void;
  /** Accessible name for the group (e.g. "视图切换"). */
  ariaLabel: string;
  disabled?: boolean;
}) {
  const btnRefs = useRef<(HTMLButtonElement | null)[]>([]);
  const focusOption = (i: number) => {
    const n = options.length;
    btnRefs.current[(i + n) % n]?.focus();
  };
  return (
    <div
      role="radiogroup"
      aria-label={ariaLabel}
      aria-disabled={disabled || undefined}
      className="inline-flex h-8 items-center rounded-ds-sm border border-ds-line bg-ds-panel p-0.5"
    >
      {options.map((o, i) => {
        const selected = o.value === value;
        return (
          <button
            key={o.value}
            ref={(el) => {
              btnRefs.current[i] = el;
            }}
            type="button"
            role="radio"
            aria-checked={selected}
            disabled={disabled}
            tabIndex={selected ? 0 : -1}
            onClick={() => onChange(o.value)}
            onKeyDown={(e) => {
              if (e.key === "ArrowRight") {
                e.preventDefault();
                focusOption(i + 1);
              } else if (e.key === "ArrowLeft") {
                e.preventDefault();
                focusOption(i - 1);
              } else if (e.key === "Enter" || e.key === " ") {
                e.preventDefault();
                onChange(o.value);
              }
            }}
            className={`h-full px-3 rounded-ds-xs text-[13px] inline-flex items-center gap-1.5 whitespace-nowrap transition-[transform,color,background-color] duration-ds-press ease-ds-out enabled:active:scale-[0.98] ds-focus-ring disabled:cursor-not-allowed disabled:bg-ds-bg-disabled disabled:text-ds-text-disabled ${
              selected
                ? "bg-ds-panel-2 text-ds-text-1 font-medium"
                : "text-ds-text-2 hover:text-ds-text-1"
            }`}
          >
            <span>{o.label}</span>
            {(o.count != null || o.reserveCount) && (
              <span
                className={`num text-xs inline-block min-w-[4ch] text-left ${
                  selected ? "text-ds-accent" : "text-ds-text-3"
                }`}
                aria-hidden={o.count == null || undefined}
              >
                {o.count ?? ""}
              </span>
            )}
          </button>
        );
      })}
    </div>
  );
}
