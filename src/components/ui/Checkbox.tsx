import React from "react";
import Icon from "./Icon";

export type CheckboxProps = Omit<React.InputHTMLAttributes<HTMLInputElement>, "type"> & {
  label?: React.ReactNode;
  error?: boolean;
};

/**
 * Native checkbox with a custom look: appearance-none box, accent
 * fill + 1.5px Check icon when checked, control-line border, focus-visible
 * ring, disabled uses disabled tokens.
 */
export default function Checkbox({ label, error = false, className = "", ...rest }: CheckboxProps) {
  return (
    <label className={`inline-flex items-center gap-2 cursor-pointer text-[13px] text-ds-text-1 ${className}`}>
      <span className="relative inline-flex h-4 w-4 shrink-0">
        <input
          type="checkbox"
          aria-invalid={error || undefined}
          className={`peer h-4 w-4 appearance-none rounded-ds-xs border bg-ds-panel-2 transition-[transform,background-color,border-color] duration-ds-press ease-ds-out enabled:active:scale-[0.95] hover:border-ds-text-3 checked:bg-ds-accent checked:border-ds-accent checked:hover:border-ds-accent ds-focus-ring disabled:cursor-not-allowed disabled:border-ds-line disabled:bg-ds-bg-disabled disabled:checked:bg-ds-text-disabled disabled:hover:border-ds-line ${
            error ? "border-ds-down" : "border-ds-control-line"
          }`}
          {...rest}
        />
        <Icon
          name="check"
          size={12}
          className="pointer-events-none absolute inset-0 m-auto text-ds-accent-contrast opacity-0 peer-checked:opacity-100 transition-opacity duration-ds-fast"
        />
      </span>
      {label}
    </label>
  );
}
