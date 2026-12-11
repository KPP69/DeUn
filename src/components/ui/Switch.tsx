import React from "react";

/**
 * Toggle switch: a button with role="switch", so Enter/Space
 * toggle it natively and screen readers announce the state. On =
 * accent track, off = recessed track with a control-line border;
 * disabled uses the disabled background/border tokens (never opacity-50).
 * Sizes: sm (list rows, w-9 h-5) / lg (prominent toggles, w-11 h-6).
 */
export default function Switch({
  checked,
  onChange,
  disabled = false,
  size = "sm",
  label,
}: {
  checked: boolean;
  onChange: (next: boolean) => void;
  disabled?: boolean;
  size?: "sm" | "lg";
  /** Accessible name, e.g. the strategy id or setting name. */
  label: string;
}) {
  const track = size === "sm" ? "h-5 w-9" : "h-6 w-11";
  const knob =
    size === "sm"
      ? `h-3.5 w-3.5 ${checked ? "translate-x-4" : "translate-x-0"}`
      : `h-[18px] w-[18px] ${checked ? "translate-x-5" : "translate-x-0"}`;
  const trackColors = disabled
    ? "border-ds-line bg-ds-bg-disabled cursor-not-allowed"
    : checked
      ? "border-ds-accent bg-ds-accent hover:bg-ds-accent-hover active:bg-ds-accent-hover"
      : "border-ds-control-line bg-ds-panel-2 hover:border-ds-text-3 active:bg-ds-bg-2";
  return (
    <button
      type="button"
      role="switch"
      aria-checked={checked}
      aria-label={label}
      disabled={disabled}
      onClick={() => onChange(!checked)}
      className={`${track} inline-flex shrink-0 items-center rounded-ds-pill border px-0.5 transition-[transform,background-color,border-color] duration-ds-normal ease-ds-out enabled:active:scale-[0.96] ds-focus-ring ${trackColors}`}
    >
      <span
        className={`${knob} rounded-ds-pill transition-transform duration-ds-normal ease-ds-out ${
          disabled ? "bg-ds-text-disabled/50" : "bg-ds-panel shadow-ds-card"
        }`}
      />
    </button>
  );
}
