import React from "react";
import Spinner from "./Spinner";

type Variant =
  | "primary"
  | "secondary"
  | "danger"
  | "danger-solid"
  | "ghost"
  | "ghost-danger";
type Size = "sm" | "md";

// Controls are 32px tall (md) with 6px radius (rounded-ds-sm); table actions use sm (28px).
// Disabled uses the disabled tokens (never just opacity, so the label
// stays legible); focus uses the shared .ds-focus-ring utility, keyboard-only
// (focus-visible) so mouse clicks do not draw a ring.
// Loading keeps the label in the layout (invisible) and centers a
// spinner over it, so the width never jumps.
const base =
  "relative inline-flex shrink-0 whitespace-nowrap items-center justify-center font-medium transition-[transform,background-color,border-color,color] duration-ds-press ease-ds-out enabled:active:scale-[0.97] disabled:bg-ds-bg-disabled disabled:text-ds-text-disabled disabled:border-ds-line/50 disabled:cursor-not-allowed ds-focus-ring";

const variants: Record<Variant, string> = {
  primary:
    "bg-ds-accent text-ds-accent-contrast hover:bg-ds-accent-hover active:bg-ds-accent/85",
  secondary:
    "border border-ds-control-line bg-ds-panel-2 text-ds-text-1 hover:bg-ds-hover-strong active:bg-ds-active",
  danger:
    "border border-ds-down/35 bg-ds-down/12 text-ds-down hover:bg-ds-down/22 hover:border-ds-down/55 active:bg-ds-down/30",
  "danger-solid":
    "bg-ds-down text-ds-down-contrast hover:bg-ds-down-hover active:bg-ds-down/85",
  ghost:
    "text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover active:bg-ds-active",
  "ghost-danger":
    "text-ds-down/85 hover:text-ds-down hover:bg-ds-down/12 active:bg-ds-down/20",
};

const sizes: Record<Size, string> = {
  sm: "h-7 px-2.5 text-xs rounded-ds-sm",
  md: "h-8 px-3.5 text-[13px] rounded-ds-sm",
};

export type ButtonProps = React.ButtonHTMLAttributes<HTMLButtonElement> & {
  variant?: Variant;
  size?: Size;
  /** Loading disables the button and shows an inline spinner; the
   * label stays in the layout so the width does not jump. */
  loading?: boolean;
};

export default function Button({
  variant = "primary",
  size = "md",
  loading = false,
  disabled,
  children,
  className = "",
  ...rest
}: ButtonProps) {
  return (
    <button
      disabled={disabled || loading}
      aria-busy={loading || undefined}
      className={`${base} ${variants[variant]} ${sizes[size]} ${className}`}
      {...rest}
    >
      <span className={`inline-flex items-center ${loading ? "invisible" : ""}`}>{children}</span>
      {loading && (
        <span className="absolute inset-0 flex items-center justify-center">
          <Spinner />
        </span>
      )}
    </button>
  );
}

/** Bare interactive button primitive for custom chrome (sidebar, tabs, close icons) outside `ui/`. */
export function UnstyledButton({
  type = "button",
  ...rest
}: React.ButtonHTMLAttributes<HTMLButtonElement>) {
  return <button type={type} {...rest} />;
}
