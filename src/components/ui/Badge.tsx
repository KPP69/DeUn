import React from "react";

type Tone = "up" | "down" | "warn" | "info" | "neutral";
type Variant = "status" | "tag";

const tones: Record<Tone, { cls: string; dot: string }> = {
  up: { cls: "text-ds-up border-ds-up/30 bg-ds-up-soft/10", dot: "bg-ds-up" },
  down: { cls: "text-ds-down border-ds-down/30 bg-ds-down-soft/10", dot: "bg-ds-down" },
  warn: { cls: "text-ds-warn border-ds-warn/30 bg-ds-warn-soft/10", dot: "bg-ds-warn" },
  info: { cls: "text-ds-info border-ds-info/30 bg-ds-info-soft/10", dot: "bg-ds-info" },
  neutral: { cls: "text-ds-text-1 border-ds-line-strong bg-ds-bg-2/70", dot: "bg-ds-text-3" },
};

export default function Badge({
  tone = "neutral",
  size = "sm",
  variant = "status",
  className = "",
  children,
}: {
  tone?: Tone;
  /** sm is the default (min-h-5, 11px); md is min-h-6, 12px. */
  size?: "sm" | "md";
  /** "status" = pill with live indicator dot; "tag" = compact square-ish label without dot. */
  variant?: Variant;
  className?: string;
  children: React.ReactNode;
}) {
  const t = tones[tone];
  const shape = variant === "tag" ? "rounded-ds-xs" : "rounded-full";
  return (
    <span
      className={`inline-flex items-center gap-1 min-w-0 whitespace-nowrap ${shape} border leading-normal ${
        size === "md" ? "min-h-6 py-0.5 px-2 text-xs" : "min-h-5 py-0.5 px-1.5 text-[11px]"
      } ${t.cls} ${className}`}
    >
      {variant === "status" && (
        <span className={`inline-block w-[5px] h-[5px] rounded-full shrink-0 ${t.dot}`} />
      )}
      <span className="min-w-0 truncate">{children}</span>
    </span>
  );
}
