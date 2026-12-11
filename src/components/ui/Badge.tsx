import React from "react";

type Tone = "up" | "down" | "warn" | "info" | "neutral";
type Variant = "status" | "tag";

const tones: Record<Tone, { cls: string; dot: string }> = {
  up: { cls: "text-ds-up border-ds-up/35 bg-ds-up-soft/12", dot: "bg-ds-up" },
  down: { cls: "text-ds-down border-ds-down/35 bg-ds-down-soft/12", dot: "bg-ds-down" },
  warn: { cls: "text-ds-warn border-ds-warn/35 bg-ds-warn-soft/12", dot: "bg-ds-warn" },
  info: { cls: "text-ds-info border-ds-info/35 bg-ds-info-soft/12", dot: "bg-ds-info" },
  neutral: { cls: "text-ds-text-2 border-ds-line-strong/80 bg-ds-panel-2", dot: "bg-ds-text-3" },
};

export default function Badge({
  tone = "neutral",
  size = "sm",
  variant = "status",
  children,
}: {
  tone?: Tone;
  /** sm is the default (h-5, 11px); md is h-6, 12px. */
  size?: "sm" | "md";
  /** "status" = pill with live indicator dot; "tag" = compact square-ish label without dot. */
  variant?: Variant;
  children: React.ReactNode;
}) {
  const t = tones[tone];
  const shape = variant === "tag" ? "rounded-ds-xs" : "rounded-full";
  return (
    <span
      className={`inline-flex items-center gap-1 font-medium ${shape} border leading-none ${
        size === "md" ? "h-6 px-2 text-xs" : "h-5 px-1.5 text-xs"
      } ${t.cls}`}
    >
      {variant === "status" && (
        <span className={`inline-block w-[5px] h-[5px] rounded-full shrink-0 ${t.dot}`} />
      )}
      {children}
    </span>
  );
}
