import React from "react";

type Tone = "default" | "profit" | "loss";

/**
 * Left-aligned compact metric card: title, value and helper line,
 * aligned with the left scan line of tables below.
 * Values always use tabular numerals so live updates do not jitter.
 */
export default function StatCard({
  title,
  value,
  sub,
  tone = "default",
  compact = false,
  change,
}: {
  title: string;
  value: string;
  sub?: string;
  tone?: Tone;
  /** Compact variant: tighter padding and smaller text (account overview). */
  compact?: boolean;
  /** Optional change line, e.g. "+2.4% 今日" — colored up / down. */
  change?: { text: string; tone: "up" | "down" };
}) {
  const valueColor =
    tone === "profit" ? "text-ds-up" : tone === "loss" ? "text-ds-down" : "text-ds-text-1";
  const accentBorder =
    tone === "profit"
      ? "border-l-2 border-l-ds-up"
      : tone === "loss"
        ? "border-l-2 border-l-ds-down"
        : "";
  return (
    <div
      className={`bg-ds-panel border border-ds-line hover:border-ds-line-strong/90 transition-colors duration-ds-fast rounded-ds-md shadow-ds-card flex flex-col items-start text-left ${accentBorder} ${
        compact ? "px-3 py-2" : "px-4 py-3"
      }`}
    >
      <div className="text-xs text-ds-text-2 tracking-[0.01em]">{title}</div>
      <div
        className={`num font-semibold tracking-tight leading-snug mt-1 ${
          compact ? "text-[17px]" : "text-xl"
        } ${valueColor}`}
      >
        {value}
      </div>
      {change && (
        <div className={`num text-xs mt-1 ${change.tone === "up" ? "text-ds-up" : "text-ds-down"}`}>
          {change.text}
        </div>
      )}
      {sub && <div className="num text-xs text-ds-text-3 mt-1">{sub}</div>}
    </div>
  );
}
