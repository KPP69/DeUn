import type { ReactNode } from "react";
import Tooltip from "./Tooltip";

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
  tooltip,
}: {
  title: string;
  value: string;
  sub?: string;
  tone?: Tone;
  /** Compact variant: tighter padding and smaller text (account overview). */
  compact?: boolean;
  /** Optional hover breakdown tooltip rendered over the card. */
  tooltip?: ReactNode;
}) {
  const valueColor =
    tone === "profit" ? "text-ds-up" : tone === "loss" ? "text-ds-down" : "text-ds-text-1";
  const accentBorder =
    tone === "profit"
      ? "border-l-2 border-l-ds-up"
      : tone === "loss"
        ? "border-l-2 border-l-ds-down"
        : "";
  const card = (
    <div
      className={`w-full bg-ds-panel border border-ds-line rounded-ds-md shadow-ds-card flex flex-col items-start text-left min-w-0 ${accentBorder} ${
        compact ? "px-3 py-2" : "px-4 py-3"
      }`}
    >
      <div className="text-xs text-ds-text-2 truncate max-w-full" title={title}>{title}</div>
      <div
        className={`num font-semibold tracking-tight mt-1 truncate max-w-full ${
          compact ? "text-base" : "text-xl"
        } ${valueColor}`}
        title={value}
      >
        {value}
      </div>
      {sub && <div className="text-xs text-ds-text-3 mt-1 truncate max-w-full" title={sub}>{sub}</div>}
    </div>
  );
  return tooltip ? <Tooltip content={tooltip}>{card}</Tooltip> : card;
}
