import React from "react";

/**
 * Compact left-aligned paired value display (`left / right` or `left → right`)
 * using tabular monospace numerals (`.num`).
 */
export default function SplitPair({
  left,
  right,
  leftClassName = "",
  rightClassName = "",
  separator = "/",
  className = "",
}: {
  left: React.ReactNode;
  right: React.ReactNode;
  leftClassName?: string;
  rightClassName?: string;
  separator?: string;
  className?: string;
}) {
  return (
    <span
      className={`inline-flex items-baseline gap-1 num whitespace-nowrap text-left ${className}`}
    >
      <span className={leftClassName}>{left}</span>
      <span className="text-ds-text-3 select-none">{separator}</span>
      <span className={rightClassName}>{right}</span>
    </span>
  );
}
