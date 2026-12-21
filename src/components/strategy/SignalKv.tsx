import type { ReactNode } from "react";

export function KvCard({
  title,
  children,
}: {
  title: string;
  children: ReactNode;
}) {
  return (
    <div className="rounded-ds-sm border border-ds-line bg-ds-panel p-3 space-y-1.5">
      <div className="text-xs font-semibold text-ds-text-1">{title}</div>
      {children}
    </div>
  );
}

export function KvRow({
  label,
  value,
  tone = "default",
}: {
  label: string;
  value: ReactNode;
  tone?: "default" | "muted" | "accent" | "up" | "down" | "warn" | "info";
}) {
  const valueCls =
    tone === "accent"
      ? "font-semibold text-ds-accent"
      : tone === "up"
        ? "font-semibold text-ds-up"
        : tone === "down"
          ? "font-semibold text-ds-down"
          : tone === "warn"
            ? "text-ds-warn"
            : tone === "info"
              ? "text-ds-info"
              : tone === "muted"
                ? "text-ds-text-2"
                : "text-ds-text-1";
  return (
    <div className="flex justify-between gap-2 text-xs">
      <span className="text-ds-text-3 shrink-0">{label}</span>
      <span className={`num truncate ${valueCls}`}>{value}</span>
    </div>
  );
}
