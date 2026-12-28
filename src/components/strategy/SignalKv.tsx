import type { ReactNode } from "react";

export function KvCard({
  title,
  sub,
  children,
}: {
  title: string;
  sub?: string;
  children: ReactNode;
}) {
  return (
    <div className="rounded-ds-sm border border-ds-line bg-ds-panel p-3 space-y-1.5 text-left min-w-0">
      <div className="flex items-baseline gap-2 pb-1.5 border-b border-ds-line/65 min-w-0">
        <span className="text-xs font-semibold text-ds-text-1 shrink-0">{title}</span>
        {sub && <span className="text-[11px] text-ds-text-3 truncate">{sub}</span>}
      </div>
      {children}
    </div>
  );
}

export function KvRow({
  label,
  value,
  tone = "default",
  title,
}: {
  label: string;
  value: ReactNode;
  tone?: "default" | "muted" | "accent" | "up" | "down" | "warn" | "info";
  title?: string;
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
                ? "text-ds-text-3"
                : "text-ds-text-1";
  return (
    <div className="grid grid-cols-[minmax(80px,auto)_1fr] items-baseline gap-x-2.5 text-xs text-left min-w-0">
      <span className="text-ds-text-3 shrink-0">{label}</span>
      <span className={`num break-words leading-snug min-w-0 ${valueCls}`} title={title ?? (typeof value === "string" ? value : undefined)}>
        {value}
      </span>
    </div>
  );
}
