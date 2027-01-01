import { useEffect, useRef, type KeyboardEvent, type MutableRefObject, type ReactNode } from "react";
import { Icon } from "../../ui";

export function VirtualSpacerRow({ colSpan, height }: { colSpan: number; height: number }) {
  return (
    <tr aria-hidden="true">
      <td colSpan={colSpan} style={{ height: Math.max(0, height), padding: 0, border: 0 }} />
    </tr>
  );
}

export function EmptyTableRow({
  colSpan,
  message,
  className = "py-10 text-center text-xs text-ds-text-3",
}: {
  colSpan: number;
  message: string;
  className?: string;
}) {
  return (
    <tr>
      <td colSpan={colSpan} className={className}>
        {message}
      </td>
    </tr>
  );
}

export function expandRowKeyDown(e: KeyboardEvent, onToggle: () => void) {
  if (e.key === "Enter" || e.key === " ") {
    e.preventDefault();
    onToggle();
  }
}

export function ExpandableChevronCell({
  expanded,
  label,
  title,
  textClassName = "font-semibold text-xs text-ds-text-1 num truncate",
}: {
  expanded: boolean;
  label: string;
  title?: string;
  textClassName?: string;
}) {
  return (
    <span className="inline-flex items-center gap-1.5 max-w-full min-w-0">
      <Icon name={expanded ? "chevron-down" : "chevron-right"} size={12} className="text-ds-text-3 shrink-0" />
      <span className={textClassName} title={title}>{label}</span>
    </span>
  );
}

const VERDICT_TONE_CLS = {
  up: "border-ds-line border-l-2 border-l-ds-up bg-ds-panel text-ds-text-1",
  info: "border-ds-line border-l-2 border-l-ds-info bg-ds-panel text-ds-text-1",
  warn: "border-ds-line border-l-2 border-l-ds-warn bg-ds-panel text-ds-text-1",
} as const;

export function VerdictBanner({
  tone,
  children,
  className = "",
}: {
  tone: "up" | "info" | "warn";
  children: ReactNode;
  className?: string;
}) {
  return (
    <div className={`rounded-ds-sm border px-3 py-2 text-xs ${VERDICT_TONE_CLS[tone]} ${className}`}>
      {children}
    </div>
  );
}

export function SignalKpiTile({
  label,
  title,
  className = "rounded-ds-md border border-ds-line bg-ds-panel px-3 py-2 min-w-0",
  children,
}: {
  label: string;
  title?: string;
  className?: string;
  children: ReactNode;
}) {
  return (
    <div className={className} title={title}>
      <div className="text-xs text-ds-text-3">{label}</div>
      {children}
    </div>
  );
}

export type SignalColumnSpec = { label: string; title?: string; className?: string; colClassName?: string };

export function SignalTableShell({
  containerRef,
  onScroll,
  columns,
  theadClassName = "",
  headerRowClassName = "bg-ds-panel-2 text-[11px] font-medium text-ds-text-3",
  tableClassName = "w-full text-left border-separate border-spacing-0 text-xs [&_tbody>tr>td]:border-b [&_tbody>tr>td]:border-ds-line/60",
  wrapperClassName = "flex-1 min-h-0 flex flex-col rounded-ds-md border border-ds-line bg-ds-panel overflow-hidden",
  scrollClassName = "flex-1 min-h-0 overflow-auto",
  useColGroup = false,
  disableVirtualization = false,
  children,
}: {
  containerRef: React.RefObject<HTMLDivElement>;
  onScroll: React.UIEventHandler<HTMLDivElement>;
  columns: readonly SignalColumnSpec[];
  theadClassName?: string;
  headerRowClassName?: string;
  tableClassName?: string;
  wrapperClassName?: string;
  scrollClassName?: string;
  useColGroup?: boolean;
  disableVirtualization?: boolean;
  children: ReactNode;
}) {
  return (
    <div className={wrapperClassName}>
      <div
        ref={containerRef}
        onScroll={onScroll}
        data-virtualized={disableVirtualization ? "false" : undefined}
        className={`${scrollClassName} [overflow-anchor:none]`}
      >
        <table className={tableClassName}>
          {useColGroup && (
            <colgroup>
              {columns.map((c) => (
                <col key={c.label} className={c.colClassName} />
              ))}
            </colgroup>
          )}
          <thead className={theadClassName}>
            <tr className={headerRowClassName}>
              {columns.map((c) => (
                <th
                  key={c.label}
                  title={c.title}
                  className={`sticky top-0 z-10 bg-ds-panel-2 border-b border-ds-line ${c.className ?? ""}`}
                >
                  {c.label}
                </th>
              ))}
            </tr>
          </thead>
          {children}
        </table>
      </div>
    </div>
  );
}

export function useFocusSymbolScroll<T extends { symbol: string }>(
  rows: readonly T[],
  focusSymbol: string | null | undefined,
  scrollToIndex: (idx: number) => void,
  setExpandedSymbol: (sym: string) => void,
  predicate?: (row: T) => boolean,
  containerRef?: React.RefObject<HTMLDivElement | null>,
): MutableRefObject<Map<string, HTMLTableRowElement>> {
  const appliedFocusRef = useRef<string | null>(null);
  const rowRefs = useRef<Map<string, HTMLTableRowElement>>(new Map());

  useEffect(() => {
    if (!focusSymbol) {
      appliedFocusRef.current = null;
      return;
    }
    const key = focusSymbol.toUpperCase();
    if (appliedFocusRef.current === key) return;
    const idx = rows.findIndex((r) => (predicate ? predicate(r) : true) && r.symbol.toUpperCase() === key);
    if (idx < 0) return;
    const match = rows[idx];
    setExpandedSymbol(match.symbol);
    scrollToIndex(idx);
    const rafId = requestAnimationFrame(() => {
      appliedFocusRef.current = key;
      const container = containerRef?.current;
      const row = rowRefs.current.get(match.symbol);
      if (!container || !row) return;
      const containerRect = container.getBoundingClientRect();
      const rowRect = row.getBoundingClientRect();
      const targetTop =
        container.scrollTop +
        (rowRect.top - containerRect.top) -
        Math.max(0, (container.clientHeight - rowRect.height) / 2);
      container.scrollTop = Math.max(0, targetTop);
    });
    return () => cancelAnimationFrame(rafId);
  }, [focusSymbol, rows, scrollToIndex, setExpandedSymbol, predicate, containerRef]);

  return rowRefs;
}
