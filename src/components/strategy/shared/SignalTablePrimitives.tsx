import { useEffect, useRef, type KeyboardEvent, type MutableRefObject } from "react";

export function VirtualSpacerRow({
  colSpan,
  height,
}: {
  colSpan: number;
  height: number;
}) {
  if (height <= 0) return null;
  return (
    <tr aria-hidden="true">
      <td colSpan={colSpan} style={{ height, padding: 0, border: 0 }} />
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

export function useFocusSymbolScroll<T extends { symbol: string }>(
  rows: readonly T[],
  focusSymbol: string | null | undefined,
  scrollToIndex: (idx: number) => void,
  setExpandedSymbol: (sym: string) => void,
  predicate?: (row: T) => boolean,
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
    const idx = rows.findIndex(
      (r) => (predicate ? predicate(r) : true) && r.symbol.toUpperCase() === key,
    );
    if (idx < 0) return;
    const match = rows[idx];
    appliedFocusRef.current = key;
    setExpandedSymbol(match.symbol);
    scrollToIndex(idx);
    requestAnimationFrame(() => {
      rowRefs.current.get(match.symbol)?.scrollIntoView?.({ block: "center" });
    });
  }, [focusSymbol, rows, scrollToIndex, setExpandedSymbol, predicate]);

  return rowRefs;
}
