import React, { useCallback, useEffect, useRef, useState } from "react";
import { computeFixedWindow, computeWindow } from "../../lib/virtualWindow";

const VIRTUAL_THRESHOLD = 60;
const VIRTUAL_EXIT_THRESHOLD = 48;
const OVERSCAN = 5;
const VIEWPORT_MAX_H = 560;
const ROW_ESTIMATE = 36;

function tagGroup(node: React.ReactNode, i: number): React.ReactNode {
  if (!React.isValidElement(node)) return node;
  const el = node as React.ReactElement<Record<string, unknown>>;
  if (el.type === React.Fragment) {
    const kids = React.Children.toArray(el.props.children as React.ReactNode);
    if (kids.length === 0) return node;
    const first = kids[0];
    if (!React.isValidElement(first)) return node;
    const tagged = React.cloneElement(first as React.ReactElement, {
      "data-vgroup": i,
    } as Record<string, unknown>);
    return React.cloneElement(el, {}, [tagged, ...kids.slice(1)]);
  }
  return React.cloneElement(el, { "data-vgroup": i } as Record<string, unknown>);
}

/**
 * Unified DataTable: single comfortable density (36px rows, px-2.5, 13px body),
 * slice-before-map + O(1) fixed-height windowing on the `rows` prop path,
 * variable-height measured windowing on the `children` path.
 */
export default function DataTable({
  headers,
  rows,
  emptyText,
  minWidth = 680,
  children,
  colWidths,
  onRowClick,
  onRowKeyDown,
  stickyHeader = true,
  disableVirtualization = false,
}: {
  headers: React.ReactNode[];
  rows?: React.ReactNode[][];
  emptyText?: string;
  minWidth?: number;
  children?: React.ReactNode;
  colWidths?: (number | string | undefined)[];
  onRowClick?: (index: number) => void;
  onRowKeyDown?: (index: number, e: React.KeyboardEvent<HTMLTableRowElement>) => void;
  stickyHeader?: boolean;
  disableVirtualization?: boolean;
}) {
  const isRowsPath = rows !== undefined;
  const childArray = isRowsPath ? null : React.Children.toArray(children);
  const count = isRowsPath ? rows.length : childArray!.length;
  const isEmpty = count === 0;
  const [virtualizedState, setVirtualized] = useState(() => count > VIRTUAL_THRESHOLD);
  const virtualized = !disableVirtualization && virtualizedState;
  const useScrollContainer = virtualized || stickyHeader;
  const interactive = Boolean(onRowClick || onRowKeyDown);

  const scrollRef = useRef<HTMLDivElement | null>(null);
  const tbodyRef = useRef<HTMLTableSectionElement | null>(null);
  const heightsRef = useRef(new Map<number, number>());
  const [scrollTop, setScrollTop] = useState(0);
  const [viewportH, setViewportH] = useState(VIEWPORT_MAX_H);
  const [, setMeasureTick] = useState(0);

  const heightAt = (i: number) => heightsRef.current.get(i) ?? ROW_ESTIMATE;

  useEffect(() => {
    setVirtualized((prev) => {
      if (!prev && count > VIRTUAL_THRESHOLD) return true;
      if (prev && count < VIRTUAL_EXIT_THRESHOLD) return false;
      return prev;
    });
  }, [count]);

  const prevVirtualizedRef = useRef(virtualized);
  useEffect(() => {
    if (!prevVirtualizedRef.current && virtualized) {
      setScrollTop(scrollRef.current?.scrollTop ?? 0);
    }
    prevVirtualizedRef.current = virtualized;
  }, [virtualized]);

  useEffect(() => {
    if (count === 0) {
      setScrollTop(0);
      if (scrollRef.current) scrollRef.current.scrollTop = 0;
    }
  }, [count]);

  useEffect(() => {
    if (isRowsPath) return;
    for (const k of [...heightsRef.current.keys()]) {
      if (k >= count) heightsRef.current.delete(k);
    }
  }, [count, isRowsPath]);

  const win = virtualized
    ? isRowsPath
      ? computeFixedWindow(count, ROW_ESTIMATE, scrollTop, viewportH, OVERSCAN)
      : computeWindow(count, heightAt, scrollTop, viewportH, OVERSCAN)
    : null;

  const renderedGroups: React.ReactNode[] = isRowsPath
    ? (win ? rows.slice(win.start, win.end) : rows).map((cells, k) => {
        const absIndex = win ? win.start + k : k;
        return (
          <tr
            key={absIndex}
            tabIndex={interactive ? 0 : undefined}
            onClick={onRowClick ? () => onRowClick(absIndex) : undefined}
            onKeyDown={onRowKeyDown ? (e) => onRowKeyDown(absIndex, e) : undefined}
            className={`h-9 border-t border-ds-line hover:bg-ds-hover transition-colors ${
              interactive
                ? "cursor-pointer active:bg-ds-active focus-visible:bg-ds-hover focus-visible:outline-none"
                : ""
            }`}
          >
            {cells.map((cell, j) => (
              <td
                key={j}
                className="text-left px-2.5 py-2 text-[13px] text-ds-text-1 overflow-hidden"
              >
                {cell}
              </td>
            ))}
          </tr>
        );
      })
    : win
      ? childArray!.slice(win.start, win.end).map((g, k) => tagGroup(g, win.start + k))
      : childArray!;

  // Track viewport height via ResizeObserver instead of reading clientHeight on scroll.
  useEffect(() => {
    const el = scrollRef.current;
    if (!virtualized || !el || typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (!entry) return;
      const nextH = Math.round(entry.contentRect.height);
      if (nextH > 0) setViewportH((prev) => (prev === nextH ? prev : nextH));
    });
    ro.observe(el);
    return () => ro.disconnect();
  }, [virtualized]);

  // Measure variable heights on the `children` path inside rAF (never synchronously
  // in useLayoutEffect) to eliminate forced synchronous layout reflows.
  const measureRafRef = useRef(0);
  const scheduleMeasure = useCallback(() => {
    if (isRowsPath || !virtualized) return;
    if (measureRafRef.current) cancelAnimationFrame(measureRafRef.current);
    measureRafRef.current = requestAnimationFrame(() => {
      measureRafRef.current = 0;
      const tbody = tbodyRef.current;
      if (!tbody) return;
      const measured = new Map<number, number>();
      let current: number | null = null;
      let acc = 0;
      const flush = () => {
        if (current != null) measured.set(current, acc);
      };
      tbody.querySelectorAll("tr").forEach((tr) => {
        const g = tr.getAttribute("data-vgroup");
        if (g != null) {
          flush();
          current = Number(g);
          acc = tr.offsetHeight;
          return;
        }
        if (tr.hasAttribute("data-vspacer")) return;
        if (current != null) acc += tr.offsetHeight;
      });
      flush();

      let changed = false;
      measured.forEach((h, i) => {
        if (heightsRef.current.get(i) !== h) {
          heightsRef.current.set(i, h);
          changed = true;
        }
      });
      if (changed) {
        setMeasureTick((t) => t + 1);
      }
    });
  }, [isRowsPath, virtualized]);

  useEffect(() => {
    scheduleMeasure();
    return () => {
      if (measureRafRef.current) {
        cancelAnimationFrame(measureRafRef.current);
        measureRafRef.current = 0;
      }
    };
  }, [scheduleMeasure, count, win?.start, win?.end]);

  // Re-measure when an expandable child row resizes inside tbody without shifting window bounds.
  useEffect(() => {
    const tbody = tbodyRef.current;
    if (isRowsPath || !virtualized || !tbody || typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(() => {
      scheduleMeasure();
    });
    ro.observe(tbody);
    return () => ro.disconnect();
  }, [isRowsPath, virtualized, scheduleMeasure]);

  const scrollRafRef = useRef(0);
  const onScroll = () => {
    if (scrollRafRef.current) return;
    scrollRafRef.current = requestAnimationFrame(() => {
      scrollRafRef.current = 0;
      const el = scrollRef.current;
      if (!el) return;
      setScrollTop(el.scrollTop);
    });
  };
  useEffect(() => {
    if (!virtualized) {
      setScrollTop(0);
    } else if (scrollRef.current) {
      setScrollTop(scrollRef.current.scrollTop);
    }
  }, [virtualized]);

  useEffect(
    () => () => {
      if (scrollRafRef.current) {
        cancelAnimationFrame(scrollRafRef.current);
        scrollRafRef.current = 0;
      }
    },
    [],
  );

  return (
    <div
      ref={scrollRef}
      onScroll={virtualized ? onScroll : undefined}
      className={`bg-ds-panel border border-ds-line rounded-ds-md shadow-ds-card overflow-x-auto [overflow-anchor:none] ${
        useScrollContainer ? "max-h-[560px] overflow-y-auto [scrollbar-gutter:stable]" : ""
      }`}
    >
      <table
        className={`w-full border-separate border-spacing-0 [&_tbody>tr>td]:border-t [&_tbody>tr>td]:border-ds-line ${colWidths ? "table-fixed" : ""}`}
        style={{ minWidth }}
      >
        {colWidths && (
          <colgroup>
            {colWidths.map((w, i) => (
              <col key={i} style={w != null ? { width: w } : undefined} />
            ))}
          </colgroup>
        )}
        <thead>
          <tr>
            {headers.map((h, i) => (
              <th
                key={i}
                className={`text-left font-medium text-ds-text-3 whitespace-nowrap px-2.5 py-2 text-xs bg-ds-panel-2 border-b border-ds-line ${
                  useScrollContainer ? "sticky top-0 z-10" : ""
                }`}
              >
                {h}
              </th>
            ))}
          </tr>
        </thead>
        <tbody ref={virtualized ? tbodyRef : undefined}>
          {win && (
            <tr aria-hidden="true" data-vspacer>
              <td colSpan={headers.length} style={{ height: win.offsetBefore, padding: 0, border: 0 }} />
            </tr>
          )}
          {renderedGroups}
          {win && (
            <tr aria-hidden="true" data-vspacer>
              <td colSpan={headers.length} style={{ height: win.offsetAfter, padding: 0, border: 0 }} />
            </tr>
          )}
          {isEmpty && (
            <tr className="border-t border-ds-line">
              <td colSpan={headers.length} className="py-10 px-4 text-center text-[13px] text-ds-text-3">
                {emptyText ?? "暂无数据"}
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}

export const trCls =
  "h-9 border-t border-ds-line hover:bg-ds-hover active:bg-ds-active focus-visible:bg-ds-hover focus-visible:outline-none transition-colors";
export const tdClsCompact = "text-left px-2.5 py-2 text-[13px] text-ds-text-1";
