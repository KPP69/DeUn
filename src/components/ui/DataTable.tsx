import React, { useEffect, useLayoutEffect, useRef, useState } from "react";
import { computeFixedWindow, computeWindow } from "../../lib/virtualWindow";

const VIRTUAL_THRESHOLD = 200;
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
}: {
  headers: React.ReactNode[];
  rows?: React.ReactNode[][];
  emptyText?: string;
  minWidth?: number;
  children?: React.ReactNode;
  colWidths?: (number | string)[];
  onRowClick?: (index: number) => void;
  onRowKeyDown?: (index: number, e: React.KeyboardEvent<HTMLTableRowElement>) => void;
}) {
  const isRowsPath = rows !== undefined;
  const childArray = isRowsPath ? null : React.Children.toArray(children);
  const count = isRowsPath ? rows.length : childArray!.length;
  const isEmpty = count === 0;
  const virtualized = count > VIRTUAL_THRESHOLD;
  const interactive = Boolean(onRowClick || onRowKeyDown);

  const scrollRef = useRef<HTMLDivElement | null>(null);
  const tbodyRef = useRef<HTMLTableSectionElement | null>(null);
  const heightsRef = useRef(new Map<number, number>());
  const [scrollTop, setScrollTop] = useState(0);
  const [viewportH, setViewportH] = useState(VIEWPORT_MAX_H);
  const [, setMeasureTick] = useState(0);

  const heightAt = (i: number) => heightsRef.current.get(i) ?? ROW_ESTIMATE;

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
            className={`h-9 border-t border-ds-line/85 hover:bg-ds-hover transition-colors duration-ds-fast ${
              interactive
                ? "cursor-pointer active:bg-ds-active focus-visible:bg-ds-hover focus-visible:outline-none"
                : ""
            }`}
          >
            {cells.map((cell, j) => (
              <td
                key={j}
                className="num text-left px-2.5 py-2 text-[13px] text-ds-text-1 overflow-hidden"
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

  // Only measure variable heights on the `children` path (expandable rows).
  useLayoutEffect(() => {
    if (isRowsPath || !virtualized || !tbodyRef.current) return;
    const next = new Map(heightsRef.current);
    let current: number | null = null;
    let acc = 0;
    const flush = () => {
      if (current != null) next.set(current, acc);
    };
    tbodyRef.current.querySelectorAll("tr").forEach((tr) => {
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
    let changed = next.size !== heightsRef.current.size;
    if (!changed) {
      next.forEach((h, i) => {
        if (heightsRef.current.get(i) !== h) changed = true;
      });
    }
    if (changed) {
      heightsRef.current = next;
      setMeasureTick((t) => t + 1);
    }
  }, [isRowsPath, virtualized, count, win?.start, win?.end]);

  const rafRef = useRef(0);
  const onScroll = () => {
    const el = scrollRef.current;
    if (!el) return;
    cancelAnimationFrame(rafRef.current);
    rafRef.current = requestAnimationFrame(() => {
      setScrollTop(el.scrollTop);
      setViewportH(el.clientHeight);
    });
  };
  useEffect(() => () => cancelAnimationFrame(rafRef.current), []);

  return (
    <div
      ref={virtualized ? scrollRef : undefined}
      onScroll={virtualized ? onScroll : undefined}
      className={`bg-ds-panel border border-ds-line rounded-ds-md shadow-ds-card overflow-x-auto ${
        virtualized ? "max-h-[560px] overflow-y-auto" : ""
      }`}
    >
      <table className={`w-full ${colWidths ? "table-fixed" : ""}`} style={{ minWidth }}>
        {colWidths && (
          <colgroup>
            {colWidths.map((w, i) => (
              <col key={i} style={{ width: w }} />
            ))}
          </colgroup>
        )}
        <thead>
          <tr className="border-b border-ds-line-strong/80 bg-ds-panel-2/85">
            {headers.map((h, i) => (
              <th
                key={i}
                className={`text-left font-medium text-ds-text-2 whitespace-nowrap px-2.5 py-2 text-xs tracking-[0.01em] ${
                  virtualized
                    ? "sticky top-0 bg-ds-panel-2 z-ds-sticky shadow-[inset_0_-1px_0_rgb(var(--ds-line-strong))]"
                    : ""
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
            <tr className="border-t border-ds-line/85">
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
  "h-9 border-t border-ds-line/85 hover:bg-ds-hover active:bg-ds-active focus-visible:bg-ds-hover focus-visible:outline-none transition-colors duration-ds-fast";
export const tdClsCompact = "num text-left px-2.5 py-2 text-[13px] text-ds-text-1";
