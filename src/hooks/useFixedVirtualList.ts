import { useCallback, useEffect, useRef, useState } from "react";
import { computeFixedWindow, type WindowResult } from "../lib/virtualWindow";

const FALLBACK_VIEWPORT_HEIGHT = 640;

/**
 * Lightweight fixed-height virtual windowing hook backed by `computeFixedWindow`.
 * Below `threshold` rows, renders the full list with zero spacer overhead.
 */
export function useFixedVirtualList(
  count: number,
  rowHeight: number,
  opts?: { threshold?: number; overscan?: number },
) {
  const threshold = opts?.threshold ?? 120;
  const overscan = opts?.overscan ?? 10;
  const active = count > threshold;
  const containerRef = useRef<HTMLDivElement | null>(null);
  const rafRef = useRef<number | null>(null);
  const pendingScrollTopRef = useRef(0);
  const [scrollTop, setScrollTop] = useState(0);
  const [viewportHeight, setViewportHeight] = useState(FALLBACK_VIEWPORT_HEIGHT);

  useEffect(
    () => () => {
      if (rafRef.current !== null) {
        cancelAnimationFrame(rafRef.current);
        rafRef.current = null;
      }
    },
    [],
  );

  useEffect(() => {
    if (!active) return;
    const el = containerRef.current;
    if (!el) return;
    const measure = () => {
      if (el.clientHeight > 0) setViewportHeight(el.clientHeight);
    };
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(measure);
    ro.observe(el);
    return () => ro.disconnect();
  }, [active]);

  const onScroll = useCallback((e: React.UIEvent<HTMLDivElement>) => {
    pendingScrollTopRef.current = e.currentTarget.scrollTop;
    if (rafRef.current !== null) return;
    rafRef.current = requestAnimationFrame(() => {
      rafRef.current = null;
      setScrollTop(pendingScrollTopRef.current);
    });
  }, []);

  const scrollToIndex = useCallback(
    (index: number) => {
      const el = containerRef.current;
      if (!el || !active || index < 0) return;
      const targetTop = Math.max(0, index * rowHeight - Math.floor(viewportHeight / 3));
      el.scrollTop = targetTop;
      pendingScrollTopRef.current = targetTop;
      setScrollTop(targetTop);
    },
    [active, rowHeight, viewportHeight],
  );

  const window: WindowResult = active
    ? computeFixedWindow(count, rowHeight, scrollTop, viewportHeight, overscan)
    : { start: 0, end: count, offsetBefore: 0, offsetAfter: 0, totalHeight: count * rowHeight };

  return { containerRef, onScroll, scrollToIndex, window, active };
}
