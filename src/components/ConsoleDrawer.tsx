import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { Button, Icon, SegmentedControl, UnstyledButton } from "./ui";
import { fmtClock } from "../lib/format";
import { computeFixedWindow } from "../lib/virtualWindow";
import { toast } from "../store/useToastStore";
import {
  CONSOLE_HEIGHT_KEY,
  MIN_CONSOLE_HEIGHT,
  effectiveMaxConsoleHeight,
  filterConsoleLogs,
  useConsoleStore,
  type ConsoleLevelFilter,
  type ConsoleLogItem,
} from "../store/useConsoleStore";
import type { LogEntry } from "../lib/types";

function levelLabel(level: string): string {
  if (level === "error") return "错误";
  if (level === "warn") return "警告";
  if (level === "debug") return "调试";
  return "信息";
}

function levelDot(level: string): string {
  if (level === "error") return "bg-ds-down";
  if (level === "warn") return "bg-ds-warn";
  if (level === "debug") return "bg-ds-text-3";
  return "bg-ds-info";
}

function formatLine(log: LogEntry): string {
  return `${fmtClock(log.ts)} [${levelLabel(log.level)}] ${log.source}: ${log.message}`;
}

const Row = React.memo(function Row({ log }: { log: ConsoleLogItem }) {
  const [copied, setCopied] = useState(false);
  const copyTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  useEffect(
    () => () => {
      if (copyTimerRef.current !== null) {
        clearTimeout(copyTimerRef.current);
      }
    },
    [],
  );

  const copyRow = async () => {
    try {
      await navigator.clipboard.writeText(formatLine(log));
      setCopied(true);
      if (copyTimerRef.current !== null) {
        clearTimeout(copyTimerRef.current);
      }
      copyTimerRef.current = setTimeout(() => {
        setCopied(false);
        copyTimerRef.current = null;
      }, 1200);
    } catch (e) {
      toast.error(`复制失败：${e instanceof Error ? e.message : String(e)}`);
    }
  };

  const rowBg =
    log.level === "error"
      ? "bg-ds-down/10 hover:bg-ds-down/15"
      : log.level === "warn"
        ? "bg-ds-warn/8 hover:bg-ds-warn/12"
        : "hover:bg-ds-hover/60";
  const lvlCls =
    log.level === "error"
      ? "text-ds-down font-medium"
      : log.level === "warn"
        ? "text-ds-warn font-medium"
        : log.level === "debug"
          ? "text-ds-text-3"
          : "text-ds-text-2";
  const msgCls = log.level === "debug" ? "text-ds-text-3" : "text-ds-text-1";

  return (
    <div
      className={`group h-9 flex items-center gap-2 px-3 text-[13px] border-b border-ds-line/50 ${rowBg}`}
    >
      <span className="font-mono num text-xs text-ds-text-3 shrink-0">{fmtClock(log.ts)}</span>
      <span className={`shrink-0 w-11 flex items-center gap-1.5 ${lvlCls}`}>
        <span className={`inline-block w-1.5 h-1.5 rounded-full shrink-0 ${levelDot(log.level)}`} />
        {levelLabel(log.level)}
      </span>
      <span className="shrink-0 w-10 text-ds-text-2">{log.source}</span>
      <span className={`${msgCls} truncate min-w-0 flex-1`} title={log.message}>{log.message}</span>
      <UnstyledButton
        onClick={() => void copyRow()}
        title="复制此行"
        className="opacity-0 group-hover:opacity-100 focus:opacity-100 shrink-0 px-1.5 py-0.5 rounded-ds-xs text-xs text-ds-text-3 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-opacity ds-focus-ring"
      >
        {copied ? "已复制" : "复制"}
      </UnstyledButton>
    </div>
  );
});

const LOG_ROW_HEIGHT = 36;
const LOG_OVERSCAN = 6;
const LOG_VIRTUAL_THRESHOLD = 120;

/** Mounted only when open so hidden drawer never subscribes to `logs`. */
function ConsoleDrawerBody({ onClose }: { onClose: () => void }) {
  const logs = useConsoleStore((s) => s.logs);
  const warnings = useConsoleStore((s) => s.warnTotal);
  const errors = useConsoleStore((s) => s.errorTotal);
  const filter = useConsoleStore((s) => s.filter);
  const setFilter = useConsoleStore((s) => s.setFilter);
  const showDebug = useConsoleStore((s) => s.showDebug);
  const setShowDebug = useConsoleStore((s) => s.setShowDebug);
  const clear = useConsoleStore((s) => s.clear);
  const height = useConsoleStore((s) => s.consoleHeight);
  const setHeight = useConsoleStore((s) => s.setConsoleHeight);

  const [copiedAll, setCopiedAll] = useState(false);
  const [scrollTop, setScrollTop] = useState(0);

  const dragCleanupRef = useRef<(() => void) | null>(null);
  const copyAllTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const scrollRef = useRef<HTMLDivElement | null>(null);
  const scrollRafRef = useRef<number | null>(null);
  const pendingScrollTopRef = useRef(0);

  useEffect(
    () => () => {
      dragCleanupRef.current?.();
      if (copyAllTimerRef.current !== null) {
        clearTimeout(copyAllTimerRef.current);
      }
      if (scrollRafRef.current !== null) {
        cancelAnimationFrame(scrollRafRef.current);
        scrollRafRef.current = null;
      }
    },
    [],
  );

  const onDragStart = (e: React.MouseEvent<HTMLDivElement>) => {
    e.preventDefault();
    dragCleanupRef.current?.();
    dragCleanupRef.current = attachConsoleDragListeners(
      window,
      e.clientY,
      height,
      (h) => setHeight(h),
      (finalH) => {
        dragCleanupRef.current = null;
        try {
          localStorage.setItem(CONSOLE_HEIGHT_KEY, String(finalH));
        } catch {
          // ignore
        }
      },
      () => {
        dragCleanupRef.current = null;
      },
    );
  };

  const prevShownRef = useRef<ConsoleLogItem[]>([]);
  const shown = useMemo(() => {
    const next = filterConsoleLogs(logs, { filter, showDebug });
    const prev = prevShownRef.current;
    // Stabilize reference when hidden debug logs arrive and visible rows are identical,
    // avoiding spurious layout-effect runs that interrupt smooth wheel scrolling.
    if (
      prev.length === next.length &&
      (next.length === 0 ||
        (prev[0]?.seq === next[0]?.seq &&
          prev[prev.length - 1]?.seq === next[next.length - 1]?.seq))
    ) {
      return prev;
    }
    prevShownRef.current = next;
    return next;
  }, [logs, filter, showDebug]);

  const shownRef = useRef(shown);
  shownRef.current = shown;
  const anchorSeqRef = useRef<number | null>(null);
  const anchorIdxRef = useRef(-1);
  const [measuredViewportH, setMeasuredViewportH] = useState(() => Math.max(120, height - 48));

  useEffect(() => {
    const el = scrollRef.current;
    if (!el) return;
    const measure = () => {
      if (el.clientHeight > 0) setMeasuredViewportH(el.clientHeight);
    };
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(measure);
    ro.observe(el);
    return () => ro.disconnect();
  }, [height]);

  useLayoutEffect(() => {
    if (scrollRafRef.current !== null) {
      cancelAnimationFrame(scrollRafRef.current);
      scrollRafRef.current = null;
    }
    pendingScrollTopRef.current = 0;
    anchorSeqRef.current = null;
    anchorIdxRef.current = -1;
    setScrollTop(0);
    if (scrollRef.current) scrollRef.current.scrollTop = 0;
  }, [filter, showDebug]);

  const useVirtual = shown.length > LOG_VIRTUAL_THRESHOLD;
  const prevUseVirtualRef = useRef(useVirtual);

  useLayoutEffect(() => {
    const el = scrollRef.current;
    const justEnteredVirtual = useVirtual && !prevUseVirtualRef.current;
    prevUseVirtualRef.current = useVirtual;
    if (!el || el.scrollTop <= 0) {
      anchorSeqRef.current = null;
      anchorIdxRef.current = -1;
      pendingScrollTopRef.current = 0;
      setScrollTop(0);
      return;
    }
    const anchorSeq = anchorSeqRef.current;
    const prevIdx = anchorIdxRef.current;
    if (anchorSeq === null || prevIdx < 0) {
      if (justEnteredVirtual) {
        pendingScrollTopRef.current = el.scrollTop;
        setScrollTop(el.scrollTop);
      }
      return;
    }

    const shift = computeScrollDeltaPx(shown, anchorSeq, prevIdx, LOG_ROW_HEIGHT);
    if (shift !== null) {
      anchorIdxRef.current = shift.nextIdx;
      // Only adjust scrollTop by relative delta when rows above the anchor actually
      // shifted; zero delta must NEVER touch el.scrollTop (preserves wheel momentum
      // and avoids WebView2 fractional-DPI snap-back).
      if (Math.abs(shift.deltaPx) >= 0.5) {
        const maxTop = Math.max(0, shown.length * LOG_ROW_HEIGHT - el.clientHeight);
        const nextTop = Math.min(maxTop, Math.max(0, el.scrollTop + shift.deltaPx));
        if (Math.abs(nextTop - el.scrollTop) >= 0.5) {
          el.scrollTop = nextTop;
          pendingScrollTopRef.current = nextTop;
          setScrollTop(nextTop);
        } else if (justEnteredVirtual) {
          pendingScrollTopRef.current = el.scrollTop;
          setScrollTop(el.scrollTop);
        }
      } else if (justEnteredVirtual) {
        pendingScrollTopRef.current = el.scrollTop;
        setScrollTop(el.scrollTop);
      }
      return;
    }

    const maxTop = Math.max(0, shown.length * LOG_ROW_HEIGHT - el.clientHeight);
    const clampedTop = Math.min(el.scrollTop, maxTop);
    if (el.scrollTop - clampedTop >= 0.5) {
      el.scrollTop = clampedTop;
      pendingScrollTopRef.current = clampedTop;
      setScrollTop(clampedTop);
    } else if (justEnteredVirtual) {
      pendingScrollTopRef.current = clampedTop;
      setScrollTop(clampedTop);
    }
    const fallbackIdx = Math.floor(clampedTop / LOG_ROW_HEIGHT);
    if (clampedTop > 0 && fallbackIdx >= 0 && fallbackIdx < shown.length) {
      anchorSeqRef.current = shown[fallbackIdx].seq;
      anchorIdxRef.current = fallbackIdx;
    } else {
      anchorSeqRef.current = null;
      anchorIdxRef.current = -1;
    }
  }, [shown, useVirtual]);

  const win = useVirtual
    ? computeFixedWindow(shown.length, LOG_ROW_HEIGHT, scrollTop, measuredViewportH, LOG_OVERSCAN)
    : { start: 0, end: shown.length, offsetBefore: 0, offsetAfter: 0, totalHeight: shown.length * LOG_ROW_HEIGHT };
  const visibleRows = useVirtual ? shown.slice(win.start, win.end) : shown;

  const copyAll = async () => {
    if (shown.length === 0) return;
    try {
      await navigator.clipboard.writeText(shown.map(formatLine).join("\n"));
      setCopiedAll(true);
      if (copyAllTimerRef.current !== null) {
        clearTimeout(copyAllTimerRef.current);
      }
      copyAllTimerRef.current = setTimeout(() => {
        setCopiedAll(false);
        copyAllTimerRef.current = null;
      }, 1200);
    } catch (e) {
      toast.error(`复制失败：${e instanceof Error ? e.message : String(e)}`);
    }
  };

  const emptyText =
    logs.length === 0
      ? "暂无日志 — 连接账户后这里会显示后台运行日志"
      : filter === "error"
        ? "当前筛选条件下暂无错误日志"
        : filter === "warn"
          ? "当前筛选条件下暂无异常日志"
          : "当前筛选条件下暂无日志（可开启「调试」查看底层连接日志）";

  return (
    <div
      className="shrink-0 flex flex-col bg-ds-panel border-t border-ds-line"
      style={{ height: Math.min(height, effectiveMaxConsoleHeight()), maxHeight: "min(520px, 45vh)" }}
    >
      <div
        role="separator"
        aria-orientation="horizontal"
        title="上下拖拽调整控制台高度"
        onMouseDown={onDragStart}
        className="h-1.5 shrink-0 cursor-ns-resize bg-transparent hover:bg-ds-accent/30 transition-colors"
      />
      <div className="shrink-0 flex items-center gap-2 px-4 py-1.5 border-b border-ds-line">
        <SegmentedControl
          ariaLabel="日志过滤"
          options={[
            { value: "all", label: "全部" },
            { value: "warn", label: warnings > 0 ? `异常 (${warnings})` : "异常" },
            { value: "error", label: errors > 0 ? `错误 (${errors})` : "错误" },
          ]}
          value={filter}
          onChange={(v) => setFilter(v as ConsoleLevelFilter)}
        />
        <div className="flex-1" />
        <Button
          variant={showDebug ? "secondary" : "ghost"}
          size="sm"
          onClick={() => setShowDebug(!showDebug)}
          title={showDebug ? "隐藏底层调试日志" : "显示底层连接与对齐调试日志"}
        >
          <span className="inline-flex items-center gap-1.5">
            {showDebug && <span className="inline-block w-1.5 h-1.5 rounded-full bg-ds-accent" />}
            <span className={showDebug ? "text-ds-accent" : undefined}>调试</span>
          </span>
        </Button>
        <Button variant="ghost" size="sm" onClick={() => void copyAll()} disabled={shown.length === 0}>
          <span className="inline-flex items-center gap-1">
            <Icon name="copy" size={12} />
            <span>{copiedAll ? "已复制" : "复制"}</span>
          </span>
        </Button>
        <Button variant="ghost" size="sm" onClick={clear} disabled={logs.length === 0}>
          清空
        </Button>
        <Button variant="ghost" size="sm" onClick={onClose}>
          收起
        </Button>
      </div>
      <div
        ref={scrollRef}
        onScroll={(e) => {
          const top = e.currentTarget.scrollTop;
          pendingScrollTopRef.current = top;
          const curShown = shownRef.current;
          const idx = Math.floor(top / LOG_ROW_HEIGHT);
          if (top > 0 && idx >= 0 && idx < curShown.length) {
            anchorSeqRef.current = curShown[idx].seq;
            anchorIdxRef.current = idx;
          } else {
            anchorSeqRef.current = null;
            anchorIdxRef.current = -1;
          }
          if (!useVirtual) return;
          if (scrollRafRef.current !== null) return;
          scrollRafRef.current = requestAnimationFrame(() => {
            scrollRafRef.current = null;
            setScrollTop(pendingScrollTopRef.current);
          });
        }}
        className="flex-1 overflow-y-auto [scrollbar-gutter:stable] [overflow-anchor:none] bg-ds-bg-2/40"
      >
        {shown.length === 0 ? (
          <div className="px-4 py-4 text-xs text-ds-text-3">{emptyText}</div>
        ) : (
          <div>
            <div style={{ height: Math.max(0, win.offsetBefore) }} aria-hidden="true" />
            {visibleRows.map((l) => (
              <Row key={l.seq} log={l} />
            ))}
            <div style={{ height: Math.max(0, win.offsetAfter) }} aria-hidden="true" />
          </div>
        )}
      </div>
    </div>
  );
}

/**
 * Computes the scrollTop needed to keep `anchorSeq` pinned at `anchorOffset`
 * pixels from the top of the viewport after log insertions/evictions.
 * Returns `null` if no anchor is set or the anchored row is no longer present.
 */
export function computeAnchoredScrollTop(
  shown: readonly { seq: number }[],
  anchorSeq: number | null,
  anchorOffset: number,
  rowHeight: number,
): number | null {
  if (anchorSeq === null) return null;
  const newIdx = shown.findIndex((l) => l.seq === anchorSeq);
  if (newIdx < 0) return null;
  return newIdx * rowHeight + anchorOffset;
}

/**
 * Computes relative pixel delta needed when `anchorSeq` shifts from `prevAnchorIdx`
 * after visible log insertions/evictions. Returns `deltaPx === 0` when the anchor
 * did not move (so callers skip touching `el.scrollTop` entirely), or `null` if evicted.
 */
export function computeScrollDeltaPx(
  shown: readonly { seq: number }[],
  anchorSeq: number | null,
  prevAnchorIdx: number,
  rowHeight: number,
): { deltaPx: number; nextIdx: number } | null {
  if (anchorSeq === null || prevAnchorIdx < 0) return null;
  const nextIdx = shown.findIndex((l) => l.seq === anchorSeq);
  if (nextIdx < 0) return null;
  return { deltaPx: (nextIdx - prevAnchorIdx) * rowHeight, nextIdx };
}

export function attachConsoleDragListeners(
  target: Pick<Window, "addEventListener" | "removeEventListener">,
  startY: number,
  startH: number,
  onHeight: (h: number) => void,
  onCommit: (finalH: number) => void,
  onDetach?: () => void,
): () => void {
  let latestH = startH;
  let active = true;
  const onMove = (ev: MouseEvent) => {
    if (!active) return;
    const delta = startY - ev.clientY;
    latestH = Math.min(effectiveMaxConsoleHeight(), Math.max(MIN_CONSOLE_HEIGHT, startH + delta));
    onHeight(latestH);
  };
  const detach = () => {
    if (!active) return;
    active = false;
    target.removeEventListener("mousemove", onMove);
    target.removeEventListener("mouseup", onUp);
    onDetach?.();
  };
  const onUp = () => {
    detach();
    onCommit(latestH);
  };
  target.addEventListener("mousemove", onMove);
  target.addEventListener("mouseup", onUp);
  return detach;
}

export default function ConsoleDrawer({
  open,
  onClose,
}: {
  open: boolean;
  onClose: () => void;
}) {
  if (!open) return null;
  return <ConsoleDrawerBody onClose={onClose} />;
}
