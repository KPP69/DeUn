import { create } from "zustand";
import type { LogEntry } from "../lib/types";

/** Runtime log console: newest first, capped at 500 entries. */
export const MAX_CONSOLE_LOGS = 500;

export const CONSOLE_HEIGHT_KEY = "deun:console-height";
const DEFAULT_CONSOLE_HEIGHT = 260;
export const MIN_CONSOLE_HEIGHT = 160;
export const MAX_CONSOLE_HEIGHT = 520;

export function effectiveMaxConsoleHeight(viewportHeight?: number): number {
  const vh =
    viewportHeight ??
    (typeof window !== "undefined" && Number.isFinite(window.innerHeight) && window.innerHeight > 0
      ? window.innerHeight
      : 0);
  if (vh <= 0) return MAX_CONSOLE_HEIGHT;
  return Math.max(MIN_CONSOLE_HEIGHT, Math.min(MAX_CONSOLE_HEIGHT, Math.floor(vh * 0.45)));
}

export type ConsoleLogItem = LogEntry & { seq: number };

let nextLogSeq = 1;
function stampSeq(entry: LogEntry): ConsoleLogItem {
  return { ...entry, seq: nextLogSeq++ };
}

function readInitialConsoleHeight(): number {
  const maxH = effectiveMaxConsoleHeight();
  try {
    const saved = Number(localStorage.getItem(CONSOLE_HEIGHT_KEY));
    if (Number.isFinite(saved) && saved >= MIN_CONSOLE_HEIGHT) {
      return Math.min(maxH, saved);
    }
  } catch {
    // ignore storage errors in restricted environments
  }
  return Math.min(maxH, DEFAULT_CONSOLE_HEIGHT);
}

export type ConsoleLevelFilter = "all" | "warn" | "error";

type ConsoleFilterOptions = {
  filter: ConsoleLevelFilter;
  showDebug: boolean;
};

/**
 * Merge newest-first `fresh` entries ahead of `existing` and trim to `max` in a
 * single O(N) pass with at most one array allocation (no intermediate spread or
 * O(K*N) splice). Evicts the oldest `"debug"` entries first so low-level
 * telemetry never crowds out business/error logs.
 */
function trimMergedLogsPreservingBusiness<T extends LogEntry>(
  fresh: readonly T[],
  existing: readonly T[],
  max: number = MAX_CONSOLE_LOGS,
  onEvict?: (entry: T) => void,
): T[] {
  const fLen = fresh.length;
  const eLen = existing.length;
  if (fLen === 0) return existing as T[];

  const total = fLen + eLen;
  if (total <= max) {
    const out = new Array<T>(total);
    for (let i = 0; i < fLen; i++) out[i] = fresh[i];
    for (let i = 0; i < eLen; i++) out[fLen + i] = existing[i];
    return out;
  }

  let totalDebug = 0;
  for (let i = 0; i < fLen; i++) {
    if (fresh[i].level === "debug") totalDebug++;
  }
  for (let i = 0; i < eLen; i++) {
    if (existing[i].level === "debug") totalDebug++;
  }

  const excess = total - max;
  // Fast path: a single incoming debug entry when the buffer is already full of
  // non-debug logs would be immediately evicted — return `existing` unchanged.
  if (fLen === 1 && eLen === max && fresh[0].level === "debug" && totalDebug === 1) {
    return existing as T[];
  }

  const out = new Array<T>(max);
  let writeIdx = max - 1;

  if (totalDebug >= excess) {
    let debugToDrop = excess;
    for (let i = eLen - 1; i >= 0; i--) {
      const item = existing[i];
      if (item.level === "debug" && debugToDrop > 0) {
        debugToDrop--;
        onEvict?.(item);
      } else {
        out[writeIdx--] = item;
      }
    }
    for (let i = fLen - 1; i >= 0; i--) {
      const item = fresh[i];
      if (item.level === "debug" && debugToDrop > 0) {
        debugToDrop--;
        onEvict?.(item);
      } else {
        out[writeIdx--] = item;
      }
    }
  } else {
    let otherToDrop = excess - totalDebug;
    for (let i = eLen - 1; i >= 0; i--) {
      const item = existing[i];
      if (item.level === "debug") {
        onEvict?.(item);
        continue;
      }
      if (otherToDrop > 0) {
        otherToDrop--;
        onEvict?.(item);
      } else {
        out[writeIdx--] = item;
      }
    }
    for (let i = fLen - 1; i >= 0; i--) {
      const item = fresh[i];
      if (item.level === "debug") {
        onEvict?.(item);
        continue;
      }
      if (otherToDrop > 0) {
        otherToDrop--;
        onEvict?.(item);
      } else {
        out[writeIdx--] = item;
      }
    }
  }

  return out;
}

/** Pure filter helper for ConsoleDrawer and unit tests. */
export function filterConsoleLogs<T extends LogEntry>(
  logs: T[],
  opts: ConsoleFilterOptions,
): T[] {
  const { filter, showDebug } = opts;
  return logs.filter((l) => {
    if (l.level === "debug" && !showDebug) return false;
    if (filter === "warn" && l.level !== "warn" && l.level !== "error") return false;
    if (filter === "error" && l.level !== "error") return false;
    return true;
  });
}

/** Count of warn- and error-level log lines (the drawer's 异常 tab total). */
export function warnCount(logs: readonly LogEntry[]): number {
  let n = 0;
  for (let i = 0; i < logs.length; i++) {
    const lvl = logs[i].level;
    if (lvl === "warn" || lvl === "error") n++;
  }
  return n;
}

/** Count of error-level log lines (the drawer's 错误 tab total). */
export function errorCount(logs: readonly LogEntry[]): number {
  let n = 0;
  for (let i = 0; i < logs.length; i++) {
    if (logs[i].level === "error") n++;
  }
  return n;
}

type S = {
  logs: ConsoleLogItem[];
  warnTotal: number;
  errorTotal: number;
  filter: ConsoleLevelFilter;
  showDebug: boolean;
  /** Error logs that arrived while the drawer was closed. */
  unreadErrorCount: number;
  /** Whether the drawer is open; opening it marks errors read. */
  consoleOpen: boolean;
  /** Current drawer height in pixels (shared so overlays like Toast avoid covering it). */
  consoleHeight: number;
  addLog: (l: LogEntry) => void;
  /** Merge snapshot logs (newest first), deduping lines already present. */
  addLogs: (ls: LogEntry[]) => void;
  setFilter: (f: ConsoleLevelFilter) => void;
  setShowDebug: (show: boolean) => void;
  setConsoleOpen: (open: boolean) => void;
  setConsoleHeight: (height: number) => void;
  clear: () => void;
};

export const useConsoleStore = create<S>((set) => ({
  logs: [],
  warnTotal: 0,
  errorTotal: 0,
  filter: "all",
  showDebug: false,
  unreadErrorCount: 0,
  consoleOpen: false,
  consoleHeight: readInitialConsoleHeight(),
  addLog: (l) =>
    set((s) => {
      const nextUnread =
        l.level === "error" && !s.consoleOpen
          ? s.unreadErrorCount + 1
          : s.unreadErrorCount;
      // Fast path: incoming debug log when buffer is full of non-debug logs.
      if (l.level === "debug" && s.logs.length >= MAX_CONSOLE_LOGS) {
        let hasDebug = false;
        for (let i = s.logs.length - 1; i >= 0; i--) {
          if (s.logs[i].level === "debug") {
            hasDebug = true;
            break;
          }
        }
        if (!hasDebug) return s;
      }
      let warnDelta = l.level === "warn" || l.level === "error" ? 1 : 0;
      let errorDelta = l.level === "error" ? 1 : 0;
      const nextLogs = trimMergedLogsPreservingBusiness(
        [stampSeq(l)],
        s.logs,
        MAX_CONSOLE_LOGS,
        (evicted) => {
          if (evicted.level === "warn" || evicted.level === "error") warnDelta -= 1;
          if (evicted.level === "error") errorDelta -= 1;
        },
      );
      if (nextLogs === s.logs && nextUnread === s.unreadErrorCount) return s;
      const nextWarnTotal = nextLogs !== s.logs ? s.warnTotal + warnDelta : s.warnTotal;
      const nextErrorTotal = nextLogs !== s.logs ? s.errorTotal + errorDelta : s.errorTotal;
      return {
        logs: nextLogs,
        warnTotal: nextWarnTotal,
        errorTotal: nextErrorTotal,
        unreadErrorCount: nextUnread,
      };
    }),
  addLogs: (ls) =>
    set((s) => {
      if (ls.length === 0) return s;
      const seen = new Set<string>();
      for (let i = 0; i < s.logs.length; i++) {
        const l = s.logs[i];
        seen.add(`${l.ts}|${l.level}|${l.source}|${l.message}`);
      }
      const fresh: ConsoleLogItem[] = [];
      let warnDelta = 0;
      let errorDelta = 0;
      // Stamp from oldest to newest so same-ms newest-first snapshot batches
      // assign larger seq to newer items (ls[0]) and keep their order under b.seq - a.seq.
      for (let i = ls.length - 1; i >= 0; i--) {
        const l = ls[i];
        const key = `${l.ts}|${l.level}|${l.source}|${l.message}`;
        if (!seen.has(key)) {
          seen.add(key);
          fresh.push(stampSeq(l));
          if (l.level === "warn" || l.level === "error") warnDelta += 1;
          if (l.level === "error") errorDelta += 1;
        }
      }
      if (fresh.length === 0) return s;
      const combined = [...fresh, ...s.logs].sort((a, b) =>
        b.ts !== a.ts ? b.ts - a.ts : b.seq - a.seq,
      );
      const nextLogs = trimMergedLogsPreservingBusiness(
        combined,
        [],
        MAX_CONSOLE_LOGS,
        (evicted) => {
          if (evicted.level === "warn" || evicted.level === "error") warnDelta -= 1;
          if (evicted.level === "error") errorDelta -= 1;
        },
      );
      return {
        logs: nextLogs,
        warnTotal: s.warnTotal + warnDelta,
        errorTotal: s.errorTotal + errorDelta,
      };
    }),
  setFilter: (filter) => set((s) => (s.filter === filter ? s : { filter })),
  setShowDebug: (showDebug) => set((s) => (s.showDebug === showDebug ? s : { showDebug })),
  setConsoleOpen: (open) =>
    set((s) => {
      const nextUnread = open ? 0 : s.unreadErrorCount;
      if (s.consoleOpen === open && s.unreadErrorCount === nextUnread) return s;
      return { consoleOpen: open, unreadErrorCount: nextUnread };
    }),
  setConsoleHeight: (height) =>
    set((s) => {
      if (!Number.isFinite(height)) return s;
      const clamped = Math.min(effectiveMaxConsoleHeight(), Math.max(MIN_CONSOLE_HEIGHT, height));
      return s.consoleHeight === clamped ? s : { consoleHeight: clamped };
    }),
  clear: () =>
    set((s) =>
      s.logs.length === 0 &&
      s.unreadErrorCount === 0 &&
      s.warnTotal === 0 &&
      s.errorTotal === 0
        ? s
        : { logs: [], warnTotal: 0, errorTotal: 0, unreadErrorCount: 0 },
    ),
}));
