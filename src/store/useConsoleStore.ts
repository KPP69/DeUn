import { create } from "zustand";
import type { LogEntry } from "../lib/types";

/** Runtime log console: newest first, capped at 300 entries. */
const MAX_LOGS = 300;
/** Short-window deduplication interval (ms) to suppress duplicate backend + catch logs. */
export const LOG_DEDUP_WINDOW_MS = 1500;

type Filter = "all" | "warn";

type S = {
  logs: LogEntry[];
  filter: Filter;
  /** Unread warn + error logs that arrived while the console drawer was closed. */
  unreadErrorCount: number;
  /** Whether the drawer is open; opening it marks warnings/errors read. */
  consoleOpen: boolean;
  addLog: (l: LogEntry) => void;
  /** Merge snapshot logs (newest first), deduping lines already present. */
  addLogs: (ls: LogEntry[]) => void;
  setFilter: (f: Filter) => void;
  setConsoleOpen: (open: boolean) => void;
  clear: () => void;
};

export const useConsoleStore = create<S>((set, get) => ({
  logs: [],
  filter: "all",
  unreadErrorCount: 0,
  consoleOpen: false,
  addLog: (l) =>
    set((s) => {
      const dup = s.logs.some(
        (prev) =>
          prev.level === l.level &&
          prev.message === l.message &&
          Math.abs(l.ts - prev.ts) <= LOG_DEDUP_WINDOW_MS,
      );
      if (dup) return s;
      const isAlert = l.level === "error" || l.level === "warn";
      return {
        logs: [l, ...s.logs].slice(0, MAX_LOGS),
        unreadErrorCount:
          isAlert && !s.consoleOpen ? s.unreadErrorCount + 1 : s.unreadErrorCount,
      };
    }),
  addLogs: (ls) =>
    set((s) => {
      const seen = new Set(s.logs.map((l) => `${l.ts}|${l.source}|${l.message}`));
      const fresh = ls.filter((l) => !seen.has(`${l.ts}|${l.source}|${l.message}`));
      return { logs: [...fresh, ...s.logs].slice(0, MAX_LOGS) };
    }),
  setFilter: (filter) => set({ filter }),
  setConsoleOpen: (open) =>
    set({ consoleOpen: open, unreadErrorCount: open ? 0 : get().unreadErrorCount }),
  clear: () => set({ logs: [], unreadErrorCount: 0 }),
}));

/** Push a structured log entry directly into the console store. */
export function pushConsoleLog(
  level: "info" | "warn" | "error",
  source: string,
  message: string,
): void {
  useConsoleStore.getState().addLog({ ts: Date.now(), level, source, message });
}

/** Count of warn- and error-level log lines (the drawer's 警告 tab total). */
export function warnCount(logs: LogEntry[]): number {
  return logs.reduce((n, l) => (l.level === "warn" || l.level === "error" ? n + 1 : n), 0);
}
