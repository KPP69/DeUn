import { beforeEach, describe, expect, it } from "vitest";
import {
  MAX_CONSOLE_LOGS,
  errorCount,
  filterConsoleLogs,
  useConsoleStore,
  warnCount,
} from "../useConsoleStore";
import type { LogEntry } from "../../lib/types";

function entry(level: LogEntry["level"], source: string, message: string, ts = 1): LogEntry {
  return { level, source, message, ts };
}

describe("useConsoleStore & filterConsoleLogs", () => {
  beforeEach(() => {
    useConsoleStore.setState({
      logs: [],
      warnTotal: 0,
      errorTotal: 0,
      filter: "all",
      showDebug: false,
      unreadErrorCount: 0,
      consoleOpen: false,
    });
  });

  it("hides debug logs by default and reveals them when showDebug is true", () => {
    const sample = [
      entry("debug", "行情", "[行情退订] Hyperliquid BTC", 4),
      entry("info", "策略", "[策略启用] BTC-USD", 3),
      entry("warn", "账户", "重连中", 2),
      entry("error", "委托", "下单失败", 1),
    ];

    const hidden = filterConsoleLogs(sample, {
      filter: "all",
      showDebug: false,
    });
    expect(hidden.map((l) => l.level)).toEqual(["info", "warn", "error"]);

    const shown = filterConsoleLogs(sample, {
      filter: "all",
      showDebug: true,
    });
    expect(shown.map((l) => l.level)).toEqual(["debug", "info", "warn", "error"]);
  });

  it("filters by level (all / warn / error) and counts warnings and errors", () => {
    const sample = [
      entry("error", "策略", "e1", 5),
      entry("warn", "策略", "w1", 4),
      entry("info", "策略", "i1", 3),
      entry("error", "账户", "e2", 2),
      entry("debug", "策略", "d1", 1),
    ];

    expect(
      filterConsoleLogs(sample, { filter: "warn", showDebug: true }).map((l) => l.message),
    ).toEqual(["e1", "w1", "e2"]);

    expect(
      filterConsoleLogs(sample, { filter: "error", showDebug: true }).map((l) => l.message),
    ).toEqual(["e1", "e2"]);

    expect(
      filterConsoleLogs(sample, { filter: "error", showDebug: false }).map((l) => l.message),
    ).toEqual(["e1", "e2"]);

    expect(warnCount(sample)).toBe(3);
    expect(errorCount(sample)).toBe(2);
  });

  it("assigns strictly increasing stable seq keys on addLog and addLogs", () => {
    const store = useConsoleStore.getState();
    store.addLog(entry("info", "策略", "first", 100));
    const firstSeq = useConsoleStore.getState().logs[0].seq;

    store.addLog(entry("warn", "策略", "second", 100));
    const afterSecond = useConsoleStore.getState().logs;
    expect(afterSecond[0].message).toBe("second");
    expect(afterSecond[1].message).toBe("first");
    expect(afterSecond[1].seq).toBe(firstSeq);
    expect(afterSecond[0].seq).toBeGreaterThan(firstSeq);

    store.addLogs([
      entry("error", "委托", "batch-1", 100),
      entry("info", "策略", "first", 100), // duplicate ignored
      entry("info", "账户", "batch-2", 100),
    ]);
    const afterBatch = useConsoleStore.getState().logs;
    const seqs = afterBatch.map((l) => l.seq);
    expect(new Set(seqs).size).toBe(afterBatch.length);
    expect(afterBatch.find((l) => l.message === "first")?.seq).toBe(firstSeq);
    const b1 = afterBatch.find((l) => l.message === "batch-1")!;
    const b2 = afterBatch.find((l) => l.message === "batch-2")!;
    expect(b2.seq).toBeGreaterThan(afterSecond[0].seq);
    expect(b1.seq).toBeGreaterThan(b2.seq);
  });

  it("evicts oldest debug logs before business logs when buffer exceeds 500", () => {
    const store = useConsoleStore.getState();
    for (let i = 0; i < 15; i++) {
      store.addLog(entry("info", "策略", `biz-${i}`, i + 1));
    }
    for (let i = 0; i < 600; i++) {
      store.addLog(entry("debug", "行情", `dbg-${i}`, 1000 + i));
    }
    const logs = useConsoleStore.getState().logs;
    expect(logs.length).toBe(MAX_CONSOLE_LOGS);
    const biz = logs.filter((l) => l.level === "info");
    expect(biz.length).toBe(15);
    expect(logs.some((l) => l.message === "dbg-599")).toBe(true);
    expect(logs.some((l) => l.message === "dbg-0")).toBe(false);
  });

  it("never increments unreadErrorCount for debug, info, or warn logs", () => {
    const store = useConsoleStore.getState();
    store.addLog(entry("debug", "行情", "d", 1));
    store.addLog(entry("info", "策略", "i", 2));
    store.addLog(entry("warn", "账户", "w", 3));
    expect(useConsoleStore.getState().unreadErrorCount).toBe(0);

    store.addLog(entry("error", "委托", "e", 4));
    expect(useConsoleStore.getState().unreadErrorCount).toBe(1);
  });

  it("addLogs deduplicates within a single batch and across batches and merges newest-first by ts", () => {
    const store = useConsoleStore.getState();
    store.addLog(entry("info", "策略", "live-newest", 500));
    store.addLog(entry("warn", "账户", "live-mid", 300));

    store.addLogs([
      entry("info", "策略", "snap-old", 100),
      entry("info", "策略", "snap-old", 100), // intra-batch duplicate
      entry("warn", "账户", "live-mid", 300), // cross-batch duplicate
      entry("error", "委托", "snap-newer", 400),
      entry("info", "策略", "snap-newest", 600),
    ]);

    const logs = useConsoleStore.getState().logs;
    expect(logs.map((l) => [l.ts, l.message])).toEqual([
      [600, "snap-newest"],
      [500, "live-newest"],
      [400, "snap-newer"],
      [300, "live-mid"],
      [100, "snap-old"],
    ]);
  });

  it("addLogs preserves business logs over debug when merged count exceeds MAX_CONSOLE_LOGS", () => {
    const store = useConsoleStore.getState();
    const batch: LogEntry[] = [];
    for (let i = 0; i < 20; i++) {
      batch.push(entry("info", "策略", `biz-${i}`, i + 1));
    }
    for (let i = 0; i < 600; i++) {
      batch.push(entry("debug", "行情", `dbg-${i}`, 1000 + i));
    }
    store.addLogs(batch);
    const logs = useConsoleStore.getState().logs;
    expect(logs.length).toBe(MAX_CONSOLE_LOGS);
    expect(logs.filter((l) => l.level === "info").length).toBe(20);
    // Still sorted newest-first
    for (let i = 1; i < logs.length; i++) {
      expect(logs[i - 1].ts).toBeGreaterThanOrEqual(logs[i].ts);
    }
  });

  it("addLogs preserves newest-first order for same-millisecond snapshot batches", () => {
    const store = useConsoleStore.getState();
    const newer = entry("info", "策略", "newer-same-ms", 1000);
    const older = entry("info", "策略", "older-same-ms", 1000);

    store.addLogs([newer, older]);

    const logs = useConsoleStore.getState().logs;
    expect(logs).toHaveLength(2);
    expect(logs[0].message).toBe("newer-same-ms");
    expect(logs[1].message).toBe("older-same-ms");
    expect(logs[0].seq).toBeGreaterThan(logs[1].seq);
  });

  it("keeps warnTotal and errorTotal equal to warnCount and errorCount past MAX_CONSOLE_LOGS", () => {
    const store = useConsoleStore.getState();
    // Fill buffer with a mix of debug, info, warn, and error entries via addLog
    for (let i = 0; i < MAX_CONSOLE_LOGS + 40; i++) {
      const mod = i % 4;
      const lvl: LogEntry["level"] =
        mod === 0 ? "error" : mod === 1 ? "warn" : mod === 2 ? "info" : "debug";
      store.addLog(entry(lvl, "策略", `log-${i}`, i + 1));
    }
    let state = useConsoleStore.getState();
    expect(state.logs.length).toBe(MAX_CONSOLE_LOGS);
    expect(state.warnTotal).toBe(warnCount(state.logs));
    expect(state.errorTotal).toBe(errorCount(state.logs));

    // Push past cap with only warn/error so non-debug entries are evicted
    for (let i = 0; i < 60; i++) {
      const lvl: LogEntry["level"] = i % 2 === 0 ? "warn" : "error";
      store.addLog(entry(lvl, "委托", `evict-${i}`, 1000 + i));
    }
    state = useConsoleStore.getState();
    expect(state.logs.length).toBe(MAX_CONSOLE_LOGS);
    expect(state.warnTotal).toBe(warnCount(state.logs));
    expect(state.errorTotal).toBe(errorCount(state.logs));

    // Batch-add past cap via addLogs
    const batch: LogEntry[] = [];
    for (let i = 0; i < 120; i++) {
      const mod = i % 3;
      const lvl: LogEntry["level"] = mod === 0 ? "error" : mod === 1 ? "warn" : "info";
      batch.push(entry(lvl, "账户", `batch-${i}`, 2000 + i));
    }
    store.addLogs(batch);
    state = useConsoleStore.getState();
    expect(state.logs.length).toBe(MAX_CONSOLE_LOGS);
    expect(state.warnTotal).toBe(warnCount(state.logs));
    expect(state.errorTotal).toBe(errorCount(state.logs));
  });
});
