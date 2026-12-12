import { beforeEach, describe, expect, it } from "vitest";
import {
  LOG_DEDUP_WINDOW_MS,
  pushConsoleLog,
  useConsoleStore,
  warnCount,
} from "../src/store/useConsoleStore";

describe("useConsoleStore", () => {
  beforeEach(() => {
    useConsoleStore.setState({
      logs: [],
      filter: "all",
      unreadErrorCount: 0,
      consoleOpen: false,
    });
  });

  it("counts both warn and error logs in unread badge while console is closed", () => {
    const store = useConsoleStore.getState();
    store.addLog({ ts: 1000, level: "info", source: "策略", message: "已启动" });
    expect(useConsoleStore.getState().unreadErrorCount).toBe(0);

    store.addLog({ ts: 1010, level: "warn", source: "策略", message: "账户 WS 降级" });
    expect(useConsoleStore.getState().unreadErrorCount).toBe(1);

    store.addLog({ ts: 1020, level: "error", source: "交易", message: "下单失败：保证金不足" });
    expect(useConsoleStore.getState().unreadErrorCount).toBe(2);
    expect(warnCount(useConsoleStore.getState().logs)).toBe(2);
  });

  it("resets unread badge to 0 when console opens and ignores new alerts while open", () => {
    const store = useConsoleStore.getState();
    store.addLog({ ts: 1000, level: "warn", source: "策略", message: "冷却中" });
    store.addLog({ ts: 1010, level: "error", source: "账户", message: "连接失败" });
    expect(useConsoleStore.getState().unreadErrorCount).toBe(2);

    store.setConsoleOpen(true);
    expect(useConsoleStore.getState().unreadErrorCount).toBe(0);

    store.addLog({ ts: 1020, level: "error", source: "交易", message: "撤单失败" });
    expect(useConsoleStore.getState().unreadErrorCount).toBe(0);
    expect(useConsoleStore.getState().logs).toHaveLength(3);
  });

  it("deduplicates identical level + message within 1500ms window", () => {
    const store = useConsoleStore.getState();
    store.addLog({ ts: 10_000, level: "error", source: "策略", message: "保存策略失败：参数无效" });
    // Duplicate from frontend catch within 1500ms -> ignored (even if source differs)
    store.addLog({
      ts: 10_000 + LOG_DEDUP_WINDOW_MS,
      level: "error",
      source: "前端",
      message: "保存策略失败：参数无效",
    });
    expect(useConsoleStore.getState().logs).toHaveLength(1);
    expect(useConsoleStore.getState().unreadErrorCount).toBe(1);

    // Same message after 1500ms -> accepted
    store.addLog({
      ts: 10_000 + LOG_DEDUP_WINDOW_MS + 1,
      level: "error",
      source: "策略",
      message: "保存策略失败：参数无效",
    });
    expect(useConsoleStore.getState().logs).toHaveLength(2);
    expect(useConsoleStore.getState().unreadErrorCount).toBe(2);

    // Different level with same message within 1500ms -> accepted
    store.addLog({
      ts: 10_000 + LOG_DEDUP_WINDOW_MS + 100,
      level: "warn",
      source: "策略",
      message: "保存策略失败：参数无效",
    });
    expect(useConsoleStore.getState().logs).toHaveLength(3);
    expect(useConsoleStore.getState().unreadErrorCount).toBe(3);
  });

  it("pushConsoleLog writes structured entry and clear resets everything", () => {
    pushConsoleLog("warn", "系统", "代理配置回退");
    const st = useConsoleStore.getState();
    expect(st.logs).toHaveLength(1);
    expect(st.logs[0].level).toBe("warn");
    expect(st.logs[0].source).toBe("系统");
    expect(st.logs[0].message).toBe("代理配置回退");
    expect(st.unreadErrorCount).toBe(1);

    st.clear();
    expect(useConsoleStore.getState().logs).toHaveLength(0);
    expect(useConsoleStore.getState().unreadErrorCount).toBe(0);
  });
});
