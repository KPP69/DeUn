import { useEffect } from "react";
import { api, onAccountLive, onBooks, onLog, onOrderUpdate } from "../lib/tauri";
import { useConsoleStore } from "../store/useConsoleStore";
import { useLiveStore } from "../store/useLiveStore";

/**
 * Root-only Tauri event subscriptions: market://books, account://live,
 * order://update, and app://log, plus one-shot runtime snapshot hydration.
 */
function isTauriRuntime(): boolean {
  return typeof window !== "undefined" && "__TAURI_INTERNALS__" in window;
}

function reportStreamError(prefix: string, e: unknown) {
  const detail = e instanceof Error ? e.message : String(e);
  console.error(`${prefix}：${detail}`);
  useConsoleStore.getState().addLog({
    ts: Date.now(),
    level: "error",
    source: "系统",
    message: `${prefix}：${detail}`,
  });
}

export function useLiveStream() {
  useEffect(() => {
    if (!isTauriRuntime()) return;
    let cancelled = false;
    let unbook: (() => void) | undefined;
    let unlive: (() => void) | undefined;
    let unorder: (() => void) | undefined;
    let unlog: (() => void) | undefined;

    void onBooks((books) => useLiveStore.getState().pushBookBatch(books))
      .then((u) => {
        if (cancelled) u();
        else unbook = u;
      })
      .catch((e) => reportStreamError("行情推送订阅失败", e));
    void onAccountLive((a) => useLiveStore.getState().setLive(a))
      .then((u) => {
        if (cancelled) u();
        else unlive = u;
      })
      .catch((e) => reportStreamError("账户实时订阅失败", e));
    void onOrderUpdate((o) => useLiveStore.getState().pushOrderUpdate(o))
      .then((u) => {
        if (cancelled) u();
        else unorder = u;
      })
      .catch((e) => reportStreamError("订单实时订阅失败", e));
    void onLog((l) => useConsoleStore.getState().addLog(l))
      .then((u) => {
        if (cancelled) u();
        else unlog = u;
      })
      .catch((e) => reportStreamError("日志实时订阅失败", e));

    const requestStartedAt = Date.now();
    api
      .getRuntimeSnapshot()
      .then((snap) => {
        if (cancelled) return;
        useLiveStore.getState().hydrateLiveBatch(snap.live, requestStartedAt);
        useLiveStore.getState().pushBookBatch(snap.books);
        useConsoleStore.getState().addLogs(snap.logs ?? []);
      })
      .catch((e) => {
        reportStreamError("启动快照加载失败", e);
      });

    return () => {
      cancelled = true;
      unbook?.();
      unlive?.();
      unorder?.();
      unlog?.();
    };
  }, []);
}
