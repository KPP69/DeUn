import { useEffect } from "react";
import { api, onAccountLive, onBooks, onLog, onOrderUpdate } from "../lib/tauri";
import { useConsoleStore } from "../store/useConsoleStore";
import { useLiveStore } from "../store/useLiveStore";

/**
 * Root-only Tauri event subscriptions: market://books, account://live,
 * order://update, and app://log, plus one-shot runtime snapshot hydration.
 */
export function useLiveStream() {
  useEffect(() => {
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
      .catch(() => {});
    void onAccountLive((a) => useLiveStore.getState().setLive(a))
      .then((u) => {
        if (cancelled) u();
        else unlive = u;
      })
      .catch(() => {});
    void onOrderUpdate((o) => useLiveStore.getState().pushOrderUpdate(o))
      .then((u) => {
        if (cancelled) u();
        else unorder = u;
      })
      .catch(() => {});
    void onLog((l) => useConsoleStore.getState().addLog(l))
      .then((u) => {
        if (cancelled) u();
        else unlog = u;
      })
      .catch(() => {});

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
        console.error(
          `启动快照加载失败：${e instanceof Error ? e.message : String(e)}`,
        );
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
