import { useEffect } from "react";
import { api, onAccountLive, onBookWake, onLog, onOrderUpdate } from "../lib/tauri";
import type { OrderBook } from "../lib/types";
import { useConsoleStore } from "../store/useConsoleStore";
import { useLiveStore } from "../store/useLiveStore";

/**
 * Root-only Tauri event subscriptions:
 * - High-frequency orderbooks use native 60 Hz zero-eval `book://wake` + rAF single-flight
 *   `drain_books_bin` (8B header + 40B/slot LE binary `ArrayBuffer`).
 * - Control events (`account://live`, `order://update`, `app://log`) bypass rAF immediately.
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

interface SlotMeta {
  adapterId: string;
  symbol: string;
}

export function decodeBooksBin(
  buf: ArrayBuffer,
  slotDir: Map<number, SlotMeta>,
): { books: OrderBook[]; hasUnknownSlot: boolean } {
  if (buf.byteLength < 8) return { books: [], hasUnknownSlot: false };
  const view = new DataView(buf);
  const count = view.getUint32(0, true);
  const tsSec = view.getUint32(4, true);
  const tsMs = tsSec > 0 ? tsSec * 1000 : Date.now();
  const maxEntries = Math.floor((buf.byteLength - 8) / 40);
  const n = Math.min(count, maxEntries);
  const books: OrderBook[] = [];
  let hasUnknownSlot = false;
  for (let i = 0; i < n; i++) {
    const off = 8 + i * 40;
    const slotId = view.getUint32(off, true);
    const meta = slotDir.get(slotId);
    if (!meta) {
      hasUnknownSlot = true;
      continue;
    }
    const bidPx = view.getFloat64(off + 8, true);
    const bidQty = view.getFloat64(off + 16, true);
    const askPx = view.getFloat64(off + 24, true);
    const askQty = view.getFloat64(off + 32, true);
    books.push({
      adapterId: meta.adapterId,
      symbol: meta.symbol,
      bids: bidPx > 0 && bidQty > 0 ? [[bidPx, bidQty]] : [],
      asks: askPx > 0 && askQty > 0 ? [[askPx, askQty]] : [],
      ts: tsMs,
    });
  }
  return { books, hasUnknownSlot };
}

export function useLiveStream() {
  useEffect(() => {
    if (!isTauriRuntime()) return;
    let cancelled = false;
    let unwake: (() => void) | undefined;
    let unlive: (() => void) | undefined;
    let unorder: (() => void) | undefined;
    let unlog: (() => void) | undefined;

    const slotDir = new Map<number, SlotMeta>();
    let rafId: number | null = null;
    let inFlight = false;
    let dirtyAgain = false;

    const refreshSlotDirectory = async () => {
      try {
        const entries = await api.getBookSlotDirectory();
        if (cancelled) return;
        for (const e of entries) {
          slotDir.set(e.slotId, { adapterId: e.adapterId, symbol: e.symbol });
        }
      } catch {
        // Non-fatal: retried on next wake
      }
    };

    const runDrain = async () => {
      if (cancelled || inFlight) {
        if (!cancelled) dirtyAgain = true;
        return;
      }
      inFlight = true;
      dirtyAgain = false;
      try {
        const buf = await api.drainBooksBin();
        if (cancelled) return;
        let { books, hasUnknownSlot } = decodeBooksBin(buf, slotDir);
        if (hasUnknownSlot) {
          await refreshSlotDirectory();
          if (cancelled) return;
          ({ books } = decodeBooksBin(buf, slotDir));
        }
        if (books.length > 0) {
          useLiveStore.getState().pushBookBatch(books);
        }
      } catch (e) {
        if (!cancelled) reportStreamError("行情二进制拉取失败", e);
      } finally {
        inFlight = false;
        if (!cancelled && dirtyAgain) {
          scheduleDrain();
        }
      }
    };

    const scheduleDrain = () => {
      if (cancelled) return;
      if (inFlight) {
        dirtyAgain = true;
        return;
      }
      if (rafId !== null) return;
      rafId = window.requestAnimationFrame(() => {
        rafId = null;
        void runDrain();
      });
    };

    void refreshSlotDirectory();
    void onBookWake(() => scheduleDrain())
      .then((u) => {
        if (cancelled) u();
        else unwake = u;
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
      if (rafId !== null) {
        window.cancelAnimationFrame(rafId);
        rafId = null;
      }
      unwake?.();
      unlive?.();
      unorder?.();
      unlog?.();
    };
  }, []);
}
