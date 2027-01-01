import { create } from "zustand";

/**
 * Toasts: bottom-right (auto-offset above ConsoleDrawer when open),
 * auto-dismiss after 3s, error / warn only (silent success rule).
 * Messages show verbatim — write-op failures pass the backend's own
 * error text, never a rewrite. At most 3 visible at once; further
 * pushes queue and are promoted (fresh 3s timer) as visible ones dismiss.
 */
type ToastKind = "error" | "warn";
type ToastItem = { id: number; kind: ToastKind; message: string };

let nextId = 1;

const AUTO_DISMISS_MS = 3000;
const MAX_TOAST_QUEUE = 20;
const timers = new Map<number, ReturnType<typeof setTimeout>>();

type S = {
  toasts: ToastItem[];
  queue: ToastItem[];
  push: (kind: ToastKind, message: string) => void;
  dismiss: (id: number) => void;
};

function schedule(id: number) {
  const prev = timers.get(id);
  if (prev !== undefined) clearTimeout(prev);
  timers.set(
    id,
    setTimeout(() => {
      timers.delete(id);
      useToastStore.getState().dismiss(id);
    }, AUTO_DISMISS_MS),
  );
}

export const useToastStore = create<S>((set, get) => ({
  toasts: [],
  queue: [],
  push: (kind, message) => {
    const cur = get();
    if (
      cur.toasts.some((t) => t.kind === kind && t.message === message) ||
      cur.queue.some((t) => t.kind === kind && t.message === message)
    ) {
      return;
    }
    const item = { id: nextId++, kind, message };
    if (cur.toasts.length < 3) {
      set((s) => ({ toasts: [...s.toasts, item] }));
      schedule(item.id);
    } else {
      set((s) => ({ queue: [...s.queue, item].slice(-MAX_TOAST_QUEUE) }));
    }
  },
  dismiss: (id) => {
    const timer = timers.get(id);
    if (timer !== undefined) {
      clearTimeout(timer);
      timers.delete(id);
    }
    const s = get();
    if (!s.toasts.some((t) => t.id === id)) return;
    const next = s.queue[0];
    set({
      toasts: s.toasts.filter((t) => t.id !== id),
      queue: s.queue.slice(1),
    });
    if (next) {
      set((s2) => ({ toasts: [...s2.toasts, next] }));
      schedule(next.id);
    }
  },
}));

/** Call from anywhere (stores included): `toast.error(errText(e))` or `toast.warn(msg)`. */
export const toast = {
  error: (message: string) => useToastStore.getState().push("error", message),
  warn: (message: string) => useToastStore.getState().push("warn", message),
};
