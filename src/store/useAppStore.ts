import { create } from "zustand";
import { api } from "../lib/tauri";
import type { AppInfo } from "../lib/types";
import { useStrategyUiStore } from "./useStrategyUiStore";

export type PageKey = "account" | "strategy" | "trading" | "data" | "system";

const VALID_PAGE_KEYS: readonly PageKey[] = ["account", "strategy", "trading", "data", "system"];

export function initialPageFromHash(): PageKey {
  if (typeof window === "undefined") return "trading";
  const h = window.location.hash.replace(/^#\/?/, "") as PageKey;
  return VALID_PAGE_KEYS.includes(h) ? h : "trading";
}

let appInfoInFlight: Promise<void> | null = null;

type S = {
  page: PageKey;
  pendingNavPage: PageKey | null;
  setPage: (p: PageKey) => void;
  requestPageChange: (p: PageKey) => void;
  cancelPendingNav: () => void;
  confirmPendingNav: () => void;
  appInfo: AppInfo | null;
  loadAppInfo: () => Promise<void>;
};

export const useAppStore = create<S>((set, get) => ({
  page: initialPageFromHash(),
  pendingNavPage: null,
  setPage: (page) => set({ page, pendingNavPage: null }),
  requestPageChange: (next) => {
    const cur = get().page;
    if (next === cur) return;
    if (cur === "strategy" && useStrategyUiStore.getState().isEditingDirty()) {
      set({ pendingNavPage: next });
      return;
    }
    set({ page: next, pendingNavPage: null });
  },
  cancelPendingNav: () => set({ pendingNavPage: null }),
  confirmPendingNav: () => {
    const next = get().pendingNavPage;
    if (!next) return;
    useStrategyUiStore.getState().backToList();
    set({ page: next, pendingNavPage: null });
  },
  appInfo: null,
  loadAppInfo: async () => {
    if (get().appInfo !== null) return;
    if (appInfoInFlight) return appInfoInFlight;
    appInfoInFlight = api
      .getAppInfo()
      .then((info) => set({ appInfo: info }))
      .catch((e) => console.warn('[app] getAppInfo failed:', e))
      .finally(() => {
        appInfoInFlight = null;
      });
    return appInfoInFlight;
  },
}));
