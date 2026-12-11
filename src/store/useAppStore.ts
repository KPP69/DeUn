import { create } from "zustand";
import { api } from "../lib/tauri";
import type { AppInfo } from "../lib/types";

export type PageKey = "account" | "strategy" | "trading" | "data" | "system";

let appInfoInFlight: Promise<void> | null = null;

type S = {
  page: PageKey;
  setPage: (p: PageKey) => void;
  appInfo: AppInfo | null;
  loadAppInfo: () => Promise<void>;
};

export const useAppStore = create<S>((set, get) => ({
  page: "trading",
  setPage: (page) => set({ page }),
  appInfo: null,
  loadAppInfo: async () => {
    if (get().appInfo !== null) return;
    if (appInfoInFlight) return appInfoInFlight;
    appInfoInFlight = api
      .getAppInfo()
      .then((info) => set({ appInfo: info }))
      .catch(() => {})
      .finally(() => {
        appInfoInFlight = null;
      });
    return appInfoInFlight;
  },
}));
