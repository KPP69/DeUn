import { create } from "zustand";
import { api } from "../lib/tauri";
import type { StrategyPairView, StrategyView } from "../lib/types";

interface StrategyStoreState {
  strategies: StrategyView[] | null;
  pairs: StrategyPairView[] | null;
  loading: boolean;
  error: string | null;
  lastUpdatedAt: number | null;
  refresh: () => Promise<void>;
}

let inFlightRefresh: Promise<void> | null = null;

/**
 * Shared strategy list & pair store — single source of truth so Sidebar,
 * StrategyPage, and TradingPage never run redundant parallel IPC pollers.
 */
export const useStrategyStore = create<StrategyStoreState>((set) => ({
  strategies: null,
  pairs: null,
  loading: false,
  error: null,
  lastUpdatedAt: null,
  refresh: async () => {
    if (inFlightRefresh) return inFlightRefresh;
    set((s) => ({ loading: s.strategies === null }));
    inFlightRefresh = (async () => {
      try {
        const [strategies, pairs] = await Promise.all([
          api.listStrategies(),
          api.listStrategyPairs(),
        ]);
        set({
          strategies,
          pairs,
          loading: false,
          error: null,
          lastUpdatedAt: Date.now(),
        });
      } catch (e) {
        set({
          loading: false,
          error: e instanceof Error ? e.message : String(e),
        });
      } finally {
        inFlightRefresh = null;
      }
    })();
    return inFlightRefresh;
  },
}));
