import { create } from "zustand";
import { api } from "../lib/tauri";
import type { StrategyPairView, StrategyView } from "../lib/types";

interface StrategyStoreState {
  strategies: StrategyView[] | null;
  pairs: StrategyPairView[] | null;
  loading: boolean;
  refreshing: boolean;
  error: string | null;
  lastUpdatedAt: number | null;
  refresh: (opts?: { maxAgeMs?: number }) => Promise<void>;
}

let inFlightRefresh: Promise<void> | null = null;
let pendingForceRefresh = false;

/**
 * Shared strategy list & pair store — single source of truth so Sidebar,
 * StrategyPage, and TradingPage share one IPC poller via `api.listStrategyPairs()`.
 */
export const useStrategyStore = create<StrategyStoreState>((set, get) => ({
  strategies: null,
  pairs: null,
  loading: false,
  refreshing: false,
  error: null,
  lastUpdatedAt: null,
  refresh: async (opts) => {
    const maxAgeMs = opts?.maxAgeMs ?? 0;
    const state = get();
    if (
      maxAgeMs > 0 &&
      state.pairs !== null &&
      state.lastUpdatedAt !== null &&
      Date.now() - state.lastUpdatedAt < maxAgeMs
    ) {
      return;
    }
    if (inFlightRefresh) {
      if (maxAgeMs === 0) {
        pendingForceRefresh = true;
        await inFlightRefresh;
        if (pendingForceRefresh) {
          pendingForceRefresh = false;
          return get().refresh({ maxAgeMs: 0 });
        }
        // Another concurrent forced caller may have already consumed `pendingForceRefresh`
        // and started the fresh request; await it rather than returning stale state.
        if (inFlightRefresh) {
          return inFlightRefresh;
        }
        return;
      }
      return inFlightRefresh;
    }
    set((s) => ({ loading: s.pairs === null, refreshing: true }));
    inFlightRefresh = (async () => {
      try {
        const pairs = await api.listStrategyPairs();
        const strategies = pairs.flatMap((p) => p.strategies);
        set({
          pairs,
          strategies,
          loading: false,
          refreshing: false,
          error: null,
          lastUpdatedAt: Date.now(),
        });
      } catch (e) {
        set({
          loading: false,
          refreshing: false,
          error: e instanceof Error ? e.message : String(e),
        });
      } finally {
        inFlightRefresh = null;
      }
    })();
    return inFlightRefresh;
  },
}));
