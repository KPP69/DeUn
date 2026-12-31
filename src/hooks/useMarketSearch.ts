import { useCallback, useEffect, useRef, useState } from "react";
import { api, onCatalogUpdated } from "../lib/tauri";
import type { CatalogStatus, MarketInfo } from "../lib/types";
import { useDataUiStore } from "../store/useDataUiStore";
import { toast } from "../store/useToastStore";
import { useInvoke } from "./useInvoke";

/** Canonical order-invariant signature for deduplicating `setStreamSymbols` IPC calls. */
export function streamSignature(keys: { exchangeId: string; symbol: string }[]): string {
  return [...new Set(keys.map((k) => `${k.exchangeId}:${k.symbol}`))].sort().join(",");
}

/**
 * Data page manual search state:
 * - Typing edits `query` only; `searchNow()` submits explicitly.
 * - `clearSearch()` resets query, submittedQuery, results, and WS streams.
 * - `setStreamSymbols` is deduplicated via `lastStreamSigRef` so catalog
 *   updates never spam unchanged subscriptions.
 * - `searchGen` bumps only on fresh searches / filter changes so DataPage
 *   can lock row sort order and update live prices in-place without jumping.
 */
export function shouldSkipMarketSearchTick(mode: "fresh" | "tick", freshInFlight: boolean): boolean {
  return mode === "tick" && freshInFlight;
}

export function useMarketSearch() {
  const query = useDataUiStore((s) => s.query);
  const setQuery = useDataUiStore((s) => s.setQuery);
  const submittedQuery = useDataUiStore((s) => s.submittedQuery);
  const setSubmittedQuery = useDataUiStore((s) => s.setSubmittedQuery);
  const checked = useDataUiStore((s) => s.checked);
  const setChecked = useDataUiStore((s) => s.setChecked);

  const [results, setResults] = useState<MarketInfo[]>([]);
  const [searchGen, setSearchGen] = useState(0);
  const [searched, setSearched] = useState(false);
  const [searching, setSearching] = useState(false);
  const [notReady, setNotReady] = useState(false);
  const [searchError, setSearchError] = useState<string | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const refreshingRef = useRef(false);
  const [cacheUpdatedAt, setCacheUpdatedAt] = useState<number | null>(null);
  const [expandedKey, setExpandedKey] = useState<string | null>(null);
  const reqId = useRef(0);
  const freshInFlightRef = useRef(false);
  const lastStreamSigRef = useRef<string>("");

  const status = useInvoke(() => api.getCatalogStatus(), []);
  const refreshStatus = status.refresh;
  const venueStatus: CatalogStatus | null = status.data;

  const runSearch = useCallback(
    async (q: string, exchangeIds: string[], mode: "fresh" | "tick" = "fresh") => {
      const trimmed = q.trim();
      if (!trimmed) {
        reqId.current += 1;
        freshInFlightRef.current = false;
        setResults([]);
        setSearchGen((g) => g + 1);
        setSearched(false);
        setSearching(false);
        setNotReady(false);
        setSearchError(null);
        setExpandedKey(null);
        return;
      }
      if (shouldSkipMarketSearchTick(mode, freshInFlightRef.current)) {
        return;
      }
      const id = ++reqId.current;
      if (mode === "fresh") {
        freshInFlightRef.current = true;
        setSearching(true);
      }
      try {
        const rows = await api.searchMarketInfo(trimmed, exchangeIds);
        if (reqId.current === id) {
          setResults(rows);
          setSearched(true);
          setNotReady(false);
          setSearchError(null);
          if (mode === "fresh") {
            setExpandedKey(null);
            setSearchGen((g) => g + 1);
            if (rows.some((r) => r.quoteAt == null || r.markPx == null) && exchangeIds.length > 0) {
              void api.refreshQuotes(exchangeIds, false).catch((e) => console.warn('[market] refreshQuotes failed:', e));
            }
          }
          if (rows.length > 0) {
            setCacheUpdatedAt(Math.max(...rows.map((r) => r.updatedAt)));
          }
        }
      } catch (e) {
        if (reqId.current === id && mode === "fresh") {
          const msg = e instanceof Error ? e.message : String(e);
          setResults([]);
          setSearched(true);
          if (msg.includes("目录未就绪")) {
            setNotReady(true);
            setSearchError(null);
          } else {
            setNotReady(false);
            setSearchError(msg);
          }
        }
      } finally {
        if (reqId.current === id) {
          if (mode === "fresh") freshInFlightRef.current = false;
          setSearching(false);
        }
      }
    },
    [],
  );

  // Re-run submitted query when venue filter changes or page remounts.
  useEffect(() => {
    const latestQuery = useDataUiStore.getState().submittedQuery;
    if (!latestQuery.trim()) {
      void runSearch("", checked, "fresh");
      return;
    }
    void runSearch(latestQuery, checked, "fresh");
  }, [checked, runSearch]);

  useEffect(() => {
    let unlisten: (() => void) | undefined;
    let cancelled = false;
    void onCatalogUpdated(() => {
      refreshStatus();
      const s = useDataUiStore.getState();
      if (s.submittedQuery.trim()) {
        void runSearch(s.submittedQuery, s.checked, "tick");
      }
    })
      .then((u) => {
        if (cancelled) u();
        else unlisten = u;
      })
      .catch((e) => console.warn('[market] onCatalogUpdated subscribe failed:', e));
    return () => {
      cancelled = true;
      unlisten?.();
    };
  }, [runSearch, refreshStatus]);

  // Reconcile WS streams ONLY when the serialized sorted key set actually changes.
  useEffect(() => {
    const keys =
      !submittedQuery.trim()
        ? []
        : results.map((r) => ({ exchangeId: r.exchangeId, symbol: r.symbol }));
    const sig = streamSignature(keys);
    if (sig === lastStreamSigRef.current) return;
    lastStreamSigRef.current = sig;
    void api.setStreamSymbols(keys, "page:data").catch((e) => console.warn("[market] setStreamSymbols failed:", e));
  }, [submittedQuery, results]);

  // Unsubscribe on unmount.
  useEffect(() => () => {
    if (lastStreamSigRef.current !== "") {
      lastStreamSigRef.current = "";
      void api.setStreamSymbols([], "page:data").catch((e) => console.warn("[market] setStreamSymbols clear failed:", e));
    }
  }, []);

  const searchNow = useCallback(
    (overrideQuery?: string) => {
      const q = (overrideQuery ?? query).trim();
      if (overrideQuery !== undefined) setQuery(overrideQuery);
      setSubmittedQuery(q);
      void runSearch(q, checked, "fresh");
    },
    [query, checked, runSearch, setQuery, setSubmittedQuery],
  );

  const clearSearch = useCallback(() => {
    setQuery("");
    setSubmittedQuery("");
    void runSearch("", checked, "fresh");
    if (lastStreamSigRef.current !== "") {
      lastStreamSigRef.current = "";
      void api.setStreamSymbols([], "page:data").catch((e) => console.warn("[market] setStreamSymbols clear failed:", e));
    }
  }, [checked, runSearch, setQuery, setSubmittedQuery]);

  const retrySearch = useCallback(() => {
    if (submittedQuery.trim()) void runSearch(submittedQuery, checked, "fresh");
  }, [submittedQuery, checked, runSearch]);

  const onRefresh = useCallback(async () => {
    if (refreshingRef.current) return;
    refreshingRef.current = true;
    setRefreshing(true);
    try {
      const currentChecked = useDataUiStore.getState().checked;
      const staleCatalog =
        !cacheUpdatedAt || Date.now() - cacheUpdatedAt > 10 * 60_000;
      if (staleCatalog) {
        const r = await api.refreshMarketCatalog(currentChecked);
        if (r.updatedAt > 0) setCacheUpdatedAt(r.updatedAt);
      } else {
        await api.refreshQuotes(currentChecked, true);
      }
      refreshStatus();
      const { submittedQuery: latestQuery, checked: latestChecked } =
        useDataUiStore.getState();
      if (latestQuery.trim()) await runSearch(latestQuery, latestChecked, "fresh");
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      refreshingRef.current = false;
      setRefreshing(false);
    }
  }, [cacheUpdatedAt, runSearch, refreshStatus, setCacheUpdatedAt]);

  return {
    query,
    setQuery,
    submittedQuery,
    checked,
    setChecked,
    results,
    searchGen,
    searched,
    searching,
    notReady,
    searchError,
    retrySearch,
    refreshing,
    cacheUpdatedAt,
    venueStatus,
    expandedKey,
    setExpandedKey,
    searchNow,
    clearSearch,
    onRefresh,
  };
}
