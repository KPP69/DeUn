import { useCallback, useEffect, useRef, useState } from "react";
import { api, onStrategyView } from "../lib/tauri";
import type {
  AutoPoolAnalysis,
  CommonSymbolRank,
  PremiumAnalysis,
  SaveOutcome,
  StrategyFormValues,
  StrategyView,
} from "../lib/types";
import { validateSpreadForm } from "../components/strategy/spread/validate";
import { useInvoke } from "./useInvoke";
import { useVenueSchemas } from "./useVenueSchemas";
import { useAccountStore } from "../store/useAccountStore";
import { useVenueStore } from "../store/useVenueStore";
import { pushConsoleLog } from "../store/useConsoleStore";

export function useStrategies() {
  const list = useInvoke(() => api.listStrategies(), []);
  const { schemas: venueSchemas } = useVenueSchemas();
  const names = useVenueStore((s) => s.names);
  const accounts = useAccountStore((s) => s.accounts);
  const fetchAll = useAccountStore((s) => s.fetchAll);

  useEffect(() => {
    void fetchAll();
  }, [fetchAll]);

  const [liveViews, setLiveViews] = useState<StrategyView[] | null>(null);

  useEffect(() => {
    if (list.data !== null) {
      setLiveViews(list.data);
    }
  }, [list.data]);

  useEffect(() => {
    let cancelled = false;
    let unlisten: (() => void) | undefined;
    void onStrategyView((view) => {
      if (cancelled) return;
      setLiveViews((prev) => {
        if (!prev) return [view];
        const idx = prev.findIndex((item) => item.id === view.id);
        if (idx === -1) return prev;
        const next = [...prev];
        next[idx] = view;
        return next;
      });
    })
      .then((u) => {
        if (cancelled) u();
        else unlisten = u;
      })
      .catch(() => {});

    const t = setInterval(() => list.refresh(), 10_000);
    return () => {
      cancelled = true;
      unlisten?.();
      clearInterval(t);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const tradable = (venueSchemas ?? []).filter((s) => s.capabilities?.trading ?? s.supportsTrading);
  const effectiveData = liveViews ?? list.data;
  const instances = effectiveData ?? [];

  const [rankedSymbols, setRankedSymbols] = useState<CommonSymbolRank[] | null>(null);
  const [symbolsLoading, setSymbolsLoading] = useState(false);
  const loadGen = useRef(0);

  const loadRankedSymbols = useCallback(async (exA: string, exB: string, kind: string) => {
    if (!exA || !exB) {
      setRankedSymbols(null);
      return;
    }
    const gen = ++loadGen.current;
    setSymbolsLoading(true);
    try {
      const rows = await api.rankCommonSymbols(exA, exB, kind);
      if (gen === loadGen.current) setRankedSymbols(rows);
    } catch {
      if (gen === loadGen.current) setRankedSymbols([]);
    } finally {
      if (gen === loadGen.current) setSymbolsLoading(false);
    }
  }, []);

  const resetSymbols = useCallback(() => setRankedSymbols(null), []);

  const [saving, setSaving] = useState(false);

  const save = async (
    form: StrategyFormValues,
    ranked: CommonSymbolRank[] | null,
  ): Promise<SaveOutcome> => {
    const validated = validateSpreadForm(form, ranked, venueSchemas);
    if (!validated.ok) {
      return { ok: false, errors: validated.errors };
    }
    const { input } = validated;

    setSaving(true);
    try {
      const res = await api.saveStrategy(input);
      list.refresh();
      return { ok: true, warning: res.warning };
    } catch (e) {
      pushConsoleLog("error", "策略", e instanceof Error ? e.message : String(e));
      return null;
    } finally {
      setSaving(false);
    }
  };

  const [togglingId, setTogglingId] = useState<string | null>(null);
  const toggle = async (v: StrategyView, next: boolean) => {
    if (togglingId) return;
    setTogglingId(v.id);
    try {
      await api.setStrategyEnabled(v.id, next);
      list.refresh();
    } catch (e) {
      pushConsoleLog("error", "策略", e instanceof Error ? e.message : String(e));
    } finally {
      setTogglingId(null);
    }
  };

  const remove = async (v: StrategyView) => {
    try {
      await api.deleteStrategy(v.id);
      list.refresh();
    } catch (e) {
      pushConsoleLog("error", "策略", e instanceof Error ? e.message : String(e));
    }
  };

  const [disablingAll, setDisablingAll] = useState(false);
  const disableAll = async () => {
    if (disablingAll) return;
    setDisablingAll(true);
    try {
      await api.disableAllStrategies();
      list.refresh();
    } catch (e) {
      pushConsoleLog("error", "策略", e instanceof Error ? e.message : String(e));
    } finally {
      setDisablingAll(false);
    }
  };

  const [analyzingId, setAnalyzingId] = useState<string | null>(null);
  const analyze = async (
    v: StrategyView,
  ): Promise<
    | { mode: "auto"; pool: AutoPoolAnalysis }
    | { mode: "manual"; result: PremiumAnalysis }
    | null
  > => {
    if (analyzingId) return null;
    setAnalyzingId(v.id);
    try {
      if (v.mode === "auto") {
        const pool = await api.analyzeAutoPool(v.id);
        return { mode: "auto", pool };
      }
      const pairKey = `${v.legA.exchangeId}|${v.legA.symbol}|${v.legB.exchangeId}|${v.legB.symbol}`;
      const accA = accounts.find((a) => a.id === v.legA.accountId);
      const accB = accounts.find((a) => a.id === v.legB.accountId);
      const feesBps =
        accA || accB
          ? ((accA?.takerFeePct ?? 0) + (accB?.takerFeePct ?? 0)) * 100
          : v.params.feeBpsA + v.params.feeBpsB;
      const result = await api.analyzePremium(pairKey, 24, feesBps);
      return { mode: "manual", result };
    } catch (e) {
      pushConsoleLog("error", "策略", e instanceof Error ? e.message : String(e));
      return null;
    } finally {
      setAnalyzingId(null);
    }
  };

  return {
    instances,
    listData: effectiveData,
    listLoading: list.loading,
    listError: list.error,
    refreshList: list.refresh,
    tradable,
    names,
    accounts,
    rankedSymbols,
    symbolsLoading,
    loadRankedSymbols,
    resetSymbols,
    save,
    saving,
    toggle,
    togglingId,
    remove,
    disableAll,
    disablingAll,
    analyze,
    analyzingId,
  };
}
