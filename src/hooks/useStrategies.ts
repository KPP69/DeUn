import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api } from "../lib/tauri";
import type {
  AccountView,
  CommonSymbolRank,
  LegRef,
  PairSignalBundle,
  RotationFormValues,
  SaveOutcome,
  StrategyFormValues,
  StrategyPairView,
  StrategyView,
} from "../lib/types";
import { validateSpreadForm } from "../components/strategy/spread/validate";
import { validateRotationForm } from "../components/strategy/rotation/validate";
import { useSingleKeyAction } from "./useKeyedAction";
import { useVenueSchemas } from "./useVenueSchemas";
import { useAccountStore } from "../store/useAccountStore";
import { useStrategyStore } from "../store/useStrategyStore";
import { useVenueStore } from "../store/useVenueStore";
import { toast } from "../store/useToastStore";

/** Resolve round-trip taker fees in bps with independent per-leg fallback. */
export function resolveStrategyFeesBps(
  v: {
    legA: Pick<StrategyView["legA"], "accountId">;
    legB: Pick<StrategyView["legB"], "accountId">;
    params: Pick<StrategyView["params"], "feeBpsA" | "feeBpsB">;
  },
  accounts: readonly Pick<AccountView, "id" | "takerFeePct">[],
): number {
  const accA = accounts.find((a) => a.id === v.legA.accountId);
  const accB = accounts.find((a) => a.id === v.legB.accountId);
  const feeBpsA = accA?.takerFeePct != null ? accA.takerFeePct * 100 : v.params.feeBpsA;
  const feeBpsB = accB?.takerFeePct != null ? accB.takerFeePct * 100 : v.params.feeBpsB;
  return feeBpsA + feeBpsB;
}

export function useStrategies() {
  const pairsData = useStrategyStore((s) => s.pairs);
  const listLoading = useStrategyStore((s) => s.loading);
  const listRefreshing = useStrategyStore((s) => s.refreshing);
  const listError = useStrategyStore((s) => s.error);
  const storeRefresh = useStrategyStore((s) => s.refresh);
  const refreshList = useCallback(() => {
    void storeRefresh();
  }, [storeRefresh]);
  const { schemas: venueSchemas } = useVenueSchemas();
  const names = useVenueStore((s) => s.names);
  const accounts = useAccountStore((s) => s.accounts);
  const fetchAll = useAccountStore((s) => s.fetchAll);

  useEffect(() => {
    void fetchAll();
    void storeRefresh({ maxAgeMs: 9_000 });
  }, [fetchAll, storeRefresh]);

  useEffect(() => {
    const tick = () => {
      if (typeof document !== "undefined" && document.hidden) return;
      void storeRefresh({ maxAgeMs: 9_000 });
    };
    const onVis = () => {
      if (typeof document !== "undefined" && !document.hidden) tick();
    };
    const t = setInterval(tick, 10_000);
    document.addEventListener("visibilitychange", onVis);
    return () => {
      clearInterval(t);
      document.removeEventListener("visibilitychange", onVis);
    };
  }, [storeRefresh]);

  const tradable = useMemo(
    () => (venueSchemas ?? []).filter((s) => s.capabilities.trading),
    [venueSchemas],
  );
  const pairs: StrategyPairView[] = useMemo(() => pairsData ?? [], [pairsData]);
  const instances: StrategyView[] = useMemo(
    () => pairs.flatMap((p) => p.strategies),
    [pairs],
  );
  const listData: StrategyView[] | null = pairsData === null ? null : instances;

  const [rankedSymbols, setRankedSymbols] = useState<CommonSymbolRank[] | null>(null);
  const [symbolsLoading, setSymbolsLoading] = useState(false);
  const loadGen = useRef(0);

  const loadRankedSymbols = useCallback(async (exA: string, exB: string, kind: string) => {
    if (!exA || !exB) {
      loadGen.current += 1;
      setRankedSymbols(null);
      setSymbolsLoading(false);
      return;
    }
    const gen = ++loadGen.current;
    setSymbolsLoading(true);
    try {
      const rows = await api.rankCommonSymbols(exA, exB, kind);
      if (gen === loadGen.current) setRankedSymbols(rows);
    } catch (e) {
      if (gen === loadGen.current) {
        toast.error(e instanceof Error ? e.message : String(e));
        setRankedSymbols([]);
      }
    } finally {
      if (gen === loadGen.current) setSymbolsLoading(false);
    }
  }, []);

  const resetSymbols = useCallback(() => {
    loadGen.current += 1;
    setRankedSymbols(null);
    setSymbolsLoading(false);
  }, []);

  const [creatingPair, setCreatingPair] = useState(false);
  const creatingPairRef = useRef(false);
  const createPair = async (legA: LegRef, legB: LegRef): Promise<boolean> => {
    if (creatingPairRef.current) return false;
    creatingPairRef.current = true;
    setCreatingPair(true);
    try {
      await api.createStrategyPair(legA, legB);
      refreshList();
      return true;
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      return false;
    } finally {
      creatingPairRef.current = false;
      setCreatingPair(false);
    }
  };

  const togglePairAct = useSingleKeyAction();
  const togglingPairId = togglePairAct.activeKey;
  const deletePairAct = useSingleKeyAction();
  const deletingPairId = deletePairAct.activeKey;

  const togglePair = async (pairId: string, enabled: boolean): Promise<boolean> => {
    if (deletePairAct.isActive(pairId)) return false;
    const res = await togglePairAct.run(pairId, async () => {
      try {
        await api.setPairEnabled(pairId, enabled);
        return true;
      } finally {
        refreshList();
      }
    });
    return res === true;
  };

  const deletePair = async (pairId: string): Promise<void> => {
    if (togglePairAct.isActive(pairId)) return;
    await deletePairAct.run(pairId, async () => {
      try {
        await api.deleteStrategyPair(pairId);
      } finally {
        refreshList();
      }
    });
  };

  const [saving, setSaving] = useState(false);
  const savingRef = useRef(false);

  const [masterOffNoticePairId, setMasterOffNoticePairId] = useState<string | null>(null);

  const notifyIfMasterOff = (pairId: string | null | undefined, subEnabled: boolean) => {
    if (!subEnabled || !pairId) return;
    const p = useStrategyStore.getState().pairs?.find((x) => x.id === pairId);
    if (p && !p.masterEnabled) {
      setMasterOffNoticePairId(p.id);
    }
  };

  const save = async (
    form: StrategyFormValues,
    ranked: CommonSymbolRank[] | null,
  ): Promise<SaveOutcome> => {
    if (savingRef.current) return null;
    const existing = form.id ? instances.find((i) => i.id === form.id) ?? null : null;
    const validated = validateSpreadForm(form, ranked, venueSchemas, existing);
    if (!validated.ok) {
      return { ok: false, errors: validated.errors };
    }
    const { input } = validated;

    savingRef.current = true;
    setSaving(true);
    try {
      const res = await api.saveStrategy(input);
      notifyIfMasterOff(res.instance.pairId ?? form.pairId, form.enabled);
      refreshList();
      return { ok: true, warning: res.warning, savedId: res.instance.id };
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      return null;
    } finally {
      savingRef.current = false;
      setSaving(false);
    }
  };

  const saveRotation = async (form: RotationFormValues): Promise<SaveOutcome> => {
    if (savingRef.current) return null;
    const validated = validateRotationForm(form);
    if (!validated.ok) {
      return { ok: false, errors: validated.errors };
    }
    savingRef.current = true;
    setSaving(true);
    try {
      const res = await api.saveRotationStrategy(validated.input);
      notifyIfMasterOff(res.instance.pairId ?? form.pairId, form.enabled);
      refreshList();
      return { ok: true, warning: res.warning, savedId: res.instance.id };
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      return null;
    } finally {
      savingRef.current = false;
      setSaving(false);
    }
  };

  const toggleAct = useSingleKeyAction();
  const togglingId = toggleAct.activeKey;
  const deleteAct = useSingleKeyAction();
  const deletingId = deleteAct.activeKey;

  const toggle = async (v: StrategyView, next: boolean): Promise<void> => {
    if (deleteAct.isActive(v.id)) return;
    await toggleAct.run(v.id, async () => {
      try {
        await api.setStrategyEnabled(v.id, next);
      } finally {
        refreshList();
      }
    });
  };

  const remove = async (v: StrategyView): Promise<void> => {
    if (toggleAct.isActive(v.id)) return;
    await deleteAct.run(v.id, async () => {
      try {
        await api.deleteStrategy(v.id);
      } finally {
        refreshList();
      }
    });
  };

  const [disablingAll, setDisablingAll] = useState(false);
  const disablingAllRef = useRef(false);
  const disableAll = async () => {
    if (disablingAllRef.current) return;
    disablingAllRef.current = true;
    setDisablingAll(true);
    try {
      await api.disableAllStrategies();
      refreshList();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      disablingAllRef.current = false;
      setDisablingAll(false);
    }
  };

  const analyzeAct = useSingleKeyAction();
  const analyzingId = analyzeAct.activeKey;
  const analyzePair = (pairId: string): Promise<PairSignalBundle | null> =>
    analyzeAct.run(pairId, () => api.analyzePairSignals(pairId));

  return {
    pairs,
    pairsData,
    instances,
    listData,
    listLoading,
    listRefreshing,
    listError,
    refreshList,
    tradable,
    names,
    accounts,
    rankedSymbols,
    symbolsLoading,
    loadRankedSymbols,
    resetSymbols,
    createPair,
    creatingPair,
    togglePair,
    togglingPairId,
    deletePair,
    deletingPairId,
    masterOffNoticePairId,
    dismissMasterOffNotice: () => setMasterOffNoticePairId(null),
    save,
    saveRotation,
    saving,
    toggle,
    togglingId,
    remove,
    deletingId,
    disableAll,
    disablingAll,
    analyzePair,
    analyzingId,
  };
}
