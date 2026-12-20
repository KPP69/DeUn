import { useCallback, useEffect, useRef, useState } from "react";
import { api } from "../lib/tauri";
import type {
  AccountView,
  AutoPoolAnalysis,
  CommonSymbolRank,
  PremiumAnalysis,
  RotationFormValues,
  RotationSignalReport,
  SaveOutcome,
  StrategyFormValues,
  StrategyView,
} from "../lib/types";
import { validateSpreadForm } from "../components/strategy/spread/validate";
import { validateRotationForm } from "../components/strategy/rotation/validate";
import { useInvoke } from "./useInvoke";
import { useVenueSchemas } from "./useVenueSchemas";
import { useAccountStore } from "../store/useAccountStore";
import { useVenueStore } from "../store/useVenueStore";
import { toast } from "../store/useToastStore";

/** Resolve round-trip taker fees in bps with independent per-leg fallback. */
export function resolveStrategyFeesBps(
  v: { legA: Pick<StrategyView["legA"], "accountId">; legB: Pick<StrategyView["legB"], "accountId">; params: Pick<StrategyView["params"], "feeBpsA" | "feeBpsB"> },
  accounts: readonly Pick<AccountView, "id" | "takerFeePct">[],
): number {
  const accA = accounts.find((a) => a.id === v.legA.accountId);
  const accB = accounts.find((a) => a.id === v.legB.accountId);
  const feeBpsA = accA?.takerFeePct != null ? accA.takerFeePct * 100 : v.params.feeBpsA;
  const feeBpsB = accB?.takerFeePct != null ? accB.takerFeePct * 100 : v.params.feeBpsB;
  return feeBpsA + feeBpsB;
}

export function useStrategies() {
  const list = useInvoke(() => api.listStrategies(), []);
  const { schemas: venueSchemas } = useVenueSchemas();
  const names = useVenueStore((s) => s.names);
  const accounts = useAccountStore((s) => s.accounts);
  const fetchAll = useAccountStore((s) => s.fetchAll);

  useEffect(() => {
    void fetchAll();
  }, [fetchAll]);

  const refreshList = list.refresh;
  useEffect(() => {
    const t = setInterval(() => refreshList(), 10_000);
    return () => clearInterval(t);
  }, [refreshList]);

  const tradable = (venueSchemas ?? []).filter((s) => s.capabilities.trading);
  const instances = list.data ?? [];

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
  const savingRef = useRef(false);

  const save = async (
    form: StrategyFormValues,
    ranked: CommonSymbolRank[] | null,
  ): Promise<SaveOutcome> => {
    if (savingRef.current) return null;
    const existing = form.id
      ? instances.find((i) => i.id === form.id) ?? null
      : null;
    const validated = validateSpreadForm(form, ranked, venueSchemas, existing);
    if (!validated.ok) {
      return { ok: false, errors: validated.errors };
    }
    const { input } = validated;

    savingRef.current = true;
    setSaving(true);
    try {
      const res = await api.saveStrategy(input);
      list.refresh();
      return { ok: true, warning: res.warning };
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
      list.refresh();
      return { ok: true, warning: res.warning };
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      return null;
    } finally {
      savingRef.current = false;
      setSaving(false);
    }
  };

  const [togglingId, setTogglingId] = useState<string | null>(null);
  const togglingRef = useRef<string | null>(null);
  const toggle = async (v: StrategyView, next: boolean) => {
    if (togglingRef.current) return;
    togglingRef.current = v.id;
    setTogglingId(v.id);
    try {
      await api.setStrategyEnabled(v.id, next);
      list.refresh();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      togglingRef.current = null;
      setTogglingId(null);
    }
  };

  const [deletingId, setDeletingId] = useState<string | null>(null);
  const deletingRef = useRef<string | null>(null);
  const remove = async (v: StrategyView) => {
    if (deletingRef.current) return;
    deletingRef.current = v.id;
    setDeletingId(v.id);
    try {
      await api.deleteStrategy(v.id);
      list.refresh();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      deletingRef.current = null;
      setDeletingId(null);
    }
  };

  const [disablingAll, setDisablingAll] = useState(false);
  const disablingAllRef = useRef(false);
  const disableAll = async () => {
    if (disablingAllRef.current) return;
    disablingAllRef.current = true;
    setDisablingAll(true);
    try {
      await api.disableAllStrategies();
      list.refresh();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      disablingAllRef.current = false;
      setDisablingAll(false);
    }
  };

  const [analyzingId, setAnalyzingId] = useState<string | null>(null);
  const analyzingRef = useRef<string | null>(null);
  const analyze = async (
    v: StrategyView,
  ): Promise<
    | { mode: "auto"; pool: AutoPoolAnalysis }
    | { mode: "manual"; result: PremiumAnalysis }
    | { mode: "rotation"; report: RotationSignalReport }
    | null
  > => {
    if (analyzingRef.current) return null;
    analyzingRef.current = v.id;
    setAnalyzingId(v.id);
    try {
      if (v.kind === "rotation") {
        const report = await api.analyzeRotationSignals(v.id);
        return { mode: "rotation", report };
      }
      if (v.mode === "auto") {
        const pool = await api.analyzeAutoPool(v.id);
        return { mode: "auto", pool };
      }
      const pairKey = `${v.legA.exchangeId}|${v.legA.symbol}|${v.legB.exchangeId}|${v.legB.symbol}`;
      const feesBps = resolveStrategyFeesBps(v, accounts);
      const result = await api.analyzePremium(pairKey, 24, feesBps);
      return { mode: "manual", result };
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
      return null;
    } finally {
      analyzingRef.current = null;
      setAnalyzingId(null);
    }
  };

  return {
    instances,
    listData: list.data,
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
    saveRotation,
    saving,
    toggle,
    togglingId,
    remove,
    deletingId,
    disableAll,
    disablingAll,
    analyze,
    analyzingId,
  };
}
