import { lazy, Suspense, useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { useShallow } from "zustand/react/shallow";
import { Badge, Button, ConfirmDialog, RefreshButton, UnstyledButton } from "../components/ui";
import PageState from "../components/PageState";
import StrategyList, { dangerExposureSummary } from "../components/strategy/StrategyList";
import { useStrategies } from "../hooks/useStrategies";
import { pushEscape } from "../lib/escapeStack";
import { api } from "../lib/tauri";
import type { StrategyPairView, StrategyView } from "../lib/types";
import { useShellActions } from "../store/useShellActions";
import { useStrategyUiStore, type SignalTabKey } from "../store/useStrategyUiStore";
import { useConsoleStore } from "../store/useConsoleStore";
import { toast } from "../store/useToastStore";

const PairSignalPanel = lazy(() => import("../components/strategy/PairSignalPanel").then((m) => ({ default: m.PairSignalPanel })));
const SpreadStrategyEditor = lazy(() => import("../components/strategy/spread/SpreadStrategyEditor"));
const RotationStrategyEditor = lazy(() => import("../components/strategy/rotation/RotationStrategyEditor"));
const NewPairModal = lazy(() => import("../components/strategy/NewPairModal").then((m) => ({ default: m.NewPairModal })));

const STRATEGY_CARDS = [
  { kind: "spread", title: "价差均值回归", desc: "监控两所同一标的价差偏离 24h 中线时开仓、回归时按 50% 对侧轨平仓，支持手动标的与自动池信号数据。" },
  { kind: "rotation", title: "费率对冲轮换", desc: "自动扫描两所共同标的资金费率差与安全走廊，择优自动开仓对冲、周期轮换，内置防强平保护单与孤儿腿回滚。" },
] as const;

export default function StrategyPage() {
  const s = useStrategies();
  const ui = useStrategyUiStore(
    useShallow((x) => ({
      view: x.view, activePairId: x.activePairId, editingId: x.editingId, editingKind: x.editingKind,
      pairSignalBundle: x.pairSignalBundle, pairSignalUpdatedAt: x.pairSignalUpdatedAt, analyzeTab: x.analyzeTab, analyzeFocusSymbol: x.analyzeFocusSymbol,
      openPickForPair: x.openPickForPair, openNew: x.openNew, openNewRotation: x.openNewRotation,
      openNewForPair: x.openNewForPair, openEdit: x.openEdit, openPairAnalyze: x.openPairAnalyze,
      refreshPairBundle: x.refreshPairBundle, setAnalyzeTab: x.setAnalyzeTab, storeBackToList: x.backToList,
    })),
  );
  const { view, activePairId, editingId, editingKind, pairSignalBundle, pairSignalUpdatedAt, analyzeTab, analyzeFocusSymbol } = ui;

  const [newPairOpen, setNewPairOpen] = useState(false);
  const [confirmDisableAll, setConfirmDisableAll] = useState(false);
  const [togglingMaster, setTogglingMaster] = useState(false);
  const editBackRef = useRef<(() => void) | null>(null);
  const analyzeReqIdRef = useRef(0);

  const pairLabel = (p: StrategyPairView) =>
    `${s.names[p.legA.exchangeId] ?? p.legA.exchangeId} ↔ ${s.names[p.legB.exchangeId] ?? p.legB.exchangeId}`;

  const backToList = useCallback(() => {
    analyzeReqIdRef.current += 1;
    ui.storeBackToList();
  }, [ui.storeBackToList]);

  useEffect(() => {
    if (view === "pick" || view === "analyze") return pushEscape(backToList);
  }, [view, backToList]);

  const registerEditBack = useCallback((fn: (() => void) | null) => { editBackRef.current = fn; }, []);
  const activePair = activePairId != null ? s.pairs.find((p) => p.id === activePairId) ?? null : null;
  const editingInstance = editingId != null ? s.instances.find((x) => x.id === editingId) ?? null : null;

  // Guard: if the pair or strategy being picked/edited/analyzed was deleted in the background, return to list cleanly.
  useEffect(() => {
    if (s.pairsData == null) return;
    if ((view === "pick" || view === "analyze" || view === "edit") && activePairId != null && !activePair) {
      toast.error("目标策略组已不存在，已返回列表。");
      backToList();
    } else if (view === "edit" && editingId != null && !editingInstance) {
      toast.error("目标策略已不存在，已返回列表。");
      backToList();
    }
  }, [view, activePairId, editingId, s.pairsData, activePair, editingInstance, backToList]);

  const manualAnalyzeInFlightRef = useRef(0);
  const handleAnalyzePair = async (
    pairId: string, initialTab: SignalTabKey = "arbiter", focusSymbol: string | null = null, isRefresh = false,
  ) => {
    if (manualAnalyzeInFlightRef.current > 0) return;
    const reqId = ++analyzeReqIdRef.current;
    manualAnalyzeInFlightRef.current += 1;
    try {
      const bundle = await s.analyzePair(pairId);
      if (!bundle || reqId !== analyzeReqIdRef.current) return;
      if (isRefresh) ui.refreshPairBundle(bundle);
      else ui.openPairAnalyze(pairId, bundle, initialTab, focusSymbol);
    } finally {
      manualAnalyzeInFlightRef.current = Math.max(0, manualAnalyzeInFlightRef.current - 1);
    }
  };

  const handleAnalyzeStrategy = async (v: StrategyView) => {
    const pairId = v.pairId ?? s.pairs.find((p) => p.strategies.some((st) => st.id === v.id))?.id ?? null;
    if (!pairId) return void toast.error("未找到该策略所属的 AB 策略组，请刷新列表后重试。");
    await handleAnalyzePair(pairId, v.kind === "rotation" ? "rotation" : "spread");
  };

  const handleAnalyzePairRef = useRef(handleAnalyzePair);
  handleAnalyzePairRef.current = handleAnalyzePair;

  const analyzePairId = view === "analyze" ? pairSignalBundle?.pair.id ?? null : null;
  useEffect(() => {
    if (!analyzePairId) return;
    let cancelled = false;
    let silentInFlight = false;
    const t = setInterval(() => {
      if (typeof document !== "undefined" && document.hidden) return;
      if (silentInFlight || manualAnalyzeInFlightRef.current > 0) return;
      silentInFlight = true;
      const manualSeq = analyzeReqIdRef.current;
      void api
        .analyzePairSignals(analyzePairId)
        .then((bundle) => {
          const st = useStrategyUiStore.getState();
          if (
            !cancelled &&
            manualSeq === analyzeReqIdRef.current &&
            st.view === "analyze" &&
            st.pairSignalBundle?.pair.id === analyzePairId
          ) {
            ui.refreshPairBundle(bundle);
          }
        })
        .catch((e) => {
          useConsoleStore.getState().addLog({
            ts: Date.now(),
            level: "warn",
            source: "策略",
            message: `后台信号刷新失败：${e instanceof Error ? e.message : String(e)}`,
          });
        })
        .finally(() => {
          silentInFlight = false;
        });
    }, 15_000);
    return () => {
      cancelled = true;
      clearInterval(t);
    };
  }, [analyzePairId, ui.refreshPairBundle]);

  const register = useShellActions((x) => x.register);
  const unregister = useShellActions((x) => x.unregister);
  const hasEnabled =
    s.pairs.some((p) => p.masterEnabled && p.strategies.some((st) => st.enabled)) ||
    s.instances.some((i) => i.enabled);

  useLayoutEffect(() => {
    const backBtn = (onClick: () => void) => <Button variant="secondary" size="md" onClick={onClick}>返回列表</Button>;
    if (view === "list") {
      register("strategy", {
        left: (
          <>
            <Button onClick={() => setNewPairOpen(true)}>新建策略</Button>
            <RefreshButton onClick={s.refreshList} loading={s.listLoading || s.listRefreshing} />
          </>
        ),
        right: hasEnabled || s.disablingAll ? (
          <Button variant="danger" disabled={!hasEnabled || s.disablingAll} loading={s.disablingAll} onClick={() => setConfirmDisableAll(true)}>
            全部停止
          </Button>
        ) : undefined,
      });
    } else if (view === "pick") {
      register("strategy", { left: backBtn(backToList) });
    } else if (view === "edit") {
      register("strategy", { left: backBtn(() => (editBackRef.current ? editBackRef.current() : backToList())) });
    } else if (view === "analyze") {
      register("strategy", {
        left: (
          <>
            {backBtn(backToList)}
            {pairSignalBundle && (
              <Button
                variant="secondary"
                size="md"
                loading={s.analyzingId === pairSignalBundle.pair.id}
                onClick={() => {
                  const st = useStrategyUiStore.getState();
                  if (st.pairSignalBundle) {
                    void handleAnalyzePairRef.current(st.pairSignalBundle.pair.id, st.analyzeTab, st.analyzeFocusSymbol, true);
                  }
                }}
              >
                刷新信号
              </Button>
            )}
          </>
        ),
      });
    }
    return () => unregister("strategy");
  }, [register, unregister, view, hasEnabled, s.disablingAll, s.listLoading, s.listRefreshing, s.analyzingId, s.refreshList, pairSignalBundle?.pair.id, backToList]);

  const masterOffPair = s.masterOffNoticePairId != null ? s.pairs.find((p) => p.id === s.masterOffNoticePairId) ?? null : null;
  const disableWarn = confirmDisableAll ? dangerExposureSummary(s.instances, s.pairs) : null;

  return (
    <div className={view === "edit" || view === "analyze" ? "h-full" : undefined}>
      {view === "list" && (
        <div className="space-y-3">
          {masterOffPair && !masterOffPair.masterEnabled && (
            <div className="flex items-center justify-between gap-3 rounded-ds-md border border-ds-warn/40 bg-ds-panel px-3.5 py-2.5 text-xs text-ds-text-2">
              <span className="min-w-0 flex-1 leading-relaxed">
                子策略已保存为启用，但当前 AB 策略组（<strong className="text-ds-text-1">{pairLabel(masterOffPair)}</strong>）总闸处于关闭状态，暂不会实盘开仓。
              </span>
              <div className="flex items-center gap-2 shrink-0">
                <Button
                  size="sm"
                  disabled={togglingMaster}
                  loading={togglingMaster}
                  onClick={async () => {
                    if (togglingMaster) return;
                    setTogglingMaster(true);
                    try {
                      const ok = await s.togglePair(masterOffPair.id, true);
                      if (ok) s.dismissMasterOffNotice();
                    } finally {
                      setTogglingMaster(false);
                    }
                  }}
                >
                  {togglingMaster ? "开启中…" : "立即开启总闸"}
                </Button>
                <Button size="sm" variant="secondary" disabled={togglingMaster} onClick={s.dismissMasterOffNotice}>稍后</Button>
              </div>
            </div>
          )}

          <StrategyList
            pairs={s.pairsData} data={s.listData} loading={s.listLoading} error={s.listError} onRetry={s.refreshList}
            togglingId={s.togglingId} togglingPairId={s.togglingPairId} deletingId={s.deletingId} deletingPairId={s.deletingPairId}
            onToggle={(v, next) => s.toggle(v, next)} onTogglePair={async (pairId, enabled) => { await s.togglePair(pairId, enabled); }}
            onDelete={(v) => s.remove(v)}
            onDeletePair={async (pairId) => { analyzeReqIdRef.current += 1; await s.deletePair(pairId); }}
            onAddStrategy={(pair) => { analyzeReqIdRef.current += 1; s.resetSymbols(); ui.openPickForPair(pair.id); }}
            onEdit={(v) => { analyzeReqIdRef.current += 1; s.resetSymbols(); ui.openEdit(v); }}
            analyzingId={s.analyzingId}
            onAnalyzePair={(pair) => void handleAnalyzePair(pair.id, "arbiter")}
            names={s.names} accounts={s.accounts}
          />
        </div>
      )}

      {view === "pick" && (
        <div>
          <div className="flex flex-wrap items-center gap-2.5 pb-3 mb-4 border-b border-ds-line">
            <div className="text-base font-semibold text-ds-text-1">选择策略</div>
            {activePair && <Badge tone="neutral">{pairLabel(activePair)}</Badge>}
          </div>
          <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
            {STRATEGY_CARDS.map((card) => {
              const alreadyAdded = activePair?.strategies.some((st) => st.kind === card.kind) ?? false;
              return (
                <UnstyledButton
                  key={card.kind}
                  disabled={alreadyAdded}
                  onClick={() => {
                    if (alreadyAdded) return;
                    s.resetSymbols();
                    if (activePair) return ui.openNewForPair(activePair, card.kind);
                    const exA = s.tradable[0]?.id ?? "", exB = s.tradable[1]?.id ?? exA;
                    if (card.kind === "rotation") ui.openNewRotation(exA, exB);
                    else ui.openNew(exA, exB);
                  }}
                  className={`w-full text-left rounded-ds-md border border-ds-line bg-ds-panel p-4 shadow-ds-card transition-colors duration-ds-fast ds-focus-ring ${
                    alreadyAdded ? "opacity-60 cursor-not-allowed" : "cursor-pointer hover:border-ds-accent"
                  }`}
                >
                  <div className="flex items-center justify-between mb-2">
                    <div className="text-base font-semibold text-ds-text-1">{card.title}</div>
                    <Badge tone={alreadyAdded ? "neutral" : "up"}>{alreadyAdded ? "已添加" : "可用"}</Badge>
                  </div>
                  <p className="text-[13px] text-ds-text-2 leading-relaxed">{card.desc}</p>
                </UnstyledButton>
              );
            })}
          </div>
        </div>
      )}

      {view === "edit" && (() => {
        const sharedEditorProps = {
          instance: editingInstance, instances: s.instances, onSaved: backToList, onCancel: backToList,
          registerBack: registerEditBack, onAnalyze: (v: StrategyView) => void handleAnalyzeStrategy(v),
          analyzing: editingInstance != null && (s.analyzingId === editingInstance.id || (editingInstance.pairId != null && s.analyzingId === editingInstance.pairId)),
          tradable: s.tradable, names: s.names, accounts: s.accounts, saving: s.saving,
        };
        return (
          <Suspense fallback={<PageState loading loadingText="加载策略编辑器…" />}>
            {editingKind === "rotation" ? (
              <RotationStrategyEditor {...sharedEditorProps} saveRotation={s.saveRotation} />
            ) : editingKind === "spread" ? (
              <SpreadStrategyEditor {...sharedEditorProps} rankedSymbols={s.rankedSymbols} symbolsLoading={s.symbolsLoading} loadRankedSymbols={s.loadRankedSymbols} save={s.save} />
            ) : null}
          </Suspense>
        );
      })()}

      {view === "analyze" && pairSignalBundle && (
        <Suspense fallback={<PageState loading loadingText="加载信号数据…" />}>
          <PairSignalPanel bundle={pairSignalBundle} activeTab={analyzeTab} focusSymbol={analyzeFocusSymbol} onTabChange={ui.setAnalyzeTab} names={s.names} updatedAt={pairSignalUpdatedAt} />
        </Suspense>
      )}

      {newPairOpen && (
        <Suspense fallback={null}>
          <NewPairModal open={newPairOpen} onClose={() => setNewPairOpen(false)} onConfirm={s.createPair} saving={s.creatingPair} tradable={s.tradable} accounts={s.accounts} existingPairs={s.pairs} />
        </Suspense>
      )}

      <ConfirmDialog
        open={confirmDisableAll}
        title="确认全部停止策略"
        confirmText="确认全部停止"
        tone={disableWarn ? "danger" : "primary"}
        message={
          <>
            <div>将关闭全部 AB 策略组总闸并停用全部策略实例，撤销活动委托；已有持仓的保护单不受影响，请在交易页处理。</div>
            {disableWarn && (
              <div className="mt-2 rounded-ds-sm border border-ds-down/40 bg-ds-panel-2 px-2.5 py-2 text-xs text-ds-down">{disableWarn}</div>
            )}
          </>
        }
        onCancel={() => setConfirmDisableAll(false)}
        onConfirm={async () => { await s.disableAll(); setConfirmDisableAll(false); }}
      />
    </div>
  );
}
