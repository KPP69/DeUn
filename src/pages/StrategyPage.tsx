import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { Badge, Button, ConfirmDialog, RefreshButton, UnstyledButton } from "../components/ui";
import AnalyzePanel from "../components/strategy/AnalyzePanel";
import NewPairModal from "../components/strategy/NewPairModal";
import PairSignalPanel from "../components/strategy/PairSignalPanel";
import SpreadStrategyEditor from "../components/strategy/spread/SpreadStrategyEditor";
import RotationStrategyEditor from "../components/strategy/rotation/RotationStrategyEditor";
import StrategyList from "../components/strategy/StrategyList";
import { useStrategies } from "../hooks/useStrategies";
import { pushEscape } from "../lib/escapeStack";
import { displaySymbol } from "../lib/symbol";
import type { StrategyView } from "../lib/types";
import { useShellActions } from "../store/useShellActions";
import { useStrategyUiStore, type SignalTabKey } from "../store/useStrategyUiStore";

const STRATEGY_CARDS = [
  {
    kind: "spread",
    title: "价差均值回归",
    desc: "监控两所同一标的价差偏离 24h 中线时开仓、回归时按 50% 对侧轨平仓，支持手动标的与自动池信号数据。",
  },
  {
    kind: "rotation",
    title: "费率对冲轮换",
    desc: "自动扫描两所共同标的资金费率差与安全走廊，择优自动开仓对冲、周期轮换，内置防强平保护单与孤儿腿回滚。",
  },
] as const;

export default function StrategyPage() {
  const s = useStrategies();
  const view = useStrategyUiStore((x) => x.view);
  const activePairId = useStrategyUiStore((x) => x.activePairId);
  const editingId = useStrategyUiStore((x) => x.editingId);
  const editingKind = useStrategyUiStore((x) => x.editingKind);
  const analyzeTarget = useStrategyUiStore((x) => x.analyzeTarget);
  const pairSignalBundle = useStrategyUiStore((x) => x.pairSignalBundle);
  const analyzeTab = useStrategyUiStore((x) => x.analyzeTab);
  const analyzeFocusSymbol = useStrategyUiStore((x) => x.analyzeFocusSymbol);

  const openPickForPair = useStrategyUiStore((x) => x.openPickForPair);
  const openNew = useStrategyUiStore((x) => x.openNew);
  const openNewRotation = useStrategyUiStore((x) => x.openNewRotation);
  const openNewForPair = useStrategyUiStore((x) => x.openNewForPair);
  const openEdit = useStrategyUiStore((x) => x.openEdit);
  const openAnalyze = useStrategyUiStore((x) => x.openAnalyze);
  const openPairAnalyze = useStrategyUiStore((x) => x.openPairAnalyze);
  const setAnalyzeTab = useStrategyUiStore((x) => x.setAnalyzeTab);
  const backToList = useStrategyUiStore((x) => x.backToList);

  const [newPairOpen, setNewPairOpen] = useState(false);
  const [confirmDisableAll, setConfirmDisableAll] = useState(false);
  const editBackRef = useRef<(() => void) | null>(null);

  useEffect(() => {
    if (view !== "pick" && view !== "analyze") return;
    return pushEscape(backToList);
  }, [view, backToList]);

  const registerEditBack = useCallback((fn: (() => void) | null) => {
    editBackRef.current = fn;
  }, []);

  const activePair =
    activePairId != null ? s.pairs.find((p) => p.id === activePairId) ?? null : null;
  const editingInstance =
    editingId != null ? s.instances.find((x) => x.id === editingId) ?? null : null;
  const analyzeInstance =
    analyzeTarget != null ? s.instances.find((x) => x.id === analyzeTarget.id) ?? null : null;

  const handleAnalyzePair = async (
    pairId: string,
    initialTab: SignalTabKey = "arbiter",
    focusSymbol: string | null = null,
  ) => {
    const bundle = await s.analyzePair(pairId);
    if (!bundle) return;
    openPairAnalyze(pairId, bundle, initialTab, focusSymbol);
  };

  const handleAnalyzeStrategy = async (v: StrategyView) => {
    // Always jump to the unified Pair Signal Data page on the strategy's native tab.
    const pairId =
      v.pairId ??
      s.pairs.find((p) => p.strategies.some((st) => st.id === v.id))?.id ??
      null;
    if (pairId) {
      const targetTab: SignalTabKey = v.kind === "rotation" ? "rotation" : "spread";
      await handleAnalyzePair(pairId, targetTab);
      return;
    }
    // Legacy standalone fallback
    const outcome = await s.analyze(v);
    if (!outcome) return;
    if (outcome.mode === "rotation") {
      const exA = s.names[v.legA.exchangeId] ?? v.legA.exchangeId;
      const exB = s.names[v.legB.exchangeId] ?? v.legB.exchangeId;
      openAnalyze({
        mode: "rotation",
        id: v.id,
        legs: `${exA} ↔ ${exB}`,
        report: outcome.report,
      });
    } else if (outcome.mode === "auto") {
      const exA = s.names[v.legA.exchangeId] ?? v.legA.exchangeId;
      const exB = s.names[v.legB.exchangeId] ?? v.legB.exchangeId;
      openAnalyze({
        mode: "auto",
        id: v.id,
        legs: `${exA} ↔ ${exB}`,
        pool: outcome.pool,
      });
    } else {
      const legs = `${displaySymbol(v.legA.symbol)} ↔ ${displaySymbol(v.legB.symbol)}`;
      openAnalyze({
        mode: "manual",
        id: v.id,
        legs,
        result: outcome.result,
      });
    }
  };

  const handleAnalyzePairRef = useRef(handleAnalyzePair);
  handleAnalyzePairRef.current = handleAnalyzePair;
  const handleAnalyzeStrategyRef = useRef(handleAnalyzeStrategy);
  handleAnalyzeStrategyRef.current = handleAnalyzeStrategy;

  const register = useShellActions((x) => x.register);
  const unregister = useShellActions((x) => x.unregister);
  const hasEnabled =
    s.pairs.some((p) => p.masterEnabled && p.strategies.some((st) => st.enabled)) ||
    s.instances.some((i) => i.enabled);

  useLayoutEffect(() => {
    if (view === "list") {
      register("strategy", {
        left: (
          <>
            <Button onClick={() => setNewPairOpen(true)}>新建策略</Button>
            <RefreshButton onClick={s.refreshList} loading={s.listLoading} />
          </>
        ),
        right:
          hasEnabled || s.disablingAll ? (
            <Button
              variant="danger"
              disabled={!hasEnabled || s.disablingAll}
              loading={s.disablingAll}
              onClick={() => setConfirmDisableAll(true)}
            >
              全部停止
            </Button>
          ) : undefined,
      });
    } else if (view === "pick") {
      register("strategy", {
        left: (
          <Button variant="secondary" size="md" onClick={backToList}>
            返回列表
          </Button>
        ),
      });
    } else if (view === "edit") {
      register("strategy", {
        left: (
          <Button
            variant="secondary"
            size="md"
            onClick={() => (editBackRef.current ? editBackRef.current() : backToList())}
          >
            返回列表
          </Button>
        ),
      });
    } else if (view === "analyze") {
      register("strategy", {
        left: (
          <>
            <Button variant="secondary" size="md" onClick={backToList}>
              返回列表
            </Button>
            {pairSignalBundle ? (
              <Button
                variant="secondary"
                size="md"
                onClick={() =>
                  void handleAnalyzePairRef.current(
                    pairSignalBundle.pair.id,
                    analyzeTab,
                    analyzeFocusSymbol,
                  )
                }
                loading={s.analyzingId === pairSignalBundle.pair.id}
              >
                刷新信号
              </Button>
            ) : analyzeInstance ? (
              <Button
                variant="secondary"
                size="md"
                onClick={() => void handleAnalyzeStrategyRef.current(analyzeInstance)}
                loading={s.analyzingId === analyzeInstance.id}
              >
                刷新信号
              </Button>
            ) : null}
          </>
        ),
      });
    }
    return () => unregister("strategy");
  }, [
    register,
    unregister,
    view,
    hasEnabled,
    s.disablingAll,
    s.listLoading,
    s.analyzingId,
    s.refreshList,
    pairSignalBundle,
    analyzeTab,
    analyzeFocusSymbol,
    analyzeInstance,
    backToList,
  ]);

  const masterOffPair =
    s.masterOffNoticePairId != null
      ? s.pairs.find((p) => p.id === s.masterOffNoticePairId) ?? null
      : null;

  return (
    <div className={view === "edit" || view === "analyze" ? "h-full" : undefined}>
      {view === "list" && (
        <div className="space-y-3">
          {masterOffPair && !masterOffPair.masterEnabled && (
            <div className="flex flex-wrap items-center justify-between gap-2 rounded-ds-md border border-ds-warn/40 bg-ds-panel px-3.5 py-2.5 text-xs text-ds-text-2">
              <span>
                子策略已保存为启用，但当前 AB 策略组（
                <strong className="text-ds-text-1">
                  {s.names[masterOffPair.legA.exchangeId] ?? masterOffPair.legA.exchangeId} ↔{" "}
                  {s.names[masterOffPair.legB.exchangeId] ?? masterOffPair.legB.exchangeId}
                </strong>
                ）总闸处于关闭状态，暂不会实盘开仓。
              </span>
              <div className="flex items-center gap-2 shrink-0">
                <Button
                  size="sm"
                  onClick={async () => {
                    await s.togglePair(masterOffPair.id, true);
                    s.dismissMasterOffNotice();
                  }}
                >
                  立即开启总闸
                </Button>
                <Button size="sm" variant="secondary" onClick={s.dismissMasterOffNotice}>
                  稍后
                </Button>
              </div>
            </div>
          )}

          <StrategyList
            pairs={s.pairsData}
            data={s.listData}
            loading={s.listLoading}
            error={s.listError}
            onRetry={s.refreshList}
            togglingId={s.togglingId}
            togglingPairId={s.togglingPairId}
            deletingId={s.deletingId}
            deletingPairId={s.deletingPairId}
            onToggle={(v, next) => s.toggle(v, next)}
            onTogglePair={(pairId, enabled) => s.togglePair(pairId, enabled)}
            onDelete={(v) => s.remove(v)}
            onDeletePair={(pairId) => s.deletePair(pairId)}
            onAddStrategy={(pair) => {
              s.resetSymbols();
              openPickForPair(pair.id);
            }}
            onEdit={(v) => {
              s.resetSymbols();
              openEdit(v);
            }}
            analyzingId={s.analyzingId}
            onAnalyzePair={(pair) => void handleAnalyzePair(pair.id, "arbiter")}
            names={s.names}
            accounts={s.accounts}
          />
        </div>
      )}

      {view === "pick" && (
        <div>
          <div className="flex flex-wrap items-center gap-2.5 pb-3 mb-4 border-b border-ds-line">
            <div className="text-base font-semibold text-ds-text-1">选择策略</div>
            {activePair && (
              <Badge tone="neutral">
                {s.names[activePair.legA.exchangeId] ?? activePair.legA.exchangeId} ↔{" "}
                {s.names[activePair.legB.exchangeId] ?? activePair.legB.exchangeId}
              </Badge>
            )}
          </div>
          <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
            {STRATEGY_CARDS.map((card) => {
              const alreadyAdded =
                activePair?.strategies.some((st) => st.kind === card.kind) ?? false;
              return (
                <UnstyledButton
                  key={card.kind}
                  disabled={alreadyAdded}
                  onClick={() => {
                    if (alreadyAdded) return;
                    s.resetSymbols();
                    if (activePair) {
                      openNewForPair(activePair, card.kind);
                    } else {
                      const exA = s.tradable[0]?.id ?? "";
                      const exB = s.tradable[1]?.id ?? exA;
                      if (card.kind === "rotation") openNewRotation(exA, exB);
                      else openNew(exA, exB);
                    }
                  }}
                  className={`w-full text-left rounded-ds-md border border-ds-line bg-ds-panel p-4 shadow-ds-card transition-colors duration-ds-fast ds-focus-ring ${
                    alreadyAdded
                      ? "opacity-60 cursor-not-allowed"
                      : "cursor-pointer hover:border-ds-accent"
                  }`}
                >
                  <div className="flex items-center justify-between mb-2">
                    <div className="text-base font-semibold text-ds-text-1">{card.title}</div>
                    <Badge tone={alreadyAdded ? "neutral" : "up"}>
                      {alreadyAdded ? "已添加" : "可用"}
                    </Badge>
                  </div>
                  <p className="text-[13px] text-ds-text-2 leading-relaxed">{card.desc}</p>
                </UnstyledButton>
              );
            })}
          </div>
        </div>
      )}

      {view === "edit" && editingKind === "rotation" && (
        <RotationStrategyEditor
          instance={editingInstance}
          instances={s.instances}
          onSaved={backToList}
          onCancel={backToList}
          registerBack={registerEditBack}
          onAnalyze={(v) => void handleAnalyzeStrategy(v)}
          analyzing={
            editingInstance != null &&
            (s.analyzingId === editingInstance.id ||
              (editingInstance.pairId != null && s.analyzingId === editingInstance.pairId))
          }
          tradable={s.tradable}
          names={s.names}
          accounts={s.accounts}
          saveRotation={s.saveRotation}
          saving={s.saving}
        />
      )}

      {view === "edit" && editingKind === "spread" && (
        <SpreadStrategyEditor
          instance={editingInstance}
          instances={s.instances}
          onSaved={backToList}
          onCancel={backToList}
          registerBack={registerEditBack}
          onAnalyze={(v) => void handleAnalyzeStrategy(v)}
          analyzing={
            editingInstance != null &&
            (s.analyzingId === editingInstance.id ||
              (editingInstance.pairId != null && s.analyzingId === editingInstance.pairId))
          }
          tradable={s.tradable}
          names={s.names}
          accounts={s.accounts}
          rankedSymbols={s.rankedSymbols}
          symbolsLoading={s.symbolsLoading}
          loadRankedSymbols={s.loadRankedSymbols}
          save={s.save}
          saving={s.saving}
        />
      )}

      {view === "analyze" && pairSignalBundle && (
        <PairSignalPanel
          bundle={pairSignalBundle}
          activeTab={analyzeTab}
          focusSymbol={analyzeFocusSymbol}
          onTabChange={setAnalyzeTab}
          names={s.names}
        />
      )}

      {view === "analyze" && !pairSignalBundle && analyzeTarget && (
        <AnalyzePanel analysis={analyzeTarget} focusSymbol={analyzeFocusSymbol} />
      )}

      <NewPairModal
        open={newPairOpen}
        onClose={() => setNewPairOpen(false)}
        onConfirm={s.createPair}
        saving={s.creatingPair}
        tradable={s.tradable}
        accounts={s.accounts}
        existingPairs={s.pairs}
      />

      <ConfirmDialog
        open={confirmDisableAll}
        title="确认全部停止策略"
        confirmText="确认全部停止"
        message="将关闭全部 AB 策略组总闸并停用全部策略实例，撤销活动委托；已有持仓的保护单不受影响，请在交易页处理。"
        onCancel={() => setConfirmDisableAll(false)}
        onConfirm={async () => {
          await s.disableAll();
          setConfirmDisableAll(false);
        }}
      />
    </div>
  );
}
