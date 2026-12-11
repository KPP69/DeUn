import React, { useLayoutEffect, useState } from "react";
import { Button, ConfirmDialog, RefreshButton } from "../components/ui";
import AnalyzePanel from "../components/strategy/AnalyzePanel";
import StrategyEditor from "../components/strategy/StrategyEditor";
import StrategyList from "../components/strategy/StrategyList";
import StrategyPicker from "../components/strategy/StrategyPicker";
import { useStrategies } from "../hooks/useStrategies";
import { displaySymbol } from "../lib/symbol";
import type { StrategyView } from "../lib/types";
import { useShellActions } from "../store/useShellActions";
import { useStrategyUiStore } from "../store/useStrategyUiStore";

export default function StrategyPage() {
  const s = useStrategies();
  const view = useStrategyUiStore((x) => x.view);
  const editingId = useStrategyUiStore((x) => x.editingId);
  const analyzeTarget = useStrategyUiStore((x) => x.analyzeTarget);
  const openPick = useStrategyUiStore((x) => x.openPick);
  const selectKind = useStrategyUiStore((x) => x.selectKind);
  const openEdit = useStrategyUiStore((x) => x.openEdit);
  const openAnalyze = useStrategyUiStore((x) => x.openAnalyze);
  const backToList = useStrategyUiStore((x) => x.backToList);

  const [confirmDisableAll, setConfirmDisableAll] = useState(false);

  const editingInstance =
    editingId != null ? s.instances.find((x) => x.id === editingId) ?? null : null;
  const analyzeInstance =
    analyzeTarget != null ? s.instances.find((x) => x.id === analyzeTarget.id) ?? null : null;

  const handleAnalyze = async (v: StrategyView) => {
    const outcome = await s.analyze(v);
    if (!outcome) return;
    if (outcome.mode === "auto") {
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

  const register = useShellActions((x) => x.register);
  const unregister = useShellActions((x) => x.unregister);
  const hasEnabled = s.instances.some((i) => i.enabled);

  useLayoutEffect(() => {
    register("strategy", {
      left: (
        <>
          <Button
            onClick={() => {
              s.resetSymbols();
              openPick();
            }}
          >
            新建策略
          </Button>
          <RefreshButton onClick={s.refreshList} loading={s.listLoading} />
        </>
      ),
      right: (
        <Button
          variant="danger"
          disabled={!hasEnabled || s.disablingAll}
          loading={s.disablingAll}
          onClick={() => setConfirmDisableAll(true)}
        >
          全部停止
        </Button>
      ),
    });
    return () => unregister("strategy");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [register, unregister, hasEnabled, s.disablingAll, s.listLoading, openPick]);

  return (
    <div className={view === "edit" ? "h-full" : undefined}>
      {view === "list" && (
        <StrategyList
          data={s.listData}
          loading={s.listLoading}
          error={s.listError}
          onRetry={s.refreshList}
          togglingId={s.togglingId}
          onToggle={(v, next) => s.toggle(v, next)}
          onDelete={(v) => s.remove(v)}
          onEdit={(v) => {
            s.resetSymbols();
            openEdit(v);
          }}
          analyzingId={s.analyzingId}
          onAnalyze={(v) => void handleAnalyze(v)}
          names={s.names}
          accounts={s.accounts}
        />
      )}

      {view === "pick" && (
        <StrategyPicker
          onSelect={(kind) =>
            selectKind(
              kind,
              s.tradable[0]?.id ?? "hyperliquid",
              s.tradable[1]?.id ?? s.tradable[0]?.id ?? "entropy",
            )
          }
          onBack={backToList}
        />
      )}

      {view === "edit" && (
        <StrategyEditor
          instance={editingInstance}
          instances={s.instances}
          onSaved={backToList}
          onCancel={backToList}
          onAnalyze={(v) => void handleAnalyze(v)}
          analyzing={editingInstance != null && s.analyzingId === editingInstance.id}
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

      {view === "analyze" && analyzeTarget && (
        <AnalyzePanel
          analysis={analyzeTarget}
          onBack={backToList}
          onRefresh={analyzeInstance ? () => void handleAnalyze(analyzeInstance) : undefined}
          refreshing={analyzeInstance != null && s.analyzingId === analyzeInstance.id}
        />
      )}

      <ConfirmDialog
        open={confirmDisableAll}
        title="确认全部停止策略"
        confirmText="确认全部停止"
        message="将停用全部策略实例并撤销策略挂出的活动委托；已有持仓不受影响，请在交易页处理。"
        onCancel={() => setConfirmDisableAll(false)}
        onConfirm={async () => {
          await s.disableAll();
          setConfirmDisableAll(false);
        }}
      />
    </div>
  );
}
