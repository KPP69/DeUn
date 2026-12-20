import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { Badge, Button, ConfirmDialog, RefreshButton, UnstyledButton } from "../components/ui";
import AnalyzePanel from "../components/strategy/AnalyzePanel";
import SpreadStrategyEditor from "../components/strategy/spread/SpreadStrategyEditor";
import RotationStrategyEditor from "../components/strategy/rotation/RotationStrategyEditor";
import StrategyList from "../components/strategy/StrategyList";
import { useStrategies } from "../hooks/useStrategies";
import { pushEscape } from "../lib/escapeStack";
import { displaySymbol } from "../lib/symbol";
import type { StrategyView } from "../lib/types";
import { useShellActions } from "../store/useShellActions";
import { useStrategyUiStore } from "../store/useStrategyUiStore";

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
  const editingId = useStrategyUiStore((x) => x.editingId);
  const editingKind = useStrategyUiStore((x) => x.editingKind);
  const analyzeTarget = useStrategyUiStore((x) => x.analyzeTarget);
  const openPick = useStrategyUiStore((x) => x.openPick);
  const openNew = useStrategyUiStore((x) => x.openNew);
  const openNewRotation = useStrategyUiStore((x) => x.openNewRotation);
  const openEdit = useStrategyUiStore((x) => x.openEdit);
  const openAnalyze = useStrategyUiStore((x) => x.openAnalyze);
  const backToList = useStrategyUiStore((x) => x.backToList);

  const [confirmDisableAll, setConfirmDisableAll] = useState(false);
  const editBackRef = useRef<(() => void) | null>(null);

  useEffect(() => {
    if (view !== "pick" && view !== "analyze") return;
    return pushEscape(backToList);
  }, [view, backToList]);

  const registerEditBack = useCallback((fn: (() => void) | null) => {
    editBackRef.current = fn;
  }, []);

  const editingInstance =
    editingId != null ? s.instances.find((x) => x.id === editingId) ?? null : null;
  const analyzeInstance =
    analyzeTarget != null ? s.instances.find((x) => x.id === analyzeTarget.id) ?? null : null;

  const handleAnalyze = async (v: StrategyView) => {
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

  const handleAnalyzeRef = useRef(handleAnalyze);
  handleAnalyzeRef.current = handleAnalyze;

  const register = useShellActions((x) => x.register);
  const unregister = useShellActions((x) => x.unregister);
  const hasEnabled = s.instances.some((i) => i.enabled);

  useLayoutEffect(() => {
    if (view === "list") {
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
            {analyzeInstance && (
              <Button
                variant="secondary"
                size="md"
                onClick={() => void handleAnalyzeRef.current(analyzeInstance)}
                loading={s.analyzingId === analyzeInstance.id}
              >
                刷新信号
              </Button>
            )}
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
    analyzeInstance,
    openPick,
    backToList,
  ]);

  return (
    <div className={view === "edit" || view === "analyze" ? "h-full" : undefined}>
      {view === "list" && (
        <StrategyList
          data={s.listData}
          loading={s.listLoading}
          error={s.listError}
          onRetry={s.refreshList}
          togglingId={s.togglingId}
          deletingId={s.deletingId}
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
        <div>
          <div className="flex items-center justify-between pb-3 mb-4 border-b border-ds-line">
            <div className="text-base font-semibold text-ds-text-1">选择策略类型</div>
          </div>
          <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
            {STRATEGY_CARDS.map((card) => (
              <UnstyledButton
                key={card.kind}
                onClick={() => {
                  s.resetSymbols();
                  const exA = s.tradable[0]?.id ?? "";
                  const exB = s.tradable[1]?.id ?? exA;
                  if (card.kind === "rotation") openNewRotation(exA, exB);
                  else openNew(exA, exB);
                }}
                className="w-full text-left cursor-pointer rounded-ds-md border border-ds-line bg-ds-panel p-4 shadow-ds-card transition-colors duration-ds-fast hover:border-ds-accent ds-focus-ring"
              >
                <div className="flex items-center justify-between mb-2">
                  <div className="text-base font-semibold text-ds-text-1">{card.title}</div>
                  <Badge tone="up">可用</Badge>
                </div>
                <p className="text-[13px] text-ds-text-2 leading-relaxed">{card.desc}</p>
              </UnstyledButton>
            ))}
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
          onAnalyze={(v) => void handleAnalyze(v)}
          analyzing={editingInstance != null && s.analyzingId === editingInstance.id}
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

      {view === "analyze" && analyzeTarget && <AnalyzePanel analysis={analyzeTarget} />}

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
