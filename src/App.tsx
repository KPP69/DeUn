import { Suspense, lazy, useEffect, useRef } from "react";
import AppShell from "./components/AppShell";
import ErrorBoundary from "./components/ErrorBoundary";
import PageState from "./components/PageState";
import ConfirmDialog from "./components/ui/ConfirmDialog";
import { hasOpenModal } from "./components/ui/Modal";
import { useLiveStream } from "./hooks/useLiveStream";
import { useVenueSchemas } from "./hooks/useVenueSchemas";
import { EXIT_CONFIRM_DIALOG, useWindowCloseGuard } from "./hooks/useWindowCloseGuard";
import { useAccountStore } from "./store/useAccountStore";
import { useAppStore, type PageKey } from "./store/useAppStore";
import { useConsoleStore } from "./store/useConsoleStore";
import { dedupeLivePositions } from "./lib/positions";
import { useLiveStore } from "./store/useLiveStore";
import { useVenueStore } from "./store/useVenueStore";
import { useStrategyStore } from "./store/useStrategyStore";
import TradingPage from "./pages/TradingPage";

const AccountPage = lazy(() => import("./pages/AccountPage"));
const StrategyPage = lazy(() => import("./pages/StrategyPage"));
const DataPage = lazy(() => import("./pages/DataPage"));
const SystemPage = lazy(() => import("./pages/SystemPage"));

const PAGE_TITLES: Record<PageKey, string> = {
  account: "账户",
  strategy: "策略",
  trading: "交易",
  data: "数据",
  system: "系统",
};

const PAGE_KEYS: PageKey[] = ["account", "strategy", "trading", "data", "system"];

type GlobalShortcutMatch =
  | { kind: "page"; index: number }
  | { kind: "console" }
  | null;

export function matchGlobalShortcut(
  e: Pick<KeyboardEvent, "ctrlKey" | "metaKey" | "altKey" | "shiftKey" | "key" | "code">,
): GlobalShortcutMatch {
  if (!(e.ctrlKey || e.metaKey) || e.altKey || e.shiftKey) return null;
  if (e.key >= "1" && e.key <= "5") {
    return { kind: "page", index: Number(e.key) - 1 };
  }
  if (e.key === "`" || e.code === "Backquote") {
    return { kind: "console" };
  }
  return null;
}

const HOLDING_PHASES = new Set(["holding", "trading", "rescuing", "reconciling", "paused"]);
const EMPTY_PAIRS: readonly never[] = [];

function ExitConfirmDialogBody({
  onCancel,
  onConfirm,
}: {
  onCancel: () => void;
  onConfirm: () => Promise<void>;
}) {
  const rawPairs = useStrategyStore((s) => s.pairs);
  const pairs = rawPairs ?? EMPTY_PAIRS;
  const live = useLiveStore((s) => s.live);
  const accounts = useAccountStore((s) => s.accounts);
  const schemas = useVenueStore((s) => s.schemas);

  let runningCount = 0;
  let holdingMasterOffCount = 0;
  for (const pair of pairs) {
    for (const st of pair.strategies) {
      const isHolding =
        pair.leaseOwnerStrategyId === st.id ||
        Boolean(st.activeSymbol) ||
        (st.statusPhase != null && HOLDING_PHASES.has(st.statusPhase));
      if (pair.masterEnabled && st.enabled) {
        runningCount += 1;
      } else if (isHolding) {
        holdingMasterOffCount += 1;
      }
    }
  }

  const accountsLoaded = useAccountStore((s) => s.loaded);
  const activeLegs = dedupeLivePositions(live, {
    accounts: accountsLoaded ? accounts : null,
    schemas,
    pairs,
  }).length;

  const hasRisk = runningCount > 0 || holdingMasterOffCount > 0 || activeLegs > 0;
  const parts: string[] = [];
  if (runningCount > 0) parts.push(`${runningCount} 个运行中策略`);
  if (holdingMasterOffCount > 0) parts.push(`${holdingMasterOffCount} 个护仓中策略`);
  if (activeLegs > 0) parts.push(`${activeLegs} 条实盘持仓腿`);

  return (
    <ConfirmDialog
      open
      title={EXIT_CONFIRM_DIALOG.title}
      message={
        hasRisk ? (
          <div className="space-y-2 text-[13px]">
            <div>当前仍有 {parts.join("、")}。</div>
            <div className="rounded-ds-sm border border-ds-warn/40 bg-ds-panel px-2.5 py-2 text-xs text-ds-text-2">
              退出不会自动平仓，但本地策略引擎、自动补平与保护单巡检将停止运行。
            </div>
          </div>
        ) : (
          <div className="text-[13px] text-ds-text-2">当前无运行中策略或实盘持仓，可安全退出。</div>
        )
      }
      confirmText={EXIT_CONFIRM_DIALOG.confirmText}
      cancelText={EXIT_CONFIRM_DIALOG.cancelText}
      tone={EXIT_CONFIRM_DIALOG.tone}
      onCancel={onCancel}
      onConfirm={onConfirm}
    />
  );
}

function ExitConfirmDialog({
  open,
  onCancel,
  onConfirm,
}: {
  open: boolean;
  onCancel: () => void;
  onConfirm: () => Promise<void>;
}) {
  if (!open) return null;
  return <ExitConfirmDialogBody onCancel={onCancel} onConfirm={onConfirm} />;
}

export default function App() {
  const page = useAppStore((s) => s.page);
  const pendingNavPage = useAppStore((s) => s.pendingNavPage);
  const setPage = useAppStore((s) => s.setPage);
  const requestPageChange = useAppStore((s) => s.requestPageChange);
  const cancelPendingNav = useAppStore((s) => s.cancelPendingNav);
  const confirmPendingNav = useAppStore((s) => s.confirmPendingNav);
  const { closeConfirmOpen, cancelClose, confirmClose } = useWindowCloseGuard();

  useLiveStream();
  useVenueSchemas();

  useEffect(() => {
    void useAccountStore.getState().fetchAll();
  }, []);

  const hashInitializedRef = useRef(false);

  useEffect(() => {
    const initHash = window.location.hash.replace(/^#\/?/, "");
    if ((PAGE_KEYS as string[]).includes(initHash)) {
      if (useAppStore.getState().page !== initHash) {
        setPage(initHash as PageKey);
      }
    } else {
      window.history.replaceState(null, "", `#/${useAppStore.getState().page}`);
    }
    hashInitializedRef.current = true;
    const onHashChange = () => {
      const h = window.location.hash.replace(/^#\/?/, "");
      if (!(PAGE_KEYS as string[]).includes(h)) return;
      requestPageChange(h as PageKey);
      const cur = useAppStore.getState();
      if (cur.pendingNavPage != null) {
        window.history.replaceState(null, "", `#/${cur.page}`);
      }
    };
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, [setPage, requestPageChange]);

  useEffect(() => {
    if (!hashInitializedRef.current) return;
    window.history.replaceState(null, "", `#/${page}`);
  }, [page]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (hasOpenModal()) return;
      const m = matchGlobalShortcut(e);
      if (!m) return;
      if (m.kind === "page" && PAGE_KEYS[m.index]) {
        e.preventDefault();
        requestPageChange(PAGE_KEYS[m.index]);
      } else if (m.kind === "console") {
        e.preventDefault();
        const st = useConsoleStore.getState();
        st.setConsoleOpen(!st.consoleOpen);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [requestPageChange]);

  return (
    <ErrorBoundary>
      <AppShell title={PAGE_TITLES[page]}>
        <Suspense fallback={<PageState loading />}>
          {page === "account" && <AccountPage />}
          {page === "strategy" && <StrategyPage />}
          {page === "trading" && <TradingPage />}
          {page === "data" && <DataPage />}
          {page === "system" && <SystemPage />}
        </Suspense>
      </AppShell>
      <ConfirmDialog
        open={pendingNavPage !== null}
        title="放弃未保存的修改？"
        message="当前策略表单有未保存的修改，切换页面将放弃这些修改，确定离开吗？"
        confirmText="放弃并离开"
        cancelText="继续编辑"
        tone="danger"
        onCancel={cancelPendingNav}
        onConfirm={confirmPendingNav}
      />
      <ExitConfirmDialog
        open={closeConfirmOpen}
        onCancel={cancelClose}
        onConfirm={confirmClose}
      />
    </ErrorBoundary>
  );
}
