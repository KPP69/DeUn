import { Suspense, lazy, useEffect } from "react";
import AppShell from "./components/AppShell";
import ErrorBoundary from "./components/ErrorBoundary";
import PageState from "./components/PageState";
import ConfirmDialog from "./components/ui/ConfirmDialog";
import { useLiveStream } from "./hooks/useLiveStream";
import { useVenueSchemas } from "./hooks/useVenueSchemas";
import { EXIT_CONFIRM_DIALOG, useWindowCloseGuard } from "./hooks/useWindowCloseGuard";
import { useAccountStore } from "./store/useAccountStore";
import { useAppStore, type PageKey } from "./store/useAppStore";
import { useConsoleStore } from "./store/useConsoleStore";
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

export default function App() {
  const page = useAppStore((s) => s.page);
  const setPage = useAppStore((s) => s.setPage);
  const { closeConfirmOpen, cancelClose, confirmClose } = useWindowCloseGuard();

  useLiveStream();
  useVenueSchemas();

  useEffect(() => {
    void useAccountStore.getState().fetchAll();
  }, []);

  useEffect(() => {
    const fromHash = () => {
      const h = window.location.hash.replace(/^#\/?/, "");
      if ((PAGE_KEYS as string[]).includes(h)) setPage(h as PageKey);
    };
    fromHash();
    window.addEventListener("hashchange", fromHash);
    return () => window.removeEventListener("hashchange", fromHash);
  }, [setPage]);

  useEffect(() => {
    window.history.replaceState(null, "", `#/${page}`);
  }, [page]);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      const m = matchGlobalShortcut(e);
      if (!m) return;
      if (m.kind === "page" && PAGE_KEYS[m.index]) {
        e.preventDefault();
        setPage(PAGE_KEYS[m.index]);
      } else if (m.kind === "console") {
        e.preventDefault();
        const st = useConsoleStore.getState();
        st.setConsoleOpen(!st.consoleOpen);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [setPage]);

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
        open={closeConfirmOpen}
        title={EXIT_CONFIRM_DIALOG.title}
        message={null}
        confirmText={EXIT_CONFIRM_DIALOG.confirmText}
        cancelText={EXIT_CONFIRM_DIALOG.cancelText}
        tone={EXIT_CONFIRM_DIALOG.tone}
        onCancel={cancelClose}
        onConfirm={confirmClose}
      />
    </ErrorBoundary>
  );
}
