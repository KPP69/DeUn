import React, { Suspense, lazy } from "react";
import Sidebar from "./Sidebar";
const ConsoleDrawer = lazy(() => import("./ConsoleDrawer"));
import Toast from "./Toast";
import { Button, Icon } from "./ui";
import { useAppStore } from "../store/useAppStore";
import { useConsoleStore } from "../store/useConsoleStore";
import { useShellActions } from "../store/useShellActions";

/**
 * Compact institutional desktop shell shared by all 5 pages:
 * - Single-row 52px top bar: [Title] | [page.left] ... [page.right] | [Console]
 * - Collapsible left Sidebar (160px / 56px)
 * - Independently scrolling main area + right-column docked resizable ConsoleDrawer
 */
export default function AppShell({
  title,
  children,
}: {
  title: string;
  children: React.ReactNode;
}) {
  const page = useAppStore((s) => s.page);
  const shell = useShellActions((s) => s.byPage[page]);
  const unreadErrors = useConsoleStore((s) => s.unreadErrorCount);
  const consoleOpen = useConsoleStore((s) => s.consoleOpen);
  const setConsoleOpen = useConsoleStore((s) => s.setConsoleOpen);

  const left = shell?.left ?? null;
  const right = shell?.right ?? null;

  return (
    <div className="flex h-screen bg-ds-bg overflow-hidden">
      <Sidebar />
      <div className="flex-1 min-w-0 flex flex-col">
        <header className="shrink-0 min-h-[52px] flex flex-wrap items-center justify-between gap-2 px-5 py-2 border-b border-ds-line bg-ds-panel">
          <div className="flex flex-wrap items-center gap-3 min-w-0">
            <h1 className="text-base font-semibold tracking-[-0.015em] text-ds-text-1 shrink-0">
              {title}
            </h1>
            {left != null && (
              <>
                <span className="h-4 w-px bg-ds-line shrink-0" aria-hidden="true" />
                <div className="flex flex-wrap items-center gap-2 min-w-0">{left}</div>
              </>
            )}
          </div>
          <div className="flex items-center gap-2 shrink-0 ml-auto">
            {right != null && (
              <>
                <div className="flex items-center gap-2 shrink-0">{right}</div>
                <span className="h-4 w-px bg-ds-line shrink-0" aria-hidden="true" />
              </>
            )}
            <Button
              variant="secondary"
              size="md"
              onClick={() => setConsoleOpen(!consoleOpen)}
              title="切换控制台 (Ctrl/Cmd + `)"
              className="relative"
            >
              <span className="inline-flex items-center gap-1.5">
                <Icon name="terminal" size={14} />
                <span>控制台</span>
              </span>
              {unreadErrors > 0 && (
                <span className="ml-1.5 min-w-[18px] h-[18px] px-1 rounded-ds-pill bg-ds-down text-ds-down-contrast text-[11px] leading-none num inline-flex items-center justify-center">
                  {unreadErrors}
                </span>
              )}
            </Button>
          </div>
        </header>
        <main className="flex-1 min-w-0 overflow-y-auto [scrollbar-gutter:stable] [overflow-anchor:none] px-5 py-4">{children}</main>
        {consoleOpen && (
          <Suspense fallback={null}>
            <ConsoleDrawer open={consoleOpen} onClose={() => setConsoleOpen(false)} />
          </Suspense>
        )}
      </div>
      <Toast />
    </div>
  );
}
