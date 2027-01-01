import { useEffect, useRef, useState } from "react";
import { Icon, Tooltip, UnstyledButton, type IconName } from "./ui";
import type { StrategyView } from "../lib/types";
import { useAppStore, type PageKey } from "../store/useAppStore";
import { dedupeLivePositions } from "../lib/positions";
import { useAccountStore } from "../store/useAccountStore";
import { useLiveStore } from "../store/useLiveStore";
import { useVenueStore } from "../store/useVenueStore";
import { useStrategyStore } from "../store/useStrategyStore";
import { useThemeStore } from "../store/useThemeStore";

export function hasStrategyAlert(
  rows: Pick<StrategyView, "enabled" | "statusPhase" | "lastError">[],
): boolean {
  return rows.some(
    (r) =>
      r.statusPhase === "paused" ||
      r.statusPhase === "rescuing" ||
      r.statusPhase === "reconciling" ||
      Boolean(r.lastError),
  );
}

const COLLAPSE_KEY = "deun:sidebar-collapsed";

function NavAlertDot({
  collapsed,
  label,
  colorClass,
}: {
  collapsed: boolean;
  label: string;
  colorClass: string;
}) {
  return (
    <span
      aria-label={label}
      className={
        collapsed
          ? `absolute top-1.5 right-2 w-1.5 h-1.5 rounded-full ${colorClass}`
          : `ml-auto w-1.5 h-1.5 rounded-full ${colorClass} shrink-0`
      }
    />
  );
}

function BrandIcon({ compact }: { compact?: boolean }) {
  return (
    <svg
      viewBox="0 0 112 112"
      width={26}
      height={26}
      className="block shrink-0"
      role={compact ? "img" : undefined}
      aria-label={compact ? "DeUn" : undefined}
      aria-hidden={compact ? undefined : true}
    >
      <rect
        x={2}
        y={2}
        width={108}
        height={108}
        rx={26}
        fill="rgb(var(--ds-panel-2))"
        stroke="rgb(var(--ds-line-strong))"
        strokeWidth={3.5}
      />
      <path
        d="M24 27 H38 C50 27 57 34.5 57 47.5 C57 60.5 50 68 38 68 H24 Z M33.5 36 V59 H37.8 C44 59 47 54.8 47 47.5 C47 40.2 44 36 37.8 36 Z"
        fill="rgb(var(--ds-text-1))"
      />
      <path
        d="M84.5 53.5 H68.2 C69 57.8 72.3 60.4 77.2 60.4 C80.4 60.4 82.8 59.3 84.6 57.6 L88.8 62.6 C85.8 66 81.6 68 76.2 68 C66.2 68 60 61.3 60 51.4 C60 41.7 66.2 35 75.5 35 C84.5 35 89.8 41.4 89.8 50.6 C89.8 51.7 89.7 52.7 89.5 53.5 Z M68.3 47.2 H81.4 C81.1 43.2 78.7 41 75.2 41 C71.6 41 69 43.2 68.3 47.2 Z"
        fill="rgb(var(--ds-text-1))"
      />
      <rect x={24} y={79} width={22} height={7} rx={3.5} fill="rgb(var(--ds-text-3))" />
      <rect x={50} y={79} width={16} height={7} rx={3.5} fill="rgb(var(--ds-warn))" />
      <rect x={70} y={79} width={19} height={7} rx={3.5} fill="rgb(var(--ds-accent))" />
    </svg>
  );
}

function BrandWordmark() {
  return (
    <svg
      viewBox="0 0 100 30"
      width={50}
      height={15}
      fill="none"
      role="img"
      aria-label="DeUn"
      className="block shrink-0"
    >
      <path
        d="M1 3 H10.5 C18.5 3 23.2 8 23.2 15.5 C23.2 23 18.5 28 10.5 28 H1 Z M6.6 8.2 V22.8 H10.2 C14.6 22.8 17.2 20.1 17.2 15.5 C17.2 10.9 14.6 8.2 10.2 8.2 Z"
        fill="rgb(var(--ds-accent))"
      />
      <path
        d="M43.8 19.6 H32.2 C32.7 22.5 35 24.3 38.4 24.3 C40.6 24.3 42.3 23.5 43.6 22.3 L46.4 25.6 C44.3 27.8 41.5 29 37.9 29 C31.2 29 26.8 24.6 26.8 18 C26.8 11.4 31.2 7 37.5 7 C43.6 7 47.3 11.2 47.3 17.4 C47.3 18.2 47.2 19 47.1 19.6 Z M32.3 15.4 H41.7 C41.4 12.6 39.8 11.1 37.3 11.1 C34.8 11.1 33 12.6 32.3 15.4 Z"
        fill="rgb(var(--ds-accent))"
      />
      <path
        d="M52 3 H57.6 V18.2 C57.6 21.8 59.8 23.8 62.8 23.8 C65.8 23.8 68 21.8 68 18.2 V3 H73.6 V18.2 C73.6 25 69.2 29 62.8 29 C56.4 29 52 25 52 18.2 Z"
        fill="rgb(var(--ds-text-1))"
      />
      <path
        d="M78.2 7.6 H83.4 V10.6 C84.9 8.2 87.3 7 90.2 7 C95.1 7 98 10.2 98 15.6 V28 H92.6 V16.4 C92.6 13.3 90.9 11.7 88.4 11.7 C85.6 11.7 83.6 13.5 83.6 16.6 V28 H78.2 Z"
        fill="rgb(var(--ds-text-1))"
      />
    </svg>
  );
}

const items: { key: PageKey; label: string; icon: IconName; shortcut: string }[] = [
  { key: "account", label: "账户", icon: "wallet", shortcut: "1" },
  { key: "strategy", label: "策略", icon: "layers", shortcut: "2" },
  { key: "trading", label: "交易", icon: "activity", shortcut: "3" },
  { key: "data", label: "数据", icon: "database", shortcut: "4" },
  { key: "system", label: "系统", icon: "settings", shortcut: "5" },
];

export default function Sidebar() {
  const page = useAppStore((s) => s.page);
  const requestPageChange = useAppStore((s) => s.requestPageChange);
  const appInfo = useAppStore((s) => s.appInfo);
  const loadAppInfo = useAppStore((s) => s.loadAppInfo);
  const theme = useThemeStore((s) => s.theme);
  const setTheme = useThemeStore((s) => s.setTheme);
  const accountAlertSeverity = useLiveStore((s): "error" | "degraded" | null => {
    let hasDegraded = false;
    for (const lv of Object.values(s.live)) {
      if (lv.status === "error") return "error";
      if (lv.status === "connected" && lv.degraded) hasDegraded = true;
    }
    return hasDegraded ? "degraded" : null;
  });
  const accounts = useAccountStore((s) => s.accounts);
  const accountsLoaded = useAccountStore((s) => s.loaded);
  const schemas = useVenueStore((s) => s.schemas);
  const pairs = useStrategyStore((s) => s.pairs);
  const countCacheRef = useRef<{
    live: unknown;
    accounts: unknown;
    schemas: unknown;
    pairs: unknown;
    count: number;
  } | null>(null);
  const effectiveAccounts = accountsLoaded ? accounts : null;
  const tradingCount = useLiveStore((s) => {
    const c = countCacheRef.current;
    if (
      c &&
      c.live === s.live &&
      c.accounts === effectiveAccounts &&
      c.schemas === schemas &&
      c.pairs === pairs
    ) {
      return c.count;
    }
    const count = dedupeLivePositions(s.live, {
      accounts: effectiveAccounts,
      schemas,
      pairs,
    }).length;
    countCacheRef.current = {
      live: s.live,
      accounts: effectiveAccounts,
      schemas,
      pairs,
      count,
    };
    return count;
  });
  const strategyAlert = useStrategyStore((s) =>
    s.strategies ? hasStrategyAlert(s.strategies) : false,
  );
  const refreshStrategies = useStrategyStore((s) => s.refresh);

  useEffect(() => {
    void refreshStrategies({ maxAgeMs: 5_000 });
    const tick = () => {
      if (typeof document !== "undefined" && document.hidden) return;
      void refreshStrategies({ maxAgeMs: 12_000 });
    };
    const onVis = () => {
      if (typeof document !== "undefined" && !document.hidden) tick();
    };
    const t = setInterval(tick, 15_000);
    document.addEventListener("visibilitychange", onVis);
    return () => {
      clearInterval(t);
      document.removeEventListener("visibilitychange", onVis);
    };
  }, [refreshStrategies]);

  const [collapsed, setCollapsed] = useState<boolean>(() => {
    try {
      return localStorage.getItem(COLLAPSE_KEY) === "1";
    } catch {
      return false;
    }
  });

  useEffect(() => {
    void loadAppInfo();
  }, [loadAppInfo]);

  const toggleCollapsed = () => {
    const next = !collapsed;
    setCollapsed(next);
    try {
      localStorage.setItem(COLLAPSE_KEY, next ? "1" : "0");
    } catch {
      // ignore storage failure
    }
  };

  const nextTheme = theme === "dark" ? "warm" : "dark";

  return (
    <aside
      className={`${
        collapsed ? "w-14" : "w-40"
      } shrink-0 h-full bg-ds-panel border-r border-ds-line flex flex-col transition-[width] duration-ds-fast ease-ds-out`}
    >
      <div
        className={`shrink-0 h-[52px] flex items-center border-b border-ds-line/60 ${
          collapsed ? "justify-center px-2" : "pl-[18px] pr-3.5 gap-[9px]"
        }`}
        title="DeUn"
      >
        <BrandIcon compact={collapsed} />
        {!collapsed && <BrandWordmark />}
      </div>

      <nav className="flex flex-col gap-1 px-2 py-2.5">
        {items.map((i) => {
          const active = page === i.key;
          const btn = (
            <UnstyledButton
              key={i.key}
              onClick={() => requestPageChange(i.key)}
              aria-current={active ? "page" : undefined}
              className={`relative w-full h-9 flex items-center ${
                collapsed ? "justify-center px-0" : "gap-2.5 px-2.5"
              } rounded-ds-sm text-[13px] transition-colors duration-ds-press ds-focus-ring ${
                active
                  ? "bg-ds-accent-soft/12 text-ds-text-1 font-medium"
                  : "text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover"
              }`}
            >
              {active && (
                <span
                  aria-hidden="true"
                  className="absolute left-0 top-1.5 bottom-1.5 w-0.5 rounded-r bg-ds-accent"
                />
              )}
              <Icon
                name={i.icon}
                size={16}
                className={active ? "text-ds-accent shrink-0" : "text-ds-text-3 shrink-0"}
              />
              {!collapsed && <span className="truncate">{i.label}</span>}
              {i.key === "account" && accountAlertSeverity && (
                <NavAlertDot
                  collapsed={collapsed}
                  label={accountAlertSeverity === "error" ? "存在异常的账户" : "存在降级的账户"}
                  colorClass={accountAlertSeverity === "error" ? "bg-ds-down" : "bg-ds-warn"}
                />
              )}
              {i.key === "strategy" && strategyAlert && (
                <NavAlertDot collapsed={collapsed} label="存在暂停或异常的策略" colorClass="bg-ds-warn" />
              )}
              {i.key === "trading" && tradingCount > 0 && (
                collapsed ? (
                  <NavAlertDot collapsed label={`${tradingCount} 个活跃持仓`} colorClass="bg-ds-accent" />
                ) : (
                  <span className="ml-auto text-[11px] num text-ds-text-3 bg-ds-bg-2 px-1.5 py-0.5 rounded-ds-pill leading-none shrink-0">
                    {tradingCount}
                  </span>
                )
              )}
            </UnstyledButton>
          );
          return collapsed ? (
            <Tooltip key={i.key} content={`${i.label} (Ctrl/Cmd+${i.shortcut})`}>
              {btn}
            </Tooltip>
          ) : (
            btn
          );
        })}
      </nav>

      <div
        className={`mt-auto border-t border-ds-line/70 flex ${
          collapsed
            ? "flex-col items-center gap-1.5 px-1.5 py-2.5"
            : "items-center justify-between gap-1.5 px-2.5 py-2.5"
        } text-xs text-ds-text-3`}
      >
        {!collapsed && (
          <div className="min-w-0 truncate text-xs text-ds-text-3">
            {appInfo ? `v${appInfo.version}` : "DeUn"}
          </div>
        )}
        <div className={`flex items-center ${collapsed ? "flex-col gap-1.5" : "gap-1"}`}>
          <UnstyledButton
            onClick={() => setTheme(nextTheme)}
            title={theme === "dark" ? "切换到石纸主题" : "切换到深色主题"}
            aria-label={theme === "dark" ? "切换到石纸主题" : "切换到深色主题"}
            className="h-6 px-2 rounded-ds-xs border border-ds-control-line bg-ds-panel-2 text-xs text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-colors ds-focus-ring inline-flex items-center gap-1"
          >
            <span>{collapsed ? (theme === "dark" ? "暗" : "浅") : theme === "dark" ? "深色" : "石纸"}</span>
          </UnstyledButton>
          <UnstyledButton
            onClick={toggleCollapsed}
            title={collapsed ? "展开侧栏" : "收起侧栏"}
            aria-label={collapsed ? "展开侧栏" : "收起侧栏"}
            className="h-6 w-6 rounded-ds-xs border border-ds-line bg-ds-bg-2 text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-colors ds-focus-ring inline-flex items-center justify-center"
          >
            <Icon name={collapsed ? "chevron-right" : "chevron-left"} size={12} />
          </UnstyledButton>
        </div>
      </div>
    </aside>
  );
}
