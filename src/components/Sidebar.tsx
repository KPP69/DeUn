import React, { useEffect, useState } from "react";
import { Icon, Tooltip, type IconName } from "./ui";
import { api } from "../lib/tauri";
import { useAppStore, type PageKey } from "../store/useAppStore";
import { useLiveStore } from "../store/useLiveStore";
import { useThemeStore } from "../store/useThemeStore";

const COLLAPSE_KEY = "desss:sidebar-collapsed";

const items: { key: PageKey; label: string; icon: IconName; shortcut: string }[] = [
  { key: "account", label: "账户", icon: "wallet", shortcut: "1" },
  { key: "strategy", label: "策略", icon: "layers", shortcut: "2" },
  { key: "trading", label: "交易", icon: "activity", shortcut: "3" },
  { key: "data", label: "数据", icon: "database", shortcut: "4" },
  { key: "system", label: "系统", icon: "settings", shortcut: "5" },
];

export default function Sidebar() {
  const page = useAppStore((s) => s.page);
  const setPage = useAppStore((s) => s.setPage);
  const appInfo = useAppStore((s) => s.appInfo);
  const loadAppInfo = useAppStore((s) => s.loadAppInfo);
  const theme = useThemeStore((s) => s.theme);
  const setTheme = useThemeStore((s) => s.setTheme);
  const accountAlert = useLiveStore((s) =>
    Object.values(s.live).some(
      (lv) => lv.status === "error" || lv.status === "disconnected" || lv.degraded,
    ),
  );
  const tradingCount = useLiveStore((s) => {
    let count = 0;
    for (const lv of Object.values(s.live)) {
      if (lv.positions?.length) {
        for (const p of lv.positions) {
          if (Math.abs(p.qty) > 0) count += 1;
        }
      }
    }
    return count;
  });
  const [strategyAlert, setStrategyAlert] = useState(false);

  useEffect(() => {
    let cancelled = false;
    const poll = () => {
      api
        .listStrategies()
        .then((rows) => {
          if (cancelled) return;
          setStrategyAlert(
            rows.some((r) => r.enabled && (r.statusPhase === "paused" || Boolean(r.lastError))),
          );
        })
        .catch(() => {});
    };
    poll();
    const t = setInterval(poll, 15_000);
    return () => {
      cancelled = true;
      clearInterval(t);
    };
  }, [page]);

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
        className={`shrink-0 h-[52px] flex items-center ${
          collapsed ? "justify-center px-2" : "px-4"
        } text-[15px] font-semibold tracking-[-0.015em] text-ds-text-1 border-b border-ds-line/60`}
      >
        {collapsed ? "DS" : "DeSSS"}
      </div>

      <nav className="flex flex-col gap-1 px-2 py-2.5">
        {items.map((i) => {
          const active = page === i.key;
          const btn = (
            <button
              key={i.key}
              type="button"
              onClick={() => setPage(i.key)}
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
              {i.key === "account" && accountAlert && (
                <span
                  aria-label="存在异常或断开的账户"
                  className={
                    collapsed
                      ? "absolute top-1.5 right-2 w-1.5 h-1.5 rounded-full bg-ds-down"
                      : "ml-auto w-1.5 h-1.5 rounded-full bg-ds-down shrink-0"
                  }
                />
              )}
              {i.key === "strategy" && strategyAlert && (
                <span
                  aria-label="存在暂停或异常的策略"
                  className={
                    collapsed
                      ? "absolute top-1.5 right-2 w-1.5 h-1.5 rounded-full bg-ds-warn"
                      : "ml-auto w-1.5 h-1.5 rounded-full bg-ds-warn shrink-0"
                  }
                />
              )}
              {i.key === "trading" && tradingCount > 0 && (
                collapsed ? (
                  <span
                    aria-label={`${tradingCount} 个活跃持仓`}
                    className="absolute top-1.5 right-2 w-1.5 h-1.5 rounded-full bg-ds-accent"
                  />
                ) : (
                  <span className="ml-auto text-[11px] num text-ds-text-3 bg-ds-bg-2 px-1.5 py-0.5 rounded-ds-pill leading-none shrink-0">
                    {tradingCount}
                  </span>
                )
              )}
            </button>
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
            {appInfo ? `v${appInfo.version}` : "DeSSS"}
          </div>
        )}
        <div className={`flex items-center ${collapsed ? "flex-col gap-1.5" : "gap-1"}`}>
          <button
            type="button"
            onClick={() => setTheme(nextTheme)}
            title={theme === "dark" ? "切换到暖纸主题" : "切换到深色主题"}
            aria-label={theme === "dark" ? "切换到暖纸主题" : "切换到深色主题"}
            className="h-6 px-2 rounded-ds-xs border border-ds-control-line bg-ds-panel-2 text-xs text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-colors ds-focus-ring inline-flex items-center gap-1"
          >
            <span>{collapsed ? (theme === "dark" ? "暗" : "暖") : theme === "dark" ? "深色" : "暖纸"}</span>
          </button>
          <button
            type="button"
            onClick={toggleCollapsed}
            title={collapsed ? "展开侧栏" : "收起侧栏"}
            aria-label={collapsed ? "展开侧栏" : "收起侧栏"}
            className="h-6 w-6 rounded-ds-xs border border-ds-line bg-ds-bg-2 text-ds-text-2 hover:text-ds-text-1 hover:bg-ds-hover-strong transition-colors ds-focus-ring inline-flex items-center justify-center"
          >
            <Icon name={collapsed ? "chevron-right" : "chevron-left"} size={12} />
          </button>
        </div>
      </div>
    </aside>
  );
}
