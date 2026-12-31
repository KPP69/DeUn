import { useCallback, useEffect, useRef, useState } from "react";
import { openPath } from "@tauri-apps/plugin-opener";
import { Button, Skeleton, Tooltip } from "../components/ui";
import ThemeSwitcher from "../components/ThemeSwitcher";
import { useInvoke } from "../hooks/useInvoke";
import { fmtTime } from "../lib/format";
import { api } from "../lib/tauri";
import { useAppStore } from "../store/useAppStore";
import { toast } from "../store/useToastStore";
import { useVenueStore } from "../store/useVenueStore";

import type { ReactNode } from "react";
import type { ProxyState } from "../lib/types";

const CARD = "bg-ds-panel border border-ds-line rounded-ds-md shadow-ds-card p-4";

function SectionCard({ title, desc, children }: { title: string; desc: string; children: ReactNode }) {
  return (
    <div className={CARD}>
      <div className="text-base font-semibold text-ds-text-1 mb-1">{title}</div>
      <div className="text-[13px] text-ds-text-2 mb-3 leading-relaxed">{desc}</div>
      {children}
    </div>
  );
}

function LoadError({ message, onRetry, className = "" }: { message: string; onRetry: () => void; className?: string }) {
  return (
    <div className={`flex items-center gap-2 text-xs text-ds-down ${className}`}>
      <span className="min-w-0 flex-1 break-words">{message}</span>
      <Button variant="secondary" size="sm" onClick={onRetry}>
        重试
      </Button>
    </div>
  );
}

function DirActionFooter({
  label,
  path,
  buttonLabel,
  onOpen,
}: {
  label: string;
  path: string;
  buttonLabel: string;
  onOpen: (path: string) => void;
}) {
  return (
    <>
      <div className="text-xs text-ds-text-3 mt-3 break-all">
        {label}：<span className="font-mono num">{path}</span>
      </div>
      <Button variant="secondary" size="sm" className="mt-3" onClick={() => onOpen(path)}>
        {buttonLabel}
      </Button>
    </>
  );
}

export default function SystemPage() {
  const [proxyData, setProxyData] = useState<ProxyState | null>(null);
  const [proxyLoading, setProxyLoading] = useState(true);
  const [proxyError, setProxyError] = useState<string | null>(null);
  const proxyInFlightRef = useRef(false);
  const mountedRef = useRef(true);

  const loadProxy = useCallback(async (silent: boolean) => {
    if (proxyInFlightRef.current) return;
    proxyInFlightRef.current = true;
    if (!silent) {
      setProxyLoading(true);
      setProxyError(null);
    }
    try {
      const next = await api.getProxy();
      if (!mountedRef.current) return;
      setProxyData(next);
      setProxyError(null);
    } catch (e) {
      if (!mountedRef.current) return;
      setProxyError(e instanceof Error ? e.message : String(e));
    } finally {
      proxyInFlightRef.current = false;
      if (mountedRef.current && !silent) {
        setProxyLoading(false);
      }
    }
  }, []);

  const catalog = useInvoke(() => api.getCatalogStatus(), []);
  const appInfo = useAppStore((s) => s.appInfo);
  const loadAppInfo = useAppStore((s) => s.loadAppInfo);
  const names = useVenueStore((s) => s.names);
  const venueName = (id: string) => names[id] ?? id;

  useEffect(() => {
    void loadAppInfo();
  }, [loadAppInfo]);

  useEffect(() => {
    mountedRef.current = true;
    void loadProxy(false);
    const id = window.setInterval(() => {
      if (typeof document !== "undefined" && document.hidden) return;
      void loadProxy(true);
    }, 3_000);
    const onVis = () => {
      if (typeof document !== "undefined" && !document.hidden) {
        void loadProxy(true);
      }
    };
    if (typeof document !== "undefined") {
      document.addEventListener("visibilitychange", onVis);
    }
    return () => {
      mountedRef.current = false;
      window.clearInterval(id);
      if (typeof document !== "undefined") {
        document.removeEventListener("visibilitychange", onVis);
      }
    };
  }, [loadProxy]);

  const openDir = async (path: string) => {
    try {
      await openPath(path);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  const catalogError = catalog.error && !catalog.data ? (
    <LoadError message={`目录状态加载失败：${catalog.error}`} onRetry={() => catalog.refresh()} />
  ) : null;

  return (
    <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
      <SectionCard title="外观主题" desc="深色（默认）/ 石纸，切换后立即生效并保存在本机。">
        <ThemeSwitcher />
      </SectionCard>

      <SectionCard title="网络环境" desc="自动跟随电脑系统代理（直连或 TUN 模式默认走系统路由；切换系统代理后约 3 秒内自动重连，无需手动操作）。">
        {proxyLoading && !proxyData ? (
          <Skeleton className="h-4 w-48" />
        ) : proxyError && !proxyData ? (
          <LoadError message={`网络状态加载失败：${proxyError}`} onRetry={() => void loadProxy(false)} />
        ) : proxyData ? (
          <div className="space-y-1 min-w-0">
            <div className="text-xs text-ds-text-3 flex items-center gap-1.5 min-w-0">
              <span className={`inline-block h-1.5 w-1.5 rounded-full shrink-0 ${proxyData.effective ? "bg-ds-up" : "bg-ds-text-3"}`} aria-hidden="true" />
              <span className="truncate">
                当前网络：
                {proxyData.effective ? (
                  <span className="font-mono num text-ds-text-2">系统代理 {proxyData.effective}</span>
                ) : (
                  "跟随系统（直连 / TUN）"
                )}
              </span>
            </div>
            {proxyError ? (
              <div className="text-xs text-ds-warn flex items-center gap-2">
                <span>状态刷新暂不可用（显示上次结果）</span>
                <Button variant="secondary" size="sm" onClick={() => void loadProxy(false)}>
                  重试
                </Button>
              </div>
            ) : null}
          </div>
        ) : null}
      </SectionCard>

      <SectionCard title="数据目录" desc="标的目录落库保存，搜索不走网络；后台每 6 小时刷新一次。">
        {catalog.loading && !catalog.data ? (
          <div className="space-y-2 py-1">
            <Skeleton className="h-4 w-full" />
            <Skeleton className="h-4 w-5/6" />
            <Skeleton className="h-4 w-2/3" />
          </div>
        ) : catalogError ? (
          catalogError
        ) : catalog.data ? (
          <>
            <div className="text-[13px] text-ds-text-2 leading-relaxed space-y-1.5">
              {catalog.data.venues.map((v) => {
                const dotCls = v.error ? "bg-ds-down" : v.updatedAt == null ? "bg-ds-warn" : "bg-ds-up";
                return (
                  <div key={v.exchangeId} className="flex items-center justify-between gap-2">
                    <span className="inline-flex items-center gap-2 min-w-0">
                      <span className={`inline-block h-1.5 w-1.5 rounded-full shrink-0 ${dotCls}`} aria-hidden="true" />
                      <span className="truncate">{venueName(v.exchangeId)}</span>
                    </span>
                    <span className="num whitespace-nowrap text-xs text-ds-text-3">
                      <span className="font-medium text-ds-text-1">{v.rows}</span> 个标的 ·{" "}
                      {v.error ? (
                        <Tooltip content={v.error}><span className="text-ds-down cursor-help">刷新失败</span></Tooltip>
                      ) : v.updatedAt == null ? (
                        <span className="text-ds-warn">未就绪</span>
                      ) : (
                        <>更新于 {fmtTime(v.updatedAt)}</>
                      )}
                    </span>
                  </div>
                );
              })}
            </div>
            <DirActionFooter label="数据目录" path={catalog.data.dataDir} buttonLabel="打开目录" onOpen={(p) => void openDir(p)} />
          </>
        ) : null}
      </SectionCard>

      <SectionCard title="日志与关于" desc="运行日志按大小轮转保存，遇到问题时把日志发给开发者。">
        {appInfo && (
          <div className="text-[13px] text-ds-text-2 space-y-1 mb-3">
            <div>
              应用：<span className="text-ds-text-1 font-medium">{appInfo.name}</span>{" "}
              <span className="num">v{appInfo.version}</span>
              {appInfo.portable ? " · Portable" : ""}
            </div>
            <div className="text-xs text-ds-text-3 break-all">
              数据库：<span className="font-mono num">{appInfo.dbPath}</span>
            </div>
          </div>
        )}
        {catalog.loading && !catalog.data ? (
          <Skeleton className="h-4 w-56" />
        ) : catalogError ? (
          catalogError
        ) : catalog.data ? (
          <DirActionFooter label="日志目录" path={catalog.data.logDir} buttonLabel="打开日志目录" onOpen={(p) => void openDir(p)} />
        ) : null}
      </SectionCard>
    </div>
  );
}
