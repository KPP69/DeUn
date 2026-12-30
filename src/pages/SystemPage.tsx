import { useEffect } from "react";
import { openPath } from "@tauri-apps/plugin-opener";
import { Button, Skeleton, Tooltip } from "../components/ui";
import ThemeSwitcher from "../components/ThemeSwitcher";
import { useInvoke } from "../hooks/useInvoke";
import { useAsyncAction } from "../hooks/useAsyncAction";
import { fmtTime } from "../lib/format";
import { api } from "../lib/tauri";
import { useAppStore } from "../store/useAppStore";
import { toast } from "../store/useToastStore";
import { useVenueStore } from "../store/useVenueStore";

import type { ReactNode } from "react";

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
  const proxy = useInvoke(() => api.getProxy(), []);
  const catalog = useInvoke(() => api.getCatalogStatus(), []);
  const appInfo = useAppStore((s) => s.appInfo);
  const loadAppInfo = useAppStore((s) => s.loadAppInfo);
  const names = useVenueStore((s) => s.names);
  const venueName = (id: string) => names[id] ?? id;

  useEffect(() => {
    void loadAppInfo();
  }, [loadAppInfo]);

  const { run: refreshNetwork, busy: refreshingNetwork } = useAsyncAction(
    async () => {
      await api.refreshProxy();
      proxy.refresh();
    },
    { onError: (e) => toast.error(e instanceof Error ? e.message : String(e)) },
  );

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

      <SectionCard title="网络环境" desc="自动跟随电脑网络，无需手动填写：开启 TUN 走 TUN，开启系统代理自动跟随系统代理。">
        {proxy.loading && !proxy.data ? (
          <Skeleton className="h-4 w-48" />
        ) : proxy.error && !proxy.data ? (
          <LoadError message={`网络状态加载失败：${proxy.error}`} onRetry={() => proxy.refresh()} />
        ) : proxy.data ? (
          <div className="flex items-center justify-between gap-2">
            <div className="text-xs text-ds-text-3 flex items-center gap-1.5 min-w-0">
              <span className={`inline-block h-1.5 w-1.5 rounded-full shrink-0 ${proxy.data.effective ? "bg-ds-up" : "bg-ds-text-3"}`} aria-hidden="true" />
              <span className="truncate">
                当前网络：
                {proxy.data.effective ? (
                  <span className="font-mono num text-ds-text-2">系统代理 {proxy.data.effective}</span>
                ) : (
                  "跟随系统（直连 / TUN）"
                )}
              </span>
            </div>
            <Button
              variant="secondary"
              size="sm"
              onClick={() => void refreshNetwork()}
              loading={refreshingNetwork}
              disabled={refreshingNetwork}
            >
              重新检测
            </Button>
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
