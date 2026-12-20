import { useEffect, useRef, useState } from "react";
import { openPath } from "@tauri-apps/plugin-opener";
import { Button, Input, Skeleton } from "../components/ui";
import ThemeSwitcher from "../components/ThemeSwitcher";
import { useInvoke } from "../hooks/useInvoke";
import { fmtTime } from "../lib/format";
import { api } from "../lib/tauri";
import { useAppStore } from "../store/useAppStore";
import { toast } from "../store/useToastStore";
import { useVenueStore } from "../store/useVenueStore";

const CARD = "bg-ds-panel border border-ds-line rounded-ds-md shadow-ds-card p-4";

/** Pure dirty predicate for the local proxy input vs. persisted config. */
export function isProxyDirty(input: string, configured: string | null | undefined): boolean {
  return input.trim() !== (configured ?? "").trim();
}

export default function SystemPage() {
  const proxy = useInvoke(() => api.getProxy(), []);
  const catalog = useInvoke(() => api.getCatalogStatus(), []);
  const appInfo = useAppStore((s) => s.appInfo);
  const loadAppInfo = useAppStore((s) => s.loadAppInfo);
  const [input, setInput] = useState("");
  const [savedProxy, setSavedProxy] = useState<string | null | undefined>(undefined);
  const [saving, setSaving] = useState(false);
  const savingRef = useRef(false);
  const names = useVenueStore((s) => s.names);
  const venueName = (id: string) => names[id] ?? id;

  useEffect(() => {
    void loadAppInfo();
  }, [loadAppInfo]);

  useEffect(() => {
    if (proxy.data) {
      setInput(proxy.data.custom ?? "");
      setSavedProxy(proxy.data.custom ?? null);
    }
  }, [proxy.data]);

  const save = async () => {
    if (savingRef.current) return;
    savingRef.current = true;
    setSaving(true);
    try {
      const updated = await api.setProxy(input);
      setInput(updated.custom ?? "");
      setSavedProxy(updated.custom ?? null);
      proxy.refresh();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      savingRef.current = false;
      setSaving(false);
    }
  };

  const openDir = async (path: string) => {
    try {
      await openPath(path);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
      <div className={CARD}>
        <div className="text-base font-semibold text-ds-text-1 mb-1">外观主题</div>
        <div className="text-[13px] text-ds-text-2 mb-3 leading-relaxed">
          深色（默认）/ 石纸，切换后立即生效并保存在本机。
        </div>
        <ThemeSwitcher />
      </div>

      <div className={CARD}>
        <div className="text-base font-semibold text-ds-text-1 mb-1">本地代理（Clash Verge 等）</div>
        <div className="text-[13px] text-ds-text-2 mb-3 leading-relaxed">
          留空则自动读取环境变量与系统代理。填写后 REST 与 WS 都会走该代理。
        </div>
        <div className="flex items-center gap-2">
          <div className="flex-1 min-w-0">
            <Input
              value={input}
              onChange={(e) => setInput(e.target.value)}
              placeholder="http://127.0.0.1:7897"
            />
          </div>
          <Button
            onClick={() => void save()}
            loading={saving}
            disabled={
              !proxy.data ||
              proxy.loading ||
              !isProxyDirty(input, savedProxy !== undefined ? savedProxy : proxy.data.custom) ||
              saving
            }
          >
            保存
          </Button>
        </div>
        {proxy.loading && !proxy.data ? (
          <div className="mt-2">
            <Skeleton className="h-4 w-48" />
          </div>
        ) : proxy.error && !proxy.data ? (
          <div className="mt-2 flex items-center gap-2 text-xs text-ds-down">
            <span>代理设置加载失败：{proxy.error}</span>
            <Button variant="secondary" size="sm" onClick={() => proxy.refresh()}>
              重试
            </Button>
          </div>
        ) : proxy.data ? (
          <div className="text-xs text-ds-text-3 mt-2 flex items-center gap-1.5">
            <span
              className={`inline-block h-1.5 w-1.5 rounded-full shrink-0 ${
                proxy.data.effective ? "bg-ds-up" : "bg-ds-text-3"
              }`}
              aria-hidden="true"
            />
            <span>
              当前生效：
              {proxy.data.effective ? (
                <span className="font-mono num text-ds-text-2">{proxy.data.effective}</span>
              ) : (
                "未使用代理（直连）"
              )}
            </span>
          </div>
        ) : null}
      </div>

      <div className={CARD}>
        <div className="text-base font-semibold text-ds-text-1 mb-1">数据目录</div>
        <div className="text-[13px] text-ds-text-2 mb-3 leading-relaxed">
          标的目录落库保存，搜索不走网络；后台每 6 小时刷新一次。
        </div>
        {catalog.loading && !catalog.data ? (
          <div className="space-y-2 py-1">
            <Skeleton className="h-4 w-full" />
            <Skeleton className="h-4 w-5/6" />
            <Skeleton className="h-4 w-2/3" />
          </div>
        ) : catalog.error && !catalog.data ? (
          <div className="flex items-center gap-2 text-xs text-ds-down">
            <span>目录状态加载失败：{catalog.error}</span>
            <Button variant="secondary" size="sm" onClick={() => catalog.refresh()}>
              重试
            </Button>
          </div>
        ) : catalog.data ? (
          <>
            <div className="text-[13px] text-ds-text-2 leading-relaxed space-y-1.5">
              {catalog.data.venues.map((v) => {
                const dotCls = v.error
                  ? "bg-ds-down"
                  : v.updatedAt == null
                    ? "bg-ds-warn"
                    : "bg-ds-up";
                return (
                  <div key={v.exchangeId} className="flex items-center justify-between gap-2">
                    <span className="inline-flex items-center gap-2 min-w-0">
                      <span
                        className={`inline-block h-1.5 w-1.5 rounded-full shrink-0 ${dotCls}`}
                        aria-hidden="true"
                      />
                      <span className="truncate">{venueName(v.exchangeId)}</span>
                    </span>
                    <span className="num whitespace-nowrap text-xs text-ds-text-3">
                      <span className="font-medium text-ds-text-1">{v.rows}</span> 个标的 ·{" "}
                      {v.error ? (
                        <span className="text-ds-down">刷新失败</span>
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
            <div className="text-xs text-ds-text-3 mt-3 break-all">
              数据目录：<span className="font-mono num">{catalog.data.dataDir}</span>
            </div>
            <Button
              variant="secondary"
              size="sm"
              className="mt-3"
              onClick={() => void openDir(catalog.data!.dataDir)}
            >
              打开目录
            </Button>
          </>
        ) : null}
      </div>

      <div className={CARD}>
        <div className="text-base font-semibold text-ds-text-1 mb-1">日志与关于</div>
        <div className="text-[13px] text-ds-text-2 mb-3 leading-relaxed">
          运行日志按大小轮转保存，遇到问题时把日志发给开发者。
        </div>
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
        ) : catalog.error && !catalog.data ? (
          <div className="flex items-center gap-2 text-xs text-ds-down">
            <span>目录状态加载失败：{catalog.error}</span>
            <Button variant="secondary" size="sm" onClick={() => catalog.refresh()}>
              重试
            </Button>
          </div>
        ) : catalog.data ? (
          <>
            <div className="text-xs text-ds-text-3 break-all">
              日志目录：<span className="font-mono num">{catalog.data.logDir}</span>
            </div>
            <Button
              variant="secondary"
              size="sm"
              className="mt-3"
              onClick={() => void openDir(catalog.data!.logDir)}
            >
              打开日志目录
            </Button>
          </>
        ) : null}
      </div>
    </div>
  );
}
