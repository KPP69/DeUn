import React, { useEffect, useLayoutEffect, useMemo, useState } from "react";
import AccountModal from "../components/AccountModal";
import PageState from "../components/PageState";
import {
  Badge,
  Button,
  ConfirmDialog,
  DataTable,
  RefreshButton,
  StatCard,
  TableSkeleton,
  Tooltip,
  tdClsCompact,
  trCls,
} from "../components/ui";
import { useVenueSchemas } from "../hooks/useVenueSchemas";
import { fmtUsd } from "../lib/format";
import type { AccountView } from "../lib/types";
import { useAccountStore } from "../store/useAccountStore";
import { useAccountUiStore } from "../store/useAccountUiStore";
import { useLiveStore } from "../store/useLiveStore";
import { useShellActions } from "../store/useShellActions";
import { pushConsoleLog } from "../store/useConsoleStore";
import { useVenueStore } from "../store/useVenueStore";

const STATUS_LABEL: Record<string, string> = {
  connecting: "连接中",
  connected: "已连接",
  error: "连接异常",
  disconnected: "已断开",
};

const STATUS_TONE: Record<string, "up" | "info" | "down" | "neutral"> = {
  connecting: "info",
  connected: "up",
  error: "down",
  disconnected: "neutral",
};

const HEADERS = ["名称", "交易所", "状态", "权益", "可用", "操作"];
const COL_WIDTHS = ["16%", "18%", "18%", "14%", "14%", "20%"];

/**
 * Permutation-invariant portfolio equity summary with `walletKey` deduplication.
 * Shared-wallet accounts merge non-null `availableUsd` / `pnlUsd` regardless of
 * ordering; accounts without `walletKey` fall back to `account:${a.id}`.
 */
export function summarizeAccounts(
  accounts: AccountView[],
  live: Record<string, { equityUsd: number; availableUsd: number | null; pnlUsd: number | null; walletKey?: string | null }>,
) {
  const ordered = [...accounts].sort((a, b) => a.id.localeCompare(b.id));
  const groups = new Map<
    string,
    { equity: number; available: number | null; pnl: number | null }
  >();
  for (const a of ordered) {
    const lv = live[a.id];
    if (!lv) continue;
    const key = lv.walletKey ? `wallet:${lv.walletKey}` : `account:${a.id}`;
    const prev = groups.get(key);
    if (!prev) {
      groups.set(key, {
        equity: lv.equityUsd,
        available: lv.availableUsd,
        pnl: lv.pnlUsd,
      });
    } else {
      if (prev.equity === 0 && lv.equityUsd > 0) {
        prev.equity = lv.equityUsd;
      }
      if (prev.available == null && lv.availableUsd != null) {
        prev.available = lv.availableUsd;
      }
      if (prev.pnl == null && lv.pnlUsd != null) {
        prev.pnl = lv.pnlUsd;
      }
    }
  }
  let equity = 0;
  let available = 0;
  let availableKnown = false;
  let pnl = 0;
  for (const g of groups.values()) {
    equity += g.equity;
    if (g.available != null) {
      available += g.available;
      availableKnown = true;
    }
    if (g.pnl != null) pnl += g.pnl;
  }
  return { equity, available, availableKnown, pnl, count: groups.size };
}

export default function AccountPage() {
  const accounts = useAccountStore((s) => s.accounts);
  const loading = useAccountStore((s) => s.loading);
  const listError = useAccountStore((s) => s.listError);
  const fetchAll = useAccountStore((s) => s.fetchAll);
  const remove = useAccountStore((s) => s.remove);
  const connect = useAccountStore((s) => s.connect);
  const disconnect = useAccountStore((s) => s.disconnect);
  const live = useLiveStore((s) => s.live);
  const { schemas } = useVenueSchemas();
  const names = useVenueStore((s) => s.names);
  const venueName = (id: string) => names[id] ?? id;
  const syncable = useMemo(() => new Set((schemas ?? []).map((s) => s.id)), [schemas]);

  const modalOpen = useAccountUiStore((s) => s.modalOpen);
  const editing = useAccountUiStore((s) => s.editing);
  const openAdd = useAccountUiStore((s) => s.openAdd);
  const openEdit = useAccountUiStore((s) => s.openEdit);
  const closeModal = useAccountUiStore((s) => s.close);
  const [pendingDelete, setPendingDelete] = useState<AccountView | null>(null);
  const [busyById, setBusyById] = useState<Record<string, "connect" | "disconnect">>({});
  const [refreshing, setRefreshing] = useState(false);

  const onRefresh = async () => {
    setRefreshing(true);
    try {
      await fetchAll();
    } finally {
      setRefreshing(false);
    }
  };

  const register = useShellActions((s) => s.register);
  const unregister = useShellActions((s) => s.unregister);
  useLayoutEffect(() => {
    register("account", {
      left: (
        <>
          <Button onClick={openAdd}>添加账户</Button>
          <RefreshButton onClick={() => void onRefresh()} loading={refreshing} />
        </>
      ),
    });
    return () => unregister("account");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [register, unregister, openAdd, refreshing]);

  const summary = useMemo(() => summarizeAccounts(accounts, live), [accounts, live]);

  useEffect(() => {
    void fetchAll();
  }, [fetchAll]);

  useEffect(() => {
    if (listError) pushConsoleLog("error", "账户", listError);
  }, [listError]);

  const onConnect = async (a: AccountView) => {
    if (busyById[a.id]) return;
    setBusyById((m) => ({ ...m, [a.id]: "connect" }));
    try {
      await connect(a.id);
    } finally {
      setBusyById((m) => {
        const next = { ...m };
        delete next[a.id];
        return next;
      });
    }
  };

  const onDisconnect = async (a: AccountView) => {
    if (busyById[a.id]) return;
    setBusyById((m) => ({ ...m, [a.id]: "disconnect" }));
    try {
      await disconnect(a.id);
    } finally {
      setBusyById((m) => {
        const next = { ...m };
        delete next[a.id];
        return next;
      });
    }
  };

  const body =
    loading && accounts.length === 0 ? (
      <TableSkeleton rows={5} cols={HEADERS.length} colWidths={COL_WIDTHS} />
    ) : listError && accounts.length === 0 ? (
      <PageState error={`账户列表加载失败：${listError}`} onRetry={() => void fetchAll()} />
    ) : accounts.length === 0 ? (
      <PageState empty>
        <div>
          <div className="text-[13px] font-semibold text-ds-text-1">暂无账户</div>
          <div className="mt-1">点击上方「添加账户」添加第一个账户，凭证只加密保存在本机。</div>
        </div>
      </PageState>
    ) : (
      <div>
        <div className="grid grid-cols-3 gap-3 mb-4">
          <StatCard
            title="总权益"
            value={fmtUsd(summary.equity)}
            sub={`已连接 ${summary.count} 个账户（按主钱包去重）`}
            compact
          />
          <StatCard
            title="可用权益"
            value={summary.availableKnown ? fmtUsd(summary.available) : "—"}
            sub="各所可用保证金合计"
            compact
          />
          <StatCard
            title="总盈亏"
            value={fmtUsd(summary.pnl, true)}
            tone={summary.pnl > 0 ? "profit" : summary.pnl < 0 ? "loss" : "default"}
            sub="未实现盈亏合计"
            compact
          />
        </div>
        <DataTable
          headers={HEADERS}
          minWidth={720}
          colWidths={COL_WIDTHS}
        >
          {accounts.map((a) => {
            const lv = live[a.id];
            const isSyncable = syncable.has(a.exchangeId);
            const rowBusy = busyById[a.id];
            const connecting = lv?.status === "connecting" || rowBusy === "connect";
            const disconnecting = rowBusy === "disconnect";
            return (
              <tr
                key={a.id}
                className={trCls}
                tabIndex={0}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && e.target === e.currentTarget) {
                    e.preventDefault();
                    openEdit(a);
                  }
                }}
              >
                <td className={tdClsCompact}>
                  <Tooltip content={a.label}>
                    <span className="block truncate">{a.label}</span>
                  </Tooltip>
                  {!a.credentialConfigured && (
                    <span className="block text-xs text-ds-warn">未配置凭证</span>
                  )}
                </td>
                <td className={`${tdClsCompact} leading-tight`}>
                  <span className="block">{venueName(a.exchangeId)}</span>
                  <span className="block text-xs text-ds-text-3 num mt-0.5">
                    M {a.makerFeePct ?? 0}% / T {a.takerFeePct ?? 0}%
                  </span>
                </td>
                <td className={tdClsCompact}>
                  <div className="inline-flex items-center justify-start gap-1.5 whitespace-nowrap">
                    {lv ? (
                      <Badge tone={STATUS_TONE[lv.status] ?? "neutral"}>
                        {STATUS_LABEL[lv.status] ?? lv.status}
                      </Badge>
                    ) : (
                      <Badge tone="neutral">{isSyncable ? "未连接" : "暂不支持"}</Badge>
                    )}
                    {lv && lv.status === "connected" && lv.latencyMs !== null && (
                      <span
                        className={`text-xs num ${
                          lv.latencyMs > 400
                            ? "text-ds-down"
                            : lv.latencyMs >= 150
                              ? "text-ds-warn"
                              : "text-ds-text-3"
                        }`}
                      >
                        {lv.latencyMs}ms
                      </span>
                    )}
                  </div>
                </td>
                <td className={`${tdClsCompact} num`}>
                  {lv ? fmtUsd(lv.equityUsd) : <span className="text-ds-text-3">—</span>}
                </td>
                <td className={`${tdClsCompact} num`}>
                  {lv && lv.availableUsd != null ? (
                    fmtUsd(lv.availableUsd)
                  ) : (
                    <span className="text-ds-text-3">—</span>
                  )}
                </td>
                <td className="text-left px-2.5 py-2 text-[13px] text-ds-text-1 whitespace-nowrap">
                  <div className="flex items-center justify-start gap-1">
                    {connecting ? (
                      <Button variant="secondary" size="sm" loading disabled>
                        连接中
                      </Button>
                    ) : lv && (lv.status === "connected" || lv.status === "error" || lv.status === "connecting") ? (
                      <Button
                        variant="ghost"
                        size="sm"
                        loading={disconnecting}
                        disabled={Boolean(rowBusy)}
                        onClick={() => void onDisconnect(a)}
                      >
                        断开
                      </Button>
                    ) : isSyncable && a.credentialConfigured ? (
                      <Button
                        variant="secondary"
                        size="sm"
                        disabled={Boolean(rowBusy)}
                        onClick={() => void onConnect(a)}
                      >
                        连接
                      </Button>
                    ) : null}
                    <Button
                      variant="ghost"
                      size="sm"
                      disabled={Boolean(rowBusy)}
                      onClick={() => openEdit(a)}
                    >
                      编辑
                    </Button>
                    <Button
                      variant="ghost-danger"
                      size="sm"
                      className="!text-ds-text-3 hover:!text-ds-down"
                      disabled={Boolean(rowBusy)}
                      onClick={() => setPendingDelete(a)}
                    >
                      删除
                    </Button>
                  </div>
                </td>
              </tr>
            );
          })}
        </DataTable>

        <ConfirmDialog
          open={pendingDelete !== null}
          title="确认删除账户"
          message={
            pendingDelete && (
              <>
                确定要删除账户「{pendingDelete.label}」（{venueName(pendingDelete.exchangeId)}）吗？
                该账户保存在本机 Vault 中的凭证将一并删除，此操作不可恢复。
              </>
            )
          }
          onCancel={() => setPendingDelete(null)}
          onConfirm={async () => {
            if (!pendingDelete) return;
            await disconnect(pendingDelete.id);
            const ok = await remove(pendingDelete.id);
            if (ok) setPendingDelete(null);
          }}
        />
      </div>
    );

  return (
    <>
      {body}
      <AccountModal open={modalOpen} editing={editing} onClose={closeModal} />
    </>
  );
}
