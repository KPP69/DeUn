import { useShallow } from "zustand/react/shallow";
import { Suspense, lazy, memo, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
const AccountModal = lazy(() => import("../components/AccountModal"));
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
import { fmtFeePair, fmtUsd } from "../lib/format";
import type { AccountView } from "../lib/types";
import { useAccountStore } from "../store/useAccountStore";
import { useAccountUiStore } from "../store/useAccountUiStore";
import { useLiveStore } from "../store/useLiveStore";
import { useShellActions } from "../store/useShellActions";
import { toast } from "../store/useToastStore";
import { useVenueStore } from "../store/useVenueStore";

const STATUS_META: Record<string, [string, "up" | "info" | "down" | "neutral"]> = {
  connecting: ["连接中", "info"],
  connected: ["已连接", "up"],
  error: ["连接异常", "down"],
  disconnected: ["已断开", "neutral"],
};
const HEADERS = ["名称", "交易所", "状态", "权益", "可用", "操作"];
const COL_WIDTHS: (number | string)[] = ["22%", "18%", "14%", "14%", "14%", "18%"];

/**
 * Permutation-invariant portfolio equity summary with `walletKey` deduplication.
 * Shared-wallet accounts merge non-null `availableUsd` / `pnlUsd` regardless of
 * ordering; accounts without `walletKey` fall back to `account:${a.id}`.
 */
export function summarizeAccounts(
  accounts: AccountView[],
  live: Record<string, { status?: string; degraded?: boolean; equityUsd: number; availableUsd: number | null; pnlUsd: number | null; walletKey?: string | null }>,
) {
  const groups = new Map<string, { equity: number; available: number | null; pnl: number | null; degraded: boolean }>();
  for (const a of [...accounts].sort((x, y) => x.id.localeCompare(y.id))) {
    const lv = live[a.id];
    if (!lv || (lv.status != null && lv.status !== "connected")) continue;
    const key = lv.walletKey ? `wallet:${lv.walletKey}` : `account:${a.id}`;
    const prev = groups.get(key);
    if (!prev) {
      groups.set(key, { equity: lv.equityUsd, available: lv.availableUsd, pnl: lv.pnlUsd, degraded: Boolean(lv.degraded) });
    } else {
      if (prev.equity === 0 && lv.equityUsd > 0) prev.equity = lv.equityUsd;
      if (prev.available == null && lv.availableUsd != null) prev.available = lv.availableUsd;
      if (prev.pnl == null && lv.pnlUsd != null) prev.pnl = lv.pnlUsd;
      if (lv.degraded) prev.degraded = true;
    }
  }
  let equity = 0, available = 0, pnl = 0, availableKnown = false, degradedCount = 0;
  for (const g of groups.values()) {
    equity += g.equity;
    if (g.available != null) { available += g.available; availableKnown = true; }
    if (g.pnl != null) pnl += g.pnl;
    if (g.degraded) degradedCount += 1;
  }
  return { equity, available, availableKnown, pnl, count: groups.size, degradedCount };
}

const AccountSummaryStrip = memo(function AccountSummaryStrip({ accounts }: { accounts: AccountView[] }) {
  const s = useLiveStore(useShallow((st) => summarizeAccounts(accounts, st.live)));
  const subText =
    s.degradedCount > 0
      ? `已连接 ${s.count} 个账户（含 ${s.degradedCount} 个降级，按主钱包去重）`
      : `已连接 ${s.count} 个账户（按主钱包去重）`;
  return (
    <div className="grid grid-cols-3 gap-3 mb-4">
      <StatCard title="总权益" value={s.count === 0 ? "—" : fmtUsd(s.equity)} sub={subText} compact />
      <StatCard title="可用权益" value={s.availableKnown ? fmtUsd(s.available) : "—"} sub="各所可用保证金合计" compact />
      <StatCard title="总盈亏" value={s.count === 0 ? "—" : fmtUsd(s.pnl, true)} tone={s.count === 0 ? "default" : s.pnl > 0 ? "profit" : s.pnl < 0 ? "loss" : "default"} sub="未实现盈亏合计" compact />
    </div>
  );
});

const AccountRow = memo(function AccountRow({
  account: a,
  isSyncable,
  venueName,
  rowBusy,
  onConnect,
  onDisconnect,
  onEdit,
  onDelete,
}: {
  account: AccountView;
  isSyncable: boolean;
  venueName: string;
  rowBusy?: "connect" | "disconnect";
  onConnect: (a: AccountView) => void;
  onDisconnect: (a: AccountView) => void;
  onEdit: (a: AccountView) => void;
  onDelete: (a: AccountView) => void;
}) {
  const lv = useLiveStore((s) => s.live[a.id]);
  const connecting = lv?.status === "connecting" || rowBusy === "connect";
  const [statusLabel, statusTone] = lv
    ? lv.status === "connected" && lv.degraded
      ? ["降级", "warn" as const]
      : (STATUS_META[lv.status] ?? [lv.status, "neutral" as const])
    : [isSyncable ? "未连接" : "暂不支持", "neutral" as const];
  const latencyCls = lv?.latencyMs == null ? "" : lv.latencyMs > 400 ? "text-ds-down" : lv.latencyMs >= 150 ? "text-ds-warn" : "text-ds-text-3";

  return (
    <tr
      className={trCls}
      tabIndex={0}
      onKeyDown={(e) => {
        if (e.key === "Enter" && e.target === e.currentTarget) {
          e.preventDefault();
          onEdit(a);
        }
      }}
    >
      <td className={tdClsCompact}>
        <Tooltip content={a.label}><span className="block truncate">{a.label}</span></Tooltip>
        {!a.credentialConfigured && <span className="block text-xs text-ds-warn">未配置凭证</span>}
      </td>
      <td className={`${tdClsCompact} leading-tight`}>
        <span className="block">{venueName}</span>
        <span className="block text-xs text-ds-text-3 num mt-0.5">{fmtFeePair(a.makerFeePct, a.takerFeePct)}</span>
      </td>
      <td className={tdClsCompact}>
        <div className="inline-flex items-center justify-start gap-1.5 whitespace-nowrap">
          <Badge tone={statusTone}>{statusLabel}</Badge>
          {lv?.status === "connected" && lv.latencyMs !== null && (
            <span className={`text-xs num ${latencyCls}`}>{lv.latencyMs}ms</span>
          )}
        </div>
      </td>
      <td className={`${tdClsCompact} num`}>{lv && lv.status !== "connecting" ? fmtUsd(lv.equityUsd) : <span className="text-ds-text-3">—</span>}</td>
      <td className={`${tdClsCompact} num`}>{lv && lv.status !== "connecting" && lv.availableUsd != null ? fmtUsd(lv.availableUsd) : <span className="text-ds-text-3">—</span>}</td>
      <td className="text-left px-2.5 py-2 text-[13px] text-ds-text-1 whitespace-nowrap">
        <div className="flex items-center justify-start gap-1">
          {connecting ? (
            <Button variant="secondary" size="sm" loading disabled>连接中</Button>
          ) : lv && (lv.status === "connected" || lv.status === "error" || lv.status === "connecting") ? (
            <Button variant="secondary" size="sm" loading={rowBusy === "disconnect"} disabled={Boolean(rowBusy)} onClick={() => onDisconnect(a)}>断开</Button>
          ) : isSyncable && a.credentialConfigured ? (
            <Button variant="secondary" size="sm" disabled={Boolean(rowBusy)} onClick={() => onConnect(a)}>连接</Button>
          ) : null}
          <Button variant="ghost" size="sm" disabled={Boolean(rowBusy)} onClick={() => onEdit(a)}>编辑</Button>
          <Button variant="ghost-danger" size="sm" disabled={Boolean(rowBusy)} onClick={() => onDelete(a)}>删除</Button>
        </div>
      </td>
    </tr>
  );
});

export default function AccountPage() {
  const { accounts, loading, listError, busyById, fetchAll, remove, connect, disconnect } = useAccountStore(
    useShallow((s) => ({
      accounts: s.accounts, loading: s.loading, listError: s.listError, busyById: s.busyById,
      fetchAll: s.fetchAll, remove: s.remove, connect: s.connect, disconnect: s.disconnect,
    })),
  );
  const { schemas } = useVenueSchemas();
  const names = useVenueStore((s) => s.names);
  const venueName = (id: string) => names[id] ?? id;
  const syncable = useMemo(() => new Set((schemas ?? []).map((s) => s.id)), [schemas]);

  const { modalOpen, editing, openAdd, openEdit, close: closeModal } = useAccountUiStore(
    useShallow((s) => ({ modalOpen: s.modalOpen, editing: s.editing, openAdd: s.openAdd, openEdit: s.openEdit, close: s.close })),
  );
  const [pendingDelete, setPendingDelete] = useState<AccountView | null>(null);
  const [refreshing, setRefreshing] = useState(false);

  const onRefreshRef = useRef(async () => {
    setRefreshing(true);
    try { await fetchAll(); } finally { setRefreshing(false); }
  });
  onRefreshRef.current = async () => {
    setRefreshing(true);
    try { await fetchAll(); } finally { setRefreshing(false); }
  };

  const register = useShellActions((s) => s.register);
  const unregister = useShellActions((s) => s.unregister);
  useLayoutEffect(() => {
    register("account", {
      left: (
        <>
          <Button onClick={openAdd}>添加账户</Button>
          <RefreshButton onClick={() => void onRefreshRef.current()} loading={refreshing} />
        </>
      ),
    });
    return () => unregister("account");
  }, [register, unregister, openAdd, refreshing]);

  useEffect(() => { void fetchAll(); }, [fetchAll]);
  useEffect(() => { if (listError) toast.error(listError); }, [listError]);

  const onConnect = useCallback((a: AccountView) => { void connect(a.id); }, [connect]);
  const onDisconnect = useCallback((a: AccountView) => { void disconnect(a.id); }, [disconnect]);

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
        <AccountSummaryStrip accounts={accounts} />
        <DataTable headers={HEADERS} minWidth={900} colWidths={COL_WIDTHS}>
          {accounts.map((a) => (
            <AccountRow
              key={a.id}
              account={a}
              isSyncable={syncable.has(a.exchangeId)}
              venueName={venueName(a.exchangeId)}
              rowBusy={busyById[a.id]}
              onConnect={onConnect}
              onDisconnect={onDisconnect}
              onEdit={openEdit}
              onDelete={setPendingDelete}
            />
          ))}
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
            if (pendingDelete && (await remove(pendingDelete.id))) setPendingDelete(null);
          }}
        />
      </div>
    );

  return (
    <>
      {body}
      {modalOpen && (
        <Suspense fallback={null}>
          <AccountModal open={modalOpen} editing={editing} onClose={closeModal} />
        </Suspense>
      )}
    </>
  );
}
