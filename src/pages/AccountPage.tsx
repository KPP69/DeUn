import { useShallow } from "zustand/react/shallow";
import { Suspense, lazy, memo, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
const AccountModal = lazy(() => import("../components/AccountModal"));
import PageState from "../components/PageState";
import StalePollBanner from "../components/ui/StalePollBanner";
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
import { displaySymbol } from "../lib/symbol";
import { dedupeLivePositions } from "../lib/positions";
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
const COL_WIDTHS: (number | string)[] = ["20%", "18%", "14%", "14%", "14%", "20%"];

/**
 * Permutation-invariant portfolio equity summary with `walletKey` deduplication.
 * Shared-wallet accounts merge non-null `availableUsd` / `pnlUsd` regardless of
 * ordering; accounts without `walletKey` fall back to `account:${a.id}`.
 */
type LiveSummaryInput = {
  status?: string;
  degraded?: boolean;
  equityUsd: number;
  availableUsd: number | null;
  pnlUsd: number | null;
  walletKey?: string | null;
  currency?: string;
  positions?: ReadonlyArray<{ symbol: string; side: string; qty: number; markPrice: number }>;
};

export function summarizeAccounts(
  accounts: AccountView[],
  live: Record<string, LiveSummaryInput>,
  opts: {
    schemas?: readonly Pick<import("../lib/types").VenueSchema, "id" | "symbolPrefix">[] | null;
    pairs?: readonly import("../lib/types").StrategyPairView[] | null;
  } = {},
) {
  const groups = new Map<
    string,
    {
      equity: number;
      available: number | null;
      pnl: number | null;
      degraded: boolean;
      currency: string;
      positions: ReadonlyArray<{ symbol: string; side: string; qty: number; markPrice: number }>;
    }
  >();
  let connectingCount = 0;
  let grossExposureUsd = 0;
  let positionCount = 0;
  const sidesBySymbol = new Map<string, { long: boolean; short: boolean }>();

  for (const a of [...accounts].sort((x, y) => x.id.localeCompare(y.id))) {
    const lv = live[a.id];
    if (!lv) continue;
    if (lv.status === "connecting") {
      connectingCount += 1;
      continue;
    }
    if (lv.status != null && lv.status !== "connected") continue;

    const eq = Number.isFinite(lv.equityUsd) ? lv.equityUsd : 0;
    const avail = lv.availableUsd != null && Number.isFinite(lv.availableUsd) ? lv.availableUsd : null;
    const pnlVal = lv.pnlUsd != null && Number.isFinite(lv.pnlUsd) ? lv.pnlUsd : null;
    const pos = (lv.positions ?? []).filter(
      (p) => Number.isFinite(p.qty) && Math.abs(p.qty) > 0,
    );
    const normalizedWallet = (lv.walletKey ?? "").trim().toLowerCase();
    const key = normalizedWallet ? `wallet:${normalizedWallet}` : `account:${a.id}`;
    const cur = (lv.currency ?? "USD").trim().toUpperCase() || "USD";
    const prev = groups.get(key);
    if (!prev) {
      groups.set(key, {
        equity: eq,
        available: avail,
        pnl: pnlVal,
        degraded: Boolean(lv.degraded),
        currency: cur,
        positions: [...pos],
      });
    } else {
      if (prev.equity === 0 && eq !== 0) prev.equity = eq;
      if (prev.available == null && avail != null) prev.available = avail;
      if (prev.pnl == null && pnlVal != null) prev.pnl = pnlVal;
      if (lv.degraded) prev.degraded = true;
      if (prev.currency === "USD" && cur !== "USD") prev.currency = cur;
      if (pos.length > 0) {
        const seen = new Set(
          prev.positions.map((p) => `${p.symbol.trim().toUpperCase()}:${p.side}`),
        );
        const merged = [...prev.positions];
        for (const p of pos) {
          const pk = `${p.symbol.trim().toUpperCase()}:${p.side}`;
          if (!seen.has(pk)) {
            seen.add(pk);
            merged.push(p);
          }
        }
        prev.positions = merged;
      }
    }
  }

  let equity = 0, available = 0, pnl = 0, availableKnown = false, degradedCount = 0;
  const byCurrency = new Map<string, number>();
  for (const g of groups.values()) {
    equity += g.equity;
    if (g.available != null) {
      available += g.available;
      availableKnown = true;
      byCurrency.set(g.currency, (byCurrency.get(g.currency) ?? 0) + g.available);
    }
    if (g.pnl != null) pnl += g.pnl;
    if (g.degraded) degradedCount += 1;
  }

  // Deduplicate live positions using the exact same shared-wallet ownership
  // priority as PositionTable (`VenueSchema.symbolPrefix` > active lease > id).
  const connectedLive: Record<string, import("../lib/types").AccountLive> = {};
  for (const a of accounts) {
    const lv = live[a.id];
    if (!lv) continue;
    if (lv.status === "connecting") continue;
    if (lv.status != null && lv.status !== "connected") continue;
    connectedLive[a.id] = {
      accountId: a.id,
      adapterId: a.exchangeId,
      walletKey: lv.walletKey ?? null,
      status: "connected",
      latencyMs: null,
      equityUsd: lv.equityUsd,
      availableUsd: lv.availableUsd ?? null,
      pnlUsd: lv.pnlUsd ?? null,
      currency: lv.currency ?? "USD",
      positions: (lv.positions ?? []).map((p) => ({
        symbol: p.symbol,
        side: p.side as "long" | "short",
        qty: p.qty,
        entryPrice: 0,
        markPrice: p.markPrice,
        unrealizedPnl: 0,
      })),
      source: "rest",
      degraded: Boolean(lv.degraded),
      error: null,
      ts: 0,
    };
  }
  const dedupedPositions = dedupeLivePositions(connectedLive, {
    accounts,
    schemas: opts.schemas,
    pairs: opts.pairs,
  });
  for (const p of dedupedPositions) {
    if (!Number.isFinite(p.qty) || Math.abs(p.qty) <= 0) continue;
    positionCount += 1;
    const notional = Math.abs(p.qty * (Number.isFinite(p.markPrice) ? p.markPrice : 0));
    if (Number.isFinite(notional)) grossExposureUsd += notional;
    const symKey = displaySymbol(p.symbol).trim().toUpperCase();
    if (symKey) {
      const entry = sidesBySymbol.get(symKey) ?? { long: false, short: false };
      if (p.side === "long") entry.long = true;
      else if (p.side === "short") entry.short = true;
      sidesBySymbol.set(symKey, entry);
    }
  }

  let hedgedGroupCount = 0;
  for (const sides of sidesBySymbol.values()) {
    if (sides.long && sides.short) hedgedGroupCount += 1;
  }

  const currencyBreakdown = [...byCurrency.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([currency, amount]) => ({ currency, amount }));

  return {
    equity,
    available,
    availableKnown,
    pnl,
    count: groups.size,
    degradedCount,
    connectingCount,
    grossExposureUsd,
    positionCount,
    hedgedGroupCount,
    currencyBreakdown,
  };
}

export const AccountSummaryStrip = memo(function AccountSummaryStrip({ accounts }: { accounts: AccountView[] }) {
  const live = useLiveStore((st) => st.live);
  const { schemas } = useVenueSchemas();
  const s = useMemo(() => summarizeAccounts(accounts, live, { schemas }), [accounts, live, schemas]);
  const syncingOnly = s.count === 0 && s.connectingCount > 0;
  const notes: string[] = [];
  if (s.degradedCount > 0) notes.push(`含 ${s.degradedCount} 降级`);
  if (s.connectingCount > 0) notes.push(`${s.connectingCount} 同步中`);
  const equitySub = syncingOnly
    ? `${s.connectingCount} 个账户正在同步初始数据`
    : s.count === 0
      ? "暂未连接账户"
      : notes.length > 0
        ? `已连接 ${s.count} 个账户（${notes.join("，")}，按主钱包去重）`
        : `已连接 ${s.count} 个账户（按主钱包去重）`;

  const availPct = s.availableKnown && s.equity > 0
    ? Math.min(100, Math.max(0, (s.available / s.equity) * 100))
    : null;
  const hasMultiCurrency = s.currencyBreakdown.length > 1;
  const availSub = syncingOnly
    ? "等待各所首次快照"
    : availPct != null
      ? `占总权益 ${availPct.toFixed(0)}%${hasMultiCurrency ? " · 悬停看币种明细" : ""}`
      : "各所可用保证金合计";
  const availTooltip = hasMultiCurrency ? (
    <div className="space-y-0.5 text-xs">
      <div className="text-ds-text-3 mb-1">可用保证金币种明细（按主钱包去重）</div>
      {s.currencyBreakdown.map((c) => (
        <div key={c.currency} className="flex items-center justify-between gap-4 num">
          <span className="text-ds-text-2">{c.currency}</span>
          <span className="text-ds-text-1 font-medium">{fmtUsd(c.amount)}</span>
        </div>
      ))}
    </div>
  ) : undefined;

  const exposureSub = syncingOnly
    ? "同步持仓中"
    : s.count === 0
      ? "连接账户后显示在仓规模"
      : s.positionCount === 0
        ? "当前空仓"
        : `${s.positionCount} 条持仓腿${s.hedgedGroupCount > 0 ? ` · ${s.hedgedGroupCount} 组对冲` : ""}`;

  return (
    <div className="grid grid-cols-3 gap-3 mb-4">
      <StatCard
        title="总权益"
        value={syncingOnly ? "同步中…" : s.count === 0 ? "—" : fmtUsd(s.equity)}
        sub={equitySub}
        compact
      />
      <StatCard
        title="可用保证金"
        value={syncingOnly ? "同步中…" : s.availableKnown ? fmtUsd(s.available) : "—"}
        sub={availSub}
        tooltip={availTooltip}
        compact
      />
      <StatCard
        title="在仓规模"
        value={syncingOnly ? "同步中…" : s.count === 0 ? "—" : fmtUsd(s.grossExposureUsd)}
        sub={exposureSub}
        compact
      />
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
          {lv?.error || (lv?.status === "connected" && lv.degraded) ? (
            <Tooltip content={lv.error || "连接已降级，部分实时流正在重连"}>
              <span className="inline-flex"><Badge tone={statusTone}>{statusLabel}</Badge></span>
            </Tooltip>
          ) : (
            <Badge tone={statusTone}>{statusLabel}</Badge>
          )}
          {lv?.status === "connected" && lv.latencyMs !== null && (
            <span className={`text-xs num ${latencyCls}`}>{lv.latencyMs}ms</span>
          )}
        </div>
      </td>
      <td className={`${tdClsCompact} num`}>{lv && lv.status === "connected" ? fmtUsd(lv.equityUsd) : <span className="text-ds-text-3">—</span>}</td>
      <td className={`${tdClsCompact} num`}>{lv && lv.status === "connected" && lv.availableUsd != null ? fmtUsd(lv.availableUsd) : <span className="text-ds-text-3">—</span>}</td>
      <td className="text-left px-2.5 py-2 text-[13px] text-ds-text-1 whitespace-nowrap">
        <div className="flex items-center justify-start gap-1">
          {connecting ? (
            <Button variant="secondary" size="sm" loading disabled>连接中</Button>
          ) : lv && (lv.status === "connected" || lv.status === "error") ? (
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
  const refreshingRef = useRef(false);

  const onRefreshRef = useRef(async () => {});
  onRefreshRef.current = async () => {
    if (refreshingRef.current) return;
    refreshingRef.current = true;
    setRefreshing(true);
    try { await fetchAll(); } finally {
      refreshingRef.current = false;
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
        {listError && <StalePollBanner error={listError} onRetry={() => void fetchAll()} />}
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
