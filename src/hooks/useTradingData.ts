import { dedupeLivePositions } from "../lib/positions";
import { displaySymbol } from "../lib/symbol";
import { fmtPrice, fmtQty } from "../lib/format";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useInvoke } from "./useInvoke";
import { useVenueSchemas } from "./useVenueSchemas";
import { api } from "../lib/tauri";
import type {
  AccountLive,
  AccountView,
  OrderBook,
  OrderInfo,
  StrategyPairView,
  StrategyRecord,
  StrategyView,
  TodayTradingSummary,
  TradeInfo,
} from "../lib/types";
import { useAccountStore } from "../store/useAccountStore";
import { useStrategyStore } from "../store/useStrategyStore";
import {
  isTerminalOrderStatus,
  sameOrder,
  shouldAcceptOrderUpdate,
  useLiveStore,
} from "../store/useLiveStore";
import { useConsoleStore } from "../store/useConsoleStore";
import { toast } from "../store/useToastStore";
import { useVenueStore } from "../store/useVenueStore";

const ACTIVE_STATUSES = new Set(["pending", "submitted", "open", "partially_filled", "unresolved"]);
export const isActiveOrderStatus = (st: string) => ACTIVE_STATUSES.has(st);

export const orderMapKey = (accountId: string, id: string): string => `${accountId}:${id}`;

function lookupOrderMap<T>(
  map: ReadonlyMap<string, T>,
  o: Pick<OrderInfo, "accountId" | "clientOrderId" | "orderId">,
): T | undefined {
  if (o.clientOrderId) {
    const byClient = map.get(orderMapKey(o.accountId, o.clientOrderId));
    if (byClient !== undefined) return byClient;
  }
  return o.orderId ? map.get(orderMapKey(o.accountId, o.orderId)) : undefined;
}

const ORDER_EQ_KEYS = [
  "orderId", "clientOrderId", "status", "price", "quantity", "filledQuantity",
  "remainingQuantity", "averageFillPrice", "triggerPx", "tpsl", "reduceOnly",
  "isPositionTpsl", "error", "origin", "updatedAt",
] as const;

const orderFieldsEqual = (a: OrderInfo, b: OrderInfo): boolean => ORDER_EQ_KEYS.every((k) => a[k] === b[k]);

function withSetMember(prev: Set<string>, key: string, add: boolean): Set<string> {
  if (prev.has(key) === add) return prev;
  const next = new Set(prev);
  if (add) next.add(key);
  else next.delete(key);
  return next;
}

function pruneWsCaches(
  wsTerminalAt: Map<string, number>,
  wsLatestByKey: Map<string, OrderInfo>,
  wsSeenAt: Map<string, number>,
  cutoff: number,
) {
  for (const map of [wsTerminalAt, wsSeenAt]) {
    for (const [k, ts] of map) if (ts < cutoff) map.delete(k);
  }
  for (const [k, o] of wsLatestByKey) {
    if (Math.max(wsSeenAt.get(k) ?? 0, o.updatedAt) < cutoff) {
      wsLatestByKey.delete(k);
      wsSeenAt.delete(k);
    }
  }
}

/**
 * Fetch open orders per account in isolation so one account's HTTP 429 or
 * transient failure never discards fresh open orders for healthy accounts.
 */
export async function fetchOpenOrdersSafe(
  ids: readonly string[],
  fetcher: (id: string) => Promise<OrderInfo[]> = (id) => api.listOpenOrders(id),
): Promise<{ open: OrderInfo[]; failedAccountIds: Set<string>; failedErrors: Map<string, string> }> {
  const failedAccountIds = new Set<string>();
  const failedErrors = new Map<string, string>();
  const perAccount = await Promise.all(
    ids.map((id) =>
      fetcher(id).catch((err) => {
        failedAccountIds.add(id);
        const msg = typeof err === "string" ? err : err instanceof Error ? err.message : "未知错误";
        failedErrors.set(id, msg);
        return null;
      }),
    ),
  );
  return { open: perAccount.flatMap((list) => list ?? []), failedAccountIds, failedErrors };
}

/**
 * Pure merge of a 10s REST `openOrders` snapshot against live WS `order://update`
 * state so stale in-flight REST responses never resurrect terminal orders or
 * overwrite newer WS open-order updates.
 */
export function mergeRestOpenOrders(
  prev: OrderInfo[],
  restOpen: OrderInfo[],
  wsTerminalAt: ReadonlyMap<string, number>,
  wsLatestByKey: ReadonlyMap<string, OrderInfo>,
  pollStartedAt: number,
  failedAccountIds?: ReadonlySet<string>,
  wsSeenAt?: ReadonlyMap<string, number>,
): OrderInfo[] {
  const merged: OrderInfo[] = [];
  const isWsTerminalNewer = (o: OrderInfo, ws?: OrderInfo) =>
    Boolean(ws && isTerminalOrderStatus(ws.status) && ws.updatedAt >= o.updatedAt);

  for (const restOrder of restOpen) {
    const terminalTs = lookupOrderMap(wsTerminalAt, restOrder);
    const wsOrder = lookupOrderMap(wsLatestByKey, restOrder);
    if (
      (terminalTs !== undefined && (terminalTs >= pollStartedAt || (restOrder.updatedAt > 0 && terminalTs >= restOrder.updatedAt))) ||
      isWsTerminalNewer(restOrder, wsOrder)
    ) continue;

    let best = restOrder;
    if (wsOrder && isActiveOrderStatus(wsOrder.status) && wsOrder.updatedAt > best.updatedAt) best = wsOrder;
    const prevOrder = prev.find((p) => sameOrder(p, restOrder));
    if (prevOrder && isActiveOrderStatus(prevOrder.status) && prevOrder.updatedAt > best.updatedAt) best = prevOrder;
    merged.push(best);
  }

  for (const prevOrder of prev) {
    if (!isActiveOrderStatus(prevOrder.status) || merged.some((m) => sameOrder(m, prevOrder))) continue;
    const terminalTs = lookupOrderMap(wsTerminalAt, prevOrder);
    if (terminalTs !== undefined && terminalTs >= pollStartedAt) continue;
    const wsOrder = lookupOrderMap(wsLatestByKey, prevOrder);
    if (isWsTerminalNewer(prevOrder, wsOrder)) continue;
    const newerWs = wsOrder && isActiveOrderStatus(wsOrder.status) && wsOrder.updatedAt > prevOrder.updatedAt ? wsOrder : prevOrder;
    if (failedAccountIds?.has(prevOrder.accountId)) {
      merged.push(newerWs);
      continue;
    }
    const seenAt = wsSeenAt ? lookupOrderMap(wsSeenAt, prevOrder) : wsOrder?.updatedAt;
    if (wsOrder && isActiveOrderStatus(wsOrder.status) && seenAt !== undefined && seenAt >= pollStartedAt) {
      merged.unshift(newerWs);
    }
  }
  return merged;
}

function mergeRestRecords(
  prev: OrderInfo[],
  restRecords: OrderInfo[],
  wsLatestByKey: ReadonlyMap<string, OrderInfo>,
  wsSeenAt: ReadonlyMap<string, number>,
  pollStartedAt: number,
): OrderInfo[] {
  const merged = restRecords.map((r) => {
    const ws = lookupOrderMap(wsLatestByKey, r);
    return ws && !shouldAcceptOrderUpdate(ws, r) ? ws : r;
  });
  for (const p of prev) {
    const ws = lookupOrderMap(wsLatestByKey, p);
    const seenAt = ws ? lookupOrderMap(wsSeenAt, ws) : undefined;
    if (ws && seenAt !== undefined && seenAt >= pollStartedAt && !merged.some((m) => sameOrder(m, ws))) {
      merged.unshift(ws);
    }
  }
  return merged;
}

/**
 * Pure dual-key (`clientOrderId` OR `orderId`) order reducer with
 * terminal-status and `updatedAt` monotonicity.
 */
export function applyOrderUpdates(
  prevRecords: OrderInfo[],
  prevOpenOrders: OrderInfo[],
  batch: OrderInfo[],
): { records: OrderInfo[]; openOrders: OrderInfo[] } {
  let records = prevRecords;
  let openOrders = prevOpenOrders;
  for (const o of batch) {
    const recIdx = records.findIndex((x) => sameOrder(x, o));
    const openIdx = openOrders.findIndex((x) => sameOrder(x, o));
    const existing = recIdx >= 0 ? records[recIdx] : openIdx >= 0 ? openOrders[openIdx] : undefined;
    if (!shouldAcceptOrderUpdate(existing, o)) continue;
    if (recIdx >= 0) {
      if (records === prevRecords) records = [...prevRecords];
      records[recIdx] = o;
    } else {
      records = [o, ...records];
    }
    const filtered = openOrders.filter((x) => !sameOrder(x, o));
    openOrders = isActiveOrderStatus(o.status) ? [o, ...filtered] : filtered;
  }
  if (records.length > 200) {
    records = records.slice(0, 200);
  }
  return { records, openOrders };
}

export type PositionRow = {
  accountId: string;
  adapterId: string;
  symbol: string;
  side: string;
  qty: number;
  entryPrice: number;
  markPrice: number;
  unrealizedPnl: number;
  currency: string;
};

/** The close confirmation's frozen snapshot (price included). */
export type CloseTarget = {
  accountId: string;
  adapterId: string;
  symbol: string;
  side: string;
  qty: number;
  price: number;
};

export const STATUS_LABEL: Record<string, string> = {
  pending: "待发送",
  submitted: "已发送",
  open: "挂单中",
  partially_filled: "部分成交",
  filled: "已成交",
  rejected: "已拒绝",
  canceled: "已撤销",
  expired: "已过期",
  failed: "失败",
  unresolved: "未确认",
};

const ORIGIN_PREFIX_LABELS: [string, string][] = [
  ["strategy:", "策略"],
  ["protect:", "保护"],
  ["rescue:", "救援"],
];

export function originLabel(origin: string): string {
  if (origin === "manual") return "手动";
  if (origin === "external") return "外部";
  for (const [prefix, label] of ORIGIN_PREFIX_LABELS) {
    if (origin.startsWith(prefix)) return `${label} ${origin.slice(prefix.length, prefix.length + 8)}`;
  }
  return origin;
}

const STATUS_TONE: Record<string, "up" | "down" | "warn" | "info"> = {
  filled: "up",
  partially_filled: "info",
  open: "info",
  submitted: "info",
  pending: "info",
  unresolved: "warn",
  rejected: "down",
  canceled: "down",
  expired: "down",
  failed: "down",
};

export const statusTone = (status: string): "up" | "down" | "warn" | "info" | "neutral" =>
  STATUS_TONE[status] ?? "neutral";

/** A protective trigger (TP/SL) order carries a trigger price and either
 * explicit `tpsl` tag or `reduceOnly === true` (excluding stop-entry orders). */
export const isTriggerOrder = (o: OrderInfo): boolean =>
  o.triggerPx != null && (o.reduceOnly === true || o.isPositionTpsl === true || o.tpsl === "tp" || o.tpsl === "sl");

export function tpslLabel(
  o: OrderInfo,
  position: { side: string; markPrice: number },
): "tp" | "sl" | null {
  if (o.tpsl === "tp" || o.tpsl === "sl") return o.tpsl;
  if (o.triggerPx == null || !(position.markPrice > 0) || !Number.isFinite(position.markPrice)) return null;
  const above = o.triggerPx > position.markPrice;
  return position.side === "long" ? (above ? "tp" : "sl") : (above ? "sl" : "tp");
}

export function protectionFor(
  accountId: string,
  symbol: string,
  open: OrderInfo[],
  position: PositionRow,
): { tp: number | null; sl: number | null; tpCount: number; slCount: number; orders: OrderInfo[] } {
  const symUpper = symbol.toUpperCase();
  const closeSide = position.side === "long" ? "sell" : "buy";
  const orders = open.filter(
    (o) => o.accountId === accountId && o.symbol.toUpperCase() === symUpper && o.side === closeSide && isTriggerOrder(o),
  );
  let tp: number | null = null;
  let sl: number | null = null;
  let tpCount = 0;
  let slCount = 0;
  for (const o of orders) {
    if (o.status === "unresolved" || o.status === "pending") continue;
    const label = tpslLabel(o, position);
    if (label === "tp") { tp = o.triggerPx; tpCount++; }
    else if (label === "sl") { sl = o.triggerPx; slCount++; }
  }
  return { tp, sl, tpCount, slCount, orders };
}

/** Close price: sell a long 20 bps under best bid, buy a short 20 bps over best ask. */
export function closePrice(position: Pick<PositionRow, "side">, book: OrderBook | undefined): number | null {
  if (!book) return null;
  if (position.side === "long") {
    const bid = book.bids[0]?.[0];
    return bid == null || !Number.isFinite(bid) || bid <= 0 ? null : bid * (1 - 0.002);
  }
  const ask = book.asks[0]?.[0];
  return ask == null || !Number.isFinite(ask) || ask <= 0 ? null : ask * (1 + 0.002);
}

/** The book counts as fresh for 10s — matching backend `BOOK_STALE_MS` (10_000 ms). */
export const bookFresh = (book: OrderBook | undefined, now = Date.now()): boolean =>
  book != null && now - book.ts <= 10_000;

export function validateProtect(
  side: string,
  mark: number,
  tp: string,
  sl: string,
): { tp?: string; sl?: string } {
  const out: { tp?: string; sl?: string } = {};
  const check = (raw: string, field: "tp" | "sl"): number | null => {
    if (raw.trim() === "") return null;
    const n = Number(raw);
    if (!Number.isFinite(n) || !(n > 0)) {
      out[field] = `${field === "tp" ? "止盈" : "止损"}价必须是大于 0 的数字`;
      return null;
    }
    return n;
  };
  const tpNum = check(tp, "tp");
  const slNum = check(sl, "sl");
  if ((tpNum != null || slNum != null) && (!Number.isFinite(mark) || mark <= 0)) {
    if (tpNum != null) out.tp = "当前标记价无效，暂无法校验止盈价";
    if (slNum != null) out.sl = "当前标记价无效，暂无法校验止损价";
    return out;
  }
  if (tpNum != null && out.tp == null) {
    if (side === "long" && tpNum <= mark) out.tp = `多仓止盈价必须高于现价 ${mark}`;
    if (side !== "long" && tpNum >= mark) out.tp = `空仓止盈价必须低于现价 ${mark}`;
  }
  if (slNum != null && out.sl == null) {
    if (side === "long" && slNum >= mark) out.sl = `多仓止损价必须低于现价 ${mark}`;
    if (side !== "long" && slNum <= mark) out.sl = `空仓止损价必须高于现价 ${mark}`;
  }
  return out;
}

/** Derive visible positions strictly for accounts present in `accounts`, deduplicating shared-wallet accounts. */
export function deriveVisiblePositions(
  live: Record<string, AccountLive>,
  accounts: readonly Pick<AccountView, "id">[],
  schemas?: readonly Pick<import("../lib/types").VenueSchema, "id" | "symbolPrefix">[] | null,
  pairs?: readonly StrategyPairView[] | null,
): PositionRow[] {
  return dedupeLivePositions(live, { accounts, schemas, pairs });
}

export const shouldApplyRestFills = (pollStartedAt: number, lastWsFillTriggerAt: number): boolean =>
  pollStartedAt >= lastWsFillTriggerAt;

const CRITICAL_OR_HOLDING_PHASES = new Set(["holding", "rescuing", "reconciling", "paused", "trading"]);
const normLegSymbol = (sym: string): string => displaySymbol(sym).trim().toLowerCase();

function legOwnershipPriority(v: StrategyView, pair: StrategyPairView): number {
  if (pair.leaseOwnerStrategyId && pair.leaseOwnerStrategyId === v.id) return 4;
  if (v.statusPhase && CRITICAL_OR_HOLDING_PHASES.has(v.statusPhase)) return 3;
  return v.enabled ? 2 : 1;
}

/** Build O(1) `${accountId}:${normalizedBaseSymbol} -> StrategyView` map with 4-tier priority. */
export function buildStrategyByLegMap(pairs: readonly StrategyPairView[]): Map<string, StrategyView> {
  const map = new Map<string, { v: StrategyView; prio: number; leaseMatch: boolean }>();
  for (const pair of pairs) {
    const leaseSym = pair.leaseSymbol ? normLegSymbol(pair.leaseSymbol) : null;
    for (const v of pair.strategies) {
      const isLeaseOwner = Boolean(pair.leaseOwnerStrategyId && pair.leaseOwnerStrategyId === v.id);
      if (v.mode === "auto" && !v.activeSymbol && !isLeaseOwner) continue;
      const prio = legOwnershipPriority(v, pair);
      for (const leg of [v.legA, v.legB]) {
        const sym = leg.symbol || v.activeSymbol || (isLeaseOwner ? pair.leaseSymbol ?? "" : "");
        const norm = leg.accountId && sym ? normLegSymbol(sym) : "";
        if (!norm) continue;
        const key = `${leg.accountId}:${norm}`;
        const leaseMatch = Boolean(leaseSym && norm === leaseSym);
        const existing = map.get(key);
        if (!existing || prio > existing.prio || (prio === existing.prio && leaseMatch && !existing.leaseMatch)) {
          map.set(key, { v, prio, leaseMatch });
        }
      }
    }
  }
  return new Map([...map].map(([k, entry]) => [k, entry.v]));
}

const POS_EQ_KEYS = [
  "accountId", "adapterId", "symbol", "side", "qty",
  "entryPrice", "markPrice", "unrealizedPnl", "currency",
] as const;

const positionsEqual = (a: PositionRow[], b: PositionRow[]): boolean =>
  a.length === b.length && a.every((x, i) => POS_EQ_KEYS.every((k) => x[k] === b[i][k]));

export type TradingSegment = "positions" | "open" | "records" | "fills";

export async function runFillsAndRecordsRefresh<TRecord, TFill>(opts: {
  fetchRecords: () => Promise<TRecord>;
  fetchFills: () => Promise<TFill>;
  isCurrent: () => boolean;
  onRecords: (next: TRecord) => void;
  onFills: (next: TFill) => void;
  onError: (label: string, err: unknown) => string;
  onFillsError: (err: string | null) => void;
}): Promise<void> {
  let recordsErr: string | null = null;
  let fillsErr: string | null = null;
  await Promise.all([
    opts.fetchRecords().then((next) => {
      if (opts.isCurrent()) opts.onRecords(next);
    }).catch((e) => {
      recordsErr = opts.onError("订单记录", e);
    }),
    opts.fetchFills().then((next) => {
      if (opts.isCurrent()) opts.onFills(next);
    }).catch((e) => {
      fillsErr = opts.onError("成交明细", e);
    }),
  ]);
  if (opts.isCurrent()) {
    opts.onFillsError(fillsErr ?? recordsErr);
  }
}

function sameTodaySummary(a: TodayTradingSummary | null, b: TodayTradingSummary | null): boolean {
  if (a === b) return true;
  if (!a || !b) return false;
  return (
    a.volumeUsd === b.volumeUsd &&
    a.fillCount === b.fillCount &&
    a.totalFeeUsd === b.totalFeeUsd &&
    a.feeKnownCount === b.feeKnownCount &&
    a.feeMissingCount === b.feeMissingCount &&
    a.feeKnownVolumeUsd === b.feeKnownVolumeUsd &&
    a.realizedPnlUsd === b.realizedPnlUsd &&
    a.roundCount === b.roundCount &&
    a.rescueCount === b.rescueCount
  );
}

function localMidnightMs(): number {
  const d = new Date();
  d.setHours(0, 0, 0, 0);
  return d.getTime();
}

export function useTradingData(activeSegment: TradingSegment = "positions") {
  const orderUpdateSeq = useLiveStore((s) => s.orderUpdateSeq);
  const accounts = useAccountStore((s) => s.accounts);
  const { schemas } = useVenueSchemas();
  const strategyPairs = useStrategyStore((s) => s.pairs);
  const lastPositionsRef = useRef<PositionRow[]>([]);
  const selectPositions = useCallback(
    (s: { live: Record<string, AccountLive> }) => {
      const next = deriveVisiblePositions(s.live, accounts, schemas, strategyPairs);
      if (positionsEqual(lastPositionsRef.current, next)) return lastPositionsRef.current;
      lastPositionsRef.current = next;
      return next;
    },
    [accounts, schemas, strategyPairs],
  );
  const positions = useLiveStore(selectPositions);
  const labelOf = (accountId: string) => accounts.find((a) => a.id === accountId)?.label ?? accountId;
  const tradable = useMemo(
    () => new Set((schemas ?? []).filter((s) => s.capabilities.trading).map((s) => s.id)),
    [schemas],
  );
  const tradableKey = useMemo(() => [...tradable].sort().join(","), [tradable]);
  const tradeAccounts = useMemo(
    () => accounts.filter((a) => tradable.has(a.exchangeId)),
    [accounts, tradable],
  );
  const accountIdsKey = useMemo(
    () => tradeAccounts.map((a) => a.id).sort().join(","),
    [tradeAccounts],
  );

  const pollStartedAtRef = useRef(0);
  const lastWsFillTriggerAtRef = useRef(0);
  const wsTerminalAtRef = useRef<Map<string, number>>(new Map());
  const wsLatestByKeyRef = useRef<Map<string, OrderInfo>>(new Map());
  const wsSeenAtRef = useRef<Map<string, number>>(new Map());

  const [dayKey, setDayKey] = useState(() => new Date().toDateString());
  useEffect(() => {
    const t = setInterval(() => {
      const next = new Date().toDateString();
      setDayKey((prev) => (prev === next ? prev : next));
    }, 60_000);
    return () => clearInterval(t);
  }, []);

  const activeSegmentRef = useRef<TradingSegment>(activeSegment);
  activeSegmentRef.current = activeSegment;
  const visitedRecordsRef = useRef(activeSegment === "records");
  const visitedFillsRef = useRef(activeSegment === "fills");
  if (activeSegment === "records") visitedRecordsRef.current = true;
  if (activeSegment === "fills") visitedFillsRef.current = true;

  const lists = useInvoke(async () => {
    const startedAt = Date.now();
    pollStartedAtRef.current = startedAt;
    const ids = accountIdsKey ? accountIdsKey.split(",") : [];
    const seg = activeSegmentRef.current;
    const needFills = seg === "fills";
    const needStrategyRecords = seg === "records";
    const startMs = localMidnightMs();
    let recordsError: string | null = null;
    let fillsFetchError: string | null = null;
    let strategyRecordsFetchError: string | null = null;
    const [{ open, failedAccountIds, failedErrors }, todaySummary, records, fills, strategyRecords] = await Promise.all([
      fetchOpenOrdersSafe(ids),
      api.getTodayTradingSummary(startMs).catch((e) => {
        const message = typeof e === "string" ? e : e instanceof Error ? e.message : "未知错误";
        useConsoleStore.getState().addLog({ ts: Date.now(), level: "warn", source: "交易", message: `拉取今日交易汇总失败：${message}` });
        return null as TodayTradingSummary | null;
      }),
      needFills
        ? api.listOrderRecords({ limit: 200 }).catch((e) => {
            const message = typeof e === "string" ? e : e instanceof Error ? e.message : "未知错误";
            recordsError = message;
            useConsoleStore.getState().addLog({ ts: Date.now(), level: "warn", source: "交易", message: `拉取历史订单失败：${message}` });
            return null as OrderInfo[] | null;
          })
        : Promise.resolve(null as OrderInfo[] | null),
      needFills
        ? api.listOrderFills({ limit: 200 }).catch((e) => {
            const message = typeof e === "string" ? e : e instanceof Error ? e.message : "未知错误";
            fillsFetchError = message;
            useConsoleStore.getState().addLog({ ts: Date.now(), level: "warn", source: "交易", message: `拉取成交明细失败：${message}` });
            return null as TradeInfo[] | null;
          })
        : Promise.resolve(null as TradeInfo[] | null),
      needStrategyRecords
        ? api.listStrategyRecords(200).catch((e) => {
            const message = typeof e === "string" ? e : e instanceof Error ? e.message : "未知错误";
            strategyRecordsFetchError = message;
            useConsoleStore.getState().addLog({ ts: Date.now(), level: "warn", source: "交易", message: `拉取策略记录失败：${message}` });
            return null as StrategyRecord[] | null;
          })
        : Promise.resolve(null as StrategyRecord[] | null),
    ]);
    const fillsError = needFills ? (fillsFetchError ?? recordsError) : undefined;
    const strategyRecordsError = needStrategyRecords ? strategyRecordsFetchError : undefined;
    return { open, failedAccountIds, failedErrors, todaySummary, records, fills, strategyRecords, fillsError, strategyRecordsError, startedAt };
  }, [accountIdsKey, tradableKey, activeSegment, dayKey]);

  const [openOrders, setOpenOrders] = useState<OrderInfo[]>([]);
  const [openOrdersError, setOpenOrdersError] = useState<string | null>(null);
  const [fillsError, setFillsError] = useState<string | null>(null);
  const [strategyRecordsError, setStrategyRecordsError] = useState<string | null>(null);
  const lastOpenOrdersErrRef = useRef<string | null>(null);
  const [todaySummary, setTodaySummary] = useState<TodayTradingSummary | null>(null);
  const [records, setRecords] = useState<OrderInfo[]>([]);
  const [fills, setFills] = useState<TradeInfo[]>([]);
  const [fillsLoaded, setFillsLoaded] = useState(false);
  const [strategyRecords, setStrategyRecords] = useState<StrategyRecord[]>([]);
  const [strategyRecordsLoaded, setStrategyRecordsLoaded] = useState(false);
  const openOrdersRef = useRef(openOrders);
  const recordsRef = useRef(records);
  const accountsRef = useRef(accounts);
  openOrdersRef.current = openOrders;
  recordsRef.current = records;
  accountsRef.current = accounts;

  const fillTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const fillsGenRef = useRef(0);
  const unmountedRef = useRef(false);

  useEffect(() => {
    if (!lists.data) return;
    const { open: restOpen, failedAccountIds, failedErrors, todaySummary: restSummary, records: restRecords, fills: restFills, strategyRecords: restStratRecs, fillsError: restFillsError, strategyRecordsError: restStratError, startedAt } = lists.data;
    if (failedAccountIds.size > 0) {
      const parts = [...failedAccountIds].map((id) => {
        const name = accountsRef.current.find((a) => a.id === id)?.label ?? id;
        const reason = failedErrors.get(id) ?? "拉取失败";
        return `${name}（${reason}）`;
      });
      const summary = parts.join("；");
      setOpenOrdersError(summary);
      if (lastOpenOrdersErrRef.current !== summary) {
        lastOpenOrdersErrRef.current = summary;
        useConsoleStore.getState().addLog({
          ts: Date.now(),
          level: "warn",
          source: "交易",
          message: `部分账户拉取委托失败（暂保留旧挂单）：${summary}`,
        });
      }
    } else {
      setOpenOrdersError(null);
      lastOpenOrdersErrRef.current = null;
    }
    const pollStartedAt = startedAt || pollStartedAtRef.current;
    const wsTerminalAt = wsTerminalAtRef.current;
    const wsLatestByKey = wsLatestByKeyRef.current;
    const wsSeenAt = wsSeenAtRef.current;
    const storeTombstones = useLiveStore.getState().terminalTombstones;
    for (const [k, ts] of Object.entries(storeTombstones)) {
      const prevTs = wsTerminalAt.get(k);
      if (prevTs === undefined || ts > prevTs) wsTerminalAt.set(k, ts);
    }

    setOpenOrders((prev) => mergeRestOpenOrders(prev, restOpen, wsTerminalAt, wsLatestByKey, pollStartedAt, failedAccountIds, wsSeenAt));
    if (restRecords !== null) {
      setRecords((prev) => mergeRestRecords(prev, restRecords, wsLatestByKey, wsSeenAt, pollStartedAt));
    }
    if (shouldApplyRestFills(pollStartedAt, lastWsFillTriggerAtRef.current)) {
      if (restFills !== null || restStratRecs !== null) {
        fillsGenRef.current += 1;
      }
      if (restFillsError !== undefined) setFillsError(restFillsError);
      if (restStratError !== undefined) setStrategyRecordsError(restStratError);
      if (restSummary !== null) {
        setTodaySummary((prev) => (sameTodaySummary(prev, restSummary) ? prev : restSummary));
      }
      if (restFills !== null) {
        setFills(restFills);
        setFillsLoaded(true);
      }
      if (restStratRecs !== null) {
        setStrategyRecords(restStratRecs);
        setStrategyRecordsLoaded(true);
      }
    }
    pruneWsCaches(wsTerminalAt, wsLatestByKey, wsSeenAt, Date.now() - 5 * 60_000);
  }, [lists.data]);

  // Upsert pushed `order://update` directly in memory; debounce fills/records refresh (500ms).
  useEffect(() => {
    const state = useLiveStore.getState();
    const batch = state.drainOrderUpdates();
    const sawFill = state.consumeOrderFillFlag();
    if (batch.length === 0 && !sawFill) return;

    const acceptedBatch: OrderInfo[] = [];
    if (batch.length > 0) {
      const now = Date.now();
      const wsTerminalAt = wsTerminalAtRef.current;
      const wsLatestByKey = wsLatestByKeyRef.current;
      const wsSeenAt = wsSeenAtRef.current;
      const storeTombstones = state.terminalTombstones;
      for (const [k, ts] of Object.entries(storeTombstones)) {
        const prevTs = wsTerminalAt.get(k);
        if (prevTs === undefined || ts > prevTs) wsTerminalAt.set(k, ts);
      }
      for (const o of batch) {
        const existing =
          lookupOrderMap(wsLatestByKey, o) ??
          recordsRef.current.find((x) => sameOrder(x, o)) ??
          openOrdersRef.current.find((x) => sameOrder(x, o));
        if (lookupOrderMap(wsTerminalAt, o) !== undefined && !isTerminalOrderStatus(o.status)) continue;
        if (existing && orderFieldsEqual(existing, o)) continue;
        if (!shouldAcceptOrderUpdate(existing, o)) continue;
        acceptedBatch.push(o);
        for (const id of [o.clientOrderId, o.orderId]) {
          if (!id) continue;
          const k = orderMapKey(o.accountId, id);
          wsLatestByKey.set(k, o);
          wsSeenAt.set(k, now);
          if (isTerminalOrderStatus(o.status)) {
            const tombTs = Math.max(now, o.updatedAt, state.getTerminalTombstoneAt(k) ?? 0);
            wsTerminalAt.set(k, tombTs);
          }
        }
      }
      if (acceptedBatch.length > 0) {
        if (activeSegmentRef.current === "fills") {
          setRecords((prev) => applyOrderUpdates(prev, [], acceptedBatch).records);
        }
        setOpenOrders((prev) => applyOrderUpdates([], prev, acceptedBatch).openOrders);
      }
    }

    if (sawFill || acceptedBatch.some((o) => o.status === "filled" || o.status === "partially_filled" || o.filledQuantity > 0)) {
      lastWsFillTriggerAtRef.current = Date.now();
      if (fillTimerRef.current) clearTimeout(fillTimerRef.current);
      fillTimerRef.current = setTimeout(() => {
        fillTimerRef.current = null;
        const gen = ++fillsGenRef.current;
        const debounceStartedAt = Date.now();
        const logDebounceErr = (label: string, e: unknown) => {
          const message = typeof e === "string" ? e : e instanceof Error ? e.message : "未知错误";
          useConsoleStore.getState().addLog({ ts: Date.now(), level: "warn", source: "交易", message: `成交后刷新${label}失败：${message}` });
          return message;
        };
        const tasks: Promise<unknown>[] = [
          api.getTodayTradingSummary(localMidnightMs()).then((next) => {
            if (!unmountedRef.current && gen === fillsGenRef.current) {
              setTodaySummary((prev) => (sameTodaySummary(prev, next) ? prev : next));
            }
          }).catch((e) => {
            logDebounceErr("今日统计", e);
          }),
        ];
        if (activeSegmentRef.current === "fills" || visitedFillsRef.current) {
          tasks.push(
            runFillsAndRecordsRefresh({
              fetchRecords: () => api.listOrderRecords({ limit: 200 }),
              fetchFills: () => api.listOrderFills({ limit: 200 }),
              isCurrent: () => !unmountedRef.current && gen === fillsGenRef.current,
              onRecords: (next) => {
                setRecords((prev) => mergeRestRecords(prev, next, wsLatestByKeyRef.current, wsSeenAtRef.current, debounceStartedAt));
              },
              onFills: (next) => {
                setFills(next);
                setFillsLoaded(true);
              },
              onError: logDebounceErr,
              onFillsError: setFillsError,
            }),
          );
        }
        if (activeSegmentRef.current === "records" || visitedRecordsRef.current) {
          tasks.push(
            api.listStrategyRecords(200).then((next) => {
              if (!unmountedRef.current && gen === fillsGenRef.current) {
                setStrategyRecords(next);
                setStrategyRecordsLoaded(true);
                setStrategyRecordsError(null);
              }
            }).catch((e) => {
              const message = logDebounceErr("策略记录", e);
              if (!unmountedRef.current && gen === fillsGenRef.current) {
                setStrategyRecordsError(message);
              }
            }),
          );
        }
        void Promise.allSettled(tasks);
      }, 500);
    }
  }, [orderUpdateSeq]);

  useEffect(() => {
    unmountedRef.current = false;
    return () => {
      unmountedRef.current = true;
      if (fillTimerRef.current) clearTimeout(fillTimerRef.current);
    };
  }, []);

  const listsLoading =
    lists.loading &&
    (lists.data == null ||
      (activeSegment === "records" && !strategyRecordsLoaded && !strategyRecordsError) ||
      (activeSegment === "fills" && !fillsLoaded && !fillsError));
  const strategyPairsData = useStrategyStore((s) => s.pairs);
  const strategyPairsRefreshing = useStrategyStore((s) => s.refreshing);
  const refreshStrategyStore = useStrategyStore((s) => s.refresh);
  const refreshStrategies = useCallback(
    (opts?: { maxAgeMs?: number }) => { void refreshStrategyStore(opts); },
    [refreshStrategyStore],
  );
  useEffect(() => { void refreshStrategyStore({ maxAgeMs: 9_000 }); }, [refreshStrategyStore]);

  const refreshLists = lists.refresh;
  const refreshAll = useCallback(() => {
    refreshLists();
    refreshStrategies();
  }, [refreshLists, refreshStrategies]);

  const [manualRefreshing, setManualRefreshing] = useState(false);
  const manualSeenLoadingRef = useRef(false);
  const manualTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const refreshManual = useCallback(() => {
    manualSeenLoadingRef.current = false;
    setManualRefreshing(true);
    if (manualTimerRef.current) clearTimeout(manualTimerRef.current);
    manualTimerRef.current = setTimeout(() => {
      manualTimerRef.current = null;
      manualSeenLoadingRef.current = false;
      setManualRefreshing(false);
    }, 15_000);
    try {
      refreshAll();
    } catch (e) {
      if (manualTimerRef.current) {
        clearTimeout(manualTimerRef.current);
        manualTimerRef.current = null;
      }
      manualSeenLoadingRef.current = false;
      setManualRefreshing(false);
      throw e;
    }
  }, [refreshAll]);
  useEffect(() => {
    if (!manualRefreshing) return;
    if (lists.loading || strategyPairsRefreshing) {
      manualSeenLoadingRef.current = true;
      return;
    }
    if (manualSeenLoadingRef.current) {
      manualSeenLoadingRef.current = false;
      if (manualTimerRef.current) {
        clearTimeout(manualTimerRef.current);
        manualTimerRef.current = null;
      }
      setManualRefreshing(false);
    }
  }, [manualRefreshing, lists.loading, strategyPairsRefreshing]);
  useEffect(() => () => {
    if (manualTimerRef.current) {
      clearTimeout(manualTimerRef.current);
      manualTimerRef.current = null;
    }
  }, []);

  const strategyByLeg = useMemo(() => buildStrategyByLegMap(strategyPairsData ?? []), [strategyPairsData]);
  const strategyFor = useCallback(
    (accountId: string, symbol: string): StrategyView | null =>
      strategyByLeg.get(`${accountId}:${normLegSymbol(symbol)}`) ?? null,
    [strategyByLeg],
  );

  useEffect(() => {
    if (activeSegment !== "fills") return;
    const cached = [...wsLatestByKeyRef.current.values()];
    if (cached.length > 0) {
      setRecords((prev) => applyOrderUpdates(prev, [], cached).records);
    }
  }, [activeSegment]);

  useEffect(() => {
    const tick = () => {
      if (typeof document !== "undefined" && document.hidden) return;
      refreshLists();
      refreshStrategies({ maxAgeMs: 9_000 });
    };
    const onVis = () => {
      if (typeof document !== "undefined" && !document.hidden) tick();
    };
    const t = setInterval(tick, 10_000);
    document.addEventListener("visibilitychange", onVis);
    return () => {
      clearInterval(t);
      document.removeEventListener("visibilitychange", onVis);
    };
  }, [refreshLists, refreshStrategies]);

  const names = useVenueStore((s) => s.names);
  const venueName = (id: string) => names[id] ?? id;
  const positionKeys = Array.from(
    new Set(
      positions
        .filter((p) => tradable.has(p.adapterId))
        .map((p) => `${p.adapterId}:${p.symbol}`),
    ),
  )
    .sort()
    .join(",");

  useEffect(() => {
    const keys = positionKeys
      ? positionKeys.split(",").map((pair) => {
          const idx = pair.indexOf(":");
          return { exchangeId: pair.slice(0, idx), symbol: pair.slice(idx + 1) };
        })
      : [];
    void api.setStreamSymbols(keys, "page:trading").catch((e) => console.warn("[trading] setStreamSymbols failed:", e));
  }, [positionKeys]);

  const prevPositionKeysRef = useRef(positionKeys);
  useEffect(() => {
    const changed = prevPositionKeysRef.current !== positionKeys;
    prevPositionKeysRef.current = positionKeys;
    refreshStrategies({ maxAgeMs: changed && positionKeys ? 0 : 9_000 });
  }, [positionKeys, refreshStrategies]);
  useEffect(() => () => { void api.setStreamSymbols([], "page:trading").catch((e) => console.warn("[trading] setStreamSymbols cleanup failed:", e)); }, []);

  const [cancelingIds, setCancelingIds] = useState<Set<string>>(() => new Set());
  const cancelingRef = useRef<Set<string>>(new Set());
  const [closingStrategyId, setClosingStrategyId] = useState<string | null>(null);
  const closingStrategyRef = useRef<string | null>(null);

  const closeStrategy = async (strategyId: string) => {
    if (closingStrategyRef.current) return;
    closingStrategyRef.current = strategyId;
    setClosingStrategyId(strategyId);
    try {
      const msg = await api.closeStrategyPositions(strategyId);
      if (msg && !msg.startsWith("已平仓")) {
        toast.warn(msg);
      }
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      closingStrategyRef.current = null;
      setClosingStrategyId(null);
      refreshAll();
    }
  };

  const cancel = async (order: OrderInfo) => {
    const oid = order.orderId || order.clientOrderId;
    const key = orderMapKey(order.accountId, oid);
    if (cancelingRef.current.has(key)) return;
    cancelingRef.current.add(key);
    setCancelingIds((prev) => withSetMember(prev, key, true));
    try {
      const info = await api.cancelOrder(order.accountId, oid, order.symbol);
      const px = info.price ?? order.price;
      const summary = `${displaySymbol(info.symbol || order.symbol)} ${(info.side || order.side) === "buy" ? "买入" : "卖出"} ${fmtQty(info.quantity || order.quantity)}${px != null ? ` @ ${fmtPrice(px)}` : ""}`;
      if (info.error) toast.error(`${summary}：${info.error}`);
      else if (info.status !== "canceled" && info.status !== "filled" && info.status !== "expired") {
        toast.error(`撤单未完成（当前${STATUS_LABEL[info.status] ?? info.status}）：${summary}`);
      }
    } catch (e) {
      toast.error(`撤单失败：${e instanceof Error ? e.message : String(e)}`);
    } finally {
      cancelingRef.current.delete(key);
      setCancelingIds((prev) => withSetMember(prev, key, false));
      refreshLists();
    }
  };

  const askClose = (p: PositionRow): CloseTarget | null => {
    const book = useLiveStore.getState().books[`${p.adapterId}:${p.symbol}`];
    const price = bookFresh(book) ? closePrice(p, book) : null;
    if (price == null) {
      toast.error("盘口未就绪，无法平仓");
      return null;
    }
    return { accountId: p.accountId, adapterId: p.adapterId, symbol: p.symbol, side: p.side, qty: Math.abs(p.qty), price };
  };

  return {
    positions,
    openOrders,
    todaySummary,
    dayKey,
    records,
    fills,
    fillsLoaded,
    strategyRecords,
    strategyRecordsLoaded,
    tradable,
    labelOf,
    venueName,
    strategyFor,
    tradeAccounts,
    listsLoading,
    listsError: lists.error,
    openOrdersError,
    fillsError,
    strategyRecordsError,
    manualRefreshing,
    refreshManual,
    refresh: refreshAll,
    cancel,
    cancelingIds,
    askClose,
    closeStrategy,
    closingStrategyId,
  };
}
