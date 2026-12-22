import { displaySymbol } from "../lib/symbol";
import { fmtPrice, fmtQty } from "../lib/format";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useInvoke } from "./useInvoke";
import { useVenueSchemas } from "./useVenueSchemas";
import { api } from "../lib/tauri";
import type { AccountLive, AccountView, OrderBook, OrderInfo, StrategyRecord, StrategyPairView, StrategyView, TradeInfo } from "../lib/types";
import { useAccountStore } from "../store/useAccountStore";
import { useStrategyStore } from "../store/useStrategyStore";
import {
  isTerminalOrderStatus,
  sameOrder,
  shouldAcceptOrderUpdate,
  useLiveStore,
} from "../store/useLiveStore";
import { toast } from "../store/useToastStore";
import { useVenueStore } from "../store/useVenueStore";

export const isActiveOrderStatus = (st: string) =>
  st === "pending" ||
  st === "submitted" ||
  st === "open" ||
  st === "partially_filled" ||
  st === "unresolved";

export function orderMapKey(accountId: string, id: string): string {
  return `${accountId}:${id}`;
}

function lookupOrderMap<T>(
  map: ReadonlyMap<string, T>,
  o: Pick<OrderInfo, "accountId" | "clientOrderId" | "orderId">,
): T | undefined {
  if (o.clientOrderId) {
    const byClient = map.get(orderMapKey(o.accountId, o.clientOrderId));
    if (byClient !== undefined) return byClient;
  }
  if (o.orderId) {
    const byOrder = map.get(orderMapKey(o.accountId, o.orderId));
    if (byOrder !== undefined) return byOrder;
  }
  return undefined;
}

const ORDER_EQ_KEYS = [
  "orderId",
  "clientOrderId",
  "status",
  "price",
  "quantity",
  "filledQuantity",
  "remainingQuantity",
  "averageFillPrice",
  "triggerPx",
  "tpsl",
  "reduceOnly",
  "isPositionTpsl",
  "error",
  "origin",
  "updatedAt",
] as const;

function orderFieldsEqual(a: OrderInfo, b: OrderInfo): boolean {
  return ORDER_EQ_KEYS.every((k) => a[k] === b[k]);
}

function withSetMember(prev: Set<string>, key: string, add: boolean): Set<string> {
  if (prev.has(key) === add) return prev;
  const next = new Set(prev);
  if (add) next.add(key);
  else next.delete(key);
  return next;
}

/**
 * Fetch open orders per account in isolation so one account's HTTP 429 or
 * transient failure never discards fresh open orders for healthy accounts.
 */
export async function fetchOpenOrdersSafe(
  ids: readonly string[],
  fetcher: (id: string) => Promise<OrderInfo[]> = (id) => api.listOpenOrders(id),
): Promise<{ open: OrderInfo[]; failedAccountIds: Set<string> }> {
  const failedAccountIds = new Set<string>();
  const perAccount = await Promise.all(
    ids.map((id) =>
      fetcher(id).catch(() => {
        failedAccountIds.add(id);
        return null;
      }),
    ),
  );
  const open = perAccount.flatMap((list) => list ?? []);
  return { open, failedAccountIds };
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

  for (const restOrder of restOpen) {
    const terminalTs = lookupOrderMap(wsTerminalAt, restOrder);
    const wsOrder = lookupOrderMap(wsLatestByKey, restOrder);

    if (
      terminalTs !== undefined &&
      (terminalTs >= pollStartedAt || (restOrder.updatedAt > 0 && terminalTs >= restOrder.updatedAt))
    ) {
      continue;
    }
    if (wsOrder && isTerminalOrderStatus(wsOrder.status) && wsOrder.updatedAt >= restOrder.updatedAt) {
      continue;
    }

    let best = restOrder;
    if (wsOrder && isActiveOrderStatus(wsOrder.status) && wsOrder.updatedAt > best.updatedAt) {
      best = wsOrder;
    }
    const prevOrder = prev.find((p) => sameOrder(p, restOrder));
    if (prevOrder && isActiveOrderStatus(prevOrder.status) && prevOrder.updatedAt > best.updatedAt) {
      best = prevOrder;
    }
    merged.push(best);
  }

  for (const prevOrder of prev) {
    if (!isActiveOrderStatus(prevOrder.status)) continue;
    if (merged.some((m) => sameOrder(m, prevOrder))) continue;
    const terminalTs = lookupOrderMap(wsTerminalAt, prevOrder);
    if (terminalTs !== undefined && terminalTs >= pollStartedAt) continue;
    const wsOrder = lookupOrderMap(wsLatestByKey, prevOrder);
    if (wsOrder && isTerminalOrderStatus(wsOrder.status) && wsOrder.updatedAt >= prevOrder.updatedAt) {
      continue;
    }
    if (failedAccountIds?.has(prevOrder.accountId)) {
      merged.push(
        wsOrder && isActiveOrderStatus(wsOrder.status) && wsOrder.updatedAt > prevOrder.updatedAt
          ? wsOrder
          : prevOrder,
      );
      continue;
    }
    const seenAt = wsSeenAt ? lookupOrderMap(wsSeenAt, prevOrder) : wsOrder?.updatedAt;
    if (wsOrder && isActiveOrderStatus(wsOrder.status) && seenAt !== undefined && seenAt >= pollStartedAt) {
      merged.unshift(wsOrder.updatedAt > prevOrder.updatedAt ? wsOrder : prevOrder);
    }
  }

  return merged;
}

/**
 * H16: pure dual-key (`clientOrderId` OR `orderId`) order reducer with
 * terminal-status and `updatedAt` monotonicity.
 * Prevents ghost duplicate records, stuck open orders, and terminal resurrection.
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
    const existing =
      recIdx >= 0 ? records[recIdx] : openIdx >= 0 ? openOrders[openIdx] : undefined;
    if (!shouldAcceptOrderUpdate(existing, o)) {
      continue;
    }
    if (recIdx >= 0) {
      if (records === prevRecords) records = [...prevRecords];
      records[recIdx] = o;
    } else {
      records = [o, ...records];
    }
    const filtered = openOrders.filter((x) => !sameOrder(x, o));
    openOrders = isActiveOrderStatus(o.status) ? [o, ...filtered] : filtered;
  }
  return { records, openOrders };
}

/**
 * Trading data (F4): everything the trading page's sections share —
 * live positions, the three lists (open orders / order records /
 * fills), the books the close price needs, the cancel mutation, and
 * the small pure helpers the sections render from. The hook lives at
 * page level, so switching segments never refetches and never loses
 * data; the lists refresh on a 10s interval regardless of segment.
 *
 * There is deliberately no manual order form here (phase 5A
 * follow-up, 2026-11-26): the `place_order` pipeline stays in the
 * backend for the Strategy module; this page only watches exchange
 * state, cancels, closes positions and hangs TP/SL protection.
 * PR-3.1.1's one exception: position protection (IOC reduceOnly
 * close, or reduceOnly positionTpsl trigger orders). Nothing here
 * opens a position.
 */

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

/** Where an order came from (Phase 3.1, commit 2): manual orders
 * say 手动, strategy orders show the first 8 chars of the id. */
export function originLabel(origin: string): string {
  if (origin === "manual") return "手动";
  if (origin === "external") return "外部";
  if (origin.startsWith("strategy:")) return `策略 ${origin.slice(9, 17)}`;
  if (origin.startsWith("protect:")) return `保护 ${origin.slice(8, 16)}`;
  if (origin.startsWith("rescue:")) return `救援 ${origin.slice(7, 15)}`;
  return origin;
}

export function statusTone(status: string): "up" | "down" | "warn" | "info" | "neutral" {
  switch (status) {
    case "filled":
      return "up";
    case "partially_filled":
      return "info";
    case "open":
    case "submitted":
    case "pending":
      return "info";
    case "unresolved":
      return "warn";
    case "rejected":
    case "canceled":
    case "expired":
    case "failed":
      return "down";
    default:
      return "neutral";
  }
}

/** A protective trigger (TP/SL) order carries a trigger price and either
 * explicit `tpsl` tag or `reduceOnly === true` (excluding stop-entry orders). */
export function isTriggerOrder(o: OrderInfo): boolean {
  return (
    o.triggerPx != null &&
    (o.reduceOnly === true || o.isPositionTpsl === true || o.tpsl === "tp" || o.tpsl === "sl")
  );
}

/** TP/SL label for one trigger order. The exchange reports it when
 * it can ("Take Profit Market" / "Stop Loss Market"); otherwise
 * derive it from the position — for a long, a sell trigger above
 * the mark is a take-profit and below it a stop-loss (short: the
 * reverse). A trigger exactly at the mark is degenerate and reads
 * as a stop-loss. */
export function tpslLabel(
  o: OrderInfo,
  position: { side: string; markPrice: number },
): "tp" | "sl" | null {
  if (o.tpsl === "tp" || o.tpsl === "sl") return o.tpsl;
  if (o.triggerPx == null) return null;
  if (!(position.markPrice > 0) || !Number.isFinite(position.markPrice)) return null;
  const above = o.triggerPx > position.markPrice;
  if (position.side === "long") return above ? "tp" : "sl";
  return above ? "sl" : "tp";
}

/** The position's current protection, from the live open orders. */
export function protectionFor(
  accountId: string,
  symbol: string,
  open: OrderInfo[],
  position: PositionRow,
): { tp: number | null; sl: number | null; tpCount: number; slCount: number; orders: OrderInfo[] } {
  const symUpper = symbol.toUpperCase();
  const closeSide = position.side === "long" ? "sell" : "buy";
  const orders = open.filter(
    (o) =>
      o.accountId === accountId &&
      o.symbol.toUpperCase() === symUpper &&
      o.side === closeSide &&
      isTriggerOrder(o),
  );
  let tp: number | null = null;
  let sl: number | null = null;
  let tpCount = 0;
  let slCount = 0;
  for (const o of orders) {
    if (o.status === "unresolved" || o.status === "pending") continue;
    const label = tpslLabel(o, position);
    if (label === "tp") {
      tp = o.triggerPx;
      tpCount++;
    } else if (label === "sl") {
      sl = o.triggerPx;
      slCount++;
    }
  }
  return { tp, sl, tpCount, slCount, orders };
}

/** Close price: sell a long 20 bps under best bid, buy a short
 * 20 bps over best ask so IOC closes fill reliably on volatile books. */
export function closePrice(position: Pick<PositionRow, "side">, book: OrderBook | undefined): number | null {
  if (!book) return null;
  if (position.side === "long") {
    const bid = book.bids[0]?.[0];
    return bid == null ? null : bid * (1 - 0.002);
  }
  const ask = book.asks[0]?.[0];
  return ask == null ? null : ask * (1 + 0.002);
}

/** The book counts as fresh for 10s — matching backend `BOOK_STALE_MS` (10_000 ms). */
export function bookFresh(book: OrderBook | undefined, now = Date.now()): boolean {
  return book != null && now - book.ts <= 10_000;
}

/** Validate the protect inputs against the position's mark price,
 * per field. Both empty is legal: it clears all protection (cancel
 * only). Returns an error per field, or an empty object when the
 * inputs are fine. */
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

/** Derive visible positions strictly for accounts present in `accounts` (filters out deleted/unknown account IDs). */
export function deriveVisiblePositions(
  live: Record<string, AccountLive>,
  accounts: readonly Pick<AccountView, "id">[],
): PositionRow[] {
  const knownIds = new Set(accounts.map((a) => a.id));
  return Object.values(live)
    .filter((a) => knownIds.has(a.accountId))
    .flatMap((a) =>
      a.positions.map((p) => ({
        ...p,
        accountId: a.accountId,
        adapterId: a.adapterId,
        currency: a.currency,
      })),
    );
}

/** Whether a REST poll snapshot is fresh enough to apply fills / strategyRecords
 * and advance the WS fill-refresh generation counter. */
export function shouldApplyRestFills(
  pollStartedAt: number,
  lastWsFillTriggerAt: number,
): boolean {
  return pollStartedAt >= lastWsFillTriggerAt;
}

const CRITICAL_OR_HOLDING_PHASES = new Set([
  "holding",
  "rescuing",
  "reconciling",
  "paused",
  "trading",
]);

function legOwnershipPriority(v: StrategyView, pair: StrategyPairView): number {
  if (pair.leaseOwnerStrategyId && pair.leaseOwnerStrategyId === v.id) return 4;
  if (v.statusPhase && CRITICAL_OR_HOLDING_PHASES.has(v.statusPhase)) return 3;
  if (v.enabled) return 2;
  return 1;
}

function normLegSymbol(sym: string): string {
  return displaySymbol(sym).trim().toLowerCase();
}

/**
 * Build an O(1) `${accountId}:${normalizedBaseSymbol} -> StrategyView` map
 * from AB-leg pair views with 4-tier ownership priority:
 * 4: active lease owner > 3: holding/rescuing/reconciling/paused/trading > 2: enabled > 1: disabled.
 */
export function buildStrategyByLegMap(pairs: readonly StrategyPairView[]): Map<string, StrategyView> {
  const map = new Map<string, { v: StrategyView; prio: number; leaseMatch: boolean }>();
  const put = (key: string, v: StrategyView, prio: number, leaseMatch: boolean) => {
    const existing = map.get(key);
    if (
      !existing ||
      prio > existing.prio ||
      (prio === existing.prio && leaseMatch && !existing.leaseMatch)
    ) {
      map.set(key, { v, prio, leaseMatch });
    }
  };
  for (const pair of pairs) {
    const leaseSym = pair.leaseSymbol ? normLegSymbol(pair.leaseSymbol) : null;
    for (const v of pair.strategies) {
      const isLeaseOwner = Boolean(pair.leaseOwnerStrategyId && pair.leaseOwnerStrategyId === v.id);
      if (v.mode === "auto" && !v.activeSymbol && !isLeaseOwner) continue;
      const prio = legOwnershipPriority(v, pair);
      const symA = v.legA.symbol || v.activeSymbol || (isLeaseOwner ? pair.leaseSymbol ?? "" : "");
      const symB = v.legB.symbol || v.activeSymbol || (isLeaseOwner ? pair.leaseSymbol ?? "" : "");
      if (v.legA.accountId && symA) {
        const normA = normLegSymbol(symA);
        if (normA) {
          put(`${v.legA.accountId}:${normA}`, v, prio, Boolean(leaseSym && normA === leaseSym));
        }
      }
      if (v.legB.accountId && symB) {
        const normB = normLegSymbol(symB);
        if (normB) {
          put(`${v.legB.accountId}:${normB}`, v, prio, Boolean(leaseSym && normB === leaseSym));
        }
      }
    }
  }
  const out = new Map<string, StrategyView>();
  for (const [k, entry] of map) out.set(k, entry.v);
  return out;
}

function positionsEqual(a: PositionRow[], b: PositionRow[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    const x = a[i];
    const y = b[i];
    if (
      x.accountId !== y.accountId ||
      x.adapterId !== y.adapterId ||
      x.symbol !== y.symbol ||
      x.side !== y.side ||
      x.qty !== y.qty ||
      x.entryPrice !== y.entryPrice ||
      x.markPrice !== y.markPrice ||
      x.unrealizedPnl !== y.unrealizedPnl ||
      x.currency !== y.currency
    ) {
      return false;
    }
  }
  return true;
}

export function useTradingData(segment: "positions" | "open" | "records" | "fills" = "positions") {
  const orderUpdateSeq = useLiveStore((s) => s.orderUpdateSeq);
  const accounts = useAccountStore((s) => s.accounts);
  const lastPositionsRef = useRef<PositionRow[]>([]);
  const selectPositions = useCallback(
    (s: { live: Record<string, AccountLive> }) => {
      const next = deriveVisiblePositions(s.live, accounts);
      if (positionsEqual(lastPositionsRef.current, next)) {
        return lastPositionsRef.current;
      }
      lastPositionsRef.current = next;
      return next;
    },
    [accounts],
  );
  const positions = useLiveStore(selectPositions);
  const labelOf = (accountId: string) =>
    accounts.find((a) => a.id === accountId)?.label ?? accountId;

  const { schemas } = useVenueSchemas();
  const tradable = new Set(
    (schemas ?? [])
      .filter((s) => s.capabilities.trading)
      .map((s) => s.id),
  );
  const tradableKey = [...tradable].sort().join(",");
  const tradeAccounts = accounts.filter((a) => tradable.has(a.exchangeId));
  const pollStartedAtRef = useRef<number>(0);
  const lastWsFillTriggerAtRef = useRef<number>(0);
  const wsTerminalAtRef = useRef<Map<string, number>>(new Map());
  const wsLatestByKeyRef = useRef<Map<string, OrderInfo>>(new Map());
  const wsSeenAtRef = useRef<Map<string, number>>(new Map());

  const loadFullHistory = segment === "fills" || segment === "records";

  const lists = useInvoke(async () => {
    const startedAt = Date.now();
    pollStartedAtRef.current = startedAt;
    const ids = accounts
      .filter((a) => tradable.has(a.exchangeId))
      .map((a) => a.id);
    const dayStart = new Date();
    dayStart.setHours(0, 0, 0, 0);
    const todaySinceTs = dayStart.getTime();
    const [{ open, failedAccountIds }, records, fills, strategyRecords] = await Promise.all([
      fetchOpenOrdersSafe(ids),
      loadFullHistory
        ? api.listOrderRecords()
        : api.listOrderRecords({ sinceTs: todaySinceTs, limit: 200 }),
      loadFullHistory
        ? api.listOrderFills()
        : api.listOrderFills({ sinceTs: todaySinceTs }),
      api.listStrategyRecords(loadFullHistory ? 200 : 50).catch(() => null as StrategyRecord[] | null),
    ]);
    return { open, failedAccountIds, records, fills, strategyRecords, startedAt };
  }, [accounts, tradableKey, loadFullHistory]);

  const [openOrders, setOpenOrders] = useState<OrderInfo[]>([]);
  const [records, setRecords] = useState<OrderInfo[]>([]);
  const [fills, setFills] = useState<TradeInfo[]>([]);
  const [strategyRecords, setStrategyRecords] = useState<StrategyRecord[]>([]);
  const openOrdersRef = useRef<OrderInfo[]>(openOrders);
  const recordsRef = useRef<OrderInfo[]>(records);
  openOrdersRef.current = openOrders;
  recordsRef.current = records;

  useEffect(() => {
    if (!lists.data) return;
    const pollStartedAt = lists.data.startedAt || pollStartedAtRef.current;
    const restOpen = lists.data.open;
    const failedAccountIds = lists.data.failedAccountIds;
    const restRecords = lists.data.records;
    const wsTerminalAt = wsTerminalAtRef.current;
    const wsLatestByKey = wsLatestByKeyRef.current;
    const wsSeenAt = wsSeenAtRef.current;

    setOpenOrders((prev) =>
      mergeRestOpenOrders(
        prev,
        restOpen,
        wsTerminalAt,
        wsLatestByKey,
        pollStartedAt,
        failedAccountIds,
        wsSeenAt,
      ),
    );
    setRecords((prev) => {
      const merged = restRecords.map((r) => {
        const ws = lookupOrderMap(wsLatestByKey, r);
        if (ws && !shouldAcceptOrderUpdate(ws, r)) return ws;
        return r;
      });
      for (const p of prev) {
        const ws = lookupOrderMap(wsLatestByKey, p);
        const seenAt = ws ? lookupOrderMap(wsSeenAt, ws) : undefined;
        if (ws && seenAt !== undefined && seenAt >= pollStartedAt && !merged.some((m) => sameOrder(m, ws))) {
          merged.unshift(ws);
        }
      }
      return merged;
    });
    if (shouldApplyRestFills(pollStartedAt, lastWsFillTriggerAtRef.current)) {
      fillsGenRef.current += 1;
      setFills(lists.data.fills);
      if (lists.data.strategyRecords !== null) {
        setStrategyRecords(lists.data.strategyRecords);
      }
    }

    const cutoff = Date.now() - 5 * 60_000;
    for (const [k, ts] of wsTerminalAt) {
      if (ts < cutoff) wsTerminalAt.delete(k);
    }
    for (const [k, o] of wsLatestByKey) {
      const seen = wsSeenAt.get(k) ?? 0;
      if (Math.max(seen, o.updatedAt) < cutoff) {
        wsLatestByKey.delete(k);
        wsSeenAt.delete(k);
      }
    }
    for (const [k, ts] of wsSeenAt) {
      if (ts < cutoff) wsSeenAt.delete(k);
    }
  }, [lists.data]);

  // Upsert pushed `order://update` directly in memory (zero IPC storm);
  // debounce fills + strategyRecords refresh (500ms) only on fill transitions.
  const fillTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const fillsGenRef = useRef<number>(0);
  const unmountedRef = useRef<boolean>(false);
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
      const localRecords = recordsRef.current;
      const localOpenOrders = openOrdersRef.current;
      for (const o of batch) {
        const existing =
          lookupOrderMap(wsLatestByKey, o) ??
          localRecords.find((x) => sameOrder(x, o)) ??
          localOpenOrders.find((x) => sameOrder(x, o));
        const terminalTs = lookupOrderMap(wsTerminalAt, o);
        if (terminalTs !== undefined && !isTerminalOrderStatus(o.status)) {
          continue;
        }
        if (existing && orderFieldsEqual(existing, o)) {
          continue;
        }
        if (!shouldAcceptOrderUpdate(existing, o)) {
          continue;
        }
        acceptedBatch.push(o);
        const keys = [o.clientOrderId, o.orderId]
          .filter(Boolean)
          .map((id) => orderMapKey(o.accountId, id));
        for (const k of keys) {
          wsLatestByKey.set(k, o);
          wsSeenAt.set(k, now);
          if (isTerminalOrderStatus(o.status)) {
            wsTerminalAt.set(k, Math.max(now, o.updatedAt));
          }
        }
      }
      if (acceptedBatch.length > 0) {
        setRecords((prev) => applyOrderUpdates(prev, [], acceptedBatch).records);
        setOpenOrders((prev) => applyOrderUpdates([], prev, acceptedBatch).openOrders);
      }
    }

    if (
      sawFill ||
      acceptedBatch.some(
        (o) =>
          o.status === "filled" ||
          o.status === "partially_filled" ||
          o.filledQuantity > 0,
      )
    ) {
      lastWsFillTriggerAtRef.current = Date.now();
      if (fillTimerRef.current) clearTimeout(fillTimerRef.current);
      fillTimerRef.current = setTimeout(() => {
        fillTimerRef.current = null;
        const gen = ++fillsGenRef.current;
        void Promise.all([
          api.listOrderFills().then((next) => {
            if (!unmountedRef.current && gen === fillsGenRef.current) setFills(next);
          }),
          api.listStrategyRecords(200).then((next) => {
            if (!unmountedRef.current && gen === fillsGenRef.current) setStrategyRecords(next);
          }),
        ]).catch(() => {});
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

  const listsLoading = lists.loading && lists.data == null;
  const listsError = lists.error;

  // Manual refresh (F5.1a): the refresh button's loading reflects
  // ONLY a manual click — the 10s interval never sets it, and the
  // initial page load still goes through PageState (listsLoading),
  // not the button. A click sets the flag; the flag clears when the
  // fetch it started has actually run (loading true) and finished
  // (loading false). The seenLoading guard stops the flag clearing
  // in the same render as the click, before the fetch has started.
  const [manualRefreshing, setManualRefreshing] = useState(false);
  // Strategy instances (F4.1 + P12): O(1) lookup map prioritizing enabled
  // strategies and preserving a stable `strategyFor` reference for memoized children.
  const strategyPairsData = useStrategyStore((s) => s.pairs);
  const strategyPairsLoading = useStrategyStore((s) => s.loading);
  const refreshStrategyStore = useStrategyStore((s) => s.refresh);
  const refreshStrategies = useCallback(() => {
    void refreshStrategyStore();
  }, [refreshStrategyStore]);
  useEffect(() => {
    void refreshStrategyStore();
  }, [refreshStrategyStore]);
  const refreshAll = useCallback(() => {
    lists.refresh();
    refreshStrategies();
  }, [lists.refresh, refreshStrategies]);

  const manualSeenLoadingRef = useRef(false);
  const refreshManual = useCallback(() => {
    manualSeenLoadingRef.current = false;
    setManualRefreshing(true);
    refreshAll();
  }, [refreshAll]);
  useEffect(() => {
    if (!manualRefreshing) return;
    if (lists.loading || strategyPairsLoading) {
      manualSeenLoadingRef.current = true;
      return;
    }
    if (manualSeenLoadingRef.current) {
      manualSeenLoadingRef.current = false;
      setManualRefreshing(false);
    }
  }, [manualRefreshing, lists.loading, strategyPairsLoading]);

  const strategyByLeg = useMemo(
    () => buildStrategyByLegMap(strategyPairsData ?? []),
    [strategyPairsData],
  );
  const strategyFor = useCallback(
    (accountId: string, symbol: string): StrategyView | null =>
      strategyByLeg.get(`${accountId}:${normLegSymbol(symbol)}`) ?? null,
    [strategyByLeg],
  );

  const refreshLists = lists.refresh;
  useEffect(() => {
    const t = setInterval(() => {
      refreshLists();
      refreshStrategies();
    }, 10_000);
    return () => clearInterval(t);
  }, [refreshLists, refreshStrategies]);

  const names = useVenueStore((s) => s.names);
  const venueName = (id: string) => names[id] ?? id;

  // Position protection (PR-3.1.1): only exchanges whose backend
  // supports trading get the buttons.
  // Read books on demand via getState() so TradingPage never re-renders at 4Hz.
  const positionKeys = positions
    .filter((p) => tradable.has(p.adapterId))
    .map((p) => `${p.adapterId}:${p.symbol}`)
    .sort()
    .join(",");

  // Stream the books the close price needs (same page-owns-the-set
  // pattern as the Data page: leaving the page unsubscribes). The
  // backend diffs the set, so repeat calls are no-ops; the
  // strategy's own books are re-ensured by its runner each round.
  useEffect(() => {
    const keys = positionKeys
      ? positionKeys.split(",").map((pair) => {
          const idx = pair.indexOf(":");
          return { exchangeId: pair.slice(0, idx), symbol: pair.slice(idx + 1) };
        })
      : [];
    void api.setStreamSymbols(keys, "page:trading").catch(() => {});
  }, [positionKeys, tradableKey]);

  useEffect(() => {
    refreshStrategies();
  }, [positionKeys, refreshStrategies]);

  useEffect(
    () => () => {
      void api.setStreamSymbols([], "page:trading").catch(() => {});
    },
    [],
  );

  const [cancelingIds, setCancelingIds] = useState<Set<string>>(() => new Set());
  const cancelingRef = useRef<Set<string>>(new Set());
  const [closingStrategyId, setClosingStrategyId] = useState<string | null>(null);
  const closingStrategyRef = useRef<string | null>(null);

  const closeStrategy = async (strategyId: string) => {
    if (closingStrategyRef.current) return;
    closingStrategyRef.current = strategyId;
    setClosingStrategyId(strategyId);
    try {
      await api.closeStrategyPositions(strategyId);
    } catch (e) {
      toast.error(e instanceof Error ? e.message : String(e));
    } finally {
      closingStrategyRef.current = null;
      setClosingStrategyId(null);
      refreshAll();
    }
  };

  const cancel = async (order: OrderInfo) => {
    const key = orderMapKey(order.accountId, order.orderId || order.clientOrderId);
    if (cancelingRef.current.has(key)) return;
    cancelingRef.current.add(key);
    setCancelingIds((prev) => withSetMember(prev, key, true));
    try {
      const info = await api.cancelOrder(
        order.accountId,
        order.orderId || order.clientOrderId,
        order.symbol,
      );
      const sym = displaySymbol(info.symbol || order.symbol);
      const sideLabel = (info.side || order.side) === "buy" ? "买入" : "卖出";
      const qtyStr = fmtQty(info.quantity || order.quantity);
      const px = info.price ?? order.price;
      const pxStr = px != null ? ` @ ${fmtPrice(px)}` : "";
      const summary = `${sym} ${sideLabel} ${qtyStr}${pxStr}`;
      if (info.error) {
        toast.error(`${summary}：${info.error}`);
      } else if (
        info.status !== "canceled" &&
        info.status !== "filled" &&
        info.status !== "expired"
      ) {
        const st = STATUS_LABEL[info.status] ?? info.status;
        toast.error(`撤单未完成（当前${st}）：${summary}`);
      }
    } catch (e) {
      toast.error(`撤单失败：${e instanceof Error ? e.message : String(e)}`);
    } finally {
      cancelingRef.current.delete(key);
      setCancelingIds((prev) => withSetMember(prev, key, false));
      lists.refresh();
    }
  };

  /** Build the close target from a position, or null (with a toast)
   * when the book isn't fresh enough to price the close. */
  const askClose = (p: PositionRow): CloseTarget | null => {
    const book = useLiveStore.getState().books[`${p.adapterId}:${p.symbol}`];
    const price = bookFresh(book) ? closePrice(p, book) : null;
    if (price == null) {
      toast.error("盘口未就绪，无法平仓");
      return null;
    }
    return {
      accountId: p.accountId,
      adapterId: p.adapterId,
      symbol: p.symbol,
      side: p.side,
      qty: Math.abs(p.qty),
      price,
    };
  };

  return {
    positions,
    openOrders,
    records,
    fills,
    strategyRecords,
    tradable,
    labelOf,
    venueName,
    strategyFor,
    tradeAccounts,
    listsLoading,
    listsError,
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
