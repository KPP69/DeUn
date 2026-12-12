import { displaySymbol } from "../lib/symbol";
import { fmtPrice, fmtQty } from "../lib/format";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useInvoke } from "./useInvoke";
import { useVenueSchemas } from "./useVenueSchemas";
import { api } from "../lib/tauri";
import type { OrderBook, OrderInfo, StrategyRecord, StrategyView, TradeInfo } from "../lib/types";
import { useAccountStore } from "../store/useAccountStore";
import { sameOrder, useLiveStore } from "../store/useLiveStore";
import { pushConsoleLog } from "../store/useConsoleStore";
import { useVenueStore } from "../store/useVenueStore";

const isActiveOrderStatus = (st: string) =>
  st === "pending" || st === "submitted" || st === "open" || st === "partially_filled";

/**
 * H16: pure dual-key (`clientOrderId` OR `orderId`) order reducer.
 * Prevents ghost duplicate records and stuck open orders when an order
 * transitions from `orderId: ""` (initial submitted) to a venue-assigned `orderId`.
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

/** A trigger (TP/SL) order carries a trigger price. */
export function isTriggerOrder(o: OrderInfo): boolean {
  return o.triggerPx != null;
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
  const orders = open.filter(
    (o) => o.accountId === accountId && o.symbol === symbol && isTriggerOrder(o),
  );
  let tp: number | null = null;
  let sl: number | null = null;
  let tpCount = 0;
  let slCount = 0;
  for (const o of orders) {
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
export function bookFresh(book: OrderBook | undefined): boolean {
  return book != null && Date.now() - book.ts <= 10_000;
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
    if (!(n > 0)) {
      out[field] = `${field === "tp" ? "止盈" : "止损"}价必须是大于 0 的数字`;
      return null;
    }
    return n;
  };
  const tpNum = check(tp, "tp");
  const slNum = check(sl, "sl");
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

export function useTradingData() {
  const live = useLiveStore((s) => s.live);
  const orderUpdateSeq = useLiveStore((s) => s.orderUpdateSeq);
  const accounts = useAccountStore((s) => s.accounts);
  const positions: PositionRow[] = Object.values(live).flatMap((a) =>
    a.positions.map((p) => ({ ...p, accountId: a.accountId, adapterId: a.adapterId, currency: a.currency })),
  );
  const labelOf = (accountId: string) =>
    accounts.find((a) => a.id === accountId)?.label ?? accountId;

  const { schemas } = useVenueSchemas();
  const tradable = new Set(
    (schemas ?? [])
      .filter((s) => s.capabilities?.trading ?? s.supportsTrading)
      .map((s) => s.id),
  );
  const tradableKey = [...tradable].sort().join(",");
  const tradeAccounts = accounts.filter((a) => tradable.has(a.exchangeId));
  const lists = useInvoke(async () => {
    const ids = accounts
      .filter((a) => tradable.has(a.exchangeId))
      .map((a) => a.id);
    const [open, records, fills, strategyRecords] = await Promise.all([
      Promise.all(ids.map((id) => api.listOpenOrders(id))).then((l) => l.flat()),
      api.listOrderRecords(),
      api.listOrderFills(),
      api.listStrategyRecords(200).catch(() => [] as StrategyRecord[]),
    ]);
    return { open, records, fills, strategyRecords };
  }, [accounts, tradableKey]);

  const [openOrders, setOpenOrders] = useState<OrderInfo[]>([]);
  const [records, setRecords] = useState<OrderInfo[]>([]);
  const [fills, setFills] = useState<TradeInfo[]>([]);
  const [strategyRecords, setStrategyRecords] = useState<StrategyRecord[]>([]);

  useEffect(() => {
    if (!lists.data) return;
    setOpenOrders(lists.data.open);
    setRecords(lists.data.records);
    setFills(lists.data.fills);
    setStrategyRecords(lists.data.strategyRecords);
  }, [lists.data]);

  // Upsert pushed `order://update` directly in memory (zero IPC storm);
  // debounce fills + strategyRecords refresh (500ms) only on fill transitions.
  const fillTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => {
    const state = useLiveStore.getState();
    const batch = state.drainOrderUpdates();
    const sawFill = state.consumeOrderFillFlag();
    if (batch.length === 0 && !sawFill) return;

    if (batch.length > 0) {
      setRecords((prev) => applyOrderUpdates(prev, [], batch).records);
      setOpenOrders((prev) => applyOrderUpdates([], prev, batch).openOrders);
    }

    if (sawFill || batch.some((o) => o.status === "filled" || o.status === "partially_filled")) {
      if (fillTimerRef.current) clearTimeout(fillTimerRef.current);
      fillTimerRef.current = setTimeout(() => {
        fillTimerRef.current = null;
        void Promise.all([
          api.listOrderFills().then(setFills),
          api.listStrategyRecords(200).then(setStrategyRecords),
        ]).catch(() => {});
      }, 500);
    }
  }, [orderUpdateSeq]);

  useEffect(
    () => () => {
      if (fillTimerRef.current) clearTimeout(fillTimerRef.current);
    },
    [],
  );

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
  const manualSeenLoadingRef = useRef(false);
  const refreshManual = useCallback(() => {
    manualSeenLoadingRef.current = false;
    setManualRefreshing(true);
    lists.refresh();
  }, [lists.refresh]);
  useEffect(() => {
    if (!manualRefreshing) return;
    if (lists.loading) {
      manualSeenLoadingRef.current = true;
      return;
    }
    if (manualSeenLoadingRef.current) {
      manualSeenLoadingRef.current = false;
      setManualRefreshing(false);
    }
  }, [manualRefreshing, lists.loading]);

  // Strategy instances (F4.1 + P12): O(1) lookup map prioritizing enabled
  // strategies and preserving a stable `strategyFor` reference for memoized children.
  const strategies = useInvoke(() => api.listStrategies(), []);
  const strategyByLeg = useMemo(() => {
    const map = new Map<string, StrategyView>();
    const list = strategies.data ?? [];
    // Insert disabled first, enabled second so enabled strategies take precedence.
    for (const pass of [false, true]) {
      for (const v of list) {
        if (Boolean(v.enabled) !== pass) continue;
        if (v.mode === "auto" && !v.activeSymbol) continue;
        if (v.legA.accountId && v.legA.symbol) {
          map.set(`${v.legA.accountId}:${v.legA.symbol}`, v);
        }
        if (v.legB.accountId && v.legB.symbol) {
          map.set(`${v.legB.accountId}:${v.legB.symbol}`, v);
        }
      }
    }
    return map;
  }, [strategies.data]);
  const strategyFor = useCallback(
    (accountId: string, symbol: string): StrategyView | null =>
      strategyByLeg.get(`${accountId}:${symbol}`) ?? null,
    [strategyByLeg],
  );

  useEffect(() => {
    const t = setInterval(() => {
      lists.refresh();
      strategies.refresh();
    }, 10_000);
    return () => clearInterval(t);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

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
    const keys = positions
      .filter((p) => tradable.has(p.adapterId))
      .map((p) => ({ exchangeId: p.adapterId, symbol: p.symbol }));
    void api.setStreamSymbols(keys, "page:trading").catch(() => {});
    return () => {
      void api.setStreamSymbols([], "page:trading").catch(() => {});
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [positionKeys, tradableKey]);

  const [cancelingId, setCancelingId] = useState<string | null>(null);
  const [closingStrategyId, setClosingStrategyId] = useState<string | null>(null);

  const closeStrategy = async (strategyId: string) => {
    if (closingStrategyId) return;
    setClosingStrategyId(strategyId);
    try {
      await api.closeStrategyPositions(strategyId);
    } catch (e) {
      pushConsoleLog("error", "策略", e instanceof Error ? e.message : String(e));
    } finally {
      setClosingStrategyId(null);
      lists.refresh();
    }
  };

  const cancel = async (order: OrderInfo) => {
    setCancelingId(order.orderId || order.clientOrderId);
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
        pushConsoleLog("error", "交易", `${summary}：${info.error}`);
      } else if (info.status !== "canceled" && info.status !== "filled") {
        const st = STATUS_LABEL[info.status] ?? info.status;
        pushConsoleLog("error", "交易", `撤单未完成（当前${st}）：${summary}`);
      }
    } catch (e) {
      pushConsoleLog("error", "交易", `撤单失败：${e instanceof Error ? e.message : String(e)}`);
    } finally {
      setCancelingId(null);
      lists.refresh();
    }
  };

  /** Build the close target from a position, or null (with a toast)
   * when the book isn't fresh enough to price the close. */
  const askClose = (p: PositionRow): CloseTarget | null => {
    const price = closePrice(p, useLiveStore.getState().books[`${p.adapterId}:${p.symbol}`]);
    if (price == null) {
      pushConsoleLog("error", "交易", "盘口未就绪，无法平仓");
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
    refresh: lists.refresh,
    cancel,
    cancelingId,
    askClose,
    closeStrategy,
    closingStrategyId,
  };
}
