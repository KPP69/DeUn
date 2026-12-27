import { invoke as tauriInvoke } from "@tauri-apps/api/core";
import { listen, type UnlistenFn } from "@tauri-apps/api/event";
import type {
  AppInfo,
  AccountView,
  CredentialMap,
  OrderBook,
  AccountLive,
  LogEntry,
  RuntimeSnapshot,
  ProxyState,
  MarketInfo,
  CatalogRefresh,
  QuoteVenueResult,
  CatalogStatus,
  CommonSymbolRank,
  OrderInfo,
  TodayTradingSummary,
  TradeInfo,
  VenueSchema,
  LegRef,
  PairSignalBundle,
  StrategyPair,
  StrategyPairView,
  StrategyView,
  StrategyInstance,
  StrategyRecord,
  RotationSignalReport,
  SaveRotationStrategyInput,
  SaveStrategyInput,
  SaveStrategyResult,
  AutoPoolAnalysis,
  PremiumAnalysis,
} from "./types";

export type PlaceOrderInput = {
  accountId: string;
  symbol: string;
  side: string;
  orderType: string;
  quantity: number;
  price: number;
  reduceOnly?: boolean;
  triggerPx?: number;
  tpsl?: "tp" | "sl";
  isMarket?: boolean;
  triggerIsMarket?: boolean;
};

const FIELD_NAMES: Record<string, string> = {
  accountId: "账户",
  orderId: "订单号",
  clientOrderId: "客户端订单号",
  orderType: "订单类型",
  exchangeId: "交易所",
  symbol: "标的",
  quantity: "数量",
  price: "价格",
  side: "方向",
};

function describeInvokeError(command: string, err: unknown): string {
  const msg = err instanceof Error ? err.message : String(err);
  const missing = msg.match(/missing field `?([A-Za-z0-9_]+)`?/);
  if (msg.includes("invalid args input for command") && missing) {
    const field = missing[1];
    const label = FIELD_NAMES[field] ?? field;
    return `调用 ${command} 的参数不完整：缺少「${label}」（${field}）。请重试；如果一直出现，请把这条提示发给开发者`;
  }
  if (msg.includes("invalid args input for command")) {
    return `调用 ${command} 的参数不正确，可能是前后端字段不一致。请重试；如果一直出现，请把这条提示发给开发者`;
  }
  const unknown = msg.match(/unknown field `?([A-Za-z0-9_]+)`?/);
  if (unknown) {
    return `调用 ${command} 时传了后端不认识的字段 ${unknown[1]}，请更新到最新版本后重试`;
  }
  if (msg.includes("command not found")) {
    return `命令 ${command} 不存在，请更新到最新版本后重试`;
  }
  return msg;
}

async function invoke<T>(command: string, args?: Record<string, unknown>): Promise<T> {
  try {
    return await tauriInvoke<T>(command, args);
  } catch (e) {
    throw new Error(describeInvokeError(command, e));
  }
}

export const api = {
  getAppInfo: () => invoke<AppInfo>("get_app_info"),
  getRuntimeSnapshot: () => invoke<RuntimeSnapshot>("get_runtime_snapshot"),
  getProxy: () => invoke<ProxyState>("get_proxy"),
  setProxy: (url: string) => invoke<ProxyState>("set_proxy", { url }),
  getVenueSchemas: () => invoke<VenueSchema[]>("get_venue_schemas"),

  // Market catalog & streaming
  searchMarketInfo: (query: string, exchangeIds: string[]) =>
    invoke<MarketInfo[]>("search_market_info", { query, exchangeIds }),
  rankCommonSymbols: (exchangeA: string, exchangeB: string, kind: string) =>
    invoke<CommonSymbolRank[]>("rank_common_symbols", { exchangeA, exchangeB, kind }),
  refreshMarketCatalog: (exchangeIds: string[]) =>
    invoke<CatalogRefresh>("refresh_market_catalog", { exchangeIds }),
  refreshQuotes: (exchangeIds: string[], force: boolean) =>
    invoke<QuoteVenueResult[]>("refresh_quotes", { exchangeIds, force }),
  getCatalogStatus: () => invoke<CatalogStatus>("get_catalog_status"),
  setStreamSymbols: (
    keys: { exchangeId: string; symbol: string }[],
    owner?: string,
  ) => invoke<void>("set_stream_symbols", { keys, owner }),

  // Orders & fills
  placeOrder: (input: PlaceOrderInput) => invoke<OrderInfo>("place_order", { input }),
  placeTpslPair: (sl: PlaceOrderInput, tp: PlaceOrderInput) =>
    invoke<OrderInfo[]>("place_tpsl_pair", { sl, tp }),
  closeStrategyPositions: (strategyId: string) =>
    invoke<string>("close_strategy_positions", { strategyId }),
  cancelOrder: (accountId: string, orderId: string, symbol: string) =>
    invoke<OrderInfo>("cancel_order", { accountId, orderId, symbol }),
  listOpenOrders: (accountId: string) =>
    invoke<OrderInfo[]>("list_open_orders", { accountId }),
  listOrderRecords: (opts?: { limit?: number; sinceTs?: number }) => {
    const args: { limit?: number; sinceTs?: number } = {};
    if (opts?.limit !== undefined) args.limit = opts.limit;
    if (opts?.sinceTs !== undefined) args.sinceTs = opts.sinceTs;
    return invoke<OrderInfo[]>("list_order_records", args);
  },
  listOrderFills: (opts?: { limit?: number; sinceTs?: number }) => {
    const args: { limit?: number; sinceTs?: number } = {};
    if (opts?.limit !== undefined) args.limit = opts.limit;
    if (opts?.sinceTs !== undefined) args.sinceTs = opts.sinceTs;
    return invoke<TradeInfo[]>("list_order_fills", args);
  },
  getTodayTradingSummary: (startMs: number) =>
    invoke<TodayTradingSummary>("get_today_trading_summary", { startMs }),

  // Strategies & AB-leg Pair Containers
  listStrategies: () => invoke<StrategyView[]>("list_strategies"),
  listStrategyPairs: () => invoke<StrategyPairView[]>("list_strategy_pairs"),
  createStrategyPair: (legA: LegRef, legB: LegRef) =>
    invoke<StrategyPair>("create_strategy_pair", { legA, legB }),
  setPairEnabled: (pairId: string, enabled: boolean) =>
    invoke<StrategyPair>("set_pair_enabled", { pairId, enabled }),
  deleteStrategyPair: (pairId: string) =>
    invoke<StrategyPair>("delete_strategy_pair", { pairId }),
  analyzePairSignals: (pairId: string) =>
    invoke<PairSignalBundle>("analyze_pair_signals", { pairId }),
  listStrategyRecords: (limit?: number) =>
    invoke<StrategyRecord[]>("list_strategy_records", limit != null ? { limit } : {}),
  saveStrategy: (input: SaveStrategyInput) =>
    invoke<SaveStrategyResult>("save_strategy", { input }),
  setStrategyEnabled: (id: string, enabled: boolean) =>
    invoke<StrategyInstance>("set_strategy_enabled", { id, enabled }),
  deleteStrategy: (id: string) =>
    invoke<StrategyInstance>("delete_strategy", { id }),
  disableAllStrategies: () => invoke<number>("disable_all_strategies"),
  analyzePremium: (pairKey: string, hours: number, feesBps: number) =>
    invoke<PremiumAnalysis>("analyze_premium", { pairKey, hours, feesBps }),
  analyzeAutoPool: (strategyId: string) =>
    invoke<AutoPoolAnalysis>("analyze_auto_pool", { strategyId }),
  saveRotationStrategy: (input: SaveRotationStrategyInput) =>
    invoke<SaveStrategyResult>("save_rotation_strategy", { input }),
  analyzeRotationSignals: (strategyId: string) =>
    invoke<RotationSignalReport>("analyze_rotation_signals", { strategyId }),

  // Accounts & vault
  listAccounts: () => invoke<AccountView[]>("list_accounts"),
  createAccount: (
    label: string,
    exchangeId: string,
    credentials: CredentialMap,
    makerFeePct?: number,
    takerFeePct?: number,
  ) =>
    invoke<AccountView>("create_account", {
      label,
      exchangeId,
      credentials,
      makerFeePct,
      takerFeePct,
    }),
  updateAccount: (
    id: string,
    label: string,
    exchangeId: string,
    credentials: CredentialMap | null,
    makerFeePct?: number,
    takerFeePct?: number,
  ) =>
    invoke<AccountView>("update_account", {
      id,
      label,
      exchangeId,
      credentials,
      makerFeePct,
      takerFeePct,
    }),
  deleteAccount: (id: string) => invoke<void>("delete_account", { id }),
  getVaultStatus: () => invoke<string | null>("get_vault_status"),
  connectAccount: (id: string) => invoke<AccountLive>("connect_account", { id }),
  disconnectAccount: (id: string) => invoke<void>("disconnect_account", { id }),
  listAccountLive: () => invoke<AccountLive[]>("list_account_live"),
};

export function onBooks(cb: (books: OrderBook[]) => void): Promise<UnlistenFn> {
  return listen<OrderBook[]>("market://books", (e) => cb(e.payload));
}
export function onCatalogUpdated(cb: () => void): Promise<UnlistenFn> {
  return listen("catalog://updated", () => cb());
}
export function onAccountLive(cb: (a: AccountLive) => void): Promise<UnlistenFn> {
  return listen<AccountLive>("account://live", (e) => cb(e.payload));
}
export function onOrderUpdate(cb: (o: OrderInfo) => void): Promise<UnlistenFn> {
  return listen<OrderInfo>("order://update", (e) => cb(e.payload));
}
export function onLog(cb: (l: LogEntry) => void): Promise<UnlistenFn> {
  return listen<LogEntry>("app://log", (e) => cb(e.payload));
}
