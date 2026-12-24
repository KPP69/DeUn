import type { AccountView } from "./generated/AccountView";
import type { AppInfo } from "./generated/AppInfo";
import type { ArbiterCandidate as GeneratedArbiterCandidate } from "./generated/ArbiterCandidate";
import type { AutoPoolAnalysis } from "./generated/AutoPoolAnalysis";
import type { AutoPoolEntry } from "./generated/AutoPoolEntry";
import type { CatalogRefresh } from "./generated/CatalogRefresh";
import type { CatalogStatus } from "./generated/CatalogStatus";
import type { CommonSymbolRank as GeneratedCommonSymbolRank } from "./generated/CommonSymbolRank";
import type { LegRef } from "./generated/LegRef";
import type { LogEntry } from "./generated/LogEntry";
import type { MakerLegMode } from "./generated/MakerLegMode";
import type { PairArbiterAnchor } from "./generated/PairArbiterAnchor";
import type { PairArbiterReport as GeneratedPairArbiterReport } from "./generated/PairArbiterReport";
import type { PairSignalBundle as GeneratedPairSignalBundle } from "./generated/PairSignalBundle";
import type { PremiumAnalysis } from "./generated/PremiumAnalysis";
import type { ProofItem } from "./generated/ProofItem";
import type { ProxyState } from "./generated/ProxyState";
import type { QuoteVenueResult } from "./generated/QuoteVenueResult";
import type { RotationLiveSummary } from "./generated/RotationLiveSummary";
import type { RotationParams } from "./generated/RotationParams";
import type { RotationSignalReport } from "./generated/RotationSignalReport";
import type { RotationSignalRow } from "./generated/RotationSignalRow";
import type { SpreadLiveSummary } from "./generated/SpreadLiveSummary";
import type { SpreadParams } from "./generated/SpreadParams";
import type { StrategyLeaderSummary } from "./generated/StrategyLeaderSummary";
import type { StrategyRecord } from "./generated/StrategyRecord";
import type { StrategyView as GeneratedStrategyView } from "./generated/StrategyView";
import type { TriggerTier } from "./generated/TriggerTier";
import type { VenueCapabilities } from "./generated/VenueCapabilities";
import type { VenueCatalogStatus } from "./generated/VenueCatalogStatus";
import type { VenueSchema } from "./generated/VenueSchema";
import type { VenueSchemaField } from "./generated/VenueSchemaField";

export type {
  AccountView,
  AppInfo,
  AutoPoolAnalysis,
  AutoPoolEntry,
  CatalogRefresh,
  CatalogStatus,
  LegRef,
  LogEntry,
  MakerLegMode,
  PairArbiterAnchor,
  PremiumAnalysis,
  ProofItem,
  ProxyState,
  QuoteVenueResult,
  RotationLiveSummary,
  RotationParams,
  RotationSignalReport,
  RotationSignalRow,
  SpreadLiveSummary,
  SpreadParams,
  StrategyLeaderSummary,
  StrategyRecord,
  TriggerTier,
  VenueCapabilities,
  VenueCatalogStatus,
  VenueSchema,
  VenueSchemaField,
};

/** Credential values keyed by the field keys of the backend venue
 * schemas (`get_venue_schemas`); the frontend holds no field table. */
export type CredentialMap = Record<string, string | number>;

/** One price level of an order book: [price, quantity]. */
type PriceLevel = [number, number];

export type OrderBook = { adapterId: string; symbol: string; bids: PriceLevel[]; asks: PriceLevel[]; ts: number };

type LivePosition = {
  symbol: string;
  side: string;
  qty: number;
  entryPrice: number;
  markPrice: number;
  unrealizedPnl: number;
  liquidationPrice?: number | null;
  marginUsed?: number | null;
  isIsolated?: boolean | null;
  leverage?: number | null;
  cumFundingUsd?: number | null;
};

/** Latest in-memory books + account states + recent logs, fetched once
 * on load so a refresh shows numbers instantly. */
export type RuntimeSnapshot = { books: OrderBook[]; live: AccountLive[]; logs: LogEntry[] };

export type AccountLive = {
  accountId: string;
  adapterId: string;
  /** "connecting" | "connected" | "error" | "disconnected" */
  status: string;
  latencyMs: number | null;
  equityUsd: number;
  /** Free margin, or null when the venue does not report it — never a fake 0. */
  availableUsd: number | null;
  pnlUsd: number | null;
  currency: string;
  positions: LivePosition[];
  error: string | null;
  /** "ws" | "rest" — where this snapshot came from (Phase 3.3) */
  source: "ws" | "rest";
  /** true while the account WS is down or silent: REST fallback (Phase 3.3) */
  degraded: boolean;
  /** Shared wallet identifier for cross-venue equity deduplication (e.g. HL + Entropy). */
  walletKey?: string | null;
  ts: number;
};

/** One standardized market row from the bulk catalog. `null`
 * means the exchange has no public source for that field (e.g. max leverage
 * or funding interval unavailable from public endpoints, which also leaves
 * the 1h rate and APR null). Bid/ask come only from a real order book;
 * a `null` here only means the per-symbol fill failed for that row. */
export type MarketInfo = {
  exchangeId: string;
  symbol: string;
  baseSymbol: string;
  settlementCurrency: string;
  maxLeverage: number | null;
  maintenanceMarginFraction?: number | null;
  tickSize: number | null;
  stepSize: number | null;
  minNotional: number | null;
  bidPx: number | null;
  askPx: number | null;
  midPx: number | null;
  markPx: number | null;
  indexPx: number | null;
  fundingRateRaw: number | null;
  nextFundingRate?: number | null;
  fundingIntervalHours: number | null;
  funding1h: number | null;
  fundingApr: number | null;
  nextFundingTime: number | null;
  volume24hUsd: number | null;
  openInterestUsd: number | null;
  change24h: number | null;
  /** When the quote fields were last written, unix ms (PR-B1); null
   * until the first bulk or quote refresh (e.g. after a restart). */
  quoteAt: number | null;
  updatedAt: number;
};

/** Canonical order status (snake_case wire names). */
export type OrderStatus =
  | "pending"
  | "submitted"
  | "open"
  | "partially_filled"
  | "filled"
  | "rejected"
  | "canceled"
  | "expired"
  | "failed"
  | "unresolved";

/** Canonical order record (phase 5A §3/§4). */
export type OrderInfo = {
  orderId: string;
  clientOrderId: string;
  exchangeId: string;
  accountId: string;
  symbol: string;
  side: string;
  orderType: string;
  status: OrderStatus;
  price: number | null;
  quantity: number;
  filledQuantity: number;
  remainingQuantity: number;
  averageFillPrice: number | null;
  error: string | null;
  /** Trigger price for TP/SL orders, null otherwise. */
  triggerPx: number | null;
  /** Trigger purpose: "tp" | "sl", null for non-trigger orders. */
  tpsl: string | null;
  /** Whether the order can only reduce an existing position. */
  reduceOnly?: boolean;
  /** Whether the order is a position-scoped TP/SL trigger. */
  isPositionTpsl?: boolean;
  /** Where the order came from: "manual", or "strategy:<id>". */
  origin: string;
  createdAt: number;
  updatedAt: number;
};

/** One fill of an order. */
export type TradeInfo = {
  tradeId: string;
  exchangeId: string;
  orderId: string;
  clientOrderId: string;
  accountId: string;
  symbol: string;
  side: string;
  price: number;
  quantity: number;
  fee: number | null;
  feeCurrency: string | null;
  timestamp: number;
};


/** Mean-reversion spread defaults (aligned with Rust backend & docs/STRATEGIES.md). */
export const DEFAULT_PARAMS: SpreadParams = {
  midlineBps: 0,
  upperBps: 10,
  lowerBps: 10,
  persistSec: 1,
  takeFraction: 0.5,
  feeBpsA: 0,
  feeBpsB: 0,

  marginPerLegUsd: 10,
  leverageA: 1,
  leverageB: 1,
  orderSliceFrac: 0.5,

  maxConsecutiveFailures: 3,
  inventoryScaleBps: 5,
  inventoryFloorFrac: 0,
  legSlippageBps: 15,
  hedgeSlippageBps: 20,
  cooldownSec: 10,
  maxPriceDiffBps: 500,
  autoPoolSize: 200,
  autoMinUpperBps: 4,
  autoMinLowerBps: 4,
};

export const PARAM_KEYS = Object.keys(DEFAULT_PARAMS) as (keyof SpreadParams)[];

/** Funding-hedge rotation defaults (aligned with Rust backend & docs/STRATEGIES.md). */
export const DEFAULT_ROTATION_PARAMS: RotationParams = {
  marginPerLegUsd: 1000,
  autoPoolSize: 200,
  basisWindowHours: 4,
  makerLegMode: "AutoLowFee",
  minAprPct: 0,
  cooldownSeconds: 60,
  minCorridorPct: 3.0,
  protectLiqBufferPct: 1.0,
  entryEdgeBps: 2.0,
  exitEdgeBps: 2.0,
  timingTimeoutMin: 30,
  orderSlippageBps: 10,
  tpBufferBps: 1.0,
  takeProfitMinUsd: 0,
  protectOrders: true,
};

export type RotationNumericParamKey = Exclude<
  keyof RotationParams,
  "makerLegMode" | "protectOrders"
>;

export type SaveRotationStrategyInput = {
  id?: string | null;
  pairId?: string | null;
  legA: LegRef;
  legB: LegRef;
  params: RotationParams;
  enabled: boolean;
  recordOnly: boolean;
};

export type RotationFormValues = {
  id: string | null;
  pairId?: string | null;
  legA: LegRef;
  legB: LegRef;
  params: Record<RotationNumericParamKey, string>;
  makerLegMode: MakerLegMode;
  protectOrders: boolean;
  enabled: boolean;
  recordOnly: boolean;
};


/** Native wire symbol for a display name, driven by backend `VenueSchema.symbolPrefix`. */
export const toNativeSymbol = (
  exchangeId: string,
  display: string,
  schemas?: VenueSchema[] | null,
) => {
  const prefix = schemas?.find((s) => s.id === exchangeId)?.symbolPrefix;
  if (prefix && !display.startsWith(prefix)) {
    return `${prefix}${display}`;
  }
  return display;
};

export type StrategyInstance = {
  id: string;
  pairId?: string | null;
  kind: string;
  mode?: "manual" | "auto";
  activeSymbol?: string | null;
  legA: LegRef;
  legB: LegRef;
  params: SpreadParams;
  rotationParams?: RotationParams | null;
  enabled: boolean;
  /** Record-only (calibration): sample the books, never order. */
  recordOnly: boolean;
  createdAt: number;
};

/** One instance plus its live view state (backed by `ts-rs` `generated/StrategyView`). */
export type StrategyView = Omit<GeneratedStrategyView, "mode"> & {
  mode?: "manual" | "auto";
};

export type SaveStrategyInput = {
  id?: string | null;
  pairId?: string | null;
  kind: string;
  mode?: "manual" | "auto";
  legA: LegRef;
  legB: LegRef;
  params: SpreadParams;
  enabled: boolean;
  recordOnly: boolean;
};

export type SaveStrategyResult = { instance: StrategyInstance; warning: string | null };

/** The form values a strategy save needs. */
export type StrategyFormValues = {
  id: string | null;
  pairId?: string | null;
  kind: string;
  mode: "manual" | "auto";
  legA: LegRef;
  legB: LegRef;
  params: Record<keyof SpreadParams, string>;
  enabled: boolean;
  recordOnly: boolean;
};

/** What a strategy save returns: the field errors, or the backend
 * warning (null when the save is clean), or null when the API call
 * itself failed. */
export type SaveOutcome =
  | { ok: true; warning: string | null; savedId?: string }
  | { ok: false; errors: Record<string, string> }
  | null;

/** Persisted AB-leg strategy pair container. */
export type StrategyPair = {
  id: string;
  legA: LegRef;
  legB: LegRef;
  masterEnabled: boolean;
  createdAt: number;
};

/** AB-leg pair container with child strategies and live Position Lease telemetry. */
export const STRATEGY_KIND_LABELS: Record<string, string> = {
  spread: "价差均值回归",
  rotation: "费率对冲轮换",
};

export const STRATEGY_KIND_SHORT: Record<string, string> = {
  spread: "均值回归",
  rotation: "费率轮换",
};

export function strategyKindLabel(kind: string): string {
  return STRATEGY_KIND_LABELS[kind] ?? kind;
}

export function strategyKindShort(kind: string): string {
  return STRATEGY_KIND_SHORT[kind] ?? kind;
}

export type StrategyPairView = StrategyPair & {
  leaseOwnerStrategyId: string | null;
  leaseOwnerKind: string | null;
  leaseSymbol: string | null;
  persistedActiveSymbol?: string | null;
  strategies: StrategyView[];
};

export type CommonSymbolRank = Omit<GeneratedCommonSymbolRank, "volume24hUsd"> & {
  volume24hUsd: number | null;
};

export type ArbiterCandidate = Omit<
  GeneratedArbiterCandidate,
  "tier" | "nativeTab" | "expectedHoldHours" | "rVol" | "rProfit"
> & {
  tier: "P" | "A" | "B" | "C" | "D" | string;
  nativeTab: "spread" | "rotation" | string;
  expectedHoldHours: number | null;
  rVol: number | null;
  rProfit: number | null;
};

export type PairArbiterReport = Omit<GeneratedPairArbiterReport, "rows" | "tierDRows"> & {
  rows: ArbiterCandidate[];
  tierDRows: ArbiterCandidate[];
};

export type PairSignalBundle = Omit<GeneratedPairSignalBundle, "pair" | "arbiter"> & {
  pair: StrategyPairView;
  arbiter: PairArbiterReport;
};
