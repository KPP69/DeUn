export type AppInfo = { name: string; version: string; dataDir: string; dbPath: string; portable: boolean };

/** Account metadata as returned by the Rust backend. Never contains secrets. */
export type AccountView = {
  id: string;
  label: string;
  exchangeId: string;
  maskedIdentifier: string;
  createdAt: number;
  updatedAt: number;
  status: string;
  credentialConfigured: boolean;
  makerFeePct: number;
  takerFeePct: number;
};

/** Credential values keyed by the field keys of the backend venue
 * schemas (`get_venue_schemas`); the frontend holds no field table. */
export type CredentialMap = Record<string, string | number>;

/** One credential field as the backend venue schema defines it
 * (Phase 2, I10). The account form renders exactly this. */
export type VenueSchemaField = {
  key: string;
  label: string;
  kind: "text" | "password" | "number";
  required: boolean;
  min?: number;
  max?: number;
  forbidden?: number[];
  hint?: string;
};

/** Per-venue runtime capabilities reported by `get_venue_schemas`. */
type VenueCapabilities = {
  trading: boolean;
  triggerOrders: boolean;
  triggerLimitOrders?: boolean;
  accountWs: boolean;
  setLeverage?: boolean;
  wsTrading?: boolean;
  isolatedMarginOnly?: boolean;
  postOnlyOrders?: boolean;
  atomicTpslPair?: boolean;
  nativeLiquidationPrice?: boolean;
  serverTimeEndpoint?: boolean;
  marketTriggerSlippageBps?: number;
  maxPositionTpslGroups?: number;
};

/** One venue's form definition from `get_venue_schemas`. */
export type VenueSchema = {
  id: string;
  name: string;
  note?: string;
  /** Optional native wire symbol prefix declared by the backend venue registry. */
  symbolPrefix?: string;
  capabilities: VenueCapabilities;
  fields: VenueSchemaField[];
};

/** One price level of an order book: [price, quantity]. */
type PriceLevel = [number, number];

export type OrderBook = { adapterId: string; symbol: string; bids: PriceLevel[]; asks: PriceLevel[]; ts: number };

type LivePosition = { symbol: string; side: string; qty: number; entryPrice: number; markPrice: number; unrealizedPnl: number };

/** One runtime log line pushed by the Rust backend for the console drawer. */
export type LogEntry = {
  level: "debug" | "info" | "warn" | "error" | string;
  source: string;
  message: string;
  ts: number;
};

/** Latest in-memory books + account states + recent logs, fetched once
 * on load so a refresh shows numbers instantly. */
export type RuntimeSnapshot = { books: OrderBook[]; live: AccountLive[]; logs: LogEntry[] };

/** Proxy configuration: the user-set value plus what is actually in effect. */
export type ProxyState = { custom: string | null; effective: string | null };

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
  tickSize: number | null;
  stepSize: number | null;
  minNotional: number | null;
  bidPx: number | null;
  askPx: number | null;
  midPx: number | null;
  markPx: number | null;
  indexPx: number | null;
  fundingRateRaw: number | null;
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

/** Result of a manual catalog refresh: cached rows + refresh timestamp. */
export type CatalogRefresh = { count: number; updatedAt: number };

/** Per-venue result of a batch quote refresh (PR-B1). */
export type QuoteVenueResult = { exchangeId: string; ok: boolean; rows: number; error: string | null };

/** Per-venue catalog status (PR-0.3): row count, newest row time, last error. */
type VenueCatalogStatus = { exchangeId: string; updatedAt: number | null; rows: number; error: string | null };
export type CatalogStatus = { venues: VenueCatalogStatus[]; logDir: string; dataDir: string };

/** Ranked common symbol across two exchanges (`rank_common_symbols`). */
export type CommonSymbolRank = {
  baseSymbol: string;
  symbolA: string;
  symbolB: string;
  spreadBps: number;
  maxLeverageA: number | null;
  maxLeverageB: number | null;
  maxLeverage: number | null;
  priceA: number | null;
  priceB: number | null;
  volume24hUsd: number;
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

/** Spread strategy (Phase 3.1): one leg = one account row. HL main
 * and Entropy are two rows of the same wallet. */
export type LegRef = { accountId: string; exchangeId: string; symbol: string };


/** Mean-reversion spread parameters (all bps unless noted). */
export type SpreadParams = {
  midlineBps: number;
  upperBps: number;
  lowerBps: number;
  persistSec: number;
  takeFraction: number;
  feeBpsA: number;
  feeBpsB: number;

  /** Margin per leg, USD. */
  marginPerLegUsd: number;
  leverageA: number;
  leverageB: number;
  /** Strategy 1 (`spread`) single-order opening/adding fraction of total cap (`margin * eff_lev`), (0, 1], default 0.5. */
  orderSliceFrac?: number;

  /** Auto-disable this strategy after N consecutive order failures (0 = off). */
  maxConsecutiveFailures?: number;
  /** Advanced mean-reversion parameters (optional, backend defaults apply). */
  inventoryScaleBps?: number;
  inventoryFloorFrac?: number;
  legSlippageBps?: number;
  hedgeSlippageBps?: number;
  cooldownSec?: number;
  /** Maximum cross-venue price deviation in bps (default 500 = 5%). */
  maxPriceDiffBps?: number;
  /** Maximum common symbols recorded concurrently in Auto mode (default 200, 0–200; 0 = full recording up to 200). */
  autoPoolSize?: number;
  /** Auto-mode minimum upper p90 net space in bps (default 4; 0 falls back to 4). */
  autoMinUpperBps?: number;
  /** Auto-mode minimum lower p90 net space in bps (default 4; 0 falls back to 4). */
  autoMinLowerBps?: number;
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

export type MakerLegMode = "AutoLowFee" | "LegA" | "LegB" | "BothMaker" | "None";

export type RotationParams = {
  marginPerLegUsd: number;
  autoPoolSize: number;
  basisWindowHours: number;
  makerLegMode: MakerLegMode;
  minAprPct: number;
  cooldownSeconds: number;
  minCorridorPct: number;
  protectLiqBufferPct: number;
  entryEdgeBps: number;
  exitEdgeBps: number;
  timingTimeoutMin: number;
  orderSlippageBps: number;
  tpBufferBps: number;
  takeProfitMinUsd: number;
  protectOrders: boolean;
};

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

export type RotationSignalRow = {
  symbol: string;
  legASymbol: string;
  legBSymbol: string;
  direction: string;
  directionLabel: string;
  tradable: boolean;
  blockReasons: string[];
  rankScore: number;
  rateA1hBps: number;
  rateB1hBps: number;
  grossSpread1hBps: number;
  grossAprPct: number;
  netAprPct: number;
  nextAprPct: number | null;
  nextFundingTimeMs: number | null;
  roundTripFeeBps: number;
  breakevenHours: number | null;
  floorRateWarning: boolean;
  markPx: number;
  safeLeverage: number;
  corridorPct: number;
  closeCorridorPct: number;
  upperLiqPx: number;
  lowerLiqPx: number;
  targetNotionalUsd: number;
  targetQty: number;
  basisBps: number | null;
  rawBasisBps?: number | null;
  depthCostBps: number | null;
  volume24hUsd: number | null;
  makerLegLabel: string;
  recvNextFundingMs?: number | null;
  payNextFundingMs?: number | null;
  elasticTpBps?: number;
  autoHoldMin?: number;
  autoHoldMax?: number;
  autoMakerTimeoutSec?: number;
  volumeScore?: number;
  fundingScore?: number;
  autoDepthCapBps?: number;
  expectedNetUsd?: number;
  effectiveCostBps?: number;
  stressCostBps?: number;
  optimalQtyRatio?: number;
  optimalHoldHours?: number;
  diffusionHorizonHours?: number;
  expectedNetBps?: number;
  hasFreshBook?: boolean;
};

export type RotationSignalReport = {
  exchangeA: string;
  exchangeB: string;
  totalCommon: number;
  tradableCount: number;
  bestSymbol: string | null;
  generatedAtMs: number;
  rows: RotationSignalRow[];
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

/** One instance plus its live view state (Phase 3.1, commit 2). */
export type RotationLiveSummary = {
  phase: string;
  accruedFundingUsd: number;
  openedAtMs?: number | null;
  netAprPct?: number | null;
  nextFundingTimeMs?: number | null;
  rateA1hBps?: number | null;
  rateB1hBps?: number | null;
  corridorLowerPx?: number | null;
  corridorUpperPx?: number | null;
};

export type StrategyView = StrategyInstance & {
  lastEvalMs: number | null;
  lastError: string | null;
  statusPhase?: string;
  statusNote?: string | null;
  ordersPlaced: number;
  rotationLive?: RotationLiveSummary | null;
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

export type TriggerTier = {
  bandwidth: number;
  perDay: number;
  sellPerDay: number;
  buyPerDay: number;
};

/** One ranked row in the Auto-pool 24h calibration table. */
export type AutoPoolEntry = {
  rank: number | null;
  symbol: string;
  pairKey: string;
  minutes: number;
  samples: number;
  isWarmup: boolean;
  midlineBps: number | null;
  upperBps: number | null;
  lowerBps: number | null;
  rtRoomBps: number | null;
  sellMinPerDay: number;
  buyMinPerDay: number;
  minFreqPerDay: number;
  spaceScore: number;
  freqScore: number;
  totalScore: number;
  upperOk: boolean;
  lowerOk: boolean;
  drifting?: boolean;
  driftBps?: number;
  qualified: boolean;
  isTopHit: boolean;
  tiers: TriggerTier[];
};

/** Auto-pool 24h calibration ranking (`analyze_auto_pool`). */
export type AutoPoolAnalysis = {
  feesBps: number;
  minUpperBps: number;
  minLowerBps: number;
  windowHours: number;
  totalPool: number;
  readyCount: number;
  warmupCount: number;
  qualifiedCount: number;
  entries: AutoPoolEntry[];
};

/** Completed strategy round record (`list_strategy_records`). */
export type StrategyRecord = {
  id: string;
  strategyId: string;
  strategyKind: string;
  symbol: string;
  exchangeA: string;
  exchangeB: string;
  openedAt: number;
  closedAt: number;
  notionalUsd: number;
  feeUsd: number;
  netPnlUsd: number;
  returnPct: number;
  closeReason: string;
};

/** Mean-reversion calibration result (analyze_premium). */
export type PremiumAnalysis = {
  minutes: number;
  samples: number;
  midline: number;
  upper: number;
  lower: number;
  triggerPerDay: TriggerTier[];
  warnings: string[];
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

export type ProofItem = {
  label: string;
  value: string;
  tone: "neutral" | "up" | "down" | "warn" | "info" | string;
};

export type ArbiterCandidate = {
  strategyId: string;
  strategyKind: string;
  symbol: string;
  directionLabel: string;
  tier: "P" | "A" | "B" | "C" | "D" | string;
  rank: number | null;
  actionableNow: boolean;
  expectedNetUsd: number;
  requiredMarginUsd: number;
  expectedHoldHours: number;
  expectedVolumeUsd: number;
  rVol: number;
  rProfit: number;
  sVol: number;
  sProfit: number;
  compositeScore: number;
  triggerSummary: string;
  statusLabel: string;
  blockReason: string | null;
  proofItems: ProofItem[];
  nativeTab: "spread" | "rotation" | string;
};

export type StrategyLeaderSummary = {
  strategyKind: string;
  strategyId: string;
  symbol: string;
  rVol: number;
  rProfit: number;
  compositeScore: number;
};

export type PairArbiterAnchor = {
  activeStrategyCount: number;
  mVol: number;
  mProfit: number;
  strategyLeaders: StrategyLeaderSummary[];
};

export type PairArbiterReport = {
  pairId: string;
  exchangeA: string;
  exchangeB: string;
  masterEnabled: boolean;
  leaseOwnerStrategyId: string | null;
  leaseOwnerKind: string | null;
  leaseSymbol: string | null;
  dispatchStatus: string;
  anchor: PairArbiterAnchor;
  rows: ArbiterCandidate[];
  tierDRows: ArbiterCandidate[];
  generatedAtMs: number;
};

export type PairSignalBundle = {
  pair: StrategyPairView;
  arbiter: PairArbiterReport;
  spreadAuto: AutoPoolAnalysis | null;
  spreadManual: PremiumAnalysis | null;
  spreadStrategyId: string | null;
  spreadMode: string | null;
  spreadLegsLabel: string | null;
  rotationReport: RotationSignalReport | null;
  rotationStrategyId: string | null;
};
