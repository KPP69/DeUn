use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderRequest {
    pub exchange_id: String,
    pub account_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: Option<f64>,
    pub client_order_id: Option<String>,
    /// Reduce-only: the order may only shrink the position, never
    /// grow or flip it. The strategy runner's fill-balancing orders
    /// set it; manual orders never do.
    #[serde(default)]
    pub reduce_only: bool,
    /// Trigger (TP/SL) order: when set, the order is a trigger order
    /// whose trigger price is this value (the wire "t" is the trigger
    /// variant and grouping is "positionTpsl"). `price` stays the
    /// reference / worst-acceptable price — the frontend sends it
    /// equal to the trigger price.
    #[serde(default)]
    pub trigger_px: Option<f64>,
    /// Trigger purpose: "tp" (take profit) or "sl" (stop loss).
    /// Required when `trigger_px` is set, ignored otherwise.
    #[serde(default)]
    pub tpsl: Option<String>,
    /// After the trigger fires, execute at market. Defaults to true
    /// when a trigger is set (resolved in the adapter).
    #[serde(default)]
    pub is_market: Option<bool>,
    /// Explicit trigger execution mode (`Some(true)` = market, `Some(false)` = limit).
    #[serde(default)]
    pub trigger_is_market: Option<bool>,
    /// Optional slippage buffer in bps for market-trigger protection prices (default 500 bps).
    #[serde(default)]
    pub trigger_slippage_bps: Option<i64>,
    /// Optional absolute UTC millisecond expiry for non-reduce-only entry orders
    /// on venues supporting native order TTL (`VenueCapabilities::order_ttl`).
    #[serde(default)]
    pub expires_after_ms: Option<i64>,
}

/// Tick-aligned, finite, strictly positive order price.
///
/// The inner `f64` is private so callers cannot forge an unaligned price; all
/// values pass through `rust_decimal` alignment (`crate::core::precision`).
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub struct AlignedPrice(f64);

impl AlignedPrice {
    /// Align `raw` to `tick` according to `is_buy` and `order_type` (`"ioc"` /
    /// `"market"` use aggressive taker rounding; passive orders round favorably).
    pub fn align(raw: f64, tick: f64, is_buy: bool, order_type: &str) -> Result<Self, String> {
        use rust_decimal::prelude::ToPrimitive;
        if !raw.is_finite() || raw <= 0.0 {
            return Err("价格必须为正数".to_string());
        }
        if !tick.is_finite() || tick < 0.0 {
            return Err("价格步长无效".to_string());
        }
        let d_px = crate::core::precision::to_decimal(raw);
        let d_tick = crate::core::precision::to_decimal(tick);
        let aligned = if d_tick > rust_decimal::Decimal::ZERO {
            crate::core::precision::align_price_for_order_type(d_px, d_tick, is_buy, order_type)
        } else {
            d_px
        };
        let out = aligned
            .to_f64()
            .filter(|v| v.is_finite() && *v > 0.0)
            .ok_or_else(|| "对齐后的价格无效或归零".to_string())?;
        Ok(Self(out))
    }

    /// Validate that `raw` is already an exact multiple of `tick`.
    pub fn from_aligned(raw: f64, tick: f64) -> Result<Self, String> {
        if !raw.is_finite() || raw <= 0.0 {
            return Err("价格必须为正数".to_string());
        }
        if !tick.is_finite() || tick < 0.0 {
            return Err("价格步长无效".to_string());
        }
        let d_px = crate::core::precision::to_decimal(raw);
        let d_tick = crate::core::precision::to_decimal(tick);
        if d_tick > rust_decimal::Decimal::ZERO && !crate::core::precision::is_aligned(d_px, d_tick)
        {
            return Err(format!("价格 {raw} 未按步长 {tick} 对齐"));
        }
        Ok(Self(raw))
    }

    #[inline]
    pub fn get(self) -> f64 {
        self.0
    }
}

/// Step-aligned, finite, strictly positive order quantity.
///
/// The inner `f64` is private so callers cannot construct an unaligned size.
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub struct AlignedQty(f64);

impl AlignedQty {
    /// Floor `raw` down to a whole multiple of `step`.
    pub fn align(raw: f64, step: f64) -> Result<Self, String> {
        use rust_decimal::prelude::ToPrimitive;
        if !raw.is_finite() || raw <= 0.0 {
            return Err("下单数量必须为正数".to_string());
        }
        if !step.is_finite() || step < 0.0 {
            return Err("数量步长无效".to_string());
        }
        let d_qty = crate::core::precision::to_decimal(raw);
        let d_step = crate::core::precision::to_decimal(step);
        let aligned = if d_step > rust_decimal::Decimal::ZERO {
            crate::core::precision::align_down(d_qty, d_step)
        } else {
            d_qty
        };
        let out = aligned
            .to_f64()
            .filter(|v| v.is_finite() && *v > 0.0)
            .ok_or_else(|| "对齐后的数量无效或归零".to_string())?;
        Ok(Self(out))
    }

    /// Validate that `raw` is already an exact multiple of `step`.
    pub fn from_aligned(raw: f64, step: f64) -> Result<Self, String> {
        if !raw.is_finite() || raw <= 0.0 {
            return Err("下单数量必须为正数".to_string());
        }
        if !step.is_finite() || step < 0.0 {
            return Err("数量步长无效".to_string());
        }
        let d_qty = crate::core::precision::to_decimal(raw);
        let d_step = crate::core::precision::to_decimal(step);
        if d_step > rust_decimal::Decimal::ZERO && !crate::core::precision::is_aligned(d_qty, d_step)
        {
            return Err(format!("数量 {raw} 未按步长 {step} 对齐"));
        }
        Ok(Self(raw))
    }

    #[inline]
    pub fn get(self) -> f64 {
        self.0
    }
}

/// Wire-ready `OrderRequest` whose `quantity` and `price` are guaranteed by
/// construction to hold validated `AlignedQty` / `AlignedPrice` invariants.
#[derive(Clone, Debug)]
pub struct AlignedOrderRequest {
    inner: OrderRequest,
    quantity: AlignedQty,
    price: Option<AlignedPrice>,
}

impl AlignedOrderRequest {
    /// Construct an `AlignedOrderRequest` from an `OrderRequest` plus validated
    /// `AlignedQty` and optional `AlignedPrice`, synchronizing the inner fields.
    pub fn new(
        mut inner: OrderRequest,
        quantity: AlignedQty,
        price: Option<AlignedPrice>,
    ) -> Self {
        inner.quantity = quantity.get();
        inner.price = price.map(AlignedPrice::get);
        Self {
            inner,
            quantity,
            price,
        }
    }

    /// Derive a new IOC `AlignedOrderRequest` by applying directional slippage
    /// (`+slippage_bps` for buy, `-slippage_bps` for sell) and re-aligning onto
    /// `tick` with `"ioc"` taker rounding so slipped orders never go off-tick.
    pub fn with_ioc_slippage(&self, slippage_bps: f64, tick: f64) -> Result<Self, String> {
        if !slippage_bps.is_finite() || !(0.0..10_000.0).contains(&slippage_bps) {
            return Err("IOC 滑点参数无效".to_string());
        }
        let base_px = self
            .price
            .ok_or_else(|| "IOC 滑点调整需要基准价格".to_string())?
            .get();
        let is_buy = self.inner.side.eq_ignore_ascii_case("buy");
        let factor = if is_buy {
            1.0 + slippage_bps / 10_000.0
        } else {
            1.0 - slippage_bps / 10_000.0
        };
        let slipped_raw = base_px * factor;
        let aligned_px = AlignedPrice::align(slipped_raw, tick, is_buy, "ioc")?;
        let mut next = self.inner.clone();
        next.order_type = "ioc".to_string();
        next.price = Some(aligned_px.get());
        Ok(Self {
            inner: next,
            quantity: self.quantity,
            price: Some(aligned_px),
        })
    }

    #[inline]
    pub fn quantity(&self) -> AlignedQty {
        self.quantity
    }

    #[inline]
    pub fn price(&self) -> Option<AlignedPrice> {
        self.price
    }

    #[inline]
    pub fn as_request(&self) -> &OrderRequest {
        &self.inner
    }

    #[inline]
    pub fn into_inner(self) -> OrderRequest {
        self.inner
    }
}

/// The `place_order` command's input, exactly as the Trading page sends
/// it (`src/lib/tauri.ts` `placeOrder`). The `rename_all` is load-bearing:
/// without it serde expects snake_case (`account_id`, `order_type`) while
/// the frontend sends camelCase, and the command fails with
/// "missing field `account_id`" (real-machine incident 2026-11-26).
/// Wire DTOs live here — not in `commands/` — so serde alignment tests
/// stay decoupled from Tauri commands; see `commands/mod.rs` for the
/// two alignment rules every new command must follow.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaceOrderInput {
    pub account_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: f64,
    /// Reduce-only: close / TP/SL orders set this.
    #[serde(default)]
    pub reduce_only: Option<bool>,
    /// Trigger price: when set, this is a trigger (TP/SL) order.
    #[serde(default)]
    pub trigger_px: Option<f64>,
    /// Trigger purpose: "tp" | "sl". Required with `trigger_px`.
    #[serde(default)]
    pub tpsl: Option<String>,
    /// After the trigger fires, execute at market (default true).
    #[serde(default)]
    pub is_market: Option<bool>,
    /// Explicit trigger execution mode (`Some(true)` = market, `Some(false)` = limit).
    #[serde(default)]
    pub trigger_is_market: Option<bool>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Order {
    pub order_id: String,
    pub client_order_id: String,
    pub exchange_id: String,
    pub account_id: String,
    pub symbol: String,
    pub side: String,
    pub order_type: String,
    pub quantity: f64,
    pub price: Option<f64>,
    pub status: OrderStatus,
    pub ts: i64,
    /// Trigger price, for trigger (TP/SL) orders (None otherwise).
    #[serde(default)]
    pub trigger_px: Option<f64>,
    /// Trigger purpose: "tp" | "sl" (None for non-trigger orders,
    /// or when the exchange did not report it).
    #[serde(default)]
    pub tpsl: Option<String>,
    /// Actual filled base quantity reported by the venue (including partial-fill
    /// IOC / reduce-only orders that end in `Canceled` or `Expired`).
    #[serde(default)]
    pub filled_quantity: f64,
    /// Actual average fill price when `filled_quantity > 0.0`.
    #[serde(default)]
    pub average_fill_price: Option<f64>,
    #[serde(default)]
    pub reduce_only: bool,
    #[serde(default)]
    pub is_position_tpsl: bool,
}

/// Canonical order status, serialized as snake_case across IPC and logs.
///
/// Timeouts are NEVER treated as fills: a send that times out or whose
/// outcome is unknown lands in `Unresolved` and must be reconciled by
/// an order-status query — it never becomes `Filled` on a guess.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub enum OrderStatus {
    /// Built locally, not yet sent.
    Pending,
    /// Sent to the exchange, awaiting acknowledgement.
    Submitted,
    /// Acknowledged and resting on the book.
    Open,
    /// Partially filled, still resting.
    PartiallyFilled,
    /// Fully filled.
    Filled,
    /// Rejected by the exchange (or by the execution engine before sending).
    Rejected,
    /// Cancelled by the user (or by the kill switch / dead man's switch).
    Canceled,
    /// Removed by the exchange when its time-in-force expired.
    Expired,
    /// Failed to place for a non-rejection reason (network, signing).
    Failed,
    /// Outcome unknown (timeout, dropped connection mid-send): must be
    /// reconciled by querying the exchange before any further action.
    Unresolved,
}

impl OrderStatus {
    /// Terminal states: no further transition is legal from these.
    /// `Unresolved` is deliberately NOT terminal — it exists to be
    /// resolved by reconciliation.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            OrderStatus::Filled
                | OrderStatus::Rejected
                | OrderStatus::Canceled
                | OrderStatus::Expired
                | OrderStatus::Failed
        )
    }

    /// Canonical Chinese label shared by console logs and UI feedback.
    pub fn label_zh(self) -> &'static str {
        match self {
            OrderStatus::Pending => "待发送",
            OrderStatus::Submitted => "已发送",
            OrderStatus::Open => "挂单中",
            OrderStatus::PartiallyFilled => "部分成交",
            OrderStatus::Filled => "已成交",
            OrderStatus::Rejected => "已拒绝",
            OrderStatus::Canceled => "已撤销",
            OrderStatus::Expired => "已过期",
            OrderStatus::Failed => "失败",
            OrderStatus::Unresolved => "未确认",
        }
    }
}

/// Canonical order record used by the order store, execution engine,
/// and Trading page. `Order` above is the thin wire shape carried by
/// `ExchangeAdapter` and `AppEvent::OrderUpdate` (`Order::from`).
///
/// `remaining_quantity` is always `quantity - filled_quantity`,
/// maintained by `apply_fill`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct OrderInfo {
    /// Exchange order id. Empty until the exchange acknowledges the order.
    pub order_id: String,
    /// Our client order id (cloid): always present, unique per order,
    /// and the key reconciliation queries by.
    pub client_order_id: String,
    pub exchange_id: String,
    pub account_id: String,
    pub symbol: String,
    /// "buy" | "sell".
    pub side: String,
    /// "limit" | "ioc" | "post_only" | "trigger".
    pub order_type: String,
    pub status: OrderStatus,
    pub price: Option<f64>,
    pub quantity: f64,
    pub filled_quantity: f64,
    pub remaining_quantity: f64,
    pub average_fill_price: Option<f64>,
    /// Trigger price, for trigger (TP/SL) orders (None otherwise).
    #[serde(default)]
    pub trigger_px: Option<f64>,
    /// Trigger purpose: "tp" | "sl" (None for non-trigger orders,
    /// or when the exchange did not report it).
    #[serde(default)]
    pub tpsl: Option<String>,
    #[serde(default)]
    pub reduce_only: bool,
    #[serde(default)]
    pub is_position_tpsl: bool,
    /// Last rejection / failure / reconciliation note, if any.
    pub error: Option<String>,
    /// Where the order came from: "manual", or "strategy:<id>" for a
    /// strategy order. Set at placement, never changed by
    /// reconciliation (the exchange never reports it).
    #[serde(default)]
    pub origin: String,
    #[cfg_attr(test, ts(type = "number"))]
    pub created_at: i64,
    #[cfg_attr(test, ts(type = "number"))]
    pub updated_at: i64,
}

impl OrderInfo {

    /// Move to a new status, enforcing the legal transitions. Illegal
    /// moves (out of a terminal state, or backwards to Pending /
    /// Submitted) are rejected — a state machine that accepts anything
    /// silently is not a state machine.
    ///
    /// Legal transitions (Pending → Submitted → Open → PartiallyFilled → Filled,
    /// plus terminal and abnormal states):
    /// - Pending → Submitted | Rejected | Failed
    /// - Submitted → Open | PartiallyFilled | Filled | Canceled |
    ///   Rejected | Failed (an IOC / market order can fill, or be
    ///   cancelled, before it is ever seen resting)
    /// - Open / PartiallyFilled → Filled | Canceled | Expired | Failed
    ///   (and PartiallyFilled from Open)
    /// - Any non-terminal state → Unresolved (timeout / unknown outcome)
    /// - Unresolved → any live or terminal outcome found by
    ///   reconciliation, never back to Pending / Submitted.
    pub fn transition(&mut self, to: OrderStatus, now_ms: i64) -> Result<(), String> {
        let from = self.status;
        let legal = if from == to {
            true
        } else if from.is_terminal() {
            false
        } else if to == OrderStatus::Unresolved {
            true
        } else {
            match from {
                OrderStatus::Pending => matches!(
                    to,
                    OrderStatus::Submitted | OrderStatus::Rejected | OrderStatus::Failed
                ),
                OrderStatus::Submitted => matches!(
                    to,
                    OrderStatus::Open
                        | OrderStatus::PartiallyFilled
                        | OrderStatus::Filled
                        | OrderStatus::Canceled
                        | OrderStatus::Expired
                        | OrderStatus::Rejected
                        | OrderStatus::Failed
                ),
                OrderStatus::Open => matches!(
                    to,
                    OrderStatus::PartiallyFilled
                        | OrderStatus::Filled
                        | OrderStatus::Canceled
                        | OrderStatus::Expired
                        | OrderStatus::Failed
                ),
                OrderStatus::PartiallyFilled => matches!(
                    to,
                    OrderStatus::Filled
                        | OrderStatus::Canceled
                        | OrderStatus::Expired
                        | OrderStatus::Failed
                ),
                // Reconciliation lands the truth, whatever it is — but
                // an unresolved order never goes back to being unsent.
                OrderStatus::Unresolved => {
                    !matches!(to, OrderStatus::Pending | OrderStatus::Submitted)
                }
                _ => false,
            }
        };
        if !legal {
            return Err(format!(
                "订单状态非法转移：{} → {}（订单 {}）",
                from.label_zh(),
                to.label_zh(),
                self.client_order_id
            ));
        }
        self.status = to;
        self.updated_at = now_ms;
        Ok(())
    }

    /// Record a fill: original quantity, filled quantity, remaining
    /// quantity and the volume-weighted average fill price are all
    /// updated, and the status moves to PartiallyFilled or Filled.
    /// The money math runs in `Decimal` — a fill must never be fudged
    /// by float error. Rejects fills on unsent / terminal orders and
    /// any fill that would take the total over the ordered quantity.
    pub fn apply_fill(
        &mut self,
        fill_qty: f64,
        fill_price: f64,
        now_ms: i64,
    ) -> Result<(), String> {
        if self.status.is_terminal() {
            return Err(format!(
                "订单 {} 已终结（{}），不能再记录成交",
                self.client_order_id,
                self.status.label_zh()
            ));
        }
        if self.status == OrderStatus::Pending {
            return Err("订单尚未发出，不能记录成交".to_string());
        }
        if !fill_qty.is_finite() || fill_qty <= 0.0 {
            return Err("成交量必须大于 0".to_string());
        }
        if !fill_price.is_finite() || fill_price <= 0.0 {
            return Err("成交价必须大于 0".to_string());
        }
        let qty = crate::core::precision::to_decimal(fill_qty);
        let price = crate::core::precision::to_decimal(fill_price);
        let filled = crate::core::precision::to_decimal(self.filled_quantity)
            .checked_add(qty)
            .ok_or_else(|| "成交量累加溢出".to_string())?;
        let total = crate::core::precision::to_decimal(self.quantity);
        if filled > total {
            return Err(format!(
                "成交量 {filled} 超过下单量 {total}（订单 {}）",
                self.client_order_id
            ));
        }
        let new_avg = match self.average_fill_price.filter(|p| p.is_finite() && *p > 0.0) {
            Some(prev) => {
                let prev_filled = crate::core::precision::to_decimal(self.filled_quantity);
                let prev_notional = crate::core::precision::to_decimal(prev)
                    .checked_mul(prev_filled)
                    .ok_or_else(|| "成交均价计算溢出".to_string())?;
                let fill_notional = price
                    .checked_mul(qty)
                    .ok_or_else(|| "成交金额计算溢出".to_string())?;
                prev_notional
                    .checked_add(fill_notional)
                    .and_then(|n| n.checked_div(filled))
                    .ok_or_else(|| "成交均价计算溢出".to_string())?
            }
            None => price,
        };
        use rust_decimal::prelude::ToPrimitive;
        self.filled_quantity = filled.to_f64().unwrap_or(self.filled_quantity);
        self.remaining_quantity = (total - filled).to_f64().unwrap_or(0.0);
        self.average_fill_price = Some(new_avg.to_f64().unwrap_or(fill_price));
        let target = if filled >= total {
            OrderStatus::Filled
        } else {
            OrderStatus::PartiallyFilled
        };
        self.transition(target, now_ms)
    }
}

impl From<&OrderInfo> for Order {
    fn from(info: &OrderInfo) -> Self {
        Order {
            order_id: info.order_id.clone(),
            client_order_id: info.client_order_id.clone(),
            exchange_id: info.exchange_id.clone(),
            account_id: info.account_id.clone(),
            symbol: info.symbol.clone(),
            side: info.side.clone(),
            order_type: info.order_type.clone(),
            quantity: info.quantity,
            price: info.price,
            status: info.status,
            ts: info.created_at,
            trigger_px: info.trigger_px,
            tpsl: info.tpsl.clone(),
            filled_quantity: info.filled_quantity,
            average_fill_price: info.average_fill_price,
            reduce_only: info.reduce_only,
            is_position_tpsl: info.is_position_tpsl,
        }
    }
}

/// One fill against an order. `fee_currency` is tracked explicitly
/// because fees are not always denominated in the settlement currency;
/// `client_order_id` and `account_id` are kept for reconciliation and routing.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct TradeInfo {
    pub trade_id: String,
    pub exchange_id: String,
    pub order_id: String,
    pub client_order_id: String,
    pub account_id: String,
    pub symbol: String,
    /// "buy" | "sell".
    pub side: String,
    pub price: f64,
    pub quantity: f64,
    pub fee: Option<f64>,
    pub fee_currency: Option<String>,
    #[cfg_attr(test, ts(type = "number"))]
    pub timestamp: i64,
}

/// One price level of an order book: [price, quantity].
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct PriceLevel(pub f64, pub f64);

/// Full order-book snapshot for one market (top levels only, best first).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct OrderBook {
    pub adapter_id: String,
    pub symbol: String,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    #[cfg_attr(test, ts(type = "number"))]
    pub ts: i64,
}

/// One realized funding payment row reported by a venue's funding ledger.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct FundingPayment {
    pub symbol: String,
    pub amount_usd: f64,
    pub ts_ms: i64,
}

/// One open position in the live-account snapshot.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LivePosition {
    pub symbol: String,
    pub side: String,
    pub qty: f64,
    pub entry_price: f64,
    pub mark_price: f64,
    pub unrealized_pnl: f64,
    #[serde(default)]
    pub liquidation_price: Option<f64>,
    #[serde(default)]
    pub margin_used: Option<f64>,
    #[serde(default)]
    pub is_isolated: Option<bool>,
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Cumulative funding cashflow since position open (USD; `+` received, `-` paid),
    /// populated when the venue reports it via WS or REST.
    #[serde(default)]
    pub cum_funding_usd: Option<f64>,
}

/// Live read-only state of one connected real account, pushed on every
/// REST poll and on every connection state change. `currency` is the
/// settlement currency reported by the exchange (e.g. USDC).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountLive {
    pub account_id: String,
    pub adapter_id: String,
    /// Underlying wallet behind this live state, when the funds are
    /// shared: the Hyperliquid master wallet address for HL/Entropy.
    /// `SyncManager::total_equity` counts each wallet once — both adapters
    /// aggregate main + io + spot for the same wallet, so summing
    /// both would double the equity. `None` falls back to the
    /// account id (each account counted separately).
    pub wallet_key: Option<String>,
    /// "connecting" | "connected" | "error" | "disconnected"
    pub status: String,
    /// Last measured single round-trip: the last REST request time.
    /// Never frame staleness.
    pub latency_ms: Option<u64>,
    pub equity_usd: f64,
    /// Free margin the venue reports. `None` means unknown — never a
    /// fake 0 (a venue that does not report it, or a snapshot that
    /// has not arrived yet). The strategy runner refuses to open when
    /// it is `None`; the execution layer skips its available-funds check.
    pub available_usd: Option<f64>,
    /// Unrealised PnL, when the venue reports it. `None` means
    /// unknown — never a fake 0 (Lighter has no account-level
    /// field; a position without one makes the sum untrustworthy).
    pub pnl_usd: Option<f64>,
    pub currency: String,
    pub positions: Vec<LivePosition>,
    pub error: Option<String>,
    /// Where the numbers in this snapshot came from: "ws" (a private
    /// account-WS frame) or "rest" (a REST poll). All 5 venues support
    /// private account WS and fall back to REST when degraded.
    #[serde(default = "default_source_rest")]
    pub source: String,
    /// True while the account WS is down or silent (no frame for 30s):
    /// the numbers are REST fallback, not live. The strategy runner
    /// refuses to open new positions while degraded.
    #[serde(default)]
    pub degraded: bool,
    pub ts: i64,
}

/// One leg of a cross-venue pair: which account, on which exchange, which
/// symbol. The two legs carry their own account ids — Hyperliquid
/// main and Entropy are two account rows (same wallet).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct LegRef {
    pub account_id: String,
    pub exchange_id: String,
    pub symbol: String,
}

fn default_source_rest() -> String {
    "rest".to_string()
}

/// Graceful shutdown barrier for the strategy runner. Prevents new
/// rounds from starting once `request_stop()` is called and lets
/// `RunEvent::Exit` await all in-flight rounds up to a bounded timeout.
pub struct ShutdownBarrier {
    cancel: std::sync::atomic::AtomicBool,
    inflight: std::sync::atomic::AtomicUsize,
    notify: tokio::sync::Notify,
}

pub struct InflightGuard<'a> {
    barrier: &'a ShutdownBarrier,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        if self
            .barrier
            .inflight
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst)
            == 1
        {
            self.barrier.notify.notify_waiters();
        }
    }
}

impl ShutdownBarrier {
    pub fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            cancel: std::sync::atomic::AtomicBool::new(false),
            inflight: std::sync::atomic::AtomicUsize::new(0),
            notify: tokio::sync::Notify::new(),
        })
    }

    pub fn is_stopping(&self) -> bool {
        self.cancel.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub fn request_stop(&self) {
        self.cancel
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    pub fn enter(&self) -> Option<InflightGuard<'_>> {
        if self.is_stopping() {
            return None;
        }
        self.inflight
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.is_stopping() {
            if self
                .inflight
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst)
                == 1
            {
                self.notify.notify_waiters();
            }
            return None;
        }
        Some(InflightGuard { barrier: self })
    }

    pub async fn wait_stopping(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_stopping() {
                return;
            }
            notified.await;
        }
    }

    pub async fn wait_drained(&self, timeout: std::time::Duration) {
        let _ = tokio::time::timeout(timeout, async {
            loop {
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.inflight.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                    return;
                }
                notified.await;
            }
        })
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info() -> OrderInfo {
        OrderInfo {
            order_id: String::new(),
            client_order_id: "deun-test-1".to_string(),
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: OrderStatus::Pending,
            price: Some(90000.0),
            quantity: 0.01,
            filled_quantity: 0.0,
            remaining_quantity: 0.01,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            error: None,
            origin: "manual".to_string(),
            created_at: 0,
            updated_at: 0,
            reduce_only: false,
            is_position_tpsl: false,
        }
    }

    #[test]
    fn place_order_input_deserializes_trigger_fields() {
        // The Trading page's protection flow sends the trigger fields
        // in camelCase; an older payload without them must still parse
        // (all four are optional).
        let v: PlaceOrderInput = serde_json::from_value(serde_json::json!({
            "accountId": "acc-1", "symbol": "BTC", "side": "sell",
            "orderType": "trigger", "quantity": 0.01, "price": 91000.0,
            "reduceOnly": true, "triggerPx": 91000.0, "tpsl": "tp",
            "isMarket": true
        }))
        .expect("trigger input");
        assert_eq!(v.reduce_only, Some(true));
        assert_eq!(v.trigger_px, Some(91000.0));
        assert_eq!(v.tpsl.as_deref(), Some("tp"));
        assert_eq!(v.is_market, Some(true));
        let old: PlaceOrderInput = serde_json::from_value(serde_json::json!({
            "accountId": "acc-1", "symbol": "BTC", "side": "buy",
            "orderType": "limit", "quantity": 0.01, "price": 90000.0
        }))
        .expect("legacy input without trigger fields");
        assert_eq!(old.reduce_only, None);
        assert_eq!(old.trigger_px, None);
        assert_eq!(old.tpsl, None);
        assert_eq!(old.is_market, None);
    }

    #[test]
    fn happy_path_transitions() {
        let mut o = info();
        o.transition(OrderStatus::Submitted, 1).expect("submit");
        o.transition(OrderStatus::Open, 2).expect("open");
        o.transition(OrderStatus::PartiallyFilled, 3)
            .expect("partial");
        o.transition(OrderStatus::Filled, 4).expect("fill");
        assert!(o.status.is_terminal());
        assert_eq!(o.updated_at, 4);
    }

    #[test]
    fn terminal_states_reject_everything() {
        for terminal in [
            OrderStatus::Filled,
            OrderStatus::Rejected,
            OrderStatus::Canceled,
            OrderStatus::Expired,
            OrderStatus::Failed,
        ] {
            let mut o = info();
            o.status = terminal;
            assert!(o.transition(OrderStatus::Open, 1).is_err(), "{terminal:?}");
            assert!(
                o.transition(OrderStatus::Unresolved, 1).is_err(),
                "{terminal:?}"
            );
        }
    }

    #[test]
    fn timeout_is_unresolved_not_filled() {
        let mut o = info();
        o.transition(OrderStatus::Submitted, 1).expect("submit");
        // A send timeout: the outcome is unknown, never a fill.
        o.transition(OrderStatus::Unresolved, 2)
            .expect("unresolved");
        assert_eq!(o.status, OrderStatus::Unresolved);
        assert!(!o.status.is_terminal());
        // Reconciliation finds the order resting on the book.
        o.transition(OrderStatus::Open, 3).expect("reconciled open");
        // But it can never go back to being unsent.
        let mut o2 = info();
        o2.transition(OrderStatus::Submitted, 1).expect("submit");
        o2.transition(OrderStatus::Unresolved, 2)
            .expect("unresolved");
        assert!(o2.transition(OrderStatus::Pending, 3).is_err());
        assert!(o2.transition(OrderStatus::Submitted, 3).is_err());
    }

    #[test]
    fn illegal_moves_rejected() {
        let mut o = info();
        // Pending cannot jump straight to Open or Filled.
        assert!(o.transition(OrderStatus::Open, 1).is_err());
        assert!(o.transition(OrderStatus::Filled, 1).is_err());
        // Any non-terminal state may go Unresolved.
        assert!(o.transition(OrderStatus::Unresolved, 1).is_ok());
    }

    #[test]
    fn order_wire_shape_matches_info() {
        let mut o = info();
        o.transition(OrderStatus::Submitted, 1).expect("submit");
        let w = Order::from(&o);
        assert_eq!(w.status, OrderStatus::Submitted);
        assert_eq!(w.quantity, 0.01);
        assert_eq!(w.price, Some(90000.0));
        assert_eq!(w.client_order_id, "deun-test-1");
    }

    #[test]
    fn submitted_can_fill_or_cancel_without_resting() {
        // An IOC / market order can fill before it is ever seen resting.
        let mut o = info();
        o.transition(OrderStatus::Submitted, 1).expect("submit");
        o.transition(OrderStatus::Filled, 2)
            .expect("immediate fill");
        // And a cancel can win the race with the acknowledgement.
        let mut o2 = info();
        o2.transition(OrderStatus::Submitted, 1).expect("submit");
        o2.transition(OrderStatus::Canceled, 2)
            .expect("cancel wins");
    }

    #[test]
    fn partial_fills_record_quantities_and_weighted_avg() {
        let mut o = info();
        o.transition(OrderStatus::Submitted, 1).expect("submit");
        o.transition(OrderStatus::Open, 2).expect("open");
        o.apply_fill(0.004, 90000.0, 3).expect("first fill");
        assert_eq!(o.status, OrderStatus::PartiallyFilled);
        assert!((o.filled_quantity - 0.004).abs() < 1e-12);
        assert!((o.remaining_quantity - 0.006).abs() < 1e-12);
        assert_eq!(o.average_fill_price, Some(90000.0));
        // Second fill at a worse price: weighted average moves.
        o.apply_fill(0.006, 90100.0, 4).expect("second fill");
        assert_eq!(o.status, OrderStatus::Filled);
        assert!((o.filled_quantity - 0.01).abs() < 1e-12);
        assert!((o.remaining_quantity).abs() < 1e-12);
        // (0.004*90000 + 0.006*90100) / 0.01 = 90060.
        assert!((o.average_fill_price.unwrap() - 90060.0).abs() < 1e-9);
    }

    #[test]
    fn fills_reject_overfill_and_unsent_orders() {
        let mut o = info();
        assert!(o.apply_fill(0.001, 90000.0, 1).is_err());
        o.transition(OrderStatus::Submitted, 1).expect("submit");
        o.transition(OrderStatus::Open, 2).expect("open");
        assert!(o.apply_fill(0.02, 90000.0, 3).is_err());
        assert!(o.apply_fill(0.0, 90000.0, 3).is_err());
        assert!(o.apply_fill(0.001, 0.0, 3).is_err());
    }

    #[test]
    fn status_serializes_snake_case() {
        assert_eq!(
            serde_json::to_string(&OrderStatus::PartiallyFilled).unwrap(),
            "\"partially_filled\""
        );
    }

    /// Frontend/backend field alignment (incident 2026-11-26): the exact
    /// JSON `tauri.ts` `placeOrder` sends must deserialize. If this test
    /// fails, the Trading page's 下单 button fails with
    /// "missing field `account_id`" on the real machine.
    #[test]
    fn place_order_input_matches_frontend_payload() {
        let input: PlaceOrderInput = serde_json::from_str(
            r#"{"accountId":"acc-1","symbol":"BTC","side":"buy","orderType":"limit","quantity":0.01,"price":90000.0}"#,
        )
        .expect("frontend payload must deserialize");
        assert_eq!(input.account_id, "acc-1");
        assert_eq!(input.symbol, "BTC");
        assert_eq!(input.side, "buy");
        assert_eq!(input.order_type, "limit");
        assert!((input.quantity - 0.01).abs() < 1e-12);
        assert!((input.price - 90000.0).abs() < 1e-9);
    }

    /// Regression guard for the same incident: the old snake_case payload
    /// must NOT deserialize — the contract is camelCase, and silently
    /// accepting both would hide a frontend/backend drift.
    #[test]
    fn place_order_input_rejects_legacy_snake_case() {
        let err = serde_json::from_str::<PlaceOrderInput>(
            r#"{"account_id":"acc-1","symbol":"BTC","side":"buy","order_type":"limit","quantity":0.01,"price":90000.0}"#,
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("missing field `accountId`"),
            "{err}"
        );
    }

    /// Response direction: an order record sent back to the frontend must
    /// use camelCase keys, or the Trading page reads `undefined`.
    #[test]
    fn order_info_serializes_with_camel_case_keys() {
        let json = serde_json::to_string(&info()).unwrap();
        assert!(
            json.contains("\"clientOrderId\":\"deun-test-1\""),
            "{json}"
        );
        assert!(json.contains("\"filledQuantity\""), "{json}");
        assert!(json.contains("\"origin\":\"manual\""), "{json}");
        assert!(!json.contains("client_order_id"), "{json}");
        assert!(!json.contains("filled_quantity"), "{json}");
    }

    #[tokio::test]
    async fn shutdown_barrier_blocks_new_entries_and_waits_for_inflight() {
        let b = ShutdownBarrier::new();
        assert!(!b.is_stopping());
        let guard = b.enter().expect("enter before stop");
        b.request_stop();
        assert!(b.is_stopping());
        assert!(b.enter().is_none(), "no new entries after stop");

        let b2 = b.clone();
        let waiter = tokio::spawn(async move {
            b2.wait_drained(std::time::Duration::from_secs(2)).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        drop(guard);
        waiter.await.expect("wait_drained completes on drop");
    }

    #[test]
    fn apply_fill_overflow_returns_err_instead_of_panicking() {
        let mut o = info();
        o.quantity = 1e20;
        o.remaining_quantity = 1e20;
        o.filled_quantity = 1e18;
        o.average_fill_price = Some(1e18);
        o.status = OrderStatus::PartiallyFilled;
        let res = o.apply_fill(1e18, 1e18, 10);
        assert!(res.is_err(), "extreme Decimal notional must return Err");

        // Decimal::MAX is ~7.9e28; adding two 5e28 values overflows checked_add.
        let mut o2 = info();
        o2.quantity = 1e29;
        o2.remaining_quantity = 5e28;
        o2.filled_quantity = 5e28;
        o2.average_fill_price = None;
        o2.status = OrderStatus::PartiallyFilled;
        let res2 = o2.apply_fill(5e28, 1.0, 10);
        assert!(
            res2.is_err(),
            "filled_quantity checked_add overflow must return Err"
        );
    }
    #[test]
    fn aligned_price_qty_and_ioc_slippage_enforce_tick_step_invariants() {
        let buy_px = AlignedPrice::align(100.37, 0.5, true, "limit").expect("buy limit");
        assert_eq!(buy_px.get(), 100.0);
        let sell_px = AlignedPrice::align(100.37, 0.5, false, "limit").expect("sell limit");
        assert_eq!(sell_px.get(), 100.5);
        assert!(AlignedPrice::from_aligned(100.37, 0.5).is_err());
        assert!(AlignedPrice::from_aligned(100.5, 0.5).is_ok());

        let qty = AlignedQty::align(1.29, 0.25).expect("floor step");
        assert_eq!(qty.get(), 1.25);
        assert!(AlignedQty::from_aligned(1.29, 0.25).is_err());
        assert!(AlignedQty::align(0.0, 0.25).is_err());

        let base_req = OrderRequest {
            exchange_id: "hyperliquid".to_string(),
            account_id: "acc-1".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            quantity: 999.0,
            price: Some(999.0),
            client_order_id: Some("cloid-1".to_string()),
            reduce_only: false,
            trigger_px: None,
            tpsl: None,
            is_market: None,
            trigger_is_market: None,
            trigger_slippage_bps: None,
            expires_after_ms: None,
        };
        let aligned = AlignedOrderRequest::new(base_req, qty, Some(buy_px));
        assert_eq!(aligned.as_request().quantity, 1.25);
        assert_eq!(aligned.as_request().price, Some(100.0));

        // 50 bps buy slippage on 100.0 => 100.50, tick 0.25 => 100.50
        let ioc_buy = aligned.with_ioc_slippage(50.0, 0.25).expect("ioc buy");
        assert_eq!(ioc_buy.as_request().order_type, "ioc");
        assert_eq!(ioc_buy.price().map(AlignedPrice::get), Some(100.5));

        // Sell side: 100.5 * (1 - 0.005) = 99.9975, taker sell rounds DOWN to 99.75 on tick 0.25
        let mut sell_req = aligned.into_inner();
        sell_req.side = "sell".to_string();
        let aligned_sell = AlignedOrderRequest::new(sell_req, qty, Some(sell_px));
        let ioc_sell = aligned_sell.with_ioc_slippage(50.0, 0.25).expect("ioc sell");
        assert_eq!(ioc_sell.price().map(AlignedPrice::get), Some(99.75));
        assert!(aligned_sell.with_ioc_slippage(-1.0, 0.25).is_err());
    }

}
