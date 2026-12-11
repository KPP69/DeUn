//! Canonical order types, strict order lifecycle state machine, and fills.
//!
//! Timeouts are NEVER treated as fills: an unknown outcome lands in
//! [`OrderStatus::Unresolved`] and must be resolved by exchange reconciliation.

use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::precision::to_decimal;

/// Thin wire order representation carried by venue traits and UI events.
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
    /// Trigger price, for trigger (TP/SL) orders (`None` otherwise).
    #[serde(default)]
    pub trigger_px: Option<f64>,
    /// Trigger purpose: `"tp"` | `"sl"`.
    #[serde(default)]
    pub tpsl: Option<String>,
    /// Actual filled base quantity reported by the venue.
    #[serde(default)]
    pub filled_quantity: f64,
    /// Actual average fill price when `filled_quantity > 0.0`.
    #[serde(default)]
    pub average_fill_price: Option<f64>,
}

/// Canonical order lifecycle status. Serialized as `snake_case` to match
/// the DeSSS v1 frontend contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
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
    /// Rejected by the exchange or pre-trade validation.
    Rejected,
    /// Cancelled by the user or risk control.
    Canceled,
    /// Removed by the exchange when its time-in-force expired.
    Expired,
    /// Failed to place for a non-rejection reason (network, signing).
    Failed,
    /// Outcome unknown (timeout / dropped connection): must be reconciled.
    Unresolved,
}

impl OrderStatus {
    /// Terminal states: no further transition is legal from these.
    /// `Unresolved` is deliberately non-terminal so reconciliation can resolve it.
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

    /// Canonical Chinese label shared by logs and UI feedback.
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

/// Full canonical order record maintained by the execution & order store.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderInfo {
    /// Exchange order id. Empty until acknowledged by the venue.
    pub order_id: String,
    /// Unique client order id (`cloid`) used as the reconciliation key.
    pub client_order_id: String,
    pub exchange_id: String,
    pub account_id: String,
    pub symbol: String,
    /// `"buy"` | `"sell"`.
    pub side: String,
    /// `"limit"` | `"ioc"` | `"post_only"` | `"trigger"`.
    pub order_type: String,
    pub status: OrderStatus,
    pub price: Option<f64>,
    pub quantity: f64,
    pub filled_quantity: f64,
    pub remaining_quantity: f64,
    pub average_fill_price: Option<f64>,
    #[serde(default)]
    pub trigger_px: Option<f64>,
    #[serde(default)]
    pub tpsl: Option<String>,
    pub error: Option<String>,
    /// `"manual"` or `"strategy:<id>"`.
    #[serde(default)]
    pub origin: String,
    pub created_at: i64,
    pub updated_at: i64,
}

impl OrderInfo {
    /// Transition to a new status, enforcing legal order-lifecycle moves.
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

    /// Record a fill using exact `Decimal` math, updating filled/remaining
    /// quantities, volume-weighted average fill price, and status.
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
        let qty = to_decimal(fill_qty);
        let price = to_decimal(fill_price);
        let filled = to_decimal(self.filled_quantity) + qty;
        let total = to_decimal(self.quantity);
        if filled > total {
            return Err(format!(
                "成交量 {filled} 超过下单量 {total}（订单 {}）",
                self.client_order_id
            ));
        }
        let new_avg = match self.average_fill_price {
            Some(prev) => {
                let prev_filled = to_decimal(self.filled_quantity);
                (to_decimal(prev) * prev_filled + price * qty) / filled
            }
            None => price,
        };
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
        Self {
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
        }
    }
}

/// One fill/trade record against an order.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TradeInfo {
    pub trade_id: String,
    pub exchange_id: String,
    pub order_id: String,
    pub client_order_id: String,
    pub account_id: String,
    pub symbol: String,
    /// `"buy"` | `"sell"`.
    pub side: String,
    pub price: f64,
    pub quantity: f64,
    pub fee: Option<f64>,
    pub fee_currency: Option<String>,
    pub timestamp: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_order() -> OrderInfo {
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
        }
    }

    #[test]
    fn happy_path_and_partial_fills() {
        let mut o = sample_order();
        o.transition(OrderStatus::Submitted, 1).expect("submit");
        o.transition(OrderStatus::Open, 2).expect("open");
        o.apply_fill(0.004, 90000.0, 3).expect("fill 1");
        assert_eq!(o.status, OrderStatus::PartiallyFilled);
        assert!((o.remaining_quantity - 0.006).abs() < 1e-12);
        o.apply_fill(0.006, 90100.0, 4).expect("fill 2");
        assert_eq!(o.status, OrderStatus::Filled);
        assert!(o.status.is_terminal());
        assert!((o.average_fill_price.unwrap() - 90060.0).abs() < 1e-9);
    }

    #[test]
    fn terminal_states_reject_transitions() {
        for terminal in [
            OrderStatus::Filled,
            OrderStatus::Rejected,
            OrderStatus::Canceled,
            OrderStatus::Expired,
            OrderStatus::Failed,
        ] {
            let mut o = sample_order();
            o.status = terminal;
            assert!(o.transition(OrderStatus::Open, 1).is_err());
            assert!(o.transition(OrderStatus::Unresolved, 1).is_err());
        }
    }

    #[test]
    fn timeout_goes_unresolved_and_reconciles_forward_only() {
        let mut o = sample_order();
        o.transition(OrderStatus::Submitted, 1).expect("submit");
        o.transition(OrderStatus::Unresolved, 2).expect("timeout");
        assert!(!o.status.is_terminal());
        assert!(o.transition(OrderStatus::Pending, 3).is_err());
        assert!(o.transition(OrderStatus::Submitted, 3).is_err());
        o.transition(OrderStatus::Open, 3).expect("reconciled");
    }

    #[test]
    fn status_snake_case_and_info_camel_case() {
        assert_eq!(
            serde_json::to_string(&OrderStatus::PartiallyFilled).unwrap(),
            "\"partially_filled\""
        );
        let json = serde_json::to_string(&sample_order()).unwrap();
        assert!(json.contains("\"clientOrderId\":\"deun-test-1\""));
        assert!(json.contains("\"filledQuantity\""));
        assert!(!json.contains("client_order_id"));
    }
}
