//! Arch REST sync, account/position/order/fill/funding parsing, and polling loop.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::catalog::{
    atoms_per_lot_to_usd, atoms_to_usd, lots_to_qty, ArchMarketSpec, DEFAULT_COLLATERAL_DECIMALS,
};
use super::{ArchAdapter, Snapshot, ARCH_REST_URL};
use crate::core::error::{VenueError, VenueResult, UNKNOWN_OID};
use crate::core::types::{FundingPayment, LivePosition, Order, OrderInfo, OrderStatus, TradeInfo};
use crate::core::util::{now_ms, parse_finite_f64};
use crate::venues::common::{id_str, to_ms, LiveSnapshotPayload};

pub(crate) const MARKETS_TTL: Duration = Duration::from_secs(60);

fn parse_i64_value(v: &Value) -> Option<i64> {
    v.as_i64()
        .or_else(|| v.as_u64().and_then(|u| i64::try_from(u).ok()))
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
}

pub(crate) fn parse_u64_value(v: &Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| v.as_i64().and_then(|i| u64::try_from(i).ok()))
        .or_else(|| v.as_str().and_then(|s| s.trim().parse::<u64>().ok()))
}

fn parse_u16_value(v: &Value) -> Option<u16> {
    parse_u64_value(v).and_then(|u| u16::try_from(u).ok())
}

fn lookup_spec<'a>(
    markets_by_id: &'a HashMap<u16, ArchMarketSpec>,
    markets_by_sym: &'a HashMap<String, ArchMarketSpec>,
    market_id: Option<u16>,
    symbol: Option<&str>,
) -> Option<&'a ArchMarketSpec> {
    if let Some(id) = market_id {
        if let Some(s) = markets_by_id.get(&id) {
            return Some(s);
        }
    }
    if let Some(sym) = symbol {
        if let Some(s) = markets_by_sym.get(sym) {
            return Some(s);
        }
    }
    None
}

fn resolve_lots_per_unit(
    item: &Value,
    ord: Option<&Value>,
    spec: Option<&ArchMarketSpec>,
) -> Option<i64> {
    parse_i64_value(&item["lots_per_unit"])
        .or_else(|| ord.and_then(|o| parse_i64_value(&o["lots_per_unit"])))
        .or_else(|| spec.and_then(|s| i64::try_from(s.lots_per_unit).ok()))
        .filter(|&v| v > 0)
}

fn u64_lots_to_qty(lots: u64, lots_per_unit: u64) -> f64 {
    if lots_per_unit == 0 {
        return 0.0;
    }
    (lots as f64) / (lots_per_unit as f64)
}

fn map_arch_order_state(state: &str) -> OrderStatus {
    match state.to_ascii_lowercase().as_str() {
        "open" | "resting" | "triggered" => OrderStatus::Open,
        "filled" => OrderStatus::Filled,
        "cancelled" | "canceled" => OrderStatus::Canceled,
        "expired" => OrderStatus::Expired,
        "insufficient_margin" | "reduce_only" | "liquidated" | "rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Unresolved,
    }
}

fn parse_order_side(v: &Value) -> String {
    if let Some(s) = v.as_str() {
        let lower = s.to_ascii_lowercase();
        if lower.contains("buy") || lower.contains("long") || lower == "bid" {
            return "buy".to_string();
        }
        if lower.contains("sell") || lower.contains("short") || lower == "ask" {
            return "sell".to_string();
        }
    }
    if let Some(b) = v.as_bool() {
        return if b { "buy" } else { "sell" }.to_string();
    }
    String::new()
}

fn parse_atom_price_or_usd(v: &Value, lots_per_unit: i64, collateral_decimals: u32) -> Option<f64> {
    if let Some(atoms) = parse_i64_value(v) {
        if atoms <= 0 {
            return None;
        }
        return Some(atoms_per_lot_to_usd(
            atoms as u64,
            lots_per_unit as u64,
            collateral_decimals,
        ));
    }
    parse_finite_f64(v).filter(|p| *p > 0.0)
}

fn parse_atom_usd_signed(v: &Value, collateral_decimals: u32) -> Option<f64> {
    if let Some(atoms) = parse_i64_value(v) {
        return Some(atoms_to_usd(atoms, collateral_decimals));
    }
    parse_finite_f64(v)
}

/// Parse one Arch `/v2/account` payload into `(Snapshot, Vec<Order>)`.
pub(crate) fn parse_account_response(
    v: &Value,
    account_id: &str,
    exchange_id: &str,
    collateral_decimals: u32,
    markets_by_id: &HashMap<u16, ArchMarketSpec>,
    markets_by_sym: &HashMap<String, ArchMarketSpec>,
) -> Result<(Snapshot, Vec<Order>), String> {
    let equity_usd = parse_atom_usd_signed(&v["equity"], collateral_decimals)
        .ok_or_else(|| format!("Arch 账户数据格式异常（equity={}）", v["equity"]))?;
    let available_usd = parse_atom_usd_signed(&v["free_collateral"], collateral_decimals);
    let realized_pnl_usd =
        parse_atom_usd_signed(&v["realized_pnl"], collateral_decimals).unwrap_or(0.0);

    let mut positions = Vec::new();
    let mut unrealized_sum = 0.0;
    if let Some(arr) = v["positions"].as_array() {
        for p in arr {
            let market_id = parse_u16_value(&p["market"]);
            let sym_opt = p["symbol"].as_str().filter(|s| !s.is_empty());
            let spec = lookup_spec(markets_by_id, markets_by_sym, market_id, sym_opt);
            let symbol = sym_opt
                .map(|s| s.to_string())
                .or_else(|| spec.map(|s| s.symbol.clone()))
                .unwrap_or_default();
            if symbol.is_empty() {
                return Err(format!("Arch 持仓缺少合法 symbol（market={market_id:?}）"));
            }
            let Some(lpu) = resolve_lots_per_unit(p, None, spec) else {
                return Err(format!(
                    "Arch 持仓缺少 lots_per_unit 且未找到市场规格（symbol={symbol}，market={market_id:?}）"
                ));
            };
            let size_lots = parse_i64_value(&p["size"]).ok_or_else(|| {
                format!("Arch 持仓缺少合法 size（symbol={symbol}，size={}）", p["size"])
            })?;
            if size_lots == 0 {
                continue;
            }
            let side = if size_lots > 0 { "long" } else { "short" }.to_string();
            let qty = lots_to_qty(size_lots.saturating_abs(), lpu as u64);
            let entry_price =
                parse_atom_price_or_usd(&p["entry_price"], lpu, collateral_decimals).unwrap_or(0.0);
            let mark_price =
                parse_atom_price_or_usd(&p["mark_price"], lpu, collateral_decimals).unwrap_or(0.0);
            let unrealized_pnl =
                parse_atom_usd_signed(&p["unrealized_pnl"], collateral_decimals).unwrap_or(0.0);
            unrealized_sum += unrealized_pnl;
            let is_isolated = p.get("isolated").and_then(|x| x.as_bool());
            let margin_used =
                parse_atom_usd_signed(&p["margin"], collateral_decimals).filter(|m| *m >= 0.0);
            let liquidation_price =
                parse_atom_price_or_usd(&p["liquidation_price"], lpu, collateral_decimals);
            positions.push(LivePosition {
                symbol,
                side,
                qty,
                entry_price,
                mark_price,
                unrealized_pnl,
                liquidation_price,
                margin_used,
                is_isolated,
                leverage: None,
                cum_funding_usd: None,
            });
        }
    }

    let mut open_orders = Vec::new();
    if let Some(arr) = v["orders"].as_array() {
        for item in arr {
            let oid = id_str(&item["id"]);
            if oid.is_empty() {
                continue;
            }
            let ord = item.get("order").unwrap_or(item);
            let market_id =
                parse_u16_value(&ord["market"]).or_else(|| parse_u16_value(&item["market"]));
            let sym_opt = ord["symbol"]
                .as_str()
                .or_else(|| item["symbol"].as_str())
                .filter(|s| !s.is_empty());
            let spec = lookup_spec(markets_by_id, markets_by_sym, market_id, sym_opt);
            let symbol = sym_opt
                .map(|s| s.to_string())
                .or_else(|| spec.map(|s| s.symbol.clone()))
                .or_else(|| market_id.map(|id| format!("MARKET-{id}")))
                .unwrap_or_default();
            let Some(lpu) = resolve_lots_per_unit(item, Some(ord), spec) else {
                tracing::warn!(
                    "Arch 挂单缺少 lots_per_unit 且未找到市场规格（oid={oid}，symbol={symbol}），已跳过该条挂单防精度污染"
                );
                continue;
            };
            let total_lots = parse_u64_value(&ord["lots"])
                .or_else(|| parse_u64_value(&item["lots"]))
                .or_else(|| parse_u64_value(&ord["size"]))
                .or_else(|| parse_u64_value(&item["size"]))
                .or_else(|| parse_u64_value(&item["remaining"]))
                .unwrap_or(0);
            let remaining_lots = parse_u64_value(&item["remaining"]).unwrap_or(total_lots);
            let filled_lots = total_lots.saturating_sub(remaining_lots);
            let side = parse_order_side(&ord["side"]);
            let price = parse_atom_price_or_usd(
                if ord["limit_price"].is_null() {
                    &ord["price"]
                } else {
                    &ord["limit_price"]
                },
                lpu,
                collateral_decimals,
            );
            let (trigger_px, tpsl) =
                extract_arch_trigger_px_and_tpsl(ord, &side, lpu, collateral_decimals);
            let order_type = if trigger_px.is_some() {
                "trigger"
            } else if arch_kind_str(&ord["kind"]).is_some_and(|k| k.eq_ignore_ascii_case("market"))
            {
                "market"
            } else {
                "limit"
            }
            .to_string();
            let ts = parse_i64_value(&item["placed_at_ms"])
                .map(to_ms)
                .unwrap_or_else(now_ms);
            let status = if filled_lots > 0 && remaining_lots > 0 {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Open
            };
            let reduce_only = ord["reduce_only"].as_bool().unwrap_or(false);
            open_orders.push(Order {
                order_id: oid.clone(),
                client_order_id: ord["client_order_id"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| if oid.is_empty() { String::new() } else { format!("{account_id}:oid:{oid}") }),
                exchange_id: exchange_id.to_string(),
                account_id: account_id.to_string(),
                symbol,
                side,
                order_type,
                quantity: u64_lots_to_qty(total_lots, lpu as u64),
                price,
                status,
                ts,
                trigger_px,
                tpsl,
                filled_quantity: u64_lots_to_qty(filled_lots, lpu as u64),
                average_fill_price: None,
                reduce_only,
                is_position_tpsl: false,
            });
        }
    }

    Ok((
        Snapshot {
            equity_usd,
            available_usd,
            pnl_usd: unrealized_sum,
            realized_pnl_usd,
            positions,
        },
        open_orders,
    ))
}

/// Extract order kind string from either `"market"` or `{"type": "market"}`.
fn arch_kind_str(v: &Value) -> Option<&str> {
    v.as_str()
        .or_else(|| v.get("type").and_then(|t| t.as_str()))
}

/// Extract Arch trigger price (flat or nested in `kind.trigger_price`) and infer `tp`/`sl`
/// from `kind.above` + order side (exact inverse of `trigger_above_direction`).
fn extract_arch_trigger_px_and_tpsl(
    ord: &Value,
    side: &str,
    lpu: i64,
    collateral_decimals: u32,
) -> (Option<f64>, Option<String>) {
    let trigger_px = parse_atom_price_or_usd(&ord["trigger_price"], lpu, collateral_decimals)
        .or_else(|| {
            ord.get("kind")
                .and_then(|k| k.get("trigger_price"))
                .and_then(|v| parse_atom_price_or_usd(v, lpu, collateral_decimals))
        });
    let tpsl = if trigger_px.is_some() {
        ord.get("kind")
            .and_then(|k| k.get("above"))
            .and_then(|b| b.as_bool())
            .map(|above| {
                let is_buy = side.eq_ignore_ascii_case("buy");
                match (is_buy, above) {
                    (true, true) | (false, false) => "sl".to_string(),
                    (true, false) | (false, true) => "tp".to_string(),
                }
            })
    } else {
        None
    };
    (trigger_px, tpsl)
}

/// Parse one Arch `/v2/orders/history` or `/v2/orders/by-nonce` object into `OrderInfo`.
pub(crate) fn parse_order_history_item(
    item: &Value,
    account_id: &str,
    exchange_id: &str,
    fallback_cloid: Option<&str>,
    collateral_decimals: u32,
    markets_by_id: &HashMap<u16, ArchMarketSpec>,
    markets_by_sym: &HashMap<String, ArchMarketSpec>,
) -> Option<OrderInfo> {
    let oid = id_str(&item["id"]);
    let ord = item.get("order").unwrap_or(item);
    let market_id = parse_u16_value(&ord["market"]).or_else(|| parse_u16_value(&item["market"]));
    let sym_opt = ord["symbol"]
        .as_str()
        .or_else(|| item["symbol"].as_str())
        .filter(|s| !s.is_empty());
    let spec = lookup_spec(markets_by_id, markets_by_sym, market_id, sym_opt);
    let symbol = sym_opt
        .map(|s| s.to_string())
        .or_else(|| spec.map(|s| s.symbol.clone()))
        .or_else(|| market_id.map(|id| format!("MARKET-{id}")))
        .unwrap_or_default();
    let Some(lpu) = resolve_lots_per_unit(item, Some(ord), spec) else {
        tracing::warn!(
            "Arch 历史订单缺少 lots_per_unit 且未找到市场规格（oid={oid}，symbol={symbol}），已跳过"
        );
        return None;
    };
    let total_lots = parse_u64_value(&ord["lots"])
        .or_else(|| parse_u64_value(&item["lots"]))
        .or_else(|| parse_u64_value(&ord["size"]))
        .or_else(|| parse_u64_value(&item["size"]))
        .unwrap_or(0);
    let filled_lots = parse_u64_value(&item["filled"])
        .or_else(|| parse_u64_value(&item["remaining"]).map(|rem| total_lots.saturating_sub(rem)))
        .unwrap_or(0);
    let remaining_lots = total_lots.saturating_sub(filled_lots);
    let state_str = item["state"]
        .as_str()
        .or_else(|| item["status"].as_str())
        .unwrap_or("");
    let mut status = map_arch_order_state(state_str);
    if status == OrderStatus::Open && filled_lots > 0 && remaining_lots > 0 {
        status = OrderStatus::PartiallyFilled;
    }
    let price = parse_atom_price_or_usd(&ord["limit_price"], lpu, collateral_decimals)
        .or_else(|| parse_atom_price_or_usd(&ord["price"], lpu, collateral_decimals));
    let avg_px = parse_atom_price_or_usd(&item["average_price"], lpu, collateral_decimals)
        .or_else(|| parse_atom_price_or_usd(&item["avg_fill_price"], lpu, collateral_decimals));
    let side = parse_order_side(&ord["side"]);
    let (trigger_px, tpsl) =
        extract_arch_trigger_px_and_tpsl(ord, &side, lpu, collateral_decimals);
    let order_type = if trigger_px.is_some() {
        "trigger"
    } else if arch_kind_str(&ord["kind"]).is_some_and(|k| k.eq_ignore_ascii_case("market")) {
        "market"
    } else {
        "limit"
    }
    .to_string();
    let cloid = fallback_cloid
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .or_else(|| {
            ord["client_order_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
        })
        .unwrap_or_else(|| if oid.is_empty() { String::new() } else { format!("{account_id}:oid:{oid}") });
    let created_at = parse_i64_value(&item["placed_at_ms"])
        .or_else(|| parse_i64_value(&item["created_at_ms"]))
        .map(to_ms)
        .unwrap_or_else(now_ms);
    let updated_at = parse_i64_value(&item["updated_at_ms"])
        .or_else(|| parse_i64_value(&item["closed_at_ms"]))
        .map(to_ms)
        .unwrap_or(created_at);
    let error =
        (status == OrderStatus::Rejected && !state_str.is_empty()).then(|| state_str.to_string());
    Some(OrderInfo {
        order_id: oid,
        client_order_id: cloid,
        exchange_id: exchange_id.to_string(),
        account_id: account_id.to_string(),
        symbol,
        side,
        order_type,
        status,
        price,
        quantity: u64_lots_to_qty(total_lots, lpu as u64),
        filled_quantity: u64_lots_to_qty(filled_lots, lpu as u64),
        remaining_quantity: u64_lots_to_qty(remaining_lots, lpu as u64),
        average_fill_price: avg_px,
        trigger_px,
        tpsl,
        reduce_only: ord["reduce_only"].as_bool().unwrap_or(false),
        is_position_tpsl: false,
        error,
        origin: String::new(),
        created_at,
        updated_at,
    })
}

/// Parse one Arch `/v2/fills` item into `TradeInfo`.
pub(crate) fn parse_fill_item(
    f: &Value,
    account_id: &str,
    exchange_id: &str,
    collateral_decimals: u32,
    markets_by_id: &HashMap<u16, ArchMarketSpec>,
    markets_by_sym: &HashMap<String, ArchMarketSpec>,
) -> Option<TradeInfo> {
    let market_id = parse_u16_value(&f["market"]);
    let sym_opt = f["symbol"].as_str().filter(|s| !s.is_empty());
    let spec = lookup_spec(markets_by_id, markets_by_sym, market_id, sym_opt);
    let symbol = sym_opt
        .map(|s| s.to_string())
        .or_else(|| spec.map(|s| s.symbol.clone()))
        .or_else(|| market_id.map(|id| format!("MARKET-{id}")))
        .unwrap_or_default();
    let Some(lpu) = resolve_lots_per_unit(f, None, spec) else {
        tracing::warn!(
            "Arch 成交记录缺少 lots_per_unit 且未找到市场规格（symbol={symbol}），已跳过"
        );
        return None;
    };
    let size_lots = parse_u64_value(&f["size"])
        .or_else(|| parse_u64_value(&f["lots"]))
        .unwrap_or(0);
    if size_lots == 0 {
        return None;
    }
    let price = parse_atom_price_or_usd(&f["price"], lpu, collateral_decimals).unwrap_or(0.0);
    if !price.is_finite() || price <= 0.0 {
        return None;
    }
    let side = parse_order_side(&f["side"]);
    if side != "buy" && side != "sell" {
        return None;
    }
    let fee_atoms = f
        .get("outcome")
        .and_then(|o| o.get("fee"))
        .or_else(|| f.get("fee"));
    let fee = fee_atoms.and_then(|v| parse_atom_usd_signed(v, collateral_decimals));
    let oid = id_str(&f["order_id"]);
    let ts = parse_i64_value(&f["at_ms"])
        .or_else(|| parse_i64_value(&f["timestamp_ms"]))
        .or_else(|| parse_i64_value(&f["ts_ms"]))
        .map(to_ms)
        .unwrap_or_else(now_ms);
    let client_order_id = f["client_order_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| if oid.is_empty() { String::new() } else { format!("{account_id}:oid:{oid}") });
    let quantity = u64_lots_to_qty(size_lots, lpu as u64);
    if !quantity.is_finite() || quantity <= 0.0 {
        return None;
    }
    let raw_tid = id_str(&f["fill_id"]);
    let raw_tid = if raw_tid.is_empty() {
        id_str(&f["id"])
    } else {
        raw_tid
    };
    let trade_id = if raw_tid.is_empty() {
        format!(
            "anon:{}:{}:{:.8}:{:.8}:{}",
            client_order_id, side, quantity, price, ts
        )
    } else {
        raw_tid
    };
    Some(TradeInfo {
        trade_id,
        exchange_id: exchange_id.to_string(),
        order_id: oid,
        client_order_id,
        account_id: account_id.to_string(),
        symbol,
        side,
        price,
        quantity,
        fee,
        fee_currency: Some("aUSD".to_string()),
        timestamp: ts,
    })
}

/// Parse Arch `/v2/funding/payments` response into `Vec<FundingPayment>`.
pub(crate) fn parse_funding_payments(
    v: &Value,
    symbol_filter: &str,
    since_ms: i64,
    collateral_decimals: u32,
    markets_by_id: &HashMap<u16, ArchMarketSpec>,
) -> Vec<FundingPayment> {
    let arr = v
        .as_array()
        .or_else(|| v.get("payments").and_then(|x| x.as_array()))
        .or_else(|| v.get("items").and_then(|x| x.as_array()));
    let Some(items) = arr else {
        return Vec::new();
    };
    let filter_upper = symbol_filter.trim().to_ascii_uppercase();
    let mut out = Vec::new();
    for item in items {
        let sym = item["symbol"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                parse_u16_value(&item["market"])
                    .and_then(|id| markets_by_id.get(&id).map(|s| s.symbol.as_str()))
            })
            .unwrap_or("");
        if sym.is_empty() {
            tracing::warn!(market = ?item.get("market"), "Arch 资金费率记录缺少 symbol 与市场映射，已跳过");
            continue;
        }
        if !filter_upper.is_empty() && sym.to_ascii_uppercase() != filter_upper {
            continue;
        }
        let Some(ts_ms) = parse_i64_value(&item["at_ms"]) else {
            continue;
        };
        if ts_ms < since_ms {
            continue;
        }
        let Some(amount_usd) = parse_atom_usd_signed(&item["amount"], collateral_decimals) else {
            continue;
        };
        out.push(FundingPayment {
            symbol: sym.to_string(),
            amount_usd,
            ts_ms,
        });
    }
    out
}

impl ArchAdapter {
    pub(crate) fn publish_live(&self, _source: &str) {
        let snap = self
            .snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        self.base.publish_ws_or_rest_live(LiveSnapshotPayload {
            equity_usd: snap.equity_usd,
            available_usd: snap.available_usd,
            pnl_usd: Some(snap.pnl_usd),
            currency: "aUSD".to_string(),
            positions: snap.positions,
        });
    }

    pub(crate) fn patch_live_status(&self, source: Option<&'static str>) {
        self.base
            .patch_live_status_with(source, |s| self.publish_live(s));
    }

    pub(crate) fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        self.base.set_rest_with(ok, rtt, |s| self.publish_live(s));
    }

    pub(crate) async fn ensure_info(&self) -> Result<super::catalog::ArchInfo, String> {
        if let Some(info) = self.info.read().await.clone() {
            return Ok(info);
        }
        let fetched = super::catalog::fetch_arch_info(&self.http()).await?;
        *self.info.write().await = Some(fetched.clone());
        Ok(fetched)
    }

    pub(crate) async fn refresh_markets(&self) -> Result<(), String> {
        let decimals = self.ensure_info().await?.collateral_decimals;
        let specs = super::catalog::fetch_arch_markets_raw(&self.http(), decimals).await?;
        let mut by_sym = HashMap::with_capacity(specs.len());
        let mut by_id = HashMap::with_capacity(specs.len());
        for s in specs {
            by_id.insert(s.market_id, s.clone());
            by_sym.insert(s.symbol.clone(), s);
        }
        *self.markets.lock().unwrap_or_else(|e| e.into_inner()) = by_sym;
        *self.markets_by_id.lock().unwrap_or_else(|e| e.into_inner()) = by_id;
        *self
            .markets_fetched_at
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Instant::now());
        Ok(())
    }

    pub(crate) async fn ensure_markets(&self) -> Result<(), String> {
        let stale = {
            let fetched = self
                .markets_fetched_at
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            fetched.is_none_or(|t| t.elapsed() >= MARKETS_TTL)
        };
        if stale {
            self.refresh_markets().await?;
        }
        Ok(())
    }

    pub(crate) async fn fetch_account_state(&self) -> Result<(Snapshot, Vec<Order>), String> {
        self.check_cool().map_err(|e| e.to_string())?;
        let _ = self.ensure_markets().await;
        let decimals = self
            .info
            .read()
            .await
            .as_ref()
            .map(|i| i.collateral_decimals)
            .unwrap_or(DEFAULT_COLLATERAL_DECIMALS);
        let url = format!("{ARCH_REST_URL}/v2/account?account={}", self.account_hex);
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(|e| format!("Arch 账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            self.cool_down.note_read_http_status(status);
            let body = resp.text().await.map_err(|e| {
                format!("Arch 账户接口返回 HTTP {status}（读取响应体失败：{e}）")
            })?;
            return Err(format!(
                "Arch 账户接口返回 HTTP {status}：{}",
                crate::venues::common::sanitize_http_error_body(&body, 200)
            ));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("Arch 账户响应解析失败：{e}"))?;
        if let Err(err) = super::order::check_arch_http_200_error(&v, "/v2/account") {
            if matches!(err, VenueError::RateLimited { .. }) {
                self.cool_down
                    .note_read_http_status(reqwest::StatusCode::TOO_MANY_REQUESTS);
            }
            return Err(err.to_string());
        }
        let by_id = self
            .markets_by_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let by_sym = self
            .markets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        match parse_account_response(&v, &self.account_id, &self.id, decimals, &by_id, &by_sym) {
            Ok(parsed) => Ok(parsed),
            Err(err)
                if err.contains("缺少合法 symbol") || err.contains("未找到市场规格") =>
            {
                let _ = self.refresh_markets().await;
                let by_id2 = self
                    .markets_by_id
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let by_sym2 = self
                    .markets
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                parse_account_response(&v, &self.account_id, &self.id, decimals, &by_id2, &by_sym2)
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn fetch_and_publish_account(&self, force: bool) {
        self.base
            .poll_account_with(
                "Arch",
                force,
                || self.fetch_account_state(),
                |(snap, open_orders), started| {
                    let payload = LiveSnapshotPayload {
                        equity_usd: snap.equity_usd,
                        available_usd: snap.available_usd,
                        pnl_usd: Some(snap.pnl_usd),
                        currency: "aUSD".to_string(),
                        positions: snap.positions.clone(),
                    };
                    self.base.apply_polled_snapshot(
                        &self.snapshot,
                        payload,
                        force,
                        started,
                        |prev| (prev.positions.clone(), Some(prev.pnl_usd)),
                        |dst, positions, pnl_usd, _held_sticky| {
                            let _ = self
                                .orders
                                .merge_open_orders(&self.account_id, &open_orders);
                            dst.equity_usd = snap.equity_usd;
                            dst.available_usd = snap.available_usd;
                            dst.pnl_usd = pnl_usd.unwrap_or(snap.pnl_usd);
                            dst.realized_pnl_usd = snap.realized_pnl_usd;
                            dst.positions = positions.to_vec();
                        },
                    );
                },
                || self.set_rest(false, None),
            )
            .await;
    }

    pub(crate) async fn poll_account_force(&self) {
        self.fetch_and_publish_account(true).await;
    }

    pub(crate) async fn rest_loop(&self) {
        crate::reconcile::run_account_reconcile_loop(
            crate::reconcile::AccountReconcileLoop::from_base(&self.base)
                .without_ws_position_snapshots(),
            || self.ws_healthy(),
            |force| self.fetch_and_publish_account(force),
            || async {
                if self.check_cool().is_err() {
                    return;
                }
                let _ = crate::reconcile::sync_open_orders_for_adapter(
                    self,
                    &self.orders,
                    self.sync.as_deref(),
                    &self.bus,
                    &self.account_id,
                )
                .await;
            },
        )
        .await;
    }

    pub(crate) async fn fetch_order_by_nonce(
        &self,
        nonce: u64,
        fallback_cloid: Option<&str>,
        risk_reducing: bool,
    ) -> VenueResult<OrderInfo> {
        if risk_reducing {
            self.check_cool_risk_reducing()?;
        } else {
            self.check_cool()?;
        }
        let _ = self.ensure_markets().await;
        let decimals = self.collateral_decimals();
        let signer_hex = self.signer.public_key_hex();
        let url = format!(
            "{ARCH_REST_URL}/v2/orders/by-nonce?account={}&nonce={nonce}&key={signer_hex}",
            self.account_hex
        );
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(|e| VenueError::transport(format!("Arch by-nonce 请求失败：{e}")))?;
        let status = resp.status();
        self.cool_down.note_read_http_status(status);
        let text = resp
            .text()
            .await
            .map_err(|e| VenueError::transport(format!("Arch by-nonce 响应体读取失败：{e}")))?;
        if status.as_u16() == 404 {
            return Err(VenueError::rejected(UNKNOWN_OID));
        }
        if !status.is_success() {
            if status.as_u16() == 400 && text.contains("not_found") {
                return Err(VenueError::rejected(UNKNOWN_OID));
            }
            let body = crate::venues::common::sanitize_http_error_body(&text, 200);
            if status.as_u16() == 429 || status.as_u16() == 418 {
                return Err(VenueError::rate_limited(
                    Some(status.as_u16() as i64),
                    format!("Arch by-nonce 限流 HTTP {status}：{body}"),
                ));
            }
            return Err(VenueError::transport(format!(
                "Arch by-nonce 返回 HTTP {status}：{body}"
            )));
        }
        let v: Value = serde_json::from_str(&text)
            .map_err(|e| VenueError::transport(format!("Arch by-nonce JSON 解析失败：{e}")))?;
        let is_structured_not_found = ["error", "reason", "code"].iter().any(|k| {
            v.get(*k)
                .and_then(|x| x.as_str())
                .is_some_and(|s| s.to_ascii_lowercase().contains("not_found"))
        });
        if is_structured_not_found {
            return Err(VenueError::rejected(UNKNOWN_OID));
        }
        if let Err(err) = super::order::check_arch_http_200_error(&v, "/v2/orders/by-nonce") {
            if matches!(err, VenueError::RateLimited { .. }) {
                self.cool_down
                    .note_read_http_status(reqwest::StatusCode::TOO_MANY_REQUESTS);
            }
            return Err(err);
        }
        let by_id = self
            .markets_by_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let by_sym = self
            .markets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        parse_order_history_item(
            &v,
            &self.account_id,
            &self.id,
            fallback_cloid,
            decimals,
            &by_id,
            &by_sym,
        )
        .ok_or_else(|| VenueError::rejected(UNKNOWN_OID))
    }

    async fn fetch_paginated_items<F>(
        &self,
        base_url: &str,
        label: &str,
        extract_items: F,
    ) -> VenueResult<Vec<Value>>
    where
        F: Fn(&Value) -> Vec<Value>,
    {
        const MAX_HISTORY_PAGES: usize = 10;
        let mut out = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen_cursors: HashSet<String> = HashSet::new();

        for _ in 0..MAX_HISTORY_PAGES {
            let resp = crate::net::send_read(|| {
                let mut req = self.http().get(base_url);
                if let Some(ref c) = cursor {
                    req = req.query(&[("cursor", c.as_str())]);
                }
                req
            })
            .await
            .map_err(|e| VenueError::transport(format!("Arch {label}请求失败：{e}")))?;
            let status = resp.status();
            if !status.is_success() {
                self.cool_down.note_read_http_status(status);
                let text = resp.text().await.map_err(|e| {
                    VenueError::transport(format!(
                        "Arch {label}返回 HTTP {status}（读取响应体失败：{e}）"
                    ))
                })?;
                let body = crate::venues::common::sanitize_http_error_body(&text, 200);
                if status.as_u16() == 429 || status.as_u16() == 418 {
                    return Err(VenueError::rate_limited(
                        Some(status.as_u16() as i64),
                        format!("Arch {label}限流 HTTP {status}：{body}"),
                    ));
                }
                return Err(VenueError::transport(format!(
                    "Arch {label}返回 HTTP {status}：{body}"
                )));
            }
            let v: Value = resp
                .json()
                .await
                .map_err(|e| VenueError::transport(format!("Arch {label}解析失败：{e}")))?;
            if let Err(err) = super::order::check_arch_http_200_error(&v, label) {
                if let VenueError::RateLimited { code, .. } = &err {
                    let st = if *code == Some(418) {
                        reqwest::StatusCode::IM_A_TEAPOT
                    } else {
                        reqwest::StatusCode::TOO_MANY_REQUESTS
                    };
                    self.cool_down.note_read_http_status(st);
                }
                return Err(err);
            }
            out.extend(extract_items(&v));

            let next = v
                .get("next_cursor")
                .or_else(|| v.get("cursor"))
                .and_then(|x| x.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            match next {
                Some(c) if seen_cursors.insert(c.clone()) => cursor = Some(c),
                _ => break,
            }
        }
        Ok(out)
    }

    pub(crate) async fn fetch_order_history(&self) -> VenueResult<Vec<OrderInfo>> {
        self.check_cool()?;
        let _ = self.ensure_markets().await;
        let decimals = self.collateral_decimals();
        let url = format!(
            "{ARCH_REST_URL}/v2/orders/history?account={}",
            self.account_hex
        );
        let items = self
            .fetch_paginated_items(&url, "历史订单", |v| {
                v.as_array()
                    .or_else(|| v.get("orders").and_then(|x| x.as_array()))
                    .or_else(|| v.get("items").and_then(|x| x.as_array()))
                    .cloned()
                    .unwrap_or_default()
            })
            .await?;
        let by_id = self
            .markets_by_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let by_sym = self
            .markets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for item in &items {
            if let Some(ord) = parse_order_history_item(
                item,
                &self.account_id,
                &self.id,
                None,
                decimals,
                &by_id,
                &by_sym,
            ) {
                let key = if !ord.order_id.is_empty() {
                    ord.order_id.clone()
                } else {
                    ord.client_order_id.clone()
                };
                if key.is_empty() || seen.insert(key) {
                    out.push(ord);
                }
            }
        }
        Ok(out)
    }

    pub(crate) async fn fetch_fills_all(&self) -> VenueResult<Vec<TradeInfo>> {
        self.check_cool()?;
        let _ = self.ensure_markets().await;
        let decimals = self.collateral_decimals();
        let url = format!("{ARCH_REST_URL}/v2/fills?account={}", self.account_hex);
        let items = self
            .fetch_paginated_items(&url, "成交记录", |v| {
                v.as_array()
                    .or_else(|| v.get("fills").and_then(|x| x.as_array()))
                    .or_else(|| v.get("items").and_then(|x| x.as_array()))
                    .cloned()
                    .unwrap_or_default()
            })
            .await?;
        let by_id = self
            .markets_by_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let by_sym = self
            .markets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for item in &items {
            if let Some(fill) =
                parse_fill_item(item, &self.account_id, &self.id, decimals, &by_id, &by_sym)
            {
                let key = if !fill.trade_id.is_empty() {
                    fill.trade_id.clone()
                } else {
                    format!(
                        "{}:{}:{}:{}",
                        fill.order_id,
                        fill.timestamp,
                        fill.price.to_bits(),
                        fill.quantity.to_bits()
                    )
                };
                if seen.insert(key) {
                    out.push(fill);
                }
            }
        }
        Ok(out)
    }

    pub(crate) async fn fetch_funding_payments_rest(
        &self,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<FundingPayment>> {
        self.check_cool()?;
        let _ = self.ensure_markets().await;
        let decimals = self.collateral_decimals();
        let url = format!(
            "{ARCH_REST_URL}/v2/funding/payments?account={}",
            self.account_hex
        );
        let items = self
            .fetch_paginated_items(&url, "资金费", |v| {
                v.as_array()
                    .or_else(|| v.get("payments").and_then(|x| x.as_array()))
                    .or_else(|| v.get("items").and_then(|x| x.as_array()))
                    .cloned()
                    .unwrap_or_default()
            })
            .await?;
        let by_id = self
            .markets_by_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let parsed =
            parse_funding_payments(&Value::Array(items), symbol, since_ms, decimals, &by_id);
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for p in parsed {
            if seen.insert((p.symbol.clone(), p.ts_ms, p.amount_usd.to_bits())) {
                out.push(p);
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_markets() -> (
        HashMap<u16, ArchMarketSpec>,
        HashMap<String, ArchMarketSpec>,
    ) {
        let spec = ArchMarketSpec {
            market_id: 1,
            symbol: "BTC-USD".to_string(),
            lots_per_unit: 1000,
            ..Default::default()
        };
        let mut by_id = HashMap::new();
        let mut by_sym = HashMap::new();
        by_id.insert(1, spec.clone());
        by_sym.insert("BTC-USD".to_string(), spec);
        (by_id, by_sym)
    }

    #[test]
    fn parse_account_response_converts_atoms_and_lots() {
        let (by_id, by_sym) = sample_markets();
        let payload = serde_json::json!({
            "equity": 10_000_000_000i64,
            "free_collateral": 8_000_000_000i64,
            "realized_pnl": 250_000_000i64,
            "positions": [{
                "market": 1,
                "symbol": "BTC-USD",
                "size": 500,
                "entry_price": 60_000_000i64,
                "mark_price": 61_000_000i64,
                "unrealized_pnl": 500_000_000i64,
                "isolated": true,
                "margin": 1_000_000_000i64,
                "liquidation_price": 55_000_000i64
            }],
            "orders": [{
                "id": 42,
                "remaining": 200,
                "placed_at_ms": 1_700_000_000_000i64,
                "triggered": false,
                "order": {
                    "market": 1,
                    "symbol": "BTC-USD",
                    "side": "buy",
                    "size": 500,
                    "limit_price": 59_000_000i64
                }
            }]
        });
        let (snap, orders) =
            parse_account_response(&payload, "acc-1", "arch", 6, &by_id, &by_sym).expect("ok");
        assert!((snap.equity_usd - 10_000.0).abs() < 1e-6);
        assert!((snap.available_usd.unwrap() - 8_000.0).abs() < 1e-6);
        assert!((snap.realized_pnl_usd - 250.0).abs() < 1e-6);
        assert_eq!(snap.positions.len(), 1);
        assert_eq!(snap.positions[0].side, "long");
        assert!((snap.positions[0].qty - 0.5).abs() < 1e-6);
        assert_eq!(snap.positions[0].is_isolated, Some(true));
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].order_id, "42");
        assert_eq!(orders[0].status, OrderStatus::PartiallyFilled);
    }

    #[test]
    fn parse_order_history_item_maps_terminal_states() {
        let (by_id, by_sym) = sample_markets();
        let filled = serde_json::json!({
            "id": 99,
            "state": "filled",
            "filled": 1000,
            "remaining": 0,
            "placed_at_ms": 1_700_000_000_000i64,
            "order": { "market": 1, "symbol": "BTC-USD", "side": "sell", "size": 1000, "limit_price": 62_000_000i64 }
        });
        let info =
            parse_order_history_item(&filled, "acc-1", "arch", Some("cl-1"), 6, &by_id, &by_sym)
                .expect("filled");
        assert_eq!(info.status, OrderStatus::Filled);
        assert_eq!(info.client_order_id, "cl-1");
        assert!((info.filled_quantity - 1.0).abs() < 1e-6);

        let rej = serde_json::json!({
            "id": 100,
            "state": "insufficient_margin",
            "order": { "market": 1, "symbol": "BTC-USD", "side": "buy", "size": 1000 }
        });
        let info_rej =
            parse_order_history_item(&rej, "acc-1", "arch", None, 6, &by_id, &by_sym).expect("rej");
        assert_eq!(info_rej.status, OrderStatus::Rejected);
        assert_eq!(info_rej.error.as_deref(), Some("insufficient_margin"));
    }

    #[test]
    fn parse_fill_item_reads_outcome_fee() {
        let (by_id, by_sym) = sample_markets();
        let fill = serde_json::json!({
            "fill_id": 77,
            "order_id": 42,
            "market": 1,
            "symbol": "BTC-USD",
            "side": "buy",
            "size": 250,
            "price": 60_000_000i64,
            "at_ms": 1_700_000_001_000i64,
            "outcome": { "fee": 1_500_000i64, "closed_pnl": 0 }
        });
        let parsed = parse_fill_item(&fill, "acc-1", "arch", 6, &by_id, &by_sym).expect("fill");
        assert_eq!(parsed.trade_id, "77");
        assert_eq!(parsed.order_id, "42");
        assert_eq!(parsed.fee_currency.as_deref(), Some("aUSD"));
        assert!((parsed.fee.unwrap() - 1.5).abs() < 1e-6);
        assert!((parsed.quantity - 0.25).abs() < 1e-6);
    }

    #[test]
    fn parse_funding_payments_filters_symbol_and_since() {
        let payload = serde_json::json!([
            { "at_ms": 1000, "market": 1, "symbol": "BTC-USD", "lots_per_unit": 1000, "lots": 500, "amount": -2_000_000i64, "rate_ppb": 100 },
            { "at_ms": 5000, "market": 1, "symbol": "BTC-USD", "lots_per_unit": 1000, "lots": 500, "amount": 3_000_000i64, "rate_ppb": -150 },
            { "at_ms": 6000, "market": 2, "symbol": "ETH-USD", "lots_per_unit": 1000, "lots": 500, "amount": 1_000_000i64, "rate_ppb": -50 }
        ]);
        let (by_id, _) = sample_markets();
        let got = parse_funding_payments(&payload, "BTC-USD", 2000, 6, &by_id);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].ts_ms, 5000);
        assert!((got[0].amount_usd - 3.0).abs() < 1e-6);
    }

    #[test]
    fn missing_lots_per_unit_and_spec_skips_item_instead_of_scaling_by_one() {
        let empty_by_id = HashMap::new();
        let empty_by_sym = HashMap::new();
        let acc_payload = serde_json::json!({
            "equity": 10_000_000i64,
            "free_collateral": 9_000_000i64,
            "realized_pnl": 0,
            "positions": [{
                "market": 99,
                "symbol": "UNKNOWN-USD",
                "size": 5000,
                "entry_price": 100_000_000i64,
                "mark_price": 100_000_000i64,
                "unrealized_pnl": 0
            }],
            "orders": [{
                "id": 777,
                "order": {
                    "market": 99,
                    "symbol": "UNKNOWN-USD",
                    "side": "buy",
                    "size": 5000,
                    "limit_price": 100_000_000i64
                },
                "remaining": 5000
            }]
        });
        assert!(
            parse_account_response(
                &acc_payload,
                "acc-1",
                "arch",
                6,
                &empty_by_id,
                &empty_by_sym,
            )
            .is_err(),
            "position without lots_per_unit or spec must fail closed instead of looking flat"
        );
        let orders_only_payload = serde_json::json!({
            "equity": 1_000_000_000i64,
            "free_collateral": 1_000_000_000i64,
            "realized_pnl": 0,
            "positions": [],
            "orders": acc_payload["orders"].clone()
        });
        let (snap, open_orders) = parse_account_response(
            &orders_only_payload,
            "acc-1",
            "arch",
            6,
            &empty_by_id,
            &empty_by_sym,
        )
        .expect("account response without corrupt positions parses");
        assert!(snap.positions.is_empty());
        assert!(
            open_orders.is_empty(),
            "order without lots_per_unit or spec must be skipped, never scaled by 1"
        );

        let hist_item = serde_json::json!({
            "id": 888,
            "state": "filled",
            "order": { "market": 99, "symbol": "UNKNOWN-USD", "side": "buy", "lots": 5000 }
        });
        assert!(parse_order_history_item(
            &hist_item,
            "acc-1",
            "arch",
            None,
            6,
            &empty_by_id,
            &empty_by_sym
        )
        .is_none());

        let fill_item = serde_json::json!({
            "fill_id": 999,
            "order_id": 888,
            "market": 99,
            "symbol": "UNKNOWN-USD",
            "side": "buy",
            "size": 5000,
            "price": 100_000_000i64
        });
        assert!(parse_fill_item(
            &fill_item,
            "acc-1",
            "arch",
            6,
            &empty_by_id,
            &empty_by_sym
        )
        .is_none());
    }

    #[test]
    fn parse_fill_item_rejects_invalid_price_or_side_and_synthesizes_anon_trade_id() {
        let mut by_id = HashMap::new();
        let mut by_sym = HashMap::new();
        let spec = ArchMarketSpec {
            market_id: 1,
            symbol: "BTC-USD".to_string(),
            lots_per_unit: 1000,
            collateral_decimals: 6,
            max_order_lots: 1_000_000,
            max_position_lots: 1_000_000,
            initial_margin_ppm: Some(50_000),
            maintenance_margin_ppm: 25_000,
            taker_fee_ppm: 500,
            mark_price_atoms: None,
            bid_atoms: 0,
            ask_atoms: 0,
        };
        by_id.insert(1u16, spec.clone());
        by_sym.insert("BTC-USD".to_string(), spec);

        let zero_px = serde_json::json!({
            "fill_id": 10, "order_id": 100, "market": 1, "symbol": "BTC-USD",
            "side": "buy", "size": 100, "price": 0
        });
        assert!(parse_fill_item(&zero_px, "acc-1", "arch", 6, &by_id, &by_sym).is_none());

        let bad_side = serde_json::json!({
            "fill_id": 11, "order_id": 100, "market": 1, "symbol": "BTC-USD",
            "side": "", "size": 100, "price": 50_000_000i64
        });
        assert!(parse_fill_item(&bad_side, "acc-1", "arch", 6, &by_id, &by_sym).is_none());

        let anon1 = serde_json::json!({
            "order_id": 100, "market": 1, "symbol": "BTC-USD",
            "side": "buy", "size": 100, "price": 50_000_000i64, "at_ms": 1_700_000_000_001i64
        });
        let anon2 = serde_json::json!({
            "order_id": 100, "market": 1, "symbol": "BTC-USD",
            "side": "buy", "size": 100, "price": 50_000_000i64, "at_ms": 1_700_000_000_002i64
        });
        let f1 = parse_fill_item(&anon1, "acc-1", "arch", 6, &by_id, &by_sym).expect("anon1");
        let f2 = parse_fill_item(&anon2, "acc-1", "arch", 6, &by_id, &by_sym).expect("anon2");
        assert!(f1.trade_id.starts_with("anon:"));
        assert_ne!(f1.trade_id, f2.trade_id);
    }
}
