//! Arch Perps catalog: `GET /v2/info` and `GET /v2/markets`.

use super::sign::decode_hex_32;
use super::ARCH_REST_URL;
use crate::core::market::{funding_apr_pct, get_json, next_hour_utc_ms, MarketInfo};
use crate::core::symbol::normalize_base_symbol;

pub const DEFAULT_COLLATERAL_DECIMALS: u32 = 6;

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub(crate) struct ArchInfo {
    pub(crate) exchange_hex: String,
    pub(crate) exchange_bytes: [u8; 32],
    pub(crate) collateral_decimals: u32,
}

#[derive(Clone, Debug, Default)]
#[allow(dead_code)]
pub(crate) struct ArchMarketSpec {
    pub(crate) market_id: u16,
    pub(crate) symbol: String,
    pub(crate) lots_per_unit: u64,
    pub(crate) collateral_decimals: u32,
    pub(crate) max_order_lots: u64,
    pub(crate) max_position_lots: u64,
    pub(crate) initial_margin_ppm: Option<u64>,
    pub(crate) maintenance_margin_ppm: u64,
    pub(crate) taker_fee_ppm: u64,
    pub(crate) mark_price_atoms: Option<u64>,
    pub(crate) bid_atoms: u64,
    pub(crate) ask_atoms: u64,
}

#[inline]
fn collateral_scale(collateral_decimals: u32) -> f64 {
    10f64.powi(collateral_decimals as i32)
}

pub(crate) fn atoms_to_usd(atoms: i64, collateral_decimals: u32) -> f64 {
    atoms as f64 / collateral_scale(collateral_decimals)
}

pub(crate) fn usd_to_atoms(usd: f64, collateral_decimals: u32) -> Result<i64, String> {
    use rust_decimal::prelude::ToPrimitive;
    use rust_decimal::Decimal;
    if !usd.is_finite() {
        return Err("USD amount must be finite".into());
    }
    let dec = Decimal::try_from(usd)
        .map_err(|_| "USD amount out of range for Decimal".to_string())?;
    let scale_i128 = 10_i128
        .checked_pow(collateral_decimals)
        .ok_or_else(|| format!("collateral_decimals out of range: {collateral_decimals}"))?;
    let scale = Decimal::from(scale_i128);
    let scaled = dec
        .checked_mul(scale)
        .ok_or_else(|| "USD amount overflowed Decimal atoms".to_string())?
        .round();
    scaled
        .to_i64()
        .ok_or_else(|| "USD amount out of range for i64 atoms".to_string())
}

pub(crate) fn lots_to_qty(lots: i64, lots_per_unit: u64) -> f64 {
    if lots_per_unit == 0 {
        return 0.0;
    }
    lots as f64 / lots_per_unit as f64
}

pub(crate) fn qty_to_lots(qty: f64, lots_per_unit: u64) -> Result<u64, String> {
    use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
    use rust_decimal::Decimal;

    if lots_per_unit == 0 {
        return Err("lots_per_unit must be positive".into());
    }
    if !qty.is_finite() || qty < 0.0 {
        return Err("quantity must be finite and non-negative".into());
    }
    let text = qty.to_string();
    let qty_dec = Decimal::from_str_exact(&text)
        .or_else(|_| Decimal::from_scientific(&text))
        .or_else(|_| Decimal::from_f64(qty).ok_or(()))
        .map_err(|_| "quantity cannot be converted to decimal".to_string())?;
    let scaled = qty_dec
        .checked_mul(Decimal::from(lots_per_unit))
        .and_then(|v| v.checked_add(Decimal::new(1, 12)))
        .ok_or_else(|| "quantity out of range for u64 lots".to_string())?
        .trunc();
    if scaled < Decimal::ZERO {
        return Err("quantity out of range for u64 lots".into());
    }
    scaled
        .to_u64()
        .ok_or_else(|| "quantity out of range for u64 lots".to_string())
}

pub(crate) fn atoms_per_lot_to_usd(
    price_atoms_per_lot: u64,
    lots_per_unit: u64,
    collateral_decimals: u32,
) -> f64 {
    (price_atoms_per_lot as f64) * (lots_per_unit as f64) / collateral_scale(collateral_decimals)
}

pub(crate) fn usd_to_atoms_per_lot_directional(
    usd: f64,
    lots_per_unit: u64,
    collateral_decimals: u32,
    round_up: bool,
) -> Result<u64, String> {
    use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
    use rust_decimal::Decimal;

    if lots_per_unit == 0 {
        return Err("lots_per_unit must be positive".into());
    }
    if !usd.is_finite() || usd < 0.0 {
        return Err("USD price must be finite and non-negative".into());
    }
    let scale_u128 = 10u128
        .checked_pow(collateral_decimals)
        .ok_or_else(|| "collateral_decimals overflow".to_string())?;
    let text = usd.to_string();
    let usd_dec = Decimal::from_str_exact(&text)
        .or_else(|_| Decimal::from_scientific(&text))
        .or_else(|_| Decimal::from_f64(usd).ok_or(()))
        .map_err(|_| "USD price cannot be converted to decimal".to_string())?;
    let raw = usd_dec
        .checked_mul(Decimal::from(scale_u128))
        .ok_or_else(|| "USD price out of range for u64 atoms/lot".to_string())?
        .checked_div(Decimal::from(lots_per_unit))
        .ok_or_else(|| "USD price out of range for u64 atoms/lot".to_string())?;
    let scaled = if round_up { raw.ceil() } else { raw.floor() };
    if scaled < Decimal::ZERO {
        return Err("USD price out of range for u64 atoms/lot".into());
    }
    scaled
        .to_u64()
        .ok_or_else(|| "USD price out of range for u64 atoms/lot".to_string())
}

#[cfg(test)]
pub(crate) fn usd_to_atoms_per_lot(
    usd: f64,
    lots_per_unit: u64,
    collateral_decimals: u32,
) -> Result<u64, String> {
    use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
    use rust_decimal::Decimal;

    if lots_per_unit == 0 {
        return Err("lots_per_unit must be positive".into());
    }
    if !usd.is_finite() || usd < 0.0 {
        return Err("USD price must be finite and non-negative".into());
    }
    let scale_u128 = 10u128
        .checked_pow(collateral_decimals)
        .ok_or_else(|| "collateral_decimals overflow".to_string())?;
    let text = usd.to_string();
    let usd_dec = Decimal::from_str_exact(&text)
        .or_else(|_| Decimal::from_scientific(&text))
        .or_else(|_| Decimal::from_f64(usd).ok_or(()))
        .map_err(|_| "USD price cannot be converted to decimal".to_string())?;
    let scaled = usd_dec
        .checked_mul(Decimal::from(scale_u128))
        .ok_or_else(|| "USD price out of range for u64 atoms/lot".to_string())?
        .checked_div(Decimal::from(lots_per_unit))
        .ok_or_else(|| "USD price out of range for u64 atoms/lot".to_string())?
        .round();
    if scaled < Decimal::ZERO {
        return Err("USD price out of range for u64 atoms/lot".into());
    }
    scaled
        .to_u64()
        .ok_or_else(|| "USD price out of range for u64 atoms/lot".to_string())
}

fn parse_u64_field(v: &serde_json::Value, key: &str) -> Option<u64> {
    let f = v.get(key)?;
    f.as_u64()
        .or_else(|| f.as_str().and_then(|s| s.parse::<u64>().ok()))
}

fn parse_i64_field(v: &serde_json::Value, key: &str) -> Option<i64> {
    let f = v.get(key)?;
    f.as_i64()
        .or_else(|| f.as_str().and_then(|s| s.parse::<i64>().ok()))
}

fn parse_arch_info(v: &serde_json::Value) -> Result<ArchInfo, String> {
    let exchange_hex = v
        .get("exchange")
        .and_then(|x| x.as_str())
        .ok_or_else(|| "Arch /v2/info missing exchange field".to_string())?
        .trim()
        .to_ascii_lowercase();
    let exchange_bytes = decode_hex_32(&exchange_hex, "exchange")?;
    let collateral_decimals = v
        .get("collateral_decimals")
        .and_then(|d| d.as_u64())
        .map(|d| d as u32)
        .unwrap_or(DEFAULT_COLLATERAL_DECIMALS);
    Ok(ArchInfo {
        exchange_hex: hex::encode(exchange_bytes),
        exchange_bytes,
        collateral_decimals,
    })
}

fn is_market_closed(m: &serde_json::Value) -> bool {
    m.get("split")
        .and_then(|s| s.get("closed"))
        .and_then(|c| c.as_bool())
        .unwrap_or(false)
}

fn parse_arch_markets_raw(
    v: &serde_json::Value,
    collateral_decimals: u32,
) -> Result<Vec<ArchMarketSpec>, String> {
    let list = v
        .as_array()
        .ok_or_else(|| "Arch /v2/markets response is not an array".to_string())?;
    let mut out = Vec::with_capacity(list.len());
    for m in list {
        if is_market_closed(m) {
            continue;
        }
        let Some(lots_per_unit) = parse_u64_field(m, "lots_per_unit").filter(|&l| l > 0) else {
            continue;
        };
        let Some(market_id_u64) = parse_u64_field(m, "market") else {
            continue;
        };
        let Ok(market_id) = u16::try_from(market_id_u64) else {
            continue;
        };
        let Some(symbol) = m.get("symbol").and_then(|s| s.as_str()) else {
            continue;
        };
        out.push(ArchMarketSpec {
            market_id,
            symbol: symbol.to_string(),
            lots_per_unit,
            collateral_decimals,
            max_order_lots: parse_u64_field(m, "max_order_lots").unwrap_or(0),
            max_position_lots: parse_u64_field(m, "max_position_lots").unwrap_or(0),
            initial_margin_ppm: parse_u64_field(m, "initial_margin_ppm"),
            maintenance_margin_ppm: parse_u64_field(m, "maintenance_margin_ppm").unwrap_or(0),
            taker_fee_ppm: parse_u64_field(m, "taker_fee_ppm").unwrap_or(0),
            mark_price_atoms: parse_u64_field(m, "mark_price"),
            bid_atoms: parse_u64_field(m, "bid").unwrap_or(0),
            ask_atoms: parse_u64_field(m, "ask").unwrap_or(0),
        });
    }
    Ok(out)
}

fn parse_arch_markets(
    v: &serde_json::Value,
    collateral_decimals: u32,
    now_ms: i64,
) -> Result<Vec<MarketInfo>, String> {
    let list = v
        .as_array()
        .ok_or_else(|| "Arch /v2/markets response is not an array".to_string())?;
    let scale = collateral_scale(collateral_decimals);
    let mut out = Vec::with_capacity(list.len());
    for m in list {
        if is_market_closed(m) {
            continue;
        }
        let Some(lots_per_unit) = parse_u64_field(m, "lots_per_unit").filter(|&l| l > 0) else {
            continue;
        };
        let Some(market_id) = parse_u64_field(m, "market") else {
            continue;
        };
        let Some(symbol) = m.get("symbol").and_then(|s| s.as_str()) else {
            continue;
        };

        let initial_margin_ppm = parse_u64_field(m, "initial_margin_ppm").unwrap_or(0);
        let max_leverage =
            (initial_margin_ppm > 0).then_some(1_000_000.0 / initial_margin_ppm as f64);
        let maintenance_margin_fraction = parse_u64_field(m, "maintenance_margin_ppm")
            .filter(|&ppm| ppm > 0)
            .map(|ppm| ppm as f64 / 1_000_000.0);

        let funding_1h =
            parse_i64_field(m, "funding_rate_ppm_per_hour").map(|ppm| ppm as f64 / 1_000_000.0);

        let bid_atoms = parse_u64_field(m, "bid").filter(|&b| b > 0);
        let ask_atoms = parse_u64_field(m, "ask").filter(|&a| a > 0);
        let bid_px = bid_atoms.map(|b| atoms_per_lot_to_usd(b, lots_per_unit, collateral_decimals));
        let ask_px = ask_atoms.map(|a| atoms_per_lot_to_usd(a, lots_per_unit, collateral_decimals));
        let mid_px = match (bid_px, ask_px) {
            (Some(b), Some(a)) => Some((b + a) * 0.5),
            _ => None,
        };

        let mark_price_atoms = parse_u64_field(m, "mark_price").unwrap_or(0);
        let mark_px = (mark_price_atoms > 0)
            .then(|| atoms_per_lot_to_usd(mark_price_atoms, lots_per_unit, collateral_decimals));
        let index_px = parse_u64_field(m, "index_price")
            .filter(|&p| p > 0)
            .map(|p| atoms_per_lot_to_usd(p, lots_per_unit, collateral_decimals));

        let volume_24h_usd =
            parse_i64_field(m, "volume_24h").map(|atoms| atoms_to_usd(atoms, collateral_decimals));

        let long_lots = parse_u64_field(m, "long_lots");
        let short_lots = parse_u64_field(m, "short_lots");
        let open_interest_usd = match (long_lots, short_lots) {
            (None, None) => None,
            (l, s) => (mark_price_atoms > 0).then(|| {
                (l.unwrap_or(0).max(s.unwrap_or(0)) as f64) * (mark_price_atoms as f64) / scale
            }),
        };

        let open_24h = parse_u64_field(m, "open_24h").unwrap_or(0);
        let change_24h = if open_24h > 0 && mark_price_atoms > 0 {
            Some((mark_price_atoms as f64 - open_24h as f64) / open_24h as f64)
        } else {
            None
        };

        out.push(MarketInfo {
            exchange_id: "arch".to_string(),
            symbol: symbol.to_string(),
            base_symbol: normalize_base_symbol(symbol),
            market_id: Some(market_id),
            settlement_currency: "aUSD".to_string(),
            max_leverage,
            maintenance_margin_fraction,
            tick_size: Some(lots_per_unit as f64 / scale),
            step_size: Some(1.0 / lots_per_unit as f64),
            min_notional: None,
            bid_px,
            ask_px,
            mid_px,
            mark_px,
            index_px,
            funding_rate_raw: funding_1h,
            next_funding_rate: None,
            funding_interval_hours: Some(1.0),
            funding_1h,
            funding_apr: funding_1h.map(funding_apr_pct),
            next_funding_time: Some(next_hour_utc_ms(now_ms)),
            volume_24h_usd,
            open_interest_usd,
            change_24h,
            quote_at: Some(now_ms),
            updated_at: now_ms,
        });
    }
    Ok(out)
}

pub(crate) async fn fetch_arch_info(http: &reqwest::Client) -> Result<ArchInfo, String> {
    let v = get_json(http, &format!("{ARCH_REST_URL}/v2/info")).await?;
    parse_arch_info(&v)
}

pub(crate) async fn fetch_arch_markets_raw(
    http: &reqwest::Client,
    collateral_decimals: u32,
) -> Result<Vec<ArchMarketSpec>, String> {
    let v = get_json(http, &format!("{ARCH_REST_URL}/v2/markets")).await?;
    parse_arch_markets_raw(&v, collateral_decimals)
}

pub(crate) async fn fetch_arch(http: &reqwest::Client) -> Result<Vec<MarketInfo>, String> {
    let info = fetch_arch_info(http).await?;
    let v = get_json(http, &format!("{ARCH_REST_URL}/v2/markets")).await?;
    parse_arch_markets(&v, info.collateral_decimals, crate::core::util::now_ms())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(s: &str) -> serde_json::Value {
        serde_json::from_str(s).expect("valid json fixture")
    }

    #[test]
    fn scaling_math_btc_and_sol() {
        // USD <-> atoms (6 decimals)
        assert!((atoms_to_usd(1_250_000, 6) - 1.25).abs() < 1e-12);
        assert_eq!(usd_to_atoms(1.25, 6).unwrap(), 1_250_000);
        assert_eq!(usd_to_atoms(-0.5, 6).unwrap(), -500_000);
        assert!(usd_to_atoms(f64::NAN, 6).is_err());

        // BTC-PERP: lots_per_unit = 1_000_000, collateral_decimals = 6
        let btc_lpu = 1_000_000u64;
        assert!((lots_to_qty(250_000, btc_lpu) - 0.25).abs() < 1e-12);
        assert_eq!(qty_to_lots(0.25, btc_lpu).unwrap(), 250_000);
        assert!(qty_to_lots(-0.1, btc_lpu).is_err());
        assert!((atoms_per_lot_to_usd(95_000, btc_lpu, 6) - 95_000.0).abs() < 1e-9);
        assert_eq!(usd_to_atoms_per_lot(95_000.0, btc_lpu, 6).unwrap(), 95_000);

        // SOL-PERP: lots_per_unit = 10_000, collateral_decimals = 6
        let sol_lpu = 10_000u64;
        assert!((lots_to_qty(15_000, sol_lpu) - 1.5).abs() < 1e-12);
        assert_eq!(qty_to_lots(1.5, sol_lpu).unwrap(), 15_000);
        assert!((atoms_per_lot_to_usd(15_234, sol_lpu, 6) - 152.34).abs() < 1e-9);
        assert_eq!(usd_to_atoms_per_lot(152.34, sol_lpu, 6).unwrap(), 15_234);

        // Guard lots_per_unit == 0
        assert_eq!(lots_to_qty(100, 0), 0.0);
        assert!(qty_to_lots(1.0, 0).is_err());
        assert!(usd_to_atoms_per_lot(1.0, 0, 6).is_err());
    }

    #[test]
    fn parse_arch_info_fixture() {
        let ex = "22".repeat(32);
        let v = json(&format!(r#"{{"exchange":"{ex}","collateral_decimals":6}}"#));
        let info = parse_arch_info(&v).unwrap();
        assert_eq!(info.exchange_hex, ex);
        assert_eq!(info.exchange_bytes, [0x22u8; 32]);
        assert_eq!(info.collateral_decimals, 6);

        let v_default = json(&format!(
            r#"{{"exchange":"0x{}"}}"#,
            ex.to_ascii_uppercase()
        ));
        let info2 = parse_arch_info(&v_default).unwrap();
        assert_eq!(info2.exchange_hex, ex);
        assert_eq!(info2.collateral_decimals, DEFAULT_COLLATERAL_DECIMALS);

        assert!(parse_arch_info(&json(r#"{}"#)).is_err());
    }

    #[test]
    fn parse_arch_markets_fixture() {
        let v = json(
            r#"[
                {
                    "market": 0,
                    "symbol": "BTC-PERP",
                    "lots_per_unit": 1000000,
                    "index_price": 95005,
                    "mark_price": 95000,
                    "mark_at_ms": 1800000000000,
                    "marked": true,
                    "bid": 94998,
                    "ask": 95002,
                    "funding_rate_ppm_per_hour": 12,
                    "long_lots": 2000000,
                    "short_lots": 1500000,
                    "initial_margin_ppm": 20000,
                    "maintenance_margin_ppm": 10000,
                    "max_order_lots": 10000000,
                    "max_position_lots": 50000000,
                    "taker_fee_ppm": 500,
                    "volume_24h": 500000000000,
                    "open_24h": 90000,
                    "split": {"closed": false}
                },
                {
                    "market": 1,
                    "symbol": "SOL-PERP",
                    "lots_per_unit": 10000,
                    "index_price": 15000,
                    "mark_price": 15000,
                    "bid": 14998,
                    "ask": 15002,
                    "funding_rate_ppm_per_hour": -5,
                    "long_lots": 10000,
                    "short_lots": 12000,
                    "initial_margin_ppm": 50000,
                    "maintenance_margin_ppm": 25000,
                    "volume_24h": 100000000,
                    "open_24h": 0,
                    "split": null
                },
                {
                    "market": 2,
                    "symbol": "CLOSED-PERP",
                    "lots_per_unit": 10000,
                    "mark_price": 100,
                    "split": {"closed": true}
                },
                {
                    "market": 3,
                    "symbol": "BAD-PERP",
                    "lots_per_unit": 0,
                    "mark_price": 100
                }
            ]"#,
        );

        let raw = parse_arch_markets_raw(&v, 6).unwrap();
        assert_eq!(raw.len(), 2);
        assert_eq!(raw[0].market_id, 0);
        assert_eq!(raw[0].max_order_lots, 10_000_000);
        assert_eq!(raw[0].taker_fee_ppm, 500);

        let rows = parse_arch_markets(&v, 6, 1_800_000_000_000).unwrap();
        assert_eq!(rows.len(), 2);

        let btc = &rows[0];
        assert_eq!(btc.exchange_id, "arch");
        assert_eq!(btc.symbol, "BTC-PERP");
        assert_eq!(btc.base_symbol, "BTC");
        assert_eq!(btc.market_id, Some(0));
        assert_eq!(btc.settlement_currency, "aUSD");
        assert!((btc.step_size.unwrap() - 1e-6).abs() < 1e-12);
        assert!((btc.tick_size.unwrap() - 1.0).abs() < 1e-12);
        assert!((btc.max_leverage.unwrap() - 50.0).abs() < 1e-9);
        assert!((btc.maintenance_margin_fraction.unwrap() - 0.01).abs() < 1e-9);
        assert!((btc.bid_px.unwrap() - 94_998.0).abs() < 1e-9);
        assert!((btc.ask_px.unwrap() - 95_002.0).abs() < 1e-9);
        assert!((btc.mid_px.unwrap() - 95_000.0).abs() < 1e-9);
        assert!((btc.mark_px.unwrap() - 95_000.0).abs() < 1e-9);
        assert!((btc.index_px.unwrap() - 95_005.0).abs() < 1e-9);
        assert!((btc.funding_1h.unwrap() - 0.000012).abs() < 1e-12);
        assert_eq!(btc.funding_interval_hours, Some(1.0));
        assert!((btc.funding_apr.unwrap() - funding_apr_pct(0.000012)).abs() < 1e-9);
        assert!((btc.volume_24h_usd.unwrap() - 500_000.0).abs() < 1e-6);
        assert!((btc.open_interest_usd.unwrap() - 190_000.0).abs() < 1e-6);
        assert!((btc.change_24h.unwrap() - (5_000.0 / 90_000.0)).abs() < 1e-9);

        let sol = &rows[1];
        assert_eq!(sol.base_symbol, "SOL");
        assert!((sol.step_size.unwrap() - 1e-4).abs() < 1e-12);
        assert!((sol.tick_size.unwrap() - 0.01).abs() < 1e-12);
        assert!((sol.max_leverage.unwrap() - 20.0).abs() < 1e-9);
        assert!((sol.bid_px.unwrap() - 149.98).abs() < 1e-9);
        assert!((sol.ask_px.unwrap() - 150.02).abs() < 1e-9);
        assert!((sol.open_interest_usd.unwrap() - 180.0).abs() < 1e-6);
        assert_eq!(sol.change_24h, None);
    }

    #[test]
    fn decimal_qty_to_lots_and_usd_to_atoms_per_lot_avoid_float_drift() {
        assert_eq!(qty_to_lots(0.29, 1000).unwrap(), 290);
        assert_eq!(qty_to_lots(0.1 + 0.2, 1000).unwrap(), 300);
        assert_eq!(qty_to_lots(1.005, 1000).unwrap(), 1005);
        assert_eq!(qty_to_lots(0.1239, 1000).unwrap(), 123);
        assert_eq!(qty_to_lots(0.3 - 0.1 - 0.1, 1000).unwrap(), 100);
        assert_eq!(qty_to_lots(0.15 - 0.05, 1000).unwrap(), 100);
        assert!(qty_to_lots(-1.0, 1000).is_err());
        assert!(qty_to_lots(1.0, 0).is_err());

        // 60_000.0 * 1e6 / 1000 = 60_000_000
        assert_eq!(usd_to_atoms_per_lot(60_000.0, 1000, 6).unwrap(), 60_000_000);
        // 150.02 * 1e6 / 10_000 = 15_002
        assert_eq!(usd_to_atoms_per_lot(150.02, 10_000, 6).unwrap(), 15_002);
        // 0.0001 * 1e6 / 1 = 100
        assert_eq!(usd_to_atoms_per_lot(0.0001, 1, 6).unwrap(), 100);
        assert!(usd_to_atoms_per_lot(-5.0, 1000, 6).is_err());
        assert!(usd_to_atoms_per_lot(5.0, 0, 6).is_err());
    }

    #[test]
    fn directional_usd_to_atoms_per_lot_floors_and_ceils() {
        // 1.0005 * 1e6 / 1_000_000 = 1.0005 atoms/lot
        assert_eq!(
            usd_to_atoms_per_lot_directional(1.0005, 1_000_000, 6, false).unwrap(),
            1
        );
        assert_eq!(
            usd_to_atoms_per_lot_directional(1.0005, 1_000_000, 6, true).unwrap(),
            2
        );
        // Exact integer value is unaffected by rounding direction.
        assert_eq!(
            usd_to_atoms_per_lot_directional(95_000.0, 1_000_000, 6, false).unwrap(),
            95_000
        );
        assert_eq!(
            usd_to_atoms_per_lot_directional(95_000.0, 1_000_000, 6, true).unwrap(),
            95_000
        );
        assert!(usd_to_atoms_per_lot_directional(-1.0, 1_000, 6, false).is_err());
        assert!(usd_to_atoms_per_lot_directional(1.0, 0, 6, true).is_err());
    }
}
