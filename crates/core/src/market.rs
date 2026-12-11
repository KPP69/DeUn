//! Standardized market metadata, live quotes, and protocol stream tags.
//!
//! [`MarketInfo`] is the unified catalog row shared by all exchanges and the UI.
//! It splits losslessly into its static contract half ([`Instrument`], persisted
//! in SQLite) and its live market half ([`Quote`], memory-only).

use serde::{Deserialize, Serialize};

use crate::symbol::normalize_base_symbol;

/// Which exchange wire protocol a public market stream speaks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StreamKind {
    Hyperliquid,
    Lighter,
    Arcus,
    OndoPerps,
}

/// One standardized market row shared by all venues.
///
/// `None` means the exchange has no public source for that field; the frontend
/// renders it as `"—"`. `market_id` is internal (e.g. Lighter BBO fill) and
/// skipped on serialization.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct MarketInfo {
    pub exchange_id: String,
    pub symbol: String,
    pub base_symbol: String,
    #[serde(default, skip_serializing)]
    pub market_id: Option<u64>,
    pub settlement_currency: String,
    pub max_leverage: Option<f64>,
    pub tick_size: Option<f64>,
    pub step_size: Option<f64>,
    pub min_notional: Option<f64>,
    pub bid_px: Option<f64>,
    pub ask_px: Option<f64>,
    pub mid_px: Option<f64>,
    pub mark_px: Option<f64>,
    pub index_px: Option<f64>,
    pub funding_rate_raw: Option<f64>,
    /// Funding settlement period in hours.
    pub funding_interval_hours: Option<f64>,
    /// Funding rate normalized to one hour (`raw / interval`).
    pub funding_1h: Option<f64>,
    /// Annualized funding rate in percent (`funding_1h * 24 * 365 * 100`).
    pub funding_apr: Option<f64>,
    /// Next funding settlement, unix ms.
    pub next_funding_time: Option<i64>,
    /// 24h volume in USD.
    pub volume_24h_usd: Option<f64>,
    /// Open interest in USD.
    pub open_interest_usd: Option<f64>,
    /// 24h change as a fraction (`0.0123` = `+1.23%`).
    pub change_24h: Option<f64>,
    /// Local unix ms when quote fields were last updated; never persisted.
    pub quote_at: Option<i64>,
    /// Local unix ms when this row was built.
    pub updated_at: i64,
}

/// Static contract specification persisted across restarts.
#[derive(Clone, Debug, PartialEq)]
pub struct Instrument {
    pub exchange_id: String,
    pub symbol: String,
    pub tick_size: Option<f64>,
    pub step_size: Option<f64>,
    pub min_notional: Option<f64>,
    pub max_leverage: Option<f64>,
    pub funding_interval_h: Option<f64>,
    pub settlement_currency: String,
    pub market_id: Option<u64>,
    pub status: String,
    pub updated_at: i64,
}

/// Memory-only live quote fields for one market.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Quote {
    pub mark_px: Option<f64>,
    pub index_px: Option<f64>,
    pub bid_px: Option<f64>,
    pub ask_px: Option<f64>,
    pub mid_px: Option<f64>,
    pub funding_rate_raw: Option<f64>,
    pub funding_1h: Option<f64>,
    pub funding_apr: Option<f64>,
    pub next_funding_time: Option<i64>,
    pub volume_24h_usd: Option<f64>,
    pub open_interest_usd: Option<f64>,
    pub change_24h: Option<f64>,
    pub quote_at: Option<i64>,
}

/// One symbol's live quote fields from a batch quote refresh.
///
/// `None` leaves the existing stored field untouched on merge. Bid/ask/mid
/// are intentionally omitted — they come only from real order-book updates.
#[derive(Clone, Debug, PartialEq)]
pub struct QuoteUpdate {
    pub symbol: String,
    pub mark_px: Option<f64>,
    pub index_px: Option<f64>,
    pub funding_rate_raw: Option<f64>,
    pub funding_1h: Option<f64>,
    pub funding_apr: Option<f64>,
    pub next_funding_time: Option<i64>,
    pub volume_24h_usd: Option<f64>,
    pub open_interest_usd: Option<f64>,
    pub change_24h: Option<f64>,
}

impl MarketInfo {
    /// Split into static [`Instrument`] and live [`Quote`] losslessly.
    pub fn split(&self) -> (Instrument, Quote) {
        (
            Instrument {
                exchange_id: self.exchange_id.clone(),
                symbol: self.symbol.clone(),
                tick_size: self.tick_size,
                step_size: self.step_size,
                min_notional: self.min_notional,
                max_leverage: self.max_leverage,
                funding_interval_h: self.funding_interval_hours,
                settlement_currency: self.settlement_currency.clone(),
                market_id: self.market_id,
                status: "trading".to_string(),
                updated_at: self.updated_at,
            },
            Quote {
                mark_px: self.mark_px,
                index_px: self.index_px,
                bid_px: self.bid_px,
                ask_px: self.ask_px,
                mid_px: self.mid_px,
                funding_rate_raw: self.funding_rate_raw,
                funding_1h: self.funding_1h,
                funding_apr: self.funding_apr,
                next_funding_time: self.next_funding_time,
                volume_24h_usd: self.volume_24h_usd,
                open_interest_usd: self.open_interest_usd,
                change_24h: self.change_24h,
                quote_at: self.quote_at,
            },
        )
    }

    /// Reassemble a [`MarketInfo`] row from its static and live halves.
    pub fn assemble(ins: &Instrument, q: &Quote) -> Self {
        Self {
            exchange_id: ins.exchange_id.clone(),
            symbol: ins.symbol.clone(),
            base_symbol: normalize_base_symbol(&ins.symbol),
            market_id: ins.market_id,
            settlement_currency: ins.settlement_currency.clone(),
            max_leverage: ins.max_leverage,
            tick_size: ins.tick_size,
            step_size: ins.step_size,
            min_notional: ins.min_notional,
            bid_px: q.bid_px,
            ask_px: q.ask_px,
            mid_px: q.mid_px,
            mark_px: q.mark_px,
            index_px: q.index_px,
            funding_rate_raw: q.funding_rate_raw,
            funding_interval_hours: ins.funding_interval_h,
            funding_1h: q.funding_1h,
            funding_apr: q.funding_apr,
            next_funding_time: q.next_funding_time,
            volume_24h_usd: q.volume_24h_usd,
            open_interest_usd: q.open_interest_usd,
            change_24h: q.change_24h,
            quote_at: q.quote_at,
            updated_at: ins.updated_at,
        }
    }

    /// Project the row's live quote fields into a [`QuoteUpdate`].
    pub fn to_quote_update(&self) -> QuoteUpdate {
        QuoteUpdate {
            symbol: self.symbol.clone(),
            mark_px: self.mark_px,
            index_px: self.index_px,
            funding_rate_raw: self.funding_rate_raw,
            funding_1h: self.funding_1h,
            funding_apr: self.funding_apr,
            next_funding_time: self.next_funding_time,
            volume_24h_usd: self.volume_24h_usd,
            open_interest_usd: self.open_interest_usd,
            change_24h: self.change_24h,
        }
    }
}

/// Hourly funding rate from a raw periodic rate.
pub fn funding_1h_from(raw: f64, interval_hours: f64) -> f64 {
    raw / interval_hours
}

/// Annualized funding rate in percent (simple multiple, no compounding).
pub fn funding_apr_pct(funding_1h: f64) -> f64 {
    funding_1h * 24.0 * 365.0 * 100.0
}

/// Next whole-hour UTC boundary after `now_ms` (unix ms).
pub fn next_hour_utc_ms(now_ms: i64) -> i64 {
    (now_ms / 3_600_000 + 1) * 3_600_000
}

/// Parse a JSON number or numeric string as `Option<f64>`.
pub fn opt_f64(v: &serde_json::Value) -> Option<f64> {
    match v {
        serde_json::Value::Number(n) => n.as_f64(),
        serde_json::Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// Extract a string field from a JSON object.
pub fn str_field<'a>(v: &'a serde_json::Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(serde_json::Value::as_str)
}

/// Extract a numeric (or numeric-string) field from a JSON object.
pub fn num_field(v: &serde_json::Value, key: &str) -> Option<f64> {
    v.get(key).and_then(opt_f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn funding_conversions() {
        let one_h = funding_1h_from(0.0008, 8.0);
        assert!((one_h - 0.0001).abs() < 1e-12);
        assert!((funding_apr_pct(one_h) - 87.6).abs() < 1e-9);
        assert!((funding_apr_pct(0.0000125) - 10.95).abs() < 1e-9);
    }

    #[test]
    fn next_hour_utc_ms_cases() {
        let now = 1_795_621_440_000i64;
        assert_eq!(next_hour_utc_ms(now), 1_795_622_400_000i64);
        assert_eq!(next_hour_utc_ms(1_795_622_400_000), 1_795_626_000_000);
    }

    #[test]
    fn split_assemble_round_trip_is_lossless() {
        for (exchange_id, symbol, base_symbol) in [
            ("hyperliquid", "BTC", "BTC"),
            ("entropy", "io:NVDA", "NVDA"),
        ] {
            let row = MarketInfo {
                exchange_id: exchange_id.into(),
                symbol: symbol.into(),
                base_symbol: base_symbol.into(),
                market_id: Some(7),
                settlement_currency: "USDC".into(),
                max_leverage: Some(40.0),
                tick_size: Some(0.5),
                step_size: Some(0.001),
                min_notional: Some(10.0),
                bid_px: Some(58000.0),
                ask_px: Some(58001.0),
                mid_px: Some(58000.5),
                mark_px: Some(58000.5),
                index_px: Some(58000.0),
                funding_rate_raw: Some(0.0008),
                funding_interval_hours: Some(1.0),
                funding_1h: Some(0.0008),
                funding_apr: Some(700.8),
                next_funding_time: Some(1_800_000_000_000),
                volume_24h_usd: Some(1_234_567.0),
                open_interest_usd: Some(9_876_543.0),
                change_24h: Some(0.0123),
                quote_at: Some(1_700_000_000_000),
                updated_at: 1_700_000_000_000,
            };
            let (ins, quote) = row.split();
            assert_eq!(MarketInfo::assemble(&ins, &quote), row);
        }
    }
}
