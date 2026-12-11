//! Pure outbound domain events emitted by venue drivers.
//!
//! Replacing DeSSS v1's upward-coupled `VenueCtx` with typed outbound events
//! ensures `deun-venues` never depends on `deun-market-data`, `deun-execution`,
//! `EventBus`, or SQLite stores.

use crate::account::AccountLive;
use crate::book::OrderBook;
use crate::market::{MarketInfo, QuoteUpdate};
use crate::order::{Order, TradeInfo};

/// Public market-data events produced by a [`crate::PublicVenue`] or feed.
#[derive(Clone, Debug)]
pub enum MarketEvent {
    BookUpdated(OrderBook),
    QuoteUpdated {
        exchange_id: String,
        updates: Vec<QuoteUpdate>,
        ts: i64,
    },
    CatalogUpdated {
        exchange_id: String,
        markets: Vec<MarketInfo>,
        ts: i64,
    },
}

/// Private account and execution events produced by a [`crate::PrivateVenue`].
#[derive(Clone, Debug)]
pub enum PrivateEvent {
    AccountUpdated(AccountLive),
    OrderUpdated(Order),
    FillReceived(TradeInfo),
    ConnectionStateChanged {
        account_id: String,
        adapter_id: String,
        status: String,
        degraded: bool,
        error: Option<String>,
        ts: i64,
    },
}
