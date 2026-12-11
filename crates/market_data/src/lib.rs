//! `deun-market-data`: in-memory multi-venue market catalog and on-demand
//! multiplexed public order-book streaming engine.
//!
//! Strictly depends only on `deun-core` and `deun-venues`. Upper layers
//! (execution, strategy, desktop shell) consume updates via [`MarketEvent`]
//! broadcast channels and read-only queries.

pub mod catalog;
pub mod realtime;

use deun_core::OrderBook;
use tokio::sync::broadcast;

pub use catalog::{CommonSymbolRank, MarketCatalog, QuoteVenueResult};
pub use realtime::{BOOK_STALE_MS, RealtimeEngine, STREAM_STALE_MS, StreamKey, StreamKeyInput};

/// Outbound events broadcast by `deun-market-data` to any number of subscribers
/// (strategies, execution engine, UI event bridge).
#[derive(Clone, Debug)]
pub enum MarketEvent {
    /// One exchange finished refreshing its instrument catalog or batch quotes.
    CatalogRefreshed {
        exchange_id: String,
        instrument_count: usize,
        ts: i64,
    },
    /// A live order book snapshot was updated from a public WS frame or injection.
    OrderBookUpdated {
        exchange_id: String,
        symbol: String,
        book: OrderBook,
    },
    /// A public multiplexed WS reconnected after a drop — execution layers can
    /// trigger one-shot account/order reconciliation for this exchange.
    StreamReconnected { exchange_id: String, ts: i64 },
}

/// Broadcast sender for [`MarketEvent`].
pub type MarketEventTx = broadcast::Sender<MarketEvent>;
