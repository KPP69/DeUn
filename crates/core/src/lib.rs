//! `deun-core`: zero-network, zero-DB, zero-UI domain types, `Decimal`
//! precision arithmetic, order state machine, order-book continuity engine,
//! and standard venue traits.
//!
//! All wire DTOs preserve 100% JSON compatibility (`camelCase` struct fields,
//! `snake_case` [`OrderStatus`]) with the DeUn desktop frontend.

pub mod account;
pub mod book;
pub mod error;
pub mod event;
pub mod market;
pub mod order;
pub mod precision;
pub mod request;
pub mod sanitize;
pub mod symbol;
pub mod venue;
pub mod venue_capabilities;

pub use account::{AccountLive, LegRef, LivePosition};
pub use book::{BookGap, BookState, OrderBook, PriceLevel, SyncState};
pub use error::{RejectReason, UNKNOWN_OID, VenueError, VenueResult};
pub use event::{MarketEvent, PrivateEvent};
pub use market::{
    Instrument, MarketInfo, Quote, QuoteUpdate, StreamKind, funding_1h_from, funding_apr_pct,
    next_hour_utc_ms,
};
pub use order::{Order, OrderInfo, OrderStatus, TradeInfo};
pub use request::{OrderRequest, PlaceOrderInput};
pub use sanitize::{sanitize_error, strip_urls};
pub use symbol::{normalize_base_symbol, venue_display_name};
pub use venue::{PrivateVenue, PublicVenue, StreamPlan, VenueMeta};
pub use venue_capabilities::{
    CredentialField, CredentialKind, NumberViolation, VenueCapabilities, VenueSchema,
    VenueSchemaField, check_number_bounds,
};
