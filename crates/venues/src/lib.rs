//! `deun-venues`: unified network transport and exchange driver registry.
//!
//! Strictly depends only on `deun-core` (never on database, UI, strategy,
//! or execution engines). Private drivers emit outbound [`PrivateEvent`]s
//! through [`PrivateEventTx`] instead of coupling to an upper-layer context.

use std::sync::Arc;

use deun_core::{PrivateEvent, PrivateVenue, PublicVenue, VenueSchema};
use tokio::sync::mpsc;

pub mod arcus;
pub mod common;
pub mod hyperliquid;
pub mod lighter;
pub mod ondoperps;
pub mod transport;

/// Outbound channel through which every [`PrivateVenue`] emits account,
/// order, fill, and connection-state events to the execution layer.
pub type PrivateEventTx = mpsc::UnboundedSender<PrivateEvent>;

/// Factory context passed when instantiating a connected [`PrivateVenue`].
/// Passed to each private venue driver so it emits typed outbound events.
#[derive(Clone)]
pub struct PrivateVenueConfig {
    pub account_id: String,
    pub events_tx: PrivateEventTx,
}

/// Return all registered public venues.
pub fn all_public_venues() -> &'static [&'static dyn PublicVenue] {
    static ALL: [&'static dyn PublicVenue; 6] = [
        &hyperliquid::HYPERLIQUID,
        &hyperliquid::ENTROPY,
        &lighter::LIGHTER,
        &lighter::LIGHTER_ROBINHOOD,
        &arcus::ARCUS,
        &ondoperps::ONDOPERPS,
    ];
    &ALL
}

/// Look up a registered public venue by stable id (e.g. `"hyperliquid"`).
pub fn find_public_venue(id: &str) -> Option<&'static dyn PublicVenue> {
    all_public_venues().iter().copied().find(|v| v.id() == id)
}

/// Build the full frontend account-form schema list straight from the registry.
pub fn venue_schemas() -> Vec<VenueSchema> {
    all_public_venues().iter().map(|v| v.schema()).collect()
}

/// Instantiate a connected private venue driver by exchange id and credentials.
pub fn build_private_venue(
    exchange_id: &str,
    creds: &serde_json::Value,
    cfg: PrivateVenueConfig,
) -> Result<Arc<dyn PrivateVenue>, String> {
    match exchange_id {
        "hyperliquid" => hyperliquid::HYPERLIQUID.build_private(creds, cfg),
        "entropy" => hyperliquid::ENTROPY.build_private(creds, cfg),
        "lighter" => lighter::LIGHTER.build_private(creds, cfg),
        "lighter_robinhood" => lighter::LIGHTER_ROBINHOOD.build_private(creds, cfg),
        "arcus" => arcus::ARCUS.build_private(creds, cfg),
        "ondoperps" => ondoperps::ONDOPERPS.build_private(creds, cfg),
        _ => Err(format!("未知或尚未注册的交易所：{exchange_id}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_exposes_all_registered_venue_schemas() {
        let schemas = venue_schemas();
        assert_eq!(schemas.len(), 6);
        assert_eq!(schemas[0].id, "hyperliquid");
        assert_eq!(schemas[0].capabilities.max_orders_per_min, Some(120));
        assert_eq!(schemas[1].id, "entropy");
        assert_eq!(schemas[1].symbol_prefix, Some("io:"));
        assert!(schemas[1].capabilities.isolated_margin_only);
        assert_eq!(schemas[2].id, "lighter");
        assert!(schemas[2].capabilities.ws_trading);
        assert_eq!(schemas[3].id, "lighter_robinhood");
        assert_eq!(schemas[3].name, "RH Lighter");
        assert_eq!(schemas[4].id, "arcus");
        assert!(schemas[4].capabilities.ws_trading);
        assert_eq!(schemas[5].id, "ondoperps");
        assert_eq!(schemas[5].name, "Ondo Perps");
        assert!(!schemas[5].capabilities.ws_trading);
        assert!(schemas[5].capabilities.trigger_orders);
    }
}
