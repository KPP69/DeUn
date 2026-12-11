//! Property-based tests for `deun-market-data` invariants (I7):
//! - I7: `rank_common_symbols` returns the exact intersection of selected exchanges,
//!   deduplicated, with deterministic ordering.
//! - I7: `RealtimeEngine` isolates subscriptions per `owner`, so releasing one owner
//!   never drops another owner's active stream.

use deun_core::market::Instrument;
use deun_market_data::{MarketCatalog, RealtimeEngine, StreamKey};
use proptest::prelude::*;
use std::collections::BTreeSet;
use std::sync::Arc;

fn make_instrument(exchange: &str, base: &str) -> Instrument {
    Instrument {
        exchange_id: exchange.to_string(),
        symbol: format!("{base}-USD"),
        tick_size: Some(0.01),
        step_size: Some(0.001),
        min_notional: Some(5.0),
        max_leverage: Some(20.0),
        funding_interval_h: Some(1.0),
        settlement_currency: "USD".to_string(),
        market_id: None,
        status: "active".to_string(),
        updated_at: 1_700_000_000_000,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// I7: `rank_common_symbols` returns only symbols present on BOTH venues, with no duplicates
    /// and deterministic ranking.
    #[test]
    fn prop_i7_rank_common_symbols_intersection_and_determinism(
        syms_a in prop::collection::btree_set("[A-Z]{2,5}", 1..=12),
        syms_b in prop::collection::btree_set("[A-Z]{2,5}", 1..=12),
    ) {
        let catalog = MarketCatalog::new();
        let mut instruments = Vec::new();
        for s in &syms_a {
            instruments.push(make_instrument("hyperliquid", s));
        }
        for s in &syms_b {
            instruments.push(make_instrument("lighter", s));
        }
        catalog.seed_instruments(instruments);

        for (i, s) in syms_a.iter().enumerate() {
            let px = 100.0 + i as f64;
            catalog.apply_bbo("hyperliquid", &format!("{s}-USD"), Some(px - 0.1), Some(px + 0.1));
        }
        for (i, s) in syms_b.iter().enumerate() {
            let px = 100.0 + i as f64;
            catalog.apply_bbo("lighter", &format!("{s}-USD"), Some(px - 0.1), Some(px + 0.1));
        }

        let ranked1 = catalog.rank_common_symbols("hyperliquid", "lighter", "spread");
        let ranked2 = catalog.rank_common_symbols("hyperliquid", "lighter", "spread");

        prop_assert_eq!(ranked1.len(), ranked2.len());
        for (a, b) in ranked1.iter().zip(ranked2.iter()) {
            prop_assert_eq!(&a.base_symbol, &b.base_symbol);
        }

        let expected_intersection: BTreeSet<String> = syms_a.intersection(&syms_b).cloned().collect();
        let mut seen = BTreeSet::new();
        for entry in &ranked1 {
            prop_assert!(
                expected_intersection.contains(&entry.base_symbol),
                "symbol {} not in intersection",
                entry.base_symbol
            );
            prop_assert!(seen.insert(entry.base_symbol.clone()), "duplicate symbol in ranking");
        }
    }

    /// I7: `RealtimeEngine` owner-scoped subscriptions are strictly isolated:
    /// releasing `owner_a` never drops streams still pinned by `owner_b`.
    #[test]
    fn prop_i7_realtime_engine_owner_isolation(
        syms_a in prop::collection::btree_set("[A-Z]{2,4}", 1..=6),
        syms_b in prop::collection::btree_set("[A-Z]{2,4}", 1..=6),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let catalog = Arc::new(MarketCatalog::new());
            let engine = RealtimeEngine::new(catalog);

            let keys_a: Vec<StreamKey> = syms_a
                .iter()
                .map(|s| ("hyperliquid".to_string(), s.clone()))
                .collect();
            let keys_b: Vec<StreamKey> = syms_b
                .iter()
                .map(|s| ("hyperliquid".to_string(), s.clone()))
                .collect();

            engine.replace_wanted_for("page:data", keys_a.clone());
            engine.replace_wanted_for("strategy:s1", keys_b.clone());

            for k in &keys_a {
                assert!(engine.is_wanted(k));
            }
            for k in &keys_b {
                assert!(engine.is_wanted(k));
            }

            engine.release_all_for("page:data");
            for k in &keys_b {
                assert!(engine.is_wanted(k), "strategy stream {:?} dropped by page release", k);
            }
            for k in &keys_a {
                if !keys_b.contains(k) {
                    assert!(!engine.is_wanted(k), "unshared page stream {:?} leaked", k);
                }
            }
        });
    }
}
