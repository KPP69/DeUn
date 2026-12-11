//! Property-based tests for `src-tauri` storage & state invariants (I17):
//! - I17: AES-256-GCM vault credential round-trip fidelity & secret redaction.
//! - I17: Concurrent strategy configuration writes never lose updates or corrupt SQLite state.

use deun_core::account::LegRef;
use deun_lib::bridge::WsLogDeduper;
use deun_lib::storage::Storage;
use deun_strategy::spread::config::{SpreadParams, StrategyInstance};
use proptest::prelude::*;
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "deun-prop-{tag}-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn sample_strategy(id: &str) -> StrategyInstance {
    StrategyInstance {
        id: id.to_string(),
        kind: "spread".to_string(),
        mode: "manual".to_string(),
        active_symbol: None,
        leg_a: LegRef {
            account_id: format!("acc-a-{id}"),
            exchange_id: "hyperliquid".to_string(),
            symbol: "BTC".to_string(),
        },
        leg_b: LegRef {
            account_id: format!("acc-b-{id}"),
            exchange_id: "lighter".to_string(),
            symbol: "BTC".to_string(),
        },
        params: SpreadParams::default(),
        enabled: false,
        record_only: false,
        created_at: 1_700_000_000_000,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// I17: Account credentials encrypted into the SQLite AES-256-GCM vault round-trip verbatim,
    /// and never appear in plaintext inside `AccountView`.
    #[test]
    fn prop_i17_vault_credential_roundtrip_and_isolation(
        label in "[A-Za-z0-9_-]{1,16}",
        secret_key in "[0-9a-f]{32,64}",
        wallet in "0x[0-9a-f]{40}",
    ) {
        let dir = temp_dir("vault");
        let storage = Storage::open(&dir).expect("open storage");

        let creds = json!({
            "walletAddress": wallet,
            "privateKey": secret_key,
        });
        let id = uuid::Uuid::new_v4().to_string();
        let view = storage
            .create_account(
                id,
                label,
                "hyperliquid".to_string(),
                "0x1234...abcd".to_string(),
                &creds,
                0.01,
                0.035,
            )
            .expect("create account");

        // View must never leak raw secret_key.
        let view_json = serde_json::to_string(&view).unwrap();
        prop_assert!(!view_json.contains(&secret_key));

        // Decrypt must return exact credentials.
        let (ex, decrypted) = storage
            .decrypt_account_credentials(&view.id)
            .expect("decrypt credentials");
        prop_assert_eq!(ex, "hyperliquid");
        prop_assert_eq!(decrypted, creds);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// I17: Concurrent strategy saves across multiple threads never corrupt SQLite or lose the
    /// final committed snapshot.
    #[test]
    fn prop_i17_concurrent_strategy_persistence_atomic(
        n in 1usize..=8usize,
    ) {
        let dir = temp_dir("strat");
        let storage = Arc::new(Storage::open(&dir).expect("open storage"));

        let mut handles = Vec::new();
        for i in 0..n {
            let st = storage.clone();
            handles.push(std::thread::spawn(move || {
                let items = vec![sample_strategy(&format!("s-{i}"))];
                st.save_strategies(&items).expect("save_strategies");
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        // Loaded snapshot must be a valid, intact 1-element list from one of the writers.
        let loaded = storage.load_strategies();
        prop_assert_eq!(loaded.len(), 1);
        prop_assert_eq!(&loaded[0].kind, "spread");

        let _ = std::fs::remove_dir_all(&dir);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]

    /// I17: A corrupted `vault.key` MUST fail `Storage::open` and NEVER overwrite the original file.
    #[test]
    fn prop_i17_vault_corruption_never_overwrites_key_file(
        garbage in "[!@#$%^&*()]{4,24}",
    ) {
        let dir = temp_dir("corrupt");
        let key_path = dir.join("vault.key");
        std::fs::write(&key_path, &garbage).unwrap();

        let res = Storage::open(&dir);
        prop_assert!(res.is_err(), "corrupted vault.key must fail to open");

        let after = std::fs::read_to_string(&key_path).unwrap();
        prop_assert_eq!(after, garbage, "corrupted vault.key must NEVER be overwritten");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// I17: An account referenced by any persisted strategy MUST be blocked from deletion;
    /// once the strategy is removed, deletion succeeds.
    #[test]
    fn prop_i17_referenced_account_blocked_from_delete(
        strat_id in "[a-z0-9]{4,10}",
    ) {
        let dir = temp_dir("delguard");
        let storage = Storage::open(&dir).expect("open storage");

        let strat = sample_strategy(&strat_id);
        let acc_a_id = strat.leg_a.account_id.clone();
        storage
            .create_account(
                acc_a_id.clone(),
                "LegA".into(),
                "hyperliquid".into(),
                "0x1234...abcd".into(),
                &json!({"privateKey": "aa".repeat(32)}),
                0.01,
                0.035,
            )
            .unwrap();
        storage.save_strategies(&[strat]).unwrap();

        // Must refuse deletion while referenced.
        let blocked = storage.delete_account(&acc_a_id);
        prop_assert!(blocked.is_err(), "referenced account must not be deleted");
        prop_assert!(storage.get_account(&acc_a_id).unwrap().is_some());

        // Clear strategy -> deletion now succeeds.
        storage.save_strategies(&[]).unwrap();
        prop_assert!(storage.delete_account(&acc_a_id).is_ok());
        prop_assert!(storage.get_account(&acc_a_id).unwrap().is_none());

        let _ = std::fs::remove_dir_all(&dir);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    /// WsLogDeduper suppresses consecutive identical states per account and always emits
    /// on first observation or any state transition.
    #[test]
    fn prop_ws_log_deduper_suppresses_consecutive_and_emits_changes(
        events in prop::collection::vec(
            (
                prop::sample::select(vec!["acc-1", "acc-2", "acc-3"]),
                prop::sample::select(vec!["connected", "reconnecting", "degraded", "disconnected"]),
                any::<bool>(),
                prop::option::of(prop::sample::select(vec!["timeout", "eof", "429"])),
            ),
            1..80,
        )
    ) {
        let mut deduper = WsLogDeduper::default();
        let mut expected_last: std::collections::HashMap<&str, (&str, bool, Option<&str>)> =
            std::collections::HashMap::new();

        for (acc, status, degraded, err) in events {
            let state = (status, degraded, err);
            let emitted = deduper.should_log(acc, status, degraded, err);
            let prev = expected_last.get(acc).copied();
            if prev == Some(state) {
                prop_assert!(!emitted, "consecutive identical state must be suppressed");
            } else {
                prop_assert!(emitted, "first event or state change must emit");
                expected_last.insert(acc, state);
            }
        }
    }
}
