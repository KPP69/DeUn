use crate::AppState;
use std::sync::Arc;
use tauri::{AppHandle, Emitter, State};

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct AppInfo {
    pub name: String,
    pub version: String,
    pub data_dir: String,
    pub db_path: String,
    pub portable: bool,
}
#[tauri::command]
pub fn get_app_info(state: State<'_, Arc<AppState>>) -> AppInfo {
    AppInfo {
        name: "DeUn".into(),
        version: env!("CARGO_PKG_VERSION").into(),
        data_dir: state.paths.data_dir.display().to_string(),
        db_path: state.paths.db_path.display().to_string(),
        portable: true,
    }
}
fn format_proxy_for_log(raw: Option<String>) -> String {
    match raw {
        Some(url) => {
            let redacted = crate::net::redact_url_for_log(&url);
            redacted
                .strip_prefix("http://")
                .unwrap_or(&redacted)
                .to_string()
        }
        None => "直连".to_string(),
    }
}

fn select_lagged_order_replay(
    orders: Vec<crate::core::types::OrderInfo>,
) -> Vec<crate::core::types::OrderInfo> {
    let (mut terminal, mut open): (Vec<_>, Vec<_>) =
        orders.into_iter().partition(|o| o.status.is_terminal());
    terminal.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| b.client_order_id.cmp(&a.client_order_id))
    });
    terminal.truncate(100);
    terminal.reverse();
    open.sort_by(|a, b| {
        a.created_at
            .cmp(&b.created_at)
            .then_with(|| a.client_order_id.cmp(&b.client_order_id))
    });
    terminal.extend(open);
    terminal
}

fn merge_order_update(
    prev: crate::core::types::OrderInfo,
    next: crate::core::types::OrderInfo,
) -> crate::core::types::OrderInfo {
    use crate::core::types::OrderStatus;

    let prev_terminal = prev.status.is_terminal();
    let next_terminal = next.status.is_terminal();
    let max_filled = prev.filled_quantity.max(next.filled_quantity);
    let prev_newer = prev.updated_at > 0 && next.updated_at > 0 && next.updated_at < prev.updated_at;

    let mut out = if prev_terminal && !next_terminal {
        // Never overwrite a terminal status with a late non-terminal update.
        prev.clone()
    } else if !prev_terminal && next_terminal {
        // Always accept transition into a terminal status.
        next.clone()
    } else if prev_terminal && next_terminal {
        if prev.status == OrderStatus::Filled && next.status != OrderStatus::Filled {
            prev.clone()
        } else if next.status == OrderStatus::Filled && prev.status != OrderStatus::Filled {
            next.clone()
        } else if prev_newer {
            prev.clone()
        } else {
            next.clone()
        }
    } else if prev_newer {
        prev.clone()
    } else {
        next.clone()
    };

    // Preserve monotonic fill progress and fill metadata across coalesced updates.
    if max_filled > out.filled_quantity {
        out.filled_quantity = max_filled;
        if out.quantity > 0.0 {
            out.remaining_quantity = (out.quantity - out.filled_quantity).max(0.0);
        } else {
            out.remaining_quantity = out.remaining_quantity.min(prev.remaining_quantity);
        }
    }
    if out.average_fill_price.is_none() {
        out.average_fill_price = prev.average_fill_price.or(next.average_fill_price);
    }
    if out.order_id.is_empty() {
        if !prev.order_id.is_empty() {
            out.order_id = prev.order_id.clone();
        } else if !next.order_id.is_empty() {
            out.order_id = next.order_id.clone();
        }
    }
    if !out.status.is_terminal()
        && prev.status == OrderStatus::PartiallyFilled
        && out.filled_quantity > 0.0
    {
        out.status = OrderStatus::PartiallyFilled;
    }

    out
}

fn order_coalesce_key(order: &crate::core::types::OrderInfo) -> (String, String) {
    let second = if !order.client_order_id.is_empty() {
        order.client_order_id.clone()
    } else if !order.order_id.is_empty() {
        format!("__oid__:{}", order.order_id)
    } else {
        String::new()
    };
    (order.account_id.clone(), second)
}

fn should_bypass_order_coalesce(order: &crate::core::types::OrderInfo) -> bool {
    order.client_order_id.is_empty() && order.order_id.is_empty()
}

fn insert_coalesced_order(
    pending: &mut std::collections::HashMap<(String, String), crate::core::types::OrderInfo>,
    order: crate::core::types::OrderInfo,
) {
    let key = order_coalesce_key(&order);
    if let Some(prev) = pending.remove(&key) {
        pending.insert(key, merge_order_update(prev, order));
    } else {
        pending.insert(key, order);
    }
}

fn enqueue_or_emit_order(
    handle: &AppHandle,
    pending: &mut std::collections::HashMap<(String, String), crate::core::types::OrderInfo>,
    order: crate::core::types::OrderInfo,
) {
    if should_bypass_order_coalesce(&order) {
        if let Err(e) = handle.emit("order://update", order) {
            tracing::debug!("[bus] emit order://update failed: {e}");
        }
    } else {
        insert_coalesced_order(pending, order);
    }
}

fn flush_dirty_orders(
    handle: &AppHandle,
    dirty_orders: &mut std::collections::HashMap<(String, String), crate::core::types::OrderInfo>,
) {
    if dirty_orders.is_empty() {
        return;
    }
    let mut batch: Vec<crate::core::types::OrderInfo> =
        dirty_orders.drain().map(|(_, order)| order).collect();
    batch.sort_by(|a, b| {
        a.updated_at
            .cmp(&b.updated_at)
            .then_with(|| a.client_order_id.cmp(&b.client_order_id))
    });
    for o in batch {
        if let Err(e) = handle.emit("order://update", o) {
            tracing::debug!("[bus] emit order://update failed: {e}");
        }
    }
}

pub fn spawn_bus_forwarder(
    handle: AppHandle,
    state: Arc<AppState>,
) -> tauri::async_runtime::JoinHandle<()> {
    tauri::async_runtime::spawn(async move {
        let mut rx = state.bus.subscribe();
        let mut book_rx = state.bus.subscribe_books();
        // Announce the console pipeline itself, after subscribing: if
        // this line shows up in the drawer, the whole log path works.
        // (A log published before subscribe would be lost.)
        state.bus.log(
            "debug",
            "系统",
            format!(
                "[系统就绪] 控制台已连接 · 代理：{}",
                format_proxy_for_log(crate::net::proxy::resolve_proxy())
            ),
        );
        // B8 + P4 + W1-A: Coalesce high-frequency orderbook frames into a single
        // batched `market://books` emit every 200ms (5 Hz) to the WebView with
        // 1-level BBO only, and coalesce burst `order://update` events every
        // 30ms monotonically by `(account_id, client_order_id)` while keeping
        // AccountLive / Log / CatalogUpdated immediate.
        let mut dirty_books: std::collections::HashMap<
            (Arc<str>, Arc<str>),
            Arc<crate::core::types::OrderBook>,
        > = std::collections::HashMap::new();
        let mut dirty_orders: std::collections::HashMap<
            (String, String),
            crate::core::types::OrderInfo,
        > = std::collections::HashMap::new();
        let mut flush_tick = tokio::time::interval(std::time::Duration::from_millis(200));
        flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut order_flush_tick = tokio::time::interval(std::time::Duration::from_millis(30));
        order_flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = flush_tick.tick(), if !dirty_books.is_empty() => {
                    let drained: Vec<Arc<crate::core::types::OrderBook>> =
                        dirty_books.drain().map(|(_, book)| book).collect();
                    if !drained.is_empty() {
                        let batch: Vec<crate::core::types::OrderBook> = drained
                            .into_iter()
                            .map(|b| crate::core::types::OrderBook {
                                adapter_id: b.adapter_id.clone(),
                                symbol: b.symbol.clone(),
                                bids: b.bids.iter().take(1).cloned().collect(),
                                asks: b.asks.iter().take(1).cloned().collect(),
                                ts: b.ts,
                            })
                            .collect();
                        if let Err(e) = handle.emit("market://books", &batch) {
                            tracing::debug!("[bus] emit market://books failed: {e}");
                        }
                    }
                }
                _ = order_flush_tick.tick(), if !dirty_orders.is_empty() => {
                    flush_dirty_orders(&handle, &mut dirty_orders);
                }
                book = book_rx.recv() => {
                    match book {
                        Ok(b) => {
                            let slot = state.bus.get_or_register_slot(&b.adapter_id, &b.symbol);
                            dirty_books.insert((Arc::clone(&slot.adapter_id), Arc::clone(&slot.symbol)), b);
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!(
                                "[bus] book forwarder lagged, skipped {n} book updates; re-hydrating snapshot"
                            );
                            for b in state.bus.snapshot_books_arc() {
                                let slot = state.bus.get_or_register_slot(&b.adapter_id, &b.symbol);
                                dirty_books.insert((Arc::clone(&slot.adapter_id), Arc::clone(&slot.symbol)), b);
                            }
                            continue;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            flush_dirty_orders(&handle, &mut dirty_orders);
                            break;
                        }
                    }
                }
                recv = rx.recv() => match recv {
                    Ok(ev) => match ev {
                        crate::bus::AppEvent::Book(b) => {
                            let slot = state.bus.get_or_register_slot(&b.adapter_id, &b.symbol);
                            dirty_books.insert((Arc::clone(&slot.adapter_id), Arc::clone(&slot.symbol)), Arc::new(b));
                        }
                        crate::bus::AppEvent::AccountLive(a) => {
                            if let Err(e) = handle.emit("account://live", a) {
                                tracing::debug!("[bus] emit account://live failed: {e}");
                            }
                        }
                        crate::bus::AppEvent::OrderUpdate(o) => {
                            enqueue_or_emit_order(&handle, &mut dirty_orders, o);
                        }
                        crate::bus::AppEvent::Log(line) => {
                            if let Err(e) = handle.emit("app://log", line) {
                                tracing::debug!("[bus] emit app://log failed: {e}");
                            }
                        }
                        crate::bus::AppEvent::CatalogUpdated => {
                            if let Err(e) = handle.emit("catalog://updated", ()) {
                                tracing::debug!("[bus] emit catalog://updated failed: {e}");
                            }
                        }
                    },
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!(
                            "[bus] forwarder lagged, skipped {n} events; re-hydrating snapshots"
                        );
                        state.bus.log(
                            "warn",
                            "系统",
                            format!("事件流积压，已跳过 {n} 条实时事件并重新同步快照"),
                        );
                        for a in state.sync.live_states() {
                            if let Err(e) = handle.emit("account://live", a) {
                                tracing::debug!("[bus] emit account://live (lag replay) failed: {e}");
                            }
                        }
                        for o in select_lagged_order_replay(state.orders.list()) {
                            enqueue_or_emit_order(&handle, &mut dirty_orders, o);
                        }
                        if let Err(e) = handle.emit("catalog://updated", ()) {
                            tracing::debug!("[bus] emit catalog://updated (lag replay) failed: {e}");
                        }
                        continue;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        flush_dirty_orders(&handle, &mut dirty_orders);
                        break;
                    }
                }
            }
        }
    })
}

// ---- Runtime snapshot + proxy settings ----

/// Latest in-memory books + account states + recent logs, for the
/// frontend to show numbers immediately after a refresh instead of
/// waiting for the next REST poll.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeSnapshot {
    pub books: Vec<crate::core::types::OrderBook>,
    pub live: Vec<crate::core::types::AccountLive>,
    pub logs: Vec<crate::bus::LogEntry>,
}

#[tauri::command]
pub fn get_runtime_snapshot(state: State<'_, Arc<AppState>>) -> RuntimeSnapshot {
    RuntimeSnapshot {
        books: state.bus.snapshot_books(),
        live: state.sync.live_states(),
        logs: state.bus.snapshot_logs(),
    }
}

/// Effective proxy: the user-configured one plus what is actually in
/// effect (custom file > env vars > Windows system proxy).
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[cfg_attr(test, derive(ts_rs::TS))]
#[cfg_attr(test, ts(export, export_to = "../../src/lib/generated/"))]
pub struct ProxyState {
    pub custom: Option<String>,
    pub effective: Option<String>,
}

fn build_proxy_state() -> ProxyState {
    ProxyState {
        custom: crate::net::proxy::read_proxy_file_pub()
            .map(|u| crate::net::redact_url_for_log(&u)),
        effective: crate::net::proxy::resolve_proxy()
            .map(|u| crate::net::redact_url_for_log(&u)),
    }
}

#[tauri::command]
pub fn get_proxy() -> ProxyState {
    build_proxy_state()
}

/// Set (or clear with an empty string) the custom local proxy, e.g.
/// `http://127.0.0.1:7897` for Clash Verge. Resets the shared HTTP client,
/// reconnects public & private WS streams, and clears catalog error backoffs
/// so all connected adapters pick up the new proxy immediately.
#[tauri::command]
pub fn set_proxy(state: State<'_, Arc<AppState>>, url: String) -> Result<ProxyState, String> {
    let trimmed = url.trim();
    crate::net::proxy::write_proxy_file(if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    })?;
    crate::net::reset_http_client();
    state.streams.reconnect_all();
    state.sync.reconnect_all_ws();
    state.catalog.clear_error_backoffs();
    Ok(build_proxy_state())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_proxy_for_log_strips_credentials_and_http_scheme() {
        assert_eq!(
            format_proxy_for_log(Some("http://alice:secret@127.0.0.1:7897".to_string())),
            "127.0.0.1:7897"
        );
        assert_eq!(
            format_proxy_for_log(Some("http://127.0.0.1:7897".to_string())),
            "127.0.0.1:7897"
        );
        assert_eq!(format_proxy_for_log(None), "直连");
    }

    #[test]
    fn build_proxy_state_redacts_custom_and_effective_credentials() {
        let saved: Vec<(String, Option<String>)> =
            ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"]
                .iter()
                .map(|k| (k.to_string(), std::env::var(k).ok()))
                .collect();
        for k in ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"] {
            std::env::remove_var(k);
        }
        std::env::set_var("HTTP_PROXY", "http://alice:secret@127.0.0.1:7897");

        let path = crate::portable::data_dir().join("proxy.json");
        let prev_file = std::fs::read_to_string(&path).ok();
        crate::net::proxy::write_proxy_file(Some("http://alice:secret@127.0.0.1:7897"))
            .expect("write custom proxy");

        let ps = build_proxy_state();
        assert_eq!(ps.custom.as_deref(), Some("http://127.0.0.1:7897"));
        assert_eq!(ps.effective.as_deref(), Some("http://127.0.0.1:7897"));

        match prev_file {
            Some(old) => {
                let _ = std::fs::write(&path, old);
            }
            None => {
                let _ = std::fs::remove_file(&path);
            }
        }
        for (k, v) in saved {
            match v {
                Some(v) => std::env::set_var(&k, v),
                None => std::env::remove_var(&k),
            }
        }
    }

    fn make_test_order(
        client_order_id: &str,
        status: crate::core::types::OrderStatus,
        created_at: i64,
        updated_at: i64,
    ) -> crate::core::types::OrderInfo {
        crate::core::types::OrderInfo {
            order_id: String::new(),
            client_order_id: client_order_id.to_string(),
            exchange_id: "test".to_string(),
            account_id: "acc".to_string(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status,
            price: Some(100.0),
            quantity: 1.0,
            filled_quantity: 0.0,
            remaining_quantity: 1.0,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: "manual".to_string(),
            created_at,
            updated_at,
        }
    }

    #[test]
    fn select_lagged_order_replay_retains_recently_updated_and_breaks_ties_deterministically() {
        let mut orders = Vec::new();
        // 100 newer-created terminal orders: updated_at ranges from 10 to 109.
        for i in 0..100_i64 {
            orders.push(make_test_order(
                &format!("t-{i:03}"),
                crate::core::types::OrderStatus::Filled,
                1000 + i,
                10 + i,
            ));
        }
        // Two tied terminal orders at updated_at = 150 (created earlier than the batch).
        orders.push(make_test_order(
            "tie-b",
            crate::core::types::OrderStatus::Canceled,
            50,
            150,
        ));
        orders.push(make_test_order(
            "tie-a",
            crate::core::types::OrderStatus::Canceled,
            60,
            150,
        ));
        // Much older created_at GTC order that just terminated with the newest updated_at.
        orders.push(make_test_order(
            "gtc-just-filled",
            crate::core::types::OrderStatus::Filled,
            1,
            200,
        ));

        // Open orders with reversed input order and a created_at tie.
        orders.push(make_test_order(
            "open-late",
            crate::core::types::OrderStatus::Open,
            300,
            300,
        ));
        orders.push(make_test_order(
            "open-tie-b",
            crate::core::types::OrderStatus::Open,
            200,
            250,
        ));
        orders.push(make_test_order(
            "open-tie-a",
            crate::core::types::OrderStatus::PartiallyFilled,
            200,
            210,
        ));

        let replayed = select_lagged_order_replay(orders);
        let ids: Vec<&str> = replayed.iter().map(|o| o.client_order_id.as_str()).collect();

        // Total: 100 capped terminal + 3 open.
        assert_eq!(ids.len(), 103);

        // Oldest 3 terminal orders (t-000, t-001, t-002 with updated_at 10..12) were evicted.
        assert!(!ids.contains(&"t-000"));
        assert!(!ids.contains(&"t-001"));
        assert!(!ids.contains(&"t-002"));

        // Remaining 97 batch terminals come first (oldest-first: t-003..=t-099),
        // then the tied pair ordered deterministically by client_order_id ascending,
        // then the older created_at GTC order with newest updated_at.
        assert_eq!(ids[0], "t-003");
        assert_eq!(ids[96], "t-099");
        assert_eq!(&ids[97..100], &["tie-a", "tie-b", "gtc-just-filled"]);

        // All open orders follow oldest-first, breaking created_at ties by client_order_id ascending.
        assert_eq!(&ids[100..], &["open-tie-a", "open-tie-b", "open-late"]);
    }

    #[test]
    fn merge_order_update_never_downgrades_terminal_or_regresses_filled_qty() {
        use crate::core::types::OrderStatus;

        for terminal in [
            OrderStatus::Filled,
            OrderStatus::Canceled,
            OrderStatus::Rejected,
            OrderStatus::Expired,
            OrderStatus::Failed,
        ] {
            let mut prev = make_test_order("ord-1", terminal, 10, 20);
            prev.filled_quantity = if terminal == OrderStatus::Filled { 1.0 } else { 0.4 };
            prev.remaining_quantity = prev.quantity - prev.filled_quantity;
            prev.average_fill_price = Some(101.5);

            for non_terminal in [
                OrderStatus::Pending,
                OrderStatus::Submitted,
                OrderStatus::Open,
                OrderStatus::PartiallyFilled,
                OrderStatus::Unresolved,
            ] {
                let mut late = make_test_order("ord-1", non_terminal, 10, 25);
                late.filled_quantity = 0.1;
                late.remaining_quantity = 0.9;

                let merged = merge_order_update(prev.clone(), late);
                assert_eq!(merged.status, terminal);
                assert_eq!(merged.filled_quantity, prev.filled_quantity);
                assert_eq!(merged.remaining_quantity, prev.remaining_quantity);
                assert_eq!(merged.average_fill_price, Some(101.5));
            }
        }

        // Partial fill followed by cancel with smaller filled_qty preserves max fill progress.
        let mut partial = make_test_order("ord-2", OrderStatus::PartiallyFilled, 10, 20);
        partial.order_id = "ex-2".to_string();
        partial.filled_quantity = 0.6;
        partial.remaining_quantity = 0.4;
        partial.average_fill_price = Some(102.0);

        let mut canceled = make_test_order("ord-2", OrderStatus::Canceled, 10, 30);
        canceled.filled_quantity = 0.2;
        canceled.remaining_quantity = 0.8;

        let merged_cancel = merge_order_update(partial, canceled);
        assert_eq!(merged_cancel.status, OrderStatus::Canceled);
        assert!((merged_cancel.filled_quantity - 0.6).abs() < 1e-12);
        assert!((merged_cancel.remaining_quantity - 0.4).abs() < 1e-12);
        assert_eq!(merged_cancel.average_fill_price, Some(102.0));
        assert_eq!(merged_cancel.order_id, "ex-2");

        // Filled followed by late Canceled keeps Filled and max filled_qty.
        let mut filled = make_test_order("ord-3", OrderStatus::Filled, 10, 20);
        filled.filled_quantity = 1.0;
        filled.remaining_quantity = 0.0;
        let late_cancel = make_test_order("ord-3", OrderStatus::Canceled, 10, 30);
        let merged_filled = merge_order_update(filled, late_cancel);
        assert_eq!(merged_filled.status, OrderStatus::Filled);
        assert!((merged_filled.filled_quantity - 1.0).abs() < 1e-12);
        assert!((merged_filled.remaining_quantity - 0.0).abs() < 1e-12);

        // Non-terminal PartiallyFilled is not downgraded to Open with smaller filled_qty.
        let mut p1 = make_test_order("ord-4", OrderStatus::PartiallyFilled, 10, 20);
        p1.filled_quantity = 0.35;
        p1.remaining_quantity = 0.65;
        let stale_open = make_test_order("ord-4", OrderStatus::Open, 10, 25);
        let merged_open = merge_order_update(p1, stale_open);
        assert_eq!(merged_open.status, OrderStatus::PartiallyFilled);
        assert!((merged_open.filled_quantity - 0.35).abs() < 1e-12);
    }

    #[test]
    fn insert_coalesced_order_keys_by_account_and_client_order_id() {
        use crate::core::types::OrderStatus;

        let mut pending = std::collections::HashMap::new();

        let mut o1 = make_test_order("same-cid", OrderStatus::PartiallyFilled, 10, 20);
        o1.account_id = "acc-a".to_string();
        o1.filled_quantity = 0.5;
        insert_coalesced_order(&mut pending, o1);

        let mut o2 = make_test_order("same-cid", OrderStatus::Open, 10, 25);
        o2.account_id = "acc-a".to_string();
        o2.filled_quantity = 0.0;
        insert_coalesced_order(&mut pending, o2);

        let mut o3 = make_test_order("same-cid", OrderStatus::Open, 10, 25);
        o3.account_id = "acc-b".to_string();
        insert_coalesced_order(&mut pending, o3);

        assert_eq!(pending.len(), 2);
        let acc_a = pending.get(&("acc-a".to_string(), "same-cid".to_string()));
        assert!(acc_a.is_some());
        if let Some(a) = acc_a {
            assert_eq!(a.status, OrderStatus::PartiallyFilled);
            assert!((a.filled_quantity - 0.5).abs() < 1e-12);
        }
        let acc_b = pending.get(&("acc-b".to_string(), "same-cid".to_string()));
        assert!(acc_b.is_some());
        if let Some(b) = acc_b {
            assert_eq!(b.status, OrderStatus::Open);
        }
    }

    #[test]
    fn merge_order_update_symmetric_filled_precedence_and_bidirectional_order_id() {
        use crate::core::types::OrderStatus;

        // prev = Canceled (newer ts=20), next = Filled (older ts=10): Filled must win symmetrically.
        let prev_cancel = make_test_order("ord-sym", OrderStatus::Canceled, 10, 20);
        let mut next_filled = make_test_order("ord-sym", OrderStatus::Filled, 10, 10);
        next_filled.filled_quantity = 1.0;
        next_filled.remaining_quantity = 0.0;
        next_filled.order_id = "ex-sym".to_string();

        let merged_sym = merge_order_update(prev_cancel, next_filled);
        assert_eq!(merged_sym.status, OrderStatus::Filled);
        assert!((merged_sym.filled_quantity - 1.0).abs() < 1e-12);
        assert_eq!(merged_sym.order_id, "ex-sym");

        // prev = Filled (empty order_id), next = Open (has order_id): backfill order_id from next.
        let mut prev_filled = make_test_order("ord-id", OrderStatus::Filled, 10, 20);
        prev_filled.order_id = String::new();
        prev_filled.filled_quantity = 1.0;
        prev_filled.remaining_quantity = 0.0;
        let mut next_open = make_test_order("ord-id", OrderStatus::Open, 10, 15);
        next_open.order_id = "ex-123".to_string();

        let merged_id = merge_order_update(prev_filled, next_open);
        assert_eq!(merged_id.status, OrderStatus::Filled);
        assert_eq!(merged_id.order_id, "ex-123");

        // Empty client_order_id + empty order_id bypasses coalescing.
        let mut empty_both = make_test_order("", OrderStatus::Open, 10, 10);
        empty_both.order_id = String::new();
        assert!(should_bypass_order_coalesce(&empty_both));
    }
}

