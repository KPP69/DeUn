pub mod accounts;
pub mod bus;
pub mod commands;
pub mod core;
pub mod data_engine;
pub mod execution;
pub mod logging;
pub mod market;
pub mod net;
pub mod portable;
pub mod reconcile;
pub mod store;
pub mod strategy;
pub mod vault;
pub mod venues;

use std::sync::Arc;
use std::time::Duration;

use bus::EventBus;
use market::catalog::MarketCatalog;
use market::sync::SyncManager;
use portable::PortablePaths;
use store::orders::OrderStore;

pub struct AppState {
    pub paths: PortablePaths,
    pub bus: EventBus,
    pub db: Arc<data_engine::DataEngine>,
    pub vault: Arc<vault::VaultHandle>,
    pub sync: Arc<SyncManager>,
    pub catalog: Arc<MarketCatalog>,
    pub streams: Arc<data_engine::realtime::RealtimeEngine>,
    /// Order records + fills (memory cache + SQLite `order_history`
    /// for terminal orders; the exchange is the source of truth).
    pub orders: Arc<OrderStore>,
    /// Per-instance strategy runtime stats (memory only; the runner
    /// writes them, `list_strategy_pairs` reads them).
    pub strategy_stats: crate::strategy::StrategyStatsMap,
    /// Graceful shutdown barrier for the strategy runner (C17).
    pub runner_shutdown: Arc<crate::core::types::ShutdownBarrier>,
    /// Shared active trade rounds so manual `close_strategy_positions` clears
    /// the strategy's open-round state atomically (I2).
    pub open_rounds:
        Arc<std::sync::Mutex<std::collections::HashMap<String, crate::strategy::runtime::OpenRound>>>,
    /// Shared holding-period dust imbalance exemptions cleared on manual close.
    pub dust_exempt: Arc<std::sync::Mutex<std::collections::HashMap<String, (String, f64)>>>,
    /// Shared single-shot naked-dust bump guard cleared on manual close.
    pub dust_bump_tried: crate::strategy::runtime::DustBumpTriedMap,
    /// Shared active auto-mode recording candidate pools (`strategy_id -> base_symbols`)
    /// so `analyze_pair_signals` inspects the exact live recording pool.
    pub auto_pools: Arc<std::sync::Mutex<std::collections::HashMap<String, Vec<String>>>>,
    /// Shared in-memory runtime cache for rotation strategies (`states` / `rings` / `last_persisted`).
    pub rotation_cache: Arc<crate::strategy::rotation::exec::RotationRuntimeCache>,
    /// Exclusive AB-leg position lease manager coordinated by the Pull-Based Pair Arbiter.
    pub pair_leases: Arc<crate::strategy::arbiter::PairLeaseManager>,
    /// Background task handles (bus forwarder, boot auto-connect and its child
    /// connect tasks, catalog refresh loop) aborted on `RunEvent::Exit` before
    /// draining `sync` and running final `checkpoint_wal()`.
    pub background_tasks: Arc<std::sync::Mutex<Vec<tauri::async_runtime::JoinHandle<()>>>>,
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    // First thing: route every panic to ./data/logs/crash.log (portable dir),
    // so failures during init or in setup() are never silent.
    portable::install_panic_hook();
    // Install `ring` as the process-wide rustls CryptoProvider before any
    // HTTP (reqwest) or WS (tokio-rustls) client is built.
    net::install_crypto_provider();

    let paths = PortablePaths::resolve();
    paths.ensure_dirs().expect("create ./data");
    // File logging first: ./data/logs/app.log, 5 MB x 2
    // rolling. Best-effort — a failure only drops log lines.
    logging::init(&paths.log_dir);
    let db = Arc::new(data_engine::DataEngine::open(paths.clone()).expect("open deun.db"));
    // The vault never aborts startup: if vault.enc is corrupted or vault.key
    // is missing, the handle keeps the error and account commands surface it,
    // while the original files stay untouched.
    let vault = Arc::new(vault::VaultHandle::open(&paths));
    if let Some(err) = vault.init_error() {
        eprintln!("[vault] running with vault unavailable: {err}");
    }
    // 4096: the bus carries high-frequency book frames; a burst must lag
    // the forwarder, never kill it (see spawn_bus_forwarder).
    let bus = EventBus::new(4096);
    let sync = Arc::new(SyncManager::new());
    let catalog = Arc::new(MarketCatalog::with_db(bus.clone(), db.clone()));
    let streams = Arc::new(data_engine::realtime::RealtimeEngine::new(
        bus.clone(),
        catalog.clone(),
        Some(sync.clone()),
    ));
    let orders = Arc::new(OrderStore::with_runtime(db.clone(), bus.clone()));
    let strategy_stats = crate::strategy::StrategyStatsMap::default();
    let runner_shutdown = crate::core::types::ShutdownBarrier::new();
    let open_rounds = Arc::new(std::sync::Mutex::new(
        crate::strategy::round_tracker::load_open_rounds(&db),
    ));
    let dust_exempt = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    let dust_bump_tried = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    let auto_pools = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    let rotation_cache = crate::strategy::rotation::RotationRuntimeCache::new();
    let pair_leases = crate::strategy::arbiter::PairLeaseManager::new();
    let background_tasks = Arc::new(std::sync::Mutex::new(Vec::new()));
    let state = Arc::new(AppState {
        paths,
        bus,
        db,
        vault,
        sync,
        catalog,
        streams,
        orders,
        strategy_stats,
        runner_shutdown,
        open_rounds,
        dust_exempt,
        dust_bump_tried,
        auto_pools,
        rotation_cache,
        pair_leases,
        background_tasks,
    });
    let s2 = state.clone();
    let catalog_state = state.clone();
    let strategy_state = state.clone();
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .manage(state)
        .setup(move |app| {
            // Defer 90-day SQLite retention pruning off the main thread and repeat every 24h,
            // tracked under `background_tasks` and cooperatively stopped via `runner_shutdown`.
            {
                let prune_db = s2.db.clone();
                let prune_shutdown = s2.runner_shutdown.clone();
                let prune_handle = tauri::async_runtime::spawn(async move {
                    let mut delay = std::time::Duration::from_secs(10);
                    while !prune_shutdown.is_stopping() {
                        tokio::select! {
                            _ = prune_shutdown.wait_stopping() => break,
                            _ = tokio::time::sleep(delay) => {}
                        }
                        if prune_shutdown.is_stopping() {
                            break;
                        }
                        let db_batch = prune_db.clone();
                        if let Err(e) = tokio::task::spawn_blocking(move || {
                            if let Err(err) = crate::strategy::spread::premium::prune_old(&db_batch)
                            {
                                tracing::warn!("[prune] premium::prune_old failed: {err}");
                            }
                            db_batch.prune_order_history(90);
                            if let Err(err) = db_batch.prune_strategy_records(90) {
                                tracing::warn!("[prune] prune_strategy_records failed: {err}");
                            }
                            db_batch.prune_rotation_cycles(90);
                        })
                        .await
                        {
                            tracing::warn!("[prune] background prune task failed: {e}");
                        }
                        delay = std::time::Duration::from_secs(86_400);
                    }
                });
                crate::core::util::lock_recover(&s2.background_tasks).push(prune_handle);
            }
            // Note: per-account balance/positions/open-orders/unresolved reconciliation
            // now runs inside the unified `reconcile::run_account_reconcile_loop` per
            // connected account (30s active / 120s idle when healthy; 1s or 1.05s degraded + orders every 5 ticks).
            // Portable WebView2 cache: the main window is created here (not
            // from the static `windows` array in tauri.conf.json) so its
            // user-data directory can be forced to exe-adjacent
            // ./data/webview, leaving no browser cache on C:.
            tauri::WebviewWindowBuilder::new(
                app,
                "main",
                tauri::WebviewUrl::App("index.html".into()),
            )
            .title("DeUn")
            .inner_size(1280.0, 800.0)
            .min_inner_size(1280.0, 800.0)
            .data_directory(portable::data_dir().join("webview"))
            .build()?;
            let handle = app.handle().clone();
            let bus_handle = commands::spawn_bus_forwarder(handle, s2.clone());
            crate::core::util::lock_recover(&s2.background_tasks).push(bus_handle);
            // P0 #1: Enforce startup account exclusivity and auto-connect all
            // stored credentialed accounts in the background on cold boot,
            // regardless of which UI page mounts first.
            if let Err(e) = crate::strategy::pairs::migrate_legacy_pairs_on_startup(&s2.db) {
                tracing::warn!("[boot] migrate_legacy_pairs_on_startup failed: {e}");
            }
            {
                let boot_state = s2.clone();
                let boot_handle = tauri::async_runtime::spawn(async move {
                    if boot_state.vault.store().is_err() {
                        return;
                    }
                    let db_boot = boot_state.db.clone();
                    let stored = match tokio::task::spawn_blocking(move || accounts::list_accounts(&db_boot)).await {
                        Ok(Ok(list)) => list,
                        Ok(Err(e)) => {
                            tracing::warn!("[boot] list_accounts failed: {e}");
                            return;
                        }
                        Err(e) => {
                            tracing::warn!("[boot] list_accounts join failed: {e}");
                            return;
                        }
                    };
                    for acc in stored {
                        if boot_state.runner_shutdown.is_stopping() {
                            break;
                        }
                        if !acc.credential_configured {
                            continue;
                        }
                        let st = boot_state.clone();
                        let id = acc.id;
                        let child_handle = tauri::async_runtime::spawn(async move {
                            if st.runner_shutdown.is_stopping() {
                                return;
                            }
                            if let Err(e) =
                                commands::accounts::connect_account_internal(&st, &id).await
                            {
                                tracing::warn!("[boot] auto-connect account {id} failed: {e}");
                            }
                        });
                        let mut tasks =
                            crate::core::util::lock_recover(&boot_state.background_tasks);
                        if boot_state.runner_shutdown.is_stopping() {
                            child_handle.abort();
                            break;
                        }
                        tasks.push(child_handle);
                    }
                });
                crate::core::util::lock_recover(&s2.background_tasks).push(boot_handle);
            }
            // Market catalog & metadata refresh: one async REST pull at
            // startup (10s timeout + 1 automatic retry for any failed venue),
            // then every 6h (catalog / funding / 24h volume).
            // Live orderbook & prices flow strictly through on-demand
            // multiplexed public WS (`RealtimeEngine`), never 10s REST polling.
            {
                let state = catalog_state.clone();
                let catalog_shutdown = state.runner_shutdown.clone();
                let catalog_handle = tauri::async_runtime::spawn(async move {
                    let ids: Vec<String> = crate::venues::all()
                        .iter()
                        .map(|v| v.id().to_string())
                        .collect();
                    state.catalog.refresh_exchanges(&ids, false).await;
                    if catalog_shutdown.is_stopping() {
                        return;
                    }
                    let failed: Vec<String> = ids
                        .iter()
                        .filter(|id| state.catalog.last_refresh_error(id).is_some())
                        .cloned()
                        .collect();
                    if !failed.is_empty() {
                        state.catalog.refresh_exchanges(&failed, true).await;
                    }
                    let mut full_tick = tokio::time::interval(Duration::from_secs(6 * 3600));
                    full_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    full_tick.tick().await;
                    let mut quote_tick = tokio::time::interval(Duration::from_secs(60));
                    quote_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    quote_tick.tick().await;
                    loop {
                        tokio::select! {
                            biased;
                            _ = catalog_shutdown.wait_stopping() => break,
                            _ = full_tick.tick() => {
                                state.catalog.refresh_exchanges(&ids, false).await;
                            }
                            _ = quote_tick.tick() => {
                                let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
                                let missing = state.catalog.empty_exchanges(&id_refs);
                                if !missing.is_empty() {
                                    // P2: force=true bypasses 60s error backoff on empty venues so a 10s
                                    // timeout does not degrade the 60s retry cadence to 120s.
                                    state.catalog.refresh_exchanges(&missing, true).await;
                                }
                                let _ = state.catalog.refresh_quotes(&ids, false).await;
                            }
                        }
                    }
                });
                crate::core::util::lock_recover(&s2.background_tasks).push(catalog_handle);
            }
            // Automatic OS network watcher: detects system proxy <-> direct/TUN toggles
            // every 3s, updates the wait-free proxy cache, and transparently rebuilds
            // HTTP + reconnects WS streams with zero manual clicks required.
            {
                let state = catalog_state.clone();
                let s2 = catalog_state.clone();
                let net_shutdown = state.runner_shutdown.clone();
                let net_handle = tauri::async_runtime::spawn(async move {
                    let poll_proxy = || async {
                        #[cfg(windows)]
                        {
                            tokio::task::spawn_blocking(|| {
                                (
                                    crate::net::proxy::resolve_proxy(),
                                    crate::net::proxy::resolve_proxy_override(),
                                )
                            })
                            .await
                            .ok()
                        }
                        #[cfg(not(windows))]
                        {
                            Some((
                                crate::net::proxy::resolve_proxy(),
                                crate::net::proxy::resolve_proxy_override(),
                            ))
                        }
                    };
                    let (initial, initial_override) =
                        poll_proxy().await.unwrap_or((None, None));
                    crate::net::proxy::set_cached_proxy(initial.clone());
                    crate::net::proxy::set_cached_proxy_override(initial_override.clone());
                    let mut watcher = crate::net::proxy::OsProxyWatcherState::new_with_override(
                        initial.clone(),
                        initial_override,
                    );
                    let mut active_proxy = initial;
                    let started = std::time::Instant::now();
                    let mut tick = tokio::time::interval(Duration::from_secs(3));
                    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    tick.tick().await;
                    loop {
                        tokio::select! {
                            biased;
                            _ = net_shutdown.wait_stopping() => break,
                            _ = tick.tick() => {
                                let Some((current, current_override)) = poll_proxy().await else {
                                    continue;
                                };
                                let now_ms = started.elapsed().as_millis() as u64;
                                if let Some(change) =
                                    watcher.observe_with_override(current.clone(), current_override.clone(), now_ms)
                                {
                                    active_proxy = change.proxy.clone();
                                    crate::net::proxy::set_cached_proxy(active_proxy.clone());
                                    crate::net::proxy::set_cached_proxy_override(
                                        change.proxy_override.clone(),
                                    );
                                    let st = state.clone();
                                    let label = crate::net::proxy::format_os_proxy_label(
                                        active_proxy.as_deref(),
                                    );
                                    let reason = if change.proxy_changed {
                                        format!("检测到系统网络切换为 {label}")
                                    } else {
                                        format!("检测到系统代理绕过名单变更（当前 {label}）")
                                    };
                                    match tokio::task::spawn_blocking(move || {
                                        crate::net::reset_http_client();
                                        st.streams.reconnect_all();
                                        st.sync.reconnect_all_ws();
                                        st.catalog.clear_error_backoffs();
                                    })
                                    .await
                                    {
                                        Ok(()) => state.bus.log(
                                            "info",
                                            "系统",
                                            format!("{reason}，已自动重连"),
                                        ),
                                        Err(e) => state.bus.log(
                                            "warn",
                                            "系统",
                                            format!("{reason}，但自动重连异常：{e}"),
                                        ),
                                    }
                                } else if active_proxy.is_none() && current.is_none() {
                                    crate::net::proxy::set_cached_proxy_override(current_override);
                                }
                            }
                        }
                    }
                });
                crate::core::util::lock_recover(&s2.background_tasks).push(net_handle);
            }
            // Strategy runtime supervisor: spawns one event-driven Actor
            // per enabled strategy instance with isolated spread execution.
            {
                let state = strategy_state.clone();
                let s2 = strategy_state.clone();
                let strategy_handle = tauri::async_runtime::spawn(async move {
                    let mut deps = crate::strategy::runtime::RunnerDeps::new(
                        crate::execution::ExecDeps {
                            orders: state.orders.clone(),
                            sync: state.sync.clone(),
                            streams: state.streams.clone(),
                            catalog: state.catalog.clone(),
                            bus: state.bus.clone(),
                        },
                        state.db.clone(),
                        state.strategy_stats.clone(),
                    );
                    deps.shutdown = state.runner_shutdown.clone();
                    deps.open_rounds = state.open_rounds.clone();
                    deps.dust_exempt = state.dust_exempt.clone();
                    deps.dust_bump_tried = state.dust_bump_tried.clone();
                    deps.auto_pools = state.auto_pools.clone();
                    deps.rotation_cache = state.rotation_cache.clone();
                    deps.pair_leases = state.pair_leases.clone();
                    crate::strategy::runtime::run(deps).await;
                });
                crate::core::util::lock_recover(&s2.background_tasks).push(strategy_handle);
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            commands::system::get_app_info,
            commands::system::open_app_dir,
            commands::accounts::list_accounts,
            commands::accounts::create_account,
            commands::accounts::update_account,
            commands::accounts::delete_account,
            commands::accounts::get_vault_status,
            commands::accounts::connect_account,
            commands::accounts::disconnect_account,
            commands::accounts::list_account_live,
            commands::system::get_runtime_snapshot,
            commands::system::drain_books_bin,
            commands::system::get_book_slot_directory,
            commands::system::get_proxy,
            commands::market::search_market_info,
            commands::market::refresh_market_catalog,
            commands::market::refresh_quotes,
            commands::market::get_catalog_status,
            commands::market::get_venue_schemas,
            commands::market::set_stream_symbols,
            commands::market::rank_common_symbols,
            commands::orders::place_order,
            commands::orders::place_tpsl_pair,
            commands::orders::cancel_order,
            commands::orders::list_open_orders,
            commands::orders::list_order_records,
            commands::orders::list_order_fills,
            commands::orders::get_today_trading_summary,
            commands::strategy::list_strategy_pairs,
            commands::strategy::create_strategy_pair,
            commands::strategy::set_pair_enabled,
            commands::strategy::delete_strategy_pair,
            commands::strategy::analyze_pair_signals,
            commands::strategy::save_strategy,
            commands::strategy::set_strategy_enabled,
            commands::strategy::delete_strategy,
            commands::strategy::save_rotation_strategy,
            commands::strategy::disable_all_strategies,
            commands::strategy::list_strategy_records,
            commands::strategy::close_strategy_positions
        ])
        .on_window_event(|window, event| {
            use tauri::{Emitter, Manager};
            if matches!(
                event,
                tauri::WindowEvent::Resized(_) | tauri::WindowEvent::Focused(_)
            ) {
                let paused = window.is_minimized().unwrap_or(false)
                    || !window.is_visible().unwrap_or(true);
                let state = window.state::<AppState>();
                if state.bus.set_ui_paused(paused) {
                    let _ = window.emit("book://wake", ());
                }
            }
        })
        .build(tauri::generate_context!())
        .expect("error while building DeUn")
        .run(|app_handle, event| {
            if let tauri::RunEvent::Exit = event {
                use tauri::Manager;
                if let Some(state) = app_handle.try_state::<Arc<AppState>>() {
                    // P1 #4 / #7 / #8: stop strategy runner and drain in-flight rounds
                    // while orderbooks remain live, then shut down public WS streams
                    // before disconnecting sync adapters.
                    crate::strategy::runtime::signal_all_strategies_cancel();
                    state.runner_shutdown.request_stop();
                    let drain_start = std::time::Instant::now();
                    tauri::async_runtime::block_on(
                        state.runner_shutdown.wait_drained(Duration::from_secs(7)),
                    );
                    if drain_start.elapsed() >= Duration::from_secs(7) {
                        tracing::warn!("[shutdown] strategy runner did not drain within 7s");
                    }
                    if let Err(e) = tauri::async_runtime::block_on(
                        state.db.flush_order_history_async(),
                    ) {
                        tracing::error!(
                            "[shutdown] pre-disconnect flush_order_history failed: {e}"
                        );
                    }
                    // Abort background tasks (bus forwarder, boot auto-connect and
                    // its child connect tasks, catalog refresh loop) before shutting
                    // down streams, draining sync, and checkpointing WAL.
                    let bg_handles: Vec<tauri::async_runtime::JoinHandle<()>> =
                        crate::core::util::lock_recover(&state.background_tasks)
                            .drain(..)
                            .collect();
                    for handle in &bg_handles {
                        handle.abort();
                    }
                    if !bg_handles.is_empty() {
                        let _ = tauri::async_runtime::block_on(tokio::time::timeout(
                            Duration::from_millis(500),
                            futures_util::future::join_all(bg_handles),
                        ));
                    }
                    state.streams.shutdown();
                    let account_ids: Vec<String> = state
                        .sync
                        .connected_accounts()
                        .into_iter()
                        .map(|(account_id, _)| account_id)
                        .collect();
                    if !account_ids.is_empty() {
                        tauri::async_runtime::block_on(futures_util::future::join_all(
                            account_ids.into_iter().map(|account_id| {
                                let sync = state.sync.clone();
                                async move {
                                    if let Some(adapter) = sync.remove(&account_id) {
                                        let _ = tokio::time::timeout(
                                            Duration::from_secs(2),
                                            adapter.disconnect(),
                                        )
                                        .await;
                                    }
                                    if let Some(mut handle) = sync.take_task(&account_id) {
                                        if tokio::time::timeout(Duration::from_secs(2), &mut handle)
                                            .await
                                            .is_err()
                                        {
                                            handle.abort();
                                            let _ = handle.await;
                                        }
                                    }
                                    sync.remove_live(&account_id);
                                }
                            }),
                        ));
                    }
                    // H3: flush queued terminal orders & trade fills to SQLite
                    // and checkpoint WAL before process exit (skip WAL checkpoint
                    // if flush timed out/failed to avoid blocking on active writer).
                    state.db.shutdown_bounded();
                    crate::logging::flush_best_effort(Duration::from_millis(200));
                }
            }
        });
}
