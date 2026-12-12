//! DeUn Tauri v2 desktop shell entry point.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tauri::{WebviewUrl, WebviewWindowBuilder};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

pub mod bridge;
pub mod commands;
pub mod logging;
pub mod state;
pub mod storage;

use crate::state::AppState;

fn resolve_data_dir() -> (PathBuf, bool) {
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let portable_dir = dir.join("data");
        if portable_dir.exists() || std::fs::create_dir_all(&portable_dir).is_ok() {
            return (portable_dir, true);
        }
    }
    let fallback = std::env::current_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join("data");
    (fallback, false)
}

fn append_crash_log(data_dir: &Path, line: &str) {
    let log_dir = data_dir.join("logs");
    let _ = std::fs::create_dir_all(&log_dir);
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_dir.join("crash.log"))
    {
        let ts = deun_venues::common::now_ms();
        let _ = writeln!(file, "[{ts}] {line}");
    }
}

fn install_panic_hook(data_dir: PathBuf) {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let loc = info
            .location()
            .map(|l| format!("{}:{}:{}", l.file(), l.line(), l.column()))
            .unwrap_or_else(|| "unknown".to_string());
        let payload = info
            .payload()
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str))
            .unwrap_or("non-string panic payload");
        append_crash_log(&data_dir, &format!("PANIC at {loc}: {payload}"));
        prev(info);
    }));
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let (data_dir, portable) = resolve_data_dir();
    install_panic_hook(data_dir.clone());

    let log_writer = logging::RollingFileWriter::new(data_dir.join("logs"));
    let env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let stderr_layer = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    let file_layer = tracing_subscriber::fmt::layer()
        .with_ansi(false)
        .with_writer(log_writer.clone());
    let _ = tracing_subscriber::registry()
        .with(env_filter)
        .with(stderr_layer)
        .with(file_layer)
        .try_init();

    let app_state = match AppState::init_with_logger(data_dir.clone(), portable, Some(log_writer)) {
        Ok(state) => state,
        Err(err) => {
            append_crash_log(&data_dir, &format!("AppState::init failed: {err}"));
            panic!("failed to initialize DeUn AppState: {err}");
        }
    };
    let setup_state = app_state.clone();
    let exit_state = app_state.clone();

    let app = tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .manage(app_state)
        .setup(move |app| {
            // Create the main window programmatically so WebView2 cache stays portable
            // inside `<exe_dir>/data/webview` instead of writing to the system profile.
            let webview_dir = setup_state.data_dir.join("webview");
            let _ = std::fs::create_dir_all(&webview_dir);
            if let Err(err) =
                WebviewWindowBuilder::new(app, "main", WebviewUrl::App("index.html".into()))
                    .title("DeUn")
                    .inner_size(1280.0, 800.0)
                    .min_inner_size(960.0, 640.0)
                    .data_directory(webview_dir)
                    .build()
            {
                append_crash_log(
                    &setup_state.data_dir,
                    &format!("WebviewWindowBuilder failed: {err}"),
                );
                return Err(err.into());
            }

            // Spawn all background tasks inside Tauri's Tokio runtime — never call
            // `tokio::spawn` directly on the synchronous setup main thread.
            let handle = app.handle().clone();
            let boot_state = setup_state.clone();
            tauri::async_runtime::spawn(async move {
                boot_state
                    .realtime
                    .set_runtime_handle(tokio::runtime::Handle::current());
                bridge::spawn_bridges(handle, boot_state.clone());

                let started = boot_state.strategies.start_enabled_strategies();
                if started > 0 {
                    boot_state.push_log(
                        "info",
                        "策略",
                        format!("已恢复启动 {started} 个启用中的策略"),
                    );
                }

                // Warm catalog in background without blocking window startup.
                boot_state.catalog.refresh_exchanges(&[], false).await;
            });

            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            // Accounts, vault, proxy & system
            commands::accounts::get_app_info,
            commands::accounts::get_vault_status,
            commands::accounts::get_venue_schemas,
            commands::accounts::get_proxy,
            commands::accounts::set_proxy,
            commands::accounts::list_accounts,
            commands::accounts::create_account,
            commands::accounts::update_account,
            commands::accounts::delete_account,
            commands::accounts::connect_account,
            commands::accounts::disconnect_account,
            commands::accounts::list_account_live,
            // Market catalog & realtime streams
            commands::market::search_market_info,
            commands::market::rank_common_symbols,
            commands::market::refresh_market_catalog,
            commands::market::refresh_quotes,
            commands::market::get_catalog_status,
            commands::market::set_stream_symbols,
            commands::market::get_runtime_snapshot,
            // Manual trading & order queries
            commands::trading::place_order,
            commands::trading::cancel_order,
            commands::trading::list_open_orders,
            commands::trading::list_order_records,
            commands::trading::list_order_fills,
            // Strategies & analysis
            commands::strategy::list_strategies,
            commands::strategy::list_strategy_records,
            commands::strategy::save_strategy,
            commands::strategy::set_strategy_enabled,
            commands::strategy::delete_strategy,
            commands::strategy::disable_all_strategies,
            commands::strategy::close_strategy_positions,
            commands::strategy::analyze_premium,
            commands::strategy::analyze_auto_pool,
        ])
        .build(tauri::generate_context!())
        .expect("error while building DeUn application");

    app.run(move |_app_handle, event| {
        if let tauri::RunEvent::Exit = event {
            // P0-6: Graceful 3s drain of in-flight strategy rounds + clean WS disconnect.
            // Strictly NEVER auto-cancels resting orders or auto-closes positions on exit.
            let state = exit_state.clone();
            tauri::async_runtime::block_on(async move {
                state
                    .strategies
                    .shutdown_all_graceful(Duration::from_secs(3))
                    .await;
                state.accounts.disconnect_all().await;
            });
            exit_state.storage.flush_writes();
        }
    });
}
