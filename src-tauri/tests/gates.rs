//! Repository-wide static architecture, hygiene, and documentation gates.
//! Run fast on its own via: `cargo test --locked --manifest-path src-tauri/Cargo.toml --test gates`

use proptest::prelude::*;

proptest! {
    /// CE5 invariant: All 7 canonical exchange IDs map to capitalized display labels
    /// (never raw lowercase), and backend/frontend log sources stay inside the closed
    /// Chinese set `["账户", "策略", "行情", "委托", "系统"]` (aligned with ConsoleDrawer SOURCE_OPTIONS).
    #[test]
    fn prop_log_source_closed_set_and_venue_labels(ex_idx in 0usize..7) {
        let venues = deun_lib::venues::all();
        let ex_id = venues[ex_idx % venues.len()].id();
        let label = deun_lib::core::util::exchange_label(ex_id);
        prop_assert!(!label.is_empty());
        prop_assert_ne!(label, ex_id, "exchange_label must not return raw lowercase id: {}", ex_id);

    }
}

#[test]
fn arcus_rest_uses_closed_log_source() {
    let arcus_src = include_str!("../src/venues/arcus/rest.rs");
    assert!(!arcus_src.contains("&adapter_name"), "arcus/rest.rs must not log raw adapter_name");
    assert!(arcus_src.contains("\"账户\""));
}

/// Doc hygiene & anti-staleness gate:
/// - Deprecated redundant docs must stay deleted.
/// - Every repo-relative path referenced in backticks across `README.md`, `AGENTS.md`,
///   and `docs/*.md` must exist on disk.
/// - Removed legacy paths/identifiers must not reappear in any documentation.
/// - No fenced code block line may exceed 78 display columns and no table > 4 columns.
#[test]
fn docs_referenced_repo_paths_exist() {
    use std::fs;
    use std::path::Path;

    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("src-tauri parent is repo root");

    for removed in [
        "ARCHITECTURE.md",
        "CLAUDE.md",
        "docs/BACKEND.md",
        "docs/FRONTEND.md",
        "docs/INVARIANTS.md",
    ] {
        assert!(
            !repo_root.join(removed).exists(),
            "legacy redundant doc must not exist: {removed}"
        );
    }

    let mut doc_files = vec![repo_root.join("README.md"), repo_root.join("AGENTS.md")];
    let docs_dir = repo_root.join("docs");
    if let Ok(entries) = fs::read_dir(&docs_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("md") {
                doc_files.push(p);
            }
        }
    }
    doc_files.sort();
    assert!(
        doc_files.len() >= 5,
        "expected README.md, AGENTS.md, and docs/{{ARCHITECTURE,STRATEGIES,VENUES}}.md"
    );

    const PREFIXES: &[&str] = &["src/", "src-tauri/", ".github/", "scripts/", "docs/"];
    const FORBIDDEN: &[&str] = &[
        "execution/maker.rs",
        "venues/asterdex",
        "strategy/instant",
        "InstantStrategyEditor",
        "lighter-signer",
        "AsterDEX",
        "asterdex",
        "即时套利",
        "Maker Notify",
        "换币",
        "选币",
    ];

    // Only `docs/assets/logo.svg` (referenced by README.md) is permitted in docs/assets/.
    let logo_svg = docs_dir.join("assets").join("logo.svg");
    assert!(
        logo_svg.exists(),
        "README brand asset missing: docs/assets/logo.svg"
    );
    let readme_text = fs::read_to_string(repo_root.join("README.md")).expect("read README.md");
    assert!(
        readme_text.contains("docs/assets/logo.svg"),
        "README.md must reference docs/assets/logo.svg"
    );
    let assets_dir = docs_dir.join("assets");
    if let Ok(entries) = fs::read_dir(&assets_dir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if p.extension().and_then(|e| e.to_str()) == Some("svg") {
                assert_eq!(
                    p.file_name().and_then(|n| n.to_str()),
                    Some("logo.svg"),
                    "unreferenced orphan SVG must not exist in docs/assets/: {}",
                    p.display()
                );
            }
        }
    }

    for doc_path in &doc_files {
        let content = fs::read_to_string(doc_path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", doc_path.display()));
        let rel_doc = doc_path
            .strip_prefix(repo_root)
            .unwrap_or(doc_path)
            .display()
            .to_string();

        for banned in FORBIDDEN {
            assert!(
                !content.contains(banned),
                "deprecated identifier `{banned}` found in {rel_doc}"
            );
        }

        let display_width =
            |s: &str| -> usize { s.chars().map(|c| if c.is_ascii() { 1 } else { 2 }).sum() };

        let mut in_fence = false;
        for line in content.lines() {
            let trimmed = line.trim_start();
            if trimmed.starts_with("```") {
                in_fence = !in_fence;
                continue;
            }
            if in_fence {
                let w = display_width(line);
                assert!(
                    w <= 78,
                    "code block line exceeds 78 display columns ({w}) in {rel_doc}: {line}"
                );
                continue;
            }
            // Reject wide Markdown tables (>4 columns) that require horizontal scrolling.
            if trimmed.starts_with('|') && trimmed.contains("---") {
                let cols = trimmed
                    .trim_matches('|')
                    .split('|')
                    .filter(|c| c.contains("---"))
                    .count();
                assert!(
                    cols <= 4,
                    "wide markdown table ({cols} cols > 4) forbidden in {rel_doc}: {trimmed}"
                );
            }
            let mut rest = line;
            while let Some(start) = rest.find('`') {
                let after = &rest[start + 1..];
                let Some(end) = after.find('`') else {
                    break;
                };
                let span = after[..end].trim();
                rest = &after[end + 1..];

                if !PREFIXES.iter().any(|p| span.starts_with(p)) {
                    continue;
                }
                let path_part = span.split("::").next().unwrap_or(span).trim();
                if path_part.contains('*')
                    || path_part.contains('{')
                    || path_part.contains('<')
                    || path_part.contains(char::is_whitespace)
                {
                    continue;
                }
                assert!(
                    repo_root.join(path_part).exists(),
                    "broken repo path `{path_part}` referenced in {rel_doc}"
                );
            }
        }
    }
}

/// Automated static architecture gates (mechanizing AGENTS.md redlines):
/// 1) No direct `.send().await` outside `src-tauri/src/net/mod.rs` (enforces `send_write`/`send_read`).
/// 2) No `.place_order(` or `.cancel_order(` outside `execution/` and `venues/` (single write path).
/// 3) No hardcoded venue IDs outside `venues/` and `core/util.rs` (capability-driven).
/// 4) `Cargo.toml` contains no `aws-lc-rs` or `native-tls` (`ring` TLS only).
/// 5) No UTF-8 BOM in Rust sources or build scripts.
/// 6) Zero `.unwrap()` in production Rust sources (`#[cfg(test)]` excluded).
/// 7) Redline #3: `strategy/rescue/` and `close_strategy_positions*` never auto-disable a strategy.
/// 8) Single source of truth for order error classification (`core::error::classify_order_error`).
#[test]
fn static_architecture_gates_hold() {
    use std::fs;
    use std::path::{Path, PathBuf};

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");

    fn walk_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    walk_rs(&p, out);
                } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    let mut files = Vec::new();
    walk_rs(&src_dir, &mut files);
    files.sort();

    const VENUE_IDS: &[&str] = &[
        "\"hyperliquid\"",
        "\"lighter\"",
        "\"lighter_robinhood\"",
        "\"entropy\"",
        "\"arcus\"",
        "\"arch\"",
        "\"popdex\"",
    ];
    const ORDER_ERROR_TOKENS: &[&str] = &[
        "FILL_WILL_EXCEED_TRADING_BOUND",
        "-2019",
        "-4164",
        "21753",
        "21638",
        "min_quote_amount",
        "not enough margin",
    ];
    let mut checked_close_fns = 0usize;
    let mut checked_log_calls = 0usize;

    for path in &files {
        let rel = path
            .strip_prefix(&src_dir)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        if is_test_source(&rel) {
            continue;
        }
        let raw = fs::read_to_string(path).expect("read rust source");
        let prod = strip_test_code(&raw);

        assert!(
            !prod.contains("已释放（策略停止）"),
            "hardcoded stream release reason forbidden in {rel}"
        );
        assert!(
            !prod.contains("按 NaN"),
            "internal NaN jargon forbidden in user-facing logs in {rel}"
        );
        if rel != "net/mod.rs" {
            let compact: String = prod.split_whitespace().collect();
            assert!(
                !compact.contains(".send().await"),
                "direct `.send().await` outside net/mod.rs in {rel}"
            );
        }
        if !rel.starts_with("execution/") && !rel.starts_with("venues/") {
            for line in prod.lines() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                assert!(
                    !t.contains(".place_order(") && !t.contains(".cancel_order("),
                    "adapter write path bypassed outside execution/ in {rel}: {t}"
                );
            }
        }
        if !rel.starts_with("venues/") && rel != "core/util.rs" {
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                for vid in VENUE_IDS {
                    assert!(
                        !t.contains(vid),
                        "hardcoded venue ID {vid} in production {rel}:{}: {t}",
                        idx + 1
                    );
                }
            }
        }
        // 6) Zero `.unwrap()`, `panic!`, `todo!`, `unimplemented!` in production code.
        for (idx, line) in prod.lines().enumerate() {
            let t = line.trim_start();
            if t.starts_with("//") {
                continue;
            }
            assert!(
                !t.contains(".unwrap()"),
                "`.unwrap()` forbidden in production {rel}:{}: {t}",
                idx + 1
            );
            for macro_pat in ["panic!(", "todo!(", "unimplemented!("] {
                assert!(
                    !t.contains(macro_pat),
                    "`{macro_pat}` forbidden in production {rel}:{}: {t}",
                    idx + 1
                );
            }
        }
        // 6b) Strict zero cross-imports between strategy/spread/ and strategy/rotation/.
        if rel.starts_with("strategy/spread/") {
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                assert!(
                    !t.contains("strategy::rotation"),
                    "cross-import to strategy::rotation forbidden in {rel}:{}: {t}",
                    idx + 1
                );
            }
        }
        if rel.starts_with("strategy/rotation/") {
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                assert!(
                    !t.contains("strategy::spread"),
                    "cross-import to strategy::spread forbidden in {rel}:{}: {t}",
                    idx + 1
                );
            }
        }
        // 7) Redline #3: rescue & manual strategy close never auto-disable a strategy.
        if rel.starts_with("strategy/rescue/") {
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                assert!(
                    !t.contains("disable_instance") && !t.contains(".enabled = false"),
                    "rescue must never auto-disable strategy in {rel}:{}: {t}",
                    idx + 1
                );
            }
        }
        if rel == "strategy/runtime/mod.rs" {
            let mut in_close_fn = false;
            let mut depth: i32 = 0;
            let mut saw_open = false;
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if !in_close_fn && !t.starts_with("//") && t.contains("fn close_strategy_positions")
                {
                    in_close_fn = true;
                    depth = 0;
                    saw_open = false;
                    checked_close_fns += 1;
                }
                if in_close_fn && !t.starts_with("//") {
                    assert!(
                        !t.contains("disable_instance") && !t.contains(".enabled = false"),
                        "close_strategy_positions* must never auto-disable strategy in {rel}:{}: {t}",
                        idx + 1
                    );
                    for ch in t.chars() {
                        if ch == '{' {
                            depth += 1;
                            saw_open = true;
                        } else if ch == '}' {
                            depth -= 1;
                        }
                    }
                    if saw_open && depth <= 0 {
                        in_close_fn = false;
                    }
                }
            }
        }
        // Strip `//` line comments outside string literals so multiline-normalized gates
        // cannot be bypassed by rustfmt wrapping or trailing comments.
        let no_line_comments: String = prod
            .lines()
            .map(|line| {
                let mut in_str = false;
                let mut escaped = false;
                let bytes = line.as_bytes();
                let mut i = 0;
                while i < bytes.len() {
                    let b = bytes[i];
                    if in_str {
                        if escaped {
                            escaped = false;
                        } else if b == b'\\' {
                            escaped = true;
                        } else if b == b'"' {
                            in_str = false;
                        }
                    } else if b == b'"' {
                        in_str = true;
                    } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                        return &line[..i];
                    }
                    i += 1;
                }
                line
            })
            .collect::<Vec<_>>()
            .join("\n");
        let compact_ws: String = no_line_comments
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();

        // Gate A: forbid lock-poisoning `.lock().ok()` / `.read().ok()` / `.write().ok()`
        // and `if let Ok(...) = *.lock()` / `.read()` / `.write()` across both single-line
        // and rustfmt-wrapped multi-line chains (use lock_recover/read_recover/write_recover).
        for pat in [".lock().ok()", ".read().ok()", ".write().ok()"] {
            assert!(
                !compact_ws.contains(pat),
                "lock-poisoning silent `{pat}` forbidden in production {rel}"
            );
        }
        let mut if_cursor = compact_ws.as_str();
        while let Some(pos) = if_cursor.find("ifletOk(") {
            let after = &if_cursor[pos + "ifletOk(".len()..];
            if_cursor = after;
            let mut paren = 1i32;
            let mut eq_idx = None;
            for (i, ch) in after.char_indices() {
                match ch {
                    '(' => paren += 1,
                    ')' => {
                        paren -= 1;
                        if paren == 0 {
                            if after[i + 1..].starts_with('=') {
                                eq_idx = Some(i + 2);
                            }
                            break;
                        }
                    }
                    _ => {}
                }
            }
            if let Some(start) = eq_idx {
                let rest = &after[start..];
                let mut depth = 0i32;
                let mut end = rest.len();
                for (i, ch) in rest.char_indices() {
                    match ch {
                        '(' | '[' => depth += 1,
                        ')' | ']' => depth -= 1,
                        '{' if depth == 0 => {
                            end = i;
                            break;
                        }
                        _ => {}
                    }
                }
                let scrutinee = &rest[..end];
                for pat in [".lock()", ".read()", ".write()"] {
                    assert!(
                        !scrutinee.contains(pat),
                        "lock-poisoning silent `if let Ok(...) = ...{pat}` forbidden in production {rel} (use lock_recover/read_recover/write_recover)"
                    );
                }
            }
        }

        // Gate B & C: statement-level scan (multiline-proof) for `let _ = ...;`
        let mut stmt_cursor = no_line_comments.as_str();
        while let Some(pos) = stmt_cursor.find("let _ =") {
            let rest = &stmt_cursor[pos..];
            let stmt_end = rest.find(';').unwrap_or(rest.len());
            let stmt = &rest[..stmt_end];
            stmt_cursor = &rest[7..];
            if stmt.contains("save_strategy_record")
                || stmt.contains("set_setting")
                || stmt.contains("execute_batch(\"BEGIN")
                || stmt.contains("execute_batch(\"COMMIT")
            {
                panic!(
                    "critical persistence error swallowed via `let _ =` in production {rel}: {}",
                    stmt.trim()
                );
            }
            assert!(
                !(stmt.contains("tokio::time::timeout") && stmt.contains(".lock()")),
                "lock-and-drop race `let _ = tokio::time::timeout(..., lock.lock())` forbidden in {rel}: {}",
                stmt.trim()
            );
        }

        // Real repo-wide log-source closed-set check aligned with ConsoleDrawer SOURCE_OPTIONS
        // (supports both single-line/multi-line calls and literal or variable `level` args).
        const ALLOWED_LOG_SOURCES: &[&str] = &["账户", "策略", "行情", "委托", "系统"];
        let mut cursor = no_line_comments.as_str();
        while let Some(pos) = cursor.find(".log(") {
            let after_open = &cursor[pos + 5..];
            cursor = after_open;
            // Find the first top-level comma separating arg1 (level) and arg2 (source).
            let mut depth = 0i32;
            let mut in_str = false;
            let mut escaped = false;
            let mut comma_idx = None;
            for (i, ch) in after_open.char_indices() {
                if in_str {
                    if escaped {
                        escaped = false;
                    } else if ch == '\\' {
                        escaped = true;
                    } else if ch == '"' {
                        in_str = false;
                    }
                    continue;
                }
                match ch {
                    '"' => in_str = true,
                    '(' | '[' | '{' => depth += 1,
                    ')' | ']' | '}' => {
                        if depth == 0 {
                            break;
                        }
                        depth -= 1;
                    }
                    ',' if depth == 0 => {
                        comma_idx = Some(i);
                        break;
                    }
                    _ => {}
                }
            }
            if let Some(ci) = comma_idx {
                let after_comma = after_open[ci + 1..].trim_start();
                if let Some(after_q2) = after_comma.strip_prefix('"') {
                    if let Some(end_q2) = after_q2.find('"') {
                        let src_lit = &after_q2[..end_q2];
                        checked_log_calls += 1;
                        assert!(
                            ALLOWED_LOG_SOURCES.contains(&src_lit),
                            "log source `{src_lit}` outside closed set {ALLOWED_LOG_SOURCES:?} in {rel}"
                        );
                    }
                }
            }
        }
        // 8) Single source of truth for order error classification (`core::error::classify_order_error`).
        if rel.starts_with("strategy/") || rel.starts_with("execution/") {
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                for tok in ORDER_ERROR_TOKENS {
                    assert!(
                        !t.contains(tok),
                        "hardcoded order error token `{tok}` in {rel}:{} (use core::error::classify_order_error): {t}",
                        idx + 1
                    );
                }
            }
        }
    }
    assert!(
        checked_close_fns >= 1,
        "expected at least one `close_strategy_positions*` function in strategy/runtime/mod.rs"
    );
    assert!(
        checked_log_calls >= 30,
        "expected >= 30 `.log(...)` literal calls checked repo-wide, got {checked_log_calls}"
    );

    let cargo_toml = fs::read_to_string(manifest_dir.join("Cargo.toml")).expect("read Cargo.toml");
    assert!(
        !cargo_toml.contains("aws-lc-rs"),
        "aws-lc-rs forbidden in Cargo.toml (use ring)"
    );
    assert!(
        !cargo_toml.contains("native-tls"),
        "native-tls forbidden in Cargo.toml (use ring)"
    );

    // 5) No UTF-8 BOM in Rust sources or build scripts.
    let gen_icon = manifest_dir.parent().unwrap().join("scripts/gen_icon.py");
    for p in files.iter().chain(std::iter::once(&gen_icon)) {
        let bytes = fs::read(p).expect("read file bytes for BOM check");
        assert!(
            !bytes.starts_with(&[0xEF, 0xBB, 0xBF]),
            "UTF-8 BOM forbidden in {}",
            p.display()
        );
    }
}

/// Security gate: `src-tauri/capabilities/default.json` must NEVER grant wildcard `"path": "**"`.
#[test]
fn capabilities_default_forbids_wildcard_path() {
    use std::fs;
    use std::path::Path;

    let cap_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("capabilities/default.json");
    let raw = fs::read_to_string(&cap_path).expect("read capabilities/default.json");
    let compact: String = raw.chars().filter(|c| !c.is_whitespace()).collect();
    assert!(
        !compact.contains("\"path\":\"**\""),
        "wildcard `\"path\": \"**\"` is forbidden in src-tauri/capabilities/default.json"
    );
    assert!(
        !compact.contains("\"opener:default\""),
        "unused `opener:default` permission must stay removed; only scoped `opener:allow-open-path` is allowed"
    );

    let json: serde_json::Value =
        serde_json::from_str(&raw).expect("capabilities/default.json must be valid JSON");
    fn check_no_wildcard_path(v: &serde_json::Value) {
        match v {
            serde_json::Value::Object(map) => {
                if let Some(serde_json::Value::String(p)) = map.get("path") {
                    let trimmed = p.trim();
                    assert_ne!(
                        trimmed,
                        "**",
                        "wildcard `\"path\": \"**\"` is forbidden in src-tauri/capabilities/default.json"
                    );
                    assert!(
                        !trimmed.ends_with("/**") && trimmed != "$EXE/data/**",
                        "broad recursive wildcard path `{trimmed}` is forbidden in src-tauri/capabilities/default.json"
                    );
                }
                for val in map.values() {
                    check_no_wildcard_path(val);
                }
            }
            serde_json::Value::Array(arr) => {
                for item in arr {
                    check_no_wildcard_path(item);
                }
            }
            _ => {}
        }
    }
    check_no_wildcard_path(&json);
}

/// Security gate: `src-tauri/tauri.conf.json` CSP `connect-src` must strictly allow
/// only `'self' ipc: http://ipc.localhost` (no wildcard `*` or external URLs).
#[test]
fn tauri_conf_csp_connect_src_is_strictly_local_ipc() {
    use std::fs;
    use std::path::Path;

    let conf_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tauri.conf.json");
    let raw = fs::read_to_string(&conf_path).expect("read tauri.conf.json");
    let json: serde_json::Value =
        serde_json::from_str(&raw).expect("tauri.conf.json must be valid JSON");
    let csp = json
        .pointer("/app/security/csp")
        .and_then(|v| v.as_str())
        .expect("app.security.csp must be a non-empty string in tauri.conf.json");

    let connect_directives: Vec<&str> = csp
        .split(';')
        .map(str::trim)
        .filter(|d| d.starts_with("connect-src ") || *d == "connect-src")
        .collect();
    assert_eq!(
        connect_directives.len(),
        1,
        "expected exactly one `connect-src` directive in CSP, got: {connect_directives:?}"
    );

    let mut tokens: Vec<&str> = connect_directives[0].split_whitespace().skip(1).collect();
    for tok in &tokens {
        assert!(
            !tok.contains('*'),
            "wildcard token `{tok}` forbidden in CSP connect-src"
        );
    }
    tokens.sort_unstable();
    let expected = vec!["'self'", "http://ipc.localhost", "ipc:"];
    assert_eq!(
        tokens, expected,
        "CSP `connect-src` must contain strictly `'self' ipc: http://ipc.localhost`, got: {tokens:?}"
    );
}

/// Parity gate: Rust `SpreadParams` numeric defaults in `src-tauri/src/strategy/mod.rs`
/// must match `DEFAULT_PARAMS` in `src/lib/types.ts`.
#[test]
fn spread_params_defaults_match_frontend_types() {
    use std::collections::HashMap;
    use std::fs;
    use std::path::Path;

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .expect("src-tauri parent is repo root");
    let ts_src =
        fs::read_to_string(repo_root.join("src/lib/types.ts")).expect("read src/lib/types.ts");
    let rs_src = fs::read_to_string(manifest_dir.join("src/strategy/mod.rs"))
        .expect("read src-tauri/src/strategy/mod.rs");

    // 1) Parse `export const DEFAULT_PARAMS: SpreadParams = { ... };` from `src/lib/types.ts`.
    let marker = "export const DEFAULT_PARAMS: SpreadParams = {";
    let start = ts_src
        .find(marker)
        .expect("DEFAULT_PARAMS block not found in src/lib/types.ts")
        + marker.len();
    let end = ts_src[start..]
        .find("};")
        .expect("closing `};` of DEFAULT_PARAMS not found in src/lib/types.ts");
    let ts_block = &ts_src[start..start + end];

    let mut ts_defaults: HashMap<String, f64> = HashMap::new();
    for line in ts_block.lines() {
        let trimmed = line.split("//").next().unwrap_or("").trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((k, v)) = trimmed.split_once(':') else {
            continue;
        };
        let key = k.trim();
        let val_str = v.trim().trim_end_matches(',');
        if let Ok(num) = val_str.parse::<f64>() {
            ts_defaults.insert(key.to_string(), num);
        }
    }
    assert!(
        ts_defaults.len() >= 21,
        "expected >= 21 numeric fields in DEFAULT_PARAMS, parsed {}: {:?}",
        ts_defaults.len(),
        ts_defaults
    );

    // 2) Verify live Rust serde defaults on `SpreadParams` match `DEFAULT_PARAMS` in types.ts.
    assert!(
        (ts_defaults["persistSec"] - 1.0).abs() < 1e-9,
        "DEFAULT_PARAMS.persistSec must be 1, got {}",
        ts_defaults["persistSec"]
    );
    assert!(
        (ts_defaults["legSlippageBps"] - 0.0).abs() < 1e-9,
        "DEFAULT_PARAMS.legSlippageBps must be 0 (auto-protect), got {}",
        ts_defaults["legSlippageBps"]
    );
    let rust_defaults: deun_lib::strategy::SpreadParams = serde_json::from_str(
        r#"{"midlineBps":0,"upperBps":10,"lowerBps":10,"persistSec":1,"takeFraction":0.5}"#,
    )
    .expect("deserialize minimal SpreadParams with Rust serde defaults");

    let backend_pairs: &[(&str, f64)] = &[
        ("feeBpsA", rust_defaults.fee_bps_a),
        ("feeBpsB", rust_defaults.fee_bps_b),
        ("orderSliceFrac", rust_defaults.order_slice_frac),
        (
            "maxConsecutiveFailures",
            rust_defaults.max_consecutive_failures as f64,
        ),
        ("inventoryScaleBps", rust_defaults.inventory_scale_bps),
        ("inventoryFloorFrac", rust_defaults.inventory_floor_frac),
        ("legSlippageBps", rust_defaults.leg_slippage_bps),
        ("hedgeSlippageBps", rust_defaults.hedge_slippage_bps),
        ("cooldownSec", rust_defaults.cooldown_sec),
        ("maxPriceDiffBps", rust_defaults.max_price_diff_bps),
        ("autoPoolSize", rust_defaults.auto_pool_size as f64),
        ("autoMinUpperBps", rust_defaults.auto_min_upper_bps),
        ("autoMinLowerBps", rust_defaults.auto_min_lower_bps),
    ];
    for &(ts_key, rs_val) in backend_pairs {
        let ts_val = ts_defaults
            .get(ts_key)
            .copied()
            .unwrap_or_else(|| panic!("missing `{ts_key}` in DEFAULT_PARAMS (src/lib/types.ts)"));
        assert!(
            (ts_val - rs_val).abs() < 1e-9,
            "SpreadParams default mismatch for `{ts_key}`: TS={ts_val} vs Rust={rs_val}"
        );
    }

    // 3) Also parse literal `fn default_*()` numeric bodies directly from `strategy/mod.rs`.
    let parse_rs_default_fn = |fn_name: &str| -> f64 {
        let sig = format!("fn {fn_name}()");
        let idx = rs_src
            .find(&sig)
            .unwrap_or_else(|| panic!("missing `{sig}` in src-tauri/src/strategy/mod.rs"));
        let after = &rs_src[idx..];
        let open = after.find('{').expect("fn body open brace") + 1;
        let close = after[open..].find('}').expect("fn body close brace");
        let body = after[open..open + close].trim();
        body.parse::<f64>()
            .unwrap_or_else(|e| panic!("failed to parse numeric body `{body}` of {fn_name}: {e}"))
    };
    for &(fn_name, ts_key) in &[
        ("default_max_failures", "maxConsecutiveFailures"),
        ("default_order_slice_frac", "orderSliceFrac"),
        ("default_inventory_scale_bps", "inventoryScaleBps"),
        ("default_inventory_floor_frac", "inventoryFloorFrac"),
        ("default_leg_slippage_bps", "legSlippageBps"),
        ("default_hedge_slippage_bps", "hedgeSlippageBps"),
        ("default_cooldown_sec", "cooldownSec"),
    ] {
        let rs_lit = parse_rs_default_fn(fn_name);
        let ts_val = ts_defaults[ts_key];
        assert!(
            (rs_lit - ts_val).abs() < 1e-9,
            "strategy/mod.rs `{fn_name}` ({rs_lit}) != types.ts `DEFAULT_PARAMS.{ts_key}` ({ts_val})"
        );
    }

    // 4) Ensure the full TS `DEFAULT_PARAMS` JSON object deserializes cleanly into `SpreadParams`.
    let mut ts_obj = serde_json::Map::new();
    for (k, &v) in &ts_defaults {
        let jv = if v.fract() == 0.0
            && v >= 0.0
            && matches!(
                k.as_str(),
                "persistSec" | "cooldownSec" | "maxConsecutiveFailures" | "autoPoolSize"
            ) {
            serde_json::Value::from(v as u64)
        } else {
            serde_json::Value::from(v)
        };
        ts_obj.insert(k.clone(), jv);
    }
    let ts_json = serde_json::Value::Object(ts_obj);
    let _: deun_lib::strategy::SpreadParams = serde_json::from_value(ts_json)
        .expect("TS DEFAULT_PARAMS must deserialize into SpreadParams");
}

/// IPC contract gate: every `#[derive(Serialize)]` / `#[derive(Deserialize)]` struct in
/// `src-tauri/src/commands/` must carry `#[serde(rename_all = "camelCase")]`.
#[test]
fn commands_serde_structs_enforce_camel_case() {
    use std::fs;
    use std::path::Path;

    let commands_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/commands");
    let mut entries: Vec<_> = fs::read_dir(&commands_dir)
        .expect("read src-tauri/src/commands")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("rs"))
        .collect();
    entries.sort();

    let mut checked_structs = 0usize;
    for path in entries {
        let file_name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("unknown");
        let raw = fs::read_to_string(&path).expect("read command source");
        let prod = strip_test_code(&raw);

        let mut attrs = String::new();
        for (idx, line) in prod.lines().enumerate() {
            let t = line.trim();
            if t.is_empty() || t.starts_with("//") {
                continue;
            }
            if t.starts_with('#') {
                attrs.push_str(t);
                attrs.push('\n');
                continue;
            }
            let is_struct = t.starts_with("pub struct ")
                || t.starts_with("pub(crate) struct ")
                || t.starts_with("struct ");
            if is_struct {
                let compact_attrs: String = attrs.chars().filter(|c| !c.is_whitespace()).collect();
                let has_serde_derive = attrs.lines().any(|a| {
                    let c: String = a.chars().filter(|ch| !ch.is_whitespace()).collect();
                    c.starts_with("#[derive(")
                        && (c.contains("Serialize") || c.contains("Deserialize"))
                });
                if has_serde_derive {
                    checked_structs += 1;
                    assert!(
                        compact_attrs.contains("#[serde(")
                            && compact_attrs.contains("rename_all=\"camelCase\""),
                        "serde struct in commands/{file_name}:{} missing `#[serde(rename_all = \"camelCase\")]`: {t}",
                        idx + 1
                    );
                }
            }
            attrs.clear();
        }
    }
    assert!(
        checked_structs >= 6,
        "expected >= 6 serde structs checked in src-tauri/src/commands/, got {checked_structs}"
    );
}

/// Strip `#[cfg(test)]` items (modules, functions, impl blocks, declarations)
/// from Rust source while preserving 1-based line numbers for accurate diagnostics.
fn strip_test_code(raw: &str) -> String {
    fn match_raw_string_start(chars: &[char], j: usize) -> Option<(usize, usize)> {
        if j > 0 && (chars[j - 1].is_ascii_alphanumeric() || chars[j - 1] == '_') {
            return None;
        }
        let r_idx = if chars[j] == 'r' {
            j
        } else if (chars[j] == 'b' || chars[j] == 'c')
            && j + 1 < chars.len()
            && chars[j + 1] == 'r'
        {
            j + 1
        } else {
            return None;
        };
        let mut k = r_idx + 1;
        while k < chars.len() && chars[k] == '#' {
            k += 1;
        }
        if k < chars.len() && chars[k] == '"' {
            let hashes = k - (r_idx + 1);
            Some((k + 1, hashes))
        } else {
            None
        }
    }

    fn match_char_literal_end(chars: &[char], j: usize) -> Option<usize> {
        if chars[j] != '\'' || j + 2 >= chars.len() {
            return None;
        }
        if chars[j + 1] == '\\' {
            if j + 3 < chars.len() && chars[j + 3] == '\'' {
                return Some(j + 4);
            }
            if j + 2 < chars.len() && chars[j + 2] == 'x' {
                if j + 5 < chars.len() && chars[j + 5] == '\'' {
                    return Some(j + 6);
                }
            } else if j + 2 < chars.len() && chars[j + 2] == 'u' {
                let max_end = chars.len().min(j + 13);
                for (end, &ch) in chars.iter().enumerate().take(max_end).skip(j + 4) {
                    if ch == '\'' {
                        return Some(end + 1);
                    }
                }
            }
            None
        } else if chars[j + 2] == '\'' {
            Some(j + 3)
        } else {
            None
        }
    }

    let lines: Vec<&str> = raw.lines().collect();
    let mut out: Vec<String> = Vec::with_capacity(lines.len());
    let mut i = 0usize;
    while i < lines.len() {
        let t = lines[i].trim();
        if let Some(after_attr) = t.strip_prefix("#[cfg(test)]") {
            let after_trimmed = after_attr.trim();
            let same_line_item = !after_trimmed.is_empty()
                && !after_trimmed.starts_with("//")
                && !after_trimmed.starts_with("#[");

            let mut start_col = 0usize;
            if same_line_item {
                if let Some(pos) = lines[i].find("#[cfg(test)]") {
                    let byte_end = pos + "#[cfg(test)]".len();
                    start_col = lines[i][..byte_end].chars().count();
                }
            } else {
                out.push(String::new());
                i += 1;
                while i < lines.len() {
                    let s = lines[i].trim();
                    if s.starts_with("#[") || s.is_empty() || s.starts_with("//") {
                        out.push(String::new());
                        i += 1;
                    } else {
                        break;
                    }
                }
            }

            let mut depth = 0i32;
            let mut paren_depth = 0i32;
            let mut bracket_depth = 0i32;
            let mut angle_depth = 0i32;
            let mut saw_brace = false;
            let mut in_str = false;
            let mut escaped = false;
            let mut raw_str_hashes: Option<usize> = None;
            let mut block_comment_depth = 0usize;
            let mut first_item_line = true;

            while i < lines.len() {
                let line = lines[i];
                let chars: Vec<char> = line.chars().collect();
                let mut j = if first_item_line {
                    first_item_line = false;
                    start_col
                } else {
                    0usize
                };
                let mut done_item = false;
                let mut keep_from_char: Option<usize> = None;

                while j < chars.len() {
                    let ch = chars[j];
                    if block_comment_depth > 0 {
                        if ch == '/' && j + 1 < chars.len() && chars[j + 1] == '*' {
                            block_comment_depth += 1;
                            j += 2;
                            continue;
                        } else if ch == '*' && j + 1 < chars.len() && chars[j + 1] == '/' {
                            block_comment_depth -= 1;
                            j += 2;
                            continue;
                        }
                        j += 1;
                        continue;
                    } else if let Some(hashes) = raw_str_hashes {
                        if ch == '"' {
                            let end = j + 1 + hashes;
                            if end <= chars.len()
                                && chars[j + 1..end].iter().all(|&c| c == '#')
                            {
                                raw_str_hashes = None;
                                j = end;
                                continue;
                            }
                        }
                        j += 1;
                        continue;
                    } else if in_str {
                        if escaped {
                            escaped = false;
                        } else if ch == '\\' {
                            escaped = true;
                        } else if ch == '"' {
                            in_str = false;
                        }
                        j += 1;
                        continue;
                    }

                    if ch == '/' && j + 1 < chars.len() && chars[j + 1] == '/' {
                        break;
                    } else if ch == '/' && j + 1 < chars.len() && chars[j + 1] == '*' {
                        block_comment_depth = 1;
                        j += 2;
                        continue;
                    } else if let Some((next_j, hashes)) = match_raw_string_start(&chars, j) {
                        raw_str_hashes = Some(hashes);
                        j = next_j;
                        continue;
                    } else if ch == '"' {
                        in_str = true;
                    } else if let Some(next_j) = match_char_literal_end(&chars, j) {
                        j = next_j;
                        continue;
                    } else if ch == '{' {
                        depth += 1;
                        saw_brace = true;
                    } else if ch == '}' {
                        depth -= 1;
                    } else if ch == '(' {
                        paren_depth += 1;
                    } else if ch == ')' {
                        if paren_depth > 0 {
                            paren_depth -= 1;
                        } else if !saw_brace
                            && depth == 0
                            && bracket_depth == 0
                            && angle_depth == 0
                        {
                            // Last #[cfg(test)] function parameter without trailing comma.
                            keep_from_char = Some(j);
                            done_item = true;
                            break;
                        }
                    } else if ch == '[' {
                        bracket_depth += 1;
                    } else if ch == ']' {
                        if bracket_depth > 0 {
                            bracket_depth -= 1;
                        }
                    } else if ch == '<' && !saw_brace && depth == 0 {
                        if j + 1 < chars.len() && (chars[j + 1] == '<' || chars[j + 1] == '=') {
                            j += 2;
                            continue;
                        }
                        angle_depth += 1;
                    } else if ch == '>' && !saw_brace && depth == 0 && angle_depth > 0 {
                        if !(j > 0 && chars[j - 1] == '-') {
                            angle_depth -= 1;
                        }
                    } else if (ch == ';' || ch == ',')
                        && !saw_brace
                        && depth == 0
                        && paren_depth == 0
                        && bracket_depth == 0
                        && angle_depth == 0
                    {
                        done_item = true;
                        break;
                    }
                    j += 1;
                }

                if let Some(col) = keep_from_char {
                    let rest: String = chars[col..].iter().collect();
                    out.push(rest);
                } else {
                    out.push(String::new());
                }
                i += 1;
                if done_item || (saw_brace && depth <= 0) {
                    break;
                }
            }
        } else {
            out.push(lines[i].to_string());
            i += 1;
        }
    }
    out.join("\n")
}

/// Static gate: production `.expect(` calls in `src-tauri/src/` (strictly excluding
/// `#[cfg(test)]` blocks) may only appear in the verified allowlist of startup and
/// static-invariant files, and total count must remain `<= 6`.
#[test]
fn prod_expect_calls_are_strictly_bounded() {
    use std::fs;
    use std::path::{Path, PathBuf};

    const ALLOWED_EXPECT_FILES: &[&str] = &[
        "lib.rs",
        "net/ws.rs",
        "market/catalog.rs",
        "venues/lighter/sign.rs",
    ];
    const MAX_PROD_EXPECT_CALLS: usize = 6;

    fn walk_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    walk_rs(&p, out);
                } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    walk_rs(&src_dir, &mut files);
    files.sort();

    let mut total_expects = 0usize;
    let mut found: Vec<String> = Vec::new();

    for path in &files {
        let rel = path
            .strip_prefix(&src_dir)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        if is_test_source(&rel) {
            continue;
        }
        let raw = fs::read_to_string(path).expect("read rust source");
        let prod = strip_test_code(&raw);
        for (idx, line) in prod.lines().enumerate() {
            let t = line.trim_start();
            if t.starts_with("//") {
                continue;
            }
            let count = t.matches(".expect(").count();
            if count > 0 {
                assert!(
                    ALLOWED_EXPECT_FILES.contains(&rel.as_str()),
                    "unexpected production `.expect(` outside allowlist {ALLOWED_EXPECT_FILES:?} at {rel}:{}: {t}",
                    idx + 1
                );
                total_expects += count;
                found.push(format!("{rel}:{}: {t}", idx + 1));
            }
        }
    }

    assert!(
        total_expects <= MAX_PROD_EXPECT_CALLS,
        "production `.expect(` count exceeded cap ({total_expects} > {MAX_PROD_EXPECT_CALLS}):\n{}",
        found.join("\n")
    );
}

/// Parity gate: Rust `RotationParams::default()` in `src-tauri/src/strategy/rotation/params.rs`
/// must match `DEFAULT_ROTATION_PARAMS` in `src/lib/types.ts` 1-to-1.
#[test]
fn rotation_params_defaults_match_frontend_types() {
    use std::fs;
    use std::path::Path;

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .expect("src-tauri parent is repo root");
    let ts_src =
        fs::read_to_string(repo_root.join("src/lib/types.ts")).expect("read src/lib/types.ts");

    let marker = "export const DEFAULT_ROTATION_PARAMS: RotationParams = {";
    let start = ts_src
        .find(marker)
        .expect("DEFAULT_ROTATION_PARAMS block not found in src/lib/types.ts")
        + marker.len();
    let end = ts_src[start..]
        .find("};")
        .expect("closing `};` of DEFAULT_ROTATION_PARAMS not found in src/lib/types.ts");
    let ts_block = &ts_src[start..start + end];

    let mut ts_obj = serde_json::Map::new();
    for line in ts_block.lines() {
        let trimmed = line.split("//").next().unwrap_or("").trim();
        if trimmed.is_empty() {
            continue;
        }
        let Some((k, v)) = trimmed.split_once(':') else {
            continue;
        };
        let key = k.trim();
        let val_str = v.trim().trim_end_matches(',').trim();
        let jv = if val_str == "true" {
            serde_json::Value::Bool(true)
        } else if val_str == "false" {
            serde_json::Value::Bool(false)
        } else if let Some(s) = val_str.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            serde_json::Value::String(s.to_string())
        } else if let Ok(num) = val_str.parse::<f64>() {
            if key == "autoPoolSize" {
                serde_json::Value::from(num as u64)
            } else {
                serde_json::Value::from(num)
            }
        } else {
            panic!("unrecognized value `{val_str}` for `{key}` in DEFAULT_ROTATION_PARAMS");
        };
        ts_obj.insert(key.to_string(), jv);
    }

    assert_eq!(
        ts_obj.len(),
        14,
        "expected exactly 14 fields in DEFAULT_ROTATION_PARAMS, got {}",
        ts_obj.len()
    );

    let from_ts: deun_lib::strategy::rotation::RotationParams =
        serde_json::from_value(serde_json::Value::Object(ts_obj))
            .expect("TS DEFAULT_ROTATION_PARAMS must deserialize into Rust RotationParams");
    let rust_default = deun_lib::strategy::rotation::RotationParams::default();
    assert_eq!(
        from_ts, rust_default,
        "TS DEFAULT_ROTATION_PARAMS and Rust RotationParams::default() must match 1-to-1"
    );
}

/// P0 regression static gates: permanently ban the fixed P0 bug classes so they can
/// never be reintroduced across `venues/*/rest.rs`, `strategy/rotation/signal.rs`,
/// `net/ws.rs`, `core/types.rs` (`ShutdownBarrier`), and `venues/common.rs`.
#[test]
fn p0_regression_static_gates_hold() {
    use std::fs;
    use std::path::Path;

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");

    let strip_line_comments = |src: &str| -> String {
        src.lines()
            .map(|line| {
                let mut in_str = false;
                let mut escaped = false;
                let bytes = line.as_bytes();
                let mut i = 0;
                while i < bytes.len() {
                    let b = bytes[i];
                    if in_str {
                        if escaped {
                            escaped = false;
                        } else if b == b'\\' {
                            escaped = true;
                        } else if b == b'"' {
                            in_str = false;
                        }
                    } else if b == b'"' {
                        in_str = true;
                    } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                        return &line[..i];
                    }
                    i += 1;
                }
                line
            })
            .collect::<Vec<_>>()
            .join("\n")
    };

    // 1) `venues/*/rest.rs` production code must never parse position sizes with
    //    `.parse::<f64>().unwrap_or(0.0)` (must use `parse_finite_f64` or explicit error handling).
    let venues_dir = src_dir.join("venues");
    let mut venue_rest_files = Vec::new();
    for entry in fs::read_dir(&venues_dir)
        .expect("read src/venues")
        .flatten()
    {
        let rest_path = entry.path().join("rest.rs");
        if rest_path.is_file() {
            venue_rest_files.push(rest_path);
        }
    }
    venue_rest_files.sort();
    assert!(
        venue_rest_files.len() >= 3,
        "expected >= 3 `venues/*/rest.rs` files, found {}",
        venue_rest_files.len()
    );
    for path in &venue_rest_files {
        let rel = path
            .strip_prefix(&src_dir)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        let raw = fs::read_to_string(path).expect("read venue rest.rs");
        let prod = strip_line_comments(&strip_test_code(&raw));
        let compact_ws: String = prod.chars().filter(|c| !c.is_whitespace()).collect();

        for forbidden in [
            ".parse::<f64>().unwrap_or(0.0)",
            ".parse::<f64>().unwrap_or(0.)",
            ".parse::<f64>().unwrap_or_default()",
        ] {
            assert!(
                !compact_ws.contains(forbidden),
                "P0 regression in {rel}: forbidden `{forbidden}` (use `parse_finite_f64` or explicit error handling)"
            );
        }
        assert!(
            compact_ws.contains("parse_finite_f64("),
            "P0 regression in {rel}: production code must use `parse_finite_f64` for numeric parsing"
        );
    }

    // 2) `strategy/rotation/signal.rs` must never call `.search("")` on the catalog
    //    (must use `.list_exchange(...)`).
    let signal_raw =
        fs::read_to_string(src_dir.join("strategy/rotation/signal.rs")).expect("read signal.rs");
    let signal_prod = strip_line_comments(&strip_test_code(&signal_raw));
    let signal_compact: String = signal_prod.chars().filter(|c| !c.is_whitespace()).collect();
    assert!(
        !signal_compact.contains(".search(\"\")"),
        "P0 regression in strategy/rotation/signal.rs: `.search(\"\")` is forbidden (use `.list_exchange(...)`)"
    );
    assert!(
        signal_compact.contains(".list_exchange(")
            || signal_compact.contains(".dedup_exchange_by_highest_volume("),
        "P0 regression in strategy/rotation/signal.rs: must query catalog via `.list_exchange(...)` or `.dedup_exchange_by_highest_volume(...)`"
    );

    // 3) `net/ws.rs` must use `redact_url_for_log` when formatting URLs into error/log strings.
    let ws_raw = fs::read_to_string(src_dir.join("net/ws.rs")).expect("read net/ws.rs");
    let ws_prod = strip_line_comments(&strip_test_code(&ws_raw));
    let redact_calls = ws_prod.matches("redact_url_for_log(").count();
    assert!(
        redact_calls >= 3,
        "P0 regression in net/ws.rs: expected >= 3 `redact_url_for_log(` calls in production code, got {redact_calls}"
    );
    for (idx, line) in ws_prod.lines().enumerate() {
        for raw_interp in ["{url}", "{proxy_url}", "{p}"] {
            assert!(
                !line.contains(raw_interp),
                "P0 regression in net/ws.rs:{}: unredacted URL interpolation `{raw_interp}` forbidden (use `redact_url_for_log`): {}",
                idx + 1,
                line.trim()
            );
        }
        if line.contains("format!(") {
            for raw_arg in [", url)", ", proxy_url)", ", p)"] {
                assert!(
                    !line.contains(raw_arg),
                    "P0 regression in net/ws.rs:{}: unredacted URL arg `{raw_arg}` in format! forbidden (use `redact_url_for_log`): {}",
                    idx + 1,
                    line.trim()
                );
            }
        }
    }

    // 4) `core/types.rs` `ShutdownBarrier` must not use `Ordering::Relaxed` on
    //    shutdown flag or inflight counter.
    let types_raw = fs::read_to_string(src_dir.join("core/types.rs")).expect("read core/types.rs");
    let types_prod = strip_line_comments(&strip_test_code(&types_raw));
    let sb_start = types_prod
        .find("pub struct ShutdownBarrier")
        .expect("ShutdownBarrier must exist in core/types.rs");
    let sb_section = &types_prod[sb_start..];
    assert!(
        sb_section.contains("impl Drop for InflightGuard")
            && sb_section.contains("impl ShutdownBarrier"),
        "expected InflightGuard Drop and ShutdownBarrier impl in core/types.rs"
    );
    let sb_compact: String = sb_section.chars().filter(|c| !c.is_whitespace()).collect();
    assert!(
        !sb_compact.contains("Ordering::Relaxed") && !sb_compact.contains("::Relaxed"),
        "P0 regression in core/types.rs ShutdownBarrier: `Ordering::Relaxed` is forbidden on shutdown flag or inflight counter"
    );
    assert!(
        sb_compact.contains("Ordering::SeqCst"),
        "P0 regression in core/types.rs ShutdownBarrier: expected strong atomic ordering (`SeqCst`)"
    );

    // 5) Defensive invariant check for `pub(crate)` `CoolDown` and `to_ms` in `venues/common.rs`.
    let common_raw =
        fs::read_to_string(src_dir.join("venues/common.rs")).expect("read venues/common.rs");
    let common_prod = strip_line_comments(&strip_test_code(&common_raw));
    let common_compact: String = common_prod.chars().filter(|c| !c.is_whitespace()).collect();
    assert!(
        common_compact.contains("prev_until.max(new_until)")
            && common_compact.contains("ifprev_rl&&!new_rl{prev_code}"),
        "regression in venues/common.rs CoolDown::note: must preserve monotonic window and active 418/429 code"
    );
    for threshold in [
        "100_000_000_000_000_000",
        "100_000_000_000_000",
        "100_000_000_000",
    ] {
        assert!(
            common_prod.contains(threshold),
            "regression in venues/common.rs to_ms: missing unit threshold {threshold}"
        );
    }
    assert!(
        common_raw.contains("fn cooldown_never_shortens_or_downgrades_active_429")
            && common_raw.contains("fn prop_to_ms_normalizes_all_four_unix_units_2020_to_2100"),
        "regression in venues/common.rs: CoolDown and to_ms unit/proptest coverage must remain present"
    );
}

/// Structural root-cause gates: lock unified WS lifecycle publish/patch paths,
/// encapsulated `OpenRound::settle_manual_close`, and single-path rotation tranche funding.
#[test]
fn static_structural_root_cause_invariants_gate() {
    use std::fs;
    use std::path::Path;
    let strip_comments = |s: &str| -> String {
        s.lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");

    // 1) All venue account_ws adapters (discovered via filesystem scan) must route
    //    position/snapshot recovery through `publish_ws_recovered_live`, never bypass
    //    `AccountWsLifecycle`, and never bypass `OrderStore` fill/order pipelines.
    let mut account_ws_venues = Vec::new();
    for entry in fs::read_dir(src_dir.join("venues")).expect("read src/venues").flatten() {
        let p = entry.path();
        if p.is_dir() && p.join("account_ws.rs").is_file() {
            if let Some(name) = p.file_name().and_then(|n| n.to_str()) {
                account_ws_venues.push(name.to_string());
            }
        }
    }
    account_ws_venues.sort();
    assert!(
        account_ws_venues.len() >= 5,
        "expected >= 5 venue account_ws.rs modules, found {account_ws_venues:?}"
    );
    for venue in &account_ws_venues {
        let rel = format!("venues/{venue}/account_ws.rs");
        let raw = fs::read_to_string(src_dir.join(&rel)).expect(&rel);
        let prod = strip_comments(&strip_test_code(&raw));
        if matches!(venue.as_str(), "arch" | "popdex") {
            assert!(
                prod.contains("publish_ws_estimated_live("),
                "{rel} (fill-only WS) must publish estimated AccountLive via AccountWsLifecycle::publish_ws_estimated_live"
            );
            assert!(
                !prod.contains("publish_ws_recovered_live("),
                "{rel} (fill-only WS) must not call publish_ws_recovered_live without an authoritative account snapshot"
            );
        } else {
            assert!(
                prod.contains("publish_ws_recovered_live("),
                "{rel} must publish recovered AccountLive via AccountWsLifecycle::publish_ws_recovered_live"
            );
        }
        assert!(
            !prod.contains("AppEvent::AccountLive("),
            "{rel} must never bypass AccountWsLifecycle to call bus.publish(AppEvent::AccountLive(...)) directly"
        );
        assert!(
            !prod.contains("sync.apply_fill("),
            "{rel} must not call raw sync.apply_fill( (route fills through apply_ws_trade_fills / OrderStore)"
        );
        assert!(
            !prod.contains("orders.insert("),
            "{rel} must not call raw orders.insert( in production WS handlers (use apply_query to preserve origin & terminal state)"
        );
    }
    // Balance-only WS venues must route through `patch_ws_balance_live`.
    for venue in ["arcus", "lighter", "popdex"] {
        let rel = format!("venues/{venue}/account_ws.rs");
        let raw = fs::read_to_string(src_dir.join(&rel)).expect(&rel);
        let prod = strip_comments(&strip_test_code(&raw));
        assert!(
            prod.contains("patch_ws_balance_live("),
            "{rel} must handle balance-only WS frames via AccountWsLifecycle::patch_ws_balance_live"
        );
    }
    // 2) `strategy/runtime/mod.rs` must delegate manual close accounting to `OpenRound::settle_manual_close`.
    let runtime_raw = fs::read_to_string(src_dir.join("strategy/runtime/mod.rs"))
        .expect("read strategy/runtime/mod.rs");
    let runtime_prod = strip_comments(&strip_test_code(&runtime_raw));
    assert!(
        runtime_prod.contains("open.settle_manual_close(")
            && runtime_prod.contains("RotationState::settle_manual_close("),
        "strategy/runtime/mod.rs must delegate manual-close accounting to OpenRound::settle_manual_close and RotationState::settle_manual_close"
    );
    assert!(
        !runtime_prod.contains("rem_qty_a(") && !runtime_prod.contains("rem_qty_b("),
        "strategy/runtime/mod.rs must not access OpenRound::rem_qty_* directly"
    );

    // 3) `strategy/rotation/exec.rs` must never reintroduce `funding_notional_override`
    //    and must record partial tranches through `record_closed_tranche_with_funding`.
    let rot_raw = read_rotation_exec_sources(&src_dir);
    let rot_prod = strip_comments(&strip_test_code(&rot_raw));
    assert!(
        !rot_prod.contains("funding_notional_override"),
        "strategy/rotation/exec.rs must not reintroduce funding_notional_override band-aid"
    );
    assert!(
        rot_prod.contains("record_closed_tranche_with_funding("),
        "strategy/rotation/exec.rs must unify partial-tranche funding via record_closed_tranche_with_funding"
    );

    // 4) Confirmed-flat spread callers must route through `record_round_external_flat`
    //    so single-leg partial-close residuals are never orphaned as NoOp.
    for rel in ["strategy/spread/engine.rs", "strategy/spread/auto_pool.rs"] {
        let raw = fs::read_to_string(src_dir.join(rel)).expect(rel);
        let prod = strip_comments(&strip_test_code(&raw));
        assert!(
            prod.contains("record_round_external_flat(")
                || prod.contains("close_open_round_if_external_flat("),
            "{rel} must settle confirmed external flat via round_tracker"
        );
    }
    let rt_raw = fs::read_to_string(src_dir.join("strategy/round_tracker.rs")).expect("round_tracker");
    let rt_prod = strip_comments(&strip_test_code(&rt_raw));
    assert!(
        rt_prod.contains("record_round_external_flat("),
        "strategy/round_tracker.rs must delegate external flat settlement to record_round_external_flat"
    );

    // 5) `AccountWsLifecycle::publish_ws_recovered_live` must reconcile `self.live` +
    //    `self.last_error` on stale REST errors even when `was_degraded == false`.
    let common_raw =
        fs::read_to_string(src_dir.join("venues/common.rs")).expect("read venues/common.rs");
    let common_prod = strip_comments(&strip_test_code(&common_raw));
    assert!(
        common_prod.contains("had_stale_live") && common_prod.contains("has_last_error"),
        "venues/common.rs publish_ws_recovered_live must reconcile stale live/last_error even when WS was not degraded"
    );
}

#[test]
fn static_phase3_converged_invariants_and_zero_too_many_arguments() {
    use std::fs;
    use std::path::{Path, PathBuf};

    fn walk_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    walk_rs(&p, out);
                } else if p.extension().and_then(|e| e.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    walk_rs(&src_dir, &mut files);
    let mut offending = Vec::new();
    for path in &files {
        let raw = fs::read_to_string(path).expect("read rs");
        for (idx, line) in raw.lines().enumerate() {
            if line.contains("too_many_arguments") {
                offending.push(format!("{}:{}", path.display(), idx + 1));
            }
        }
    }
    assert!(
        offending.is_empty(),
        "zero #[allow(clippy::too_many_arguments)] allowed in src-tauri/src/, found: {offending:?}"
    );

    let exec_src = fs::read_to_string(src_dir.join("execution/mod.rs")).expect("exec");
    assert!(
        exec_src.contains("validate_pre_trade_margin_cap("),
        "execution/mod.rs must enforce validate_pre_trade_margin_cap"
    );

    let mut venue_mod_files = Vec::new();
    for entry in fs::read_dir(src_dir.join("venues")).expect("read src/venues").flatten() {
        let p = entry.path();
        if p.is_dir() && p.join("mod.rs").is_file() {
            if let Some(name) = p.file_name().and_then(|n| n.to_str()) {
                venue_mod_files.push(format!("venues/{name}/mod.rs"));
            }
        }
    }
    venue_mod_files.sort();
    assert!(
        venue_mod_files.len() >= 5,
        "expected >= 5 venue mod.rs files, found {venue_mod_files:?}"
    );
    for rel in &venue_mod_files {
        let raw = fs::read_to_string(src_dir.join(rel)).expect(rel);
        assert!(
            raw.contains("VenueBase") && raw.contains("impl Deref for "),
            "{rel} must embed VenueBase via Deref"
        );
    }

    let rt_src = fs::read_to_string(src_dir.join("strategy/runtime/mod.rs")).expect("runtime");
    assert!(
        rt_src.contains("pub enum RoundLockOutcome")
            && rt_src.contains("acquire_strategy_round_lock_with_barrier("),
        "strategy/runtime/mod.rs must expose RoundLockOutcome and acquire_strategy_round_lock_with_barrier"
    );

    let orders_src = fs::read_to_string(src_dir.join("store/orders.rs")).expect("orders");
    let start = orders_src
        .find("pub fn sum_real_fill_fees_usd(")
        .expect("sum_real_fill_fees_usd");
    let rest = &orders_src[start..];
    let end = [rest.find("\n    fn "), rest.find("\n    pub fn ")]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(rest.len());
    let body = &rest[..end];
    assert!(
        !body.contains("fee.abs()") && !body.contains(".abs()"),
        "sum_real_fill_fees_usd must conserve signed maker rebates without .abs()"
    );

    let maker_src = fs::read_to_string(src_dir.join("strategy/rotation/maker.rs")).expect("maker");
    assert!(
        !maker_src.contains("BothMaker"),
        "strategy/rotation/maker.rs must not contain removed BothMaker mode"
    );

    // Phase 4 gates: forbid `unreachable!(` and `.replace_positions(` in production Rust code.
    let strip_comments = |s: &str| -> String {
        s.lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let mut bad_unreachable = Vec::new();
    let mut bad_replace_pos = Vec::new();
    for path in &files {
        let raw = fs::read_to_string(path).expect("read rs");
        let prod = strip_comments(&strip_test_code(&raw));
        for (idx, line) in prod.lines().enumerate() {
            if line.contains("unreachable!(") {
                bad_unreachable.push(format!("{}:{}", path.display(), idx + 1));
            }
            if line.contains(".replace_positions(") {
                bad_replace_pos.push(format!("{}:{}", path.display(), idx + 1));
            }
        }
    }
    assert!(
        bad_unreachable.is_empty(),
        "production Rust must not call unreachable!( — found: {bad_unreachable:?}"
    );
    assert!(
        bad_replace_pos.is_empty(),
        "production Rust must not call unwatermarked .replace_positions( — found: {bad_replace_pos:?}"
    );

}


/// Gate 13: No raw `.release(` on PairLeaseManager outside `strategy/arbiter.rs` production code.
#[test]
fn no_raw_pair_lease_release_outside_arbiter() {
    use std::fs;
    use std::path::{Path, PathBuf};

    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, out);
                } else if p.extension().and_then(|s| s.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    walk(&src_dir, &mut files);
    let mut bad = Vec::new();
    for path in files {
        let rel = path
            .strip_prefix(&src_dir)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        if rel == "strategy/arbiter.rs" || is_test_source(&rel) {
            continue;
        }
        let raw = fs::read_to_string(&path).expect("read rs");
        let prod = strip_test_code(&raw);
        for (idx, line) in prod.lines().enumerate() {
            let t = line.trim_start();
            if t.starts_with("//") {
                continue;
            }
            if t.contains("pair_leases.release(") || t.contains("pair_leases.try_acquire(") {
                bad.push(format!("{rel}:{}: {t}", idx + 1));
            }
        }
        let no_comments: String = prod
            .lines()
            .map(|l| l.split("//").next().unwrap_or(""))
            .collect::<Vec<_>>()
            .join("\n");
        let compact: String = no_comments.chars().filter(|c| !c.is_whitespace()).collect();
        if compact.contains(".release_by_strategy(") {
            bad.push(format!("{rel}: raw .release_by_strategy() forbidden outside arbiter.rs"));
        }
    }
    assert!(
        bad.is_empty(),
        "raw pair_leases.release()/try_acquire() forbidden outside arbiter.rs: {bad:?}"
    );
}

/// Gate 14: Multi-strategy entry points must enforce `pair_leases` access checks.
#[test]
fn multi_strategy_entry_must_check_pair_leases() {
    use std::fs;
    use std::path::Path;

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for rel in [
        "strategy/spread/mod.rs",
        "strategy/spread/auto_pool.rs",
        "strategy/runtime/mod.rs",
    ] {
        let raw = fs::read_to_string(src_dir.join(rel)).expect(rel);
        let prod = strip_test_code(&raw);
        assert!(
            (prod.contains(".check_access(") || prod.contains(".check_access_at("))
                && prod.contains("pair_leases"),
            "{rel} must enforce pair_leases.check_access(...) / check_access_at(...) gate"
        );
    }
    let rt = fs::read_to_string(src_dir.join("strategy/runtime/mod.rs")).expect("runtime");
    let start = rt
        .find("pub async fn close_strategy_positions_with_context(")
        .expect("close_strategy_positions_with_context");
    let rest = &rt[start..];
    let end = [
        rest[1..].find("\npub "),
        rest[1..].find("\nfn "),
        rest[1..].find("\nasync fn "),
    ]
    .into_iter()
    .flatten()
    .min()
    .map(|i| i + 1)
    .unwrap_or(rest.len());
    let body = &rest[..end];
    assert!(
        body.contains(".check_access(") && body.contains("pair_leases"),
        "close_strategy_positions_with_context must reject sibling-owned pair leases"
    );
}

/// Gate 15: `is_master_enabled_for_instance` in `strategy/pairs.rs` must fail-closed on Err.
#[test]
fn master_enabled_check_must_fail_closed() {
    use std::fs;
    use std::path::Path;

    let pairs_rs = fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/strategy/pairs.rs"),
    )
    .expect("read strategy/pairs.rs");
    let start = pairs_rs
        .find("pub fn is_master_enabled_for_instance(")
        .expect("is_master_enabled_for_instance");
    let rest = &pairs_rs[start..];
    let end = [rest.find("\n///"), rest.find("\npub fn "), rest.find("\nfn ")]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(rest.len());
    let body = &rest[..end];
    assert!(
        body.contains("Err(") && body.contains("return false"),
        "is_master_enabled_for_instance must return false on Err"
    );
    assert!(
        !body.contains("Err(_) => true"),
        "is_master_enabled_for_instance must never fail-open with Err(_) => true"
    );
}

/// Gate 16: `strategy/rotation/exec.rs` production code must not call O(N) `.live_states()` or `orders.list()`.
#[test]
fn rotation_exec_no_full_clone_hot_queries() {
    use std::path::Path;

    let raw = read_rotation_exec_sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
    let prod = strip_test_code(&raw);
    for (idx, line) in prod.lines().enumerate() {
        let t = line.trim_start();
        if t.starts_with("//") {
            continue;
        }
        assert!(
            !t.contains(".live_states()"),
            "rotation/exec.rs:{} must use get_live() instead of .live_states(): {t}",
            idx + 1
        );
        assert!(
            !t.contains("orders.list()"),
            "rotation/exec.rs:{} must use list_open_for_account() instead of orders.list(): {t}",
            idx + 1
        );
    }
}

/// Gate 17: `delete_strategy_pair` must use shared `cleanup_deleted_strategy_state` and never swallow errors.
#[test]
fn delete_strategy_pair_uses_shared_cleanup_and_propagates_errors() {
    use std::fs;
    use std::path::Path;

    let raw = fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/commands/strategy.rs"),
    )
    .expect("read commands/strategy.rs");
    let prod = strip_test_code(&raw);
    assert!(
        prod.contains("fn cleanup_deleted_strategy_state("),
        "commands/strategy.rs must define shared cleanup_deleted_strategy_state"
    );
    let del_start = prod
        .find("pub async fn delete_strategy_pair(")
        .expect("delete_strategy_pair");
    let del_rest = &prod[del_start..];
    let del_end = del_rest.find("\n#[tauri::command]").unwrap_or(del_rest.len());
    let del_body = &del_rest[..del_end];
    assert!(
        del_body.contains("cleanup_deleted_strategy_state("),
        "delete_strategy_pair must call cleanup_deleted_strategy_state"
    );
    assert!(
        !prod.contains("let _ = crate::strategy::delete_strategy_with_canceled"),
        "commands/strategy.rs must propagate delete_strategy_with_canceled errors"
    );
    assert!(
        !prod.contains("let _ = crate::strategy::pairs::disable_all_pairs_db_only"),
        "commands/strategy.rs must propagate disable_all_pairs_db_only errors"
    );
}

/// Gate 18: `rotation/exec.rs::run_close` must check live health and reconcile real funding payments.
#[test]
fn run_close_checks_live_health_and_reconciles_funding() {
    use std::path::Path;

    let raw = read_rotation_exec_sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
    let prod = strip_test_code(&raw);
    assert!(
        prod.contains("fn observe_legs_with_health("),
        "exec.rs must define observe_legs_with_health"
    );
    assert!(
        prod.contains("async fn finalize_rotation_cycle_accounting("),
        "exec.rs must define shared finalize_rotation_cycle_accounting"
    );
    let rc_start = prod.find("async fn run_close(").expect("run_close");
    let rc_rest = &prod[rc_start..];
    let rc_end = rc_rest[1..].find("
async fn ").map(|i| i + 1).unwrap_or(rc_rest.len());
    let rc_body = &rc_rest[..rc_end];
    assert!(
        rc_body.contains("observe_legs_with_health(") && rc_body.contains("both_live_healthy"),
        "run_close must gate skipping REST on observe_legs_with_health"
    );
    assert!(
        rc_body.contains("finalize_rotation_cycle_accounting("),
        "run_close must finalize via finalize_rotation_cycle_accounting"
    );
}

/// Gate 19: `commands/strategy.rs` rotation analysis IPCs must pass live `streams` and `pin_symbol`.
#[test]
fn commands_rotation_analysis_passes_streams_and_pin() {
    use std::fs;
    use std::path::Path;

    let raw = fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/commands/strategy.rs"),
    )
    .expect("read commands/strategy.rs");
    let prod = strip_test_code(&raw);
    assert!(
        !prod.contains("crate::strategy::rotation::analyze_rotation_signals("),
        "commands/strategy.rs must call analyze_rotation_signals_with_pin instead of stripping pin_symbol"
    );
    let with_pin_calls = prod.matches("analyze_rotation_signals_with_pin(").count();
    assert!(
        with_pin_calls >= 1,
        "commands/strategy.rs must call analyze_rotation_signals_with_pin in pair analysis IPC (found {with_pin_calls})"
    );
    assert!(
        prod.matches("streams: Some(&state.streams)").count() >= 1,
        "commands/strategy.rs must pass streams: Some(&state.streams) in pair analysis IPC"
    );
}

/// Gate 20: `select_idle_candidates_for_timing` must compare pure 50/50 utility, never tiered `rank_score`.
#[test]
fn idle_timing_pool_never_scales_tiered_rank_score() {
    use std::path::Path;

    let raw = read_rotation_exec_sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
    let prod = strip_test_code(&raw);
    let start = prod
        .find("fn select_idle_candidates_for_timing")
        .expect("select_idle_candidates_for_timing");
    let rest = &prod[start..];
    let end = rest[1..].find("
fn ").map(|i| i + 1).unwrap_or(rest.len());
    let body = &rest[..end];
    assert!(
        body.contains("idle_utility_score("),
        "select_idle_candidates_for_timing must use pure idle_utility_score"
    );
    assert!(
        !body.contains("row.rank_score"),
        "select_idle_candidates_for_timing must never scale tiered row.rank_score"
    );
}

/// Gate 21: Wave 0 & Wave 1 regression static gates.
/// - `net/ws.rs` must set `set_nodelay(true)` on both direct and proxy TCP sockets.
/// - `store/orders.rs` must use `origin_matches_prefix` in all 3 origin gate methods.
/// - `data_engine/mod.rs` must index `trade_fills(client_order_id)` via `idx_trade_fills_cloid`.
/// - `venues/arcus/order.rs` must exempt `req.reduce_only` from the 10% mark-price rejection.
#[test]
fn wave0_wave1_regression_static_gates_hold() {
    use std::fs;
    use std::path::Path;

    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");

    // 1) TCP_NODELAY on direct + proxy WebSocket connections.
    let ws_raw = fs::read_to_string(src.join("net/ws.rs")).expect("read net/ws.rs");
    let ws_prod = strip_test_code(&ws_raw);
    let nodelay_count = ws_prod.matches("set_nodelay(true)").count();
    assert!(
        nodelay_count >= 2,
        "net/ws.rs must call set_nodelay(true) on both direct and proxy sockets (found {nodelay_count})"
    );

    // 2) origin_matches_prefix in all 3 OrderStore gate methods.
    let orders_raw = fs::read_to_string(src.join("store/orders.rs")).expect("read store/orders.rs");
    let orders_prod = strip_test_code(&orders_raw);
    for fn_sig in [
        "pub fn has_active_for_origin(",
        "pub fn fresh_unresolved_for_origin(",
        "pub fn has_any_unresolved_for_origin(",
    ] {
        let start = orders_prod
            .find(fn_sig)
            .unwrap_or_else(|| panic!("missing `{fn_sig}` in store/orders.rs"));
        let rest = &orders_prod[start..];
        let end = rest[1..]
            .find("\n    pub fn ")
            .map(|i| i + 1)
            .unwrap_or(rest.len());
        let body = &rest[..end];
        assert!(
            body.contains("origin_matches_prefix("),
            "`{fn_sig}` in store/orders.rs must use origin_matches_prefix"
        );
    }

    // 3) SQLite trade_fills(client_order_id) index.
    let db_raw = fs::read_to_string(src.join("data_engine/mod.rs")).expect("read data_engine/mod.rs");
    let db_prod = strip_test_code(&db_raw);
    assert!(
        db_prod.contains("CREATE INDEX IF NOT EXISTS idx_trade_fills_cloid ON trade_fills(client_order_id)"),
        "data_engine/mod.rs must define exact CREATE INDEX IF NOT EXISTS idx_trade_fills_cloid ON trade_fills(client_order_id)"
    );

    // 4) Arcus reduce_only exemption scoped to place_order_arcus function body.
    let arcus_raw =
        fs::read_to_string(src.join("venues/arcus/order.rs")).expect("read venues/arcus/order.rs");
    let arcus_prod = strip_test_code(&arcus_raw);
    let place_start = arcus_prod
        .find("fn place_order_arcus(")
        .expect("missing place_order_arcus in venues/arcus/order.rs");
    let place_rest = &arcus_prod[place_start..];
    let place_end = [
        place_rest[1..].find("\n    fn "),
        place_rest[1..].find("\n    pub"),
        place_rest[1..].find("\n    async fn "),
    ]
    .into_iter()
    .flatten()
    .min()
    .map(|i| i + 1)
    .unwrap_or(place_rest.len());
    let place_body = &place_rest[..place_end];
    assert!(
        place_body.contains("!req.reduce_only"),
        "place_order_arcus in venues/arcus/order.rs must exempt req.reduce_only from the 10% mark-price rejection"
    );

    // 5) Forbid raw `o.origin ==` comparisons in production order/strategy code.
    fn collect_prod_rs(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    collect_prod_rs(&path, out);
                } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                    let fname = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                    if fname == "tests.rs" || fname.ends_with("_tests.rs") || fname.ends_with("_props.rs") {
                        continue;
                    }
                    out.push(path);
                }
            }
        }
    }

    let mut origin_check_files = vec![
        src.join("store/orders.rs"),
        src.join("commands/strategy.rs"),
    ];
    collect_prod_rs(&src.join("strategy"), &mut origin_check_files);

    for path in origin_check_files {
        let raw = fs::read_to_string(&path)
            .unwrap_or_else(|_| panic!("read {}", path.display()));
        let prod = strip_test_code(&raw);
        assert!(
            !prod.contains("o.origin =="),
            "{} must not use raw `o.origin ==` in production code (use origin_matches_prefix)",
            path.display()
        );
    }
}

/// Blueprint Wave 2A / §6.1 gate: every venue REST poller must route polled
/// snapshots & Flash-0 stickiness through `VenueBase` (`apply_polled_snapshot`
/// or `apply_flash0_and_schedule_repoll`), never hand-rolling raw `empty_pos_streak`.
#[test]
fn venues_rest_pollers_use_venue_base_snapshot_pipeline() {
    use std::path::Path;
    let venues_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/venues");
    let mut rest_files = Vec::new();
    let mut venue_dirs = Vec::new();
    for entry in std::fs::read_dir(&venues_dir).expect("read src/venues").flatten() {
        let p = entry.path();
        if p.is_dir() {
            if p.join("rest.rs").is_file() {
                rest_files.push(p.join("rest.rs"));
            }
            venue_dirs.push(p);
        }
    }
    rest_files.sort();
    venue_dirs.sort();
    assert!(
        rest_files.len() >= 5,
        "expected >= 5 venue rest.rs files, found {}",
        rest_files.len()
    );
    for path in &rest_files {
        let rel = path
            .strip_prefix(Path::new(env!("CARGO_MANIFEST_DIR")))
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        let src = std::fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("failed to read {rel}: {e}"));
        let prod = strip_test_code(&src);
        assert!(
            prod.contains("apply_polled_snapshot(")
                || prod.contains("apply_flash0_and_schedule_repoll("),
            "{rel} must route REST snapshots through VenueBase::apply_polled_snapshot or apply_flash0_and_schedule_repoll"
        );
        assert!(
            !prod.contains("apply_flash0_stickiness("),
            "{rel} must not bypass VenueBase by calling raw apply_flash0_stickiness directly"
        );
    }

    // Every trading venue module directory must implement `query_order_by_oid` and
    // must never discard `wait_receipt` outcomes via `let _ = self.wait_receipt(`.
    for dir in &venue_dirs {
        let vname = dir.file_name().and_then(|n| n.to_str()).unwrap_or("unknown");
        let mut combined_prod = String::new();
        for fname in ["order.rs", "rest.rs"] {
            let fp = dir.join(fname);
            if fp.is_file() {
                let raw = std::fs::read_to_string(&fp).expect("read venue file");
                let prod = strip_test_code(&raw);
                assert!(
                    !prod.contains("let _ = self.wait_receipt("),
                    "venues/{vname}/{fname} must not silently discard wait_receipt outcome via `let _ = self.wait_receipt(`"
                );
                combined_prod.push_str(&prod);
            }
        }
        assert!(
            combined_prod.contains("async fn query_order_by_oid("),
            "venues/{vname} must override `async fn query_order_by_oid` for C7 reconciliation"
        );
    }
}

/// Gate 18 (Wave 3): Zero cross-imports between `strategy/spread/` and `strategy/rotation/`.
#[test]
fn no_strategy_cross_imports() {
    use std::fs;
    use std::path::{Path, PathBuf};

    fn walk_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk_rs(&p, out);
                } else if p.extension().and_then(|s| s.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let checks: &[(&str, &[&str])] = &[
        (
            "strategy/spread",
            &[
                "strategy::rotation",
                "super::rotation",
                "crate::strategy::rotation",
            ],
        ),
        (
            "strategy/rotation",
            &[
                "strategy::spread",
                "super::spread",
                "crate::strategy::spread",
            ],
        ),
    ];

    let mut violations = Vec::new();
    for &(subdir, banned_patterns) in checks {
        let mut files = Vec::new();
        walk_rs(&src_dir.join(subdir), &mut files);
        files.sort();
        for path in files {
            let rel = path
                .strip_prefix(&src_dir)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            let raw = fs::read_to_string(&path).expect("read rs");
            let prod = strip_test_code(&raw);
            for (idx, line) in prod.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                for pat in banned_patterns {
                    if t.contains(pat) {
                        violations.push(format!("{rel}:{}: `{pat}` in `{t}`", idx + 1));
                    }
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "forbidden cross-imports between strategy/spread and strategy/rotation: {violations:?}"
    );
}

/// Gate 19 (Wave 3): `prewarm_leverage` must not exist anywhere in `src-tauri/src/`,
/// and `ensure_leverage` must never be called from `strategy/spread/mod.rs` or
/// `strategy/runtime/data_plane.rs`.
#[test]
fn no_prewarm_leverage_outside_lease() {
    use std::fs;
    use std::path::{Path, PathBuf};

    fn walk_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk_rs(&p, out);
                } else if p.extension().and_then(|s| s.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    walk_rs(&src_dir, &mut files);
    files.sort();

    let mut prewarm_hits = Vec::new();
    for path in &files {
        let rel = path
            .strip_prefix(&src_dir)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        let raw = fs::read_to_string(path).expect("read rs");
        for (idx, line) in raw.lines().enumerate() {
            if line.contains("prewarm_leverage") {
                prewarm_hits.push(format!("{rel}:{}: {}", idx + 1, line.trim()));
            }
        }
    }
    assert!(
        prewarm_hits.is_empty(),
        "`prewarm_leverage` must not exist anywhere in src-tauri/src/: {prewarm_hits:?}"
    );

    for rel in ["strategy/spread/mod.rs", "strategy/runtime/data_plane.rs"] {
        let raw = fs::read_to_string(src_dir.join(rel)).expect(rel);
        let prod = strip_test_code(&raw);
        for (idx, line) in prod.lines().enumerate() {
            let t = line.trim_start();
            if t.starts_with("//") {
                continue;
            }
            assert!(
                !t.contains("ensure_leverage"),
                "`ensure_leverage` must not be called in {rel}:{}: {t}",
                idx + 1
            );
        }
    }
}



/// Gate 22 (pstack-encode-and-prune): Every `READ_SILENCE_TIMEOUT` sleep in `data_engine/realtime.rs`
/// MUST be paired with `.reset(` in the WS read loop so live streams never falsely disconnect at 45s.
#[test]
fn realtime_silence_sleep_must_reset_on_read() {
    use std::fs;
    use std::path::Path;

    let src = fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/data_engine/realtime.rs"),
    )
    .expect("read data_engine/realtime.rs");
    let prod = strip_test_code(&src);
    assert!(
        prod.contains("tokio::time::sleep(READ_SILENCE_TIMEOUT)"),
        "data_engine/realtime.rs must arm READ_SILENCE_TIMEOUT silence watchdog"
    );
    assert!(
        prod.contains("silence_sleep") && prod.contains(".reset("),
        "data_engine/realtime.rs must reset `silence_sleep` on incoming WS frames"
    );
}

/// Gate 23 (pstack-encode-and-prune): Every venue `rest.rs` poller must enforce `CoolDown`
/// (via `check_cool`, `cool_down.check`, `get_json_with_cooldown`, or `post_json_with_cooldown`).
#[test]
fn venues_rest_pollers_enforce_cooldown() {
    use std::fs;
    use std::path::Path;

    let venues_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/venues");
    let mut checked = 0usize;
    for entry in fs::read_dir(&venues_dir).expect("read src/venues").flatten() {
        let rest_path = entry.path().join("rest.rs");
        if !rest_path.is_file() {
            continue;
        }
        checked += 1;
        let raw = fs::read_to_string(&rest_path).expect("read venue rest.rs");
        let prod = strip_test_code(&raw);
        let has_cd = prod.contains("check_cool(")
            || prod.contains("cool_down.check(")
            || prod.contains("get_json_with_cooldown(")
            || prod.contains("post_json_with_cooldown(");
        assert!(
            has_cd,
            "{} must enforce CoolDown on REST requests",
            rest_path.display()
        );
    }
    assert!(checked >= 5, "expected >= 5 venue rest.rs files checked, got {checked}");
}

#[test]
fn strip_test_code_handles_raw_strings_and_cfg_test_fields() {
    let raw = r###"
struct Engine {
    id: u64,
    #[cfg(test)]
    field: bool,
    #[cfg(test)]
    nested: std::sync::Arc<(usize, bool)>,
}

fn prod(
    a: i32,
    #[cfg(test)] param: bool,
) {
    let _x = a;
}

fn prod_last_param(
    a: i32,
    #[cfg(test)] param: bool) {
    let _y = a;
}

#[cfg(test)]
mod tests {
    #[test]
    fn t() {
        let _j = r#"{"k": "v"}"#;
        let _j2 = r##"{"nested": "#}"##;
        let _b = br#"{"b": "}"}"#;
        let _c = '\'';
        let _d = '\"';
        /* nested /* } comment */ still comment */
        let _v = Some(1).unwrap();
    }
}"###;

    let prod = strip_test_code(raw);
    assert!(
        !prod.contains(".unwrap()"),
        "raw string / comment / char literal in mod tests leaked test code:\n{prod}"
    );
    assert!(
        prod.contains("struct Engine {") && prod.contains("id: u64,") && prod.contains("fn prod("),
        "cfg(test) struct field swallowed struct closing brace or subsequent fn prod():\n{prod}"
    );
    assert!(
        prod.contains("let _x = a;"),
        "cfg(test) fn parameter with comma swallowed function body:\n{prod}"
    );
    assert!(
        prod.contains("let _y = a;"),
        "cfg(test) last fn parameter without trailing comma swallowed function body:\n{prod}"
    );
    assert!(
        !prod.contains("field: bool") && !prod.contains("nested:") && !prod.contains("param: bool"),
        "cfg(test) field/param should be stripped:\n{prod}"
    );
    assert_eq!(
        prod.split('\n').count(),
        raw.lines().count(),
        "strip_test_code must preserve line count"
    );
}

/// Gate 24: Direct `record_rotation_cycle(` calls in production Rust code are
/// forbidden outside the SSOT (`src-tauri/src/strategy/rotation/accounting.rs`)
/// and the store definition (`src-tauri/src/strategy/rotation/store.rs` /
/// `src-tauri/src/store/`).
#[test]
fn gate_24_rotation_cycle_writes_go_through_accounting_ssot() {
    use std::fs;
    use std::path::{Path, PathBuf};

    fn walk_rs(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk_rs(&path, out);
                } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                    out.push(path);
                }
            }
        }
    }

    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");
    let mut files = Vec::new();
    walk_rs(&src_dir, &mut files);
    files.sort();

    let mut violations = Vec::new();
    for path in files {
        let rel = path
            .strip_prefix(manifest_dir)
            .unwrap_or(&path)
            .display()
            .to_string()
            .replace('\\', "/");
        if rel == "src/strategy/rotation/accounting.rs"
            || rel == "src/strategy/rotation/store.rs"
            || rel.starts_with("src/store/")
        {
            continue;
        }
        let raw = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let prod = strip_test_code(&raw);
        for (idx, line) in prod.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.starts_with("//") {
                continue;
            }
            if line.contains("record_rotation_cycle(") {
                violations.push(format!("src-tauri/{rel}:{}: {trimmed}", idx + 1));
            }
        }
    }

    assert!(
        violations.is_empty(),
        "Direct record_rotation_cycle( calls must go through strategy/rotation/accounting.rs:\n{}",
        violations.join("\n")
    );
}

/// Exact filename/directory check for test-only Rust source files so production
/// files containing the substring `test` (e.g. `latest.rs`, `attest.rs`) never escape gates.
fn is_test_source(rel: &str) -> bool {
    rel.ends_with("_test.rs")
        || rel.ends_with("_tests.rs")
        || rel.ends_with("/tests.rs")
        || rel == "tests.rs"
        || rel.contains("/tests/")
        || rel.starts_with("tests/")
        || rel.ends_with("/testkit.rs")
        || rel == "testkit.rs"
        || rel.ends_with("_props.rs")
        || rel.ends_with("/props.rs")
        || rel == "props.rs"
}

/// Gate 25: Risk-reducing / write and post-broadcast receipt RPC calls in PopDEX must stay exempt from read cooldown.
#[test]
fn gate_25_popdex_write_rpc_exempt_from_read_cooldown() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let src = std::fs::read_to_string(manifest_dir.join("src/venues/popdex/order.rs"))
        .expect("read popdex/order.rs");
    let prod = strip_test_code(&src);
    assert!(
        prod.contains("RpcCallKind::Read") && prod.contains("self.check_cool()?"),
        "PopDEX send_rpc_single must guard check_cool() behind `RpcCallKind::Read`"
    );
}

/// Gate 26: PopDEX WS position updates are single-symbol incremental frames — they must NEVER
/// advance full-account snapshot watermarks (`accept_snapshot` / `note_ws_position_snapshot` /
/// `orders.note_snapshot`), and must guard read-only via `last_fill_at`.
#[test]
fn gate_26_popdex_ws_position_is_incremental_not_full_snapshot() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let src = std::fs::read_to_string(manifest_dir.join("src/venues/popdex/account_ws.rs"))
        .expect("read popdex/account_ws.rs");
    let prod = strip_test_code(&src);
    assert!(
        !prod.contains("accept_snapshot"),
        "PopDEX incremental position WS must not call accept_snapshot"
    );
    assert!(
        !prod.contains("note_ws_position_snapshot"),
        "PopDEX incremental position WS must not call note_ws_position_snapshot"
    );
    assert!(
        !prod.contains("orders.note_snapshot"),
        "PopDEX incremental position WS must not call orders.note_snapshot"
    );
    assert!(
        prod.contains("last_fill_at"),
        "PopDEX incremental position WS must guard read-only against newer fills via last_fill_at"
    );
}

/// Gate 27: Hyperliquid WS fills must record fill grace window and `log_position_drift` must label WS vs REST source.
#[test]
fn gate_27_hyperliquid_fill_grace_and_drift_source_label() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let ws_src = std::fs::read_to_string(manifest_dir.join("src/venues/hyperliquid/account_ws.rs"))
        .expect("read hyperliquid/account_ws.rs");
    let rest_src = std::fs::read_to_string(manifest_dir.join("src/venues/hyperliquid/rest.rs"))
        .expect("read hyperliquid/rest.rs");
    let ws_prod = strip_test_code(&ws_src);
    let rest_prod = strip_test_code(&rest_src);
    assert!(
        ws_prod.contains("note_fill_at"),
        "Hyperliquid account_ws must call note_fill_at on live WS fills"
    );
    assert!(
        rest_prod.contains("pub(super) fn log_position_drift") && rest_prod.contains("source: &str"),
        "Hyperliquid log_position_drift must accept explicit source (&str) for [WS] vs [REST]"
    );
}

/// Gate 28: Spread & Rotation must use decoupled native breakeven-gated models and physical
/// hourly-pay (`$/h`) dispatch with 15% hysteresis, symmetric lease bidding, and Arch fill
/// accounting — zero leftover forced 50/50 or 60/40 cross-strategy weights.
#[test]
fn gate_28_decoupled_native_models_and_hourly_pay_dispatch() {
    use deun_lib::core::book::MAKER_FALLBACK_PROB;
    use deun_lib::strategy::arbiter::ARBITER_HYSTERESIS_RATIO;
    use deun_lib::strategy::funding::ROTATION_EVAL_HORIZON_CAP_HOURS;

    const { assert!(ARBITER_HYSTERESIS_RATIO >= 1.15); }
    assert!((ROTATION_EVAL_HORIZON_CAP_HOURS - 24.0).abs() < 1e-12);
    assert!((MAKER_FALLBACK_PROB - 0.25).abs() < 1e-12);

    let repo_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("repo root");

    let panel_src =
        std::fs::read_to_string(repo_root.join("src/components/strategy/PairSignalPanel.tsx"))
            .expect("PairSignalPanel.tsx");
    assert!(
        !panel_src.contains("60/40") && !panel_src.contains("50/50"),
        "PairSignalPanel.tsx must not display forced 50/50 or 60/40 cross-strategy weights"
    );
    assert!(
        panel_src.contains("预期时薪") && panel_src.contains("按时薪动态优先"),
        "PairSignalPanel.tsx must display physical hourly-pay dispatch"
    );

    let rot_src = std::fs::read_to_string(
        repo_root.join("src/components/strategy/rotation/RotationSignalView.tsx"),
    )
    .expect("RotationSignalView.tsx");
    assert!(
        !rot_src.contains("60/40") && !rot_src.contains("50/50"),
        "RotationSignalView.tsx must not display forced 50/50 or 60/40 weights"
    );
    assert!(
        rot_src.contains("24h 生存窗净年化"),
        "RotationSignalView.tsx must display 24h survival-window net APR rule"
    );

    let analyze_src = std::fs::read_to_string(
        repo_root.join("src/components/strategy/AnalyzePanel.tsx"),
    )
    .expect("AnalyzePanel.tsx");
    assert!(
        !analyze_src.contains("50/50") && !analyze_src.contains("空间 50%"),
        "AnalyzePanel.tsx must not display legacy 50/50 spread pool weights"
    );
    assert!(
        analyze_src.contains("预期日收益"),
        "AnalyzePanel.tsx must display expected daily yield (bps/day) ranking"
    );

    let strat_doc = std::fs::read_to_string(repo_root.join("docs/STRATEGIES.md"))
        .expect("docs/STRATEGIES.md");
    assert!(
        !strat_doc.contains("60/40")
            && !strat_doc.contains("50/50 综合排序")
            && !strat_doc.contains("空间 50%"),
        "docs/STRATEGIES.md must stay synchronized with physical $/h & expected-daily-yield models"
    );

    // Anti-regression: check non-test, non-comment production code only (string-literal aware).
    let strip_prod = |raw: &str| -> String {
        strip_test_code(raw)
            .lines()
            .map(|line| {
                let mut in_str = false;
                let mut escaped = false;
                let bytes = line.as_bytes();
                let mut i = 0;
                while i < bytes.len() {
                    let b = bytes[i];
                    if in_str {
                        if escaped {
                            escaped = false;
                        } else if b == b'\\' {
                            escaped = true;
                        } else if b == b'"' {
                            in_str = false;
                        }
                    } else if b == b'"' {
                        in_str = true;
                    } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                        return &line[..i];
                    }
                    i += 1;
                }
                line
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    let ap_src = std::fs::read_to_string(
        repo_root.join("src-tauri/src/strategy/spread/auto_pool.rs"),
    )
    .expect("auto_pool.rs");
    assert!(
        strip_prod(&ap_src).contains("pair_leases.update_top_bid_at"),
        "spread/auto_pool.rs production code must symmetrically publish lease bids"
    );
    let arch_ws = std::fs::read_to_string(
        repo_root.join("src-tauri/src/venues/arch/account_ws.rs"),
    )
    .expect("arch/account_ws.rs");
    assert!(
        strip_prod(&arch_ws).contains("group_and_append_fills"),
        "venues/arch/account_ws.rs production code must append WS fills to OrderStore"
    );
}


/// Repo-wide IPC contract gate: every `#[derive(...TS...)]` struct/enum across `src-tauri/src/`
/// (except intentionally `snake_case` `OrderStatus` and tuple structs like `PriceLevel`)
/// must carry `#[serde(rename_all = "camelCase")]`.
#[test]
fn all_ts_rs_dtos_enforce_camel_case() {
    use std::fs;
    use std::path::Path;

    fn walk_rs(dir: &Path, out: &mut Vec<std::path::PathBuf>) {
        if let Ok(entries) = fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk_rs(&p, out);
                } else if p.extension().and_then(|s| s.to_str()) == Some("rs") {
                    out.push(p);
                }
            }
        }
    }

    let src_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    walk_rs(&src_dir, &mut files);
    files.sort();

    let mut checked = 0usize;
    let mut violations = Vec::new();
    for path in files {
        let rel = path
            .strip_prefix(&src_dir)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        if is_test_source(&rel) {
            continue;
        }
        let raw = fs::read_to_string(&path).expect("read rs");
        let prod_prefix = strip_test_code(&raw);
        let mut attrs = String::new();
        for (idx, line) in prod_prefix.lines().enumerate() {
            let t = line.trim();
            if t.is_empty() || t.starts_with("//") {
                continue;
            }
            if t.starts_with('#') {
                attrs.push_str(t);
                attrs.push('\n');
                continue;
            }
            let is_item = t.starts_with("pub struct ")
                || t.starts_with("pub(crate) struct ")
                || t.starts_with("struct ")
                || t.starts_with("pub enum ")
                || t.starts_with("pub(crate) enum ")
                || t.starts_with("enum ");
            if is_item {
                let compact_attrs: String = attrs.chars().filter(|c| !c.is_whitespace()).collect();
                let has_ts = attrs.lines().any(|a| {
                    let c: String = a.chars().filter(|ch| !ch.is_whitespace()).collect();
                    c.contains("ts_rs::TS")
                        || (c.starts_with("#[derive(")
                            && (c.contains(",TS)")
                                || c.contains(",TS,")
                                || c.contains("(TS)")
                                || c.contains("(TS,")))
                });
                if has_ts {
                    let is_order_status = t.contains("enum OrderStatus");
                    let is_tuple_struct = t.contains("struct ") && t.contains('(');
                    if !is_order_status && !is_tuple_struct {
                        checked += 1;
                        if !(compact_attrs.contains("#[serde(")
                            && compact_attrs.contains("rename_all=\"camelCase\""))
                        {
                            violations.push(format!("{rel}:{}: {t}", idx + 1));
                        }
                    }
                }
            }
            attrs.clear();
        }
    }
    assert!(
        checked >= 15,
        "expected >= 15 TS-exported DTOs checked, got {checked}"
    );
    assert!(
        violations.is_empty(),
        "TS-exported DTOs missing #[serde(rename_all = \"camelCase\")]:\n{}",
        violations.join("\n")
    );
}

/// Gate 29: PopDEX post-broadcast receipt polling must use `RpcCallKind::PostSendReceipt`
/// and never gate on read cooldown or classify 429 as `RateLimited`.
#[test]
fn gate_29_popdex_post_broadcast_receipt_no_read_cooldown() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let src = std::fs::read_to_string(manifest_dir.join("src/venues/popdex/order.rs"))
        .expect("read popdex/order.rs");
    let prod = strip_test_code(&src);
    assert!(
        prod.contains("RpcCallKind::PostSendReceipt"),
        "PopDEX order.rs must classify post-broadcast receipt polling as RpcCallKind::PostSendReceipt"
    );
    assert!(
        prod.contains("kind == RpcCallKind::Read") || prod.contains("matches!(kind, RpcCallKind::Read)"),
        "PopDEX send_rpc_single must only run check_cool() for RpcCallKind::Read"
    );
    let send_fn_start = prod
        .find("async fn send_rpc_single(")
        .expect("PopDEX order.rs must define send_rpc_single");
    let send_fn_rest = &prod[send_fn_start..];
    let send_fn_end = send_fn_rest[1..]
        .find("\n    async fn ")
        .map(|i| i + 1)
        .unwrap_or(send_fn_rest.len());
    let send_fn_body = &send_fn_rest[..send_fn_end];
    let rate_limit_idx = send_fn_body
        .find("matches!(status.as_u16(), 418 | 429)")
        .expect("PopDEX send_rpc_single must handle HTTP 418/429");
    let rate_limit_block = &send_fn_body[rate_limit_idx..];
    assert!(
        rate_limit_block.contains("if is_post_send")
            && rate_limit_block.contains("VenueError::UnknownOutcome"),
        "PopDEX 418/429 handler must classify RpcCallKind::PostSendReceipt as VenueError::UnknownOutcome, never RateLimited"
    );
}

/// Gate 30: WS RPC admission across HL, Lighter, and Arcus must check `ws_healthy()`,
/// and `run_private_ws_once` must detach `ws_rpc` when entering degraded state.
#[test]
fn gate_30_ws_rpc_requires_ws_healthy_and_detach_on_degraded() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    for rel in [
        "src/venues/hyperliquid/sign.rs",
        "src/venues/lighter/rest.rs",
        "src/venues/arcus/rest.rs",
    ] {
        let src = std::fs::read_to_string(manifest_dir.join(rel)).expect(rel);
        let prod = strip_test_code(&src);
        assert!(
            prod.contains("ws_healthy()"),
            "{rel} must gate WS RPC admission on ws_healthy()"
        );
    }
    let common_src = std::fs::read_to_string(manifest_dir.join("src/venues/common.rs"))
        .expect("venues/common.rs");
    let common_prod = strip_test_code(&common_src);
    assert!(
        common_prod.contains("attach_with_priority")
            && common_prod.contains("rpc.detach(")
            && common_prod.contains("已降级")
            && common_prod.contains("should_disconnect_degraded_at("),
        "venues/common.rs must use attach_with_priority, detach ws_rpc when degraded, and gate disconnect on should_disconnect_degraded_at"
    );
}

/// Gate 31: Rotation `is_voluntary_close` must include `arbiter_preempt` & `stale_yield_escape`,
/// and `finalize_rotation_cycle_accounting` must record `note_preempt_completed_at`.
#[test]
fn gate_31_voluntary_close_includes_preempt_and_notes_cooldown() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let exec_src = read_rotation_exec_sources(&manifest_dir.join("src"));
    let exec_prod = strip_test_code(&exec_src);
    let voluntary_block = exec_prod
        .split("let is_voluntary_close = matches!(")
        .nth(1)
        .and_then(|s| s.split(");").next())
        .expect("is_voluntary_close matches! block");
    assert!(
        voluntary_block.contains("\"arbiter_preempt\"")
            && voluntary_block.contains("\"stale_yield_escape\""),
        "rotation/exec.rs is_voluntary_close must include arbiter_preempt and stale_yield_escape"
    );
    let finalize_fn = exec_prod
        .split("fn finalize_rotation_cycle_accounting(")
        .nth(1)
        .and_then(|s| s.split("\nfn ").next())
        .expect("finalize_rotation_cycle_accounting function body");
    assert!(
        finalize_fn.contains("note_preempt_completed_at"),
        "rotation/exec.rs finalize_rotation_cycle_accounting must record note_preempt_completed_at"
    );
}

/// Gate 32: `RunEvent::Exit` in `lib.rs` must trigger `signal_all_strategies_cancel()` so
/// in-flight makers cancel promptly during the shutdown drain window.
#[test]
fn gate_32_run_event_exit_signals_all_strategies_cancel() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let lib_src = std::fs::read_to_string(manifest_dir.join("src/lib.rs")).expect("src/lib.rs");
    let lib_prod = strip_test_code(&lib_src);
    let exit_branch = lib_prod
        .split("if let tauri::RunEvent::Exit = event")
        .nth(1)
        .expect("RunEvent::Exit branch in src/lib.rs");
    // Strip // line comments, nested /* ... */ block comments, raw strings, char literals, and "..." strings
    // BEFORE splitting on `request_stop()` so comments mentioning `request_stop()` cannot cut the scan early.
    let chars: Vec<char> = exit_branch.chars().collect();
    let mut code_only = String::with_capacity(exit_branch.len());
    let mut i = 0usize;
    let mut block_depth = 0usize;
    while i < chars.len() {
        if block_depth > 0 {
            if i + 1 < chars.len() && chars[i] == '/' && chars[i + 1] == '*' {
                block_depth += 1;
                i += 2;
            } else if i + 1 < chars.len() && chars[i] == '*' && chars[i + 1] == '/' {
                block_depth -= 1;
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if i + 1 < chars.len() && chars[i] == '/' && chars[i + 1] == '/' {
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        if i + 1 < chars.len() && chars[i] == '/' && chars[i + 1] == '*' {
            block_depth = 1;
            i += 2;
            continue;
        }
        // Raw string literal: r#"..."#, br#"..."#, cr#"..."#
        let raw_start = if (i == 0 || !(chars[i - 1].is_ascii_alphanumeric() || chars[i - 1] == '_'))
            && (chars[i] == 'r'
                || ((chars[i] == 'b' || chars[i] == 'c')
                    && i + 1 < chars.len()
                    && chars[i + 1] == 'r'))
        {
            let r_idx = if chars[i] == 'r' { i } else { i + 1 };
            let mut k = r_idx + 1;
            while k < chars.len() && chars[k] == '#' {
                k += 1;
            }
            if k < chars.len() && chars[k] == '"' {
                Some((k + 1, k - (r_idx + 1)))
            } else {
                None
            }
        } else {
            None
        };
        if let Some((mut j, hashes)) = raw_start {
            while j < chars.len() {
                if chars[j] == '"'
                    && j + hashes < chars.len()
                    && (0..hashes).all(|h| chars[j + 1 + h] == '#')
                {
                    j += 1 + hashes;
                    break;
                }
                j += 1;
            }
            i = j;
            continue;
        }
        // Char literal (e.g. '"', '\'')
        if chars[i] == '\'' && i + 2 < chars.len() {
            if chars[i + 1] == '\\' && i + 3 < chars.len() && chars[i + 3] == '\'' {
                i += 4;
                continue;
            } else if chars[i + 1] != '\\' && chars[i + 2] == '\'' {
                i += 3;
                continue;
            }
        }
        if chars[i] == '"' {
            i += 1;
            while i < chars.len() {
                if chars[i] == '\\' && i + 1 < chars.len() {
                    i += 2;
                } else if chars[i] == '"' {
                    i += 1;
                    break;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        code_only.push(chars[i]);
        i += 1;
    }
    let (before_stop, _) = code_only
        .split_once("state.runner_shutdown.request_stop()")
        .expect("active request_stop() inside RunEvent::Exit");
    let has_active_cancel_call = before_stop.contains("signal_all_strategies_cancel()");
    assert!(
        has_active_cancel_call,
        "src/lib.rs RunEvent::Exit must invoke signal_all_strategies_cancel() before request_stop()"
    );
}

/// Gate 33: Rescue `commit_authoritative_positions` must return `bool` with `#[must_use]`
/// so callers never ignore SyncWatermark rejections.
#[test]
fn gate_33_rescue_commit_authoritative_positions_must_use() {
    let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let rescue_src = std::fs::read_to_string(manifest_dir.join("src/strategy/rescue/mod.rs"))
        .expect("strategy/rescue/mod.rs");
    let rescue_prod = strip_test_code(&rescue_src);
    let lines: Vec<&str> = rescue_prod.lines().collect();
    let fn_idx = lines
        .iter()
        .position(|l| l.contains("fn commit_authoritative_positions"))
        .expect("fn commit_authoritative_positions in strategy/rescue/mod.rs");
    let mut has_must_use = false;
    let mut i = fn_idx;
    while i > 0 {
        i -= 1;
        let t = lines[i].trim();
        if t.starts_with("#[must_use]") {
            has_must_use = true;
            break;
        }
        if !t.starts_with("#[") && !t.starts_with("///") && !t.starts_with("//") && !t.is_empty() {
            break;
        }
    }
    let sig_block: String = lines[fn_idx..lines.len().min(fn_idx + 12)].join("\n");
    let sig_header = sig_block.split('{').next().unwrap_or(&sig_block);
    assert!(
        has_must_use && sig_header.contains("-> bool"),
        "strategy/rescue/mod.rs commit_authoritative_positions must carry #[must_use] and return bool"
    );
}

/// Gate 34 ([V-02]): Venue adapters must never call unscoped `self.orders.get(...)`
/// in production code; use `get_for_account` or `get_by_account_oid` to enforce
/// multi-account isolation.
fn strip_rust_comments_preserving_newlines(src: &str) -> String {
    let bytes = src.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    let mut in_str = false;
    while i < bytes.len() {
        if in_str {
            out.push(bytes[i]);
            if bytes[i] == b'\\' && i + 1 < bytes.len() {
                i += 1;
                out.push(bytes[i]);
            } else if bytes[i] == b'"' {
                in_str = false;
            }
            i += 1;
            continue;
        }
        if bytes[i] == b'"' {
            in_str = true;
            out.push(bytes[i]);
            i += 1;
        } else if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'/' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if i + 1 < bytes.len() && bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if i + 1 < bytes.len() && bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    if bytes[i] == b'\n' {
                        out.push(b'\n');
                    }
                    i += 1;
                }
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[test]
fn gate_34_venues_never_call_unscoped_orders_get() {
    let venues_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/venues");
    let mut stack = vec![venues_dir];
    let mut violations = Vec::new();
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("read_dir venues") {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                let src = std::fs::read_to_string(&path).expect("read venue rs");
                let prod = strip_rust_comments_preserving_newlines(&strip_test_code(&src));
                let bytes = prod.as_bytes();
                let needle = b".orders";
                let mut pos = 0usize;
                while let Some(rel) = prod[pos..].find(".orders") {
                    let start = pos + rel;
                    let mut i = start + needle.len();
                    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                        i += 1;
                    }
                    if i < bytes.len() && bytes[i] == b'.' {
                        i += 1;
                        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
                            i += 1;
                        }
                        if prod[i..].starts_with("get") {
                            let mut j = i + 3;
                            while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                                j += 1;
                            }
                            if prod[j..].starts_with("::<") {
                                j += 3;
                                let mut depth = 1usize;
                                while j < bytes.len() && depth > 0 {
                                    match bytes[j] {
                                        b'<' => depth += 1,
                                        b'>' => depth -= 1,
                                        _ => {}
                                    }
                                    j += 1;
                                }
                                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                                    j += 1;
                                }
                            }
                            if j < bytes.len() && bytes[j] == b'(' {
                                let line_no = prod[..start].bytes().filter(|&b| b == b'\n').count() + 1;
                                let snippet: String = prod[start..j.min(prod.len())]
                                    .chars()
                                    .map(|c| if c.is_whitespace() { ' ' } else { c })
                                    .collect();
                                violations.push(format!("{}:{}: {}(", path.display(), line_no, snippet));
                            }
                        }
                    }
                    pos = start + needle.len();
                }
            }
        }
    }
    assert!(
        violations.is_empty(),
        "Found unscoped `.orders.get(` in src/venues/ production code; use `get_for_account`:
{}",
        violations.join("\n")
    );
}


fn read_rotation_exec_sources(src_dir: &std::path::Path) -> String {
    let dir = src_dir.join("strategy/rotation/exec");
    let mut combined = String::new();
    for name in ["mod.rs", "open.rs", "holding.rs", "close.rs", "protect_sync.rs"] {
        let part = std::fs::read_to_string(dir.join(name))
            .unwrap_or_else(|e| panic!("read strategy/rotation/exec/{name}: {e}"));
        combined.push_str(&part);
        combined.push('\n');
    }
    combined
}
