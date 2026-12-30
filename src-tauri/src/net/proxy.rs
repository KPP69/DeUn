//! Local proxy resolution (no dialing — see `ws`).
//!
//! Resolution order (first hit wins):
//! 1. custom proxy file `./data/proxy.json` (`{"url": "http://127.0.0.1:7897"}`),
//!    set from the System page;
//! 2. `HTTP_PROXY` / `HTTPS_PROXY` environment variables;
//! 3. the Windows system proxy registry
//!    (`HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings`).
//!
//! reqwest's own default only reads env vars, so the file/registry sources
//! are applied explicitly (REST in the shared HTTP client, WS in
//! `ws::connect_ws`). Only plain `http://` proxies are supported — that is
//! what Clash Verge exposes locally.

#[derive(Debug, Clone, PartialEq, Eq)]
enum ProxyFileState {
    Absent,
    Valid(String),
    Invalid,
}

fn resolve_proxy_with(
    file_state: ProxyFileState,
    env_p: Option<String>,
    reg_p: Option<String>,
) -> Option<String> {
    match file_state {
        ProxyFileState::Valid(u) => Some(u),
        ProxyFileState::Invalid => None,
        ProxyFileState::Absent => env_p.or(reg_p),
    }
}

/// Effective proxy URL, if any.
/// When `proxy.json` exists but is invalid/unsupported, fail closed (return `None`
/// for direct connection with `.no_proxy()`) rather than falling back to env/registry.
pub fn resolve_proxy() -> Option<String> {
    match read_proxy_file_state() {
        s @ (ProxyFileState::Valid(_) | ProxyFileState::Invalid) => {
            resolve_proxy_with(s, None, None)
        }
        ProxyFileState::Absent => resolve_proxy_with(ProxyFileState::Absent, env_proxy(), registry_proxy()),
    }
}

/// Redact any userinfo credentials (`user:pass@`) before logging a proxy URL.
fn redact_proxy_url(raw: &str) -> String {
    if !raw.contains("://") {
        return "<invalid-proxy>".to_string();
    }
    let redacted = crate::net::redact_url_for_log(raw);
    if let Some(pos) = redacted.find("://") {
        let after_scheme = &redacted[pos + 3..];
        let authority = after_scheme.split('/').next().unwrap_or(after_scheme);
        format!("{}{authority}", &redacted[..pos + 3])
    } else {
        redacted
    }
}

/// Accept only valid plain `http://` proxy URLs; log a redacted warning otherwise.
fn validate_proxy_source(source: &str, url: String) -> Option<String> {
    if parse_proxy_url(&url).is_ok() {
        Some(url)
    } else {
        tracing::warn!(
            "[proxy] ignoring unsupported/invalid proxy from {source}: {}",
            redact_proxy_url(&url)
        );
        None
    }
}

/// Env vars, either case (reqwest checks both too; this VM's egress
/// proxy, for example, is set in lowercase).
fn env_proxy() -> Option<String> {
    for k in ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"] {
        if let Ok(v) = std::env::var(k) {
            let v = v.trim().to_string();
            if !v.is_empty() {
                if let Some(valid) = validate_proxy_source(k, v) {
                    return Some(valid);
                }
            }
        }
    }
    None
}

fn parse_proxy_file_state_at(path: &std::path::Path) -> ProxyFileState {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return ProxyFileState::Absent,
        Err(e) => {
            tracing::warn!("[proxy] failed to read proxy.json: {e}");
            return ProxyFileState::Invalid;
        }
    };
    let Ok(v) = serde_json::from_str::<serde_json::Value>(&text) else {
        tracing::warn!("[proxy] invalid JSON in proxy.json");
        return ProxyFileState::Invalid;
    };
    let Some(raw) = v
        .get("url")
        .and_then(|u| u.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    else {
        tracing::warn!("[proxy] proxy.json missing valid url field");
        return ProxyFileState::Invalid;
    };
    match validate_proxy_source("proxy.json", raw) {
        Some(u) => ProxyFileState::Valid(u),
        None => ProxyFileState::Invalid,
    }
}

fn read_proxy_file_state() -> ProxyFileState {
    let path = crate::portable::data_dir().join("proxy.json");
    parse_proxy_file_state_at(&path)
}

/// The user-configured proxy from `./data/proxy.json`, if set.
pub fn read_proxy_file_pub() -> Option<String> {
    match read_proxy_file_state() {
        ProxyFileState::Valid(u) => Some(u),
        _ => None,
    }
}

/// Create the temp file for an atomic write. On Unix the file is created
/// with mode 0600 in the same open() call, so proxy credentials never exist
/// on disk with looser permissions — no create-then-chmod window.
use crate::portable::create_tmp_file;

/// Persist (or clear with `None`) the user-configured proxy atomically
/// (temp file in the same parent directory + rename into `proxy.json`).
pub fn write_proxy_file(url: Option<&str>) -> Result<(), String> {
    use std::io::Write as _;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    let path = crate::portable::data_dir().join("proxy.json");
    match url.map(|s| s.trim()).filter(|s| !s.is_empty()) {
        Some(u) => {
            let _ = parse_proxy_url(u)?;
            let parent = path
                .parent()
                .ok_or_else(|| "proxy.json 路径缺少父目录".to_string())?;
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("创建 proxy.json 目录失败：{e}"))?;
            let body = serde_json::json!({ "url": u });
            let payload = serde_json::to_string_pretty(&body)
                .map_err(|e| format!("序列化 proxy.json 失败：{e}"))?;
            let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
            let ns = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0);
            let tmp_path =
                parent.join(format!("proxy.json.tmp.{}.{seq}.{ns}", std::process::id()));
            let mut file = create_tmp_file(&tmp_path)
                .map_err(|e| format!("创建 proxy.json 临时文件失败：{e}"))?;
            if let Err(e) = file
                .write_all(payload.as_bytes())
                .and_then(|_| file.sync_all())
            {
                drop(file);
                let _ = std::fs::remove_file(&tmp_path);
                return Err(format!("写入 proxy.json 临时文件失败：{e}"));
            }
            drop(file);
            if let Err(e) = std::fs::rename(&tmp_path, &path) {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(format!("替换 proxy.json 失败：{e}"));
            }
            #[cfg(unix)]
            if let Ok(dir) = std::fs::File::open(parent) {
                let _ = dir.sync_all();
            }
        }
        None => match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("删除 proxy.json 失败：{e}")),
        },
    }
    Ok(())
}

/// Parsed HTTP proxy endpoint and optional Base64-encoded Basic auth token.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ProxyConfig {
    pub host: String,
    pub port: u16,
    pub basic_auth: Option<String>,
}

impl std::fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProxyConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("basic_auth", &self.basic_auth.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// Percent-decode a URL userinfo component into raw bytes (matching `url` / `reqwest`).
/// Invalid `%` sequences are preserved literally without panicking.
fn percent_decode_bytes(s: &str) -> Vec<u8> {
    fn hex_val(b: u8) -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

/// Parse an `http://[userinfo@]host[:port]` proxy URL (IPv4, hostname, or
/// bracketed IPv6 `[host]:port`). `https://` and `socks5://` proxies are
/// rejected: Clash-style local proxies are plain HTTP.
pub(crate) fn parse_proxy_url(raw: &str) -> Result<ProxyConfig, String> {
    use base64::Engine as _;

    let rest = raw
        .strip_prefix("http://")
        .ok_or_else(|| "代理地址须以 http:// 开头".to_string())?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let (basic_auth, hostport) = match authority.rsplit_once('@') {
        Some((userinfo, hp)) => {
            let auth = if userinfo.is_empty() {
                None
            } else {
                let raw_creds = zeroize::Zeroizing::new(match userinfo.split_once(':') {
                    Some((user, pass)) => {
                        let mut buf = percent_decode_bytes(user);
                        buf.push(b':');
                        buf.extend_from_slice(&percent_decode_bytes(pass));
                        buf
                    }
                    None => {
                        // RFC 7617 §2: Basic user-pass always carries a `:` separator.
                        let mut buf = percent_decode_bytes(userinfo);
                        buf.push(b':');
                        buf
                    }
                });
                Some(base64::engine::general_purpose::STANDARD.encode(raw_creds.as_slice()))
            };
            (auth, hp)
        }
        None => (None, authority),
    };
    let (host, port) = if let Some(after_bracket) = hostport.strip_prefix('[') {
        let (h, tail) = after_bracket
            .split_once(']')
            .ok_or_else(|| "代理地址 IPv6 格式无效".to_string())?;
        let p = if let Some(port_str) = tail.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| "代理地址端口须为数字".to_string())?
        } else if tail.is_empty() {
            8080
        } else {
            return Err("代理地址格式无效".to_string());
        };
        (h.to_string(), p)
    } else {
        match hostport.split_once(':') {
            Some((h, p)) => (
                h.to_string(),
                p.parse::<u16>()
                    .map_err(|_| "代理地址端口须为数字".to_string())?,
            ),
            None => (hostport.to_string(), 8080),
        }
    };
    if host.is_empty() {
        return Err("代理地址缺少主机名".to_string());
    }
    if port == 0 {
        return Err("代理地址端口须为 1–65535".to_string());
    }
    Ok(ProxyConfig {
        host,
        port,
        basic_auth,
    })
}

/// Parse a Windows `ProxyServer` registry value: `127.0.0.1:7897`, or a
/// per-protocol list like `ftp=127.0.0.1:21;http=127.0.0.1:7897;https=127.0.0.1:7897`.
/// Prefers `http=` / `https=` entries over other protocols (e.g. `ftp=`).
#[cfg_attr(not(windows), allow(dead_code))]
fn parse_proxy_server(server: &str) -> Option<String> {
    let entries: Vec<&str> = server
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if entries.is_empty() {
        return None;
    }
    let chosen = entries
        .iter()
        .find(|e| e.to_ascii_lowercase().starts_with("http="))
        .or_else(|| {
            entries
                .iter()
                .find(|e| e.to_ascii_lowercase().starts_with("https="))
        })
        .or_else(|| entries.first().filter(|e| !e.contains('=')))?;
    let addr = match chosen.split_once('=') {
        Some((_, v)) => v.trim(),
        None => *chosen,
    };
    if addr.is_empty() {
        return None;
    }
    let url = if addr.contains("://") {
        addr.to_string()
    } else {
        format!("http://{addr}")
    };
    validate_proxy_source("registry", url)
}

#[cfg(windows)]
fn registry_proxy() -> Option<String> {
    use winreg::enums::HKEY_CURRENT_USER;
    use winreg::RegKey;
    let key = RegKey::predef(HKEY_CURRENT_USER)
        .open_subkey("Software\\Microsoft\\Windows\\CurrentVersion\\Internet Settings")
        .ok()?;
    let enabled: u32 = key.get_value("ProxyEnable").ok()?;
    if enabled == 0 {
        return None;
    }
    let server: String = key.get_value("ProxyServer").ok()?;
    parse_proxy_server(&server)
}

#[cfg(not(windows))]
fn registry_proxy() -> Option<String> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_server_parses_plain_and_per_protocol_forms() {
        assert_eq!(
            parse_proxy_server("127.0.0.1:7897"),
            Some("http://127.0.0.1:7897".to_string())
        );
        assert_eq!(
            parse_proxy_server("http=127.0.0.1:7897;https=127.0.0.1:7897"),
            Some("http://127.0.0.1:7897".to_string())
        );
        assert_eq!(
            parse_proxy_server("ftp=127.0.0.1:2121;http=127.0.0.1:7897;https=127.0.0.1:7898"),
            Some("http://127.0.0.1:7897".to_string())
        );
        assert_eq!(
            parse_proxy_server("ftp=127.0.0.1:2121;https=127.0.0.1:7898"),
            Some("http://127.0.0.1:7898".to_string())
        );
        assert_eq!(parse_proxy_server(""), None);
        assert_eq!(
            parse_proxy_server("http://127.0.0.1:7897"),
            Some("http://127.0.0.1:7897".to_string())
        );
    }

    #[test]
    fn proxy_url_requires_http_scheme_and_port() {
        assert_eq!(
            parse_proxy_url("http://127.0.0.1:7897").unwrap(),
            ProxyConfig {
                host: "127.0.0.1".to_string(),
                port: 7897,
                basic_auth: None,
            }
        );
        assert_eq!(
            parse_proxy_url("http://127.0.0.1").unwrap(),
            ProxyConfig {
                host: "127.0.0.1".to_string(),
                port: 8080,
                basic_auth: None,
            }
        );
        assert_eq!(
            parse_proxy_url("http://[::1]:7897").unwrap(),
            ProxyConfig {
                host: "::1".to_string(),
                port: 7897,
                basic_auth: None,
            }
        );
        assert_eq!(
            parse_proxy_url("http://[::1]").unwrap(),
            ProxyConfig {
                host: "::1".to_string(),
                port: 8080,
                basic_auth: None,
            }
        );
        assert_eq!(
            parse_proxy_url("http://user:pass@127.0.0.1:7897").unwrap(),
            ProxyConfig {
                host: "127.0.0.1".to_string(),
                port: 7897,
                basic_auth: Some("dXNlcjpwYXNz".to_string()),
            }
        );
        assert!(parse_proxy_url("https://127.0.0.1:7897").is_err());
        assert!(parse_proxy_url("socks5://127.0.0.1:1080").is_err());
        assert!(parse_proxy_url("127.0.0.1:7897").is_err());
        assert!(parse_proxy_url("http://127.0.0.1:abc").is_err());
        assert!(parse_proxy_url("http://[]:7897").is_err());
        assert!(parse_proxy_url("http://[::1").is_err());
    }

    #[test]
    fn proxy_url_decodes_userinfo_normalizes_missing_colon_and_rejects_port_zero() {
        use base64::Engine as _;

        // Percent-encoded password (`p%40ss` -> `p@ss`) matches reqwest Basic auth.
        let cfg = parse_proxy_url("http://user:p%40ss@127.0.0.1:7897").expect("valid");
        assert_eq!(
            cfg.basic_auth,
            Some(base64::engine::general_purpose::STANDARD.encode("user:p@ss"))
        );

        // Percent-encoded user + password with `%3A` and `%25`.
        let cfg2 = parse_proxy_url("http://u%201:p%3Ass%25@127.0.0.1:7897").expect("valid");
        assert_eq!(
            cfg2.basic_auth,
            Some(base64::engine::general_purpose::STANDARD.encode("u 1:p:ss%"))
        );

        // Username without `:` normalizes to `"{decoded_user}:"` (RFC 7617 §2).
        let cfg_user_only = parse_proxy_url("http://alice@127.0.0.1:7897").expect("valid");
        assert_eq!(
            cfg_user_only.basic_auth,
            Some(base64::engine::general_purpose::STANDARD.encode("alice:"))
        );
        let cfg_enc_user_only = parse_proxy_url("http://a%40b@127.0.0.1:7897").expect("valid");
        assert_eq!(
            cfg_enc_user_only.basic_auth,
            Some(base64::engine::general_purpose::STANDARD.encode("a@b:"))
        );

        // Port 0 rejected for IPv4, hostname, and bracketed IPv6.
        assert!(parse_proxy_url("http://127.0.0.1:0").is_err());
        assert!(parse_proxy_url("http://localhost:0").is_err());
        assert!(parse_proxy_url("http://[::1]:0").is_err());
    }

    #[test]
    fn proxy_file_roundtrips_and_clears() {
        // Env vars are process-global: save, clear, restore.
        let saved: Vec<(String, Option<String>)> =
            ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"]
                .iter()
                .map(|k| (k.to_string(), std::env::var(k).ok()))
                .collect();
        for k in ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"] {
            std::env::remove_var(k);
        }
        write_proxy_file(Some("http://127.0.0.1:7897")).expect("write");
        assert_eq!(resolve_proxy(), Some("http://127.0.0.1:7897".to_string()));
        write_proxy_file(None).expect("clear");
        assert_eq!(resolve_proxy(), None);
        for (k, v) in saved {
            match v {
                Some(v) => std::env::set_var(&k, v),
                None => std::env::remove_var(&k),
            }
        }
    }

    #[test]
    fn resolve_proxy_helpers_reject_non_http_schemes() {
        // parse_proxy_server must reject explicit non-http:// schemes.
        assert_eq!(parse_proxy_server("https://127.0.0.1:7897"), None);
        assert_eq!(parse_proxy_server("socks5://127.0.0.1:1080"), None);
        assert_eq!(parse_proxy_server("http=https://127.0.0.1:7897"), None);
        assert_eq!(parse_proxy_server("socks=socks5://127.0.0.1:1080"), None);
        assert_eq!(parse_proxy_server("socks=127.0.0.1:1080"), None);
        assert_eq!(parse_proxy_server("ftp=127.0.0.1:2121"), None);
        assert_eq!(parse_proxy_server("ftp=127.0.0.1:2121;socks=127.0.0.1:1080"), None);

        // env_proxy must ignore https:// and socks5:// values.
        let saved: Vec<(String, Option<String>)> =
            ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"]
                .iter()
                .map(|k| (k.to_string(), std::env::var(k).ok()))
                .collect();
        for k in ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"] {
            std::env::remove_var(k);
        }
        std::env::set_var("HTTP_PROXY", "https://user:secret@127.0.0.1:7897");
        std::env::set_var("HTTPS_PROXY", "socks5://127.0.0.1:1080");
        assert_eq!(env_proxy(), None);

        // A subsequent valid http:// env var is still picked up.
        std::env::set_var("https_proxy", "http://127.0.0.1:7897");
        assert_eq!(env_proxy(), Some("http://127.0.0.1:7897".to_string()));

        for (k, v) in saved {
            match v {
                Some(v) => std::env::set_var(&k, v),
                None => std::env::remove_var(&k),
            }
        }

        // read_proxy_file must reject non-http:// URLs written directly to proxy.json.
        let path = crate::portable::data_dir().join("proxy.json");
        let prev = std::fs::read_to_string(&path).ok();
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        std::fs::write(&path, r#"{"url":"https://user:secret@127.0.0.1:7897"}"#)
            .expect("write https proxy.json");
        assert_eq!(read_proxy_file_pub(), None);
        std::fs::write(&path, r#"{"url":"socks5://127.0.0.1:1080"}"#)
            .expect("write socks5 proxy.json");
        assert_eq!(read_proxy_file_pub(), None);
        match prev {
            Some(old) => {
                let _ = std::fs::write(&path, old);
            }
            None => {
                let _ = std::fs::remove_file(&path);
            }
        }

        // redact_proxy_url strips credentials.
        assert_eq!(
            redact_proxy_url("https://user:secret@127.0.0.1:7897/path"),
            "https://127.0.0.1:7897"
        );
        assert_eq!(redact_proxy_url("not-a-url"), "<invalid-proxy>");
    }

    #[cfg(unix)]
    #[test]
    fn create_tmp_file_sets_0600_mode() {
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("deun-proxy-mode-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let tmp = dir.join("proxy.json.tmp.test");
        let file = create_tmp_file(&tmp).expect("create tmp file");
        drop(file);
        let mode = std::fs::metadata(&tmp)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(mode, 0o600, "proxy temp file must be created with mode 0600");
    }

    #[test]
    fn invalid_proxy_file_does_not_fallback_to_env_proxy() {
        // Pure temp-dir test: never mutates global HTTP_PROXY env vars or real ./data/proxy.json
        // so parallel WS/network tests never race with this test.
        let dir = std::env::temp_dir().join(format!("deun-proxy-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let path = dir.join("proxy.json");
        let env_p = Some("http://127.0.0.1:8888".to_string());

        // Absent file: falls back to env proxy.
        assert_eq!(parse_proxy_file_state_at(&path), ProxyFileState::Absent);
        assert_eq!(
            resolve_proxy_with(parse_proxy_file_state_at(&path), env_p.clone(), None),
            env_p
        );

        // Invalid socks5 proxy.json: fails closed (None), does NOT fall back to env proxy.
        std::fs::write(&path, r#"{"url":"socks5://127.0.0.1:1080"}"#)
            .expect("write socks5 proxy.json");
        let st_socks = parse_proxy_file_state_at(&path);
        assert_eq!(st_socks, ProxyFileState::Invalid);
        assert_eq!(resolve_proxy_with(st_socks, env_p.clone(), None), None);

        // Corrupt JSON proxy.json: fails closed (None), does NOT fall back to env proxy.
        std::fs::write(&path, "{not valid json").expect("write corrupt proxy.json");
        let st_corrupt = parse_proxy_file_state_at(&path);
        assert_eq!(st_corrupt, ProxyFileState::Invalid);
        assert_eq!(resolve_proxy_with(st_corrupt, env_p.clone(), None), None);

        // Valid proxy.json overrides env proxy.
        std::fs::write(&path, r#"{"url":"http://127.0.0.1:7897"}"#)
            .expect("write valid proxy.json");
        let st_valid = parse_proxy_file_state_at(&path);
        assert_eq!(st_valid, ProxyFileState::Valid("http://127.0.0.1:7897".to_string()));
        assert_eq!(
            resolve_proxy_with(st_valid, env_p, None),
            Some("http://127.0.0.1:7897".to_string())
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}


#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::parse_proxy_url;

    proptest! {
        #[test]
        fn p2_proxy_url_never_panics_and_enforces_http(raw in ".*") {
            let res = parse_proxy_url(&raw);
            if !raw.starts_with("http://") {
                prop_assert!(res.is_err());
            }
            if let Ok(cfg) = res {
                prop_assert!(!cfg.host.is_empty());
                prop_assert!(cfg.port > 0);
            }
        }

        #[test]
        fn p2_valid_http_proxy_url_roundtrips(
            a in 1u8..=254,
            b in 0u8..=255,
            c in 0u8..=255,
            d in 1u8..=254,
            port in 1u16..=65535
        ) {
            let url = format!("http://{a}.{b}.{c}.{d}:{port}");
            let cfg = parse_proxy_url(&url).expect("valid http proxy");
            prop_assert_eq!(cfg.host, format!("{a}.{b}.{c}.{d}"));
            prop_assert_eq!(cfg.port, port);
            prop_assert_eq!(cfg.basic_auth, None);
        }
    }
}
