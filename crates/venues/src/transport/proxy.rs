//! Local & standalone HTTP proxy resolution (no dialing — see `transport::ws`).
//!
//! Resolution order (first hit wins):
//! 1. Custom proxy file (`proxy.json` with `{"url": "http://127.0.0.1:7897"}`
//!    or `{"url": "http://user:pass@host:port"}`), set from the System page;
//! 2. `HTTP_PROXY` / `HTTPS_PROXY` environment variables;
//! 3. Windows system proxy registry (`HKCU\...\Internet Settings`, e.g. Clash Verge).

use std::path::PathBuf;
use std::sync::RwLock;

use base64::Engine as _;

static PROXY_CONFIG_PATH: RwLock<Option<PathBuf>> = RwLock::new(None);

/// Configure where `proxy.json` is stored (called once at app startup).
/// Defaults to `./data/proxy.json` when unset.
pub fn set_proxy_config_path(path: PathBuf) {
    let mut guard = PROXY_CONFIG_PATH
        .write()
        .unwrap_or_else(|e| e.into_inner());
    *guard = Some(path);
}

fn proxy_config_path() -> PathBuf {
    if let Ok(guard) = PROXY_CONFIG_PATH.read()
        && let Some(p) = guard.as_ref()
    {
        return p.clone();
    }
    PathBuf::from("data").join("proxy.json")
}

/// Parsed HTTP proxy endpoint, supporting optional `user:pass@` Basic auth
/// and bracketed IPv6 hosts (`http://[::1]:7897`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedProxy {
    pub host: String,
    pub port: u16,
    /// Pre-encoded Base64 `user:pass` payload for `Proxy-Authorization: Basic`.
    pub basic_auth_b64: Option<String>,
}

/// Effective proxy URL, if any.
pub fn resolve_proxy() -> Option<String> {
    read_proxy_file().or_else(env_proxy).or_else(registry_proxy)
}

fn env_proxy() -> Option<String> {
    for k in ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"] {
        if let Ok(v) = std::env::var(k) {
            let v = v.trim().to_string();
            if !v.is_empty() {
                return Some(v);
            }
        }
    }
    None
}

/// Read the user-configured proxy from `proxy.json`, if present.
pub fn read_proxy_file() -> Option<String> {
    let text = std::fs::read_to_string(proxy_config_path()).ok()?;
    let v: serde_json::Value = serde_json::from_str(&text).ok()?;
    v.get("url")
        .and_then(|u| u.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// Persist (or clear with `None`) the user-configured proxy URL.
pub fn write_proxy_file(url: Option<&str>) -> Result<(), String> {
    let path = proxy_config_path();
    match url.map(str::trim).filter(|s| !s.is_empty()) {
        Some(u) => {
            let _ = parse_proxy_url(u)?;
            if let Some(parent) = path.parent() {
                let _ = std::fs::create_dir_all(parent);
            }
            let body = serde_json::json!({ "url": u });
            std::fs::write(
                &path,
                serde_json::to_string_pretty(&body).unwrap_or_default(),
            )
            .map_err(|e| format!("写入 proxy.json 失败：{e}"))?;
        }
        None => {
            let _ = std::fs::remove_file(&path);
        }
    }
    Ok(())
}

/// Strip embedded `user:pass@` credentials from a proxy URL before logging.
pub fn redact_proxy_url(raw: &str) -> String {
    let Some(rest) = raw.strip_prefix("http://") else {
        return raw.to_string();
    };
    let authority = rest.split(['/', '?']).next().unwrap_or(rest);
    if let Some((_, hostport)) = authority.rsplit_once('@') {
        format!("http://***@{hostport}")
    } else {
        raw.to_string()
    }
}

/// Parse an `http://[user:pass@]host:port` proxy URL.
/// Rejects `https://` or unsupported schemes cleanly with Chinese errors.
pub fn parse_proxy_url(raw: &str) -> Result<ParsedProxy, String> {
    let rest = raw
        .trim()
        .strip_prefix("http://")
        .ok_or_else(|| "代理地址须以 http:// 开头".to_string())?;
    let authority = rest.split(['/', '?']).next().unwrap_or("");
    let (auth, hostport) = match authority.rsplit_once('@') {
        Some((creds, hp)) => {
            if creds.is_empty() {
                return Err("代理认证信息不能为空".to_string());
            }
            let encoded = base64::engine::general_purpose::STANDARD.encode(creds.as_bytes());
            (Some(encoded), hp)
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
        match hostport.rsplit_once(':') {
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

    Ok(ParsedProxy {
        host,
        port,
        basic_auth_b64: auth,
    })
}

/// Parse a Windows `ProxyServer` registry value (`127.0.0.1:7897` or
/// `http=127.0.0.1:7897;https=127.0.0.1:7897`).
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
        .unwrap_or(&entries[0]);
    let addr = match chosen.split_once('=') {
        Some((_, v)) => v.trim(),
        None => *chosen,
    };
    if addr.is_empty() {
        return None;
    }
    Some(if addr.contains("://") {
        addr.to_string()
    } else {
        format!("http://{addr}")
    })
}

#[cfg(windows)]
fn registry_proxy() -> Option<String> {
    use winreg::RegKey;
    use winreg::enums::HKEY_CURRENT_USER;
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
    fn parse_proxy_supports_plain_auth_and_ipv6() {
        let p1 = parse_proxy_url("http://127.0.0.1:7897").unwrap();
        assert_eq!(p1.host, "127.0.0.1");
        assert_eq!(p1.port, 7897);
        assert_eq!(p1.basic_auth_b64, None);

        let p2 = parse_proxy_url("http://alice:s3cr3t@1.2.3.4:8080").unwrap();
        assert_eq!(p2.host, "1.2.3.4");
        assert_eq!(p2.port, 8080);
        assert!(p2.basic_auth_b64.is_some());

        let p3 = parse_proxy_url("http://[::1]:7897").unwrap();
        assert_eq!(p3.host, "::1");
        assert_eq!(p3.port, 7897);

        assert!(parse_proxy_url("https://127.0.0.1:7897").is_err());
        assert!(parse_proxy_url("127.0.0.1:7897").is_err());
        assert!(parse_proxy_url("http://127.0.0.1:abc").is_err());
    }

    #[test]
    fn redact_proxy_hides_credentials() {
        assert_eq!(
            redact_proxy_url("http://alice:secret@1.2.3.4:8080"),
            "http://***@1.2.3.4:8080"
        );
        assert_eq!(
            redact_proxy_url("http://127.0.0.1:7897"),
            "http://127.0.0.1:7897"
        );
    }

    #[test]
    fn proxy_server_parses_windows_formats() {
        assert_eq!(
            parse_proxy_server("127.0.0.1:7897"),
            Some("http://127.0.0.1:7897".to_string())
        );
        assert_eq!(
            parse_proxy_server("ftp=127.0.0.1:21;http=127.0.0.1:7897;https=127.0.0.1:7898"),
            Some("http://127.0.0.1:7897".to_string())
        );
        assert_eq!(parse_proxy_server(""), None);
    }
}
