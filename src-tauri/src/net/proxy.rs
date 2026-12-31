//! System network proxy resolution (no dialing — see `ws`).
//!
//! Automatically follows the OS network environment with zero manual configuration:
//! 1. `HTTP_PROXY` / `HTTPS_PROXY` environment variables;
//! 2. the Windows system proxy registry
//!    (`HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings`).
//! 3. When neither is active (direct connection or OS-level TUN mode), returns `None`
//!    so all REST and WS sockets follow the OS routing table transparently.
//!
//! reqwest's own default only reads env vars, so the Windows system proxy is
//! applied explicitly (REST in the shared HTTP client, WS in `ws::connect_ws`).
//! Only plain `http://` proxies are supported.

static CACHED_PROXY: std::sync::LazyLock<arc_swap::ArcSwapOption<String>> =
    std::sync::LazyLock::new(arc_swap::ArcSwapOption::empty);
static CACHE_INITIALIZED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
static CACHED_PROXY_OVERRIDE: std::sync::LazyLock<arc_swap::ArcSwapOption<String>> =
    std::sync::LazyLock::new(arc_swap::ArcSwapOption::empty);
static OVERRIDE_CACHE_INITIALIZED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
static WARNED_INVALID_PROXIES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashSet<(String, String)>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashSet::new()));

/// Effective OS proxy URL, if any (`None` = direct connection / OS TUN mode).
/// Reads environment variables and (on Windows) the HKCU Internet Settings registry.
pub fn resolve_proxy() -> Option<String> {
    env_proxy().or_else(registry_proxy)
}

/// Effective Windows `ProxyOverride` list (`None` on non-Windows or when inactive).
pub fn resolve_proxy_override() -> Option<String> {
    registry_proxy_override()
}

/// Commit a resolved (and debounced) OS proxy value into the lock-free process cache.
pub fn set_cached_proxy(proxy: Option<String>) {
    CACHED_PROXY.store(proxy.map(std::sync::Arc::new));
    CACHE_INITIALIZED.store(true, std::sync::atomic::Ordering::Release);
}

/// Commit a resolved Windows `ProxyOverride` list into the lock-free process cache.
pub fn set_cached_proxy_override(override_list: Option<String>) {
    CACHED_PROXY_OVERRIDE.store(override_list.map(std::sync::Arc::new));
    OVERRIDE_CACHE_INITIALIZED.store(true, std::sync::atomic::Ordering::Release);
}

/// Read the latest watcher-cached Windows `ProxyOverride` wait-free (no Win32
/// registry I/O on async Tokio workers). Lazily initializes on first call.
pub fn cached_proxy_override() -> Option<String> {
    if OVERRIDE_CACHE_INITIALIZED.load(std::sync::atomic::Ordering::Acquire) {
        CACHED_PROXY_OVERRIDE.load().as_deref().cloned()
    } else {
        let resolved = resolve_proxy_override();
        set_cached_proxy_override(resolved.clone());
        resolved
    }
}

/// Re-read the OS proxy setting (and Windows `ProxyOverride`) and update the lock-free caches.
pub fn refresh_cached_proxy() -> Option<String> {
    let resolved = resolve_proxy();
    set_cached_proxy(resolved.clone());
    set_cached_proxy_override(resolve_proxy_override());
    resolved
}

/// Read the latest watcher-cached OS proxy wait-free (no Win32 registry I/O on
/// async Tokio workers or the main UI thread). Lazily initializes on first call.
pub fn cached_proxy() -> Option<String> {
    if CACHE_INITIALIZED.load(std::sync::atomic::Ordering::Acquire) {
        CACHED_PROXY.load().as_deref().cloned()
    } else {
        refresh_cached_proxy()
    }
}

/// Format an optional OS proxy URL for user-facing system logs (credentials redacted).
pub fn format_os_proxy_label(proxy: Option<&str>) -> String {
    proxy
        .map(|u| format!("系统代理 {}", crate::net::redact_url_for_log(u)))
        .unwrap_or_else(|| "系统直连 / TUN".to_string())
}

/// Cooldown window (ms) during which a rapid reverse proxy toggle requires
/// two consecutive identical readings before re-triggering reconnects.
pub(crate) const FLAP_DEBOUNCE_WINDOW_MS: u64 = 10_000;

/// Committed change emitted by [`OsProxyWatcherState::observe_with_override`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OsProxyChange {
    pub proxy: Option<String>,
    pub proxy_override: Option<String>,
    pub proxy_changed: bool,
    pub override_changed: bool,
}

/// Pure, testable state machine for the 3s OS proxy watcher.
/// Normal switches fire immediately on the first tick; rapid flapping within
/// [`FLAP_DEBOUNCE_WINDOW_MS`] requires 2 consecutive identical samples.
#[derive(Debug, Clone)]
pub struct OsProxyWatcherState {
    last_applied: Option<String>,
    last_override: Option<String>,
    last_switch_ms: Option<u64>,
    pending_candidate: Option<(Option<String>, Option<String>)>,
}

impl OsProxyWatcherState {
    pub fn new(initial: Option<String>) -> Self {
        Self::new_with_override(initial, None)
    }

    pub fn new_with_override(initial: Option<String>, initial_override: Option<String>) -> Self {
        Self {
            last_applied: initial,
            last_override: initial_override,
            last_switch_ms: None,
            pending_candidate: None,
        }
    }

    /// Observe a newly polled OS proxy value at monotonic `now_ms`.
    /// Returns `Some(new_proxy)` when a reconnect should be triggered.
    pub fn observe(&mut self, current: Option<String>, now_ms: u64) -> Option<Option<String>> {
        let ov = self.last_override.clone();
        self.observe_with_override(current, ov, now_ms)
            .map(|change| change.proxy)
    }

    /// Observe both OS proxy URL and `ProxyOverride` under the same flap debounce window.
    /// Override-only changes while in direct mode (`current.is_none()`) sync silently without
    /// triggering unnecessary reconnects.
    pub fn observe_with_override(
        &mut self,
        current: Option<String>,
        current_override: Option<String>,
        now_ms: u64,
    ) -> Option<OsProxyChange> {
        let proxy_diff = current != self.last_applied;
        let effective_override_diff = current.is_some() && current_override != self.last_override;
        if !proxy_diff && !effective_override_diff {
            self.last_override = current_override;
            self.pending_candidate = None;
            return None;
        }
        let candidate = (current, current_override);
        let in_flap_window = self
            .last_switch_ms
            .is_some_and(|t| now_ms.saturating_sub(t) < FLAP_DEBOUNCE_WINDOW_MS);
        if in_flap_window {
            if self.pending_candidate.as_ref() == Some(&candidate) {
                self.pending_candidate = None;
            } else {
                self.pending_candidate = Some(candidate);
                return None;
            }
        } else {
            self.pending_candidate = None;
        }
        let (new_proxy, new_override) = candidate;
        let override_changed = new_override != self.last_override;
        self.last_applied = new_proxy.clone();
        self.last_override = new_override.clone();
        self.last_switch_ms = Some(now_ms);
        Some(OsProxyChange {
            proxy: new_proxy,
            proxy_override: new_override,
            proxy_changed: proxy_diff,
            override_changed,
        })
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

/// Accept only valid plain `http://` proxy URLs; log a deduplicated redacted warning otherwise.
fn validate_proxy_source(source: &str, url: String) -> Option<String> {
    if parse_proxy_url(&url).is_ok() {
        let mut warned = WARNED_INVALID_PROXIES
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        warned.retain(|(src, _)| src != source);
        Some(url)
    } else {
        let redacted = redact_proxy_url(&url);
        let key = (source.to_string(), redacted.clone());
        let should_warn = {
            let mut warned = WARNED_INVALID_PROXIES
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if warned.len() >= 32 && !warned.contains(&key) {
                warned.clear();
            }
            warned.insert(key)
        };
        if should_warn {
            tracing::warn!("[proxy] ignoring unsupported/invalid proxy from {source}: {redacted}");
        }
        None
    }
}

/// Convert Windows IPv4 prefix wildcards (`127.*`, `10.*`, `192.168.*`, `192.168.1.*`)
/// into standard CIDR notation (`127.0.0.0/8`, `10.0.0.0/8`, `192.168.0.0/16`, `192.168.1.0/24`)
/// so both `reqwest::NoProxy` and our WS matcher interpret them identically.
fn windows_ipv4_wildcard_to_cidr(token: &str) -> Option<String> {
    let prefix = token.strip_suffix(".*")?;
    let octets: Vec<u8> = prefix
        .split('.')
        .map(|s| s.parse::<u8>().ok())
        .collect::<Option<Vec<_>>>()?;
    match octets.as_slice() {
        [a] => Some(format!("{a}.0.0.0/8")),
        [a, b] => Some(format!("{a}.{b}.0.0/16")),
        [a, b, c] => Some(format!("{a}.{b}.{c}.0/24")),
        _ => None,
    }
}

/// Convert Windows `ProxyOverride` (`;`-separated, may contain `<local>`, `*.domain`,
/// `127.*`) into a normalized comma-separated `NO_PROXY` string.
pub fn parse_windows_proxy_override(raw: &str) -> Option<String> {
    let mut entries: Vec<String> = Vec::new();
    for part in raw.split([';', ',']) {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        if p.eq_ignore_ascii_case("<local>") {
            for local in ["<local>", "localhost", "127.0.0.1", "::1"] {
                if !entries.iter().any(|e| e == local) {
                    entries.push(local.to_string());
                }
            }
        } else if let Some(rest) = p.strip_prefix("*.") {
            if !rest.is_empty() {
                entries.push(format!(".{rest}"));
            }
        } else if let Some(cidr) = windows_ipv4_wildcard_to_cidr(p) {
            if !entries.iter().any(|e| e == &cidr) {
                entries.push(cidr);
            }
        } else {
            entries.push(p.to_string());
        }
    }
    if entries.is_empty() {
        None
    } else {
        Some(entries.join(","))
    }
}

/// Combined `NO_PROXY` list from environment variables (`NO_PROXY` / `no_proxy`)
/// plus the lock-free cached Windows `ProxyOverride` registry rules when active.
pub fn effective_no_proxy_list() -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    for k in ["NO_PROXY", "no_proxy"] {
        if let Ok(v) = std::env::var(k) {
            let v = v.trim();
            if !v.is_empty() {
                parts.push(v.to_string());
            }
        }
    }
    if let Some(win_override) = cached_proxy_override() {
        parts.push(win_override);
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(","))
    }
}

/// `NO_PROXY` list sanitized for `reqwest::NoProxy::from_string` (strips literal
/// `<local>` tokens which `reqwest` treats as a literal domain name; loopback
/// entries `localhost,127.0.0.1,::1` expanded by `parse_windows_proxy_override`
/// are preserved).
pub fn effective_no_proxy_list_for_reqwest() -> Option<String> {
    let raw = effective_no_proxy_list()?;
    let filtered: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("<local>"))
        .collect();
    if filtered.is_empty() {
        None
    } else {
        Some(filtered.join(","))
    }
}

fn host_matches_cidr(norm_host: &str, cidr: &str) -> bool {
    let Some((net_str, prefix_str)) = cidr.split_once('/') else {
        return false;
    };
    let Ok(prefix_len) = prefix_str.parse::<u32>() else {
        return false;
    };
    let Ok(host_ip) = norm_host.parse::<std::net::IpAddr>() else {
        return false;
    };
    let Ok(net_ip) = net_str
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<std::net::IpAddr>()
    else {
        return false;
    };
    match (host_ip, net_ip) {
        (std::net::IpAddr::V4(h), std::net::IpAddr::V4(n)) if prefix_len <= 32 => {
            let mask = if prefix_len == 0 {
                0u32
            } else {
                !0u32 << (32 - prefix_len)
            };
            (u32::from(h) & mask) == (u32::from(n) & mask)
        }
        (std::net::IpAddr::V6(h), std::net::IpAddr::V6(n)) if prefix_len <= 128 => {
            let mask = if prefix_len == 0 {
                0u128
            } else {
                !0u128 << (128 - prefix_len)
            };
            (u128::from(h) & mask) == (u128::from(n) & mask)
        }
        _ => false,
    }
}

/// Match a target `(host, port)` against a comma-separated `NO_PROXY` list.
/// Supports `*`, `<local>`, exact hostnames/IPs, IPv4/IPv6 CIDR blocks, optional
/// `:port` qualifiers (ignoring malformed port entries instead of bypassing all
/// ports), prefix wildcards like `127.*`, and domain suffixes (`.example.com` or `example.com`).
pub fn host_matches_no_proxy(host: &str, port: Option<u16>, no_proxy_list: &str) -> bool {
    let norm_host = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if norm_host.is_empty() {
        return false;
    }
    for raw_entry in no_proxy_list.split(',') {
        let entry = raw_entry.trim();
        if entry.is_empty() {
            continue;
        }
        if entry == "*" {
            return true;
        }
        if entry.eq_ignore_ascii_case("<local>") {
            if !norm_host.contains('.') && !norm_host.contains(':') {
                return true;
            }
            if norm_host == "localhost" || norm_host == "127.0.0.1" || norm_host == "::1" {
                return true;
            }
            continue;
        }
        let (host_only, entry_port): (&str, Option<u16>) = if let Some(rest) = entry.strip_prefix('[') {
            if let Some((h, after_bracket)) = rest.split_once(']') {
                if after_bracket.is_empty() {
                    (h, None)
                } else if after_bracket.starts_with('/') {
                    (entry, None)
                } else if let Some(p_str) = after_bracket.strip_prefix(':') {
                    match p_str.parse::<u16>().ok().filter(|&p| p > 0) {
                        Some(p) => (h, Some(p)),
                        None => continue,
                    }
                } else {
                    continue;
                }
            } else {
                continue;
            }
        } else if entry.matches(':').count() == 1 {
            let Some((h, p_str)) = entry.split_once(':') else {
                continue;
            };
            match p_str.parse::<u16>().ok().filter(|&p| p > 0) {
                Some(p) => (h, Some(p)),
                None => continue,
            }
        } else {
            (entry, None)
        };
        if let Some(ep) = entry_port {
            if port != Some(ep) {
                continue;
            }
        }
        if host_only.contains('/') {
            if host_matches_cidr(&norm_host, host_only) {
                return true;
            }
            continue;
        }
        let norm_entry = host_only
            .trim_start_matches('*')
            .trim_end_matches('.')
            .to_ascii_lowercase();
        let raw_lower = host_only.to_ascii_lowercase();
        if let Some(prefix) = raw_lower.strip_suffix('*') {
            if !prefix.is_empty() && norm_host.starts_with(prefix) {
                return true;
            }
            continue;
        }
        if norm_entry.is_empty() {
            continue;
        }
        if let Some(suffix) = norm_entry.strip_prefix('.') {
            if norm_host == suffix || norm_host.ends_with(&norm_entry) {
                return true;
            }
        } else if norm_host == norm_entry || norm_host.ends_with(&format!(".{norm_entry}")) {
            return true;
        }
    }
    false
}

/// Returns `true` when `NO_PROXY` / `no_proxy` or Windows `ProxyOverride`
/// instructs bypassing the proxy for `(host, port)`.
pub fn should_bypass_proxy(host: &str, port: Option<u16>) -> bool {
    if let Some(list) = effective_no_proxy_list() {
        return host_matches_no_proxy(host, port, &list);
    }
    false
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

/// Parsed HTTP proxy endpoint and optional Base64-encoded Basic auth token.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct ProxyConfig {
    pub host: String,
    pub port: u16,
    pub basic_auth: Option<zeroize::Zeroizing<String>>,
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
        .get(..7)
        .filter(|s| s.eq_ignore_ascii_case("http://"))
        .map(|_| &raw[7..])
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
                Some(zeroize::Zeroizing::new(
                    base64::engine::general_purpose::STANDARD.encode(raw_creds.as_slice()),
                ))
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
    if host.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return Err("代理地址主机名包含非法字符".to_string());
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
    let url = if addr
        .get(..7)
        .is_some_and(|s| s.eq_ignore_ascii_case("http://"))
    {
        format!("http://{}", &addr[7..])
    } else if addr.contains("://") {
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

#[cfg(windows)]
fn registry_proxy_override() -> Option<String> {
    use winreg::enums::HKEY_CURRENT_USER;
    use winreg::RegKey;
    let key = RegKey::predef(HKEY_CURRENT_USER)
        .open_subkey("Software\\Microsoft\\Windows\\CurrentVersion\\Internet Settings")
        .ok()?;
    let enabled: u32 = key.get_value("ProxyEnable").ok()?;
    if enabled == 0 {
        return None;
    }
    let raw: String = key.get_value("ProxyOverride").ok()?;
    parse_windows_proxy_override(&raw)
}

#[cfg(not(windows))]
fn registry_proxy() -> Option<String> {
    None
}

#[cfg(not(windows))]
fn registry_proxy_override() -> Option<String> {
    None
}

#[cfg(test)]
pub(crate) static PROXY_ENV_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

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
                basic_auth: Some(zeroize::Zeroizing::new("dXNlcjpwYXNz".to_string())),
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
            cfg.basic_auth.as_deref().map(String::as_str),
            Some(base64::engine::general_purpose::STANDARD.encode("user:p@ss").as_str())
        );

        // Percent-encoded user + password with `%3A` and `%25`.
        let cfg2 = parse_proxy_url("http://u%201:p%3Ass%25@127.0.0.1:7897").expect("valid");
        assert_eq!(
            cfg2.basic_auth.as_deref().map(String::as_str),
            Some(base64::engine::general_purpose::STANDARD.encode("u 1:p:ss%").as_str())
        );

        // Username without `:` normalizes to `"{decoded_user}:"` (RFC 7617 §2).
        let cfg_user_only = parse_proxy_url("http://alice@127.0.0.1:7897").expect("valid");
        assert_eq!(
            cfg_user_only.basic_auth.as_deref().map(String::as_str),
            Some(base64::engine::general_purpose::STANDARD.encode("alice:").as_str())
        );
        let cfg_enc_user_only = parse_proxy_url("http://a%40b@127.0.0.1:7897").expect("valid");
        assert_eq!(
            cfg_enc_user_only.basic_auth.as_deref().map(String::as_str),
            Some(base64::engine::general_purpose::STANDARD.encode("a@b:").as_str())
        );

        // Port 0 and whitespace/control characters in host are rejected.
        assert!(parse_proxy_url("http://127.0.0.1:0").is_err());
        assert!(parse_proxy_url("http://localhost:0").is_err());
        assert!(parse_proxy_url("http://[::1]:0").is_err());
        assert!(parse_proxy_url("http://127.0.0.1 bad:7897").is_err());
        assert!(parse_proxy_url("http://127.0.0.1\r\n:7897").is_err());
        assert!(parse_proxy_url("http://127.0.0.1\t:7897").is_err());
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
        let _env_guard = PROXY_ENV_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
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
        let dir = std::env::temp_dir().join(format!("deun-tmp-mode-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let tmp = dir.join("atomic.tmp.test");
        let file = crate::portable::create_tmp_file(&tmp).expect("create tmp file");
        drop(file);
        let mode = std::fs::metadata(&tmp)
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(mode, 0o600, "temp file must be created with mode 0600");
    }

    #[test]
    fn parse_proxy_url_accepts_uppercase_http_scheme() {
        let cfg = parse_proxy_url("HTTP://127.0.0.1:7897").expect("uppercase HTTP://");
        assert_eq!(cfg.host, "127.0.0.1");
        assert_eq!(cfg.port, 7897);

        let cfg2 = parse_proxy_url("Http://user:pass@127.0.0.1:7897").expect("mixed-case Http://");
        assert_eq!(cfg2.host, "127.0.0.1");
        assert_eq!(cfg2.port, 7897);
        assert!(cfg2.basic_auth.is_some());

        assert_eq!(
            parse_proxy_server("HTTP://127.0.0.1:7897"),
            Some("http://127.0.0.1:7897".to_string())
        );
        assert_eq!(
            parse_proxy_server("http=HTTP://127.0.0.1:7897"),
            Some("http://127.0.0.1:7897".to_string())
        );
    }

    #[test]
    fn os_proxy_watcher_state_transitions_and_debounces_rapid_flap() {
        let p_a = Some("http://127.0.0.1:7897".to_string());
        let p_b = Some("http://127.0.0.1:10809".to_string());
        let mut w = OsProxyWatcherState::new(None);

        // Unchanged reading is a no-op.
        assert_eq!(w.observe(None, 1_000), None);

        // First transition None -> Some(a) fires immediately.
        assert_eq!(w.observe(p_a.clone(), 4_000), Some(p_a.clone()));

        // Rapid reverse flip within 10s requires 2 consecutive identical readings.
        assert_eq!(w.observe(None, 7_000), None);
        // Transient bounce back to p_a cancels pending flap.
        assert_eq!(w.observe(p_a.clone(), 10_000), None);

        // Two consecutive identical readings within 10s commit the change.
        assert_eq!(w.observe(None, 11_000), None);
        assert_eq!(w.observe(None, 13_000), Some(None));

        // After > 10s since last change, Some(a) -> Some(b) fires immediately.
        assert_eq!(w.observe(p_a.clone(), 30_000), Some(p_a.clone()));
        assert_eq!(w.observe(p_b.clone(), 45_000), Some(p_b.clone()));
    }

    #[test]
    fn format_os_proxy_label_redacts_credentials_and_handles_none() {
        assert_eq!(format_os_proxy_label(None), "系统直连 / TUN");
        assert_eq!(
            format_os_proxy_label(Some("http://user:secret@127.0.0.1:7897")),
            "系统代理 http://127.0.0.1:7897"
        );
    }

    #[test]
    fn cached_proxy_tracks_refresh() {
        let refreshed = refresh_cached_proxy();
        assert_eq!(cached_proxy(), refreshed);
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
            if !raw.get(..7).is_some_and(|s| s.eq_ignore_ascii_case("http://")) {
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
