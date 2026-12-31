//! Unified network transport: proxy resolution, the shared HTTP client,
//! and the one WebSocket dial (direct + HTTP CONNECT proxy).
//!
//! Everything that touches the network goes through here, so a proxy or
//! TLS fix lands once instead of once per adapter.
//!
//! Two rules live here and nowhere else:
//! - Read-only requests (`read_json`) retry ONCE on a stale pooled
//!   connection (`SendRequest` / `UnexpectedEof`). Writes (orders,
//!   cancels) must NEVER use it — a retried write can double-execute.
//! - Error text for the console never carries URL query parameters:
//!   `http_error` formats with `Display` (no URL) and `redact_url_query`
//!   cuts `?...` off any URL that slips into a message, so a signature
//!   can never be printed into a log line.

use std::error::Error as _;

pub mod proxy;
pub mod ws;

/// The one shared HTTP client for the whole process: a single connection
/// pool for every adapter and the market catalog. Creating a client per
/// request — or one per adapter — spawns a pool per client and exhausts
/// connections under concurrency, which surfaces as spurious `TimedOut`
/// errors. `reqwest::Client` is cheap to clone: clones share the pool.
/// 20s timeout covers the slowest endpoint (Lighter can be slow); the
/// timeout only bounds the worst case, it does not slow fast requests.
/// One global `ring` rustls `CryptoProvider`, initialized once for both
/// HTTP (`reqwest`) and WebSocket (`tokio-rustls`) clients.
static CRYPTO_PROVIDER: std::sync::OnceLock<std::sync::Arc<rustls::crypto::CryptoProvider>> =
    std::sync::OnceLock::new();

#[allow(deprecated)]
pub fn crypto_provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    CRYPTO_PROVIDER
        .get_or_init(|| std::sync::Arc::new(rustls::crypto::ring::default_provider()))
        .clone()
}

/// Install `ring` as the process-wide rustls `CryptoProvider` (idempotent).
pub fn install_crypto_provider() {
    let _ = (*crypto_provider()).clone().install_default();
}

static SHARED_CLIENT: std::sync::RwLock<Option<reqwest::Client>> = std::sync::RwLock::new(None);

pub fn shared_http_client() -> reqwest::Client {
    {
        let guard = crate::core::util::read_recover(&SHARED_CLIENT);
        if let Some(client) = guard.as_ref() {
            return client.clone();
        }
    }
    let mut guard = crate::core::util::write_recover(&SHARED_CLIENT);
    if let Some(client) = guard.as_ref() {
        return client.clone();
    }
    let client = build_shared_client();
    *guard = Some(client.clone());
    client
}

/// Drop the cached HTTP client so the next `shared_http_client()` call
/// rebuilds it with the updated proxy configuration.
pub fn reset_http_client() {
    let mut guard = crate::core::util::write_recover(&SHARED_CLIENT);
    *guard = None;
}

/// Apply the `http://`-only proxy policy to a `reqwest::ClientBuilder`.
/// Returns `(builder, used_proxy)`. When `resolved` is `None` or invalid,
/// `.no_proxy()` is called explicitly so `reqwest` never silently picks up
/// rejected `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` environment variables.
fn apply_proxy_policy(
    b: reqwest::ClientBuilder,
    resolved: Option<&str>,
) -> (reqwest::ClientBuilder, bool) {
    if let Some(url) = resolved {
        if let Err(reason) = proxy::parse_proxy_url(url) {
            let safe_url = redact_url_for_log(url);
            tracing::warn!("[proxy] rejecting unsupported/invalid proxy url {safe_url}: {reason}");
            return (b.no_proxy(), false);
        }
        match reqwest::Proxy::all(url) {
            Ok(p) => {
                let no_proxy = proxy::effective_no_proxy_list_for_reqwest()
                    .and_then(|list| reqwest::NoProxy::from_string(&list))
                    .or_else(reqwest::NoProxy::from_env);
                return (b.proxy(p.no_proxy(no_proxy)), true);
            }
            Err(e) => {
                let safe_url = redact_url_for_log(url);
                tracing::warn!("[proxy] ignoring invalid proxy url {safe_url}: {e}");
            }
        }
    }
    (b.no_proxy(), false)
}

fn build_shared_client() -> reqwest::Client {
    install_crypto_provider();
    let b = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(8))
        .timeout(std::time::Duration::from_secs(20))
        .tcp_nodelay(true)
        .tcp_keepalive(std::time::Duration::from_secs(20))
        .http2_keep_alive_interval(std::time::Duration::from_secs(10))
        .http2_keep_alive_while_idle(true)
        .pool_idle_timeout(std::time::Duration::from_secs(75))
        .user_agent("DeUn/0.1.0");
    let resolved_proxy = proxy::cached_proxy();
    let (b, used_proxy) = apply_proxy_policy(b, resolved_proxy.as_deref());
    b.build().unwrap_or_else(|e| {
        if used_proxy {
            tracing::error!(
                "[http] failed to build proxied shared client: {e}; retrying minimal http1 proxied client (fail-closed, never bypassing proxy)"
            );
            let (fallback, _) = apply_proxy_policy(
                reqwest::Client::builder()
                    .connect_timeout(std::time::Duration::from_secs(8))
                    .timeout(std::time::Duration::from_secs(20))
                    .http1_only(),
                resolved_proxy.as_deref(),
            );
            return fallback.build().unwrap_or_else(|e2| {
                tracing::error!(
                    "[http] minimal proxied client failed (fail-closed): {e2}"
                );
                std::process::abort()
            });
        }
        tracing::error!(
            "[http] failed to build shared client: {e}; retrying minimal no_proxy client"
        );
        reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(8))
            .timeout(std::time::Duration::from_secs(20))
            .no_proxy()
            .build()
            .unwrap_or_else(|e2| {
                tracing::error!(
                    "[http] minimal no_proxy client failed: {e2}; retrying bare http1 no_proxy client"
                );
                reqwest::Client::builder()
                    .connect_timeout(std::time::Duration::from_secs(8))
                    .timeout(std::time::Duration::from_secs(20))
                    .no_proxy()
                    .http1_only()
                    .build()
                    .unwrap_or_else(|e3| {
                        tracing::error!("[http] all no_proxy client builds failed: {e3}");
                        std::process::abort()
                    })
            })
    })
}

/// Strip query/fragment (`?...`, `#...`) and `userinfo@` from the portion
/// of a URL following `://`, returning `(clean_authority, path)`.
fn looks_like_unencoded_userinfo(segment: &str) -> bool {
    if segment.starts_with('[') {
        return false;
    }
    let Some((_, right)) = segment.split_once(':') else {
        return false;
    };
    right.is_empty() || !right.bytes().all(|b| b.is_ascii_digit())
}

fn looks_like_host(segment: &str) -> bool {
    !segment.is_empty()
        && (segment.contains('.')
            || segment.contains(':')
            || segment.starts_with('[')
            || segment.eq_ignore_ascii_case("localhost"))
}

fn looks_like_fqdn_or_ip(segment: &str) -> bool {
    if segment.is_empty() {
        return false;
    }
    if segment.starts_with('[') {
        return true;
    }
    let host = match segment.rsplit_once(':') {
        Some((h, p)) if !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) => h,
        _ => segment,
    };
    host.contains('.') || host.eq_ignore_ascii_case("localhost")
}

fn redact_url_after_scheme(after_scheme: &str) -> (&str, &str) {
    let without_qf = after_scheme.split(['?', '#']).next().unwrap_or(after_scheme);
    let (authority, path) = match without_qf.find('/') {
        Some(idx) => (&without_qf[..idx], &without_qf[idx..]),
        None => (without_qf, ""),
    };
    if let Some(at) = authority.rfind('@') {
        return (&authority[at + 1..], path);
    }
    if let Some(at) = without_qf.rfind('@') {
        let after_at = &without_qf[at + 1..];
        let (candidate_host, candidate_path) = match after_at.find('/') {
            Some(idx) => (&after_at[..idx], &after_at[idx..]),
            None => (after_at, ""),
        };
        if looks_like_unencoded_userinfo(authority)
            || (!looks_like_fqdn_or_ip(authority) && looks_like_host(candidate_host))
        {
            return (candidate_host, candidate_path);
        }
    } else if looks_like_unencoded_userinfo(authority) {
        if let Some(at) = after_scheme.find('@') {
            let after_at = &after_scheme[at + 1..];
            let host_and_path = after_at.split(['?', '#']).next().unwrap_or(after_at);
            return match host_and_path.find('/') {
                Some(idx) => (&host_and_path[..idx], &host_and_path[idx..]),
                None => (host_and_path, ""),
            };
        }
    }
    (authority, path)
}

/// Redact credentials (`userinfo@`) and query/fragment (`?...`, `#...`) from
/// a single URL before writing it to logs or error messages.
pub fn redact_url_for_log(url: &str) -> String {
    let (prefix, rest) = match url.find("://") {
        Some(idx) => (&url[..idx + 3], &url[idx + 3..]),
        None => ("", url),
    };
    let (clean_authority, path) = redact_url_after_scheme(rest);
    format!("{prefix}{clean_authority}{path}")
}

/// Redact credentials (`userinfo@`), query strings (`?...`), and fragments
/// (`#...`) from every URL inside `text`: `https://u:p@h/p?a=b#f` becomes
/// `https://h/p`. Only substrings following `://` are touched, so plain `?`,
/// `#`, or `@` in prose are left alone. Applied to every console log line
/// (see `EventBus::log`) and to HTTP error text, so signed request parameters
/// or proxy credentials can never reach a log.
pub fn redact_url_query(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    loop {
        let Some(scheme) = rest.find("://") else {
            out.push_str(rest);
            break;
        };
        let url_start = scheme + 3;
        let tail = &rest[url_start..];
        let mut in_brackets = false;
        let mut url_end = tail.len();
        for (idx, c) in tail.char_indices() {
            match c {
                '[' => in_brackets = true,
                ']' => {
                    if in_brackets {
                        in_brackets = false;
                    } else {
                        url_end = idx;
                        break;
                    }
                }
                _ if c.is_whitespace() || c == '"' || c == '\'' || c == ')' || c == '>' => {
                    url_end = idx;
                    break;
                }
                _ => {}
            }
        }
        let url = &tail[..url_end];
        let (clean_authority, path) = redact_url_after_scheme(url);
        out.push_str(&rest[..url_start]);
        out.push_str(clean_authority);
        out.push_str(path);
        rest = &tail[url_end..];
    }
    out
}

/// One-line error text for a failed HTTP request, safe for the console:
/// `Display` (which, unlike `Debug`, never prints the request URL) with
/// any URL query stripped as a second layer.
pub fn http_error(e: &reqwest::Error) -> String {
    redact_url_query(&e.to_string())
}

/// True when the failure looks like a stale pooled connection that a
/// single retry may fix: the request never left (`is_request`, e.g.
/// `SendRequest`) or an I/O `UnexpectedEof` anywhere in the error's
/// source chain (a proxy-killed idle connection mid-send). Anything
/// else (timeout, status, DNS, TLS) is not retried.
pub fn is_retryable_http_error(e: &reqwest::Error) -> bool {
    if e.is_timeout() || e.is_connect() || e.is_status() || e.is_decode() || e.is_builder() {
        return false;
    }
    if e.is_request() {
        return true;
    }
    let mut src: Option<&(dyn std::error::Error + 'static)> = e.source();
    while let Some(s) = src {
        if let Some(io) = s.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::UnexpectedEof {
                return true;
            }
        }
        src = s.source();
    }
    false
}

/// Send a READ-ONLY request (`build` constructs it fresh on every
/// attempt) and return the raw response. On a stale-connection error
/// (`SendRequest` / `UnexpectedEof`) the request is rebuilt and sent
/// exactly once more; the old pooled connection is already dead by
/// then, so the retry opens a new one.
///
/// NEVER use this for orders, cancels or any other write: a retried
/// write can execute twice. Writes send once, plainly, and report
/// `Unresolved` when the outcome is unknown.
pub async fn send_read(
    build: impl Fn() -> reqwest::RequestBuilder,
) -> Result<reqwest::Response, String> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match build().send().await {
            Ok(resp) => return Ok(resp),
            Err(e) => {
                if attempt == 1 && is_retryable_http_error(&e) {
                    continue;
                }
                return Err(http_error(&e));
            }
        }
    }
}

fn has_unexpected_eof(e: &reqwest::Error) -> bool {
    let mut src: Option<&(dyn std::error::Error + 'static)> = e.source();
    while let Some(s) = src {
        if let Some(io) = s.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::UnexpectedEof {
                return true;
            }
        }
        src = s.source();
    }
    false
}

/// True when a read-only request or response-body read failed due to a
/// transient connection/body/decode drop (`is_retryable_http_error`,
/// `is_body`, `is_decode`, or `UnexpectedEof`). NEVER use for writes.
pub fn is_retryable_read_error(e: &reqwest::Error) -> bool {
    is_retryable_http_error(e) || e.is_body() || e.is_decode() || has_unexpected_eof(e)
}

/// Send a READ-ONLY request (`build` constructs it fresh on every
/// attempt), read the response body as text, and retry ONCE if either
/// `send()` or `resp.text()` hits a transient connection/body/decode drop.
///
/// NEVER use this for orders, cancels or any other write: a retried
/// write can execute twice.
pub async fn send_read_text(
    build: impl Fn() -> reqwest::RequestBuilder,
) -> Result<(reqwest::StatusCode, String), String> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        let resp = match build().send().await {
            Ok(resp) => resp,
            Err(e) => {
                if attempt == 1 && is_retryable_read_error(&e) {
                    continue;
                }
                return Err(http_error(&e));
            }
        };
        let status = resp.status();
        match resp.text().await {
            Ok(text) => return Ok((status, text)),
            Err(e) => {
                if attempt == 1 && is_retryable_read_error(&e) {
                    continue;
                }
                return Err(http_error(&e));
            }
        }
    }
}

/// Send a WRITE request (orders, cancels, leverage) strictly ONE-SHOT:
/// never retries, bounded by a 30s timeout.
pub async fn send_write(
    req: reqwest::RequestBuilder,
) -> Result<reqwest::Response, reqwest::Error> {
    req.timeout(std::time::Duration::from_secs(30)).send().await
}

/// Send a READ-ONLY JSON request and parse the response as JSON, with
/// the same single-retry rule as `send_read_text`. Non-success statuses and
/// parse failures are errors, never retried.
pub async fn read_json(
    build: impl Fn() -> reqwest::RequestBuilder,
) -> Result<serde_json::Value, String> {
    let (status, text) = send_read_text(build).await?;
    if !status.is_success() {
        let snippet = crate::venues::common::sanitize_http_error_body(&text, 200);
        return Err(redact_url_query(&format!("HTTP {status}：{snippet}")));
    }
    serde_json::from_str(&text).map_err(|e| format!("解析响应失败：{e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_url_query_cuts_signature_params() {
        let signed =
            "请求失败：https://api.example.com/v3/account?timestamp=123&signature=deadbeef";
        assert_eq!(
            redact_url_query(signed),
            "请求失败：https://api.example.com/v3/account"
        );
    }

    #[test]
    fn redact_url_query_keeps_plain_urls_and_questions() {
        assert_eq!(
            redact_url_query("见 https://api.hyperliquid.xyz/info 说明，失败了吗？"),
            "见 https://api.hyperliquid.xyz/info 说明，失败了吗？"
        );
        assert_eq!(
            redact_url_query("两个地址 https://a.example/x?a=1 和 http://b.example/y?c=2 结束"),
            "两个地址 https://a.example/x 和 http://b.example/y 结束"
        );
        assert_eq!(
            redact_url_query("没有 URL，只有问号？"),
            "没有 URL，只有问号？"
        );
    }

    #[test]
    fn redact_url_for_log_strips_userinfo_and_query() {
        let proxy = redact_url_for_log("http://alice:secret@127.0.0.1:7897");
        assert_eq!(proxy, "http://127.0.0.1:7897");
        assert!(!proxy.contains("secret"));
        assert!(!proxy.contains("alice"));

        let ws = redact_url_for_log("wss://host/ws?token=abc");
        assert_eq!(ws, "wss://host/ws");
        assert!(!ws.contains("abc"));
        assert!(!ws.contains("token"));

        let combined = redact_url_for_log("wss://alice:p@ss@host:443/ws/@chan?token=abc#frag");
        assert_eq!(combined, "wss://host:443/ws/@chan");
        assert!(!combined.contains("p@ss"));
        assert!(!combined.contains("abc"));
    }

    #[test]
    fn redact_url_query_strips_userinfo_and_fragment() {
        let proxy_err =
            "proxy error http://alice:secret@127.0.0.1:7897/path?token=1#frag done";
        assert_eq!(
            redact_url_query(proxy_err),
            "proxy error http://127.0.0.1:7897/path done"
        );

        let combined =
            "connect failed: wss://alice:p@ss@host:443/ws/@chan?token=abc#secret-frag";
        assert_eq!(
            redact_url_query(combined),
            "connect failed: wss://host:443/ws/@chan"
        );

        let frag_only = "see https://example.com#secret-frag now";
        assert_eq!(redact_url_query(frag_only), "see https://example.com now");

        let prose = "contact @ops about item #42? no url here";
        assert_eq!(redact_url_query(prose), prose);
    }

    #[test]
    fn redact_url_query_handles_ipv6_and_outer_brackets() {
        assert_eq!(
            redact_url_query("http://alice:secret@[::1]:7897/path?token=abc#frag"),
            "http://[::1]:7897/path"
        );
        assert_eq!(
            redact_url_query("proxy=[http://alice:secret@example.com/p?k=1] done"),
            "proxy=[http://example.com/p] done"
        );
        assert_eq!(
            redact_url_query("[http://alice:secret@[::1]:7897/path?token=abc#frag]"),
            "[http://[::1]:7897/path]"
        );
    }

    #[test]
    fn apply_proxy_policy_disables_env_proxy_when_none_or_invalid() {
        install_crypto_provider();
        let (b_none, used_none) = apply_proxy_policy(reqwest::Client::builder(), None);
        assert!(!used_none, "None proxy must disable proxy (no_proxy)");
        assert!(b_none.build().is_ok());

        let (b_bad, used_bad) = apply_proxy_policy(reqwest::Client::builder(), Some("://not-a-url"));
        assert!(!used_bad, "invalid proxy URL must fall back to no_proxy");
        assert!(b_bad.build().is_ok());

        let (b_ok, used_ok) =
            apply_proxy_policy(reqwest::Client::builder(), Some("http://127.0.0.1:7897"));
        assert!(used_ok, "valid http:// proxy URL must be applied");
        assert!(b_ok.build().is_ok());
    }

    #[test]
    fn apply_proxy_policy_rejects_non_http_schemes() {
        install_crypto_provider();
        for bad in ["https://127.0.0.1:7890", "socks5://127.0.0.1:1080"] {
            let (b, used) = apply_proxy_policy(reqwest::Client::builder(), Some(bad));
            assert!(!used, "non-http proxy scheme must be rejected: {bad}");
            assert!(b.build().is_ok());
        }
    }
}
