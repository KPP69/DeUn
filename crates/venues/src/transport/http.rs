//! Shared HTTP client pool, proxy-aware hot rebuild (`reset_http_client`),
//! read-only retry, one-shot write helper, and URL query redaction.

use std::error::Error as _;
use std::sync::RwLock;
use std::time::Duration;

use super::proxy;

static SHARED_CLIENT: RwLock<Option<reqwest::Client>> = RwLock::new(None);

/// Return the process-wide shared HTTP client (cheap to clone; shares pool).
pub fn shared_http_client() -> reqwest::Client {
    if let Ok(guard) = SHARED_CLIENT.read()
        && let Some(client) = guard.as_ref()
    {
        return client.clone();
    }
    let mut guard = SHARED_CLIENT.write().unwrap_or_else(|e| e.into_inner());
    if let Some(client) = guard.as_ref() {
        return client.clone();
    }
    let client = build_shared_client();
    *guard = Some(client.clone());
    client
}

/// Drop the cached HTTP client and immediately rebuild it from the latest
/// `proxy.json` / environment / system proxy configuration.
pub fn reset_http_client() -> reqwest::Client {
    let mut guard = SHARED_CLIENT.write().unwrap_or_else(|e| e.into_inner());
    *guard = None;
    let client = build_shared_client();
    *guard = Some(client.clone());
    client
}

fn build_shared_client() -> reqwest::Client {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut b = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .tcp_nodelay(true)
        .tcp_keepalive(Duration::from_secs(60))
        .http2_keep_alive_interval(Duration::from_secs(10))
        .http2_keep_alive_while_idle(true)
        .pool_idle_timeout(Duration::from_secs(75))
        .user_agent("DeUn/0.1.0");
    if let Some(url) = proxy::resolve_proxy() {
        match reqwest::Proxy::all(&url) {
            Ok(p) => {
                b = b.proxy(p);
            }
            Err(e) => {
                let safe = proxy::redact_proxy_url(&url);
                tracing::warn!("[proxy] ignoring invalid proxy url {safe}: {e}");
            }
        }
    }
    b.build().unwrap_or_default()
}

/// Strip query parameters from every URL inside `text` so signed parameters
/// (`signature`, `timestamp`, API keys) never reach logs.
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
        let url_end = tail
            .find(|c: char| {
                c.is_whitespace() || c == '"' || c == '\'' || c == ')' || c == ']' || c == '>'
            })
            .unwrap_or(tail.len());
        let url = &tail[..url_end];
        out.push_str(&rest[..url_start]);
        match url.find('?') {
            Some(q) => out.push_str(&url[..q]),
            None => out.push_str(url),
        }
        rest = &tail[url_end..];
    }
    out
}

/// Format a `reqwest::Error` cleanly for logs without leaking URL queries.
pub fn http_error(e: &reqwest::Error) -> String {
    redact_url_query(&e.to_string())
}

/// True when the error indicates a stale pooled connection safe for a single
/// read-only retry (`is_request()` or `UnexpectedEof`).
pub fn is_retryable_http_error(e: &reqwest::Error) -> bool {
    if e.is_request() {
        return true;
    }
    let mut src: Option<&(dyn std::error::Error + 'static)> = e.source();
    while let Some(s) = src {
        if let Some(io) = s.downcast_ref::<std::io::Error>()
            && io.kind() == std::io::ErrorKind::UnexpectedEof
        {
            return true;
        }
        src = s.source();
    }
    false
}

/// Send a READ-ONLY HTTP request, retrying once on a stale pooled connection.
/// NEVER use for orders, cancels, or other state-mutating writes.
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

/// Send a WRITE request strictly ONE-SHOT (never retries), bounded by 30s.
pub async fn send_write(
    req: reqwest::RequestBuilder,
) -> Result<reqwest::Response, reqwest::Error> {
    req.timeout(Duration::from_secs(30)).send().await
}

/// Send a READ-ONLY JSON request and parse the response body as JSON.
pub async fn read_json(
    build: impl Fn() -> reqwest::RequestBuilder,
) -> Result<serde_json::Value, String> {
    let resp = send_read(build).await?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| http_error(&e))?;
    if !status.is_success() {
        let snippet: String = text.chars().take(200).collect();
        return Err(redact_url_query(&format!("HTTP {status}：{snippet}")));
    }
    serde_json::from_str(&text).map_err(|e| format!("解析响应失败：{e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_url_query_strips_signed_params() {
        let signed = "请求失败：https://api.example.com/v1/account?timestamp=123&signature=deadbeef";
        assert_eq!(
            redact_url_query(signed),
            "请求失败：https://api.example.com/v1/account"
        );
    }

    #[test]
    fn redact_url_query_keeps_plain_text() {
        assert_eq!(redact_url_query("没有 URL，只有问号？"), "没有 URL，只有问号？");
    }

    #[test]
    fn reset_http_client_rebuilds_cleanly() {
        let _c1 = shared_http_client();
        let _c2 = reset_http_client();
    }
}
