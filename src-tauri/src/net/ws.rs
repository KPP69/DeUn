//! One WebSocket dial for direct and HTTP CONNECT proxy paths.
//!
//! The proxy handshake reads the CONNECT response with a `BufReader` and
//! the SAME buffered reader is handed to the TLS layer and then to
//! tungstenite — a `BufReader` may already hold bytes past the `200`
//! headers (the TLS ServerHello); dropping it and reusing the raw socket
//! would swallow those bytes and the TLS handshake would hang forever
//! with no error. Every stage (CONNECT, TLS, WS handshake) has its own
//! timeout, so a stuck stage can never hang the adapter silently.
//!
//! TLS: webpki roots, SNI from the WS host, ALPN forced to `http/1.1`
//! (a WebSocket Upgrade is HTTP/1.1 — negotiating `h2` breaks the
//! tungstenite handshake).

use futures_util::{Sink, SinkExt};
use std::fmt::Display;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::handshake::client::Response;
use tokio_tungstenite::{client_async, WebSocketStream};

use crate::bus::EventBus;

/// Boxed WS stream: the direct and proxied paths build different concrete
/// stream types (`TcpStream` vs a `BufReader` kept from the CONNECT
/// handshake), so both are erased to one type here. (`Unpin` is not an
/// auto trait, so it cannot sit in a `dyn` bound directly — the helper
/// trait carries it as a supertrait.)
pub trait WsIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> WsIo for T {}

pub type WsStream = WebSocketStream<Box<dyn WsIo>>;

/// Shared WebSocket timing constants across public & private WS loops.
pub const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub const WS_SEND_TIMEOUT: Duration = Duration::from_secs(3);
pub const WS_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
pub const WS_DEGRADED_AFTER: Duration = Duration::from_secs(30);
pub const WS_SILENCE_DISCONNECT: Duration = Duration::from_secs(50);
pub const WS_HEALTHY_RESET_SECS: u64 = 60;

/// Compute remaining time before a shared dial `deadline`, failing fast once
/// exhausted so multi-stage dials (TCP/CONNECT + TLS + WS handshake) never
/// multiply the timeout by 3x.
pub fn remaining_budget(deadline: Instant, stage: &str) -> Result<Duration, String> {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        Err(format!("{stage}超时"))
    } else {
        Ok(rem)
    }
}

/// Send one WS frame with a hard timeout so half-open/blackhole sockets
/// cannot stall a WS event loop indefinitely.
pub async fn ws_send_with_timeout<S, M, E>(
    sink: &mut S,
    msg: M,
    timeout: Duration,
) -> Result<(), String>
where
    S: Sink<M, Error = E> + Unpin,
    E: Display,
{
    match tokio::time::timeout(timeout, sink.send(msg)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err(format!("WS 发送超时（{}ms）", timeout.as_millis())),
    }
}

/// Default 3-second bounded WS send helper.
pub async fn ws_send_timeout<S, M, E>(sink: &mut S, msg: M) -> Result<(), String>
where
    S: Sink<M, Error = E> + Unpin,
    E: Display,
{
    ws_send_with_timeout(sink, msg, WS_SEND_TIMEOUT).await
}

/// Default 500ms bounded WS close helper.
pub async fn ws_close_timeout(ws: &mut WsStream) {
    let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, ws.close(None)).await;
}

/// Unified reconnect backoff ladder: `0.5s → 1s → 2s → 4s → 10s` with
/// small positive jitter (`0..=min(10% of base_ms, 500ms)`) to decorrelate
/// simultaneous reconnects across venues.
/// Sessions healthy for `>= WS_HEALTHY_RESET_SECS` (60s) reset to step 0.
#[derive(Debug, Clone)]
pub struct WsBackoff {
    step: usize,
}

const BACKOFF_LADDER_MS: [u64; 5] = [500, 1_000, 2_000, 4_000, 10_000];
static JITTER_SEQ: AtomicU64 = AtomicU64::new(1);

/// Format a reconnect delay cleanly for console logs (`0.5s` for sub-second,
/// integer seconds like `2s` for `>= 1s`), never printing `"0s"`.
pub fn format_delay(d: Duration) -> String {
    let ms = d.as_millis();
    if ms < 1_000 {
        format!("{:.1}s", (ms as f64) / 1_000.0)
    } else {
        format!("{}s", d.as_secs())
    }
}

impl Default for WsBackoff {
    fn default() -> Self {
        Self::new()
    }
}

impl WsBackoff {
    pub fn new() -> Self {
        Self { step: 0 }
    }

    pub fn reset(&mut self) {
        self.step = 0;
    }

    /// Reset backoff to `0.5s` when a session stayed healthy for `>= 60s`.
    pub fn maybe_reset(&mut self, session_elapsed: Duration) {
        if session_elapsed >= Duration::from_secs(WS_HEALTHY_RESET_SECS) {
            self.reset();
        }
    }

    /// Current base delay in milliseconds (without advancing).
    pub fn current_base_ms(&self) -> u64 {
        BACKOFF_LADDER_MS[self.step.min(BACKOFF_LADDER_MS.len() - 1)]
    }

    /// Return the next reconnect delay (base + small jitter) and advance the ladder.
    pub fn next_delay(&mut self) -> Duration {
        let base_ms = self.current_base_ms();
        if self.step + 1 < BACKOFF_LADDER_MS.len() {
            self.step += 1;
        }
        let max_jitter_ms = (base_ms / 10).min(500);
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.subsec_nanos() as u64)
            .unwrap_or(0)
            ^ JITTER_SEQ
                .fetch_add(0x9e37_79b9_7f4a_7c15, Ordering::Relaxed)
                .rotate_left(13);
        let jitter_ms = if max_jitter_ms > 0 {
            seed % (max_jitter_ms + 1)
        } else {
            0
        };
        Duration::from_millis(base_ms + jitter_ms)
    }
}

/// Dial a WebSocket URL through the configured proxy when one exists.
/// If the proxied attempt fails, fail closed and return `Err(...)` instead of
/// silently falling back to a direct connection.
pub async fn connect_ws_tagged(
    url: &str,
    timeout: Duration,
    bus: &EventBus,
    source: &str,
    tag: &str,
) -> Result<(WsStream, Response), String> {
    let proxy = super::proxy::cached_proxy().filter(|_| {
        parse_ws_url(url)
            .map(|(host, port, _)| !super::proxy::should_bypass_proxy(&host, Some(port)))
            .unwrap_or(true)
    });
    match connect_ws_with_proxy(url, proxy.as_deref(), timeout).await {
        Ok(v) => Ok(v),
        Err(e) => {
            if let Some(p) = &proxy {
                let safe_proxy = super::redact_url_for_log(p);
                bus.log(
                    "warn",
                    source,
                    format!("[{tag}] 代理 {safe_proxy} 连接失败：{e}"),
                );
                Err(format!("WS 代理连接失败（{safe_proxy}）：{e}"))
            } else {
                Err(e)
            }
        }
    }
}

/// Dial with an explicit proxy (None = direct). Testable without env vars
/// or OS proxy settings.
pub async fn connect_ws_with_proxy(
    url: &str,
    proxy: Option<&str>,
    timeout: Duration,
) -> Result<(WsStream, Response), String> {
    let (host, port, tls) = parse_ws_url(url)?;
    let deadline = Instant::now() + timeout;
    let stream: Box<dyn WsIo> = match proxy {
        Some(p) => {
            let rem = remaining_budget(deadline, "代理 CONNECT ")?;
            let reader = tokio::time::timeout(rem, connect_via_proxy(p, &host, port))
                .await
                .map_err(|_| format!("代理 CONNECT 超时：{host}:{port}"))??;
            if tls {
                let rem = remaining_budget(deadline, "TLS 握手")?;
                let tls_stream = tokio::time::timeout(rem, tls_wrap(reader, &host))
                    .await
                    .map_err(|_| "TLS 握手超时".to_string())??;
                Box::new(tls_stream)
            } else {
                Box::new(reader)
            }
        }
        None => {
            let rem = remaining_budget(deadline, "TCP 连接")?;
            let tcp = tokio::time::timeout(rem, TcpStream::connect((host.as_str(), port)))
                .await
                .map_err(|_| format!("TCP 连接超时：{host}:{port}"))?
                .map_err(|e| format!("TCP 连接失败：{e:?}"))?;
            let _ = tcp.set_nodelay(true);
            if tls {
                let rem = remaining_budget(deadline, "TLS 握手")?;
                let tls_stream =
                    tokio::time::timeout(rem, tls_wrap(BufReader::new(tcp), &host))
                        .await
                        .map_err(|_| "TLS 握手超时".to_string())??;
                Box::new(tls_stream)
            } else {
                Box::new(tcp)
            }
        }
    };
    let rem = remaining_budget(deadline, "行情握手")?;
    let (ws, resp) = tokio::time::timeout(rem, client_async(url, stream))
        .await
        .map_err(|_| "行情握手超时".to_string())?
        .map_err(|e| format!("行情握手失败：{}", super::redact_url_query(&e.to_string())))?;
    Ok((ws, resp))
}

fn parse_ws_url(url: &str) -> Result<(String, u16, bool), String> {
    let safe_url = || super::redact_url_for_log(url);
    let (tls, rest) = if url
        .get(..6)
        .is_some_and(|s| s.eq_ignore_ascii_case("wss://"))
    {
        (true, &url[6..])
    } else if url
        .get(..5)
        .is_some_and(|s| s.eq_ignore_ascii_case("ws://"))
    {
        (false, &url[5..])
    } else {
        return Err(format!("不支持的行情地址：{}", safe_url()));
    };
    let hostport = rest.split(['/', '?', '#']).next().unwrap_or("");
    let default_port = if tls { 443 } else { 80 };
    let (host, port) = if let Some(after_bracket) = hostport.strip_prefix('[') {
        let (h, tail) = after_bracket
            .split_once(']')
            .ok_or_else(|| format!("行情地址 IPv6 格式无效：{}", safe_url()))?;
        let p = if let Some(port_str) = tail.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| format!("行情地址端口无效：{}", safe_url()))?
        } else if tail.is_empty() {
            default_port
        } else {
            return Err(format!("行情地址无效：{}", safe_url()));
        };
        (h.to_string(), p)
    } else {
        match hostport.rsplit_once(':') {
            Some((h, p)) => (
                h.to_string(),
                p.parse::<u16>()
                    .map_err(|_| format!("行情地址端口无效：{}", safe_url()))?,
            ),
            None => (hostport.to_string(), default_port),
        }
    };
    if host.is_empty()
        || port == 0
        || host.contains('@')
        || host.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return Err(format!("行情地址无效：{}", safe_url()));
    }
    Ok((host, port, tls))
}

const MAX_CONNECT_STATUS_BYTES: usize = 4 * 1024;
const MAX_CONNECT_HEADER_BYTES: usize = 32 * 1024;
const MAX_CONNECT_HEADER_LINES: usize = 128;

async fn read_line_bounded(
    reader: &mut BufReader<TcpStream>,
    max_bytes: usize,
    err_msg: &str,
) -> Result<String, String> {
    let mut line = String::new();
    let limit = max_bytes.saturating_add(1) as u64;
    let n = (&mut *reader)
        .take(limit)
        .read_line(&mut line)
        .await
        .map_err(|e| format!("代理 CONNECT 读取失败：{e}"))?;
    if n > max_bytes {
        return Err(err_msg.to_string());
    }
    Ok(line)
}

/// Open a TCP connection to `host:port` through an HTTP proxy's CONNECT.
/// Returns the buffered reader — it may already hold bytes past the `200`
/// headers, so the caller must keep using THIS reader for TLS, never the
/// raw socket underneath it.
async fn connect_via_proxy(
    proxy_url: &str,
    host: &str,
    port: u16,
) -> Result<BufReader<TcpStream>, String> {
    let cfg = super::proxy::parse_proxy_url(proxy_url)?;
    let stream = TcpStream::connect((cfg.host.as_str(), cfg.port))
        .await
        .map_err(|e| {
            let safe_proxy = super::redact_url_for_log(proxy_url);
            format!("代理 TCP 连接失败（{safe_proxy}）：{e:?}")
        })?;
    let _ = stream.set_nodelay(true);
    let mut reader = BufReader::new(stream);
    let authority = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    let req = zeroize::Zeroizing::new(match &cfg.basic_auth {
        Some(token) => format!(
            "CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\nProxy-Authorization: Basic {}\r\n\r\n",
            token.as_str()
        ),
        None => format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n\r\n"),
    });
    reader
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("代理 CONNECT 写入失败：{e}"))?;
    reader
        .flush()
        .await
        .map_err(|e| format!("代理 CONNECT 发送失败：{e}"))?;
    // Status line first, then the remaining headers until the blank line.
    let status = read_line_bounded(
        &mut reader,
        MAX_CONNECT_STATUS_BYTES,
        "代理 CONNECT 状态行过大",
    )
    .await?;
    if status.is_empty() {
        return Err("代理关闭了 CONNECT 连接".to_string());
    }
    let mut status_parts = status.split_whitespace();
    let http_ver = status_parts.next().unwrap_or("");
    let status_code = status_parts.next();
    if !(http_ver.eq_ignore_ascii_case("HTTP/1.1") || http_ver.eq_ignore_ascii_case("HTTP/1.0"))
        || status_code != Some("200")
    {
        return Err(format!(
            "代理拒绝 CONNECT：{}",
            super::redact_url_query(status.trim())
        ));
    }
    let mut header_bytes: usize = 0;
    let mut header_lines: usize = 0;
    loop {
        header_lines += 1;
        if header_lines > MAX_CONNECT_HEADER_LINES {
            return Err("代理 CONNECT 响应头行数过多".to_string());
        }
        let remaining = MAX_CONNECT_HEADER_BYTES.saturating_sub(header_bytes);
        let line = read_line_bounded(&mut reader, remaining, "代理 CONNECT 响应头过大").await?;
        header_bytes = header_bytes.saturating_add(line.len());
        if line.is_empty() {
            return Err("代理在 CONNECT 响应头结束前关闭了连接".to_string());
        }
        if line == "\r\n" || line == "\n" {
            break;
        }
    }
    Ok(reader)
}

fn tls_client_config() -> rustls::ClientConfig {
    let provider = super::crypto_provider();
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
        .expect("tls versions")
        .with_root_certificates(tls_roots())
        .with_no_client_auth();
    // WebSocket is an HTTP/1.1 Upgrade — never negotiate h2.
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    config
}

fn tls_roots() -> rustls::RootCertStore {
    let mut store = rustls::RootCertStore::empty();
    store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    #[cfg(test)]
    for r in TEST_TLS_ROOTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
    {
        let _ = store.add(r.clone());
    }
    store
}

#[cfg(test)]
static TEST_TLS_ROOTS: std::sync::Mutex<Vec<rustls::pki_types::CertificateDer<'static>>> =
    std::sync::Mutex::new(Vec::new());

/// Test-only: trust extra roots (e.g. a self-signed cert from rcgen) in
/// addition to the webpki roots. Roots accumulate across tests: two
/// parallel tests each spin up their own TLS server with its own cert,
/// and overwriting the list here used to un-trust the other test's cert
/// mid-handshake (the parallel `cargo test` flake).
#[cfg(test)]
pub fn set_test_tls_roots(roots: Vec<rustls::pki_types::CertificateDer<'static>>) {
    TEST_TLS_ROOTS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .extend(roots);
}

#[cfg(not(test))]
static TLS_CLIENT_CONFIG: std::sync::OnceLock<std::sync::Arc<rustls::ClientConfig>> =
    std::sync::OnceLock::new();

fn shared_tls_config() -> std::sync::Arc<rustls::ClientConfig> {
    #[cfg(not(test))]
    {
        TLS_CLIENT_CONFIG
            .get_or_init(|| std::sync::Arc::new(tls_client_config()))
            .clone()
    }
    #[cfg(test)]
    {
        std::sync::Arc::new(tls_client_config())
    }
}

async fn tls_wrap<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    host: &str,
) -> Result<tokio_rustls::client::TlsStream<S>, String> {
    let connector = tokio_rustls::TlsConnector::from(shared_tls_config());
    let server_name = rustls::pki_types::ServerName::try_from(host.to_string())
        .map_err(|e| format!("行情地址无效 {host}：{e}"))?;
    connector
        .connect(server_name, stream)
        .await
        .map_err(|e| format!("TLS 握手失败：{e:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::Message;

    #[tokio::test]
    async fn connect_via_proxy_sends_connect_and_accepts_200() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 1024];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            sock.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await
                .unwrap();
            req
        });
        let proxy_url = format!("http://127.0.0.1:{}", addr.port());
        let reader = connect_via_proxy(&proxy_url, "api.rh.lighter.xyz", 443)
            .await
            .expect("connect");
        drop(reader);
        let req = server.await.unwrap();
        assert!(
            req.starts_with("CONNECT api.rh.lighter.xyz:443 HTTP/1.1\r\n"),
            "unexpected CONNECT request: {req}"
        );
    }

    #[tokio::test]
    async fn connect_via_proxy_sends_basic_auth_and_brackets_ipv6_target() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 1024];
            let n = sock.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            sock.write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
                .await
                .unwrap();
            req
        });
        let proxy_url = format!("http://user:pass@127.0.0.1:{}", addr.port());
        let reader = connect_via_proxy(&proxy_url, "::1", 443)
            .await
            .expect("connect");
        drop(reader);
        let req = server.await.unwrap();
        assert!(
            req.starts_with("CONNECT [::1]:443 HTTP/1.1\r\nHost: [::1]:443\r\n"),
            "unexpected IPv6 CONNECT request: {req}"
        );
        assert!(
            req.contains("Proxy-Authorization: Basic dXNlcjpwYXNz\r\n"),
            "missing Proxy-Authorization header: {req}"
        );
    }

    #[tokio::test]
    async fn connect_via_proxy_rejects_non_200() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 1024];
            let _ = sock.read(&mut buf).await;
            sock.write_all(b"HTTP/1.1 403 Forbidden\r\n\r\n")
                .await
                .unwrap();
        });
        let proxy_url = format!("http://127.0.0.1:{}", addr.port());
        let err = connect_via_proxy(&proxy_url, "api.rh.lighter.xyz", 443)
            .await
            .unwrap_err();
        assert!(err.contains("403"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn connect_via_proxy_rejects_excessive_header_lines() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let mut resp = String::from("HTTP/1.1 200 Connection established\r\n");
            for i in 0..130 {
                resp.push_str(&format!("X-H-{i}: v\r\n"));
            }
            resp.push_str("\r\n");
            let _ = sock.write_all(resp.as_bytes()).await;
        });
        let proxy_url = format!("http://127.0.0.1:{}", addr.port());
        let err = connect_via_proxy(&proxy_url, "api.rh.lighter.xyz", 443)
            .await
            .unwrap_err();
        assert!(err.contains("行数过多"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn connect_via_proxy_rejects_oversized_headers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let mut resp = String::from("HTTP/1.1 200 Connection established\r\nX-Big: ");
            resp.push_str(&"a".repeat(33 * 1024));
            resp.push_str("\r\n\r\n");
            let _ = sock.write_all(resp.as_bytes()).await;
        });
        let proxy_url = format!("http://127.0.0.1:{}", addr.port());
        let err = connect_via_proxy(&proxy_url, "api.rh.lighter.xyz", 443)
            .await
            .unwrap_err();
        assert!(err.contains("响应头过大"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn connect_via_proxy_rejects_oversized_status_line() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let mut resp = String::from("HTTP/1.1 200 ");
            resp.push_str(&"A".repeat(5 * 1024));
            resp.push_str("\r\n\r\n");
            let _ = sock.write_all(resp.as_bytes()).await;
        });
        let proxy_url = format!("http://127.0.0.1:{}", addr.port());
        let err = connect_via_proxy(&proxy_url, "api.rh.lighter.xyz", 443)
            .await
            .unwrap_err();
        assert!(err.contains("状态行过大"), "unexpected error: {err}");
    }

    /// Full chain: local TLS WebSocket server behind a mock HTTP CONNECT
    /// proxy. The client dials through the proxy, the TLS handshake and
    /// the WS handshake must complete, and a text frame must arrive.
    /// The mock proxy forwards raw bytes between the client and the TLS
    /// server, exactly like Clash Verge does.
    #[tokio::test]
    async fn ws_over_proxy_full_chain_receives_text_frame() {
        let (tls_addr, proxy_addr) = start_tls_ws_server_and_proxy().await;
        let proxy_url = format!("http://127.0.0.1:{}", proxy_addr.port());
        let ws_url = format!("wss://127.0.0.1:{}/", tls_addr.port());
        let (mut ws, _) = connect_ws_with_proxy(&ws_url, Some(&proxy_url), Duration::from_secs(10))
            .await
            .expect("ws over proxy must connect");
        let msg = tokio::time::timeout(
            Duration::from_secs(5),
            futures_util::StreamExt::next(&mut ws),
        )
        .await
        .expect("read timed out")
        .expect("stream ended")
        .expect("ws frame");
        assert_eq!(msg, Message::Text("hello-proxy".into()));
    }

    /// Same TLS server, direct dial (no proxy) — the other half of the
    /// unified dial function.
    #[tokio::test]
    async fn ws_direct_to_tls_server_receives_text_frame() {
        let (tls_addr, _proxy_addr) = start_tls_ws_server_and_proxy().await;
        let ws_url = format!("wss://127.0.0.1:{}/", tls_addr.port());
        let (mut ws, _) = connect_ws_with_proxy(&ws_url, None, Duration::from_secs(10))
            .await
            .expect("direct ws must connect");
        let msg = tokio::time::timeout(
            Duration::from_secs(5),
            futures_util::StreamExt::next(&mut ws),
        )
        .await
        .expect("read timed out")
        .expect("stream ended")
        .expect("ws frame");
        assert_eq!(msg, Message::Text("hello-proxy".into()));
    }

    /// Spins up (1) a TLS WebSocket server on 127.0.0.1 that sends one
    /// text frame, and (2) a mock HTTP CONNECT proxy that forwards bytes
    /// to it. Returns (tls server addr, proxy addr). The server uses a
    /// fresh rcgen self-signed cert for 127.0.0.1, trusted via
    /// set_test_tls_roots.
    async fn start_tls_ws_server_and_proxy() -> (std::net::SocketAddr, std::net::SocketAddr) {
        let certified =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).expect("rcgen cert");
        let cert_der = certified.cert.der().clone();
        let key_der = certified.key_pair.serialize_der();
        set_test_tls_roots(vec![cert_der.clone()]);

        let server_config = rustls::ServerConfig::builder_with_provider(crate::net::crypto_provider())
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .expect("tls versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![cert_der],
                rustls::pki_types::PrivateKeyDer::Pkcs8(key_der.into()),
            )
            .expect("server cert");
        let tls_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tls_addr = tls_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (tcp, _) = tls_listener.accept().await.unwrap();
            let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(server_config));
            let tls = acceptor.accept(tcp).await.expect("server tls");
            let mut ws = tokio_tungstenite::accept_async(tls)
                .await
                .expect("server ws");
            use futures_util::SinkExt;
            ws.send(Message::Text("hello-proxy".into()))
                .await
                .expect("server send");
            tokio::time::sleep(Duration::from_millis(300)).await;
        });

        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (client_sock, _) = proxy_listener.accept().await.unwrap();
            let mut reader = BufReader::new(client_sock);
            // CONNECT request line + headers, then 200.
            let mut line = String::new();
            reader.read_line(&mut line).await.expect("proxy read");
            assert!(
                line.starts_with("CONNECT 127.0.0.1:"),
                "bad CONNECT line: {line}"
            );
            loop {
                let mut l = String::new();
                reader.read_line(&mut l).await.expect("proxy read");
                if l == "\r\n" || l == "\n" {
                    break;
                }
            }
            reader
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .expect("proxy write");
            let mut client_sock = reader.into_inner();
            let mut server_sock = TcpStream::connect(tls_addr).await.expect("proxy dial");
            let _ = tokio::io::copy_bidirectional(&mut client_sock, &mut server_sock).await;
        });

        (tls_addr, proxy_addr)
    }

    #[test]
    fn ws_backoff_follows_ladder_with_jitter_and_resets_after_60s() {
        let mut b = WsBackoff::new();
        let expected = [500u64, 1_000, 2_000, 4_000, 10_000, 10_000];
        for exp in expected {
            assert_eq!(b.current_base_ms(), exp);
            let d = b.next_delay();
            let max_jitter = (exp / 10).min(500);
            assert!(
                d >= Duration::from_millis(exp)
                    && d <= Duration::from_millis(exp + max_jitter),
                "unexpected delay {d:?} for base {exp}ms"
            );
        }
        // Short session (< 60s) must not reset.
        b.maybe_reset(Duration::from_secs(59));
        assert_eq!(b.current_base_ms(), 10_000);
        // Healthy session (>= 60s) resets back to 0.5s.
        b.maybe_reset(Duration::from_secs(60));
        assert_eq!(b.current_base_ms(), 500);
        // Decimal-second formatting never prints "0s".
        assert_eq!(format_delay(Duration::from_millis(500)), "0.5s");
        assert_eq!(format_delay(Duration::from_millis(1200)), "1s");
        assert_eq!(format_delay(Duration::from_secs(10)), "10s");
    }

    #[test]
    fn parse_ws_url_redacts_credentials_and_query_in_errors() {
        let err1 = parse_ws_url("http://alice:secret@127.0.0.1:7897").unwrap_err();
        assert!(!err1.contains("secret"), "leaked password: {err1}");
        assert!(!err1.contains("alice"), "leaked username: {err1}");
        assert!(err1.contains("127.0.0.1:7897"));

        let err2 = parse_ws_url("wss://host:badport/ws?token=abc").unwrap_err();
        assert!(!err2.contains("abc"), "leaked query token: {err2}");
        assert!(!err2.contains("token"), "leaked query key: {err2}");
    }
}


#[cfg(test)]
mod prop_tests {
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use std::time::{Duration, Instant};

    use futures_util::Sink;

    use super::{remaining_budget, ws_send_with_timeout};

    #[tokio::test]
    async fn p7_07_ws_send_and_close_timeout_never_hang() {
        struct HangingSink;
        impl Sink<String> for HangingSink {
            type Error = &'static str;
            fn poll_ready(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                Poll::Pending
            }
            fn start_send(self: Pin<&mut Self>, _item: String) -> Result<(), Self::Error> {
                Ok(())
            }
            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                Poll::Pending
            }
            fn poll_close(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Result<(), Self::Error>> {
                Poll::Pending
            }
        }

        let mut sink = HangingSink;
        let t0 = Instant::now();
        let err = ws_send_with_timeout(&mut sink, "ping".to_string(), Duration::from_millis(30))
            .await
            .unwrap_err();
        assert!(err.contains("超时"), "unexpected error: {err}");
        assert!(t0.elapsed() < Duration::from_millis(300));


        let expired = Instant::now() - Duration::from_millis(1);
        assert!(remaining_budget(expired, "TLS 握手").is_err());
        let live = Instant::now() + Duration::from_millis(200);
        let rem = remaining_budget(live, "TLS 握手").unwrap();
        assert!(rem <= Duration::from_millis(200));
    }
}
