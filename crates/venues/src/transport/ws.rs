//! Unified TLS WebSocket dialer supporting direct connections and HTTP CONNECT
//! proxies (including optional Basic auth for standalone HTTP proxy nodes).

use std::fmt::Display;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::{Sink, SinkExt};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::handshake::client::Response;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, client_async};

/// Erased async I/O stream unifying direct and CONNECT-proxied WS sockets.
pub trait WsIo: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> WsIo for T {}

pub type WsStream = WebSocketStream<Box<dyn WsIo>>;

pub const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub const WS_SEND_TIMEOUT: Duration = Duration::from_secs(3);
pub const WS_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
pub const WS_DEGRADED_AFTER: Duration = Duration::from_secs(30);
pub const WS_SILENCE_DISCONNECT: Duration = Duration::from_secs(50);
pub const WS_HEALTHY_RESET_SECS: u64 = 60;

/// Compute remaining time before a shared dial `deadline`.
pub fn remaining_budget(deadline: Instant, stage: &str) -> Result<Duration, String> {
    let rem = deadline.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        Err(format!("{stage}超时"))
    } else {
        Ok(rem)
    }
}

/// Send one WS frame with a hard timeout so half-open sockets cannot stall loops.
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

/// Reconnect backoff ladder (`0.5s -> 1s -> 2s -> 4s -> 10s`) with jitter.
#[derive(Debug, Clone)]
pub struct WsBackoff {
    step: usize,
}

const BACKOFF_LADDER_MS: [u64; 5] = [500, 1_000, 2_000, 4_000, 10_000];
static JITTER_SEQ: AtomicU64 = AtomicU64::new(1);

/// Format a reconnect delay cleanly for logs (`0.5s`, `2s`, etc.).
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

    pub fn maybe_reset(&mut self, session_elapsed: Duration) {
        if session_elapsed >= Duration::from_secs(WS_HEALTHY_RESET_SECS) {
            self.reset();
        }
    }

    pub fn current_base_ms(&self) -> u64 {
        BACKOFF_LADDER_MS[self.step.min(BACKOFF_LADDER_MS.len() - 1)]
    }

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

/// Dial a WebSocket URL through the resolved proxy (if any), falling back to
/// direct once if the proxy attempt fails.
pub async fn connect_ws(
    url: &str,
    timeout: Duration,
    tag: &str,
) -> Result<(WsStream, Response), String> {
    let proxy = super::proxy::resolve_proxy();
    match connect_ws_with_proxy(url, proxy.as_deref(), timeout).await {
        Ok(v) => Ok(v),
        Err(e) => {
            if let Some(p) = &proxy {
                let safe = super::proxy::redact_proxy_url(p);
                tracing::warn!("[{tag}] 代理 {safe} 连接失败：{e}，改用直连");
                match connect_ws_with_proxy(url, None, timeout).await {
                    Ok(v) => {
                        tracing::warn!("[{tag}] 代理失败后已改用直连");
                        Ok(v)
                    }
                    Err(e2) => Err(format!("WS 连接失败：代理（{e}）与直连（{e2}）均失败")),
                }
            } else {
                Err(e)
            }
        }
    }
}

/// Dial with an explicit proxy (`None` = direct).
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
                Box::new(MaybeTlsStream::Rustls(tls_stream))
            } else {
                Box::new(MaybeTlsStream::Plain(reader))
            }
        }
        None => {
            let rem = remaining_budget(deadline, "TCP 连接")?;
            let tcp = tokio::time::timeout(rem, TcpStream::connect((host.as_str(), port)))
                .await
                .map_err(|_| format!("TCP 连接超时：{host}:{port}"))?
                .map_err(|e| format!("TCP 连接失败：{e:?}"))?;
            if tls {
                let rem = remaining_budget(deadline, "TLS 握手")?;
                let tls_stream =
                    tokio::time::timeout(rem, tls_wrap(BufReader::new(tcp), &host))
                        .await
                        .map_err(|_| "TLS 握手超时".to_string())??;
                Box::new(MaybeTlsStream::Rustls(tls_stream))
            } else {
                Box::new(MaybeTlsStream::Plain(tcp))
            }
        }
    };
    let rem = remaining_budget(deadline, "WS 握手")?;
    let (ws, resp) = tokio::time::timeout(rem, client_async(url, stream))
        .await
        .map_err(|_| "WS 握手超时".to_string())?
        .map_err(|e| format!("WS 握手失败：{e}"))?;
    Ok((ws, resp))
}

fn parse_ws_url(url: &str) -> Result<(String, u16, bool), String> {
    let (tls, rest) = if let Some(r) = url.strip_prefix("wss://") {
        (true, r)
    } else if let Some(r) = url.strip_prefix("ws://") {
        (false, r)
    } else {
        return Err(format!("不支持的 WS 地址：{url}"));
    };
    let hostport = rest.split(['/', '?']).next().unwrap_or("");
    let default_port = if tls { 443 } else { 80 };
    let (host, port) = if let Some(after_bracket) = hostport.strip_prefix('[') {
        let (h, tail) = after_bracket
            .split_once(']')
            .ok_or_else(|| format!("WS 地址 IPv6 格式无效：{url}"))?;
        let p = if let Some(port_str) = tail.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| format!("WS 地址端口无效：{url}"))?
        } else if tail.is_empty() {
            default_port
        } else {
            return Err(format!("WS 地址无效：{url}"));
        };
        (h.to_string(), p)
    } else {
        match hostport.rsplit_once(':') {
            Some((h, p)) => (
                h.to_string(),
                p.parse::<u16>()
                    .map_err(|_| format!("WS 地址端口无效：{url}"))?,
            ),
            None => (hostport.to_string(), default_port),
        }
    };
    if host.is_empty() {
        return Err(format!("WS 地址无效：{url}"));
    }
    Ok((host, port, tls))
}

/// Build the HTTP CONNECT tunnel request (with optional `Proxy-Authorization`).
fn build_connect_request(host: &str, port: u16, basic_auth_b64: Option<&str>) -> String {
    let target = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    match basic_auth_b64 {
        Some(auth) => format!(
            "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\nProxy-Authorization: Basic {auth}\r\n\r\n"
        ),
        None => format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n"),
    }
}

async fn connect_via_proxy(
    proxy_url: &str,
    host: &str,
    port: u16,
) -> Result<BufReader<TcpStream>, String> {
    let parsed = super::proxy::parse_proxy_url(proxy_url)?;
    let safe = super::proxy::redact_proxy_url(proxy_url);
    let stream = TcpStream::connect((parsed.host.as_str(), parsed.port))
        .await
        .map_err(|e| format!("代理 TCP 连接失败（{safe}）：{e:?}"))?;
    let mut reader = BufReader::new(stream);
    let req = build_connect_request(host, port, parsed.basic_auth_b64.as_deref());
    reader
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("代理 CONNECT 写入失败：{e}"))?;
    reader
        .flush()
        .await
        .map_err(|e| format!("代理 CONNECT 发送失败：{e}"))?;

    let mut status = String::new();
    reader
        .read_line(&mut status)
        .await
        .map_err(|e| format!("代理 CONNECT 读取失败：{e}"))?;
    if status.is_empty() {
        return Err("代理关闭了 CONNECT 连接".to_string());
    }
    if status.split_whitespace().nth(1) != Some("200") {
        return Err(format!("代理拒绝 CONNECT：{}", status.trim()));
    }
    loop {
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .await
            .map_err(|e| format!("代理 CONNECT 读取失败：{e}"))?;
        if line == "\r\n" || line == "\n" || line.is_empty() {
            break;
        }
    }
    Ok(reader)
}

static CRYPTO_PROVIDER: OnceLock<Arc<rustls::crypto::CryptoProvider>> = OnceLock::new();
static TLS_CLIENT_CONFIG: OnceLock<Arc<rustls::ClientConfig>> = OnceLock::new();

fn shared_tls_config() -> Arc<rustls::ClientConfig> {
    TLS_CLIENT_CONFIG
        .get_or_init(|| {
            let provider = CRYPTO_PROVIDER
                .get_or_init(|| {
                    #[allow(deprecated)]
                    Arc::new(rustls::crypto::ring::default_provider())
                })
                .clone();
            let mut store = rustls::RootCertStore::empty();
            store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            let mut config = rustls::ClientConfig::builder_with_provider(provider)
                .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
                .expect("tls versions")
                .with_root_certificates(store)
                .with_no_client_auth();
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
            Arc::new(config)
        })
        .clone()
}

async fn tls_wrap<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    host: &str,
) -> Result<tokio_rustls::client::TlsStream<S>, String> {
    let connector = tokio_rustls::TlsConnector::from(shared_tls_config());
    let server_name = rustls::pki_types::ServerName::try_from(host.to_string())
        .map_err(|e| format!("WS 地址无效 {host}：{e}"))?;
    connector
        .connect(server_name, stream)
        .await
        .map_err(|e| format!("TLS 握手失败：{e:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ws_url_handles_wss_ws_and_ipv6() {
        assert_eq!(
            parse_ws_url("wss://api.hyperliquid.xyz/ws").unwrap(),
            ("api.hyperliquid.xyz".into(), 443, true)
        );
        assert_eq!(
            parse_ws_url("ws://127.0.0.1:9001/stream").unwrap(),
            ("127.0.0.1".into(), 9001, false)
        );
        assert_eq!(
            parse_ws_url("wss://[::1]:8443/ws").unwrap(),
            ("::1".into(), 8443, true)
        );
        assert!(parse_ws_url("https://example.com").is_err());
    }

    #[test]
    fn connect_request_includes_optional_basic_auth() {
        let plain = build_connect_request("api.hyperliquid.xyz", 443, None);
        assert!(plain.starts_with("CONNECT api.hyperliquid.xyz:443 HTTP/1.1\r\n"));
        assert!(!plain.contains("Proxy-Authorization"));

        let authed = build_connect_request("api.hyperliquid.xyz", 443, Some("YWxpY2U6cHdk"));
        assert!(authed.contains("Proxy-Authorization: Basic YWxpY2U6cHdk\r\n"));
    }

    #[test]
    fn backoff_ladder_advances_and_resets() {
        let mut b = WsBackoff::new();
        assert_eq!(b.current_base_ms(), 500);
        let d1 = b.next_delay();
        assert!(d1 >= Duration::from_millis(500));
        assert_eq!(b.current_base_ms(), 1_000);
        b.maybe_reset(Duration::from_secs(60));
        assert_eq!(b.current_base_ms(), 500);
    }

    struct HangingSink {
        hang_ready: bool,
        hang_flush: bool,
        hang_close: bool,
    }

    impl Sink<String> for HangingSink {
        type Error = &'static str;

        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            if self.hang_ready {
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(Ok(()))
            }
        }

        fn start_send(self: std::pin::Pin<&mut Self>, _item: String) -> Result<(), Self::Error> {
            Ok(())
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            if self.hang_flush {
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(Ok(()))
            }
        }

        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            if self.hang_close {
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(Ok(()))
            }
        }
    }

    #[tokio::test]
    async fn ws_send_and_close_timeout_never_hang_on_pending_sink() {
        let mut s_ready = HangingSink { hang_ready: true, hang_flush: false, hang_close: false };
        let err1 = ws_send_with_timeout(&mut s_ready, "hi".into(), Duration::from_millis(25))
            .await
            .unwrap_err();
        assert!(err1.contains("超时"), "unexpected err: {err1}");

        let mut s_flush = HangingSink { hang_ready: false, hang_flush: true, hang_close: false };
        let err2 = ws_send_with_timeout(&mut s_flush, "hi".into(), Duration::from_millis(25))
            .await
            .unwrap_err();
        assert!(err2.contains("超时"), "unexpected err: {err2}");

        let mut s_close = HangingSink { hang_ready: false, hang_flush: false, hang_close: true };
        let res_close = tokio::time::timeout(Duration::from_millis(25), s_close.close()).await;
        assert!(res_close.is_err(), "close must time out on hanging poll_close");
    }
}
