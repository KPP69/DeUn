//! Error message sanitization and URL stripping for user-facing logs and alerts.
//!
//! Strips raw `http(s)://` / `ws(s)://` endpoints from diagnostic strings, maps
//! common transport/HTTP errors to concise Chinese messages, and truncates safely
//! on UTF-8 character boundaries.

const MAX_SANITIZED_CHARS: usize = 200;

fn is_url_scheme_start(s: &str) -> bool {
    let lower_prefix = |p: &str| {
        s.len() >= p.len() && s.is_char_boundary(p.len()) && s[..p.len()].eq_ignore_ascii_case(p)
    };
    lower_prefix("https://")
        || lower_prefix("http://")
        || lower_prefix("wss://")
        || lower_prefix("ws://")
}

fn is_url_terminator(c: char) -> bool {
    c.is_whitespace()
        || matches!(
            c,
            ')' | ']'
                | '>'
                | '"'
                | '\''
                | ','
                | ';'
                | '）'
                | '】'
                | '，'
                | '。'
                | '；'
                | '、'
        )
}

/// Remove `http(s)://` and `ws(s)://` URLs from a string without leaking internal
/// endpoints or query tokens, collapsing redundant whitespace left behind.
pub fn strip_urls(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut idx = 0usize;
    let bytes = input.as_bytes();

    while idx < bytes.len() {
        let rest = &input[idx..];
        if is_url_scheme_start(rest) {
            let mut end = idx;
            for (rel, ch) in rest.char_indices() {
                if is_url_terminator(ch) {
                    end = idx + rel;
                    break;
                }
                end = idx + rel + ch.len_utf8();
            }
            // Trim trailing ASCII period if it was sentence punctuation.
            while end > idx && input.as_bytes()[end - 1] == b'.' {
                end -= 1;
            }
            idx = end;
        } else {
            let ch = rest.chars().next().unwrap();
            out.push(ch);
            idx += ch.len_utf8();
        }
    }

    // Clean up empty parentheses/brackets left after stripping URLs and collapse spaces.
    let cleaned = out
        .replace("()", "")
        .replace("[]", "")
        .replace("（）", "")
        .replace("for url :", "")
        .replace("for url ", "")
        .replace("url:", "");

    let mut collapsed = String::with_capacity(cleaned.len());
    let mut prev_space = false;
    for ch in cleaned.trim().chars() {
        if ch.is_whitespace() {
            if !prev_space {
                collapsed.push(' ');
                prev_space = true;
            }
        } else {
            collapsed.push(ch);
            prev_space = false;
        }
    }
    collapsed.trim().trim_end_matches(':').trim().to_string()
}

fn truncate_utf8_chars(s: &str, max_chars: usize) -> String {
    let mut iter = s.chars();
    let head: String = iter.by_ref().take(max_chars).collect();
    if iter.next().is_some() {
        let mut trimmed: String = head
            .chars()
            .take(max_chars.saturating_sub(1))
            .collect();
        trimmed.push('…');
        trimmed
    } else {
        head
    }
}

/// Sanitize a raw error message for UI/log display:
/// 1. Strips all `http(s)://` / `ws(s)://` URLs.
/// 2. Maps common network/HTTP/exchange errors to concise Chinese descriptions.
/// 3. Truncates safely on UTF-8 character boundaries to at most 200 characters.
///
/// Strictly idempotent: `sanitize_error(&sanitize_error(s)) == sanitize_error(s)`.
pub fn sanitize_error(raw: &str) -> String {
    let stripped = strip_urls(raw);
    if stripped.is_empty() {
        return "请求异常，请稍后重试".to_string();
    }

    let lower = stripped.to_ascii_lowercase();

    if lower.contains("post only")
        || lower.contains("post-only")
        || lower.contains("would immediately match")
        || lower.contains("alo order would have immediately matched")
    {
        return "Post-Only 委托会立即成交已被拒单".to_string();
    }
    if lower.contains("429")
        || lower.contains("too many requests")
        || lower.contains("rate limit")
    {
        return "请求过于频繁（429），请稍后再试".to_string();
    }
    if lower.contains("401")
        || lower.contains("unauthorized")
        || lower.contains("invalid signature")
        || lower.contains("invalid api key")
    {
        return "鉴权失败（401），请检查 API 密钥或系统时间".to_string();
    }
    if lower.contains("403") || lower.contains("forbidden") {
        return "访问被拒绝（403），请检查密钥权限或代理地区限制".to_string();
    }
    if lower.contains("500")
        || lower.contains("502")
        || lower.contains("503")
        || lower.contains("504")
        || lower.contains("bad gateway")
        || lower.contains("service unavailable")
        || lower.contains("internal server error")
    {
        return "交易所服务暂时不可用（5xx），请稍后再试".to_string();
    }
    if lower.contains("timed out") || lower.contains("timeout") {
        return "请求超时，请检查网络或代理".to_string();
    }
    if lower.contains("dns error")
        || lower.contains("failed to lookup")
        || lower.contains("name or service not known")
        || lower.contains("no such host")
    {
        return "域名解析失败，请检查网络或代理设置".to_string();
    }
    if lower.contains("connection refused") {
        return "连接被拒绝，请检查代理或网络配置".to_string();
    }
    if lower.contains("unexpected eof")
        || lower.contains("eof while parsing")
        || lower.contains("connection reset")
        || lower.contains("connection closed")
        || lower.contains("broken pipe")
    {
        return "连接已断开，请重试".to_string();
    }

    truncate_utf8_chars(&stripped, MAX_SANITIZED_CHARS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_urls_removes_http_and_ws_links() {
        let s = "error sending request for url (https://api.hyperliquid.xyz/exchange?foo=1): connection reset";
        let out = strip_urls(s);
        assert!(!out.contains("http"));
        assert!(!out.contains("hyperliquid.xyz"));
        assert!(out.contains("connection reset"));

        let ws = "failed ws dial wss://mainnet.zklighter.elliot.ai/stream, retrying";
        let out_ws = strip_urls(ws);
        assert!(!out_ws.contains("wss://"));
        assert!(!out_ws.contains("elliot.ai"));
    }

    #[test]
    fn sanitize_error_maps_known_classes_and_is_idempotent() {
        let cases = [
            (
                "HTTP 429 Too Many Requests from https://api.example.com/v1/order",
                "429",
            ),
            ("operation timed out at wss://stream.example.com/ws", "超时"),
            ("HTTP 502 Bad Gateway", "5xx"),
            ("401 Unauthorized: invalid signature", "鉴权"),
            ("403 Forbidden", "403"),
            ("Post only order would immediately match", "Post-Only"),
            ("dns error: failed to lookup address information", "域名解析"),
            ("tcp connect error: connection refused", "连接被拒绝"),
            ("unexpected EOF while reading body", "连接已断开"),
        ];
        for (raw, expected_sub) in cases {
            let once = sanitize_error(raw);
            assert!(
                once.contains(expected_sub),
                "expected '{expected_sub}' in '{once}' for '{raw}'"
            );
            assert!(!once.contains("http://") && !once.contains("https://"));
            assert!(!once.contains("ws://") && !once.contains("wss://"));
            assert_eq!(sanitize_error(&once), once);
        }
    }

    #[test]
    fn sanitize_error_truncates_multibyte_utf8_safely() {
        let long_zh = "保证金不足".repeat(80); // 400 chars
        let out = sanitize_error(&long_zh);
        assert_eq!(out.chars().count(), MAX_SANITIZED_CHARS);
        assert!(out.ends_with('…'));
        assert_eq!(sanitize_error(&out), out);
    }
}
