//! Small shared helpers with no better home: a millisecond clock,
//! a lenient JSON-number reader, and the account live-status rule
//! (REST health only). Pure functions, no venue in particular.

/// Account live status from REST health only (there is no market WS on
/// an account anymore — account sync is REST polling, and public market
/// data comes from the on-demand catalog):
/// - REST ok → "connected" (latency from the last REST round-trip)
/// - REST down → "error" when the last failure is known, else "connecting"
pub fn live_status(rest_ok: bool, has_error: bool) -> &'static str {
    if rest_ok {
        "connected"
    } else if has_error {
        "error"
    } else {
        "connecting"
    }
}

/// Acquire a `std::sync::Mutex`, recovering inner data if a prior holder panicked.
pub(crate) fn lock_recover<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| {
        tracing::warn!("mutex poisoned; recovering");
        e.into_inner()
    })
}

/// Acquire a `std::sync::RwLock` read guard, recovering inner data if poisoned.
pub(crate) fn read_recover<T>(rw: &std::sync::RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    rw.read().unwrap_or_else(|e| {
        tracing::warn!("rwlock read poisoned; recovering");
        e.into_inner()
    })
}

/// Acquire a `std::sync::RwLock` write guard, recovering inner data if poisoned.
pub(crate) fn write_recover<T>(rw: &std::sync::RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    rw.write().unwrap_or_else(|e| {
        tracing::warn!("rwlock write poisoned; recovering");
        e.into_inner()
    })
}

/// Current time in milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// Parse a JSON number or numeric string as a finite `f64`.
/// Returns `None` for `null`, booleans, arrays/objects, non-finite values
/// (`NaN`, `Infinity`, `-Infinity`, `inf`), or malformed strings (e.g. `"1,000"`, `""`).
pub fn parse_finite_f64(v: &serde_json::Value) -> Option<f64> {
    let raw = match v {
        serde_json::Value::Number(n) => n.as_f64()?,
        serde_json::Value::String(s) => s.trim().parse::<f64>().ok()?,
        _ => return None,
    };
    raw.is_finite().then_some(raw)
}

/// A JSON number-or-numeric-string as f64; non-finite values ("NaN", "Infinity")
/// and anything else read as 0.0 (H15).
pub(crate) fn f64_from(v: &serde_json::Value) -> f64 {
    parse_finite_f64(v).unwrap_or(0.0)
}

/// Human-readable exchange display name for console logs and UI, driven by
/// the venue registry (`venues::all()`).
pub fn exchange_label(exchange_id: &str) -> &str {
    crate::venues::all()
        .iter()
        .find(|v| v.id() == exchange_id)
        .map(|v| v.display_name())
        .unwrap_or(exchange_id)
}

/// Whether self-trades on this venue share the same `trade_id` across both legs
/// (requiring a `:side` suffix to keep both rows under `PRIMARY KEY (trade_id)`).
pub(crate) fn self_trade_shares_trade_id(exchange_id: &str) -> bool {
    exchange_id.starts_with("lighter")
}

/// Format a floating-point price or quantity cleanly for logs without IEEE-754
/// tail noise like `91.36089999999999`.
pub fn fmt_num(v: f64) -> String {
    if !v.is_finite() {
        return v.to_string();
    }
    let s = format!("{v:.6}");
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    if trimmed == "-0" || trimmed.is_empty() {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Format a price or quantity for logs/errors without truncating sub-`1e-4`
/// values (e.g. meme-coin prices or tiny step sizes) to `"0"`.
pub fn fmt_price_or_qty(v: f64) -> String {
    if !v.is_finite() {
        return v.to_string();
    }
    if v == 0.0 {
        return "0".to_string();
    }
    if v.abs() >= 1e-4 {
        return fmt_num(v);
    }
    let s = format!("{v:.12}");
    let trimmed = s.trim_end_matches('0').trim_end_matches('.');
    if trimmed == "-0" || trimmed.is_empty() {
        "0".to_string()
    } else {
        trimmed.to_string()
    }
}

/// Short readable identifier for console logs: keeps <=16-char IDs (such as
/// numeric oids or 16-char hex orderIds) intact, and trims 32–36 char UUIDs /
/// 0x cloids to `#0x12345678` or `#732e6442`.
pub fn short_id(id: &str) -> String {
    let s = id.trim();
    if s.is_empty() {
        return "-".to_string();
    }
    if s.chars().count() <= 16 {
        return format!("#{s}");
    }
    let keep = if s.starts_with("0x") || s.starts_with("0X") {
        10
    } else {
        8
    };
    let prefix: String = s.chars().take(keep).collect();
    format!("#{prefix}")
}

/// Human-readable strategy tag for console logs: `策略名(#前8位)` or `#前8位`.
pub fn strategy_tag(id: &str, name: &str) -> String {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        short_id(id)
    } else {
        format!("{trimmed}({})", short_id(id))
    }
}

/// Strip any `http(s)://` or `ws(s)://` URLs from a string so raw library docs
/// or endpoint URLs never pollute the user-facing console.
pub fn strip_urls(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(idx) = find_next_url(rest) {
        out.push_str(&rest[..idx]);
        let after = &rest[idx..];
        let mut end = after.len();
        for (i, ch) in after.char_indices() {
            if ch.is_whitespace()
                || matches!(
                    ch,
                    ',' | ';' | ')' | ']' | '}' | '"' | '\'' | '，' | '。' | '；' | '、' | '）'
                )
            {
                end = i;
                break;
            }
        }
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}

fn find_next_url(s: &str) -> Option<usize> {
    ["https://", "http://", "wss://", "ws://"]
        .iter()
        .filter_map(|p| s.find(p))
        .min()
}

fn extract_status_code(s: &str) -> Option<&'static str> {
    for code in ["429", "401", "403", "500", "502", "503", "504", "400", "404"] {
        if let Some(pos) = s.find(code) {
            let prev_ok = pos == 0 || !s.as_bytes()[pos - 1].is_ascii_digit();
            let next_pos = pos + code.len();
            let next_ok = next_pos == s.len() || !s.as_bytes()[next_pos].is_ascii_digit();
            if prev_ok && next_ok {
                return Some(code);
            }
        }
    }
    None
}

fn extract_exchange_code(s: &str) -> Option<String> {
    let lower = s.to_ascii_lowercase();
    for needle in ["\"code\":", "code=", "code:"] {
        if let Some(pos) = lower.find(needle) {
            let tail = s[pos + needle.len()..].trim_start_matches([' ', '"', '\'']);
            let tok: String = tail
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
                .collect();
            if !tok.is_empty() && tok.len() <= 16 {
                return Some(tok);
            }
        }
    }
    None
}

fn collapse_and_trim_punctuation(s: &str) -> String {
    let mut cleaned = s
        .replace(['\r', '\n', '\t'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    loop {
        let next = cleaned
            .replace(": ,", "，")
            .replace("：，", "，")
            .replace(": ，", "，")
            .replace("：,", "，")
            .replace("()", "")
            .replace("（）", "")
            .replace("：：", "：")
            .replace("::", ":")
            .trim_matches(|c: char| c.is_whitespace() || matches!(c, ':' | '：' | ',' | '，' | ';'))
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if next == cleaned {
            break;
        }
        cleaned = next;
    }
    cleaned
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    if s.chars().count() <= max_chars {
        return s.to_string();
    }
    let mut out: String = s.chars().take(max_chars).collect();
    out.push('…');
    out
}

/// Normalize a raw transport/exchange error string into concise, readable
/// Chinese while preserving the key error code for troubleshooting and
/// stripping all URLs / noisy Rust IO prefixes.
pub fn sanitize_error(raw: &str) -> String {
    let no_url = strip_urls(raw);
    let status_code = extract_status_code(&no_url);
    let ex_code = extract_exchange_code(&no_url);
    let lower = no_url.to_ascii_lowercase();

    if lower.contains("close_notify")
        || lower.contains("unexpected eof")
        || lower.contains("unexpected-eof")
        || lower.contains("connection reset")
        || lower.contains("broken pipe")
        || lower.contains("connection aborted")
        || lower.contains("connection closed normally")
    {
        return "对端主动断开（EOF）".to_string();
    }
    if lower.contains("timed out")
        || lower.contains("timeout")
        || lower.contains("deadline has elapsed")
    {
        return "请求超时".to_string();
    }
    if status_code == Some("429")
        || lower.contains("too many requests")
        || lower.contains("rate limit")
    {
        return "触发限频（429）".to_string();
    }
    if matches!(status_code, Some("401" | "403"))
        || lower.contains("unauthorized")
        || lower.contains("invalid signature")
        || lower.contains("forbidden")
    {
        let code = status_code.unwrap_or("401");
        return format!("鉴权失败（{code}）");
    }
    if matches!(status_code, Some("500" | "502" | "503" | "504"))
        || lower.contains("bad gateway")
        || lower.contains("service unavailable")
    {
        let code = status_code.unwrap_or("5xx");
        return format!("交易所服务异常（{code}）");
    }
    if lower.contains("failed to lookup")
        || lower.contains("dns error")
        || lower.contains("name or service not known")
        || lower.contains("nodename nor servname")
    {
        return "DNS 解析失败".to_string();
    }
    if lower.contains("connection refused") {
        return "连接被拒绝".to_string();
    }
    if lower.contains("badalopx")
        || lower.contains("would immediately match")
        || (lower.contains("post only") && lower.contains("reject"))
        || (lower.contains("post-only") && lower.contains("reject"))
    {
        return "挂单穿盘被拒".to_string();
    }
    if lower.contains("insufficient")
        && (lower.contains("margin") || lower.contains("balance") || lower.contains("fund"))
    {
        return "保证金不足".to_string();
    }
    if (lower.contains("reduce only") || lower.contains("reduceonly") || lower.contains("reduce_only"))
        && (lower.contains("reject") || lower.contains("invalid") || lower.contains("error"))
    {
        return "只减仓校验未通过".to_string();
    }

    let mut trimmed = no_url.as_str();
    loop {
        let before = trimmed;
        for prefix in [
            "读取失败：",
            "读取失败:",
            "IO error:",
            "io error:",
            "WebSocket protocol error:",
            "HTTP error:",
            "error sending request for url",
            "error sending request:",
            "transport error:",
        ] {
            if let Some(rest) = trimmed.trim_start().strip_prefix(prefix) {
                trimmed = rest;
            }
        }
        if trimmed == before {
            break;
        }
    }
    let cleaned = collapse_and_trim_punctuation(trimmed);
    if cleaned.is_empty() {
        return "未知网络异常".to_string();
    }
    let prefixed = if let Some(code) = ex_code {
        if !cleaned.contains(&code) {
            format!("[code={code}] {cleaned}")
        } else {
            cleaned
        }
    } else if let Some(code) = status_code {
        if !cleaned.contains(code) {
            format!("[HTTP {code}] {cleaned}")
        } else {
            cleaned
        }
    } else {
        cleaned
    };
    truncate_chars(&prefixed, 80)
}

/// Final safety net applied on `EventBus::log`: removes any leaked URLs and
/// replaces raw rustls/tungstenite EOF jargon in free-form log lines.
pub fn sanitize_console_message(msg: &str) -> String {
    let mut s = strip_urls(msg);
    if s.contains("peer closed connection without sending TLS close_notify") {
        s = s.replace(
            "peer closed connection without sending TLS close_notify",
            "对端主动断开（EOF）",
        );
    }
    s = s
        .replace("读取失败：IO error: 对端主动断开（EOF）", "对端主动断开（EOF）")
        .replace("IO error: 对端主动断开（EOF）", "对端主动断开（EOF）");
    collapse_and_trim_punctuation(&s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex, RwLock};

    #[test]
    fn live_status_from_rest_only() {
        assert_eq!(live_status(true, false), "connected");
        assert_eq!(live_status(true, true), "connected");
        assert_eq!(live_status(false, true), "error");
        assert_eq!(live_status(false, false), "connecting");
        assert_ne!(live_status(true, false), live_status(false, true));
        assert_ne!(live_status(false, true), live_status(false, false));
    }

    #[test]
    fn console_formatting_helpers_are_consistent() {
        // Registered venues match registry display_name; unknown IDs pass through verbatim.
        assert_eq!(exchange_label("lighter_robinhood"), "RH Lighter");
        assert_eq!(exchange_label("arcus"), "Arcus");
        assert_eq!(exchange_label("entropy"), "Entropy");
        for venue in crate::venues::all() {
            assert_eq!(exchange_label(venue.id()), venue.display_name());
            assert!(!venue.display_name().is_empty());
        }
        assert_eq!(exchange_label("unknown_dex"), "unknown_dex");
        assert_eq!(exchange_label(""), "");

        // short_id exact boundary at 16 vs 17 chars, whitespace trim, 0x / 0X prefixes, UTF-8 safety.
        assert_eq!(short_id(""), "-");
        assert_eq!(short_id("   \t\n "), "-");
        assert_eq!(short_id("  abc  "), "#abc");
        assert_eq!(short_id("562954146404342"), "#562954146404342");
        assert_eq!(short_id("e394ef1516284e61"), "#e394ef1516284e61"); // exact 16 chars
        assert_eq!(short_id("e394ef1516284e619"), "#e394ef15"); // 17 chars -> first 8
        assert_eq!(short_id("732e6442-abaf-458b-b48e-3e7fcfcab00b"), "#732e6442");
        assert_eq!(short_id("0x12345678901234"), "#0x12345678901234"); // exact 16 chars with 0x
        assert_eq!(short_id("0xe2c8d780363681e8191155688e8f8326"), "#0xe2c8d780");
        assert_eq!(short_id("0XE2C8D780363681E8191155688E8F8326"), "#0XE2C8D780");
        // Multi-byte UTF-8: >16 bytes but <=16 chars stays intact; >16 chars truncates on char boundary.
        assert_eq!(short_id("策略一二三四五六"), "#策略一二三四五六");
        assert_eq!(short_id("策略一二三四五六七八九十甲乙丙丁戊"), "#策略一二三四五六");
        assert_eq!(short_id("0x策略一二三四五六七八九十甲乙丙"), "#0x策略一二三四五六");

        // strategy_tag trimming and empty cases.
        assert_eq!(
            strategy_tag("e4b1d5c1-9b1a-48e5-9cd4-c2a55874e928", "QNT套利"),
            "QNT套利(#e4b1d5c1)"
        );
        assert_eq!(
            strategy_tag("e4b1d5c1-9b1a-48e5-9cd4-c2a55874e928", "  QNT套利  "),
            "QNT套利(#e4b1d5c1)"
        );
        assert_eq!(
            strategy_tag("e4b1d5c1-9b1a-48e5-9cd4-c2a55874e928", ""),
            "#e4b1d5c1"
        );
        assert_eq!(
            strategy_tag("e4b1d5c1-9b1a-48e5-9cd4-c2a55874e928", "   \t "),
            "#e4b1d5c1"
        );
        assert_eq!(strategy_tag("", "QNT套利"), "QNT套利(-)");
    }

    #[test]
    fn fmt_num_handles_boundaries_negatives_and_non_finite() {
        assert_eq!(fmt_num(f64::NAN), "NaN");
        assert_eq!(fmt_num(f64::INFINITY), "inf");
        assert_eq!(fmt_num(f64::NEG_INFINITY), "-inf");

        assert_eq!(fmt_num(0.0), "0");
        assert_eq!(fmt_num(-0.0), "0");
        assert_eq!(fmt_num(-1e-9), "0");
        assert_eq!(fmt_num(1e-9), "0");
        assert_eq!(fmt_num(0.0000004), "0");
        assert_eq!(fmt_num(-0.0000004), "0");

        assert_eq!(fmt_num(91.36089999999999), "91.3609");
        assert_eq!(fmt_num(0.1 + 0.2), "0.3");
        assert_eq!(fmt_num(1000.0), "1000");
        assert_eq!(fmt_num(-42.0), "-42");
        assert_eq!(fmt_num(0.000001), "0.000001");
        assert_eq!(fmt_num(-0.000001), "-0.000001");
        assert_eq!(fmt_num(1.2345678), "1.234568");
        assert_eq!(fmt_num(-1.2345678), "-1.234568");
        assert_eq!(fmt_num(1.500000), "1.5");
        assert_eq!(fmt_num(-0.050000), "-0.05");
    }

    #[test]
    fn fmt_price_or_qty_preserves_sub_1e4_values() {
        assert_eq!(fmt_price_or_qty(36.19000000000001), "36.19");
        assert_eq!(fmt_price_or_qty(0.00000012), "0.00000012");
        assert_eq!(fmt_price_or_qty(0.0000001), "0.0000001");
        assert_eq!(fmt_price_or_qty(0.00000010000000001), "0.0000001");
        assert_eq!(fmt_price_or_qty(0.0), "0");
        assert_eq!(fmt_price_or_qty(-0.0), "0");
        assert_eq!(fmt_price_or_qty(f64::NAN), "NaN");
        assert_eq!(fmt_price_or_qty(f64::INFINITY), "inf");
        assert_eq!(fmt_price_or_qty(f64::NEG_INFINITY), "-inf");
    }

    #[test]
    fn parse_finite_f64_and_f64_from_boundaries() {
        // Valid JSON numbers and strings (including whitespace padding, negative, scientific).
        assert_eq!(parse_finite_f64(&serde_json::json!(0)), Some(0.0));
        assert_eq!(parse_finite_f64(&serde_json::json!(-42.25)), Some(-42.25));
        assert_eq!(parse_finite_f64(&serde_json::json!("  42.5 \n\t")), Some(42.5));
        assert_eq!(parse_finite_f64(&serde_json::json!("-3.5e2")), Some(-350.0));
        assert_eq!(parse_finite_f64(&serde_json::json!("1E-5")), Some(1e-5));
        assert_eq!(parse_finite_f64(&serde_json::json!("-0.0")), Some(-0.0));
        assert_eq!(parse_finite_f64(&serde_json::json!(f64::MAX)), Some(f64::MAX));
        assert_eq!(parse_finite_f64(&serde_json::json!(f64::MIN)), Some(f64::MIN));

        // Non-finite, overflow, and non-numeric rejections.
        for bad in [
            serde_json::json!("NaN"),
            serde_json::json!("-NaN"),
            serde_json::json!("Infinity"),
            serde_json::json!("-Infinity"),
            serde_json::json!("inf"),
            serde_json::json!("-inf"),
            serde_json::json!("1e309"),
            serde_json::json!("-1e309"),
            serde_json::json!("1,000"),
            serde_json::json!(""),
            serde_json::json!("   "),
            serde_json::json!("abc"),
            serde_json::Value::Null,
            serde_json::json!(true),
            serde_json::json!(false),
            serde_json::json!([1]),
            serde_json::json!({"a": 1}),
        ] {
            assert_eq!(parse_finite_f64(&bad), None, "should reject {bad:?}");
            assert_eq!(f64_from(&bad), 0.0, "f64_from should default to 0.0 for {bad:?}");
        }

        assert_eq!(f64_from(&serde_json::json!(-12.75)), -12.75);
        assert_eq!(f64_from(&serde_json::json!(" 99.5 ")), 99.5);
    }

    #[test]
    fn lock_and_rwlock_recover_normal_and_poisoned() {
        let m = Arc::new(Mutex::new(10i32));
        assert_eq!(*lock_recover(&m), 10);

        let m_clone = Arc::clone(&m);
        let _ = std::thread::spawn(move || {
            let mut g = m_clone.lock().unwrap_or_else(|e| e.into_inner());
            *g = 42;
            panic!("intentional poison");
        })
        .join();
        assert!(m.is_poisoned());
        assert_eq!(*lock_recover(&m), 42);

        let rw = Arc::new(RwLock::new(7i32));
        assert_eq!(*read_recover(&rw), 7);
        *write_recover(&rw) = 11;
        assert_eq!(*read_recover(&rw), 11);

        let rw_clone = Arc::clone(&rw);
        let _ = std::thread::spawn(move || {
            let mut g = rw_clone.write().unwrap_or_else(|e| e.into_inner());
            *g = 99;
            panic!("intentional rwlock poison");
        })
        .join();
        assert!(rw.is_poisoned());
        assert_eq!(*read_recover(&rw), 99);
        *write_recover(&rw) = 100;
        assert_eq!(*read_recover(&rw), 100);
    }

    #[test]
    fn now_ms_returns_monotonic_epoch_millis() {
        let t1 = now_ms();
        let t2 = now_ms();
        assert!(t1 > 1_700_000_000_000, "expected modern epoch ms, got {t1}");
        assert!(t2 >= t1);
    }

    #[test]
    fn strip_urls_handles_all_schemes_order_and_delimiters() {
        assert_eq!(strip_urls("no url here"), "no url here");
        assert_eq!(strip_urls("https://example.com/a/b"), "");
        // ws:// appears BEFORE https:// — kills .min() -> .max() mutant in find_next_url.
        assert_eq!(
            strip_urls("a ws://one.io/s b https://two.io/h c http://three.io d wss://four.io"),
            "a  b  c  d "
        );
        // Delimiters terminate URL stripping cleanly without eating following text.
        assert_eq!(
            strip_urls("(https://a.io/x), [http://b.io/y]; {wss://c.io/z}，ws://d.io/w。ok"),
            "(), []; {}，。ok"
        );
        assert_eq!(
            strip_urls("\"https://a.io\" 'http://b.io'（https://c.io）、https://d.io；end"),
            "\"\" ''（）、；end"
        );
    }

    #[test]
    fn extract_status_code_respects_digit_boundaries() {
        for code in ["429", "401", "403", "500", "502", "503", "504", "400", "404"] {
            assert_eq!(extract_status_code(code), Some(code));
            assert_eq!(extract_status_code(&format!("HTTP {code} error")), Some(code));
            assert_eq!(extract_status_code(&format!("status={code}")), Some(code));
        }
        // Adjacent digits must NOT match as HTTP status codes.
        assert_eq!(extract_status_code("order 14290 failed"), None);
        assert_eq!(extract_status_code("id=4041"), None);
        assert_eq!(extract_status_code("id=1404"), None);
        assert_eq!(extract_status_code("price 50000"), None);
    }

    #[test]
    fn extract_exchange_code_parses_formats_and_length_bounds() {
        assert_eq!(extract_exchange_code("{\"code\": -2019, \"msg\": \"x\"}"), Some("-2019".into()));
        assert_eq!(extract_exchange_code("err code=ERR_123456789012"), Some("ERR_123456789012".into())); // 16 chars
        assert_eq!(extract_exchange_code("err code=ERR_1234567890123"), None); // 17 chars rejected
        assert_eq!(extract_exchange_code("CODE: 'E-42'"), Some("E-42".into()));
        assert_eq!(extract_exchange_code("code="), None);
        assert_eq!(extract_exchange_code("no code here"), None);
    }

    #[test]
    fn collapse_and_trim_punctuation_is_strictly_idempotent_0489fcd() {
        // Multi-pass cases where a single pass fails to reach the fixed point (commit 0489fcd).
        let cases = [
            ("a : () , b", "a ， b"),
            ("::: () ::", ""),
            ("：，：： hello ： , （） ;", "hello"),
            ("foo\r\n\t:: bar：：baz", "foo : bar：baz"),
            ("：：：a：,b: ，c：，d()（）::", "a，b，c，d"),
        ];
        for (input, expected) in cases {
            let once = collapse_and_trim_punctuation(input);
            let twice = collapse_and_trim_punctuation(&once);
            assert_eq!(once, expected, "input={input:?}");
            assert_eq!(once, twice, "not idempotent for input={input:?}");
        }
    }

    #[test]
    fn truncate_chars_boundaries_and_utf8_safety() {
        assert_eq!(truncate_chars("abcde", 5), "abcde"); // exact boundary: no ellipsis
        assert_eq!(truncate_chars("abcdef", 5), "abcde…"); // boundary + 1
        assert_eq!(truncate_chars("中文测试🚀!", 5), "中文测试🚀…");
        assert_eq!(truncate_chars("中文测试🚀", 5), "中文测试🚀");
        assert_eq!(truncate_chars("", 0), "");
        assert_eq!(truncate_chars("a", 0), "…");
    }

    #[test]
    fn sanitize_error_strips_urls_and_translates_common_errors() {
        // EOF variants
        for eof in [
            "读取失败：IO error: peer closed connection without sending TLS close_notify: https://docs.rs/rustls/latest/rustls/manual/_03_howto/index.html#unexpected-eof",
            "unexpected EOF while reading",
            "unexpected-eof",
            "connection reset by peer",
            "broken pipe",
            "connection aborted",
            "connection closed normally",
        ] {
            assert_eq!(sanitize_error(eof), "对端主动断开（EOF）", "eof={eof}");
        }

        // Timeout variants
        for to in ["request timed out after 5s", "read timeout", "deadline has elapsed"] {
            assert_eq!(sanitize_error(to), "请求超时", "to={to}");
        }

        // Rate limit
        assert_eq!(sanitize_error("HTTP 429 Too Many Requests for https://api.example.com/v1"), "触发限频（429）");
        assert_eq!(sanitize_error("rate limit exceeded"), "触发限频（429）");

        // Auth (401 / 403 / keywords)
        assert_eq!(sanitize_error("HTTP 401 Unauthorized"), "鉴权失败（401）");
        assert_eq!(sanitize_error("HTTP 403 Forbidden"), "鉴权失败（403）");
        assert_eq!(sanitize_error("invalid signature"), "鉴权失败（401）");
        assert_eq!(sanitize_error("forbidden resource"), "鉴权失败（401）");

        // 5xx server errors
        assert_eq!(sanitize_error("HTTP 500 Internal"), "交易所服务异常（500）");
        assert_eq!(sanitize_error("HTTP 502 Bad Gateway"), "交易所服务异常（502）");
        assert_eq!(sanitize_error("HTTP 503 Unavailable"), "交易所服务异常（503）");
        assert_eq!(sanitize_error("HTTP 504 Gateway Error"), "交易所服务异常（504）");
        assert_eq!(sanitize_error("bad gateway upstream"), "交易所服务异常（5xx）");
        assert_eq!(sanitize_error("service unavailable"), "交易所服务异常（5xx）");

        // DNS & connection refused
        assert_eq!(sanitize_error("failed to lookup address"), "DNS 解析失败");
        assert_eq!(sanitize_error("dns error resolving host"), "DNS 解析失败");
        assert_eq!(sanitize_error("name or service not known"), "DNS 解析失败");
        assert_eq!(sanitize_error("nodename nor servname provided"), "DNS 解析失败");
        assert_eq!(sanitize_error("tcp connection refused"), "连接被拒绝");

        // Post-only reject (and negative test killing && -> ||)
        assert_eq!(sanitize_error("badAloPxRejected: post only"), "挂单穿盘被拒");
        assert_eq!(sanitize_error("order would immediately match"), "挂单穿盘被拒");
        assert_eq!(sanitize_error("post only order rejected"), "挂单穿盘被拒");
        assert_eq!(sanitize_error("post-only rejected"), "挂单穿盘被拒");
        assert_eq!(sanitize_error("post only accepted"), "post only accepted");

        // Insufficient margin/balance/fund (and negative test killing && -> ||)
        assert_eq!(sanitize_error("insufficient margin for order"), "保证金不足");
        assert_eq!(sanitize_error("insufficient balance"), "保证金不足");
        assert_eq!(sanitize_error("insufficient funds"), "保证金不足");
        assert_eq!(sanitize_error("insufficient data"), "insufficient data");

        // Reduce-only reject/invalid/error (and negative test killing && -> ||)
        assert_eq!(sanitize_error("reduce only order rejected"), "只减仓校验未通过");
        assert_eq!(sanitize_error("reduceOnly invalid qty"), "只减仓校验未通过");
        assert_eq!(sanitize_error("reduce_only error"), "只减仓校验未通过");
        assert_eq!(sanitize_error("reduce_only ok"), "reduce_only ok");

        // Stacked prefix stripping & empty fallback
        assert_eq!(
            sanitize_error("读取失败：IO error: WebSocket protocol error: custom failure"),
            "custom failure"
        );
        assert_eq!(sanitize_error(""), "未知网络异常");
        assert_eq!(sanitize_error("https://api.example.com/v1"), "未知网络异常");
        assert_eq!(sanitize_error("IO error:   "), "未知网络异常");

        // 80-char boundary & UTF-8 truncation
        let exact_80 = "中".repeat(80);
        assert_eq!(sanitize_error(&exact_80), exact_80);
        let over_80 = "中".repeat(85);
        assert_eq!(sanitize_error(&over_80), format!("{}…", "中".repeat(80)));

        // Console message exact sanitization
        let msg = sanitize_console_message(
            "[公共 WS] RH Lighter 复用流断开：读取失败：IO error: peer closed connection without sending TLS close_notify: https://docs.rs/rustls/latest/rustls/manual/_03_howto/index.html#unexpected-eof，1s 后重连",
        );
        assert_eq!(
            msg,
            "[公共 WS] RH Lighter 复用流断开：对端主动断开（EOF），1s 后重连"
        );
    }
}

#[cfg(test)]
mod prop_tests {
    use proptest::prelude::*;

    use super::{
        collapse_and_trim_punctuation, f64_from, fmt_num, parse_finite_f64,
        sanitize_console_message, sanitize_error, short_id,
    };

    proptest! {
        #[test]
        fn prop_parse_finite_f64_accepts_finite_and_rejects_invalid(
            x in -1e12f64..1e12f64,
            bad in prop_oneof![
                Just(serde_json::json!("NaN")),
                Just(serde_json::json!("-NaN")),
                Just(serde_json::json!("Infinity")),
                Just(serde_json::json!("-Infinity")),
                Just(serde_json::json!("inf")),
                Just(serde_json::json!("-inf")),
                Just(serde_json::json!("1e309")),
                Just(serde_json::json!("1,000")),
                Just(serde_json::json!("")),
                Just(serde_json::json!("   ")),
                Just(serde_json::json!("abc")),
                Just(serde_json::Value::Null),
                Just(serde_json::json!(true)),
                Just(serde_json::json!(false)),
                Just(serde_json::json!([])),
                Just(serde_json::json!({})),
            ],
        ) {
            let from_num = parse_finite_f64(&serde_json::json!(x));
            prop_assert!(from_num.is_some());
            prop_assert!((from_num.unwrap() - x).abs() <= 1e-6 * x.abs().max(1.0));
            let padded = format!("  {x} \t");
            let from_str = parse_finite_f64(&serde_json::json!(padded));
            prop_assert!(from_str.is_some());
            prop_assert!((from_str.unwrap() - x).abs() <= 1e-6 * x.abs().max(1.0));
            prop_assert_eq!(parse_finite_f64(&bad), None);
            prop_assert_eq!(f64_from(&bad), 0.0);
        }

        #[test]
        fn p24_f64_from_always_finite(
            x in -1e12f64..1e12f64,
            bad in prop_oneof![
                Just(serde_json::json!("NaN")),
                Just(serde_json::json!("-NaN")),
                Just(serde_json::json!("Infinity")),
                Just(serde_json::json!("-Infinity")),
                Just(serde_json::json!("inf")),
                Just(serde_json::json!("-inf")),
                Just(serde_json::Value::Null),
                Just(serde_json::json!("not_a_number")),
            ],
        ) {
            let out_num = f64_from(&serde_json::json!(x));
            prop_assert!(out_num.is_finite());
            prop_assert!((out_num - x).abs() <= 1e-6 * x.abs().max(1.0));

            let out_str = f64_from(&serde_json::json!(x.to_string()));
            prop_assert!(out_str.is_finite());
            prop_assert!((out_str - x).abs() <= 1e-6 * x.abs().max(1.0));

            prop_assert_eq!(f64_from(&bad), 0.0);
        }

        #[test]
        fn prop_fmt_num_invariants(v in -1e9f64..1e9f64) {
            let s = fmt_num(v);
            prop_assert!(!s.is_empty());
            prop_assert_ne!(s.as_str(), "-0");
            prop_assert!(!s.ends_with('.'));
            if s.contains('.') {
                prop_assert!(!s.ends_with('0'), "trailing zero after decimal in {}", s);
            }
            let parsed: f64 = s.parse().expect("fmt_num of finite f64 must parse back");
            prop_assert!(parsed.is_finite());
            prop_assert!(
                (parsed - v).abs() <= 5e-7 + 1e-12 * v.abs(),
                "fmt_num({}) = {} drifted too far", v, s
            );
        }

        #[test]
        fn prop_short_id_utf8_safe_and_bounded(
            raw in "[\\u{4e00}-\\u{9fa5}a-zA-Z0-9 _xX-]{0,40}"
        ) {
            let out = short_id(&raw);
            if raw.trim().is_empty() {
                prop_assert_eq!(out, "-");
            } else {
                prop_assert!(out.starts_with('#'));
                prop_assert!(out.chars().count() <= 17);
            }
        }

        #[test]
        fn prop_collapse_and_trim_punctuation_idempotent(
            raw in "[\\u{4e00}-\\u{9fa5}a-zA-Z0-9 :：,，;()（）\\r\\n\\t]{0,60}"
        ) {
            let once = collapse_and_trim_punctuation(&raw);
            let twice = collapse_and_trim_punctuation(&once);
            prop_assert_eq!(once, twice);
        }

        #[test]
        fn prop_console_sanitizer_never_leaks_urls(
            prefix in "[a-zA-Z0-9_ ]{0,20}",
            scheme in prop_oneof![Just("https://"), Just("http://"), Just("wss://"), Just("ws://")],
            host in r"[a-z]{3,10}\.[a-z]{2,4}",
            path in "[a-z0-9/_-]{1,20}",
        ) {
            let raw = format!("{prefix} {scheme}{host}/{path}，1s 后重连");
            let clean = sanitize_console_message(&raw);
            prop_assert!(!clean.contains("https://"));
            prop_assert!(!clean.contains("http://"));
            prop_assert!(!clean.contains("wss://"));
            prop_assert!(!clean.contains("ws://"));
        }

        #[test]
        fn prop_sanitize_error_idempotent_no_urls_and_utf8_safe(
            head in "[\\u{4e00}-\\u{9fa5}a-zA-Z0-9 _:-]{0,40}",
            scheme in prop_oneof![Just("https://"), Just("http://"), Just("wss://"), Just("ws://")],
            host in r"[a-z]{3,10}\.[a-z]{2,4}",
            path in "[a-z0-9/_#?-]{1,30}",
            tail in "[\\u{4e00}-\\u{9fa5}a-zA-Z0-9 _，。]{0,40}",
        ) {
            let raw = format!("{head} {scheme}{host}/{path} {tail}");
            let err_clean = sanitize_error(&raw);
            prop_assert!(!err_clean.is_empty());
            prop_assert!(!err_clean.contains("http://"));
            prop_assert!(!err_clean.contains("https://"));
            prop_assert!(!err_clean.contains("ws://"));
            prop_assert!(!err_clean.contains("wss://"));
            prop_assert!(err_clean.chars().count() <= 81);

            let msg1 = sanitize_console_message(&raw);
            let msg2 = sanitize_console_message(&msg1);
            prop_assert_eq!(msg1.clone(), msg2);
            prop_assert!(!msg1.contains("http://"));
            prop_assert!(!msg1.contains("https://"));
            prop_assert!(!msg1.contains("ws://"));
            prop_assert!(!msg1.contains("wss://"));
        }
    }
}
