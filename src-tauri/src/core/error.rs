//! Unified venue error type with pre-send classification.
//! Callers decide "was it sent?" with [`VenueError::pre_send`],
//! never by matching error text.

pub type VenueResult<T> = Result<T, VenueError>;

/// Unified venue error type. Callers decide "was it sent?" with
/// [`VenueError::pre_send`], never by matching error text.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum VenueError {
    /// No live connection to the exchange.
    #[error("未连接")]
    NotConnected,
    /// The exchange explicitly refused the request before acting on
    /// it (bad params, insufficient margin, unknown order for a
    /// cancel): definitely NOT sent.
    #[error("交易所拒绝：{msg}")]
    Rejected {
        /// Exchange error code, when the exchange gave one.
        code: Option<i64>,
        msg: String,
    },
    /// The exchange rate-limited the request (HTTP 429): definitely
    /// NOT sent — the request was refused before acting. Pre-send,
    /// like `Rejected`; the caller reports it instead of reconciling.
    #[error("请求过于频繁：{msg}")]
    RateLimited { code: Option<i64>, msg: String },
    /// The request was sent (or may have been sent) but no usable
    /// answer came back — timeout, transport failure, unreadable
    /// response. The outcome on the exchange is UNKNOWN: the caller
    /// must reconcile by querying the order, never guess filled or
    /// failed. Only write paths produce this; reads produce
    /// `Transport` / `Rejected` instead.
    #[error("结果未知，需对账：{0}")]
    UnknownOutcome(String),
    /// The venue does not implement this capability yet.
    #[error("该交易所暂不支持：{0}")]
    Unsupported(&'static str),
    /// Transport failure talking to the exchange (connect, DNS, TLS,
    /// non-2xx, unreadable body). The outcome is unknown.
    #[error("传输失败：{0}")]
    Transport(String),
}

impl VenueError {
    /// Exchange refusal without an exchange error code — the common
    /// case (local validation, missing credentials, unknown order).
    /// Carries no code; use the struct literal only when the
    /// exchange actually gave one.
    pub fn rejected(msg: impl Into<String>) -> Self {
        Self::Rejected {
            code: None,
            msg: msg.into(),
        }
    }

    pub fn transport(msg: impl Into<String>) -> Self {
        Self::Transport(msg.into())
    }

    pub fn rate_limited(code: Option<i64>, msg: impl Into<String>) -> Self {
        Self::RateLimited {
            code,
            msg: msg.into(),
        }
    }

    pub fn unsupported(op: &'static str) -> Self {
        Self::Unsupported(op)
    }

    /// True only when the error proves the request was NOT sent (or
    /// was rejected before acting): the caller must NOT reconcile.
    /// Every other variant means the outcome is unknown — the caller
    /// must query the exchange.
    pub fn pre_send(&self) -> bool {
        matches!(
            self,
            VenueError::NotConnected
                | VenueError::Rejected { .. }
                | VenueError::RateLimited { .. }
                | VenueError::Unsupported(_)
        )
    }
}

/// The exchange's exact "no such order" signal (orderStatus
/// `"status": "unknownOid"`). The single source of truth for the
/// "this order does not exist" decision: producers return it,
/// consumers match on it, and nothing else may invent the string.
pub const UNKNOWN_OID: &str = "unknownOid";

/// Single-source-of-truth classification of exchange/execution order errors.
/// Strategy engines, rate guards, and rescue ladders MUST match on this enum
/// instead of duplicating substring tables.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderErrorKind {
    RateLimited,
    InsufficientMargin,
    MinNotional,
    SymbolRestricted,
    PostOnlyCrossed,
    Hard,
}

/// True when `code` appears in `haystack` without being embedded inside a
/// longer numeric literal (e.g., `"429"` must not match `"429.50"`, `"$418"`, or `"184290123"`).
pub(crate) fn contains_code_token(haystack: &str, code: &str) -> bool {
    let bytes = haystack.as_bytes();
    let code_bytes = code.as_bytes();
    if code_bytes.is_empty() || code_bytes.len() > bytes.len() {
        return false;
    }
    let starts_with_digit = code_bytes[0].is_ascii_digit();
    let mut i = 0usize;
    while let Some(rel) = haystack[i..].find(code) {
        let start = i + rel;
        let end = start + code_bytes.len();
        let left_ok = if start == 0 {
            true
        } else {
            let prev = bytes[start - 1];
            if starts_with_digit {
                !prev.is_ascii_alphanumeric()
                    && prev != b'_'
                    && prev != b'.'
                    && prev != b'-'
                    && prev != b'$'
            } else {
                !prev.is_ascii_alphanumeric() && prev != b'_'
            }
        };
        let right_ok = if end >= bytes.len() {
            true
        } else {
            let next = bytes[end];
            !next.is_ascii_alphanumeric()
                && next != b'_'
                && !(next == b'.' && bytes.get(end + 1).is_some_and(|b| b.is_ascii_digit()))
        };
        if left_ok && right_ok {
            return true;
        }
        i = start + 1;
    }
    false
}

/// Classify an order error string from any supported venue (Hyperliquid,
/// Lighter, RH Lighter, Entropy, Arcus, Arch, PopDEX) or local execution checks.
pub fn classify_order_error(err: &str) -> OrderErrorKind {
    let lower = err.to_ascii_lowercase();
    if contains_code_token(&lower, "429")
        || contains_code_token(&lower, "418")
        || contains_code_token(&lower, "23000")
        || contains_code_token(&lower, "-32001")
        || contains_code_token(&lower, "-32002")
        || contains_code_token(&lower, "50009")
        || contains_code_token(&lower, "50011")
        || contains_code_token(&lower, "10800")
        || contains_code_token(&lower, "10801")
        || contains_code_token(&lower, "10802")
        || lower.contains("http 418")
        || lower.contains("rate limit")
        || lower.contains("rate_limit")
        || lower.contains("ratelimit")
        || lower.contains("too many requests")
        || lower.contains("quota exhausted")
        || lower.contains("too_many_nonces")
        || lower.contains("too_many_orders")
        || err.contains("请求过于频繁")
        || err.contains("限流")
        || err.contains("频率超限")
    {
        return OrderErrorKind::RateLimited;
    }
    if contains_code_token(&lower, "-2019")
        || contains_code_token(&lower, "11305")
        || contains_code_token(&lower, "12300")
        || contains_code_token(&lower, "12301")
        || contains_code_token(&lower, "13211")
        || lower.contains("insufficient margin")
        || lower.contains("insufficient_margin")
        || lower.contains("margin_canceled")
        || lower.contains("insufficient balance")
        || lower.contains("insufficient available")
        || lower.contains("not enough margin")
        || lower.contains("insufficient collateral")
        || lower.contains("margin is insufficient")
        || lower.contains("exceeds available margin")
        || err.contains("保证金不足")
        || err.contains("余额不足")
        || err.contains("可用保证金不足")
        || err.contains("超过账户可用保证金")
        || err.contains("可用保证金未知或不足")
    {
        return OrderErrorKind::InsufficientMargin;
    }
    if lower.contains("minimum value")
        || lower.contains("min notional")
        || lower.contains("min_notional")
        || lower.contains("notional too small")
        || contains_code_token(&lower, "-4164")
        || lower.contains("notional must be no smaller than")
        || lower.contains("min_quote_amount")
        || lower.contains("min quote amount")
        || lower.contains("min_base_amount")
        || (lower.contains("order value")
            && (lower.contains("min")
                || lower.contains("small")
                || lower.contains("below")
                || lower.contains("less")
                || lower.contains("insufficient")
                || lower.contains("at least")
                || lower.contains("too low")))
        || lower.contains("minordernotional")
        || lower.contains("below minimum")
        || err.contains("订单名义价值低于")
        || err.contains("下单数量低于最小值")
    {
        return OrderErrorKind::MinNotional;
    }
    if lower.contains("badalopx")
        || lower.contains("post only order would have immediately matched")
        || lower.contains("post_only_has_match")
        || lower.contains("canceled-post-only")
        || lower.contains("would_match")
        || lower.contains("would match")
        || lower.contains("would immediately match")
        || err.contains("挂单穿盘被拒")
        || ((lower.contains("post-only")
            || lower.contains("post_only")
            || lower.contains("post only"))
            && (lower.contains("cross")
                || lower.contains("match")
                || lower.contains("take")
                || lower.contains("cancel")
                || lower.contains("reject")
                || lower.contains("book")
                || lower.contains("immediately")))
        || (contains_code_token(&lower, "alo")
            && (lower.contains("reject") || lower.contains("cross") || lower.contains("match")))
    {
        return OrderErrorKind::PostOnlyCrossed;
    }
    if lower.contains("order price too far from oracle")
        || lower.contains("open interest")
        || lower.contains("exceed margin tier limit")
        || lower.contains("no liquidity available for market order")
        || contains_code_token(&lower, "21753")
        || contains_code_token(&lower, "21638")
        || lower.contains("too far from the index price")
        || lower.contains("fill_will_exceed_trading_bound")
        || lower.contains("position_limit")
        || lower.contains("price_limit")
        || lower.contains("no_quote")
        || lower.contains("maker_capacity")
        || lower.contains("halted")
        || lower.contains("market_closed")
        || lower.contains("bad_size")
        || err.contains("盘后交易价格限制")
    {
        return OrderErrorKind::SymbolRestricted;
    }
    OrderErrorKind::Hard
}

/// True when an error indicates an exchange after-hours / trading-bound price cap.
pub fn is_trading_bound_error(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("fill_will_exceed_trading_bound")
        || lower.contains("trading_bound")
        || err.contains("盘后交易价格限制")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pre_send_only_for_definite_not_sent() {
        assert!(VenueError::NotConnected.pre_send());
        assert!(VenueError::Rejected {
            code: Some(1001),
            msg: "bad params".to_string()
        }
        .pre_send());
        assert!(VenueError::unsupported("order").pre_send());
        assert!(VenueError::RateLimited {
            code: Some(-1003),
            msg: "Too many requests.".to_string()
        }
        .pre_send());
        assert!(!VenueError::UnknownOutcome("timeout".to_string()).pre_send());
        assert!(!VenueError::transport("reset").pre_send());
    }

    #[test]
    fn classify_order_error_covers_all_5_venues_and_local_checks() {
        // RateLimited (Hyperliquid/Lighter/RH Lighter/Entropy/Arcus)
        for s in [
            "HTTP 429 Too Many Requests",
            "HTTP 418 IP banned",
            "RATE_LIMIT_EXCEEDED",
            "Arcus 请求过于频繁",
            "Lighter 触发限流",
        ] {
            assert_eq!(classify_order_error(s), OrderErrorKind::RateLimited, "case: {s}");
        }
        // InsufficientMargin
        for s in [
            "Insufficient margin to place order.",
            "code -2019: Margin is insufficient",
            "Lighter: not enough margin",
            "Arcus: insufficient collateral",
            "账户保证金不足",
            "可用保证金不足",
        ] {
            assert_eq!(classify_order_error(s), OrderErrorKind::InsufficientMargin, "case: {s}");
        }
        // MinNotional
        for s in [
            "Order must have minimum value of $10.",
            "code -4164: Notional must be no smaller than 5.0",
            "Lighter: min_quote_amount violated",
            "Lighter: min_base_amount",
            "order value too small",
            "order value below minimum",
            "订单名义价值低于交易所最小值",
        ] {
            assert_eq!(classify_order_error(s), OrderErrorKind::MinNotional, "case: {s}");
        }
        // PostOnlyCrossed
        for s in [
            "Post only order would have immediately matched",
            "post_only order rejected: would cross book",
            "post-only canceled",
            "badAloPxRejected",
        ] {
            assert_eq!(classify_order_error(s), OrderErrorKind::PostOnlyCrossed, "case: {s}");
        }
        // SymbolRestricted (including Arcus FILL_WILL_EXCEED_TRADING_BOUND & after-hours bound)
        for s in [
            "Arcus 拒单: FILL_WILL_EXCEED_TRADING_BOUND",
            "超出 Arcus 盘后交易价格限制",
            "Order price too far from oracle.",
            "Open interest cap reached",
            "Lighter error 21753: price too far from the index price",
            "Lighter error 21638",
            "No liquidity available for market order",
        ] {
            assert_eq!(classify_order_error(s), OrderErrorKind::SymbolRestricted, "case: {s}");
        }
        // Hard errors (must NOT be misclassified as transient or symbol-limited)
        for s in [
            "Invalid signature",
            "invalid margin mode",
            "Unknown API key",
            "Internal server error",
            "nonce too low",
            "post_only not supported",
            "invalid order_type: post_only",
            "failed to compute order value signature",
        ] {
            assert_eq!(classify_order_error(s), OrderErrorKind::Hard, "case: {s}");
        }
    }

    mod prop_tests {
        use super::*;
        use proptest::prelude::*;

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(512))]

            #[test]
            fn prop_classify_order_error_deterministic_and_case_insensitive_ascii(
                prefix in "[a-zA-Z0-9 _:.-]{0,16}",
                suffix in "[a-zA-Z0-9 _:.-]{0,16}",
                kind_idx in 0usize..5,
            ) {
                let (token, expected) = match kind_idx {
                    0 => ("RATE_LIMIT", OrderErrorKind::RateLimited),
                    1 => ("Insufficient Margin", OrderErrorKind::InsufficientMargin),
                    2 => ("min_quote_amount", OrderErrorKind::MinNotional),
                    3 => ("FILL_WILL_EXCEED_TRADING_BOUND", OrderErrorKind::SymbolRestricted),
                    _ => ("INVALID_SIGNATURE_XYZ", OrderErrorKind::Hard),
                };
                // Avoid accidental keyword collisions in random prefix/suffix
                let clean_pre = prefix.replace("429", "999").replace("418", "888").replace("2019", "1111");
                let clean_suf = suffix.replace("429", "999").replace("418", "888").replace("2019", "1111");
                let msg = format!("{clean_pre} {token} {clean_suf}");
                let got = classify_order_error(&msg);
                let got_lower = classify_order_error(&msg.to_ascii_lowercase());
                let got_upper = classify_order_error(&msg.to_ascii_uppercase());
                prop_assert_eq!(got, got_lower);
                prop_assert_eq!(got, got_upper);
                if kind_idx < 4 {
                    prop_assert_eq!(got, expected);
                }
            }
        }
    }

    #[test]
    fn classify_order_error_numeric_codes_require_boundaries() {
        assert_eq!(
            classify_order_error("price 429.50 out of range"),
            OrderErrorKind::Hard
        );
        assert_eq!(
            classify_order_error("oid 184290123 not found"),
            OrderErrorKind::Hard
        );
        assert_eq!(
            classify_order_error("qty 0.0429 invalid step"),
            OrderErrorKind::Hard
        );
        assert_eq!(
            classify_order_error("status=429"),
            OrderErrorKind::RateLimited
        );
        assert_eq!(
            classify_order_error("code: 429"),
            OrderErrorKind::RateLimited
        );
        assert_eq!(
            classify_order_error("order id 21753001 rejected"),
            OrderErrorKind::Hard
        );
        assert_eq!(
            classify_order_error("code 21753: restricted"),
            OrderErrorKind::SymbolRestricted
        );
        assert_eq!(
            classify_order_error("HTTP 429."),
            OrderErrorKind::RateLimited
        );
        assert_eq!(
            classify_order_error("status 429. Please retry"),
            OrderErrorKind::RateLimited
        );
        assert_eq!(
            classify_order_error("code: -2019."),
            OrderErrorKind::InsufficientMargin
        );
        assert_eq!(
            classify_order_error("429.50"),
            OrderErrorKind::Hard
        );
        assert_eq!(
            classify_order_error("order-2019 rejected"),
            OrderErrorKind::Hard
        );
        assert_eq!(
            classify_order_error("cloid-4164 invalid"),
            OrderErrorKind::Hard
        );
        assert_eq!(
            classify_order_error("0x429a"),
            OrderErrorKind::Hard
        );
    }

    #[test]
    fn classify_order_error_all_7_venues_and_negative_boundaries() {
        let cases: &[(&str, OrderErrorKind)] = &[
            // RateLimited across Hyperliquid, Lighter, RH Lighter, Entropy, Arcus, Arch, PopDEX
            ("code 418 teapot rate limit", OrderErrorKind::RateLimited),
            ("Lighter error 23000: too many requests", OrderErrorKind::RateLimited),
            ("RH Lighter RPC -32001 rate limited", OrderErrorKind::RateLimited),
            ("Entropy RPC -32002 throttled", OrderErrorKind::RateLimited),
            ("Arch error 50009", OrderErrorKind::RateLimited),
            ("Arch error 50011", OrderErrorKind::RateLimited),
            ("PopDEX code 10800", OrderErrorKind::RateLimited),
            ("PopDEX code 10801", OrderErrorKind::RateLimited),
            ("PopDEX code 10802", OrderErrorKind::RateLimited),
            ("Arcus: quota exhausted", OrderErrorKind::RateLimited),
            ("Arch: TOO_MANY_NONCES", OrderErrorKind::RateLimited),
            ("PopDEX: TOO_MANY_ORDERS", OrderErrorKind::RateLimited),
            // InsufficientMargin across venues
            ("Hyperliquid: INSUFFICIENT_MARGIN", OrderErrorKind::InsufficientMargin),
            ("Arcus: MARGIN_CANCELED", OrderErrorKind::InsufficientMargin),
            ("PopDEX code 11305", OrderErrorKind::InsufficientMargin),
            ("PopDEX code 12300", OrderErrorKind::InsufficientMargin),
            ("PopDEX code 12301", OrderErrorKind::InsufficientMargin),
            ("PopDEX code 13211", OrderErrorKind::InsufficientMargin),
            // SymbolRestricted across venues
            ("Arch: POSITION_LIMIT exceeded", OrderErrorKind::SymbolRestricted),
            ("Arch: PRICE_LIMIT breached", OrderErrorKind::SymbolRestricted),
            ("Arcus: NO_QUOTE available", OrderErrorKind::SymbolRestricted),
            ("Arcus: MAKER_CAPACITY reached", OrderErrorKind::SymbolRestricted),
            ("PopDEX: market HALTED", OrderErrorKind::SymbolRestricted),
            ("PopDEX: MARKET_CLOSED", OrderErrorKind::SymbolRestricted),
            ("PopDEX: BAD_SIZE", OrderErrorKind::SymbolRestricted),
            // Negative false-positive boundary tests (must classify as Hard)
            ("minimum order is $418", OrderErrorKind::Hard),
            ("price 418.25 rejected", OrderErrorKind::Hard),
            ("order 1130500 not found", OrderErrorKind::Hard),
            ("request id 108001 failed", OrderErrorKind::Hard),
            ("invalid_limit parameter", OrderErrorKind::Hard),
            ("size mismatch on cancel", OrderErrorKind::Hard),
        ];

        for (msg, expected) in cases {
            assert_eq!(
                classify_order_error(msg),
                *expected,
                "unexpected classification for: {msg}"
            );
        }

        // Direct contains_code_token boundary check
        assert!(!contains_code_token("$418", "418"));
        assert!(!contains_code_token("418.25", "418"));
        assert!(contains_code_token("status 418", "418"));
    }

}
