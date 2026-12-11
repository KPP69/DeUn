//! Unified venue error type with explicit pre-send vs unknown-outcome semantics.
//!
//! Callers decide whether an order must be reconciled via
//! [`VenueError::pre_send`], never by matching free-form error text.

/// Standard result alias returned by venue trait methods.
pub type VenueResult<T> = Result<T, VenueError>;

/// Unified error type shared by every exchange driver.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum VenueError {
    /// No live connection to the exchange.
    #[error("未连接")]
    NotConnected,
    /// Exchange explicitly refused the request before acting on it.
    #[error("交易所拒绝：{msg}")]
    Rejected { code: Option<i64>, msg: String },
    /// Exchange rate-limited the request (HTTP 429) before acting on it.
    #[error("请求过于频繁：{msg}")]
    RateLimited { code: Option<i64>, msg: String },
    /// Request may have reached the exchange, but outcome is unknown
    /// (timeout, dropped connection, unreadable response) — must reconcile.
    #[error("结果未知，需对账：{0}")]
    UnknownOutcome(String),
    /// The venue does not implement this operation.
    #[error("该交易所暂不支持：{0}")]
    Unsupported(&'static str),
    /// Transport failure (connect, DNS, TLS, non-2xx, body read).
    #[error("传输失败：{0}")]
    Transport(String),
}

impl VenueError {
    /// Local validation or exchange refusal without a numeric error code.
    pub fn rejected(msg: impl Into<String>) -> Self {
        Self::Rejected {
            code: None,
            msg: msg.into(),
        }
    }

    /// Transport-level failure.
    pub fn transport(msg: impl Into<String>) -> Self {
        Self::Transport(msg.into())
    }

    /// Operation not supported by this venue.
    pub fn unsupported(op: &'static str) -> Self {
        Self::Unsupported(op)
    }

    /// True only when the error proves the request was NOT acted on by the
    /// exchange (so callers must NOT reconcile). Every other variant means
    /// the outcome is unknown and requires reconciliation.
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

/// Canonical exchange sentinel string for "no such order" on status queries.
pub const UNKNOWN_OID: &str = "unknownOid";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pre_send_only_for_definite_not_sent() {
        assert!(VenueError::NotConnected.pre_send());
        assert!(
            VenueError::Rejected {
                code: Some(1001),
                msg: "bad params".to_string()
            }
            .pre_send()
        );
        assert!(VenueError::unsupported("order").pre_send());
        assert!(
            VenueError::RateLimited {
                code: Some(-1003),
                msg: "Too many requests".to_string()
            }
            .pre_send()
        );
        assert!(!VenueError::UnknownOutcome("timeout".to_string()).pre_send());
        assert!(!VenueError::transport("reset").pre_send());
    }
}
