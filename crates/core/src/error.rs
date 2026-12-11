//! Unified venue error type with explicit pre-send vs unknown-outcome semantics
//! and strongly-typed rejection reasons ([`RejectReason`]).
//!
//! Callers decide whether an order must be reconciled via
//! [`VenueError::pre_send`] and classify rejections via
//! [`VenueError::reject_reason`], never by matching free-form error text.

/// Standard result alias returned by venue trait methods.
pub type VenueResult<T> = Result<T, VenueError>;

/// Strongly-typed classification for exchange and local pre-send rejections.
///
/// Every venue driver maps its verified official error codes / verbatim messages
/// into one of these variants; unrecognized errors MUST map to [`RejectReason::Unknown`]
/// while preserving the full original `code` and `msg`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RejectReason {
    /// Rate limit exceeded (`429` / `418` / WS rate limit).
    RateLimited,
    /// Insufficient margin or available balance.
    InsufficientMargin,
    /// Order notional value or base quantity below exchange minimum.
    MinNotional,
    /// Single-symbol restriction (OI cap, oracle/price protection band,
    /// after-hours trading bound, max position/margin tier, frozen/halted market).
    SymbolRestricted,
    /// Post-Only / ALO order would have immediately matched.
    PostOnlyCrossed,
    /// Reduce-only order rejected.
    ReduceOnlyRejected,
    /// Order not found (`unknownOid` / HTTP 404 / `ORDER_NOT_FOUND`).
    OrderNotFound,
    /// Local parameter/precision validation failure or invalid nonce/params.
    InvalidParams,
    /// Unclassified exchange rejection (original `code` and `msg` preserved).
    Unknown,
}

/// Unified error type shared by every exchange driver.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum VenueError {
    /// No live connection to the exchange.
    #[error("未连接")]
    NotConnected,
    /// Exchange explicitly refused the request before acting on it.
    #[error("交易所拒绝：{msg}")]
    Rejected {
        code: Option<i64>,
        reason: RejectReason,
        msg: String,
    },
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
    /// Unclassified exchange refusal without a numeric error code.
    pub fn rejected(msg: impl Into<String>) -> Self {
        Self::Rejected {
            code: None,
            reason: RejectReason::Unknown,
            msg: msg.into(),
        }
    }

    /// Exchange refusal with explicit optional numeric code and strongly-typed [`RejectReason`].
    pub fn rejected_with(
        code: Option<i64>,
        reason: RejectReason,
        msg: impl Into<String>,
    ) -> Self {
        Self::Rejected {
            code,
            reason,
            msg: msg.into(),
        }
    }

    /// Local parameter/precision validation failure or invalid request parameter.
    pub fn invalid_params(msg: impl Into<String>) -> Self {
        Self::Rejected {
            code: None,
            reason: RejectReason::InvalidParams,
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

    /// Strongly-typed rejection reason for `RateLimited` and `Rejected` errors;
    /// returns `None` for non-rejection errors (`NotConnected`, `UnknownOutcome`,
    /// `Unsupported`, `Transport`).
    pub fn reject_reason(&self) -> Option<RejectReason> {
        match self {
            Self::RateLimited { .. } => Some(RejectReason::RateLimited),
            Self::Rejected { reason, .. } => Some(*reason),
            Self::NotConnected
            | Self::UnknownOutcome(_)
            | Self::Unsupported(_)
            | Self::Transport(_) => None,
        }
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
                reason: RejectReason::InvalidParams,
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

    #[test]
    fn reject_reason_and_helpers_work() {
        assert_eq!(
            VenueError::rejected("raw").reject_reason(),
            Some(RejectReason::Unknown)
        );
        assert_eq!(
            VenueError::invalid_params("bad qty").reject_reason(),
            Some(RejectReason::InvalidParams)
        );
        assert_eq!(
            VenueError::rejected_with(Some(21706), RejectReason::MinNotional, "too small")
                .reject_reason(),
            Some(RejectReason::MinNotional)
        );
        assert_eq!(
            VenueError::RateLimited {
                code: Some(429),
                msg: "429".to_string()
            }
            .reject_reason(),
            Some(RejectReason::RateLimited)
        );
        assert_eq!(VenueError::NotConnected.reject_reason(), None);
        assert_eq!(VenueError::UnknownOutcome("timeout".into()).reject_reason(), None);
        assert_eq!(VenueError::unsupported("op").reject_reason(), None);
        assert_eq!(VenueError::transport("reset").reject_reason(), None);
    }
}
