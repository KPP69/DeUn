//! Venue capability flags, rate-limit metadata, and credential form schemas.
//!
//! Centralizing capability flags and `max_orders_per_min` here keeps venue
//! metadata in a single source of truth and eliminates hardcoded exchange-name
//! match arms in the strategy layer's rate guard.

use serde::{Deserialize, Serialize};

/// Capabilities and operational limits a venue supports.
///
/// Exposed to both backend routing/rate-guards and the frontend schema.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VenueCapabilities {
    pub trading: bool,
    pub trigger_orders: bool,
    pub account_ws: bool,
    pub set_leverage: bool,
    /// True when the venue supports submitting orders/cancels over private WS RPC.
    pub ws_trading: bool,
    /// True when the venue only operates in isolated margin mode (e.g. Entropy HIP-3).
    pub isolated_margin_only: bool,
    /// Per-account order submission rate limit (orders per minute) for strategy
    /// rate guards (e.g. HL/Entropy = 120, Lighter/RH = 30). `None` uses the
    /// strategy default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_orders_per_min: Option<u32>,
}

/// One credential field declared once by each venue and shared by backend
/// validation and frontend form rendering.
#[derive(Clone, Copy, Debug)]
pub struct CredentialField {
    pub key: &'static str,
    pub label: &'static str,
    pub secret: bool,
    pub required: bool,
    pub kind: CredentialKind,
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub forbidden: &'static [i64],
    pub hint: Option<&'static str>,
}

/// Input kind of a [`CredentialField`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CredentialKind {
    Text,
    Number,
}

/// Numeric bound violation returned by [`check_number_bounds`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumberViolation {
    BelowMin,
    AboveMax,
    Forbidden,
}

/// Validate a numeric credential field against its declared bounds.
pub fn check_number_bounds(value: i64, field: &CredentialField) -> Option<NumberViolation> {
    if field.kind != CredentialKind::Number {
        return None;
    }
    if let Some(min) = field.min
        && value < min
    {
        return Some(NumberViolation::BelowMin);
    }
    if let Some(max) = field.max
        && value > max
    {
        return Some(NumberViolation::AboveMax);
    }
    if field.forbidden.contains(&value) {
        return Some(NumberViolation::Forbidden);
    }
    None
}

/// Wire shape of a [`CredentialField`] sent to the frontend account form.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VenueSchemaField {
    pub key: &'static str,
    pub label: &'static str,
    /// `"text"` | `"password"` | `"number"`.
    pub kind: &'static str,
    pub required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<i64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub forbidden: Vec<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<&'static str>,
}

impl From<&CredentialField> for VenueSchemaField {
    fn from(f: &CredentialField) -> Self {
        Self {
            key: f.key,
            label: f.label,
            kind: if f.secret {
                "password"
            } else if f.kind == CredentialKind::Number {
                "number"
            } else {
                "text"
            },
            required: f.required,
            min: f.min,
            max: f.max,
            forbidden: f.forbidden.to_vec(),
            hint: f.hint,
        }
    }
}

/// Wire shape of one venue's account-form schema sent to the frontend.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VenueSchema {
    pub id: &'static str,
    pub name: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol_prefix: Option<&'static str>,
    pub supports_trading: bool,
    pub capabilities: VenueCapabilities,
    pub fields: Vec<VenueSchemaField>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_number_bounds_checks_range_then_forbidden() {
        let field = CredentialField {
            key: "api_key_index",
            label: "API Key Index",
            secret: false,
            required: true,
            kind: CredentialKind::Number,
            min: Some(2),
            max: Some(254),
            forbidden: &[157],
            hint: None,
        };
        assert_eq!(check_number_bounds(1, &field), Some(NumberViolation::BelowMin));
        assert_eq!(check_number_bounds(255, &field), Some(NumberViolation::AboveMax));
        assert_eq!(
            check_number_bounds(157, &field),
            Some(NumberViolation::Forbidden)
        );
        assert_eq!(check_number_bounds(10, &field), None);
    }

    #[test]
    fn venue_capabilities_omits_none_rate_limit_field() {
        let cap = VenueCapabilities {
            trading: true,
            ..Default::default()
        };
        let json = serde_json::to_string(&cap).unwrap();
        assert!(json.contains("\"trading\":true"));
        assert!(!json.contains("maxOrdersPerMin"));

        let cap_with_limit = VenueCapabilities {
            trading: true,
            max_orders_per_min: Some(120),
            ..Default::default()
        };
        let json2 = serde_json::to_string(&cap_with_limit).unwrap();
        assert!(json2.contains("\"maxOrdersPerMin\":120"));
    }
}
