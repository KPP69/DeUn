//! Unified network transport: shared HTTP client pool, read-only retry,
//! one-shot write helper, URL query redaction, proxy resolution, and TLS WS.

pub mod http;
pub mod proxy;
pub mod ws;

pub use http::{
    http_error, is_retryable_http_error, read_json, redact_url_query, reset_http_client, send_read,
    send_write, shared_http_client,
};
