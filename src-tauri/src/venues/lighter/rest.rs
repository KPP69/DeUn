//! Lighter / RH Lighter account REST sync, balance/position parsing, and
//! fallback polling (private account WS and WS trading live in `account_ws.rs` / `order.rs`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::Value;

use super::{LighterAdapter, LighterNetwork, Snapshot};
use crate::core::error::{VenueError, VenueResult};
use crate::core::types::{LivePosition, Order, OrderInfo, OrderRequest, TradeInfo};
use crate::core::util::{f64_from, parse_finite_f64};
use crate::venues::ExchangeAdapter;

/// Priority lane for Lighter REST requests under the 60s shared rate budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestPriority {
    /// Routine reads, account polls, new entries, leverage updates (capped at 35 req/min).
    Normal,
    /// Reduce-only closes, orphan rescues, cancels, and safety nonce re-syncs (can use the reserved 15 req/min).
    Safety,
}

/// Process-wide 60s sliding-window REST rate budget for Lighter (50 total: 35 normal + 15 safety reserved).
#[derive(Debug)]
pub(crate) struct LighterRateBudget {
    window: Duration,
    total_cap: usize,
    reserved_safety: usize,
    timestamps: Mutex<VecDeque<Instant>>,
}

impl LighterRateBudget {
    pub(crate) fn new(window: Duration, total_cap: usize, reserved_safety: usize) -> Self {
        Self {
            window,
            total_cap,
            reserved_safety: reserved_safety.min(total_cap),
            timestamps: Mutex::new(VecDeque::new()),
        }
    }

    /// Fail-fast acquisition (never sleeps while holding any nonce lock).
    pub(crate) fn try_acquire_at(&self, priority: RequestPriority, now: Instant) -> bool {
        let mut q = self.timestamps.lock().unwrap_or_else(|e| e.into_inner());
        while let Some(&front) = q.front() {
            if now.saturating_duration_since(front) >= self.window {
                q.pop_front();
            } else {
                break;
            }
        }
        let limit = match priority {
            RequestPriority::Normal => self.total_cap.saturating_sub(self.reserved_safety),
            RequestPriority::Safety => self.total_cap,
        };
        if q.len() >= limit {
            return false;
        }
        q.push_back(now);
        true
    }

    pub(crate) fn try_acquire(&self, priority: RequestPriority) -> bool {
        self.try_acquire_at(priority, Instant::now())
    }
}

fn lighter_rest_budget_for(network: LighterNetwork) -> &'static LighterRateBudget {
    static MAINNET_BUDGET: OnceLock<LighterRateBudget> = OnceLock::new();
    static ROBINHOOD_BUDGET: OnceLock<LighterRateBudget> = OnceLock::new();
    let cell = match network {
        LighterNetwork::Mainnet => &MAINNET_BUDGET,
        LighterNetwork::Robinhood => &ROBINHOOD_BUDGET,
    };
    cell.get_or_init(|| LighterRateBudget::new(Duration::from_secs(60), 50, 15))
}

pub(super) fn u64_from(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// Shared Lighter position-object parser used by REST `/api/v1/account` and
/// private WS `account_all_positions` (both snapshot and incremental frames).
///
/// Returns `Err` when `position` is missing/non-finite, `Ok(None)` when flat (`0`),
/// or `Ok(Some((pos, opt_upnl)))`. `cum_funding_usd` is always `None` because
/// Lighter's `total_funding_paid_out` is a lifetime inverted-sign metric.
pub(super) fn parse_lighter_position(
    p: &Value,
    symbol: String,
) -> Result<Option<(LivePosition, Option<f64>)>, String> {
    let Some(qty_raw) = parse_finite_f64(&p["position"]) else {
        return Err(format!("Lighter 持仓数量格式异常：position={}", p["position"]));
    };
    if qty_raw == 0.0 {
        return Ok(None);
    }
    let sign = p["sign"]
        .as_i64()
        .unwrap_or(if qty_raw >= 0.0 { 1 } else { -1 });
    let qty = qty_raw.abs();
    let entry = f64_from(&p["avg_entry_price"]);
    let value = f64_from(&p["position_value"]);
    let mark = if qty > 0.0 && value != 0.0 {
        let m = value / qty;
        if m.is_finite() { m } else { entry }
    } else {
        entry
    };
    let opt_upnl = parse_finite_f64(&p["unrealized_pnl"]);
    let upnl = opt_upnl.unwrap_or(0.0);
    let liq_px = crate::core::market::opt_f64(&p["liquidation_price"]).filter(|v| *v > 0.0);
    let imf_bps =
        crate::core::market::opt_f64(&p["initial_margin_fraction"]).filter(|v| *v > 0.0);
    let margin_used = crate::core::market::opt_f64(&p["allocated_margin"])
        .filter(|v| *v > 0.0)
        .or_else(|| {
            imf_bps
                .map(|imf| (qty * mark) * imf / 10_000.0)
                .filter(|v| v.is_finite() && *v > 0.0)
        });
    let is_isolated = p["margin_mode"].as_i64().map(|m| m == 1);
    let leverage = crate::core::market::opt_f64(&p["leverage"])
        .filter(|v| *v > 0.0)
        .or_else(|| {
            imf_bps
                .map(|imf| 10_000.0 / imf)
                .filter(|v| v.is_finite() && *v > 0.0)
        });
    Ok(Some((
        LivePosition {
            symbol,
            side: if sign >= 0 {
                "long".to_string()
            } else {
                "short".to_string()
            },
            qty,
            entry_price: entry,
            mark_price: mark,
            unrealized_pnl: upnl,
            liquidation_price: liq_px,
            margin_used,
            is_isolated,
            leverage,
            cum_funding_usd: None,
        },
        opt_upnl,
    )))
}

/// Parse the market list from a `GET /api/v1/orderBooks` response, lenient
/// about the wire shape: the outer list is `order_books` (snake_case) on
/// the live API, with `orderBooks` accepted as a fallback. Only active
/// perpetual markets are kept (`market_type == "perp"` when present,
/// `status == "active"` when present). Returns symbol -> market_id.
fn parse_order_books(v: &Value) -> Result<Vec<(String, u64)>, String> {
    let list = v
        .get("order_books")
        .or_else(|| v.get("orderBooks"))
        .and_then(|l| l.as_array())
        .ok_or_else(|| {
            let keys: Vec<&str> = v
                .as_object()
                .map(|o| o.keys().map(|k| k.as_str()).collect())
                .unwrap_or_default();
            format!("no order_books/orderBooks array in response (top-level keys: {keys:?})")
        })?;
    let mut out = Vec::new();
    for m in list {
        if let Some(t) = m.get("market_type").and_then(|t| t.as_str()) {
            if t != "perp" {
                continue;
            }
        }
        if let Some(s) = m.get("status").and_then(|s| s.as_str()) {
            if s != "active" {
                continue;
            }
        }
        let Some(sym) = m.get("symbol").and_then(|s| s.as_str()) else {
            continue;
        };
        let Some(mid) = m.get("market_id").and_then(u64_from) else {
            continue;
        };
        out.push((sym.to_string(), mid));
    }
    Ok(out)
}

/// Validate a `GET /api/v1/apikeys` response against the local signer's expected
/// `(api_key_index, key_type, public_key)`. Fail-closed: rejects revoked ECDSA
/// sentinel (`0x02` + 64 zero chars), empty/all-zero keys, missing slot,
/// `key_type` mismatch, or case-insensitive public-key mismatch.
pub(crate) fn verify_apikeys_response(
    v: &Value,
    expected_api_key_index: i32,
    expected_key_type: u8,
    expected_public_key: &str,
) -> Result<(), String> {
    let list = v
        .get("api_keys")
        .and_then(|a| a.as_array())
        .ok_or_else(|| "Lighter /api/v1/apikeys 响应缺少 api_keys 列表".to_string())?;
    let entry = list
        .iter()
        .find(|item| item.get("api_key_index").and_then(|n| n.as_i64()) == Some(i64::from(expected_api_key_index)))
        .ok_or_else(|| {
            format!("Lighter 链上未找到 API Key #{expected_api_key_index}，已阻断下单")
        })?;

    let raw_pk = entry
        .get("public_key")
        .and_then(|s| s.as_str())
        .map(str::trim)
        .unwrap_or("");
    let stripped_pk = raw_pk
        .strip_prefix("0x")
        .or_else(|| raw_pk.strip_prefix("0X"))
        .unwrap_or(raw_pk);
    let revoked_stripped = super::sign::REVOKED_ECDSA_PUBLIC_KEY
        .strip_prefix("0x")
        .unwrap_or(super::sign::REVOKED_ECDSA_PUBLIC_KEY);
    if stripped_pk.eq_ignore_ascii_case(revoked_stripped) {
        return Err(format!(
            "Lighter API Key #{expected_api_key_index} 已被吊销（revoked sentinel），已阻断下单"
        ));
    }
    if stripped_pk.is_empty() || stripped_pk.bytes().all(|b| b == b'0') {
        return Err(format!(
            "Lighter API Key #{expected_api_key_index} 公钥为空或全零，已阻断下单"
        ));
    }

    let remote_key_type = entry.get("key_type").and_then(|k| k.as_u64());
    match (expected_key_type, remote_key_type) {
        (super::sign::KEY_TYPE_ECDSA, Some(1)) => {}
        (super::sign::KEY_TYPE_SCHNORR_LEGACY, Some(0) | None) => {}
        (_, actual) => {
            return Err(format!(
                "Lighter API Key #{expected_api_key_index} 密钥类型不匹配（本地 key_type={expected_key_type}，链上={actual:?}），已阻断下单"
            ));
        }
    }

    let expected_stripped = expected_public_key
        .trim()
        .strip_prefix("0x")
        .or_else(|| expected_public_key.trim().strip_prefix("0X"))
        .unwrap_or(expected_public_key.trim());
    if !stripped_pk.eq_ignore_ascii_case(expected_stripped) {
        return Err(format!(
            "Lighter API Key #{expected_api_key_index} 公钥与链上注册不匹配，已阻断下单"
        ));
    }
    Ok(())
}

impl LighterAdapter {
    pub(crate) fn publish_live(&self, _source: &str) {
        let snap = self.snapshot.lock().unwrap_or_else(|e| e.into_inner()).clone();
        self.base.publish_ws_or_rest_live(crate::venues::common::LiveSnapshotPayload {
            equity_usd: snap.equity,
            available_usd: Some(snap.available),
            pnl_usd: snap.pnl,
            currency: self.network.currency().to_string(),
            positions: snap.positions,
        });
    }

    pub(crate) fn patch_live_status(&self, source: Option<&'static str>) {
        self.base.patch_live_status_with(source, |s| self.publish_live(s));
    }

    /// REST state changed: record it and republish (error path patches in-place
    /// so fill-derived `live.positions` are never clobbered).
    fn set_rest(&self, ok: bool, rtt: Option<Duration>) {
        self.base.set_rest_with(ok, rtt, |s| self.publish_live(s));
    }
    pub(crate) fn symbol_for(&self, market_id: u64) -> String {
        if let Some(sym) = self
            .catalog
            .as_ref()
            .and_then(|c| c.symbol_for_market_id(&self.id, market_id))
        {
            return sym;
        }
        self.symbols
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&market_id)
            .cloned()
            .unwrap_or_else(|| format!("market-{market_id}"))
    }

    fn has_market_mapping(&self) -> bool {
        self.catalog
            .as_ref()
            .is_some_and(|c| c.has_rows_for(&self.id))
            || !self
                .symbols
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
    }
    /// Resolve BTC/ETH market ids from the public market list. Market ids
    /// differ between deployments and over time, so they are never hardcoded.
    async fn fetch_markets(&self) -> Result<(), String> {
        self.acquire_rest_budget(RequestPriority::Normal)
            .map_err(|e| e.to_string())?;
        let url = format!("{}/api/v1/orderBooks", self.network.rest_base());
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(|e| format!("Lighter 盘口请求失败：{e}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            self.cool_down.note_read_http_status(status);
            return Err(format!("lighter orderBooks returned HTTP {status}"));
        }
        let text = resp
            .text()
            .await
            .map_err(|e| format!("Lighter 盘口读取失败：{}", crate::net::http_error(&e)))?;
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            format!(
                "Lighter 盘口响应不是有效 JSON（{e}）；内容：{}",
                crate::venues::common::sanitize_http_error_body(&text, 500)
            )
        })?;
        let parsed = parse_order_books(&v).map_err(|e| {
            format!(
                "lighter orderBooks: {e}; body: {}",
                crate::venues::common::sanitize_http_error_body(&text, 500)
            )
        })?;
        let mut names = HashMap::new();
        for (sym, mid) in parsed {
            names.entry(mid).or_insert(sym);
        }
        if names.is_empty() {
            return Err(format!(
                "lighter market list has no active perps; body: {}",
                crate::venues::common::sanitize_http_error_body(&text, 500)
            ));
        }
        *self.symbols.lock().unwrap_or_else(|e| e.into_inner()) = names;
        Ok(())
    }
    /// One REST read of the public account endpoint.
    async fn fetch_account(&self) -> Result<(Snapshot, HashSet<String>), String> {
        self.acquire_rest_budget(RequestPriority::Normal)
            .map_err(|e| e.to_string())?;
        let url = format!(
            "{}/api/v1/account?by=index&value={}",
            self.network.rest_base(),
            self.account_index
        );
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(|e| format!("Lighter 账户请求失败：{e}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            self.cool_down.note_read_http_status(status);
            return Err(format!("lighter account returned HTTP {status}"));
        }
        let v: Value = resp
            .json()
            .await
            .map_err(|e| format!("账户响应解析失败：{e}"))?;
        let Some(acc) = v["accounts"].as_array().and_then(|a| a.first()) else {
            return Err(format!("Lighter 账户 {} 不存在", self.account_index));
        };
        let (equity, available, pnl, positions, unknown_upnl_symbols) = self.parse_account(acc)?;
        Ok((
            Snapshot {
                equity,
                available,
                pnl,
                positions,
            },
            unknown_upnl_symbols,
        ))
    }
    /// Parse one `/api/v1/account` account object (pure except
    /// for the market-id -> symbol lookup): equity, available, PnL
    /// and the kept positions. The account object carries no
    /// `unrealized_pnl` (verified live 2026-11-27 against mainnet
    /// accounts 0-13), so PnL is summed from the kept positions:
    /// a kept position without the field makes the sum
    /// untrustworthy and PnL is `None`; no positions at all is a
    /// real zero (`Some(0.0)`). A future account-level field, if
    /// one ever appears, is ignored on purpose.
    #[allow(clippy::type_complexity)]
    fn parse_account(
        &self,
        acc: &Value,
    ) -> Result<(f64, f64, Option<f64>, Vec<LivePosition>, HashSet<String>), String> {
        let equity = parse_finite_f64(&acc["total_asset_value"]).ok_or_else(|| {
            format!(
                "Lighter 账户权益格式异常：total_asset_value={}",
                acc["total_asset_value"]
            )
        })?;
        let available = parse_finite_f64(&acc["available_balance"]).ok_or_else(|| {
            format!(
                "Lighter 账户可用余额格式异常：available_balance={}",
                acc["available_balance"]
            )
        })?;
        let mut positions = Vec::new();
        let mut unknown_upnl_symbols = HashSet::new();
        let mut pnl_sum = 0.0;
        let mut pnl_known = true;
        let list = acc["positions"]
            .as_array()
            .ok_or_else(|| "Lighter 账户数据缺少 positions 数组".to_string())?;
        for p in list {
            let symbol = p["symbol"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
                .or_else(|| u64_from(&p["market_id"]).map(|id| self.symbol_for(id)))
                .unwrap_or_default();
            let Some((pos, opt_upnl)) = parse_lighter_position(p, symbol)? else {
                continue;
            };
            if pos.symbol.trim().is_empty() {
                return Err(format!(
                    "Lighter 非零持仓缺少有效 symbol 字段：qty={} market_id={}",
                    pos.qty, p["market_id"]
                ));
            }
            match opt_upnl {
                Some(v) => pnl_sum += v,
                None => {
                    pnl_known = false;
                    unknown_upnl_symbols.insert(pos.symbol.clone());
                }
            }
            positions.push(pos);
        }
        Ok((
            equity,
            available,
            pnl_known.then_some(pnl_sum),
            positions,
            unknown_upnl_symbols,
        ))
    }

    pub(crate) async fn poll_account_force(&self) {
        self.poll_account_inner(true).await;
    }

    fn apply_polled_snapshot(
        &self,
        snap: Snapshot,
        unknown_upnl_symbols: HashSet<String>,
        force: bool,
        started: Instant,
    ) -> bool {
        let payload = crate::venues::common::LiveSnapshotPayload {
            equity_usd: snap.equity,
            available_usd: Some(snap.available),
            pnl_usd: snap.pnl,
            currency: self.network.currency().to_string(),
            positions: snap.positions,
        };
        self.base.apply_polled_snapshot(
            &self.snapshot,
            payload,
            force,
            started,
            |prev| (prev.positions.clone(), prev.pnl),
            |dst, positions, pnl_usd, held_sticky| {
                dst.equity = snap.equity;
                dst.available = snap.available;
                dst.pnl = pnl_usd;
                dst.positions = positions.to_vec();
                if !held_sticky {
                    super::account_ws::set_ws_unknown_upnl_symbols(
                        &self.account_id,
                        unknown_upnl_symbols,
                    );
                }
            },
        )
    }

    async fn poll_account_inner(&self, force: bool) {
        self.base
            .poll_account_with(
                "Lighter",
                force,
                || self.fetch_account(),
                |(snap, unknown_upnl_symbols), started| {
                    self.apply_polled_snapshot(snap, unknown_upnl_symbols, force, started);
                },
                || self.set_rest(false, None),
            )
            .await;
    }

    /// Unified REST reconciliation loop (`reconcile/`): healthy WS → 20s reconciliation,
    /// degraded WS → 1.05s takeover (rate-limit safe), `wake_sync` coalesced across 5s grace.
    async fn rest_loop(&self) {
        if self.should_fetch_markets() {
            if let Err(e) = self.fetch_markets().await {
                self.log(
                    "warn",
                    format!("[REST] {} 市场列表读取失败，持仓可能显示市场编号：{e}", self.account_tag()),
                );
            }
        }
        crate::reconcile::run_account_reconcile_loop(
            crate::reconcile::AccountReconcileLoop::from_base(&self.base),
            || self.ws_healthy(),
            |force| async move {
                if self.should_fetch_markets() {
                    if let Err(e) = self.fetch_markets().await {
                        self.log(
                            "warn",
                            format!("[REST] {} 市场列表重试读取失败，持仓可能显示市场编号：{e}", self.account_tag()),
                        );
                    }
                }
                self.poll_account_inner(force).await;
            },
            || async {
                if self.check_cool().is_err() {
                    return;
                }
                let _ = crate::reconcile::sync_open_orders_for_adapter(
                    self,
                    &self.orders,
                    self.sync.as_deref(),
                    &self.bus,
                    &self.account_id,
                )
                .await;
            },
        )
        .await;
    }
    /// Return `true` only when market mappings are missing and not in cool-down.
    fn should_fetch_markets(&self) -> bool {
        !self.has_market_mapping() && self.check_cool().is_ok()
    }
    /// Classify a Lighter `{code, message}` error envelope.
    /// `418 | 429 | 23000` (or rate-limit message) maps to `RateLimited` + cool-down;
    /// `500..=599` on write paths maps to `UnknownOutcome` + cool-down (never `Rejected`
    /// with `pre_send() == true`).
    fn classify_envelope_err(&self, code: Option<i64>, msg: String, is_write: bool) -> VenueError {
        let msg = crate::venues::common::sanitize_http_error_body(&msg, 200);
        let lower = msg.to_ascii_lowercase();
        let is_rate_limited = matches!(code, Some(418 | 429 | 23000))
            || lower.contains("too many requests")
            || lower.contains("rate limit");
        if is_rate_limited {
            let status = if code == Some(418) {
                reqwest::StatusCode::IM_A_TEAPOT
            } else {
                reqwest::StatusCode::TOO_MANY_REQUESTS
            };
            if is_write {
                self.cool_down.note_http_status(status, false);
            } else {
                self.cool_down.note_read_http_status(status);
            }
            return VenueError::RateLimited { code, msg };
        }
        if let Some(c @ (408 | 409 | 425)) = code {
            if is_write {
                return VenueError::UnknownOutcome(format!(
                    "Lighter 接口返回不确定状态（code {c}：{msg}），订单状态未知"
                ));
            }
            return VenueError::transport(format!("Lighter 接口返回异常状态（code {c}：{msg}）"));
        }
        if let Some(c @ 500..=599) = code {
            if is_write {
                let status = reqwest::StatusCode::from_u16(c as u16)
                    .unwrap_or(reqwest::StatusCode::INTERNAL_SERVER_ERROR);
                self.cool_down.note_http_status(status, true);
                return VenueError::UnknownOutcome(format!(
                    "Lighter 接口返回服务端错误（code {c}：{msg}），订单状态未知"
                ));
            }
            return VenueError::transport(format!("Lighter 接口返回服务端错误（code {c}：{msg}）"));
        }
        VenueError::Rejected { code, msg }
    }

    /// The `{code, message}` envelope with cool-down & write-path 5xx `UnknownOutcome`.
    fn check_code_ok(&self, v: &Value, is_write: bool) -> VenueResult<()> {
        match v.get("code").and_then(|c| c.as_i64()) {
            Some(200) | None => {
                if let Some(err_val) = v.get("error").filter(|e| !e.is_null()) {
                    let msg = match err_val.as_str() {
                        Some(s) if s.trim().is_empty() => return Ok(()),
                        Some(s) => s.to_string(),
                        None => err_val.to_string(),
                    };
                    return Err(self.classify_envelope_err(None, msg, is_write));
                }
                Ok(())
            }
            Some(code) => {
                let msg = v["message"]
                    .as_str()
                    .unwrap_or("Lighter 接口返回错误")
                    .to_string();
                Err(self.classify_envelope_err(Some(code), msg, is_write))
            }
        }
    }
    /// Parse a response body as JSON, enforcing the
    /// `{code, message}` envelope. 429/5xx notes the cool-down
    /// before the error is returned.
    async fn json_body(&self, resp: reqwest::Response) -> VenueResult<Value> {
        let status = resp.status();
        self.cool_down.note_read_http_status(status);
        let text = resp
            .text()
            .await
            .map_err(|e| crate::net::http_error(&e))
            .map_err(VenueError::transport)?;
        if !status.is_success() {
            return Err(match super::order::map_order_error(status, &text) {
                VenueError::UnknownOutcome(msg) => VenueError::transport(msg),
                other => other,
            });
        }
        let v: Value = serde_json::from_str(&text)
            .map_err(|e| VenueError::transport(format!("Lighter 响应不是有效 JSON（{e}）")))?;
        self.check_code_ok(&v, false)?;
        Ok(v)
    }
    /// One authenticated GET (order reads): the Authorization header
    /// carries a fresh auth token from the DLL. A token failure is
    /// pre-send (the read was never sent).
    pub(crate) fn acquire_rest_budget(&self, priority: RequestPriority) -> VenueResult<()> {
        if lighter_rest_budget_for(self.network).try_acquire(priority) {
            Ok(())
        } else {
            Err(VenueError::rate_limited(
                None,
                "Lighter 本地 60s REST 配额已满，稍后重试",
            ))
        }
    }

    pub(crate) async fn authed_get_with_priority(
        &self,
        path: &str,
        priority: RequestPriority,
    ) -> VenueResult<Value> {
        match priority {
            RequestPriority::Safety => self.check_cool_risk_reducing()?,
            RequestPriority::Normal => self.check_cool()?,
        }
        self.acquire_rest_budget(priority)?;
        let token = self
            .signer
            .auth_token_async()
            .await
            .map_err(VenueError::rejected)?;
        let url = format!("{}{}", self.network.rest_base(), path);
        let resp =
            crate::net::send_read(|| self.http().get(&url).header("Authorization", token.clone()))
                .await
                .map_err(VenueError::transport)?;
        self.json_body(resp).await
    }

    pub(crate) async fn authed_get(&self, path: &str) -> VenueResult<Value> {
        self.authed_get_with_priority(path, RequestPriority::Normal)
            .await
    }
    /// One public GET (nextNonce, orderBookDetails, trades) with explicit priority lane.
    pub(crate) async fn get_json_read_with_priority(
        &self,
        path: &str,
        priority: RequestPriority,
    ) -> VenueResult<Value> {
        match priority {
            RequestPriority::Safety => self.check_cool_risk_reducing()?,
            RequestPriority::Normal => self.check_cool()?,
        }
        self.acquire_rest_budget(priority)?;
        let url = format!("{}{}", self.network.rest_base(), path);
        let resp = crate::net::send_read(|| self.http().get(&url))
            .await
            .map_err(VenueError::transport)?;
        self.json_body(resp).await
    }
    /// One public GET (default Normal priority).
    pub(crate) async fn get_json_read(&self, path: &str) -> VenueResult<Value> {
        self.get_json_read_with_priority(path, RequestPriority::Normal).await
    }
    /// One sendTx POST (form `tx_type` + `tx_info`). Sent once,
    /// plainly — never retried: a retried write can execute twice.
    /// A transport failure is `UnknownOutcome` (the tx may have
    /// been accepted). Returns the accepted tx hash.
    pub(crate) async fn post_send_tx(
        &self,
        tx_type: u8,
        tx_info: &str,
        priority: RequestPriority,
    ) -> VenueResult<String> {
        // Lighter Standard accounts share the 60/min write budget across both WS
        // `jsonapi/sendtx` and REST `/api/v1/sendTx`, so acquire once up front.
        self.acquire_rest_budget(priority)?;
        // Primary path: send signed transaction over the live private WS (`jsonapi/sendtx`)
        // with a 3s timeout; seamlessly fall back to REST when WS is not connected.
        if self.ws_healthy() && self.ws_rpc.is_connected() {
            let tx_info_val: Value = serde_json::from_str(tx_info)
                .unwrap_or_else(|_| Value::String(tx_info.to_string()));
            let req_id = self.ws_rpc_seq.fetch_add(1, Ordering::Relaxed).to_string();
            let frame = serde_json::json!({
                "type": "jsonapi/sendtx",
                "data": {
                    "id": req_id,
                    "tx_type": tx_type,
                    "tx_info": tx_info_val,
                },
            })
            .to_string();
            let rpc_res = if matches!(priority, RequestPriority::Safety) {
                self.ws_rpc
                    .call_urgent(req_id, frame, Duration::from_secs(3))
                    .await
            } else {
                self.ws_rpc
                    .call(req_id, frame, Duration::from_secs(3))
                    .await
            };
            match rpc_res
            {
                Ok(v) => {
                    if let Some(err) = v.get("error").filter(|e| !e.is_null()) {
                        let code = err["code"].as_i64();
                        let msg = err["message"]
                            .as_str()
                            .unwrap_or(&err.to_string())
                            .to_string();
                        return Err(self.classify_envelope_err(code, msg, true));
                    }
                    self.check_code_ok(&v, true)?;
                    if let Some(hash) = v.get("tx_hash").and_then(|h| h.as_str()) {
                        return Ok(hash.to_string());
                    }
                    return Err(VenueError::UnknownOutcome(
                        "Lighter WS sendtx 响应缺少 tx_hash，订单状态未知".to_string(),
                    ));
                }
                Err(crate::venues::common::WsRpcErr::NotConnected) => {
                    // Socket closed before send; fall through to REST below.
                }
                Err(crate::venues::common::WsRpcErr::Timeout) => {
                    return Err(VenueError::UnknownOutcome(
                        "Lighter 私有 WS sendtx 3s 超时，订单状态未知".to_string(),
                    ));
                }
                Err(crate::venues::common::WsRpcErr::Disconnected(reason)) => {
                    return Err(VenueError::UnknownOutcome(format!(
                        "Lighter 私有 WS sendtx 期间断开（{reason}），订单状态未知"
                    )));
                }
            }
        }

        let url = format!("{}/api/v1/sendTx", self.network.rest_base());
        let req = self
            .http()
            .post(&url)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .form(&[
                ("tx_type", tx_type.to_string()),
                ("tx_info", tx_info.to_string()),
            ]);
        let resp = crate::net::send_write(req).await.map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Lighter sendTx 发送失败：{}",
                crate::net::http_error(&e)
            ))
        })?;
        let status = resp.status();
        if matches!(status.as_u16(), 418 | 429) {
            self.cool_down.note_http_status(status, false);
        } else if status.is_server_error() {
            self.cool_down.note_http_status(status, true);
        }
        let text = resp.text().await.map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Lighter sendTx 响应读取失败，订单状态未知：{}",
                crate::net::http_error(&e)
            ))
        })?;
        if matches!(status.as_u16(), 418 | 429) {
            return Err(super::order::map_order_error(status, &text));
        }
        if status.is_server_error() {
            return Err(VenueError::UnknownOutcome(format!(
                "Lighter sendTx 返回 HTTP {status}，订单状态未知"
            )));
        }
        if !status.is_success() {
            let err = super::order::map_order_error(status, &text);
            if let VenueError::RateLimited { code, .. } = &err {
                let rl_status = if *code == Some(418) {
                    reqwest::StatusCode::IM_A_TEAPOT
                } else {
                    reqwest::StatusCode::TOO_MANY_REQUESTS
                };
                self.cool_down.note_http_status(rl_status, false);
            }
            return Err(err);
        }
        let v: Value = serde_json::from_str(&text).map_err(|e| {
            VenueError::UnknownOutcome(format!(
                "Lighter sendTx 响应不是有效 JSON（{e}），订单状态未知"
            ))
        })?;
        self.check_code_ok(&v, true)?;
        v.get("tx_hash")
            .and_then(|h| h.as_str())
            .map(|h| h.to_string())
            .ok_or_else(|| {
                VenueError::UnknownOutcome("Lighter sendTx 响应缺少 tx_hash".to_string())
            })
    }
}

#[async_trait]
impl ExchangeAdapter for LighterAdapter {
    fn id(&self) -> &str {
        &self.id
    }
    fn name(&self) -> &str {
        if self.network == LighterNetwork::Robinhood {
            "RH Lighter"
        } else {
            "Lighter"
        }
    }

    async fn connect(&self) -> VenueResult<()> {
        self.running.store(true, Ordering::SeqCst);
        self.readonly_connected.store(true, Ordering::SeqCst);
        if self.signer.is_legacy_schnorr() {
            self.log(
                "warn",
                format!(
                    "[Auth] {} 当前使用旧版 40 字节 Schnorr API Key（key_type=0），将于 2027-01-15 停用，请尽快切换为 32 字节 ECDSA Key（key_type=1）",
                    self.account_tag()
                ),
            );
        }
        let rest_base = self.network.rest_base();
        // Startup fail-closed `/api/v1/apikeys` verification: read-only stays connected
        // even if the trading key is revoked or mismatched, while writes stay blocked.
        let apikeys_url = format!(
            "{rest_base}/api/v1/apikeys?account_index={}&api_key_index={}",
            self.account_index, self.api_key_index
        );
        match self.acquire_rest_budget(RequestPriority::Normal) {
            Ok(()) => {
                match crate::venues::common::get_json_with_cooldown(
                    &self.http(),
                    &apikeys_url,
                    &self.cool_down,
                    self.name(),
                    false,
                )
                .await
                {
                    Ok(v) => {
                        match verify_apikeys_response(
                            &v,
                            self.api_key_index,
                            self.signer.key_type(),
                            &self.signer.public_key_hex(),
                        ) {
                            Ok(()) => {
                                self.set_trading_ready(true, None);
                            }
                            Err(reason) => {
                                self.set_trading_ready(false, Some(reason.clone()));
                                self.log(
                                    "error",
                                    format!("[Auth] {} {reason}（只读行情与账户监控保持连接）", self.account_tag()),
                                );
                            }
                        }
                    }
                    Err(e) => {
                        let reason = format!("Lighter 启动校验 /api/v1/apikeys 失败（{e}），已阻断下单");
                        self.set_trading_ready(false, Some(reason.clone()));
                        self.log(
                            "warn",
                            format!("[Auth] {} {reason}（只读行情与账户监控保持连接）", self.account_tag()),
                        );
                    }
                }
            }
            Err(e) => {
                let reason = format!("Lighter 启动校验 /api/v1/apikeys 触发限流（{e}），已阻断下单");
                self.set_trading_ready(false, Some(reason.clone()));
                self.log("warn", format!("[Auth] {} {reason}", self.account_tag()));
            }
        }
        let venue_name = self.name().to_string();
        let precision_cache = std::sync::Arc::clone(&self.precision);
        let http_prec = self.http();
        let cool_down_prec = self.cool_down.clone();
        let venue_name_prec = venue_name.clone();
        let network_prec = self.network;
        tokio::spawn(async move {
            if !lighter_rest_budget_for(network_prec).try_acquire(RequestPriority::Normal) {
                return;
            }
            let url = format!("{rest_base}/api/v1/orderBookDetails");
            if let Ok(v) = crate::venues::common::get_json_with_cooldown(
                &http_prec,
                &url,
                &cool_down_prec,
                &venue_name_prec,
                false,
            )
            .await
            {
                let rows = super::order::parse_all_precisions(&v);
                if !rows.is_empty() {
                    let mut cache = precision_cache.lock().unwrap_or_else(|e| e.into_inner());
                    for (sym, row) in rows {
                        cache.insert(sym, std::sync::Arc::new(row));
                    }
                }
            }
        });
        let nonce_key = self.nonce_key();
        if !super::order::has_cached_nonce(nonce_key) {
            let account_index = self.account_index;
            let api_key_index = self.api_key_index;
            let http_nonce = self.http();
            let cool_down_nonce = self.cool_down.clone();
            let network_nonce = self.network;
            tokio::spawn(async move {
                if !lighter_rest_budget_for(network_nonce).try_acquire(RequestPriority::Normal) {
                    return;
                }
                let url = format!(
                    "{rest_base}/api/v1/nextNonce?account_index={account_index}&api_key_index={api_key_index}"
                );
                if let Ok(v) = crate::venues::common::get_json_with_cooldown(
                    &http_nonce,
                    &url,
                    &cool_down_nonce,
                    &venue_name,
                    false,
                )
                .await
                {
                    if let Some(fetched) = v.get("nonce").and_then(|n| n.as_i64()) {
                        super::order::prewarm_nonce_if_absent(nonce_key, fetched);
                    }
                }
            });
        }
        Ok(())
    }

    async fn disconnect(&self) -> VenueResult<()> {
        crate::venues::common::rest_poll_clear(&format!("{}:{}", self.id, self.account_id));
        self.running.store(false, Ordering::SeqCst);
        self.readonly_connected.store(false, Ordering::SeqCst);
        self.set_trading_ready(false, Some("Lighter 账户已断开连接".to_string()));
        super::account_ws::clear_ws_account_state(&self.account_id);
        self.wake.notify_waiters();
        self.stop.notify_waiters();
        Ok(())
    }

    async fn get_open_orders(&self, _account_id: &str) -> VenueResult<Vec<Order>> {
        self.open_orders_lighter().await
    }

    async fn place_order(&self, req: OrderRequest) -> VenueResult<Order> {
        self.place_order_lighter(req).await
    }

    async fn cancel_order(
        &self,
        _account_id: &str,
        order_id: &str,
        symbol: &str,
    ) -> VenueResult<()> {
        self.cancel_order_lighter(order_id, symbol).await
    }

    async fn query_order_by_cloid(&self, _account_id: &str, cloid: &str) -> VenueResult<OrderInfo> {
        self.query_order_by_cloid_lighter(cloid).await
    }

    async fn query_order_by_oid(&self, _account_id: &str, oid: u64) -> VenueResult<OrderInfo> {
        self.query_order_by_oid_lighter(oid).await
    }

    async fn query_fills(&self, _account_id: &str, cloid: &str) -> VenueResult<Vec<TradeInfo>> {
        self.query_fills_lighter(cloid).await
    }

    async fn query_funding_payments(
        &self,
        _account_id: &str,
        symbol: &str,
        since_ms: i64,
    ) -> VenueResult<Vec<crate::core::types::FundingPayment>> {
        self.query_funding_payments_lighter(symbol, since_ms).await
    }

    async fn set_leverage(&self, symbol: &str, leverage: u32) -> VenueResult<()> {
        self.set_leverage_lighter(symbol, leverage).await
    }

    async fn run(&self) {
        tokio::join!(self.rest_loop(), self.ws_loop());
    }

    fn supports_ws_trading(&self) -> bool {
        true
    }

    fn ws_healthy(&self) -> bool {
        self.base.ws_healthy()
    }

    fn ws_degraded(&self) -> bool {
        self.base.ws_degraded()
    }

    fn wake_sync(&self) {
        self.wake.notify_one();
    }

    fn trigger_ws_reconnect(&self) {
        self.base.trigger_ws_reconnect();
    }

    async fn fetch_positions_rest(&self) -> Result<Option<Vec<crate::core::types::LivePosition>>, String> {
        if !self.has_market_mapping() {
            let _ = self.fetch_markets().await;
        }
        self.fetch_account().await.map(|(s, _)| Some(s.positions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, RwLock};

    use crate::bus::EventBus;
    use crate::reconcile::ReconcileState;

    #[test]
    fn network_endpoints_are_distinct() {
        assert_eq!(
            LighterNetwork::Mainnet.rest_base(),
            "https://mainnet.zklighter.elliot.ai"
        );
        assert_eq!(LighterNetwork::Mainnet.chain_id(), 304);
        assert_eq!(LighterNetwork::Mainnet.currency(), "USDC");
        assert_eq!(
            LighterNetwork::Robinhood.rest_base(),
            "https://api.rh.lighter.xyz"
        );
        assert_eq!(LighterNetwork::Robinhood.chain_id(), 466324);
        assert_eq!(LighterNetwork::Robinhood.currency(), "USDG");
    }

    #[test]
    fn order_books_parses_snake_case_and_filters_perps() {
        let v = serde_json::json!({
            "code": 200,
            "order_books": [
                {"symbol": "BTC", "market_id": 1, "market_type": "perp", "status": "active"},
                {"symbol": "ETH", "market_id": 0, "market_type": "perp", "status": "active"},
                {"symbol": "BTC/USDC", "market_id": 2049, "market_type": "spot", "status": "active"},
                {"symbol": "SOL", "market_id": 2, "market_type": "perp", "status": "inactive"}
            ]
        });
        let parsed = parse_order_books(&v).expect("parse");
        assert_eq!(parsed.len(), 2);
        assert!(parsed.contains(&("BTC".to_string(), 1)));
        assert!(parsed.contains(&("ETH".to_string(), 0)));
    }

    #[test]
    fn order_books_accepts_camel_case_fallback_and_reports_keys() {
        let v = serde_json::json!({
            "orderBooks": [
                {"symbol": "BTC", "market_id": 1},
                {"symbol": "ETH", "market_id": 0}
            ]
        });
        assert_eq!(parse_order_books(&v).expect("parse").len(), 2);
        let bad = serde_json::json!({"code": 200, "total": 0});
        let err = parse_order_books(&bad).unwrap_err();
        assert!(
            err.contains("order_books"),
            "error must name the expected fields: {err}"
        );
        assert!(
            err.contains("code"),
            "error must list the keys present: {err}"
        );
    }

    fn test_adapter() -> LighterAdapter {
        LighterAdapter::new(
            crate::venues::common::VenueBase::new("lighter", "acc-1".to_string(), EventBus::new(16), Arc::new(RwLock::new(HashMap::new())), Arc::new(crate::store::orders::OrderStore::new()), Arc::new(ReconcileState::new())),
            LighterNetwork::Mainnet,
            0,
            4,
            Arc::new(
                crate::venues::lighter::sign::LighterSigner::new(
                    LighterNetwork::Mainnet,
                    4,
                    0,
                    format!("0x{}", "11".repeat(40)),
                )
                .unwrap(),
            ),
        )
    }

    #[test]
    fn check_code_ok_rejects_the_auth_missing_envelope() {
        // 20001: the order reads need an auth token (verified live
        // 2026-11-28) — a 200 HTTP with this code is a rejection.
        let adapter = test_adapter();
        let v = serde_json::json!({"code":20001,"message":"invalid param : auth query param and Authorization header are empty"});
        let e = adapter.check_code_ok(&v, false).unwrap_err();
        assert!(
            matches!(
                e,
                VenueError::Rejected {
                    code: Some(20001),
                    ..
                }
            ),
            "{e:?}"
        );
        assert!(e.pre_send());
        // code 200 passes; a missing code passes.
        assert!(adapter.check_code_ok(&serde_json::json!({"code":200}), false).is_ok());
        assert!(adapter.check_code_ok(&serde_json::json!({}), false).is_ok());
    }

    #[test]
    fn parse_account_sums_position_pnl_and_ignores_account_level_field() {
        // Shape mirrors the real /api/v1/account response (verified
        // live 2026-11-27): the account object has no
        // unrealized_pnl; positions carry it as a string. The
        // account-level "999" below must be ignored.
        let acc = serde_json::json!({
            "total_asset_value": 1000.0,
            "available_balance": 800.0,
            "unrealized_pnl": "999",
            "positions": [
                {"symbol": "BTC", "position": "0.1", "sign": 1,
                 "avg_entry_price": "90000", "position_value": "9500",
                 "unrealized_pnl": "500.000000"},
                {"symbol": "ETH", "position": "-2", "sign": -1,
                 "avg_entry_price": "3000", "position_value": "5800",
                 "unrealized_pnl": -200.5}
            ]
        });
        let (equity, available, pnl, positions, unknown) =
            test_adapter().parse_account(&acc).expect("parse");
        assert_eq!(equity, 1000.0);
        assert_eq!(available, 800.0);
        assert_eq!(pnl, Some(299.5));
        assert_eq!(positions.len(), 2);
        assert_eq!(positions[0].unrealized_pnl, 500.0);
        assert!(unknown.is_empty());
    }

    #[test]
    fn parse_account_pnl_is_none_when_a_position_lacks_the_field() {
        let acc = serde_json::json!({
            "total_asset_value": 1000.0,
            "available_balance": 800.0,
            "positions": [
                {"symbol": "BTC", "position": "0.1", "sign": 1,
                 "avg_entry_price": "90000", "position_value": "9500",
                 "unrealized_pnl": "10"},
                {"symbol": "ETH", "position": "2", "sign": 1,
                 "avg_entry_price": "3000", "position_value": "6000"}
            ]
        });
        let (_, _, pnl, positions, unknown) = test_adapter().parse_account(&acc).expect("parse");
        assert_eq!(pnl, None);
        assert_eq!(positions.len(), 2);
        assert!(unknown.contains("ETH"));
        assert!(!unknown.contains("BTC"));
    }

    #[test]
    fn parse_account_pnl_is_none_for_non_finite_unrealized_pnl() {
        for bad_upnl in [
            serde_json::json!("NaN"),
            serde_json::json!("inf"),
            serde_json::json!("-Infinity"),
            serde_json::json!("Infinity"),
        ] {
            let acc = serde_json::json!({
                "total_asset_value": 1000.0,
                "available_balance": 800.0,
                "positions": [
                    {"symbol": "BTC", "position": "0.1", "sign": 1,
                     "avg_entry_price": "90000", "position_value": "9500",
                     "unrealized_pnl": bad_upnl}
                ]
            });
            let (_, _, pnl, positions, unknown) =
                test_adapter().parse_account(&acc).expect("parse");
            assert_eq!(pnl, None, "non-finite unrealized_pnl must yield pnl=None");
            assert_eq!(positions.len(), 1);
            assert_eq!(positions[0].unrealized_pnl, 0.0);
            assert!(unknown.contains("BTC"));
        }
    }

    #[test]
    fn parse_account_pnl_is_zero_when_no_positions() {
        let acc = serde_json::json!({
            "total_asset_value": 500.0,
            "available_balance": 500.0,
            "positions": []
        });
        let (_, _, pnl, positions, unknown) = test_adapter().parse_account(&acc).expect("parse");
        assert_eq!(pnl, Some(0.0));
        assert!(positions.is_empty());
        assert!(unknown.is_empty());
    }

    #[test]
    fn parse_account_rejects_non_finite_or_malformed_position_size() {
        for bad_pos in [
            serde_json::json!("NaN"),
            serde_json::json!("Infinity"),
            serde_json::json!("1,000"),
            serde_json::Value::Null,
        ] {
            let acc = serde_json::json!({
                "total_asset_value": 1000.0,
                "available_balance": 800.0,
                "positions": [
                    {"symbol": "BTC", "position": bad_pos, "sign": 1}
                ]
            });
            assert!(
                test_adapter().parse_account(&acc).is_err(),
                "bad position size must return Err instead of silently dropping position"
            );
        }
    }

    #[test]
    fn parse_account_rejects_null_or_non_finite_balances() {
        for bad in [
            serde_json::Value::Null,
            serde_json::json!("NaN"),
            serde_json::json!("Infinity"),
            serde_json::json!("bad"),
        ] {
            let bad_eq = serde_json::json!({
                "total_asset_value": bad.clone(),
                "available_balance": 800.0,
                "positions": []
            });
            assert!(
                test_adapter().parse_account(&bad_eq).is_err(),
                "bad total_asset_value must return Err: {bad}"
            );
            let bad_avail = serde_json::json!({
                "total_asset_value": 1000.0,
                "available_balance": bad.clone(),
                "positions": []
            });
            assert!(
                test_adapter().parse_account(&bad_avail).is_err(),
                "bad available_balance must return Err: {bad}"
            );
        }
    }

    #[test]
    fn flash0_stickiness_preserves_prev_positions_and_prev_pnl() {
        for prev_pnl in [Some(120.5), None] {
            let adapter = test_adapter();
            adapter.running.store(true, Ordering::SeqCst);
            let prev_pos = vec![LivePosition {
                symbol: "BTC".into(),
                side: "long".into(),
                qty: 0.25,
                entry_price: 90000.0,
                mark_price: 90482.0,
                unrealized_pnl: prev_pnl.unwrap_or(0.0),
                liquidation_price: None,
                margin_used: Some(900.0),
                is_isolated: Some(false),
                leverage: Some(10.0),
                cum_funding_usd: None,
            }];
            *adapter.snapshot.lock().unwrap() = Snapshot {
                equity: 10120.5,
                available: 9220.5,
                pnl: prev_pnl,
                positions: prev_pos.clone(),
            };
            adapter.live.write().unwrap().insert(
                "acc-1".to_string(),
                crate::core::types::AccountLive {
                    account_id: "acc-1".to_string(),
                    adapter_id: "lighter".to_string(),
                    wallet_key: None,
                    status: "connected".to_string(),
                    latency_ms: None,
                    equity_usd: 10120.5,
                    available_usd: Some(9220.5),
                    pnl_usd: prev_pnl,
                    currency: "USDC".to_string(),
                    positions: prev_pos.clone(),
                    source: "rest".to_string(),
                    degraded: false,
                    error: None,
                    ts: crate::core::util::now_ms(),
                },
            );
            let flash0 = Snapshot {
                equity: 10000.0,
                available: 10000.0,
                pnl: Some(0.0),
                positions: vec![],
            };
            assert!(adapter.apply_polled_snapshot(
                flash0,
                HashSet::new(),
                false,
                Instant::now()
            ));
            let snap = adapter.snapshot.lock().unwrap().clone();
            assert_eq!(snap.positions.len(), 1);
            assert_eq!(snap.positions[0].symbol, "BTC");
            assert_eq!(snap.pnl, prev_pnl);
            let map = adapter.live.read().unwrap();
            let entry = map.get("acc-1").unwrap();
            assert_eq!(entry.positions.len(), 1);
            assert_eq!(entry.pnl_usd, prev_pnl);
        }
    }

    #[test]
    fn flash0_stickiness_bypassed_on_force_and_requires_two_when_unforced() {
        let cur = vec![LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 0.1,
            entry_price: 90000.0,
            mark_price: 90100.0,
            unrealized_pnl: 10.0,
            liquidation_price: None,
            margin_used: Some(900.0),
            is_isolated: Some(false),
            leverage: Some(10.0),
            cum_funding_usd: None,
        }];
        let mut streak = 0u8;
        let mut s1 = Vec::new();
        crate::venues::common::apply_flash0_stickiness(&cur, &mut s1, &mut streak, false, false);
        assert_eq!(s1.len(), 1);
        assert_eq!(streak, 1);

        // Forced poll resets streak and accepts empty snapshot immediately.
        let mut s_force = Vec::new();
        crate::venues::common::apply_flash0_stickiness(&cur, &mut s_force, &mut streak, false, true);
        assert!(s_force.is_empty());
        assert_eq!(streak, 0);
    }

    #[test]
    fn rejected_snapshot_preserves_fill_derived_live_positions() {
        let adapter = test_adapter();
        let fill_pos = LivePosition {
            symbol: "BTC".into(),
            side: "long".into(),
            qty: 0.4,
            entry_price: 90000.0,
            mark_price: 90500.0,
            unrealized_pnl: 200.0,
            liquidation_price: None,
            margin_used: None,
            is_isolated: Some(false),
            leverage: Some(10.0),
            cum_funding_usd: None,
        };
        adapter.live.write().unwrap().insert(
            "acc-1".to_string(),
            crate::core::types::AccountLive {
                account_id: "acc-1".to_string(),
                adapter_id: "lighter".to_string(),
                wallet_key: None,
                status: "connected".to_string(),
                latency_ms: None,
                equity_usd: 10000.0,
                available_usd: Some(8000.0),
                pnl_usd: Some(200.0),
                currency: "USDC".to_string(),
                positions: vec![fill_pos],
                source: "ws".to_string(),
                degraded: false,
                error: None,
                ts: crate::core::util::now_ms(),
            },
        );
        let older = Instant::now();
        let newer = older + Duration::from_millis(50);
        adapter.reconcile.note_ws_position_snapshot("acc-1", newer);

        let stale_snap = Snapshot {
            equity: 9800.0,
            available: 9800.0,
            pnl: Some(0.0),
            positions: vec![],
        };
        adapter.running.store(true, Ordering::SeqCst);
        assert!(!adapter.apply_polled_snapshot(stale_snap, HashSet::new(), false, older));
        assert!(adapter.rest_ok.load(Ordering::SeqCst));
        assert!(adapter.last_rest_rtt.lock().unwrap().is_some());
        let map = adapter.live.read().unwrap();
        let entry = map.get("acc-1").unwrap();
        assert_eq!(entry.positions.len(), 1);
        assert_eq!(entry.positions[0].symbol, "BTC");
        assert!((entry.positions[0].qty - 0.4).abs() < 1e-12);
    }

    #[test]
    fn rest_unknown_upnl_syncs_and_prevents_ws_incremental_pnl_forgery() {
        let mut adapter = test_adapter();
        adapter.base.account_id = "acc-rest-unknown-upnl".to_string();
        adapter.running.store(true, Ordering::SeqCst);

        // REST snapshot where BTC is missing unrealized_pnl and ETH has a valid one.
        let acc = serde_json::json!({
            "total_asset_value": 10000.0,
            "available_balance": 8000.0,
            "positions": [
                {"symbol": "BTC", "position": "0.1", "sign": 1,
                 "avg_entry_price": "90000", "position_value": "9500"},
                {"symbol": "ETH", "position": "2", "sign": 1,
                 "avg_entry_price": "3000", "position_value": "6020",
                 "unrealized_pnl": "20"}
            ]
        });
        let (equity, available, pnl, positions, unknown) =
            adapter.parse_account(&acc).expect("parse");
        assert_eq!(pnl, None);
        assert!(unknown.contains("BTC"));
        assert!(!unknown.contains("ETH"));

        let t0 = Instant::now();
        assert!(adapter.apply_polled_snapshot(
            Snapshot {
                equity,
                available,
                pnl,
                positions,
            },
            unknown,
            false,
            t0,
        ));
        assert_eq!(
            adapter.live.read().unwrap().get(&adapter.account_id).unwrap().pnl_usd,
            None
        );

        // Subsequent incremental WS update touches only ETH with valid unrealized_pnl.
        // Because BTC is still in UNKNOWN_UPNL_BY_ACCOUNT, total pnl_usd must remain None.
        let t1 = t0 + Duration::from_millis(50);
        adapter.on_positions_frame(
            &serde_json::json!({
                "positions": {
                    "1": {
                        "symbol": "ETH",
                        "position": "2",
                        "sign": 1,
                        "avg_entry_price": "3000",
                        "position_value": "6050",
                        "unrealized_pnl": "50"
                    }
                }
            }),
            t1,
            false,
        );
        let live_after_ws = adapter
            .live
            .read()
            .unwrap()
            .get(&adapter.account_id)
            .unwrap()
            .clone();
        assert_eq!(
            live_after_ws.pnl_usd, None,
            "incremental WS update for ETH must not forge Some(pnl) while BTC upnl is unknown"
        );
        assert_eq!(adapter.snapshot.lock().unwrap().pnl, None);

        // Flash-0 stickiness must preserve UNKNOWN_UPNL_BY_ACCOUNT instead of wiping it.
        let t2 = t1 + Duration::from_millis(50);
        assert!(adapter.apply_polled_snapshot(
            Snapshot {
                equity: 10000.0,
                available: 10000.0,
                pnl: Some(0.0),
                positions: vec![],
            },
            HashSet::new(),
            false,
            t2,
        ));
        assert_eq!(adapter.snapshot.lock().unwrap().pnl, None);

        let t3 = t2 + Duration::from_millis(50);
        adapter.on_positions_frame(
            &serde_json::json!({
                "positions": {
                    "1": {
                        "symbol": "ETH",
                        "position": "2",
                        "sign": 1,
                        "avg_entry_price": "3000",
                        "position_value": "6060",
                        "unrealized_pnl": "60"
                    }
                }
            }),
            t3,
            false,
        );
        assert_eq!(
            adapter.live.read().unwrap().get(&adapter.account_id).unwrap().pnl_usd,
            None,
            "flash-0 sticky hold must preserve unknown_upnl_symbols"
        );

        // A real REST snapshot with all finite unrealized_pnl clears UNKNOWN_UPNL_BY_ACCOUNT.
        let t4 = t3 + Duration::from_millis(50);
        assert!(adapter.apply_polled_snapshot(
            Snapshot {
                equity: 10100.0,
                available: 8100.0,
                pnl: Some(110.0),
                positions: vec![
                    LivePosition {
                        symbol: "BTC".into(),
                        side: "long".into(),
                        qty: 0.1,
                        entry_price: 90000.0,
                        mark_price: 90500.0,
                        unrealized_pnl: 50.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: Some(false),
                        leverage: Some(10.0),
                        cum_funding_usd: None,
                    },
                    LivePosition {
                        symbol: "ETH".into(),
                        side: "long".into(),
                        qty: 2.0,
                        entry_price: 3000.0,
                        mark_price: 3030.0,
                        unrealized_pnl: 60.0,
                        liquidation_price: None,
                        margin_used: None,
                        is_isolated: Some(false),
                        leverage: Some(10.0),
                        cum_funding_usd: None,
                    },
                ],
            },
            HashSet::new(),
            true,
            t4,
        ));
        let t5 = t4 + Duration::from_millis(50);
        adapter.on_positions_frame(
            &serde_json::json!({
                "positions": {
                    "1": {
                        "symbol": "ETH",
                        "position": "2",
                        "sign": 1,
                        "avg_entry_price": "3000",
                        "position_value": "6070",
                        "unrealized_pnl": "70"
                    }
                }
            }),
            t5,
            false,
        );
        assert_eq!(
            adapter.live.read().unwrap().get(&adapter.account_id).unwrap().pnl_usd,
            Some(120.0),
            "after REST verifies all upnl values, incremental WS may compute Some(pnl)"
        );

        super::super::account_ws::clear_ws_account_state(&adapter.account_id);
    }

    #[test]
    fn set_rest_error_and_ws_degraded_preserve_fill_derived_live_positions() {
        use crate::venues::common::AccountWsLifecycle as _;
        let adapter = test_adapter();
        adapter.running.store(true, Ordering::SeqCst);
        {
            let mut st = adapter.ws_state.lock().unwrap();
            st.on_connect(Instant::now());
            st.degraded = false;
        }
        adapter.live.write().unwrap().insert(
            "acc-1".to_string(),
            crate::core::types::AccountLive {
                latency_ms: Some(12),
                available_usd: Some(8000.0),
                pnl_usd: Some(50.0),
                source: "ws".to_string(),
                ts: crate::core::util::now_ms(),
                ..crate::venues::common::test_support::test_live(
                    "acc-1",
                    "lighter",
                    "USDC",
                    10000.0,
                    vec![LivePosition {
                        is_isolated: Some(false),
                        leverage: Some(10.0),
                        ..crate::venues::common::test_support::test_pos(
                            "BTC", "long", 0.4, 90000.0, 90125.0,
                        )
                    }],
                )
            },
        );
        *adapter.last_error.lock().unwrap() = Some("http 503".to_string());
        adapter.set_rest(false, None);
        {
            let map = adapter.live.read().unwrap();
            let entry = map.get("acc-1").unwrap();
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 0.4).abs() < 1e-12);
            assert_eq!(entry.error.as_deref(), Some("http 503"));
        }
        adapter.set_ws_degraded("WS 已断开");
        {
            let map = adapter.live.read().unwrap();
            let entry = map.get("acc-1").unwrap();
            assert!(entry.degraded);
            assert_eq!(entry.source, "rest");
            assert_eq!(entry.positions.len(), 1);
            assert!((entry.positions[0].qty - 0.4).abs() < 1e-12);
        }
    }

    #[test]
    fn parse_account_tracks_empty_symbol_unknown_upnl() {
        let adapter = test_adapter();
        let body = serde_json::json!({
            "total_asset_value": "1000",
            "available_balance": "800",
            "positions": [
                {
                    "symbol": "",
                    "position": "1",
                    "sign": 1,
                    "avg_entry_price": "100",
                    "position_value": "100"
                },
                {
                    "symbol": "ETH",
                    "position": "1",
                    "sign": 1,
                    "avg_entry_price": "2000",
                    "position_value": "2000",
                    "unrealized_pnl": "20"
                }
            ]
        });
        // P0-5 fail-closed: non-zero position with empty symbol must return Err.
        assert!(adapter.parse_account(&body).is_err());
    }

    #[test]
    fn check_code_ok_rejects_missing_code_with_error_field() {
        let adapter = test_adapter();
        assert!(adapter.check_code_ok(&serde_json::json!({"code": 200}), false).is_ok());
        assert!(adapter.check_code_ok(&serde_json::json!({"result": []}), false).is_ok());
        assert!(adapter.check_code_ok(&serde_json::json!({"error": ""}), false).is_ok());
        assert!(adapter.check_code_ok(&serde_json::json!({"error": serde_json::Value::Null}), false).is_ok());
        assert!(adapter.check_code_ok(&serde_json::json!({"error": "invalid request"}), false).is_err());
        assert!(adapter.check_code_ok(&serde_json::json!({"error": {"msg": "boom"}}), false).is_err());
        assert!(adapter.check_code_ok(&serde_json::json!({"code": 200, "error": ""}), false).is_ok());
        assert!(adapter.check_code_ok(&serde_json::json!({"code": 200, "error": serde_json::Value::Null}), false).is_ok());
        assert!(adapter.check_code_ok(&serde_json::json!({"code": 200, "error": "invalid request"}), false).is_err());
        assert!(matches!(
            adapter.check_code_ok(&serde_json::json!({"code": 200, "error": "rate limit exceeded"}), false),
            Err(VenueError::RateLimited { .. })
        ));
    }

    #[test]
    fn should_fetch_markets_respects_cooldown() {
        let adapter = test_adapter();
        assert!(adapter.should_fetch_markets());
        adapter.note_cool(429);
        assert!(!adapter.should_fetch_markets());
    }

    #[test]
    fn read_envelope_429_and_5xx_do_not_block_risk_reducing_writes() {
        let adapter = test_adapter();
        let err_5xx = adapter.classify_envelope_err(Some(503), "upstream down".into(), false);
        assert!(matches!(err_5xx, VenueError::Transport(_)));
        assert!(adapter.check_cool().is_ok());
        assert!(adapter.check_cool_risk_reducing().is_ok());

        let err_429 = adapter.classify_envelope_err(Some(429), "too many requests".into(), false);
        assert!(matches!(err_429, VenueError::RateLimited { code: Some(429), .. }));
        assert!(adapter.check_cool_risk_reducing().is_ok());

        let err_write_429 =
            adapter.classify_envelope_err(Some(429), "too many requests".into(), true);
        assert!(matches!(
            err_write_429,
            VenueError::RateLimited { code: Some(429), .. }
        ));
        assert!(adapter.check_cool().is_err());
        assert!(adapter.check_cool_risk_reducing().is_ok());
    }
    #[test]
    fn lighter_rate_budget_reserves_safety_pool_and_expires_after_window() {
        let budget = LighterRateBudget::new(Duration::from_secs(60), 50, 15);
        let t0 = Instant::now();
        for _ in 0..35 {
            assert!(budget.try_acquire_at(RequestPriority::Normal, t0));
        }
        // 36th Normal request must fail fast while 15 Safety slots remain available.
        assert!(!budget.try_acquire_at(RequestPriority::Normal, t0));
        for _ in 0..15 {
            assert!(budget.try_acquire_at(RequestPriority::Safety, t0));
        }
        assert!(!budget.try_acquire_at(RequestPriority::Safety, t0));
        // After the 60s window slides past, budget refills cleanly.
        assert!(budget.try_acquire_at(
            RequestPriority::Normal,
            t0 + Duration::from_secs(61)
        ));
    }

    #[test]
    fn default_fees_match_canonical_venues() {
        use crate::venues::Venue;
        assert_eq!(crate::venues::lighter::LIGHTER.default_fees(), (0.0, 0.0));
        assert_eq!(
            crate::venues::lighter::LIGHTER_ROBINHOOD.default_fees(),
            (0.0, 0.0)
        );
        assert_eq!(
            crate::venues::hyperliquid::HYPERLIQUID.default_fees(),
            (0.00045, 0.00015)
        );
        assert_eq!(
            crate::venues::hyperliquid::ENTROPY.default_fees(),
            (0.00090, 0.00030)
        );
        assert!(!crate::venues::lighter::LIGHTER.capabilities().fast_cancel);
        assert!(!crate::venues::lighter::LIGHTER_ROBINHOOD.capabilities().fast_cancel);
        assert!(crate::venues::hyperliquid::ENTROPY.capabilities().fast_cancel);
    }


    #[test]
    fn verify_apikeys_response_accepts_matching_ecdsa_and_rejects_revoked_or_mismatched() {
        let sk = "0x4c0883a69102937d6231471b5dbb6204fe5129617082792ae468d01a3f362318";
        let signer = crate::venues::lighter::sign::LighterSigner::new(
            LighterNetwork::Mainnet,
            4,
            42,
            sk.to_string(),
        )
        .unwrap();
        let addr = signer.public_key_hex();

        // 1. Exact EIP-55 match passes
        let ok_resp = serde_json::json!({
            "code": 200,
            "api_keys": [{ "api_key_index": 4, "key_type": 1, "public_key": addr }]
        });
        assert!(verify_apikeys_response(&ok_resp, 4, 1, &addr).is_ok());

        // 2. Case-insensitive match passes
        let lower_resp = serde_json::json!({
            "code": 200,
            "api_keys": [{ "api_key_index": 4, "key_type": 1, "public_key": addr.to_ascii_lowercase() }]
        });
        assert!(verify_apikeys_response(&lower_resp, 4, 1, &addr).is_ok());

        // 3. Revoked sentinel "0x02" + 64*'0' is rejected fail-closed
        let revoked_resp = serde_json::json!({
            "code": 200,
            "api_keys": [{
                "api_key_index": 4,
                "key_type": 1,
                "public_key": crate::venues::lighter::sign::REVOKED_ECDSA_PUBLIC_KEY
            }]
        });
        let err = verify_apikeys_response(&revoked_resp, 4, 1, &addr).unwrap_err();
        assert!(err.contains("吊销"), "{err}");

        // 4. Robinhood address mismatch on Mainnet is rejected
        let rh_signer = crate::venues::lighter::sign::LighterSigner::new(
            LighterNetwork::Robinhood,
            4,
            42,
            sk.to_string(),
        )
        .unwrap();
        let mismatch_resp = serde_json::json!({
            "code": 200,
            "api_keys": [{
                "api_key_index": 4,
                "key_type": 1,
                "public_key": rh_signer.public_key_hex()
            }]
        });
        let err = verify_apikeys_response(&mismatch_resp, 4, 1, &addr).unwrap_err();
        assert!(err.contains("不匹配"), "{err}");

        // 5. key_type mismatch (0 vs 1) is rejected
        let wrong_type = serde_json::json!({
            "code": 200,
            "api_keys": [{ "api_key_index": 4, "key_type": 0, "public_key": addr }]
        });
        assert!(verify_apikeys_response(&wrong_type, 4, 1, &addr).is_err());

        // 6. Missing slot is rejected
        let missing = serde_json::json!({ "code": 200, "api_keys": [] });
        assert!(verify_apikeys_response(&missing, 4, 1, &addr).is_err());
    }

    #[test]
    fn adapter_readonly_vs_trading_ready_fail_closed_and_key_rotation_preserves_order_store() {
        let adapter = test_adapter();
        // Starts fail-closed before startup /api/v1/apikeys check
        assert!(!adapter.is_readonly_connected());
        assert!(!adapter.is_trading_ready());
        let err = adapter.ensure_trading_ready().unwrap_err();
        assert!(err.pre_send(), "trading_ready=false must fail-closed pre-send");

        // Read-only can be connected while trading_ready remains false
        adapter.readonly_connected.store(true, Ordering::SeqCst);
        assert!(adapter.is_readonly_connected());
        assert!(!adapter.is_trading_ready());
        assert!(adapter.ensure_trading_ready().is_err());

        // Once verified, trading_ready opens
        adapter.set_trading_ready(true, None);
        assert!(adapter.is_trading_ready());
        assert!(adapter.ensure_trading_ready().is_ok());

        // Key rotation resets ONLY local nonce cache, never OrderStore
        let cloid = "0x00000000000100000000000000000001";
        adapter.orders.insert(crate::core::types::OrderInfo {
            order_id: "999".to_string(),
            client_order_id: cloid.to_string(),
            exchange_id: "lighter".to_string(),
            account_id: adapter.account_id.clone(),
            symbol: "BTC".to_string(),
            side: "buy".to_string(),
            order_type: "limit".to_string(),
            status: crate::core::types::OrderStatus::Open,
            price: Some(100_000.0),
            quantity: 0.1,
            filled_quantity: 0.0,
            remaining_quantity: 0.1,
            average_fill_price: None,
            trigger_px: None,
            tpsl: None,
            reduce_only: false,
            is_position_tpsl: false,
            error: None,
            origin: "manual".to_string(),
            created_at: 1,
            updated_at: 1,
        });
        let nonce_key = adapter.nonce_key();
        super::super::order::reset_nonce_for_key(nonce_key);
        assert!(!super::super::order::has_cached_nonce(nonce_key));
        adapter.reset_local_nonce_cache();
        assert!(!super::super::order::has_cached_nonce(nonce_key));
        assert!(
            adapter.orders.get_for_account(&adapter.account_id, cloid).is_some(),
            "key rotation must never clear OrderStore"
        );
    }
}
