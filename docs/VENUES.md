# VENUES.md — 交易所接入规范

## 1. 6 家受支持交易所协议对照表

| 交易所 (`id`) | 鉴权与签名 | 杠杆同步 (`set_leverage`) | 行情 / 账户 WS 机制 | 已知平台坑点与处理 |
|---|---|---|---|---|
| **Hyperliquid** (`hyperliquid`) | ECDSA secp256k1 + EIP-712 + MessagePack；单调递增毫秒 nonce | 支持（`updateLeverage`） | 公共 `l2Book` 多路复用 WS；账户 WS 订阅 `webData2` / `orderUpdates` / `userFills`，25s 应用层 ping | 1. 合并 `spotClearinghouseState` 时扣除 `hold` 防双算；2. 连续两次空快照才判定持仓归零（防闪 0），且当实时状态已确认无持仓（`live_is_empty`）时立即归零绝不复活已平仓位；3. 同钱包双开时经 `coin_matches_dex` 严格隔离主所与 `io:` 订单/成交；4. `connect()` 非阻塞查询 `extraAgents` 校验 API Agent 授权与 24h 内到期告警 |
| **Entropy** (`entropy`) | 复用 Hyperliquid 协议与签名（HIP-3 扩展） | 支持（强制逐仓 `isCross = false`） | 复用 Hyperliquid WS（标的保留 `io:` 前缀原样订阅） | 资产索引按 HIP-3 `dex` 偏移规则计算；合约名带 `io:` 前缀不可剥离 |
| **Lighter** (`lighter`) | 纯 Rust ECgFp5 + Poseidon2（`goldilocks-crypto` + `poseidon-hash`，零外部 DLL） | 支持（`updateLeverage` 转 IMF 整数） | 公共 `order_book/{market_id}` 多路复用 WS；账户 WS 携带只读认证令牌订阅 `account_all` / `user_stats` | 1. 认证令牌每 6 小时自动续签；2. 盘口增量检测 `nonce` 断档立即重订快照；3. 8 小时资金费率除以 8 折算为 1h 口径；4. 账户索引与 API Key 索引严守边界校验 |
| **RH Lighter** (`lighter_robinhood`) | 复用 Lighter 纯 Rust 签名 | 支持 | 复用 Lighter WS 协议 | 固定 `dex = 157`，结算币种 `USDG`，与标准 Lighter 独立目录与连接 |
| **Arcus** (`arcus`) | Ed25519 + 规范化 JSON（RFC 8032）+ 单调纳秒时间戳 | 支持 | 公共 L2 快照/增量 WS；账户 WS 推送持仓、余额与成交 | 1. 价格对齐遵循动态阶梯 `tickTiers`；2. `connect()` 非阻塞请求 `/v1/time` 校准 HTTP `Date` 偏移，偏差超过 30 秒时触发警告日志；3. RWA 标的非交易时段盘口为空时优雅降级 |
| **Ondo Perps** (`ondoperps`) | HMAC-SHA256 + `keyId`/`secret` | 支持 | 公共 `depth_books_perps` 频道；账户 WS 登录鉴权帧 + 增量持仓合并 | 1. 通过 HTTP `Date` 与 `timestamp too far` 错误自动提取服务端毫秒时间并校准时钟；2. 增量持仓合并时绝不清空未触及标的；3. `Unsupported` 操作静默跳过不阻断下单 |

## 2. 传输层与安全红线

- **代理热重建**：所有交易所 REST 请求共享 `crates/venues/src/transport/http.rs::shared_http_client()`；代理变更时调用 `reset_http_client()` 重建客户端，WS 连接通过 `transport/ws.rs` 指数退避重连并自动读取最新 `proxy.json`。
- **绝对禁止项**：驱动层禁止注册交易所死人开关（`scheduleCancel`）、禁止在 `connect()` 或 `disconnect()` 中自动撤单或平仓、禁止直接操作 `OrderStore`。
- **错误语义**：请求发出前的本地校验/签名错误必须返回 `pre_send() == true`；网络超时或响应体解析失败必须返回 `VenueError::UnknownOutcome`，触发上层 `Unresolved` 对账。

## 3. 强类型拒单原因映射表（`RejectReason`）

`crates/core/src/error.rs` 定义了全链路强类型拒单原因枚举 `RejectReason`，`VenueError::Rejected { code, reason, msg }` 与 `VenueError::RateLimited { code, msg }` 统一通过 `reject_reason() -> Option<RejectReason>` 暴露给 `execution` 与 `strategy` 层。上层严禁通过字符串 `.contains(...)` 猜测交易所拒单原因。

**映射原则**：**已核实官方错误码 / 原句优先 -> 保守英文兜底（禁用 `exceed` 等宽泛词）-> 未识别一律落入 `RejectReason::Unknown` 并完整保留原始 `code` 与 `msg`**，严禁伪造未核实的错误码。

| `RejectReason` | Hyperliquid / Entropy（官方原句 + 保守兜底） | Lighter / RH Lighter（官方数字码 + 保守兜底） | Arcus（官方 `rejectionReason` / HTTP + 兜底） | Ondo Perps（官方 `error_code` / HTTP + 兜底） |
|---|---|---|---|---|
| `RateLimited` | HTTP `429`；账户 WS `post` 错误或文本含 `too many` / `rate limit` / `429`（统一返回 `VenueError::RateLimited`） | HTTP `429` / `code == 429`；文本含 `too many requests` / `rate limit`（统一返回 `VenueError::RateLimited`） | HTTP `429`；兜底 `rate limit` / `too many requests` | HTTP `429`；`error_code` 含 `rate_limit`；兜底 `too many requests` / `rate limit` |
| `InsufficientMargin` | `insufficient margin` / `not enough margin` / `insufficient balance` / `PerpMargin` | 兜底：`insufficient margin` / `not enough margin` / `insufficient balance` | `INSUFFICIENT_MARGIN` / `INSUFFICIENT_BALANCE`；兜底同左 | `insufficient_margin` / `insufficient_balance`；兜底同左 |
| `MinNotional` | `Order must have minimum` / `minimum value of` / `MinTradeNtl` / `MinTradeSpotNtl`；兜底 `minimum notional` / `min notional` | 官方码 `21706`；本地 `check_min_base_amount` 预检；文本含 `min_base_amount` / `min_quote_amount` / `invalid order base or quote amount` / `min notional` | 兜底：`min_notional` / `min notional` / `minimum notional` / `min_size` | `min_notional` / `min_order_size` / `below_minimum`；兜底 `min notional` / `minimum notional` |
| `SymbolRestricted` | `too far from oracle` / `Open interest is capped` / `at open interest cap` / `OpenInterestCap` / `exceed margin tier limit` / `PerpMaxPosition` / `BadTriggerPx` / `oracle` | 官方码 `21638` / `21753` / `21733` / `21734` / `21735`；文本含 `order book is frozen` / `too far from the index price` / `price protection` / `open interest` | `FILL_WILL_EXCEED_TRADING_BOUND` / `MARKET_CLOSED` / `TRADING_HALTED` | `market_closed` / `market_paused` / `trading_halted` / `price_over_ui_limit_10mm` / `symbol_restricted` |
| `PostOnlyCrossed` | `Post only` / `BadAloPx` | 兜底：`post only` / `post_only` | `POST_ONLY`（或含 `POST_ONLY`）；兜底 `post only` / `post_only` | `post_only_has_match`（或含 `post_only`）；兜底 `post only` / `post_only` |
| `ReduceOnlyRejected` | `Reduce only` / `ReduceOnly` | 兜底：`reduce only` / `reduce_only` | `REDUCE_ONLY`（或含 `REDUCE_ONLY`）；兜底 `reduce only` / `reduce_only` | `error_code` 以 `reduce_only` 开头；兜底 `reduce only` / `reduce_only` |
| `OrderNotFound` | `unknownOid` / `Order was never placed` / `already canceled` | `unknownOid` / `order not found` | HTTP `404` / `ORDER_NOT_FOUND` / `unknownOid` | HTTP `404` / `order_not_found` / `unknownOid` |
| `InvalidParams` | 本地参数/精度/签名校验（`VenueError::invalid_params`） | 官方码 `21104` / `invalid nonce`（同步触发本地 nonce 重置）；本地参数/签名校验 | 本地参数/精度校验（`VenueError::invalid_params`） | 本地参数/精度校验（`VenueError::invalid_params`） |
| `Unknown` | 其他未匹配拒单（完整保留原始 `msg`） | 其他未匹配错误码（如未核实的 `23000` 一律落入 `Unknown`，完整保留 `code` 与 `msg`） | 其他未匹配拒单（完整保留原始 `msg`） | 其他未匹配拒单（完整保留原始 `code` 与 `msg`） |

**新交易所接入强制要求**：
- 必须在驱动 `order.rs` 中实现专属错误分类函数（如 `classify_<venue>_error`），将所有 HTTP 4xx、业务错误码及账户 WS 拒单响应映射为 `RejectReason` 或 `VenueError::RateLimited`；
- 本地参数/精度/签名校验统一使用 `VenueError::invalid_params(...)`，查单不存在统一使用 `RejectReason::OrderNotFound`；
- 严禁在 `crates/execution` 或 `crates/strategy` 中新增针对具体交易所错误文案的字符串匹配。

## 4. 接入新交易所标准清单

1. **创建驱动目录**：在 `crates/venues/src/<venue>/` 下拆分 `mod.rs`、`catalog.rs`、`stream.rs`、`sign.rs`、`order.rs`、`rest.rs`、`account_ws.rs`。
2. **实现双 trait**：
   - 公共侧实现 `deun_core::PublicVenue`（`fetch_instruments`、`fetch_tickers`、`stream_plan`、`parse_ws_frame`、`validate_credentials`、`capabilities`、`schema`）；
   - 账户侧实现 `deun_core::PrivateVenue`（`connect`、`disconnect`、`run`、`place_order`、`cancel_order`、`get_open_orders`、`query_order_by_cloid`、`query_fills`、`fetch_positions_rest`、`set_leverage`），全部状态变更仅通过 `PrivateEvent` 发射；
   - 按第 3 节完成 `RejectReason` 强类型错误映射。
3. **注册路由**：
   - 在 `crates/venues/src/lib.rs` 注册到 `all_public_venues()`、`find_public_venue()`、`build_private_venue()`；
   - 在 `crates/market_data/src/realtime.rs::exchange_mux_endpoint` 注册公共行情 WS 端点与控制帧格式。
4. **补齐测试与文档**：
   - 编写签名黄金向量、目录解析、WS 帧解析、强类型拒单分类与账户 WS 状态机单元测试；
   - 在 `crates/venues/tests/proptest_venues_invariants.rs` 补充属性测试；
   - 更新本文件协议对照表、拒单原因映射表与 `README.md`。
