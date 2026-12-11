# VENUES.md — 交易所接入规范

## 1. 6 家受支持交易所协议对照表

| 交易所 (`id`) | 鉴权与签名 | 杠杆同步 (`set_leverage`) | 行情 / 账户 WS 机制 | 已知平台坑点与处理 |
|---|---|---|---|---|
| **Hyperliquid** (`hyperliquid`) | ECDSA secp256k1 + EIP-712 + MessagePack；单调递增毫秒 nonce | 支持（`updateLeverage`） | 公共 `l2Book` 多路复用 WS；账户 WS 订阅 `webData2` / `orderUpdates` / `userFills`，25s 应用层 ping | 1. 合并 `spotClearinghouseState` 时扣除 `hold` 防双算；2. 连续两次空快照才判定持仓归零（防闪 0）；3. `connect()` 非阻塞查询 `extraAgents` 校验 API Agent 授权与 24h 内到期告警 |
| **Entropy** (`entropy`) | 复用 Hyperliquid 协议与签名（HIP-3 扩展） | 支持（强制逐仓 `isCross = false`） | 复用 Hyperliquid WS（标的保留 `io:` 前缀原样订阅） | 资产索引按 HIP-3 `dex` 偏移规则计算；合约名带 `io:` 前缀不可剥离 |
| **Lighter** (`lighter`) | 纯 Rust ECgFp5 + Poseidon2（`goldilocks-crypto` + `poseidon-hash`，零外部 DLL） | 支持（`updateLeverage` 转 IMF 整数） | 公共 `order_book/{market_id}` 多路复用 WS；账户 WS 携带只读认证令牌订阅 `account_all` / `user_stats` | 1. 认证令牌每 6 小时自动续签；2. 盘口增量检测 `nonce` 断档立即重订快照；3. 8 小时资金费率除以 8 折算为 1h 口径；4. 账户索引与 API Key 索引严守边界校验 |
| **RH Lighter** (`lighter_robinhood`) | 复用 Lighter 纯 Rust 签名 | 支持 | 复用 Lighter WS 协议 | 固定 `dex = 157`，结算币种 `USDG`，与标准 Lighter 独立目录与连接 |
| **Arcus** (`arcus`) | Ed25519 + 规范化 JSON（RFC 8032）+ 单调纳秒时间戳 | 支持 | 公共 L2 快照/增量 WS；账户 WS 推送持仓、余额与成交 | 1. 价格对齐遵循动态阶梯 `tickTiers`；2. 根据响应头 HTTP `Date` 自动校准本地与服务端时钟偏移；3. RWA 标的非交易时段盘口为空时优雅降级 |
| **Ondo Perps** (`ondoperps`) | HMAC-SHA256 + `keyId`/`secret` | 支持 | 公共 `depth_books_perps` 频道；账户 WS 登录鉴权帧 + 增量持仓合并 | 1. 通过 HTTP `Date` 与 `timestamp too far` 错误自动提取服务端毫秒时间并校准时钟；2. 增量持仓合并时绝不清空未触及标的；3. `Unsupported` 操作静默跳过不阻断下单 |

## 2. 传输层与安全红线

- **代理热重建**：所有交易所 REST 请求共享 `crates/venues/src/transport/http.rs::shared_http_client()`；代理变更时调用 `reset_http_client()` 重建客户端，WS 连接通过 `transport/ws.rs` 指数退避重连并自动读取最新 `proxy.json`。
- **绝对禁止项**：驱动层禁止注册交易所死人开关（`scheduleCancel`）、禁止在 `connect()` 或 `disconnect()` 中自动撤单或平仓、禁止直接操作 `OrderStore`。
- **错误语义**：请求发出前的本地校验/签名错误必须返回 `pre_send() == true`；网络超时或响应体解析失败必须返回 `VenueError::UnknownOutcome`，触发上层 `Unresolved` 对账。

## 3. 接入新交易所标准清单

1. **创建驱动目录**：在 `crates/venues/src/<venue>/` 下拆分 `mod.rs`、`catalog.rs`、`stream.rs`、`sign.rs`、`order.rs`、`rest.rs`、`account_ws.rs`。
2. **实现双 trait**：
   - 公共侧实现 `deun_core::PublicVenue`（`fetch_instruments`、`fetch_tickers`、`stream_plan`、`parse_ws_frame`、`validate_credentials`、`capabilities`、`schema`）；
   - 账户侧实现 `deun_core::PrivateVenue`（`connect`、`disconnect`、`run`、`place_order`、`cancel_order`、`get_open_orders`、`query_order_by_cloid`、`query_fills`、`fetch_positions_rest`、`set_leverage`），全部状态变更仅通过 `PrivateEvent` 发射。
3. **注册路由**：
   - 在 `crates/venues/src/lib.rs` 注册到 `all_public_venues()`、`find_public_venue()`、`build_private_venue()`；
   - 在 `crates/market_data/src/realtime.rs::exchange_mux_endpoint` 注册公共行情 WS 端点与控制帧格式。
4. **补齐测试与文档**：
   - 编写签名黄金向量、目录解析、WS 帧解析、错误分类与账户 WS 状态机单元测试；
   - 在 `crates/venues/tests/proptest_venues_invariants.rs` 补充属性测试；
   - 更新本文件协议对照表与 `README.md`。
