# DeUn 永续合约 DEX 交易所文档

> 对应源码：`src-tauri/src/venues/`。  
> 全仓以 `Venue` trait 与 `VenueCapabilities` / `VenueSchema` 驱动能力判断；零硬编码 `exchange_id`、单写路径与 `send_write` 约束由 `src-tauri/tests/gates.rs` 自动门禁守门。

## 一、7 家交易所总览

7 家交易所均支持下单、原生触发保护单、调杠杆、强平价回报与账户私有 WS，注册与展示顺序如下：

| 交易所 (`id`) | 交易写路径 | 结算币种 | 费率周期 / 限频 |
| --- | --- | --- | --- |
| Hyperliquid (`hyperliquid`) | 私有 WS | `USDC` | 1h · 120/分 |
| Lighter (`lighter`) | 私有 WS | `USDC` | 8h→1h · 30/分 |
| RH Lighter (`lighter_robinhood`) | 私有 WS | `USDG` | 8h→1h · 30/分 |
| Entropy (`entropy`) | 私有 WS（仅逐仓） | `USDC` | 1h · 120/分 |
| Arcus (`arcus`) | 私有 WS | `USDG` | 1h · 60/分 |
| Arch (`arch`) | REST 写（`ws_trading: false`） | `aUSD` | 1h · 60/分 |
| PopDEX (`popdex`) | Web3 RPC 写（`ws_trading: false`） | `USDT` | 1h · 60/分 |

## 二、统一架构与传输契约

- **写路径与实时推送**：由 `VenueCapabilities.ws_trading` 决定交易写路径（Hyperliquid / Lighter / RH Lighter / Entropy / Arcus 走私有 WS 写，`ws_trading: true`；Arch / PopDEX 为 `ws_trading: false`，分别走 REST 与 Web3 RPC 写）；全部 7 所均接入私有 WS 实时推送订单、成交与持仓（经 `Deref<Target = VenueBase>` 统一复用 `src-tauri/src/venues/common.rs` 的 `VenueBase` + `PrivateWsHandler` + `run_private_ws_loop` + `apply_polled_snapshot` 闪 0 粘性）；主动查单与权威持仓同步统一走 REST。
- **真实资金费账本对账**：全部 7 所均实现 `ExchangeAdapter::query_funding_payments`（Hyperliquid / Entropy `POST /info` `userFunding`、Lighter / RH Lighter `GET /api/v1/positionFunding`、Arcus `GET /v1/funding` 微秒时间戳、Arch `GET /v2/funding/payments`、PopDEX 实账资金费查询），游标分页严格有界并按 ID 去重。
- **解析与并发加固**：全所仓位数量统一经 `parse_finite_f64` 校验（拒收 `NaN` / 无穷大，阻断异常持仓污染）；`to_ms` 统一支持秒、毫秒、微秒与纳秒（ns）四级 Unix 时间戳归一；`src-tauri/src/net/ws.rs` 中 `WsRpcHub` 采用统一锁保护请求映射与写入，消除并发竞态；全部公开 WS 协议热路径采用借用 `&str` 的零拷贝快速解析器（`src-tauri/src/venues/hyperliquid/stream.rs::try_parse_hl_l2book_str`、`src-tauri/src/venues/lighter/stream.rs::try_parse_lighter_book_str`、`src-tauri/src/venues/arcus/stream.rs::try_parse_arcus_l2_str`），复用连接级 scratch 缓冲跳过 `serde_json::Value` 建树，控制/错误帧自动回退。
- **心跳、能力画像与重连**：私有 WS 统一由 `src-tauri/src/venues/common.rs::WsTransportProfile::STANDARD` 驱动（基准 **20s** 心跳、**30s** 无帧标降级、**50s** 静默强制断线、**1s** 断线 REST 接管；HL / Entropy 发 JSON `{"method":"ping"}`，Lighter / RH Lighter / Arcus / Arch 继承默认 20s 协议层 `Ping`，PopDEX 覆写为 **18s** 文本 `"ping"`）；协议或限频受限的交易所通过 `Venue::transport_profile()` 声明放宽画像，并由 `WsTransportProfile::validate()` 与全所单测强制校验耦合不变量（`degraded_after >= ping + 10s`、`silence_disconnect >= max(degraded + 15s, 2*ping + 10s)`）；首次连接不误打 `数据已恢复`，仅在曾健康后降级恢复时记录。公共 WS 统一 **20s** 心跳、**45s** 读静默断线；重连退避 `0.5s → 1s → 2s → 4s → 10s`；任意入站帧刷新 `alive_ts`。
- **统一对账（`src-tauri/src/reconcile/mod.rs`）**：私有 WS 健康时每 **30s**（活跃）/ **120s**（空闲）全量校对一次；断线时切换 **1s** REST 账户接管（Lighter 遵守 **1.05s** 串行门禁防 429）并每 5 轮同步挂单与未决单；WS 重连（`force = true`）穿透宽限期立即校对，交易唤醒原生合并为宽限期后 1 次权威 REST 同步。内置 `reconcile::SyncWatermark` 按账户单调快照水位守卫，且在 `await` 返回后执行二次 `in_grace` 宽限期复核（post-await recheck），防止过期 REST 快照覆盖较新的 WS 成交与持仓态。
- **自动跟随系统网络与写安全（`src-tauri/src/net/mod.rs`）**：HTTP 与 WS 统一读取后台 3s 巡检缓存的系统代理，切换系统代理后自动重建连接并重连；所有写请求走 `send_write`（单次发送、30s 超时、绝不重试）。
- **`NaN` 安全底线**：REST 超时、断连或 5xx 一律视为未知（`NaN`），绝不清零持仓或猜成交；置 `degraded = true` 阻断开仓与盲目补平，鉴权失败触发通道熔断。

## 三、各交易所协议与防坑要点

### 1. Hyperliquid（`hyperliquid`）

- **认证与签名**：主账户地址（统一 `.to_lowercase()`）+ Agent 私钥；EIP-712 phantom agent（`chainId: 1337`）；连接时异步预检 `extraAgents` `validUntil` 到期告警。
- **协议与防坑**：支持市价/限价触发单；下单价格走 `hyperliquid_tick_size(price, sz_decimals)`（≤5 有效数字且小数位 ≤ `6 - szDecimals`）；同钱包常规轮询共享 **3s** 单飞快照缓存（`force = true` 与敞口查仓强制穿透）；REST 持仓具备闪 0 粘性保护（连续 2 次空仓才清零）；HTTP `400` 映射 `Rejected`、`429` 映射 `RateLimited`。

### 2. Lighter 主网（`lighter`）

- **认证与签名**：`chainId: 304`；全量内置纯 Rust **ECgFp5 Schnorr + Goldilocks Poseidon2** 签名（`sign.rs` / `tx.rs`，锁版本 `goldilocks-crypto = "=0.1.2"` 与 `poseidon-hash = "=0.1.4"`，**零外部 DLL / FFI**）；hedged nonce（SHA3-512 混合域标签、密钥、消息与 32B OS 随机数）+ 内存去重，`LighterSigner::drop` 使用 `zeroize` 清零私钥。
- **协议与防坑**：支持 SL/TP 触发单与调杠杆（`tx type 20`）；`connect()` 异步并发预热 `/api/v1/orderBookDetails` 精度缓存与 `nextNonce`（冷启首单 0 阻塞 REST）；`write_lock` 串行 `allocate_nonce -> sign -> sendTx` + 本地单调 `LAST_NONCES` 热路径 `+1` 零 REST（仅未预热或 `invalid nonce` 重置时请求 `nextNonce`）；私有 WS `account_all_orders` 通过有界 `client_order_index -> cloid` 映射 0ms 关联并唤醒 Taker/撤单确认（免去 200~500ms REST 轮询）；REST 轮询遵守 `1.05s` 最小间隔防 429；私有 WS 满 **6h** 平滑重连续期 7h `auth_token`；公共 WS 检测 `begin_nonce / nonce` 断号立即重订阅；拒绝保留账户 `account_index == 0` 与保留 `api_key_index`（`0..=3`）；`funding-rates` 严格过滤 `exchange == "lighter"` 并除以 `8.0` 归一 `1h`；`min_base_amount` 按基础币数量校验。

### 3. RH Lighter（`lighter_robinhood`）

- **链与隔离差异**：Robinhood Chain（`chainId: 466324`），双链独立实例无锁并发，与 Lighter 主网互不阻塞；能力与签名协议同 Lighter 主网，额外拒绝保留 `api_key_index == 157`。

### 4. Entropy（`entropy`，HIP-3 `io`）

- **认证与隔离**：仅逐仓（`isolated_margin_only = true`）；与 Hyperliquid 共用主钱包资金池与 Agent EIP-712 签名体系，`NonceAllocator` 按 Agent 地址跨所共享分桶；`account_ws` 按 `coin_matches_dex`（是否带 `io:` 前缀）严格隔离，同钱包双开零串台。

### 5. Arcus（`arcus`）

- **认证与签名**：Ed25519；Scheme 1（按键排序紧凑 JSON，下单 `op=1` / 撤单 `op=2` / 整仓 TPSL `op=4` 扁平键 `q=0, r=1` 无嵌套 `os`，`goodTilTime = now + 40d`，`g = gtt_us * 1000` ns）；Scheme 2（`ts + action + canonicalJSON`，用于设杠杆）；进程级单调 `now_ns()` + `write_lock`（私有 WS 仅锁取时/签名/入队，不跨 RTT；整仓 TPSL 走 REST `POST /v1/batchPlaceOrders` 及 REST 回退持锁串行）。
- **协议与防坑**：`tickTiers` 分段步长全程走 `Decimal` 直通 `to_ticks_decimal`（零 `f64` 漂移）；整仓保护单传 `isPositionTPSL: true` + `quantity: "0"` + `tpslType` + `stopPrice`，对子项与顶层 HTTP `200` 返回的 `REJECTED` / `ERROR` / `FAILED` / `MARGIN_CANCELED` 或空 `responses` 数组均强制判失败，HTTP `202` 映射 `Submitted`；`GET /v1/openOrders` 与 `cloid` 恢复查询均并发合并默认活动单与 `status=UNTRIGGERED` 未触发单并按 `orderId` / 小写 `clientId` 去重；撤单通过私有 WS `OrderStore::notifier_for` 0ms 早退（仅 WS 未推到时最多兜底 250ms）；非 `reduce_only` 订单偏离标记价 >10% 由 `src-tauri/src/venues/arcus/order.rs::exceeds_arcus_mark_deviation` 拦截，`reduce_only` 减仓/平仓单始终豁免；显式识别盘后价格带拒单 `FILL_WILL_EXCEED_TRADING_BOUND`；市场规格采用 60s SWR 缓存（热路径零阻塞 REST）+ 连接时预热 `/v1/markets` 与预检 `/v1/time`（时钟偏差 >30s 告警）。

### 6. Arch（`arch`）

- **认证与签名**：账户 x-only secp256k1 公钥（64 位小写 hex）+ 授权 API Key 私钥；使用 **secp256k1 / BIP-340 Schnorr** 签名二进制写请求。
- **端点与结算**：REST `https://perps.arch.network`、WS `wss://perps.arch.network/v2/ws`，结算币种 **`aUSD`**；支持 `GET /v2/funding/payments` 资金费账本对账与 `native_liquidation_price: true`。
- **能力与写路径**：`ws_trading: false`（写请求走 REST：`POST /v2/orders`、`POST /v2/orders/cancel`、`POST /v2/leverage`、`POST /v2/margin`）；**`post_only_orders: false`**（不支持只挂单 Post-Only）；`server_time_endpoint: false`；`order_nonce` 与 `mgmt_nonce` 单调递增并受 `< 2^53` 安全整数约束，经 `write_lock` 串行分配签名提交。

### 7. PopDEX（`popdex`）

- **认证与签名**：Morph Tachyon（`chainId = 2184`）主钱包地址 + 已授权 **EVM Agent Key**（secp256k1），使用 EIP-155 legacy 交易调用链上预编译合约（Order `0x...1000`、UserConfig `0x...1009`，0 Gas）。
- **端点与结算**：REST `https://api.popdex.xyz`、Web3 RPC `https://api.popdex.xyz/api/v1/web3/rpc`、WS `wss://ws.popdex.xyz/v1/ws/public`，结算币种 **`USDT`**。
- **能力与写路径**：`ws_trading: false`（写请求走 Web3 RPC 提交）；`post_only_orders: true`、`native_liquidation_price: true`、`account_ws: true`、`server_time_endpoint: false`、`order_rate_limit_per_min: 60`；交易 nonce 为严格单调递增毫秒时间戳，由 `write_lock` 串行化分配与提交。

## 四、新增交易所 5 步清单

1. 新建 `src-tauri/src/venues/<dex>/`（`mod.rs`、`catalog.rs`、`stream.rs`、`rest.rs`、`order.rs`、`account_ws.rs`、`sign.rs`；Lighter 链上交易编码另含 `tx.rs`），实现 `Venue` 与 `ExchangeAdapter`（精度与私有 WS 循环复用 `src-tauri/src/venues/common.rs`）。
2. 在 `src-tauri/src/venues/mod.rs` 的 `all()` 静态数组注册 1 行（前端表单、前缀与能力判断由 `VenueSchema` 自动驱动）。
3. 若该所有特殊限频或公有 WS 路由，直接在 `Venue` trait 覆写 `order_rate_limit_per_min` 与 `mux_endpoint`（由 `src-tauri/tests/gates.rs` 静态拦截业务层硬编码）。
4. 补齐签名向量、盘口/账户解析与错误映射单元测试，通过 `cargo clippy --locked --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings` 与 `cargo test --locked --manifest-path src-tauri/Cargo.toml`。
5. 同步更新 `docs/VENUES.md` 与 `README.md`。

### 能力矩阵扩展（保护单与轮换策略契约）
`src-tauri/src/venues/mod.rs` 中的 `VenueCapabilities` 统一声明所有交易所差异，策略层零硬编码交易所 ID：
- `atomic_tpsl_pair` / `max_position_tpsl_groups`：Arcus 需通过 `ExchangeAdapter::place_tpsl_pair` 原子提交 SL+TP 对（单标的最多 1 组 `positionTpsl`），其余支持条件单的交易所按独立 SL/TP 同步。
- `native_liquidation_price`：Hyperliquid / Lighter / RH Lighter / Entropy / Arcus / Arch / PopDEX 全部 7 所均直接回报强平价（`true`）；缺失时由走廊模型反推保护止损基准。
- `post_only_orders`：Arch 为 `false`，其余交易所均支持只挂单（Post-Only）。
- `trigger_limit_orders` / `isolated_margin_only` / `ws_trading` / `server_time_endpoint`：统一驱动保护单类型、逐仓保证金约束、写路径（Hyperliquid / Lighter / RH Lighter / Entropy / Arcus 走私有 WS，Arch 走 REST，PopDEX 走 Web3 RPC）与服务器校时 (`Venue::fetch_server_time_ms`)。
- 所有条件单触发价统一经 `src-tauri/src/core/precision.rs::align_trigger_price` 按「宁早勿晚」方向对齐。

### 写通道健康与协议一致性加固（v2）
- **降级即切 REST、1s 自断宽限与紧急优先通道**：Hyperliquid / Entropy、Lighter / RH Lighter、Arcus（含 `set_leverage_arcus`）走私有 WS 写通道前强制校验 `ws_healthy() && ws_rpc.is_connected()`，降级瞬间立刻 `detach` 释放挂起请求无缝回落 REST；私有 WS 进入降级态后待建连宽限期（`degraded_after`，默认 30s）届满再主动断线重连，防止首帧慢于 1s 时触发 1s 自断重连死循环（由 `should_disconnect_degraded_at` 统一门控）；紧急平仓/撤单走独立优先队列；`CoolDownBucket` 保持 HTTP `418` 封禁窗口粘性不被 `429` 覆写。
- **PopDEX 链上广播与增量 WS 语义**：`fast_cancel: false`、`ws_pushes_position_snapshots() = false`，广播后收据轮询走 `RpcCallKind::PostSendReceipt` 免读冷却且 429 转 `UnknownOutcome` 绝不重复下单；WS 回执就绪时 0ms 直接返回；WS `position` 帧为单标的增量推送，仅只读校验 `reconcile.last_fill_at`，严禁推进账户级全量快照水位（避免误拒同步进行中的 REST 全量持仓快照），增量仓位合并保留其他币种。
- **Arch 与多所对账**：Arch 市价取整严格按买卖方向，拒绝零精度限价/触发价，未知市场单次刷新后 fail-closed，批量 BBO 记录过期时间戳防陈旧价差；Entropy 暂存主网帧待 `io` 帧齐备后合并发布；Lighter 重连强制刷新鉴权令牌；Arcus 批量响应不因顶层字段误短路保障部分失败自动回滚。
