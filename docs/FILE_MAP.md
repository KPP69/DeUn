# FILE_MAP.md — 全仓库逐文件清册与调用关系

本文档逐一列出 `DeUn` 仓库全部源码、测试、配置与文档文件（排除 `node_modules/`、`target/`、`.git/`；`src-tauri/gen/` 按目录汇总），说明各文件核心职责与关键导出/调用关系。

---

## 1. 根目录与工程配置

| 文件路径 | 核心职责与关键内容 |
|---|---|
| `.github/workflows/ci.yml` | GitHub Actions CI 工作流：`Linux Check`（`cargo test` / `cargo clippy -D warnings` / `npm test` / `npm run build`）与 `Windows Portable Build`（单文件便携版 `deun.exe`） |
| `.gitignore` | Git 忽略规则（`target/`、`node_modules/`、`dist/`、`data/` 等运行期与构建产物） |
| `AGENTS.md` | 仓库施工总规范、安全红线、架构边界与测试门禁要求 |
| `ARCHITECTURE.md` | 6-crate 分层架构图、四大核心数据流、`PremiumStore` 依赖反转与 `deun.db` 表结构 |
| `Cargo.toml` | Rust 工作区根配置（6-crate 成员与统一依赖版本） |
| `README.md` | 项目总览、6 家受支持交易所、本地开发/测试/便携打包命令与文档导航 |
| `index.html` | Vite 前端 HTML 入口模板 |
| `package.json` | 前端项目 `deun` 依赖、脚本（`dev` / `build` / `test` / `tauri`） |
| `package-lock.json` | npm 依赖锁文件 |
| `postcss.config.js` | PostCSS 插件配置（Tailwind CSS + Autoprefixer） |
| `tailwind.config.js` | Tailwind 主题令牌映射（`ds-*` 语义色、圆角、阴影与层级） |
| `tsconfig.json` | TypeScript 主编译配置（`src/` 与 `tests/`） |
| `tsconfig.node.json` | Vite / Node 构建脚本专用 TypeScript 配置 |
| `vite.config.ts` | Vite 生产打包与 Tauri 开发服务配置 |
| `vitest.config.ts` | Vitest 单元测试与属性测试配置 |
| `scripts/gen_icon.py` | 桌面应用图标（`.ico` / `.png`）生成脚本 |

---

## 2. 文档体系（`docs/`）

| 文件路径 | 核心职责与关键内容 |
|---|---|
| `docs/INVARIANTS.md` | 实盘风控与核心不变量账本（I1–I21），逐条锚定实现位置与守门测试 |
| `docs/STRATEGIES.md` | 通用策略底座接入规范与统一价差均值回归策略闭环说明 |
| `docs/VENUES.md` | 6 家交易所协议对照表、传输安全红线、强类型 `RejectReason` 映射表与新所接入清单 |
| `docs/FILE_MAP.md` | 本文件：全仓库逐文件清册与调用关系 |

---

## 3. `crates/core`（领域模型、精度数学与状态机）

| 文件路径 | 核心职责与关键导出/调用关系 |
|---|---|
| `crates/core/Cargo.toml` | `deun-core` crate 清单（零网络、零 SQLite、零 Tauri） |
| `crates/core/src/lib.rs` | 统一重导出全部领域类型、精度函数、错误枚举与双 trait |
| `crates/core/src/account.rs` | `AccountLive`、`LivePosition`、`LegRef`、`VenueCredentials` 等账户与仓位模型 |
| `crates/core/src/book.rs` | `OrderBook`、`PriceLevel` 与 `BookState`（L2 快照/增量维护、序列断档与交叉盘口检测） |
| `crates/core/src/error.rs` | 强类型 `RejectReason`、`VenueError`（区分 `pre_send()` / `UnknownOutcome` / `RateLimited` / `Rejected`）与 `VenueResult` |
| `crates/core/src/event.rs` | 交易所向执行层单向推送的 `PrivateEvent`（账户快照、订单更新、成交回报、连接状态） |
| `crates/core/src/market.rs` | `Instrument`、`Ticker`、`StreamKind`、`StreamPlan` 等合约目录与行情模型 |
| `crates/core/src/order.rs` | `Order`、`OrderInfo`、`OrderStatus` 不可逆终态状态机（`is_terminal` / `apply_fill`）与 `TradeInfo` |
| `crates/core/src/precision.rs` | `Decimal` 精度数学：`to_decimal`、`align_down`、`align_up`、`lcm_decimal`、`align_qty_pair`、`is_flat` |
| `crates/core/src/request.rs` | `OrderRequest`、`AccountCredentials` 等下单与凭证请求 DTO |
| `crates/core/src/sanitize.rs` | `strip_urls` 与 `sanitize_error`：剥离原始 `http(s)/ws(s)` URL、映射常见网络/HTTP 错误为简洁中文、UTF-8 安全 200 字符截断 |
| `crates/core/src/symbol.rs` | `normalize_base_symbol` 跨所标的名归一化（兼容 `io:` 前缀与后缀剥离） |
| `crates/core/src/venue.rs` | `PublicVenue` 与 `PrivateVenue` 双 trait 定义 |
| `crates/core/src/venue_capabilities.rs` | 各交易所能力矩阵（`max_orders_per_min`、杠杆/逐仓/只减仓支持与表单 schema） |
| `crates/core/tests/proptest_core_invariants.rs` | 核心不变量 I1–I3 属性测试（精度对齐、终态不可逆、盘口状态机） |

---

## 4. `crates/venues`（6 家交易所纯 Rust 驱动与传输层）

| 文件路径 | 核心职责与关键导出/调用关系 |
|---|---|
| `crates/venues/Cargo.toml` | `deun-venues` crate 清单（纯 Rust 密码学，零外部 DLL） |
| `crates/venues/src/lib.rs` | 6 家交易所工厂注册：`all_public_venues`、`find_public_venue`、`build_private_venue`、`venue_display_name` |
| `crates/venues/src/common.rs` | 公共辅助：`now_ms`、`format_f64_decimal`（零科学计数法）、`AccountWsState`（账户 WS 健康状态机） |
| `crates/venues/src/transport/mod.rs` | 传输层模块入口，导出 `http`、`ws`、`proxy` |
| `crates/venues/src/transport/proxy.rs` | `proxy.json` 读写、`ProxyConfig` 解析与 `redact_proxy_url` 凭证脱敏 |
| `crates/venues/src/transport/http.rs` | 共享 `reqwest::Client` 管理与 `reset_http_client()` 代理热重建 |
| `crates/venues/src/transport/ws.rs` | 统一代理穿透 `connect_ws`、`WsBackoff` 指数退避、超时发送辅助 |
| `crates/venues/src/hyperliquid/mod.rs` | Hyperliquid & Entropy（HIP-3）双所适配器入口 |
| `crates/venues/src/hyperliquid/catalog.rs` | HL/Entropy 永续合约元信息、资产索引与行情拉取 |
| `crates/venues/src/hyperliquid/stream.rs` | HL/Entropy 公共 `l2Book` WS 帧解析 |
| `crates/venues/src/hyperliquid/eip712.rs` | EIP-712 域分隔符与类型化哈希实现 |
| `crates/venues/src/hyperliquid/sign.rs` | secp256k1 + MessagePack 签名、单调毫秒 nonce 与 Agent 签名 |
| `crates/venues/src/hyperliquid/order.rs` | 下单/撤单/改杠杆构造与 `classify_hyperliquid_error` 强类型拒单分类 |
| `crates/venues/src/hyperliquid/rest.rs` | REST 查单/成交/持仓（含 `extraAgents` 非阻塞预检与 `hold` 扣除） |
| `crates/venues/src/hyperliquid/account_ws.rs` | 账户 WS（`webData2` / `orderUpdates` / `userFills` / `post` 错误分类、`coin_matches_dex` 同钱包主所/HIP-3 严格隔离与防闪 0） |
| `crates/venues/src/lighter/mod.rs` | Lighter & RH Lighter（`dex = 157`）双所适配器入口 |
| `crates/venues/src/lighter/catalog.rs` | Lighter/RH Lighter 合约目录、8h->1h 资金费率折算与行情拉取 |
| `crates/venues/src/lighter/stream.rs` | `order_book/{market_id}` 增量解析与 `nonce` 断档重订检测 |
| `crates/venues/src/lighter/sign.rs` | 纯 Rust ECgFp5 + Poseidon2（`goldilocks-crypto` + `poseidon-hash`）签名与价格/数量/IMF 缩放 |
| `crates/venues/src/lighter/order.rs` | 下单/撤单/改杠杆、官方错误码（`21104` / `21706` / `21638` 等）强类型映射与 nonce 重置 |
| `crates/venues/src/lighter/rest.rs` | REST 持仓、订单、成交查询与只读认证令牌 6h 续签 |
| `crates/venues/src/lighter/account_ws.rs` | Lighter 账户 WS（`account_all` / `user_stats`）与重连管理 |
| `crates/venues/src/arcus/mod.rs` | Arcus 交易所适配器入口 |
| `crates/venues/src/arcus/catalog.rs` | Arcus 合约目录（含动态阶梯 `tickTiers`）与行情拉取 |
| `crates/venues/src/arcus/stream.rs` | Arcus 公共 `l2Orderbook` WS 快照/增量解析 |
| `crates/venues/src/arcus/sign.rs` | Ed25519 + 规范化 JSON（RFC 8032）+ 单调纳秒时间戳签名 |
| `crates/venues/src/arcus/order.rs` | 下单/撤单/改杠杆与 `classify_arcus_error` 强类型拒单分类 |
| `crates/venues/src/arcus/rest.rs` | REST 查单/持仓与 HTTP `Date` 时钟偏移校准 |
| `crates/venues/src/arcus/account_ws.rs` | Arcus 账户 WS 持仓、余额与成交推送 |
| `crates/venues/src/ondoperps/mod.rs` | Ondo Perps 交易所适配器入口 |
| `crates/venues/src/ondoperps/catalog.rs` | Ondo Perps 合约目录与行情拉取 |
| `crates/venues/src/ondoperps/stream.rs` | Ondo Perps 公共 `depthBooksPerps` WS 解析 |
| `crates/venues/src/ondoperps/sign.rs` | HMAC-SHA256 鉴权签名与服务端毫秒时钟校准 |
| `crates/venues/src/ondoperps/order.rs` | 下单/撤单/改杠杆与 `classify_ondoperps_error` 强类型拒单分类 |
| `crates/venues/src/ondoperps/rest.rs` | REST 查单/持仓/余额与 `timestamp too far` 时钟自适应 |
| `crates/venues/src/ondoperps/account_ws.rs` | Ondo Perps 账户 WS 登录鉴权、增量持仓合并与降级状态恢复 |
| `crates/venues/tests/proptest_venues_invariants.rs` | 驱动层不变量 I4–I6 属性测试（代理脱敏、Lighter 签名、格式与 WS 状态机） |

---

## 5. `crates/market_data`（本地目录与公共行情多路复用引擎）

| 文件路径 | 核心职责与关键导出/调用关系 |
|---|---|
| `crates/market_data/Cargo.toml` | `deun-market-data` crate 清单 |
| `crates/market_data/src/lib.rs` | 导出 `MarketCatalog`、`RealtimeEngine`、`MarketEvent`、`CommonSymbolRank` |
| `crates/market_data/src/catalog.rs` | 本地全量合约缓存、快速搜索、共同标的交集与 `rank_common_symbols_with_max_diff` |
| `crates/market_data/src/realtime.rs` | 每所单连接多路复用公共 WS、`owner` 级 `ui ∪ pinned` 订阅、零拷贝 `get_book_arc`、`subscribe_events`、10s 盘口新鲜度与 `reconnect_all` |
| `crates/market_data/tests/proptest_market_data.rs` | 行情层不变量 I7 属性测试（交集确定性、盘口新鲜度、多 `owner` 隔离） |

---

## 6. `crates/execution`（统一写网关、订单账本、账户与对账中心）

| 文件路径 | 核心职责与关键导出/调用关系 |
|---|---|
| `crates/execution/Cargo.toml` | `deun-execution` crate 清单 |
| `crates/execution/src/lib.rs` | 导出 `ExecutionEngine`、`ExecutionError`、`AccountManager`、`OrderStore`、`ReconcileEngine`、`ExecutionEvent` |
| `crates/execution/src/accounts.rs` | `AccountManager`：账户连接生命周期、每账户费率单一数据源（`set_account_fees` / `lookup_account_taker_fee_bps`）、杠杆缓存 `ensure_leverage`、真实持仓 `position_qty` 与 `reconnect_all_accounts` |
| `crates/execution/src/orders.rs` | `OrderStore`：按 `cloid` 主索引 + `(account_id, oid)` 复合反向索引、终态不可逆、成交去重、`real_fill_vwap` 真实成交均价保护、三振缺失计数 `missing_strikes`、`pending_orphan_fills` 乱序重放与迟到成交归档累加 |
| `crates/execution/src/reconcile.rs` | `ReconcileEngine`：双轨异步结清 `wait_order_settled`（WS + REST 赛跑）、三振保护（连续 3 次 `NotFound` 方转 `Canceled`）、按账户健康/降级自适应对账 `spawn_adaptive_periodic`（20s/5s）、`poll_until_resolved` 与双腿稳态持仓核验 `verify_dual_leg_positions_stable` |
| `crates/execution/src/engine.rs` | `ExecutionEngine`：统一写网关（`place_order` / `cancel_order` / `bump_and_flatten_leg`，`Decimal` 精度对齐、`cloid` 防重、`OrderPinGuard` 非只减仓冷启动盘口钉住 3s RAII 释放，无越权全局熔断） |
| `crates/execution/tests/proptest_execution_invariants.rs` | 执行层不变量 I8–I11 属性测试（跨账户隔离、终态不可逆、乱序/迟到成交、费率换算、`wait_order_settled`） |

---

## 7. `crates/strategy`（通用策略底座 + 价差均值回归子模块）

| 文件路径 | 核心职责与关键导出/调用关系 |
|---|---|
| `crates/strategy/Cargo.toml` | `deun-strategy` crate 清单（零 `rusqlite`、零 `tauri`） |
| `crates/strategy/src/lib.rs` | 导出 `StrategyManager`、`StrategyEvent`、`PremiumStore`、`RoundStore`、`RescueEngine`、`spread::*` |
| `crates/strategy/src/store.rs` | 依赖反转持久化 trait `PremiumStore`、`RoundStore` 与 `PremiumMinuteRow`（保持策略层零 `rusqlite`） |
| `crates/strategy/src/guard.rs` | 1 账户 1 策略独占检查、账户/WS/未结清订单/冷启动首帧快照健康检查（开仓强制、平仓豁免）、10s 盘口新鲜度守卫 |
| `crates/strategy/src/round_tracker.rs` | `RoundTracker` 按真实成交量记录开平仓轮次与扣费净收益，支持经 `RoundStore` 持久化并跨重启恢复在途 `open_rounds` |
| `crates/strategy/src/rescue.rs` | `RescueEngine` 双分支最小损失与清尾仓救援引擎（Branch A `CarryMicroImbalance`/轻腿补齐/重腿 4 档滑点；Branch B 直平 `reduce_only`/遇 `MinNotional` 单次 `bump_and_flatten_leg`/失败暂停） |
| `crates/strategy/src/runtime.rs` | `StrategyManager` 多策略生命周期、非 Tokio 安全 `hydrate_instances`、`strategy_round_lock` 排他锁与 3s 协作停机 |
| `crates/strategy/src/spread/mod.rs` | 价差均值回归策略独立子模块入口 |
| `crates/strategy/src/spread/config.rs` | `SpreadParams`、`StrategyInstance`、`StrategyView`、`AutoPoolAnalysis`、`validate_spread_params` 与不支持旧策略类型清理 |
| `crates/strategy/src/spread/premium.rs` | 1 分钟扣费前原始盘口桶（1440 窗口、`WARMUP_MIN_MINUTES = 30`）、扣费净值 P50/P90 自动标定与 11 档触发频次 |
| `crates/strategy/src/spread/pool.rs` | `AutoPool` 20s 低频同步、全池先排后配（50% 净空间 + 50% 双向最小频次平均秩）与 `select_active_symbol` 持仓锁币 |
| `crates/strategy/src/spread/signal.rs` | `SpreadSignalEngine`：边际利润联合走档 `crossable_base`、归一化双腿库存斜坡、50% 止盈平仓、严格 LCM 局部平仓与精确双腿全平清微差 |
| `crates/strategy/src/spread/rate_guard.rs` | `RateGuard`（60s 开仓频控保留 15% 额度）与 `SpreadCooldownGuard`（快照去重 + 强类型 4 类分级冷却） |
| `crates/strategy/src/spread/runner.rs` | 1s 独立零拷贝 BBO 采样协程 + 事件驱动主循环 + 被动持仓失衡/孤儿巡检 + 开仓前双腿可用保证金校验（1.05x 缓冲）+ 统一 30m 预热与回填（持仓平仓豁免）+ 真持仓铁律锁币 + 双轨异步结清与救援编排 |
| `crates/strategy/tests/proptest_strategy_invariants.rs` | 策略层不变量 I12–I18 属性测试（账号独占、扣费净值标定、全池先排后配、`crossable_base`、归一化斜坡、防粉尘 LCM/全平、频控） |
| `crates/strategy/tests/sim_spread_closed_loop.rs` | 内存双边 L2 撮合仿真与 `proptest` 闭环测试（开仓->斜坡加仓->50% 止盈局平->跨重启回填->精确全平，校验敞口上限、盘口去重、LCM 防粉尘与跨重启净盈亏守恒） |

---

## 8. `src-tauri`（Tauri v2 桌面壳层、IPC、持久化与安全）

| 文件路径 | 核心职责与关键导出/调用关系 |
|---|---|
| `src-tauri/Cargo.toml` | 桌面二进制 `deun` 清单 |
| `src-tauri/build.rs` | Tauri v2 构建脚本 |
| `src-tauri/tauri.conf.json` | 应用标识、打包配置（无静态 `windows` 数组，由代码绑定便携版 `./data/webview`） |
| `src-tauri/capabilities/default.json` | Tauri v2 主窗口默认权限声明 |
| `src-tauri/icons/icon.ico` / `icon.png` | Windows / 通用应用图标资源 |
| `src-tauri/gen/`（目录汇总） | Tauri 构建期自动生成的 schema 与能力清单产物 |
| `src-tauri/src/main.rs` | 桌面进程入口（Windows Release 隐藏控制台），调用 `deun_lib::run()` |
| `src-tauri/src/lib.rs` | `rustls` 默认 CryptoProvider 安装、全局 panic `crash.log` 钩子、双通道 `tracing`（stderr + 5 MiB 滚动 `deun.log`）、便携版主窗口创建、33 个 IPC 注册与优雅退出 |
| `src-tauri/src/logging.rs` | `RollingFileWriter`：线程安全 5 MiB 大小滚动运行日志写入器（`<data_dir>/logs/deun.log`，最多保留 3 份历史备份） |
| `src-tauri/src/state.rs` | `AppState` 全局依赖装配（非 Tokio 安全 `init`、注入 `PremiumStore`/`RoundStore`、`ExecutionEngine::with_realtime`、账户费率缓存与 `push_log` 滚动落盘） |
| `src-tauri/src/storage.rs` | SQLite（WAL）持久化、AES-256-GCM 凭证库（`vault.key` 防覆盖）、有界异步写入线程与 `PremiumStore` / `RoundStore`（`settings.open_rounds`）实现 |
| `src-tauri/src/bridge.rs` | 后端 `MarketEvent` / `ExecutionEvent` / `StrategyEvent` -> 前端 Tauri Event 桥接与 20s/5s 自适应定期对账启动 |
| `src-tauri/src/commands/mod.rs` | IPC 命令模块导出 |
| `src-tauri/src/commands/accounts.rs` | 账户增删改查（含费率同步至 `AccountManager`）、引用账户禁删、连接/断开、代理热切换 |
| `src-tauri/src/commands/market.rs` | 合约目录查询/刷新、公共行情流订阅（`async fn`）、24h 溢价与 Auto 池分析命令 |
| `src-tauri/src/commands/trading.rs` | 手动下单（`ioc`/`market` 非终态自动调用 `wait_order_settled` 5s 结清）、撤单、订单与成交记录查询 |
| `src-tauri/src/commands/strategy.rs` | 策略保存/启停/删除（`async fn`）、紧急全停、一键平仓（自动等待 `wait_order_settled` 5s 结清并按真实成交与实时费率记入 `manual_close` 回合盈亏落盘）、24h 溢价与 Auto 池分析、策略列表与回合记录查询 |
| `src-tauri/tests/proptest_storage_and_state.rs` | 持久化与状态不变量 I17 属性测试（Vault 加解密、`premium_minutes` 回填与清理） |

---

## 9. `src/`（React + TypeScript 前端交易台）

### 9.1 入口、样式、工具库与 Hooks

| 文件路径 | 核心职责 |
|---|---|
| `src/main.tsx` | React 18 挂载入口与全局主题初始化 |
| `src/App.tsx` | 顶级页面路由与 `ErrorBoundary` 包裹 |
| `src/index.css` | Tailwind 基础层与全局排版/滚动条样式 |
| `src/styles/tokens.css` | 亮/暗双主题 CSS 变量设计令牌（WCAG AA 对比度） |
| `src/vite-env.d.ts` | Vite 静态资源类型声明 |
| `src/lib/types.ts` | 前后端一致的 TypeScript DTO 与 `DEFAULT_PARAMS` 默认参数 |
| `src/lib/tauri.ts` | 类型安全的 `invoke` / `listen` Tauri IPC 封装 |
| `src/lib/venues.ts` | 6 家交易所前端显示名、标签与表单元信息辅助 |
| `src/lib/symbol.ts` | 标的名展示归一化与格式化 |
| `src/lib/format.ts` | 价格、数量、盈亏、时间与 bps 格式化工具 |
| `src/lib/escapeStack.ts` | 嵌套弹窗 `Esc` 键关闭栈管理 |
| `src/lib/virtualWindow.ts` | 长列表虚拟滚动窗口计算 |
| `src/hooks/useInvoke.ts` | 通用 IPC 异步请求状态封装 |
| `src/hooks/useLiveStream.ts` | 实时行情/账户/订单/策略事件流订阅与状态同步 |
| `src/hooks/useMarketSearch.ts` | 本地合约目录防抖搜索与筛选 |
| `src/hooks/useStrategies.ts` | 策略列表加载、启停、编辑、删除与 24h 分析调用 |
| `src/hooks/useTradingData.ts` | 交易页实时盘口、持仓、活动挂单与成交聚合 |
| `src/hooks/useVenueSchemas.ts` | 交易所接入凭证表单 Schema 加载 |

### 9.2 Zustand 状态存储（`src/store/`）

| 文件路径 | 核心职责 |
|---|---|
| `src/store/useAppStore.ts` | 当前导航页签与全局应用状态 |
| `src/store/useAccountStore.ts` | 账户列表、费率、实时余额/持仓与连接状态 |
| `src/store/useAccountUiStore.ts` | 账户页弹窗与编辑态 UI 控制 |
| `src/store/useVenueStore.ts` | 交易所元数据与合约目录缓存 |
| `src/store/useLiveStore.ts` | 实时盘口快照与流订阅状态 |
| `src/store/useDataUiStore.ts` | 行情数据页排序锁、搜索与筛选状态 |
| `src/store/useStrategyUiStore.ts` | 策略页编辑器与 24h 分析面板导航状态 |
| `src/store/useConsoleStore.ts` | 底部控制台日志/告警消息队列 |
| `src/store/useShellActions.ts` | 顶部栏紧急全停、全局刷新等跨页动作 |
| `src/store/useThemeStore.ts` | 亮/暗主题持久化切换 |
| `src/store/useToastStore.ts` | 全局轻提示（Toast）队列管理 |

### 9.3 页面与业务组件（`src/pages/` & `src/components/`）

| 文件路径 | 核心职责 |
|---|---|
| `src/pages/AccountPage.tsx` | 账户管理页（凭证管理、账户费率配置、连接状态与代理入口） |
| `src/pages/DataPage.tsx` | 全市场行情页（6 所聚合、排序锁、搜索与实时 BBO 展示） |
| `src/pages/TradingPage.tsx` | 手动交易台（双所盘口、下单、持仓、活动单、成交与策略回合记录） |
| `src/pages/StrategyPage.tsx` | 策略管理页（策略列表、新建/编辑、24h 扣费净值分析面板） |
| `src/pages/SystemPage.tsx` | 系统设置页（自定义代理配置、数据目录与运行诊断） |
| `src/components/AppShell.tsx` | 桌面主壳层（侧边栏、内容区、底部控制台与 Toast） |
| `src/components/Sidebar.tsx` | 左侧导航栏与主题切换入口 |
| `src/components/AccountModal.tsx` | 新增/编辑交易所账户凭证与费率弹窗 |
| `src/components/ConsoleDrawer.tsx` | 底部运行日志与策略告警抽屉 |
| `src/components/ErrorBoundary.tsx` | React 渲染异常兜底边界 |
| `src/components/PageState.tsx` | 统一加载中、空态与错误重试占位组件 |
| `src/components/ThemeSwitcher.tsx` | 亮/暗双主题切换按钮 |
| `src/components/Toast.tsx` | 轻提示浮层渲染 |
| `src/components/strategy/StrategyList.tsx` | 策略实例表格（预热进度、有效标定中线/净上下轨、启停/分析/编辑/删除） |
| `src/components/strategy/StrategyPicker.tsx` | 新建策略类型选择入口 |
| `src/components/strategy/StrategyEditor.tsx` | 策略编辑容器（按策略类型分发专属编辑器） |
| `src/components/strategy/spread/SpreadStrategyEditor.tsx` | 价差均值回归策略专属表单（手动/Auto 双模式，零手续费输入框） |
| `src/components/strategy/spread/validate.ts` | 价差策略前端参数校验逻辑 |
| `src/components/strategy/shared/EditorPrimitives.tsx` | 策略编辑器通用表单原语 |
| `src/components/strategy/AnalyzePanel.tsx` | 24h 扣费净值标定与 Auto 池全池先排后配分析面板（含 11 档触发矩阵） |
| `src/components/trading/PositionsSection.tsx` | 持仓列表与一键平仓入口 |
| `src/components/trading/OrdersSection.tsx` | 活动挂单与历史订单列表（含撤单） |
| `src/components/trading/TradesSection.tsx` | 成交明细记录表 |
| `src/components/trading/StrategyRecordsSection.tsx` | 策略完整回合与净盈亏记录表 |
| `src/components/trading/CloseConfirm.tsx` | 平仓二次确认对话框 |
| `src/components/trading/ProtectionModal.tsx` | 10% 价格偏离保护确认弹窗 |
| `src/components/ui/*`（`Badge` / `Button` / `Checkbox` / `ConfirmDialog` / `DataTable` / `EmptyState` / `Icon` / `Input` / `Modal` / `MultiSelectDropdown` / `RefreshButton` / `SegmentedControl` / `SelectDropdown` / `Skeleton` / `Spinner` / `SplitPair` / `StatCard` / `Switch` / `SymbolLabel` / `Tooltip` / `index.ts` / `useFloatingPosition.ts`） | 统一设计系统基础 UI 组件库与浮层定位 Hook |

---

## 10. `tests/`（前端 Vitest + `fast-check` 属性测试）

| 文件路径 | 核心职责 |
|---|---|
| `tests/strategy-form.test.ts` | 策略表单整数过滤、`autoPoolSize` 边界、`DEFAULT_PARAMS` 与预热/标定阶段展示测试 |
| `tests/ui-invariants.test.ts` | 亮/暗双主题 WCAG AA 对比度与 UI 不变量属性测试 |
| `tests/order-queue.test.ts` | 订单队列单调时间戳与去重属性测试 |
| `tests/symbol-and-formatting.test.ts` | 标的名归一化与数值格式化属性测试 |
| `tests/wallet-dedup.test.ts` | 钱包地址归一化去重属性测试 |
| `tests/data-sort-lock.test.ts` | 行情表排序锁稳定性测试 |
| `tests/format.test.ts` | 价格、数量与时钟格式化单元测试 |
| `tests/trading-helpers.test.ts` | 交易台 10% 偏离保护与辅助计算测试 |
| `tests/floating-position.test.ts` | 浮层定位视口边界钳制测试 |
| `tests/virtual-window.test.ts` | 虚拟滚动窗口计算边界测试 |
| `tests/escape-stack.test.ts` | `Esc` 弹窗栈后进先出测试 |
| `tests/market-search.test.ts` | 合约目录搜索过滤准确性测试 |
