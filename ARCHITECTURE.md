# ARCHITECTURE.md — 系统架构总览

## 1. 6-crate 分层职责与依赖图

```text
                    ┌──────────────────────────────┐
                    │   src-tauri (deun)           │
                    │  33 IPC · SQLite · Vault     │
                    │  生命周期 · 事件桥接         │
                    └──────────────┬───────────────┘
                                   │
          ┌────────────────────────┼────────────────────────┐
          ▼                        ▼                        ▼
┌──────────────────┐     ┌──────────────────┐     ┌──────────────────┐
│  crates/strategy │────▶│ crates/execution │────▶│crates/market_data│
│ 通用底座+spread/ │     │ 写网关·账户·对账 │     │ 目录缓存·行情 WS │
└──────────────────┘     └────────┬─────────┘     └────────┬─────────┘
                                  │                        │
                                  └───────────┬────────────┘
                                              ▼
                                    ┌──────────────────┐
                                    │  crates/venues   │
                                    │ 6 家驱动·HTTP/WS │
                                    └────────┬─────────┘
                                             ▼
                                    ┌──────────────────┐
                                    │   crates/core    │
                                    │ 模型·精度·状态机 │
                                    └──────────────────┘
```

| Crate | 核心职责 | 严格边界 |
|---|---|---|
| `crates/core` | `Instrument`、`OrderBook`、`OrderInfo`、`OrderStatus` 状态机、`Decimal` 精度数学（`align_down`/`align_up`/`align_qty_pair`/`lcm_decimal`/`is_flat`）、强类型 `RejectReason` 与 `VenueError`、`PrivateEvent` | 零网络、零 SQLite、零 Tauri |
| `crates/venues` | 6 家交易所公共/账户驱动、纯 Rust 签名、共享 `reqwest::Client` 热重建（`reset_http_client`）、代理配置（`proxy.json`）、WS 重连与指数退避 | 只读/签发接口，通过 `PrivateEvent` 上报，不持有业务状态 |
| `crates/market_data` | `MarketCatalog` 本地标的缓存与共同标的排序；`RealtimeEngine` 公共行情多路复用 WS、零拷贝 `get_book_arc`、`subscribe_events` 事件广播、`owner` 级订阅隔离、`effective_book_ts` 与 `is_stale`（10s）、`reconnect_all` | 纯公共行情层，绝不含策略统计 |
| `crates/execution` | `ExecutionEngine` 统一写网关（`Decimal` 精度对齐、`cloid` 防重、`bump_and_flatten_leg`，无越权全局熔断或本地名义额拦截）、`OrderStore`（跨账户 `(account_id, order_id)` 隔离、成交去重、乱序/迟到成交守恒）、`ReconcileEngine`（`wait_order_settled` 双轨异步结清、`verify_dual_leg_positions_stable` 稳态核验）、`AccountManager`（账户费率单一数据源、杠杆缓存 `ensure_leverage` 与 `reconnect_all_accounts`） | 不含具体策略信号或选币逻辑 |
| `crates/strategy` | 通用策略底座（`store` / `runtime` / `guard` / `rescue` / `round_tracker`）+ `spread/` 价差均值回归独立子模块 | 零 `rusqlite`、零 `tauri`；策略逻辑隔离在子目录 |
| `src-tauri` | Tauri v2 桌面壳层、33 个 IPC 命令、AES-256-GCM 凭证库、SQLite 持久化与有界异步写入线程、便携版 WebView2 目录与崩溃日志钩子、应用启停生命周期 | 唯一持有磁盘与 UI 桥接的层 |

## 2. 四大核心数据流

1. **公共行情与零拷贝事件流**：`MarketCatalog` 启动从 SQLite 回填并后台异步刷新；`RealtimeEngine` 按 `ui ∪ pinned` 聚合订阅并维持每交易所单条多路复用 WS；每次盘口帧更新 `last_ws_frame_at` 并广播 `MarketEvent::OrderBookUpdated`，策略与 UI 分别通过 `get_book_arc` / `subscribe_events` 消费，通过 `effective_book_ts = max(book.ts, last_ws_frame_at)` 防止安静标的误判过期。
2. **下单、双轨异步结清与对账流**：手动交易与策略下单统一经 `ExecutionEngine::place_order` -> `Decimal` 精度对齐 -> `cloid` 防重 -> 交易所下单。对 Lighter / RH Lighter / Arcus / Ondo Perps 等异步回包非终态订单，并发调用 `ReconcileEngine::wait_order_settled`（WS `OrderUpdated` 与主动 REST 查单并行赛跑，超时转 `Unresolved` 绝不静默标为 `Canceled`）。
3. **事件驱动策略调度与轮次排他锁**：`AppState::init` 同步装载配置与账户费率缓存但不 spawn；Tauri `.setup()` 就绪后调用 `start_enabled_strategies()`。每策略派生 1s 独立零拷贝 BBO 采样协程 + 事件驱动主循环，并持有独立 `tokio::sync::Mutex<()>` 轮次锁，被动持仓失衡巡检、开仓前首帧/保证金守卫、双腿并发发单、异步结清、稳态持仓核验与三分支救援（含同向双倍敞口双腿全平）全程持锁；停止/删除/紧急全停/一键平仓/应用退出通过 `AtomicBool + Notify` 协作通知并等待持锁排空（上限 3s，绝不 `abort()`，绝不自动撤单/平仓）。
4. **代理热切换流**：`set_proxy` 写入 `proxy.json` -> 立即调用 `deun_venues::transport::reset_http_client()` 重建共享 HTTP 客户端 -> 后台并发触发 `realtime.reconnect_all()` 与 `accounts.reconnect_all_accounts()`，完成零撤单热切换。

## 3. `PremiumStore` / `RoundStore` 依赖反转与账户费率单一数据源

- **`PremiumStore` 与 `RoundStore` 依赖反转**：为保持 `crates/strategy` 零 SQLite 依赖，策略底座在 `crates/strategy/src/store.rs` 定义轻量 trait `PremiumStore` 与 `RoundStore`（`load_open_rounds` / `save_open_rounds`）。`src-tauri/src/storage.rs` 为 `Storage` 实现双 trait 并在 `AppState::init` 注入 `StrategyManager`，启动回填近 24 小时分钟桶样本与在途 `open_rounds` 持仓成本，运行期经有界异步写入线程（`deun-sqlite-writer`）落盘。
- **账户费率单一数据源**：用户在账户页维护每账户 `maker_fee_pct` / `taker_fee_pct`，落盘于 `accounts` 表并同步注入 `AccountManager` 内存缓存。策略执行与 24h 标定分析统一从 `AccountManager::lookup_account_taker_fee_bps` 实时读取（`taker_fee_pct * 100.0`），策略界面绝不重复输入手续费。

## 4. 便携数据目录与 `deun.db` 表结构

可执行文件同级 `data/` 目录保存全部运行数据与便携版 WebView2 缓存（不污染系统 C 盘）：

```text
data/
├── deun.db        # SQLite (WAL + busy_timeout=5000ms)
├── vault.key      # 32 字节 AES-256-GCM 主密钥（0600 权限，损坏绝不覆盖）
├── proxy.json     # 可选自定义代理（留空自动回退系统代理）
├── webview/       # Windows 便携版 WebView2 用户数据目录
└── logs/          # 5 MiB 滚动运行日志 deun.log（最多 3 份备份）与 panic crash.log
```

`deun.db` 4 张核心表：
- `accounts`：账户元数据、手续费率与 AES-256-GCM 加密凭证密文（`creds_enc`）。
- `instruments`：各交易所全量合约规格缓存（支持零网络瞬时搜索）。
- `settings`：策略配置列表、在途回合 `open_rounds`、订单快照、策略回合记录与成交记录。
- `premium_minutes`：`(pair_key, minute_ts)` 主键存储 1 分钟扣费前原始盘口价差桶（`mid_bps` / `sell_a_buy_b_bps` / `buy_a_sell_b_bps`），启动自动清理超过 90 天的历史行。

完整逐文件清册与调用关系详见 [docs/FILE_MAP.md](docs/FILE_MAP.md)。
