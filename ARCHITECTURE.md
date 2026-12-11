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
| `crates/core` | `Instrument`、`OrderBook`、`OrderInfo`、`OrderStatus` 状态机、`Decimal` 精度数学（`align_down`/`align_up`/`align_qty_pair`/`lcm_decimal`/`is_flat`）、`VenueError`、`PrivateEvent` | 零网络、零 SQLite、零 Tauri |
| `crates/venues` | 6 家交易所公共/账户驱动、纯 Rust 签名、共享 `reqwest::Client` 热重建（`reset_http_client`）、代理配置（`proxy.json`）、WS 重连与指数退避 | 只读/签发接口，通过 `PrivateEvent` 上报，不持有业务状态 |
| `crates/market_data` | `MarketCatalog` 本地标的缓存与共同标的排序；`RealtimeEngine` 公共行情多路复用 WS、`owner` 级订阅隔离、`effective_book_ts` 与 `is_stale`（10s）、`reconnect_all` | 纯公共行情层，绝不含策略统计 |
| `crates/execution` | `ExecutionEngine` 统一写网关（精度对齐、`cloid` 防重、熔断器不拦 `reduce_only`、`bump_and_flatten_leg`）、`OrderStore`（跨账户 `(account_id, order_id)` 隔离与成交去重）、`ReconcileEngine`、`AccountManager`（杠杆缓存 `ensure_leverage` 与 `reconnect_all_accounts`） | 不含具体策略信号或选币逻辑 |
| `crates/strategy` | 通用策略底座（`store` / `runtime` / `guard` / `rescue` / `round_tracker`）+ `spread/` 价差均值回归独立子模块 | 零 `rusqlite`、零 `tauri`；策略逻辑隔离在子目录 |
| `src-tauri` | Tauri v2 桌面壳层、33 个 IPC 命令、AES-256-GCM 凭证库、SQLite 持久化与有界异步写入线程、应用启停生命周期 | 唯一持有磁盘与 UI 桥接的层 |

## 2. 四大核心数据流

1. **公共行情流**：`MarketCatalog` 启动从 SQLite 回填并后台异步刷新；`RealtimeEngine` 按 `ui ∪ pinned` 聚合订阅并维持每交易所单条多路复用 WS；每次盘口帧更新 `last_ws_frame_at`，通过 `effective_book_ts = max(book.ts, last_ws_frame_at)` 防止安静标的误判过期。
2. **下单与对账流**：手动交易与策略下单统一经 `ExecutionEngine::place_order` -> `Decimal` 精度对齐 -> `cloid` 防重与熔断检查（`reduce_only` 豁免） -> 交易所下单。返回 `UnknownOutcome` 或撤单不确定态时，强制进入 `Unresolved` 并交由 `ReconcileEngine` 经 REST 短轮询核验。
3. **策略调度与轮次排他锁**：`AppState::init` 同步装载配置但不 spawn；Tauri `.setup()` 就绪后调用 `start_enabled_strategies()`。每策略持有独立 `tokio::sync::Mutex<()>` 轮次锁，双腿并发发单、REST 核验与 5 步救援全程持锁；停止/删除/紧急全停/一键平仓/应用退出通过 `AtomicBool + Notify` 协作通知并等待持锁排空（上限 3s，绝不 `abort()`，绝不自动撤单/平仓）。
4. **代理热切换流**：`set_proxy` 写入 `proxy.json` -> 立即调用 `deun_venues::transport::reset_http_client()` 重建共享 HTTP 客户端 -> 后台并发触发 `realtime.reconnect_all()` 与 `accounts.reconnect_all_accounts()`，完成零撤单热切换。

## 3. `PremiumStore` 依赖反转模式

为保持 `crates/strategy` 零 SQLite 依赖，策略底座在 `crates/strategy/src/store.rs` 定义轻量 trait `PremiumStore`（`load_recent_minutes` / `upsert_minute` / `prune_older_than`）。`src-tauri/src/storage.rs` 为 `Storage` 实现该 trait，并在 `AppState::init` 注入 `StrategyManager`：
- 启动时回填近 24 小时分钟桶样本，消除重启冷启动；
- 运行期分钟桶更新经有界后台写入线程（`deun-sqlite-writer`）异步落盘，避免同步 SQLite 锁阻塞 Tokio 工作线程。

## 4. 便携数据目录与 `deun.db` 表结构

可执行文件同级 `data/` 目录保存全部运行数据：

```text
data/
├── deun.db        # SQLite (WAL + busy_timeout=5000ms)
├── vault.key      # 32 字节 AES-256-GCM 主密钥（0600 权限，损坏绝不覆盖）
├── proxy.json     # 可选自定义代理（留空自动回退系统代理）
└── logs/          # 本地运行日志目录
```

`deun.db` 4 张核心表：
- `accounts`：账户元数据与 AES-256-GCM 加密凭证密文（`creds_enc`）。
- `instruments`：各交易所全量合约规格缓存（支持零网络瞬时搜索）。
- `settings`：策略配置列表、订单快照、策略回合记录与成交记录。
- `premium_minutes`：`(pair_key, minute_ts)` 主键存储 1 分钟价差桶（`mid_bps` / `sell_a_buy_b_bps` / `buy_a_sell_b_bps`），启动自动清理超过 90 天的历史行。
