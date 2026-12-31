# DeUn 系统架构与代码地图

## 一、目录职责

### 前端（`src/`，React 18 + TypeScript + Tailwind + Zustand）

| 目录 | 职责 |
| --- | --- |
| `src/pages/` | 5 个固定业务页（`React.lazy` 按路由懒加载，主 JS gzip `~86 kB`） |
| `src/components/ui/` | 基础组件库（原生控件边界由 `src/__tests__/gates.test.ts` 守门） |
| `src/components/` | 壳层、控制台与业务子组件（`strategy/shared/` 公共壳层 + `strategy/spread/`、`strategy/rotation/` 严格隔离） |
| `src/hooks/` | `useLiveStream`（5 Hz BBO `market://books`）、`useTradingData`、`useStrategies`、`useKeyedAction`、`useWindowCloseGuard` |
| `src/store/` | Zustand 全局状态（含 `useStrategyStore`）与切页表单草稿持久化 |
| `src/lib/` | Tauri IPC（`tauri.ts`）、类型定义（`types.ts` + `generated/` 由 `ts-rs` 导出 38 个 Rust→TS DTO 绑定）、格式化（`format.ts`） |
| `src/__tests__/` | 全仓前端静态门禁（`gates.test.ts`）与根级回归测试（5 个文件；含各模块 `**/__tests__/` 子目录全前端共 29 个测试文件） |

### 后端（`src-tauri/`，Rust + Tauri v2 + SQLite WAL）

| 目录 | 职责 |
| --- | --- |
| `src-tauri/src/core/` | 核心类型、Decimal 精度、盘口状态机、`error.rs` 统一错误分类 |
| `src-tauri/src/net/` | HTTP 读写分离（`send_read`/`send_write`）、自动跟随系统代理（3s 巡检缓存）与 `ws.rs` |
| `src-tauri/src/bus/` | 内存事件总线（`BookSlot` 每币对独立槽位零全局锁）与 5 Hz BBO `market://books` 节流推送 |
| `src-tauri/src/vault/` | `./data/vault.key` + `vault.enc`（`ring::aead::AES_256_GCM`，已移除冗余 `aes-gcm` 依赖） |
| `src-tauri/src/accounts/` | 账户 CRUD 与凭证边界校验 |
| `src-tauri/src/venues/` | 7 家 DEX 适配器（组合 `VenueBase`）+ `common.rs`（`apply_polled_snapshot` / `align_price_directional` / `SwrCache` / `PrivateWsHandler`）+ `hyperliquid/signing.rs`（带 64 槽有界 `SigningKey` 缓存） |
| `src-tauri/src/market/` | 双层索引目录（`catalog.rs`，含 `BackoffMap`）与账户唯一写者（`sync.rs`） |
| `src-tauri/src/data_engine/` | SQLite WAL（`mod.rs`，含 `PRAGMA user_version` v1 迁移与 `ORDER_WRITER_CRITICAL_BACKLOG` 写者背压上限）与行情 WS |
| `src-tauri/src/store/` | 内存订单/成交存储（`orders.rs`，`VecDeque` O(1) 终态淘汰） |
| `src-tauri/src/reconcile/` | 统一对账中心（30s/120s 校对 + `SyncWatermark` 单调守卫） |
| `src-tauri/src/execution/` | 唯一写路径、`PlaceIntent::{ioc, post_only}` 构造器、保证金硬熔断（`validate_pre_trade_margin_cap`）与 `hedge.rs` |
| `src-tauri/src/strategy/` | `common.rs`（零隔离违反共享内核：`LegLiveSnapshot` / 合约符号解析 / 租约释放）、`runtime/`（`RoundLockOutcome`）、`rescue/`、`spread/` 与 `rotation/`（严格零交叉导入） |
| `src-tauri/src/commands/` | Tauri IPC 薄封装（38 命令，统一 `camelCase` DTO） |
| `src-tauri/tests/` | `gates.rs`（静态架构门禁）、`audit_remediation_regressions.rs`（审计回归测试）、`integration.rs`、`formal_invariants.rs`（24 组 `INV-*` 编号 + 6 项红队数学不变量 + Kani 钩子）、`perf_stress.rs` |

## 二、核心数据流

```text
行情: 公共 WS -> data_engine/realtime.rs -> BookSlot -> EventBus (5 Hz BBO)
                                              +-> strategy/ + useLiveStream
写链: 前端/strategy -> execution/ + hedge.rs -> venues/ (send_write 不重试)
                    -> store/orders.rs -> 超时交 reconcile/ 对账收敛
持仓: 私有 WS + reconcile/ (SyncWatermark) -> market/sync.rs (唯一写者)
```

## 三、持久化边界

- **SQLite WAL（`./data/deun.db`，基础 7 表 + v1 迁移 2 表）**：长期表 `settings`、`accounts`、`instruments`、`rotation_state`、`rotation_cycles`；90 天滚动表 `order_history`、`trade_fills`、`strategy_records`、`premium_minutes`。
- **加密凭证**：`./data/vault.key` + `vault.enc`，损毁时绝不覆写原文件。
- **纯内存态**：实时盘口、连接状态、策略运行统计与 60s 下单预算冷却。

## 四、扩展与门禁

- **新增交易所**：实现 `src-tauri/src/venues/<dex>/` 并在 `src-tauri/src/venues/mod.rs` 注册（详见 `docs/VENUES.md`）。
- **新增策略**：在 `src-tauri/src/strategy/<name>/` 与 `src/components/strategy/` 独立实现，并在 `src-tauri/src/strategy/runtime/mod.rs` 与 `src/pages/StrategyPage.tsx` 注册。
- **新增 IPC**：同步修改 `src-tauri/src/commands/`、`src-tauri/src/lib.rs`、`src/lib/tauri.ts` 并运行 `ts-rs` 导出测试刷新 `src/lib/generated/`。
- **门禁**：`src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts` 自动守门。

## 五、AB 腿策略组并发与锁序约束

- **两阶段租约守卫（`src-tauri/src/strategy/arbiter.rs`）**：`PairLeaseManager` 通过 `try_acquire_pending` 返回 `PendingLeaseGuard`（RAII 守卫，未 `.commit()` 自动回滚释放）；运行期空仓释放强制依赖 `ConfirmedFlatProof`（双腿 `connected && !degraded && ts > 0`、仓位归零、无在途/未决单）。
- **只读总闸缓存（`src-tauri/src/strategy/pairs.rs`）**：`load_pairs_cached` 与 `is_master_enabled_for_instance` 走内存 `PAIRS_CACHE`（写入失效、`Err` 强制 fail-closed 返回 `false`），一次性旧配置迁移收敛于启动阶段 `migrate_legacy_pairs_on_startup`。
- **全局锁偏序**：`STRATEGY_CONTROL_LOCK -> STRATEGY_CFG_LOCK -> PAIRS_CFG_LOCK -> DataEngine.conn`；严禁持 `std::sync::Mutex`/`RwLock` 跨越 `.await`。

## 六、全栈稳定性与安全边界加固（v2 审计收口）

- **数据库长跑稳定**：`premium_minutes` 建有 `idx_premium_minutes_ts` 索引，历史 90 天清理采用每批 10,000 行分批删（批次间释放锁）并由受 `background_tasks` 与 `runner_shutdown` 管控的 24 小时后台任务调度；`checkpoint_wal` 检查 `(busy, log, checkpointed)` 并在未完全落盘时记录告警。
- **非阻塞 IPC 与安全权限**：重型 SQLite/Vault 读写命令统一走 `async fn` + `spawn_blocking`；`src-tauri/capabilities/default.json` 严格限制 `opener:allow-open-path` 仅允许 `$EXE/data` 与 `$EXE/data/logs`（禁用 `/**` 递归通配）。
- **订单账务与退出控制面**：`OrderStore` 按 `(oid_namespace, order_id)` 隔离跨所编号、终态允许 `filled_quantity` 单调递增并自动迁移先行 WS 成交以消除 `local:*` 占位双计；`RunEvent::Exit` 同步广播全策略撤单信号；前端经 `src/lib/positions.ts` 统一执行共享钱包持仓去重。
