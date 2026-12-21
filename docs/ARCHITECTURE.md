# DeUn 系统架构与代码地图

## 一、目录职责

### 前端（`src/`，React 18 + TypeScript + Tailwind + Zustand）

| 目录 | 职责 |
| --- | --- |
| `src/pages/` | 5 个固定业务页（`React.lazy` 按路由懒加载，主 JS gzip `~81 kB`） |
| `src/components/ui/` | 基础组件库（原生控件边界由 `src/__tests__/gates.test.ts` 守门） |
| `src/components/` | 壳层、控制台与业务子组件（`strategy/`、`trading/`） |
| `src/hooks/` | `useLiveStream`（33ms 批量 `market://books`）、`useTradingData`、`useStrategies` |
| `src/store/` | Zustand 全局状态与切页表单草稿持久化 |
| `src/lib/` | Tauri IPC（`tauri.ts`）、类型定义（`types.ts`）、格式化（`format.ts`） |
| `src/__tests__/` | 全仓前端静态门禁（`gates.test.ts`） |

### 后端（`src-tauri/`，Rust + Tauri v2 + SQLite WAL）

| 目录 | 职责 |
| --- | --- |
| `src-tauri/src/core/` | 类型、Decimal 精度、盘口状态机、`error.rs` 统一错误分类 |
| `src-tauri/src/net/` | HTTP 读写分离（`send_read`/`send_write`）、热代理与 `ws.rs` |
| `src-tauri/src/bus/` | 内存事件总线与 33ms 批量 `market://books` 合帧推送 |
| `src-tauri/src/vault/` | `./data/vault.key` + `vault.enc`（AES-256-GCM） |
| `src-tauri/src/accounts/` | 账户 CRUD 与凭证边界校验 |
| `src-tauri/src/venues/` | 6 家 DEX 适配器（组合 `VenueBase`）+ `common.rs` 公共 WS 循环 |
| `src-tauri/src/market/` | 双层索引目录（`catalog.rs`）与账户唯一写者（`sync.rs`） |
| `src-tauri/src/data_engine/` | SQLite WAL（`mod.rs`，含 `PRAGMA user_version` v1 迁移）与行情 WS |
| `src-tauri/src/store/` | 内存订单/成交存储（`orders.rs`，`VecDeque` O(1) 终态淘汰） |
| `src-tauri/src/reconcile/` | 统一对账中心（30s/120s 校对 + `SyncWatermark` 单调守卫） |
| `src-tauri/src/execution/` | 唯一写路径、保证金硬熔断（`validate_pre_trade_margin_cap`）与 `hedge.rs` |
| `src-tauri/src/strategy/` | `runtime/`（含 `RoundLockOutcome`）、`rescue/`、`spread/` 与 `rotation/` |
| `src-tauri/src/commands/` | Tauri IPC 薄封装（36 命令，统一 `camelCase` DTO） |
| `src-tauri/tests/` | `gates.rs`、`integration.rs`、`formal_invariants.rs`（含 Kani 钩子） |

## 二、核心数据流

```text
行情: 公共 WS -> data_engine/realtime.rs -> EventBus (33ms market://books)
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
- **新增 IPC**：同步修改 `src-tauri/src/commands/`、`src-tauri/src/lib.rs` 与 `src/lib/tauri.ts`。
- **门禁**：`src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts` 自动守门。
