# DeUn 架构设计

DeUn 采用单向依赖的 **6-Crate Rust Workspace** 分层架构，参考 `monad-xyz/monte` 的模块拆分、领域命名与黑盒属性测试组织方式，前端保持 Tauri v2 + React 18 / Zustand 零侵入兼容。

## 单向依赖拓扑

```text
crates/core (deun-core)
  ▲
crates/venues (deun-venues)
  ▲
crates/market_data (deun-market-data)
  ▲
crates/execution (deun-execution)
  ▲
crates/strategy (deun-strategy)
  ▲
src-tauri (deun / deun_lib)  ◀── IPC (33 commands) & Events (5 channels) ──▶  src/ (React UI)
```

严禁任何反向依赖或跨层循环引用。

## 各层职责边界

| Crate / 目录 | 核心职责 | 关键约束 |
|---|---|---|
| `crates/core` | 基础领域类型（`OrderBook`、`BookState`、`OrderStatus`、`OrderInfo`、`Instrument`、`MarketInfo`、`AccountLive`）、`Decimal` 精度对齐与 `is_flat`、标的归一化、`PublicVenue` / `PrivateVenue` trait、统一错误模型 | 零网络 I/O；全部线协议 DTO 严格 `camelCase`，`OrderStatus` 严格 `snake_case` |
| `crates/venues` | 统一 HTTP/WS 传输与代理层（自动系统代理 + 手动 `proxy.json`）+ 6 所原生驱动（Hyperliquid / Entropy、Lighter / RH Lighter、Arcus、OndoPerps） | 纯 Rust 签名（Lighter 零外部 DLL）；统一使用**「账户 WS」**术语与健康/僵尸超时状态机 |
| `crates/market_data` | `MarketCatalog`（多所合约目录、实时报价、公共标的排行）与 `RealtimeEngine`（多路复用行情流与按 `owner` 隔离的订阅管理） | 页面退订绝不影响策略活跃订阅 |
| `crates/execution` | `OrderStore`、`AccountManager`、`ReconcileEngine`、`ExecutionEngine` | 跨账户 `(account_id, order_id)` 隔离、终态不可逆、撤单不确定态升级 `Unresolved`、熔断器永不拦截 `reduce_only` |
| `crates/strategy` | `spread` 价差策略（`manual` + `auto`）、`AutoPool` 24h 溢价分析、风控守卫、`RescueEngine`、`RoundTracker`、`StrategyManager` | 仅保留 `spread`（启动自动清理遗留 `spread_instant`）、`1-账户-1-策略` 全局互斥、平仓永不被加仓遮蔽、抢救仅发 REST 核验 `reduce_only` IOC |
| `src-tauri` | 桌面端薄壳层：`storage.rs`（SQLite + AES-256-GCM Vault）、`state.rs`、`bridge.rs`（5 类 Tauri 事件转发与 30s 周期对账）、`commands/`（33 个 IPC 命令） | `vault.key` 损坏绝不覆盖；被策略引用的账户禁止删除 |
| `src/` | React 18 + TypeScript + Zustand 前端 UI | 保持与 v1 协议 100% 兼容 |

## 测试布局与不变量门禁（`monte` 风格）

每个独立包（前端根目录包 + 6 个 Rust crate）的 `tests/` 与自身 `src/` 平级，保持业务源码纯净：

- **前端属性测试**：`tests/*.test.ts`（12 套 Vitest + `fast-check`，kebab-case 领域命名），由 `vitest.config.ts` 统一扫描。
- **后端属性测试**：`crates/<crate>/tests/proptest_*.rs` 与 `src-tauri/tests/proptest_storage_and_state.rs`（共 34 组 `proptest`）。
- **系统不变量总账**：所有隐式不变量与对应守门测试统一登记在 [docs/INVARIANTS.md](docs/INVARIANTS.md)（I1–I18）。每修复一个缺陷，均将其反例边界固化进对应属性测试。
