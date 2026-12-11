# AGENTS.md — 施工总规范

本文件是 `DeUn` 仓库面向开发者与编程助手的最高施工规范。所有代码修改、重构与新功能接入都必须无条件遵守以下边界。

## 1. 6-crate 单向依赖边界

依赖方向严格单向，禁止任何反向或跨层污染：

```text
deun-core
  ↑
deun-venues
  ↑
deun-market-data
  ↑
deun-execution
  ↑
deun-strategy
  ↑
src-tauri (deun)
```

禁止清单：
- `crates/core` 不得依赖网络、SQLite、Tauri 或任何交易所协议细节。
- `crates/venues` 不得引用 `OrderStore`、`ExecutionEngine` 或任何策略状态，只能通过 `PrivateEvent` 向上发射类型化事件。
- `crates/market_data` 保持公共行情纯净，不得存放 24h 价差统计、信号状态或策略参数。
- `crates/execution` 只负责统一写网关、账户连接、杠杆对齐、对账与粉尘清仓原语，不得包含单策略信号逻辑。
- `crates/strategy` 严禁依赖 `rusqlite` 或 `tauri`；持久化必须通过轻量 trait（如 `PremiumStore`）由 `src-tauri` 依赖反转注入。

## 2. 实盘安全铁律

1. **纯 Rust 零外部 DLL**：保留 `goldilocks-crypto` 与 `poseidon-hash`，不得引入原生 C/Go 动态链接库。
2. **严禁自动撤单/自动平仓**：绝对禁止注册交易所死人开关（`scheduleCancel`）、禁止启动自动扫单、禁止在断线重连或软件退出时自动撤单或自动平仓，保护用户手动挂单与原生止盈止损单。
3. **真实成交量核算**：严禁在 `filled_quantity == 0.0` 时用委托量 `order.quantity` 兜底；IOC 撤单或拒单的真实成交量恒为 `0.0`，不得写入假轮次。
4. **1 账户 1 策略独占**：任一账户在全局（跨模式、跨启停状态）最多参与一个策略，且禁止同账户同时担任双腿。
5. **非 Tokio 主线程启动安全**：`AppState::init`、`AccountManager::new`、`StrategyManager::hydrate_instances` 严禁调用 `tokio::spawn`，策略循环必须在 Tauri `.setup()` 异步运行时就绪后再启动。
6. **优雅停机与轮次排他**：停止、删除、紧急全停、一键平仓与软件退出均须通过协作取消信号 + `strategy_round_lock` 等待在途轮次与救援结束（上限 3 秒），严禁对在途下单或救援协程调用 `JoinHandle::abort()`。
7. **统一术语**：代码日志、注释与文档中统一使用 **`账户 WS`**（不使用「私有 WS」）。

## 3. 策略严格隔离原则

- 通用策略底座保留在 `crates/strategy/src/{store,runtime,guard,rescue,round_tracker}.rs`。
- 所有单策略专属模型（如价差均值回归的 `walk_depth`、1 分钟桶 24h 统计、p50/p90、11 档频次、50/50 平均秩排名、Auto 选币池、4 类分级冷却与执行循环）必须完全封装在 `crates/strategy/src/<策略名>/`（当前为 `crates/strategy/src/spread/`）下，绝不向 `core`、`venues`、`market_data`、`execution` 泄漏。

## 4. 品牌与命名洁净要求

- 全仓库（包名、代码、注释、测试、文档、配置）只使用 `DeUn` / `deun` 品牌标识。
- 严禁出现任何历史项目名称、外部参考仓库名、已移除交易所名或已废弃策略类型名；不支持的旧策略类型测试统一使用通用占位符 `"legacy_unsupported"`。
- 33 个 Tauri IPC 命令名与前后端 JSON 线协议字段（`camelCase` / `snake_case`）保持向后兼容，未经明确需求不破坏现有交互结构。

## 5. 每次提交前必跑验证

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
npm test && npm run build
```

推送后必须追踪 GitHub Actions CI（`Linux Check` 与 `Windows Portable Build`）至全部通过。
