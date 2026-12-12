# STRATEGIES.md — 策略开发与价差策略说明

## 第一部分：通用策略接入规范

`crates/strategy` 采用「通用策略底座 + 独立策略子模块」结构，新增策略不得污染 `core`、`venues`、`market_data`、`execution` 或其他策略目录。

### 1. 通用底座可复用组件（`crates/strategy/src/`）

| 模块 | 职责与复用方式 |
|---|---|
| `store.rs` | 轻量持久化 trait（`PremiumStore` / `RoundStore`），保持策略层零 `rusqlite` 依赖，由 `src-tauri` 注入实现 |
| `runtime.rs` | `StrategyManager` 多实例生命周期管理：非 Tokio 安全的 `hydrate_instances`、异步启动 `start_enabled_strategies`、按 `strategy_id` 的 `strategy_round_lock` 排他锁、`AtomicBool + Notify` 协作取消与 3s 优雅停机 |
| `guard.rs` | `check_strategy_account_conflict`（1 账户 1 策略独占）、`check_account_health`（账户连接、账户 WS 非降级、开仓前冷启动首帧快照与状态守卫、无 `Unresolved` 单）、`check_book_freshness`（10s 盘口新鲜度） |
| `rescue.rs` | 策略无关救援引擎 `RescueEngine::rescue_full`（稳态核验 -> 同向双倍敞口独立双腿 4 档全平；Branch A 反向双腿非零微差保留/轻腿补齐/重腿 4 档滑点减仓；Branch B 单腿残仓直平/遇 `RejectReason::MinNotional` 最多 1 次 `bump_and_flatten_leg`/失败暂停报警） |
| `round_tracker.rs` | `RoundTracker` 严格按真实 `filled_quantity` 记录开/平仓与已实现盈亏，支持经 `RoundStore` 跨重启持久化在途 `open_rounds` |

### 2. 新增策略标准步骤

1. 在 `crates/strategy/src/<new_strategy>/` 下独立组织 `config.rs`、`signal.rs`、`runner.rs` 及专属统计/风控模块，在 `crates/strategy/src/lib.rs` 导出。
2. 策略循环必须：
   - 监听 `cancel_flag` + `cancel_notify` 协作退出，严禁依赖 `abort()`；
   - 发单前获取 `strategy_round_lock(&id)`，经 `ExecutionEngine::ensure_leverage` 与 `ExecutionEngine::place_order` 统一路由；
   - 对非终态回包并发调用 `ReconcileEngine::wait_order_settled` 结清后再按真实 `filled_quantity` 记账，不对称成交或不确定态统一交由 `RescueEngine` 闭环处理。
3. 在 `StrategyManager` 中按 `kind` 分发对应 runner，在前端 `StrategyPicker.tsx` 注册入口卡片与专属表单。

---

## 第二部分：价差均值回归策略说明（`crates/strategy/src/spread/`）

当前内置 `"spread"` 策略支持 **手动模式（`manual`）** 与 **Auto 选币模式（`auto`）**，全部模型严格隔离在 `crates/strategy/src/spread/` 下，双腿手续费统一从账户页 `AccountManager` 单一数据源实时读取。

### 1. 扣费净值 24h 自动标定与全池先排后配（`spread/{premium,pool}.rs`）

- **1 分钟扣费前原始盘口桶**：按 `minute_ts = ts_ms / 60_000 * 60_000` 归桶（保留 `mid_bps` / `sell_a_buy_b_bps` / `buy_a_sell_b_bps`），24h 滑动窗口上限严格为 `1440` 个分钟桶，最低起录有效分钟数 `WARMUP_MIN_MINUTES = 30`，通过 `PremiumStore` 持久化至 SQLite。
- **扣费净值 P50/P90 标定**：`analyze_pair` 严格先扣双腿总手续费 `fee = fee_bps_total.max(0.0)`：
  - `midline = (P50(mid_bps) * 10.0).round() / 10.0`
  - `sell_room = sell_a_buy_b_bps - midline - fee`，`buy_room = buy_a_sell_b_bps + midline - fee`
  - `upper = ((P90(sell_room) * 2.0).round() / 2.0).max(1.0)`，`lower = ((P90(buy_room) * 2.0).round() / 2.0).max(1.0)`（空桶为 `0.0`）。
  - 按 11 档 `[1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0, 20.0] bps` 统计扣费后双向日均触发频次（负净空间频次恒 `0.0`）。
- **全池先排后配**：`AutoPool::analyze_pool` 对池内所有就绪标的（`valid_minutes >= 30`）按 50% 净往返空间（`net_upper + net_lower`）+ 50% 双向最小频次（`min(sell_per_day, buy_per_day)`）平均秩百分位全池排名并赋予 `rank`，再从高到低扫描首个满足 `net_upper >= min_upper && net_lower >= min_lower` 的标的标记 `is_top_hit = true`。

### 2. 边际利润走档、归一化斜坡、50% 止盈与防粉尘平仓（`spread/signal.rs`）

- **边际利润联合走档 `crossable_base`**：联合遍历卖腿 `bids` 与买腿 `asks`，仅累加每一边际档位满足净价差门槛的数量，限价按最深可盈利档位加 `leg_slippage_bps` 计算。
- **归一化双腿库存斜坡 `normalized_inventory_ramp`**：按 `scale * (u - floor) / (1.0 - floor)`（`floor ∈ [0.0, 0.99]`）取加仓腿最大值，平仓方向恒为 `0.0`。
- **50% 止盈均值回归平仓**：空 A 多 B 时触发平仓阈值为 `midline - 0.5 * net_lower`；多 A 空 B 时为 `midline + 0.5 * net_upper`；平仓始终优先于加仓。
- **防粉尘平仓 `plan_close_qty_anti_dust`**：局部平仓严格按 `lcm(step_a, step_b)` 对齐（绝不因步长差撕开敞口），全平时直接输出双腿精确持仓 `qty_a = |pos_a|`、`qty_b = |pos_b|` 配合 `reduce_only: true`，零额外成本清零微差粉尘。

### 3. 1s 独立采样、事件驱动主循环、统一预热与铁律锁币（`spread/runner.rs`）

- **1s 独立零拷贝采样**：策略启动后派生轻量 1s 采样协程，通过 `realtime.get_book_arc` 零拷贝读取全部监控币对盘口写入分钟桶，绝不阻塞主交易循环。
- **被动持仓失衡巡检、开仓前双腿保证金校验与冷启动首帧守卫**：非 `record_only` 且无活跃/未结清挂单时，主循环在评估信号前自动检测单腿裸露、同向双倍或超 `min_notional` 失衡持仓，持轮次锁交由 `RescueEngine::rescue_full` 闭环修复（REST 确认实则配平时零发单返回）；开/加仓前强制校验账户 WS 首帧快照就绪与双腿可用保证金（`notional / lev * 1.05`），平仓严格豁免两项门禁且校验未过不累加 `consecutive_failures`；UI 一键平仓成交后按实时费率记入 `manual_close` 回合记录并落盘 SQLite。
- **事件驱动 + 精确定时器**：主循环监听 `realtime.subscribe_events()` 的 `OrderBookUpdated` 帧，结合 `pending_persist_ms` / `pending_cooldown_ms` 精确定时唤醒，并保持 `(strategy_id, pair_key)` 盘口快照去重。
- **手动与 Auto 统一 30m 预热、回填与持仓平仓豁免**：空仓未满 30 分钟保持 `"warmup"`（`预热 {valid}/30m`），满 30m 后按扣费净空间门槛检验并回填 `(midline, upper, lower)`；若重启后已持有真实仓位但预热未满或净空间不足，统一通过 `allow_new_open = false` 放行 50% 止盈平仓（必要时用 `auto_min_upper/lower_bps.max(1.0)` 兜底阈值）并严格禁止新开仓/加仓；Auto 模式 20s 节流或 5m 单币冷却时重排。
- **真实持仓单一事实源与铁律锁币**：始终以 `AccountManager::position_qty` 读取双腿真实持仓（双腿归零且无活跃单时自动清理陈旧 `RoundTracker`）；只要 `|pos_a| > 1e-12 || |pos_b| > 1e-12`（含 `0.01` 粉尘）或存在未结清订单，铁律锁定 `active_symbol` 绝不切币；编辑策略切换模式或变更任意腿的交易所/账户时自动清空旧 `active_symbol`；`isolated_margin_only` 交易所（如 Entropy）开/加仓成交后自动按未来加仓预留与安全垫计算并追加逐仓保证金。

### 4. 双轨异步结清、双分支最小损失救援与 4 类分级冷却（`rescue.rs` & `spread/rate_guard.rs`）

- **双轨异步结清**：双腿并发 `place_order` 后，对任一非终态腿并发调用 `ReconcileEngine::wait_order_settled`（5s 超时），严格按真实 `filled_quantity` 记账，双腿 0 成交绝不写入 `RoundTracker`。
- **三分支最小损失救援引擎（`RescueEngine::rescue_full`）**：先经 `verify_dual_leg_positions_stable` 稳态核验：
  - **同向双倍敞口分支（`qty_a * qty_b > 0`）**：绝不保留也不补齐，直接按 4 档递增滑点 `reduce_only`（遇 `MinNotional` 最多 1 次 `bump_and_flatten_leg`）并发/依次平清双腿并 REST 终验；任一腿未清零返回 `Failed` 暂停策略报警。
  - **Branch A（双腿均非零）**：净差额名义额 `< 重腿 min_notional` 时返回 `CarryMicroImbalance`（锁币待全平零成本清零）；否则若为开仓引起、轻腿可用保证金 `>= 1.05x` 且真实盘口补齐滑点成本严格低于重腿平仓成本（双边手续费 + 盘口价差/滑点），尝试 1 次轻腿补齐，否则走重腿 4 档递增滑点（上限 80 bps）`reduce_only` IOC 减仓（遇 `RejectReason::MinNotional` 急停）。
  - **Branch B（单腿非零，含微粉尘）**：若开仓引起且轻腿补齐更省则先试 1 次轻腿补齐；否则走 4 档 `reduce_only` IOC 精确全平（即便低于常规 `min_notional` 也先直发 `reduce_only`），**仅当交易所明确返回 `RejectReason::MinNotional`** 时才调用 `bump_and_flatten_leg` 严格最多 1 次；仍未清零则返回 `Failed`，自动暂停策略并报警，绝不遗留残仓切币。
- **4 类瞬态拒单分级冷却（基于强类型 `RejectReason`，绝不累加 `consecutive_failures`）**：
  1. `RateLimited` -> 仅暂停出错腿交易所 10 秒；
  2. `InsufficientMargin` -> 仅暂停出错腿账户 10 秒；
  3. Auto 模式 `SymbolRestricted` / `MinNotional` -> 冷却该币种 5 分钟并立即轮换；
  4. 连续 3 次双腿 IOC 零成交或触发救援 -> 进入策略 `cooldown_sec` 冷却。
