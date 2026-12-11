# STRATEGIES.md — 策略开发与价差策略说明

## 第一部分：通用策略接入规范

`crates/strategy` 采用「通用策略底座 + 独立策略子模块」结构，新增策略不得污染 `core`、`venues`、`market_data`、`execution` 或其他策略目录。

### 1. 通用底座可复用组件（`crates/strategy/src/`）

| 模块 | 职责与复用方式 |
|---|---|
| `store.rs` | 轻量持久化 trait（如 `PremiumStore`），保持策略层零 `rusqlite` 依赖，由 `src-tauri` 注入实现 |
| `runtime.rs` | `StrategyManager` 多实例生命周期管理：非 Tokio 安全的 `hydrate_instances`、异步启动 `start_enabled_strategies`、按 `strategy_id` 的 `strategy_round_lock` 排他锁、`AtomicBool + Notify` 协作取消与 3s 优雅停机 |
| `guard.rs` | `check_strategy_account_conflict`（1 账户 1 策略独占）、`check_account_health`（账户连接、账户 WS 非降级、无 `Unresolved` 单）、`check_book_freshness`（10s 盘口新鲜度） |
| `rescue.rs` | 策略无关 5 步抢救闭环 `RescueEngine::rescue_full`（REST 核验 -> 4 档滑点平重腿 -> 轻腿 1.05x 保证金补齐 -> 二次核验粉尘豁免 -> 单腿尾仓 `bump_and_flatten_leg` 最多 1 次） |
| `round_tracker.rs` | `RoundTracker` 严格按真实 `filled_quantity` 记录开/平仓与已实现盈亏 |

### 2. 新增策略标准步骤

1. 在 `crates/strategy/src/<new_strategy>/` 下独立组织 `config.rs`、`signal.rs`、`runner.rs` 及专属统计/风控模块，在 `crates/strategy/src/lib.rs` 导出。
2. 策略循环必须：
   - 监听 `cancel_flag` + `cancel_notify` 协作退出，严禁依赖 `abort()`；
   - 发单前获取 `strategy_round_lock(&id)`，经 `ExecutionEngine::ensure_leverage` 与 `ExecutionEngine::place_order` 统一路由；
   - 严格以真实 `filled_quantity` 记账，不对称成交或不确定态统一交由 `RescueEngine` 闭环处理。
3. 在 `StrategyManager` 中按 `kind` 分发对应 runner，在前端 `StrategyPicker.tsx` 注册入口卡片与专属表单。

---

## 第二部分：价差均值回归策略说明（`crates/strategy/src/spread/`）

当前内置 `"spread"` 策略支持 **手动模式（`manual`）** 与 **Auto 选币模式（`auto`）**，全部模型严格隔离在 `crates/strategy/src/spread/` 下：

### 1. 深度吃单与防粉尘平仓（`spread/signal.rs`）

- **多档吃单 `walk_depth`**：按目标下单量遍历 `bids`/`asks` 多档深度，计算实际可成交量、加权均价（VWAP）与最差触及价，据此换算可执行滑点价差与限价，避免一档虚薄导致 IOC 频繁空跑。
- **双腿 `min_notional` 校验**：开仓与平仓发单前同步校验双腿交易所最小下单名义额；平仓始终优先于加仓。
- **防粉尘尾仓对齐 `align_close_qty_anti_dust`**：若按常规向下对齐平仓后会留下低于任一腿 `min_notional` 的不可平尾仓，优先用 `align_up` 一次全平或用 `align_down` 保留满足 `min_notional` 的可平余量。

### 2. 1 分钟桶 24h 窗口、11 档频次与 SQLite 预热（`spread/premium.rs`）

- **1 分钟桶聚合**：按 `minute_ts = ts_ms / 60_000 * 60_000` 归桶，24h 滑动窗口上限严格为 `1440` 个分钟桶；每个币对在当前分钟桶内 O(1) 缓存统计结果，每分钟最多重算一次，消除 100ms 全量排序开销。
- **真实分钟数预热**：预热门槛按有效分钟桶数量判定（`WARMUP_MIN_MINUTES = 30`），绝不会因高频 tick 在几秒内提前结束预热；支持通过 `PremiumStore` 启动回填近 24h 样本并异步落盘。
- **p50/p90 标定与 11 档频次**：中线取 24h 中位数（p50），上下轨取净费用后 p90 空间；按完整 11 档 `[1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 6.0, 8.0, 10.0, 15.0, 20.0] bps` 统计双向日均触发频次（负净空间频次恒为 `0.0`）。

### 3. Auto 选币池、50/50 平均秩排名与持仓锁币（`spread/pool.rs`）

- **低频解耦刷新**：`sync_pinned_pool` 与 `analyze_pool` 均按 `POOL_SYNC_INTERVAL_MS = 20_000`（20 秒）低频节流，与 100ms 信号循环解耦（仅在满 20s、尚无选定标的或当前标的刚进入冷却时重算排名）。
- **50/50 平均秩百分位**：对所有达标币种计算空间百分位与双向最小频次百分位（并列值取平均秩），综合得分 `0.5 * space_pct + 0.5 * min_freq_pct`。
- **持仓期严格锁币（P0-3）**：只要 `active_symbol` 在任一腿存在未平持仓（`!is_flat`）或活动轮次，`select_active_symbol` 强制锁定当前标的，绝不因排行榜变动而切币，直到双腿归零或人工一键平仓。

### 4. 频控、去重、4 类分级冷却与零假 IOC 成交（`spread/rate_guard.rs` & `spread/runner.rs`）

- **60s 开仓频控与快照去重**：`RateGuard` 强制保留 15% 额度给 `reduce_only` 平仓与救援；`SpreadCooldownGuard` 按 `(strategy_id, pair_key)` 记录 `last_send_book_ts`，防止同一盘口快照重复发单。
- **4 类瞬态拒单分级冷却（均不累加 `consecutive_failures`，不触发 `auto_disabled`）**：
  1. `429` / `418` / 限频错误 -> 仅暂停出错腿对应交易所 10 秒；
  2. 保证金不足（`PerpMargin` / `not enough margin` / `insufficient margin`）-> 仅暂停出错腿对应账户 10 秒；
  3. Auto 模式单币受限（`Oracle` / `OpenInterestCap` / `MinTradeNtl` / `PerpMaxPosition` / `21753` / `21638`）-> 冷却该币种 5 分钟并立即轮换下一候选；
  4. 连续 3 次双腿 IOC 零成交或触发救援 -> 进入策略 `cooldown_sec` 冷却。
- **杠杆对齐与零假成交**：启动/锁币时非阻塞预热杠杆，开仓前经 `ensure_leverage` 对齐（双腿报错各自归属对应交易所与账户）；双腿 IOC 零成交绝不写入 `RoundTracker` 或递增成交计数，单腿成交或不确定态立即触发 5 步抢救闭环。
