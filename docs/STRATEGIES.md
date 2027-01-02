# DeUn 量化策略引擎文档

> 对应源码：`src-tauri/src/strategy/`（核心引擎在 `src-tauri/src/strategy/spread/` 与 `src-tauri/src/strategy/rotation/`，救援闭环在 `src-tauri/src/strategy/rescue/`）。  
> **运行时约束**：每个账户仅可参加一个策略（跨模式与启停状态强互斥）；断连或降级期间绝不解锁自动锁标；不自动停用策略与错误分类单一真源由 `src-tauri/tests/gates.rs` 自动门禁守门。

## 一、运行模式（`kind = "spread"`）

- **手动模式（`mode = "manual"`）**：用户指定双所共同标的，统一走 24h 标定录制、2h vs 24h 防漂移闸门与上下轨门槛校验。空仓不达门槛或处于中枢漂移时跳过开仓并在状态文案提示（如 `中枢漂移 X.Xbps`）；**持仓态遇漂移或不达标时置 `close_only = true` 阻断趋势加仓，但平仓路径绝不受阻断**。
- **自动模式（`mode = "auto"`）**：按 `autoPoolSize`（`1..=200`，填 `0` 按上限 `200`）对双所共有标的进行全池并发永久录制（不驱逐已入池标的，仅补录新上线标的）。空仓时按预期日收益（`expected_bps_per_day`，由 `rank_pool_by_expected_yield` 排序）自上而下选取首个通过上下轨门槛、未发生中枢漂移/单边趋势（NDR）且无波动率异常放大的标的并回填参数；开仓成交即锁定 `active_symbol`，直至双腿仓位归零后自动解锁换标。编辑策略变更 `mode`、账户或标的时，后端自动释放旧流订阅并清除旧尘仓内存状态。
  - **自动恢复与敞口异常守卫**：`src-tauri/src/strategy/spread/auto_pool.rs` 恢复锁标时**绝不劫持无主单腿手动仓位或已被其他策略占用的标的**；`src-tauri/src/strategy/spread/engine.rs` 在信号评估前先执行敞口异常守卫，发现敞口异常优先走修复闭环而不盲目开仓。

## 二、录制与 24h 标定计算顺序

### 1. 录制与内存环（`src-tauri/src/strategy/spread/premium.rs`）

- **采样与落盘**：每个 `(pair_key)` 每秒最多采样 1 次，按 UTC 整分钟聚合写入 SQLite `premium_minutes`（单事务批写 `insert_minutes_batch` + `spawn_blocking` 异步落盘，保留 90 天），并同步维护内存环形缓存 `MidlineRing`（冷启动 `prewarm_auto_rings_async` 预热）。
- **有效分钟与预热**：单分钟样本数 `samples >= 10` 才计入有效分钟；有效分钟累计满 **30 分钟**进入就绪态（未满时前端状态显示 `预热 X/30m`）。

### 2. 标定与排序流水线（实盘选标与 24h 分析面板共享 `compute_pair_stats`）

1. **24h 中线**：取近 24h 有效分钟 `premium_close` 的中位数并按 0.1 bps 取整，记为 `midline_24h`。
2. **逐分钟扣中线与双边费率**：分别计算卖 A 买 B（扣 `midline_24h`）与买 A 卖 B（扣精确倒数中线 `reciprocal_midline_bps(midline_24h)`，消除非零中线 AM-GM 虚增偏差）的净边际，并扣除账户真实双边 Taker 费率。
3. **p90 净上下轨**：取双方向净边际的 90 分位数（0.5 bps 精度，不做人为下限截断或偏移），得 `upper_bps` 与 `lower_bps`；任一方向 `<= 0` 时对应触发频次恒为 `0`。
4. **漂移、单边趋势（NDR）与波动率异常三重闸门（`evaluate_midline_drift` / `evaluate_ndr_24h`）**：
   - **2h vs 24h 中枢漂移**：取最近 `DRIFT_WINDOW_MS = 2h` 内有效分钟的 `premium_close`（不足 `DRIFT_MIN_MINUTES = 15` 分钟时不判漂移），计算 `drift = |mid_2h - midline_24h|` 与 `limit = min(upper_bps, lower_bps).max(6.0)`；当 `drift > limit` 时置漂移拦截；
   - **6h vs 18h 归一化净漂移（`evaluate_ndr_24h`）**：对比近 6h 与前 18h 中枢漂移相对波动带宽的比值，拦截持续单边趋势标的；
   - **2h vs 24h 波动率异常（`vol_diverging`）**：当近 2h IQR 超过 24h IQR 的 `2.5×` 时触发波动异常拦截（透传独立 `volDiverging` 字段供前端展示「波动异常」）；
   - `qualified = upper_ok && lower_ok && !drifting && !vol_diverging`，实盘 `rolling_profile_with_thresholds` 与 24h 分析面板 `analyze_auto_pool` 共用同一套计算（由 `prop_analyze_and_resolve_auto_ranking_identical` 守门），同时透传 `conservative_single_trip_bps(upper, lower)`（50% 平仓口径）作为单趟保底净赚参考。
5. **独占往返模拟与预期日收益排序（`simulate_exclusive_round_trips` & `rank_pool_by_expected_yield`）**：基于单槽位独占状态机（2 根连续确认开仓、1 根确认 50% 平仓、5m 断档重置、12h 指数半衰期与短窗平滑阻尼）估算真实可执行日往返次数 `rt_per_day`，按保守预期日收益 `expected_bps_per_day`（`trip_bps × w_rt_day × shrinkage × vol_pen × tail_pen`）自高到低排序，匹配首个 `qualified == true` 标的；展开行内的 `spaceScore`/`freqScore` 仅作参考百分位，不参与排序。

## 三、信号评估与深度核算（`src-tauri/src/strategy/spread/signal.rs`）

1. **L1 快筛与持续确认**：校验双腿盘口未过期（各自 ≤ 10s，按 `max(盘口时间, alive_ts)`）且跨所价差未触发 `maxPriceDiffBps`（默认 `500 bps`）熔断；非空仓时**强制优先判定平仓方向**，永不被加仓信号遮蔽；信号需连续满足 `persistSec`（默认 `1s`）才进入深度核算。
2. **平仓固定 50% 对侧轨**：
   - 模块常量 `CLOSE_BAND_RATIO = 0.5`；
   - 开仓与加仓按 100% `upper_bps` / `lower_bps`（加仓额外叠加库存偏移 `inventoryScaleBps`）；
   - 平仓方向的 L1 触发线与深度遍历目标同步采用 `0.5 * upper_bps` / `0.5 * lower_bps`，且 `skew = 0.0`、下单强制带 `reduce_only = true`。
3. **`walk_depth` 乘法扣费与步长对齐**：双指针遍历两所订单簿，按乘法扣双边费率累计满足目标净空间的深度并乘以 `takeFraction`；开仓/加仓受 `总仓上限 = margin × min(lev_a, lev_b)` 与 `单笔上限 = 总仓上限 × orderSliceFrac` 约束，双腿数量经 `align_qty` 对齐至双所步长最小公倍数（`lcm`）；平仓内置防残仓尾差保护（部分平仓确保双边剩余均 ≥ `min_notional`，否则等待深度足够一次全平）与残仓全平放行。
4. **实际 `qty` 边际价设 IOC 保护价**：经 `marginal_px_for_qty(levels, qty)` 取得实际吃满 `qty` 触及的最深一档价格作为基准，叠加 `legSlippageBps`（默认 `0 bps`，自动保护）生成双腿 IOC 限价，避免按全深度最差价导致滑点过宽。

## 四、异常兜底、限频与记账

- **跨步长尘仓全平（`src-tauri/src/strategy/spread/engine.rs`）**：双腿步长不同（如 `0.01` vs `0.1`）且反向持仓触发全平时，同时检查 `full_close_lcm = align_qty(|net|, step_a, step_b)`，满足即按双腿实仓 `align_down(|net_a|, step_a)` / `align_down(|net_b|, step_b)` 一次清零；单腿补平按每腿未成交缺口 `unfill_a / unfill_b` 计算（附双腿 0 成交保护防误补尘仓差额），双腿剩余均平才记全平。
- **双腿结算与 5 步粉尘闭环（`src-tauri/src/strategy/rescue/mod.rs`）**：双腿下单回报统一经纯规划函数 `PairSettlementPlan` 分派——双终态裸腿直接零前置 I/O 触发补平（不发多余查单/撤单）；若任一腿为非终态（`Open`/`Unresolved`），先并发撤掉所有非终态挂单，再做双边 REST 权威持仓复核（失败/超时按 `NaN` 中止），随后按 5 步收敛：
  1. 重腿 4 档阶梯 `reduce_only` IOC（默认 `20 → 30 → 40 → 80 bps`，遇最小名义硬拒单即停加档）；
  2. 遇最小名义拒单时，在轻腿尝试 1 次同向补仓（校验 `1.05x` 保证金）；
  3. 双边均不可执行则记入持有期粉尘豁免（差额扩大重触发、平仓自动清除）；
  4. 单边裸尾仓直接 `reduce_only` 全平；
  5. 单边裸尾仓仍被最小名义拒单时，最多触发 1 次 `bump_and_flatten_leg`（同向凑单后按最新总仓全平），失败则置 `status_phase = "paused"` 并写入 `last_error`。
- **统一错误分类与冷却（`src-tauri/src/core/error.rs` & `src-tauri/src/strategy/spread/rate_guard.rs`，绝不拦截平仓与补平）**：
  - 60s 滑动下单预算由各所 `Venue::order_rate_limit_per_min` 声明（HL / Entropy `120`、Lighter / RH Lighter `30`、Arcus `60`、Arch / PopDEX `60/分`）；
  - 下单错误按 `OrderErrorKind` 触发冷却：`RateLimited`（429/418）按交易所暂停开仓 10s，`InsufficientMargin` 按账户暂停开仓 10s，`SymbolRestricted`（含 Arcus 盘后价格带拒单）按标的冷却 `cooldownSec` 且不计硬错；
  - 开仓/加仓连续未成交或触发单腿补平各计 1 次 strike，累计 3 次后冷却 `cooldownSec`（默认 10s，自动模式切其他健康标的）；同标的一次发单后刷新 `last_send_book_ts` 等待新盘口帧。
- **实盘滑点归因与手动平仓**：成交后复用 `signal::vwap_for_qty` 对比预期与实盘净边际，日志输出 `预期净 / 实盘净 bps（滑点 bps）`。手动点击「策略平仓」调用 `close_strategy_positions`：持轮次排他锁并做双边权威查仓，并发阶梯 `reduce_only` IOC 平清双腿、解除自动锁标，并将净收益/手续费/时长写入 `strategy_records`（未平仓回合 `open_rounds` 持久化于 `settings`，重启不丢）；停用策略时 `residual_position_warn` 按双腿独立检查残仓并提醒。

## 五、参数唯一真源

全部策略参数、默认值与合法区间以代码为唯一真源，不再在文档重复抄表：后端定义见 `src-tauri/src/strategy/mod.rs::SpreadParams`，前端默认值见 `src/lib/types.ts::DEFAULT_PARAMS`。

---

## 六、费率对冲轮换策略（`kind = "rotation"`）

移植并泛化自 `Parallax-Hedge v1.12.0`，支持 DeUn 全量 7 家永续合约交易所，**纯自动模式**（无手动选标切换），前端统一通过「信号数据」入口查看按综合最优自动排序的共同标的池。

### 1. 模块分层（`src-tauri/src/strategy/`）
- `src-tauri/src/strategy/common.rs`：`spread/` 与 `rotation/` 共享的 fail-closed 原生标的解析（`lookup_venue_native_symbol` / `resolve_pair_leg_symbols`）、健康快照校验与平仓确认释放租约原语；两者严禁互相直接导入。
- `src-tauri/src/strategy/funding.rs`：纯 `Decimal` 资金费率标准化（1h/4h/8h，单期 `|rate| <= 5%` 异常值拦截）、多空方向自动选择、下期预测费率保守取小、Maker/Taker 双边手续费摊销、回本时长与地板费率预警，有底生存期净值模型 `evaluate_survival_ev`、单调衰减估算 `estimate_funding_decay_lambda` 与开平共享被动挂单超时 `compute_maker_timeout_sec`。
- `src-tauri/src/strategy/rotation/corridor.rs`：双腿强平走廊 `x_cross`、安全整数杠杆 `L_safe`（含 `0.95` 安全系数与动态深度+费率缓冲 `dynamic_corridor_buffer_fraction`）、实时强平价单调收紧 `tighten_corridor_with_native_liq` 及安全 Rebase 守卫。
- `src-tauri/src/strategy/rotation/timing.rs`：滚动基差中线环形缓冲 `BasisMidlineRing`（`O(1)` 增量均值、`60s` 平滑、`30m` 预热、`45s` 新鲜度、`300 bps` 开仓基差熔断、冷启动 `10 bps` 逆向基差守卫 `COLD_START_MAX_ADVERSE_BASIS_BPS` 与 SQLite `hydrate`）与 `FundingSpreadRing`（5m 滑窗、连续 ≥10 样本且跨度 ≥60s、`>30s` 断流重置、`p25` 反尖峰门控）。
- `src-tauri/src/strategy/rotation/protect.rs`：纯能力驱动保护单规划器（按 `VenueCapabilities` 自动分支原子配对 `positionTpsl` vs 独立 SL/TP，`0.5%` 价差 / `1%` 数量漂移才撤重挂，宁早勿晚触发价对齐），结合 `src-tauri/src/execution/hedge.rs` 护栏校验方向序。
- `src-tauri/src/strategy/rotation/maker.rs`：双腿执行与孤儿腿渐进回滚阶梯（`[3, 6, 10, 15, 30, 60, 100, 150] bps`），叠加前 3 档订单簿失衡度（`orderbook_top_imbalance`）毒单防护（`|OBI| > 0.70` 退 1 tick、`> 0.80` 主动撤单）；全量经由 `src-tauri/src/execution/mod.rs` 单一写路径下单；**平仓路径不对称时绝不走 `reduce_only` 反向回滚**。
- `src-tauri/src/strategy/rotation/exec/mod.rs`：轮换运行态驱动（单策略运行时状态收拢于 `RotationSlot` 单锁）；**`CloseCompleted` 严格门控于双腿成交率 ≥ 98%**（未达标不提前结清）；`Idle` 期间对 Top-K 候选持续预热 `BasisMidlineRing` 与 `FundingSpreadRing`（5m 连续 10 样本 `p25` 反尖峰门控，按 3 层资金调度优先级（高收益优先、同档比成交量、零利润保本换手兜底）选出 Top-5 择时顺延，关总闸/不健康/缺保证金时清空等待计时）；`run_close` 仅在双腿实时快照健康时才免 REST 复核，并与 `complete_rotation_close` 共用实账资金费结算归档；`Holding` 期间结合 `is_suspected_adl_or_external_reduction`（开仓满 15s 且无在途/未决单时绕过宽限期快速复核）与 `reconcile_real_funding_payments`（全量 7 所均经 `ExchangeAdapter::query_funding_payments` 按合约实际结算周期 `funding_interval_hours`（1h/4h/8h，缺失时回退 1h）及平仓前实账对账，遇网络或接口错误透明回退本地累计）。
- `src-tauri/src/strategy/rotation/state_machine.rs`：纯 7 状态有限状态机（`Idle` / `Opening` / `Holding` / `Closing` / `Reconciling` / `Paused` / `Cooldown`），已纳入 `src-tauri/tests/formal_invariants.rs` 有界 BFS 穷举验证；结算延迟经 `should_defer_for_settlement` 同时约束付息腿先结算（split-clock）与 `1.2x` 结算收益提前落袋（Funding-Cliff）绕过。
- `src-tauri/src/strategy/rotation/store.rs`：SQLite WAL 持久化 `rotation_state`、`rotation_cycles`，并复用 `premium_minutes`（以 `rot|` 前缀严格隔离 `spread` 记录，零迁移）按分钟持久化/回放 `BasisMidlineRing`。
- `src-tauri/src/strategy/rotation/signal.rs`：实时「信号数据」扫描与三栏诊断输出（IPC `analyze_pair_signals`），使用 `list_exchange` 获取全所标的目录（替代空串 `search("")`）。

### 2. 自适应开平仓、全成本核算与预热机制
- **开仓 `net_apr` 摊销与反尖峰门控（`src-tauri/src/strategy/funding.rs` & `src-tauri/src/strategy/rotation/signal.rs`）**：
  - 开仓评估 `net_apr` 与 `EV >= 0` 时统一采用 `evaluate_survival_ev`（24h 评估窗 + 0.05/h 衰减 + 精确零漂移布朗首达生存期），采用单一确定性 Maker/IOC 规则（仅在支持 `post_only` + 快速撤单且 `taker > maker` 的省费腿挂单，对腿立刻 IOC 对冲，否则双边 IOC）；`Idle` 开仓再经 `FundingSpreadRing` 5m 连续 10 样本 `p25` 反尖峰校验；
  - 同步保留正费率套利硬底线 `gross_apr > 0`，绝不开立负毛利头寸。
- **真实全成本净盈亏核算（`src-tauri/src/strategy/rotation/exec/mod.rs` & `src-tauri/src/strategy/rotation/state_machine.rs`）**：
  - 统一按 `real_net_pnl = unrealized_pnl_usd + accrued_funding_usd - est_round_trip_cost_usd - buffer_usd` 评估持仓真实净收益；
  - 主动盈利/保本平仓严格门控于实时 L2 可执行平仓估值（`ClosePnlSource::ExecutableL2`，多腿走 bids、空腿走 asks 扣吃单出场费）；回退 `MarkPriceFallback` 时主动退出**fail-closed** 拒发；
  - `RotationState` 按合约实际结算周期 `funding_interval_hours`（1h/4h/8h，缺失时回退 1h，取双腿较快周期）的 UTC 边界累计并持久化 `accrued_funding_usd`（经 `src-tauri/src/strategy/rotation/store.rs` 写入 `rotation_state`，重启不丢）；持仓卡片（`src/components/trading/PositionsSection.tsx`）中，有限数值 `0` 显示 `0.00`，缺失/`null` 时显示 `—`；
  - `observe_legs` 基于双腿真实账户费率与实时订单簿深度测算 `est_round_trip_cost_usd`（含往返手续费与深度滑点成本）。
- **4 级自适应平仓优先级（`src-tauri/src/strategy/rotation/state_machine.rs`）**：
  1. **紧急走廊 / 敞口失衡（最高优先）**：强平走廊触及自动软平仓线（`closeCorridorPct`）或双腿名义敞口失衡时立即平仓，不受锁仓或结算延迟约束；
  2. **费率反转快撤**：持仓方向资金费率差反转时**绕过自动最小持仓锁**，快速平仓止损；
  3. **结算前延迟平仓（Settlement-Aware Defer）**：在交易所 `next_funding_time_ms` 资金费率结算前 `5m` 内且当前仍保持正向持仓收益（positive carry）时，自动延迟非紧急平仓直至结算落袋后再评估；
  4. **硬风控与自适应平仓**：包含 4 项硬退出（**强平走廊触发**、**逆向基差止损 `adverse_basis_stop`**、**负费率紧急快撤 `negative_funding`**、**15 秒上限迁移切换 `migration_switch`**），外加 **5 小时低收益保本逃生（`stale_yield_escape`）** 与常规 **浮盈止盈（`take_profit`）**。
  - **可逆平仓回退（`RevertClosingToHolding`）**：非紧急 `Closing` 在平仓前 L2 复核不再满足退出条件时，可无损回退至 `Holding` 并完整保留 `opened_at_ms`、`accrued_funding_usd`、`entry_fee_usd` 与 `cycle_count`，同时记录 15 秒自愿退出冷却（`last_revert_ms`，冷却期内仅允许安全退出，防止临界点高频往返抖动）；紧急 `Closing`（`close_urgent == true`）**绝不回退**。
- **`Idle` 持续 Top-K 预热与按需盘口订阅（`src-tauri/src/strategy/rotation/exec/mod.rs` & `src-tauri/src/strategy/rotation/timing.rs`）**：
  - 策略处于 `Idle` 空仓巡检期时，持续对综合排序 Top-K 候选标的按需订阅双所公开盘口（public order book）并同步灌入 `BasisMidlineRing` 预热，避免选中头部标的时才冷启动等待基差中线就绪。

### 3. 默认参数（`RotationParams` / `DEFAULT_ROTATION_PARAMS`）
| 字段 | 默认值 | 说明 |
|---|---|---|
| `marginPerLegUsd` | `1000` | 单腿保证金 (USD) |
| `autoPoolSize` | `200` | 共同标的池上限 |
| `basisWindowHours` | `4` | 基差均值窗口 (小时) |
| `minAprPct` | `0` | 净年化门槛 (%) |
| `cooldownSeconds` | `60` | 轮换冷却 (秒) |
| `minCorridorPct` / `protectLiqBufferPct` | `3.0` / `1.0` | 开仓走廊下限 / 防强平缓冲 (%) |
| `entryEdgeBps` / `exitEdgeBps` / `timingTimeoutMin` | `2.0` / `2.0` / `30` | 开平仓基差优势 (bps) 与择时超时 (分钟) |
| `orderSlippageBps` | `10` | 吃单滑点上限 (bps)；Maker 超时由 `compute_maker_timeout_sec` 按省费自动计算 |
| `tpBufferBps` / `takeProfitMinUsd` | `1.0` / `0` | 浮盈止盈缓冲 (bps) 与止盈最低净赚 (USD，0 关闭) |
| `protectOrders` | `true` | 持仓期间维持交易所侧保护性 TP/SL 委托 |

## 七、三平面架构与 AB 腿多策略互斥（`src-tauri/src/strategy/arbiter.rs`）

- **Plane 1 — 24×7 只读数据平面（`src-tauri/src/strategy/runtime/data_plane.rs::PairDataPlane`）**：独立协调冷启动 `spawn_blocking` 环形缓存预热、1 秒采样节流与只读标的池解析；无论是否被兄弟策略阻塞，盘口订阅与预热持续运行，**严禁发单、改杠杆或修改租约**（已彻底移除后台 `prewarm_leverage`）。
- **Plane 2 — 信号与仲裁平面（`HoldingSnapshot`、`spreadLive` 与口径区分）**：仲裁器通过 `HoldingSnapshot` 读取 Tier `"P"` 真实持仓规模/名义/保证金/浮盈（轮换 `expected_net_usd` 按持仓名义重算），与新鲜开仓 L2 估算严格解耦；`spread` 与 `rotation` 各自维护平行的实时快照 `spreadLive`（`SpreadLiveSummary`，含标定中枢/上下轨/`closeOnly`）与 `rotationLive`（`RotationLiveSummary`），严禁合并；`spread/` 与 `rotation/` 严禁交叉导入（由门禁守门）。
  - **跨策略物理时薪调度（`$/h`）与单策略原生排序解耦**：跨策略仲裁统一按物理预期时薪 `composite_score = (expected_net_usd / expected_hold_hours).max(0.0)`（USD/h）竞标，并采用 `ARBITER_HYSTERESIS_RATIO = 1.15`（15% 防震荡缓冲）决策租约优先权；单策略池内各自按原生收益口径排序（价差均值回归按 `expected_bps_per_day` 预期日收益，费率对冲轮换按 24h 生存窗净年化 `net_apr_pct`），绝不混用抽象跨策略权重。
  - **跨页状态徽章 5 级统一优先级与真实 EV 透出**：`arbiter.rs` 与 `src/components/strategy/rotation/RotationSignalView.tsx` 共享同一 5 级拦截分类口径（运行开关 > 数据完备 `缺盘口`/`深度缺` > 经济可行 `无正差`/`无法回本` > 风控门槛 `超走廊`/`走廊不足`/`基差大`/`仓位小`/`年化低`/`风控拦截` > `可开仓`），全量扫描 `block_reasons`；「综合排行」仅对 `预热中` / `缺盘口` / `深度缺` 隐藏预计单次净赚为 `—`，对 `无法回本` 行透出真实负 EV；**「费率对冲轮换」（Option A）**口径一致：`无法回本` 行如实展示真实负 `净年化`，仅 `缺盘口` / `缺深度` 行显示 `—`。
  - **触轨状态区分（`live_band_touch`）与 0 触发降级（`无触发`）**：`analyze_pair_signals` 实时读取双腿新鲜盘口（≤ `STALE_MS`）并按 `premiums` + `reciprocal_midline_bps` + 费率 + 标定轨道判定是否触轨。`min_freq_per_day <= 0`（或非有限值）的标的直接降入 Tier `"C"`（**`无触发`**），持仓时长与效率指标（`expected_hold_hours` / `r_vol` / `r_profit`）统一置空显示 `—`，绝不虚构 24h 持仓时长。Tier `"A"` 仅在 `live_band_touch == Some(true)` 时置 `actionableNow = true` 并标注 **`触轨可开`**；否则 `actionableNow = false`，池内首选标注 **`池内首选·待触轨`**，其余达标标的标注 **`达标待触发`**。
- **Plane 3 — 独占租约平面（`PairLeaseManager` & `LeasePhase`）**：租约状态机细分为 `Pending` → `Holding` → `Closing` / `Rescuing` → `Settling`；平仓确认空仓后进入 **`POST_CLOSE_SETTLE_DEBOUNCE_MS = 3_000`（3s）** `Settling` 冷却期，期间拒绝兄弟策略与自身重新申请租约，满 3s 后才恢复 `Vacant`。
- **入口硬门禁与停用护仓**：`src-tauri/src/strategy/spread/mod.rs`、`src-tauri/src/strategy/spread/auto_pool.rs` 与 `src-tauri/src/strategy/rotation/exec/mod.rs` 在执行孤儿复核或开平仓前均通过 `pair_leases.check_access` 校验；遇 `BlockedBySibling` 时仅允许只读盘口/溢价采样，严禁发单、改杠杆或撤同组兄弟策略保护单。`rotation` 在 `Idle` 阻塞期清空 `wait_started_ms` 防误触发 `TimeoutExecute`。`src-tauri/src/strategy/runtime/mod.rs` 在冷启动回填持仓租约，并在主循环每 5s 确认双腿健康空仓后核销已停用策略租约（若策略已换绑新账户对，仅释放旧租约而严禁清理新账户对的 `open_rounds` / `rotation_state` / `active_symbol`，并按 `(inst.leg_a, inst.leg_b)` 顺序对齐双腿快照）；`close_strategy_positions_with_context` 严禁平仓或撤单同组兄弟策略持有的租约仓位。

## 八、v2 实盘风控与账务精确度加固

- **救援与精度守卫**：浮点余量统一经十进制安全步长对齐防止误判尘埃；救援确认双腿权威仓位时严格受 `SyncWatermark` 门禁保护（被拒立即中止下单）。
- **抢占与保本底线**：阻塞态策略强制清空竞标防虚假抢占；`arbiter_preempt` 与 `stale_yield_escape` 纳入自愿平仓保本底线（`Net PnL >= 0`），并在抢占完成后写入冷却窗口防高频来回切换。
- **1h/8h 混搭资金费与保护单熔断**：按收款腿真实结算周期核算实得资金费，恢复有符号负费率悬崖急逃保护；止损/止盈独立追踪缺失计数，缺止损单补挂失败 3 次独立触发熔断；不对称平仓保留已平腿盈亏后再进入对账。
