# DeUn 系统不变量总账

> 本表每条不变量均锚定 `DeUn` 6-crate 架构中的真实实现位置，并由对应 crate 的黑盒属性测试（`crates/*/tests/proptest_*.rs`、`src-tauri/tests/proptest_*.rs`）或根目录前端属性测试（`tests/*.test.ts`）强制守门。每修复一个缺陷，都应将其触发边界固化为可证伪的属性测试。

| 不变量 ID 与精确行为 | 实现代码位置 | 强制守门属性测试 |
|---|---|---|
| **I1 · 精度对齐方向性与幂等性**：`align_down`/`align_up`/Maker-Taker 方向舍入幂等且有界；跨所双腿 `align_qty_pair` 恒为双腿步长的公倍数且不超量 | `crates/core/src/precision.rs` | `crates/core/tests/proptest_core_invariants.rs::prop_i1_*` |
| **I2 · 订单状态终态不可逆与线协议兼容**：5 个终态零出边、`Unresolved` 不回退到预发态；`OrderStatus` 与 DTO 严格保持 `snake_case` / `camelCase` | `crates/core/src/order.rs` | `crates/core/tests/proptest_core_invariants.rs::prop_i2_*` |
| **I3 · 标的归一化、`is_flat` 粉尘边界与盘口状态机**：`normalize_base_symbol` 幂等大写；`is_flat` 严守 `0.5 × step_size`；`BookState` 随机快照/增量不 panic，断档与倒挂必检出 | `crates/core/src/{symbol,precision,book}.rs` | `crates/core/tests/proptest_core_invariants.rs::prop_i3_*` |
| **I4 · 代理配置解析、任意乱码容错与密码脱敏**：支持无鉴权与 `user:pass` Basic Auth 代理，任意乱码输入不 panic，`redact_proxy_url` 永不泄漏密码 | `crates/venues/src/transport/proxy.rs` | `crates/venues/tests/proptest_venues_invariants.rs::prop_i4_*` |
| **I5 · Lighter 纯 Rust 签名与缩放边界**：40 字节 hex 密钥校验不 panic，`to_base_amount`/`to_price_int`/`leverage_to_imf`/ECgFp5 + Poseidon2 签名在合法域内恒成功 | `crates/venues/src/lighter/sign.rs` | `crates/venues/tests/proptest_venues_invariants.rs::prop_i5_*` |
| **I6 · 交易所数值格式、Arcus 时钟/档位与账户 WS 健康**：`format_f64_decimal` 无科学计数法；Arcus 阶梯 tick 与 HTTP Date 时钟偏移恢复；Lighter 账户参数容错；`AccountWsState` 首帧前降级、按超时单调转换 | `crates/venues/src/{common,arcus,lighter}` | `crates/venues/tests/proptest_venues_invariants.rs::prop_i6_*` |
| **I7 · 公共标的交集确定性与多 `owner` 订阅隔离**：`rank_common_symbols` 必为多所交集且无重复、排序确定；`RealtimeEngine` 释放单一 `owner` 不影响其他 `owner` 活跃订阅 | `crates/market_data/src/{catalog,realtime}.rs` | `crates/market_data/tests/proptest_market_data.rs::prop_i7_*` |
| **I8 · 跨账户 `oid` 严格隔离**：`OrderStore` 按 `(account_id, order_id)` 复合键索引，不同账户复用相同 `oid` 永不串单 | `crates/execution/src/orders.rs` | `crates/execution/tests/proptest_execution_invariants.rs::prop_i8_*` |
| **I9 · 终态不可逆、成交去重单调与历史有界**：随机状态流下订单永不从终态复活；重复 `trade_id` 严格去重且累计成交量单调不减；`history_orders` 有界截断 | `crates/execution/src/orders.rs` | `crates/execution/tests/proptest_execution_invariants.rs::prop_i9_*` |
| **I10 · 熔断器永不拦截 `reduce_only`**：连续失败触发熔断后拦截新开仓，但所有 `reduce_only: true` 平仓/抢救单必须无条件放行 | `crates/execution/src/engine.rs` | `crates/execution/tests/proptest_execution_invariants.rs::prop_i10_*` |
| **I11 · 撤单不确定态绝不静默结清**：撤单返回 `UnknownOutcome` 且后置查询无法确认撤销时，绝不标为 `Canceled`，必推进为 `Unresolved` 并广播事件 | `crates/execution/src/engine.rs` | `crates/execution/tests/proptest_execution_invariants.rs::prop_i11_*` |
| **I12 · 1-账户-1-策略互斥与边界双校验**：禁止同账户双腿与跨策略共享账户，拒绝 `auto_pool_size == 0` 或 `> 200` 及非法阈值，启动自动清理遗留 `spread_instant` | `crates/strategy/src/{config,guard}.rs` | `crates/strategy/tests/proptest_strategy_invariants.rs::prop_i12_*` |
| **I13 · 平仓不被加仓遮蔽与仓位上限守恒**：非空仓触发平仓必优先输出 `is_close = true` 且不超平；开/加仓单笔名义金额不超 `position_cap_usd` | `crates/strategy/src/signal.rs` | `crates/strategy/tests/proptest_strategy_invariants.rs::prop_i13_*` |
| **I14 · 负净空间标的零触发频次**：24h 溢价分析保留有符号 P90 偏差，净空间 $\le 0$ 时对应触发频次恒为 `0.0`，不伪造正收益机会 | `crates/strategy/src/pool.rs` | `crates/strategy/tests/proptest_strategy_invariants.rs::prop_i14_*` |
| **I15 · 60 秒滑动窗口频率上限与抢救预留**：`RateGuard` 在任意随机时间戳序列下 60s 窗口内开仓放行次数恒 $\le \max(1, \lfloor 0.85 \times \text{limit} \rfloor)$ | `crates/strategy/src/guard.rs` | `crates/strategy/tests/proptest_strategy_invariants.rs::prop_i15_*` |
| **I16 · 抢救只减仓与回合 PnL 持久化往返**：`RescueEngine` 仅发 `reduce_only` IOC 经 REST 核验；`RoundTracker` 开平仓 PnL 有限守恒且持久化往返一致 | `crates/strategy/src/{rescue,round_tracker,runtime}.rs` | `crates/strategy/tests/proptest_strategy_invariants.rs::prop_i16_*` + `runtime.rs` 单测 |
| **I17 · Vault 防篡改/不覆盖、并发零丢更新与引用账户禁删**：`vault.key` 损坏绝不覆盖原文件；展示视图零密钥泄漏；并发保存策略原子无损；被策略引用的账户禁止删除 | `src-tauri/src/{storage.rs,commands/accounts.rs}` | `src-tauri/tests/proptest_storage_and_state.rs::prop_i17_*` |
| **I18 · 前端交互边界、单调时间戳与双主题对比度**：12 套根目录 `tests/*.test.ts`（Vitest + `fast-check`）覆盖表单校验、订单队列、排序锁、钱包去重、10% 偏离保护与 WCAG AA 对比度 | `src/` + `vitest.config.ts` | `tests/*.test.ts`（12 套 / 41 个 `fast-check` 测试） |
