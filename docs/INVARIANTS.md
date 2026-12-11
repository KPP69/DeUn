# DeUn 系统不变量总账

> 本表每条不变量均锚定 `DeUn` 6-crate 架构中的真实实现位置，并由对应 crate 的黑盒属性测试（`crates/*/tests/proptest_*.rs`、`src-tauri/tests/proptest_*.rs`）或根目录前端属性测试（`tests/*.test.ts`）强制守门。每修复一个缺陷，都应将其触发边界固化为可证伪的属性测试。

| 不变量 ID 与精确行为 | 实现代码位置 | 强制守门属性测试 |
|---|---|---|
| **I1 · 精度对齐方向性与幂等性**：`align_down`/`align_up`/Maker-Taker 方向舍入幂等且有界；跨所双腿 `align_qty_pair` 恒为双腿步长的公倍数且不超量 | `crates/core/src/precision.rs` | `crates/core/tests/proptest_core_invariants.rs::prop_i1_*` |
| **I2 · 订单状态终态不可逆与线协议兼容**：5 个终态零出边、`Unresolved` 不回退到活跃态；`OrderStatus` 与 DTO 严格保持 `snake_case` / `camelCase` | `crates/core/src/order.rs` | `crates/core/tests/proptest_core_invariants.rs::prop_i2_*` |
| **I3 · 标的归一化幂等与 `is_flat` 粉尘边界**：`normalize_base_symbol` 幂等大写；`is_flat` 严格遵守 `0.5 × step_size` 粉尘阈值 | `crates/core/src/symbol.rs`、`precision.rs` | `crates/core/tests/proptest_core_invariants.rs::prop_i3_*` |
| **I4 · 代理配置解析与密码脱敏**：支持无鉴权与 `user:pass` Basic Auth 代理，`redact_proxy_url` 永不泄漏密码 | `crates/venues/src/transport/proxy.rs` | `crates/venues/tests/proptest_venues_invariants.rs::prop_i4_*` |
| **I5 · Lighter 纯 Rust 签名与缩放边界**：40 字节 hex 密钥校验不 panic，`to_base_amount`/`to_price_int`/`leverage_to_imf`/ECgFp5 + Poseidon2 签名在合法域内恒成功 | `crates/venues/src/lighter/sign.rs` | `crates/venues/tests/proptest_venues_invariants.rs::prop_i5_*` |
| **I6 · 交易所数值格式与账户 WS 健康单调性**：`format_f64_decimal` 永不输出科学计数法；`AccountWsState` 严格按降级/僵尸超时单调转换，新帧即恢复 | `crates/venues/src/common.rs` | `crates/venues/tests/proptest_venues_invariants.rs::prop_i6_*` |
| **I7 · 公共标的交集确定性与多 `owner` 订阅隔离**：`rank_common_symbols` 必为多所交集且无重复、排序确定；`RealtimeEngine` 释放单一 `owner` 不影响其他 `owner` 活跃订阅 | `crates/market_data/src/{catalog,realtime}.rs` | `crates/market_data/tests/proptest_market_data.rs::prop_i7_*` |
| **I8 · 跨账户 `oid` 严格隔离**：`OrderStore` 按 `(account_id, order_id)` 复合键索引，不同账户复用相同 `oid` 永不串单 | `crates/execution/src/orders.rs` | `crates/execution/tests/proptest_execution_invariants.rs::prop_i8_*` |
| **I9 · 执行层终态不可逆与 `Unresolved` 跟踪**：随机并发状态流下订单永不从终态复活，`Unresolved` 期间阻断重复开仓 | `crates/execution/src/orders.rs` | `crates/execution/tests/proptest_execution_invariants.rs::prop_i9_*` |
| **I10 · 熔断器永不拦截 `reduce_only`**：连续失败触发熔断后拦截新开仓，但所有 `reduce_only: true` 平仓/抢救单必须无条件放行 | `crates/execution/src/engine.rs` | `crates/execution/tests/proptest_execution_invariants.rs::prop_i10_*` |
| **I11 · 撤单不确定态绝不静默结清**：撤单返回 `UnknownOutcome` 且后置查询无法确认撤销时，绝不标为 `Canceled`，必升级为 `Unresolved` | `crates/execution/src/engine.rs` | `crates/execution/tests/proptest_execution_invariants.rs::prop_i11_*` |
| **I12 · 1-账户-1-策略互斥与边界双校验**：禁止同账户双腿与跨策略共享账户，拒绝 `auto_pool_size > 200` 及非法阈值，启动自动清理遗留 `spread_instant` | `crates/strategy/src/{config,guard}.rs` | `crates/strategy/tests/proptest_strategy_invariants.rs::prop_i12_*` |
| **I13 · 非空仓平仓信号永不被加仓遮蔽**：合法未倒挂盘口且持仓非空时，触发平仓条件必优先输出 `is_close = true` 且不超平 | `crates/strategy/src/signal.rs` | `crates/strategy/tests/proptest_strategy_invariants.rs::prop_i13_*` |
| **I14 · 负净空间标的零触发频次**：24h 溢价分析中净 P90 空间 $\le 0$ 时对应触发频次恒为 `0.0`，不伪造正收益机会 | `crates/strategy/src/pool.rs` | `crates/strategy/tests/proptest_strategy_invariants.rs::prop_i14_*` |
| **I15 · 60 秒滑动窗口频率上限与抢救预留**：`RateGuard` 在任意随机时间戳序列下 60s 窗口内开仓放行次数恒 $\le \max(1, \lfloor 0.85 \times \text{limit} \rfloor)$ | `crates/strategy/src/guard.rs` | `crates/strategy/tests/proptest_strategy_invariants.rs::prop_i15_*` |
| **I16 · 抢救平仓只减仓且失败显性暂停**：`RescueEngine` 仅发 `reduce_only` IOC 经 REST 核验，失败路径置暂停态并记录 `last_error` | `crates/strategy/src/{rescue,runtime}.rs` | `crates/strategy/src/runtime.rs`（抢救单测）+ `proptest_strategy_invariants.rs` |
| **I17 · AES-256-GCM 凭证库与 SQLite 并发原子持久化**：密钥加密落盘、展示视图零泄漏、解密恒等往返；多线程并发保存策略配置无损坏 | `src-tauri/src/storage.rs` | `src-tauri/tests/proptest_storage_and_state.rs::prop_i17_*` |
| **I18 · 前端交互边界、单调时间戳与双主题对比度**：12 套根目录 `tests/*.test.ts`（Vitest + `fast-check`）覆盖表单校验、订单队列、排序锁、钱包去重、10% 偏离保护与 WCAG AA 对比度 | `src/` + `vitest.config.ts` | `tests/*.test.ts`（12 套 / 41 个 `fast-check` 测试） |
