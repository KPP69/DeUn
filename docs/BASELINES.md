# DeUn 性能基线与验证命令（`docs/BASELINES.md`）

## 一、预算阈值

| 维度 | 目标 / 预算 | 验证来源 |
| --- | --- | --- |
| 前端单测 | 0 失败、单次 ≤ 30s（当前 `149` tests） | `npm test` |
| 前端体积 | 主 JS gzip ≤ 120 kB（当前 `83.47 kB`）· CSS ≤ 12 kB（`7.36 kB`） | `scripts/check-bundle-budget.mjs` |
| 后端检查 | 0 失败、0 跳过（`1,112` tests：`1,028` lib + `21` gates + `28` formal_invariants + `2` perf_stress + `33` integration）、Clippy 0 warning | `cargo test` / `cargo clippy` |
| SQLite 并发写 | 0 丢写、0 原子回滚失败 | `writer_tx_tests` |

## 二、可复现验证命令

```bash
# 前端单测、构建与包体预算
npm test
npm run build
node scripts/check-bundle-budget.mjs

# 后端静态检查、测试与并发压测
cargo clippy --locked --manifest-path src-tauri/Cargo.toml \
  --all-targets -- -D warnings
cargo test --locked --manifest-path src-tauri/Cargo.toml
cargo test --locked --manifest-path src-tauri/Cargo.toml writer_tx_tests

# 热路径微基准（启用 mimalloc 对齐生产分配器）
cargo bench --locked --manifest-path src-tauri/Cargo.toml --bench hot_paths
```

## 三、热路径基准基线（3 轮中位数，`mimalloc`）

| 基准项 | 吞吐（ops/s） | 延迟（p50 / p99） |
| --- | --- | --- |
| `order_book_delta_and_bbo` (10k) | `6,540,222` | `100ns` / `200ns` |
| `order_store_churn_and_eviction` (5k) | `1,938,661` | `300ns` / `900ns` |
| `spread_signal_evaluate_detailed` (10k) | `1,716,326` | `500ns` / `900ns` |
| `catalog_legacy_list_exchange_scan` (2k) | `29,389` | `28,200ns` / `50,400ns` |
| `catalog_2level_hot_lookups` (10k) | `2,892,849` | `200ns` / `500ns` |

## 四、文档消融结论

2026-12-17（`c594000`）3×3 盲评结论：禁止全量预载全部文档（`Full` 均分 `8.83` vs `Domain` `9.33` / `Minimal` `9.00`）；IPC、UI 纪律与安全红线由 `src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts` 守门，仅写/对账/交易所任务按需查阅 `docs/STRATEGIES.md` 或 `docs/VENUES.md`。

## 五、`a3d7ed8` 多策略重构实测基线（Release）

| 指标 / 基准项 | 重构前 | 重构后 | 提升 / 结果 |
| --- | --- | --- | --- |
| `StrategyPage-*.js` 首屏包体 | `99.88 kB` | `36.11 kB` | `-63.8%`（gzip `11.69 kB`） |
| `pairs_master_enabled_cache_vs_sqlite` | `2.504 us` | `0.153 us` | `16.32x`（热路径 0 SQLite） |
| `spread_auto_pool_blocked_by_sibling_shortcircuit` | `6.370 us` | `0.130 us` | `48.99x`（0 目录重排） |
| `rotation_exec_get_live_and_open_orders` | `184.703 us` | `3.847 us` | `48.01x` |

## 六、Wave 4 新增热路径微基准（`src-tauri/benches/hot_paths.rs`）

以下 5 项基准已合入 `src-tauri/benches/hot_paths.rs`（复用既有 `report()`，零新增依赖；不覆盖上方第三节 Release 基线）：

| 基准项 | 覆盖路径 | 验证状态 |
| --- | --- | --- |
| `order_book_delta_with_deletes` | 盘口 ≤16 档栈上删改 vs 扩容路径 | 待 Release 实测采集 |
| `event_bus_publish_6_venues` | 6 线程并发 `BookSlot` 发布与读取 | 待 Release 实测采集 |
| `order_store_foreign_owner_500x10` | `OrderStore` O(1) 跨账户归属检查 | 待 Release 实测采集 |
| `catalog_market_id_o1_lookup` | `market_id` 索引 O(1) 查找 | 待 Release 实测采集 |
| `hl_sign_l1_action_cached` | `OnceLock` 缓存 EIP-712 哈希 L1 签名 | 待 Release 实测采集 |

```bash
# 复现运行（启用 mimalloc 对齐生产分配器）
cargo bench --locked --manifest-path src-tauri/Cargo.toml --bench hot_paths
```

