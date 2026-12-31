# DeUn 性能基线与验证命令（`docs/BASELINES.md`）

## 一、预算阈值

| 维度 | 目标 / 预算 | 验证来源 |
| --- | --- | --- |
| 前端单测 | 0 失败、单次 ≤ 30s（当前 `206` tests） | `npm test` |
| 前端体积 | 主 JS gzip ≤ 120 kB（当前 `87.60 kB`）· CSS ≤ 12 kB（`7.68 kB`） | `scripts/check-bundle-budget.mjs` |
| 后端检查 | 0 失败、Clippy `-D warnings` 0 警告（lib + `gates` + `formal_invariants` + `integration` + `audit_remediation_regressions` + `perf_stress` 全绿，以实跑结果为准） | `cargo test --locked --manifest-path src-tauri/Cargo.toml` / `cargo clippy --locked --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings` |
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

## 三、历史热路径基准基线（历史主机 3 轮中位数，`mimalloc`）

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

## 六、Wave 1–4 全部 16 项热路径微基准 Release 实测（`src-tauri/benches/hot_paths.rs`）

`cargo bench --locked --manifest-path src-tauri/Cargo.toml --bench hot_paths`（`--release`，`mimalloc`）实测结果：

| 基准项 | 覆盖路径 | 吞吐（ops/s） | 延迟（p50 / p99） |
| --- | --- | --- | --- |
| `order_book_delta_and_bbo` (10k) | L2 增量盘口更新 + BBO 读取 | `1,535,648` | `122ns` / `201ns` |
| `order_book_delta_with_deletes` (10k) | 盘口 ≤16 档栈上零堆分配删改 | `5,186,310` | `147ns` / `202ns` |
| `order_store_churn_and_eviction` (5k) | 委托写入与终态淘汰 | `161,300` | `2,974ns` / `4,303ns` |
| `order_store_foreign_owner_500x10` (5k) | `OrderStore` O(1) 跨账户归属检查 | `1,622,673` | `628ns` / `816ns` |
| `spread_signal_evaluate_detailed` (10k) | 价差信号详细评估 | `1,506,838` | `607ns` / `675ns` |
| `catalog_legacy_list_exchange_scan` (2k) | 旧全表扫描对照基线 | `25,768` | `36,883ns` / `43,800ns` |
| `catalog_2level_hot_lookups` (10k) | 两级热表查找（较旧扫描 **188×**） | `3,559,731` | `196ns` / `458ns` |
| `catalog_market_id_o1_lookup` (10k) | `market_id` O(1) 索引查找 | `7,106,073` | `96ns` / `206ns` |
| `event_bus_publish_6_venues` (6k) | 6 线程并发 `ArcSwapOption` `BookSlot` 发布与无锁读取 | `523,771` | `316ns` / `518ns` |
| `hl_sign_l1_action_cached` (500) | `OnceLock` EIP-712 + `SigningKey` 缓存 L1 签名 | `22,467` | `43,066ns` / `51,955ns` |
| `sqlite_trade_fills_write_at_50k_rows` (500) | 50k 历史成交下 `idx_trade_fills_cloid` 写入与读取 | `12,942` | `69,749ns` / `132,708ns` |
| `spread_auto_pool_200sym_eval_tick` (5k) | 200 标的 `Arc` 公共排序缓存评估 | `6,562,817` | `110ns` / `135ns` |
| `ipc_market_books_bytes_per_sec` (1k) | 50 标的 1 档 BBO 序列化（`33,501 B → 5,351 B`，单帧 **6.3×** 缩减） | `96,194` | `9,698ns` / `15,363ns` |
| `rotation_maker_fill_to_hedge_wakeup` (2k) | `OrderStore` `Notify` 事件唤醒（较旧 50ms 轮询 p99 **2,686×**） | `55,685` | `12,230ns` / `18,615ns` |
| `rotation_close_full_200sym_scan` (200) | 旧平仓路径 200 标的目录全扫描对照基线 | `1,842` | `544,884ns` / `625,862ns` |
| `rotation_close_single_sym_lookup` (2k) | 单标的直接查询（较 200 标的全扫描 **146×**） | `259,230` | `3,725ns` / `4,561ns` |

```bash
# 复现运行（启用 mimalloc 对齐生产分配器）
cargo bench --locked --manifest-path src-tauri/Cargo.toml --bench hot_paths
```

