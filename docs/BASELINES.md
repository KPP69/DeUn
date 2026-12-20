# DeUn 性能基线与验证命令（`docs/BASELINES.md`）

## 一、预算阈值

| 维度 | 目标 / 预算 | 验证来源 |
| --- | --- | --- |
| 前端单测 | 0 失败、单次 ≤ 30s（当前 `133` tests） | `npm test` |
| 前端体积 | 主 JS gzip ≤ 120 kB（当前 `~81 kB`）· CSS ≤ 12 kB | `scripts/check-bundle-budget.mjs` |
| 后端检查 | 0 失败、0 跳过、Clippy 0 warning | `cargo test` / `cargo clippy` |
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

# 热路径微基准
cargo test --locked --manifest-path src-tauri/Cargo.toml \
  --bench hot_paths -- --nocapture
```

## 三、文档消融结论

2026-12-17（`c594000`）3×3 盲评结论：禁止全量预载全部文档（`Full` 均分 `8.83` vs `Domain` `9.33` / `Minimal` `9.00`）；IPC、UI 纪律与安全红线由 `src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts` 守门，仅写/对账/交易所任务按需查阅 `docs/STRATEGIES.md` 或 `docs/VENUES.md`。
