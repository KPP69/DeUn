# DeUn 技术债台账（`docs/TECH_DEBT.md`）

全量 6 项历史技术债已清零并编码进门禁（`src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts`）。

| 项目 | 位置 | 结项状态 |
| --- | --- | --- |
| `clippy::too_many_arguments` 豁免 | `src-tauri/src/` | 已清零（55 → 0），门禁锁定 |
| `react-hooks/exhaustive-deps` 豁免 | `src/` | 已清零（15 → 0），门禁锁定 |
| 4 所 `VenueBase` 底座收敛 | `src-tauri/src/venues/common.rs` | 已抽出组合式 `VenueBase`（`Deref`） |
| `mimalloc` 基准实证 | `src-tauri/benches/hot_paths.rs` | 已实测保留（热路径 +16% 至 +66%） |
| 非删除路径轮次锁超时语义 | `src-tauri/src/strategy/runtime/mod.rs` | 已收口 `RoundLockOutcome` + `ShutdownBarrier` |
| `place_order` 全局保证金上限 | `src-tauri/src/execution/mod.rs` | 已接入 `validate_pre_trade_margin_cap` |
