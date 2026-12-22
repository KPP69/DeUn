# DeUn 技术债台账（`docs/TECH_DEBT.md`）

历史 6 项核心技术债已全部清零并编码进门禁（`src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts`）；100× 架构简化计划中已完成 Wave 0–4 核心收敛，下表同时记录已结项与显式延后的深水区架构演进项。

| 项目 | 位置 | 结项状态 |
| --- | --- | --- |
| `clippy::too_many_arguments` 豁免 | `src-tauri/src/` | 已清零（55 → 0），门禁锁定 |
| `react-hooks/exhaustive-deps` 豁免 | `src/` | 已清零（15 → 0），门禁锁定 |
| 4 所 `VenueBase` 底座与 REST 快照管线收敛 | `src-tauri/src/venues/common.rs` | 已抽出组合式 `VenueBase`（`Deref`）与 `apply_polled_snapshot`，门禁锁定 |
| `vault` 加密依赖去重与 HL 签名下沉 | `src-tauri/src/vault/`、`venues/hyperliquid/signing.rs` | 已切至 `ring::aead` 并移除 `aes-gcm`；HL 签名下沉并加 64 槽有界 `SigningKey` 缓存 |
| `mimalloc` 与 12 项热路径 Release 基准实证 | `src-tauri/benches/hot_paths.rs`、`docs/BASELINES.md` | 已全量 `--release` 实测入账 |
| 非删除路径轮次锁超时语义 | `src-tauri/src/strategy/runtime/mod.rs` | 已收口 `RoundLockOutcome` + `ShutdownBarrier` |
| `place_order` 全局保证金上限 | `src-tauri/src/execution/mod.rs` | 已接入 `validate_pre_trade_margin_cap` |
| Rust→TS IPC 契约自动导出 | `src/lib/generated/` | 已接入 `ts-rs`（`[dev-dependencies]` 零运行期开销，导出 20 个核心 DTO） |
| Cargo Workspace 多 crate 物理拆目录 | `src-tauri/Cargo.toml` | 暂缓：与 `gates.rs` / `gates.test.ts` 20+ 处 `src-tauri/src/` 路径静态门禁冲突，待大版本统一迁路径时推进 |
| 深水区锁合并（`rotation/exec.rs` 9→1 锁、`store/orders.rs` 12→3 锁）与千行大文件深拆 | `strategy/rotation/exec.rs`、`store/orders.rs`、前端大组件深迁 | 延后至独立专项 PR，避免单次大改引入行为回归 |
