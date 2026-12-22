# DeUn 技术债台账（`docs/TECH_DEBT.md`）

历史 6 项核心技术债已全部清零并编码进门禁（`src-tauri/tests/gates.rs` 与 `src/__tests__/gates.test.ts`）；100× 架构简化计划中已完成 Wave 0–4 核心收敛，下表同时记录已结项与显式延后的深水区架构演进项。

| 项目 | 位置 | 结项状态 |
| --- | --- | --- |
| `clippy::too_many_arguments` 豁免 | `src-tauri/src/` | 已清零（55 → 0），门禁锁定 |
| `react-hooks/exhaustive-deps` 豁免 | `src/` | 已清零（15 → 0），门禁锁定 |
| 4 所 `VenueBase` 底座与 REST 快照管线收敛 | `src-tauri/src/venues/common.rs` | 已抽出组合式 `VenueBase`（`Deref`）与 `apply_polled_snapshot`，门禁锁定 |
| `vault` 加密依赖去重与 HL 签名下沉 | `src-tauri/src/vault/`、`venues/hyperliquid/signing.rs` | 已切至 `ring::aead` 并移除 `aes-gcm` 与 `aws-lc-rs`（纯 `ring` TLS）；HL 签名缓存改用 `keccak256` 哈希键并配 `Zeroizing` 缓冲 |
| `mimalloc` 与 14 项热路径 Release 基准实证 | `src-tauri/benches/hot_paths.rs`、`docs/BASELINES.md` | 已全量 `--release` 实测入账（含 `rotation_maker_fill_to_hedge_wakeup` 与 `rotation_close_single_sym_lookup`） |
| 非删除路径轮次锁超时语义 | `src-tauri/src/strategy/runtime/mod.rs` | 已收口 `RoundLockOutcome` + `ShutdownBarrier` |
| `place_order` 全局保证金上限 | `src-tauri/src/execution/mod.rs` | 已接入 `validate_pre_trade_margin_cap` |
| Rust→TS IPC 契约自动导出与接线 | `src/lib/generated/`、`src/lib/types.ts` | 已接入 `ts-rs`（20 个核心 DTO 零手写重复）并统一 `useStrategyStore` |
| Cargo Workspace 多 crate 物理拆目录 | `src-tauri/Cargo.toml` | 暂缓：与 `gates.rs` / `gates.test.ts` 20+ 处 `src-tauri/src/` 路径静态门禁冲突，待大版本统一迁路径时推进 |
| `RotationRuntimeCache` 与 `OrderStore` 锁收敛及 `BookSlot` 无锁读 | `src-tauri/src/strategy/rotation/exec.rs`、`src-tauri/src/store/orders.rs`、`src-tauri/src/bus/mod.rs` | 已完成（`RotationSlot` 9→1 锁、`OrderStore` 11→3 内聚锁且 `core`→`fills`→`ephemeral` 严格无环、`ArcSwapOption<OrderBook>` 无锁读）；仅千行大文件物理深拆延后至大版本 |
| 全 4 所零拷贝 WS 盘口解析、非阻塞节流与前端去重收敛 | `src-tauri/src/data_engine/realtime.rs`、`src/hooks/useFixedVirtualList.ts`、`src/components/trading/tradingShared.tsx` | 已完成（HL/Lighter/Arcus/OndoPerps 全 4 所公开盘口零 `Value` 热路径、50ms 非阻塞订阅节流、前端窄选择器与三大信号面板固定行高虚拟滚动、`TradingTableSection` / `CancelOrderConfirmDialog` / `useAsyncAction` 统一收敛） |
