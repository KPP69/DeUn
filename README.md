# DeUn

面向多交易所永续合约实盘交易与跨所策略执行的桌面终端，基于 **Tauri v2 + React/TypeScript + 纯 Rust 6-crate 工作区**构建。

## 受支持交易所（6 家）

| 交易所 | 适配器 ID | 结算资产 | 签名与鉴权 |
|---|---|---|---|
| **Hyperliquid** | `hyperliquid` | `USDC` | EIP-712 + MessagePack（支持主钱包与 API Agent 非阻塞预检） |
| **Entropy** | `entropy` | `USDC` | Hyperliquid HIP-3 协议（`io:` 合约前缀，自动逐仓模式） |
| **Lighter** | `lighter` | `USDC` | 纯 Rust ECgFp5 + Poseidon2（零外部 DLL） |
| **RH Lighter** | `lighter_robinhood` | `USDG` | Lighter 协议（固定 `dex = 157`） |
| **Arcus** | `arcus` | `USDG` | Ed25519 + 规范化 JSON + HTTP Date 时钟校准 |
| **Ondo Perps** | `ondoperps` | `USD` | HMAC-SHA256 + HTTP Date 服务端时钟校准 |

## 核心特性

- **纯 Rust 零外部 DLL**：Lighter 签名直接使用 `goldilocks-crypto` 与 `poseidon-hash`，Windows 下单文件便携运行，WebView2 缓存与运行数据全落在同级 `data/` 目录。
- **本地加密凭证库**：所有私钥与 API 密钥通过 AES-256-GCM 加密落盘于本地 `deun.db`（主密钥存放于同目录 `vault.key`），不经任何中转服务器。
- **6-crate 单向分层架构**：核心领域、交易所驱动、行情聚合、执行网关、策略引擎与 Tauri 桌面壳层严格解耦，单策略模型完全隔离于 `crates/strategy/src/<策略名>/`。
- **实盘级资金安全与闭环策略**：绝不注册交易所死人开关（`scheduleCancel`）、绝不启动自动扫单、绝不在断线或软件退出时自动撤单或平仓；统一价差策略具备 1s 独立零拷贝采样、事件驱动主循环、扣费净值 24h 自动标定、全池先排后配、双轨异步结清与双分支最小损失清尾仓救援。

## 开发、测试与打包

```bash
# 安装前端依赖
npm install

# 本地桌面开发模式
npm run tauri dev

# 全工作区 Rust 单元与属性测试
cargo test --workspace

# Rust 零告警 Clippy 检查
cargo clippy --workspace --all-targets -- -D warnings

# 前端 Vitest 属性测试与生产构建
npm test && npm run build

# Windows 单文件便携版打包（产物位于 src-tauri/target/release/deun.exe）
npm run build && cargo build --release --manifest-path src-tauri/Cargo.toml --no-default-features --features custom-protocol
```

## 目录速览

```text
DeUn/
├── crates/
│   ├── core/          # 领域模型、Decimal 精度数学、强类型 RejectReason 与订单状态机
│   ├── venues/        # 6 家交易所纯 Rust 驱动、统一 HTTP/WS 传输与代理热重建
│   ├── market_data/   # 标的目录缓存、公共行情多路复用 WS、零拷贝盘口与事件广播
│   ├── execution/     # 下单网关、OrderStore、账户费率单一数据源与双轨异步对账
│   └── strategy/      # 通用策略底座（含双分支救援）+ spread/ 价差均值回归独立子模块
├── src-tauri/         # Tauri v2 桌面壳层、33 个 IPC 命令、SQLite 与凭证库
├── src/               # React + TypeScript 前端交易台（双主题）
├── tests/             # 前端 Vitest + fast-check 属性测试（12 套 / 42 个测试）
└── docs/              # INVARIANTS.md / VENUES.md / STRATEGIES.md / FILE_MAP.md
```

## 延伸阅读

- [AGENTS.md](AGENTS.md) — 施工总规范与安全红线
- [ARCHITECTURE.md](ARCHITECTURE.md) — 6-crate 系统架构与核心数据流
- [docs/INVARIANTS.md](docs/INVARIANTS.md) — 实盘风控与核心不变量账本
- [docs/VENUES.md](docs/VENUES.md) — 6 家交易所协议对照与强类型拒单映射表
- [docs/STRATEGIES.md](docs/STRATEGIES.md) — 通用策略接入与统一价差策略闭环说明
- [docs/FILE_MAP.md](docs/FILE_MAP.md) — 全仓库逐文件清册与调用关系