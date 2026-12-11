# DeUn

跨交易所永续合约套利桌面端应用（Tauri v2 + 6-Crate Rust Workspace + React 18 / TypeScript）。

## 核心特性

- **6 家永续合约交易所原生驱动（纯 Rust，零外部 DLL）**：
  - Hyperliquid / Entropy（EIP-712 + Msgpack 签名）
  - Lighter / RH Lighter（**纯 Rust ECgFp5 Schnorr + Poseidon2 签名**，彻底移除外部 DLL 依赖）
  - Arcus（Ed25519 + 阶梯 tick + HTTP Date 时钟同步）
  - OndoPerps（HMAC-SHA256 + 时钟同步）
- **统一网络与代理支持**：默认自动检测 Windows 系统代理 / Clash Verge；支持通过 `proxy.json` 手动覆盖（支持 `http://127.0.0.1:7897` 及带 Basic Auth 的 `http://user:pass@ip:port`），日志与界面自动脱敏密码。
- **跨所价差策略（`spread`）**：支持 `manual` 手动与 `auto` 200 标的监控池自动选币、24h 溢价分布校准、严格 `1-账户-1-策略` 全局互斥、账户 WS 健康守卫、60 秒滑动频率上限、REST 核验 `reduce_only` IOC 抢救平仓。
- **确定性执行与凭证安全**：`Decimal` 精度对齐、`OrderStatus` 终态不可逆、撤单后置核验与不确定态升级、熔断器永不拦截 `reduce_only`、SQLite + AES-256-GCM 本地凭证库（`vault.key` 损坏绝不覆盖）。

## 本地开发与验证

### 环境要求
- Node.js 20+
- Rust stable（edition 2024）
- Linux 构建需安装 Tauri v2 系统依赖（`libwebkit2gtk-4.1-dev`、`libappindicator3-dev`、`librsvg2-dev`、`patchelf`、`libsoup-3.0-dev`）

### 常用命令

```bash
# 安装前端依赖
npm ci --no-audit --no-fund

# 前端类型检查与生产构建
npm run build

# 运行前端 12 套 fast-check 属性测试（41 tests）
npm test

# 运行 Rust 全仓 Clippy 零警告门禁
cargo clippy --workspace --all-targets -- -D warnings

# 运行 Rust 全仓单元测试与 proptest 属性测试（141 tests）
cargo test --workspace

# 启动桌面端开发模式
npm run tauri dev

# 构建便携版可执行文件
npx tauri build --no-bundle
```

## CI 与不变量门禁

- **GitHub Actions（`.github/workflows/ci.yml`）**：
  - `check-linux`：执行 `npm run build`、`npm test`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`。
  - `build-windows`：在 `windows-latest` 构建纯 Rust 零 DLL 便携版 `DeUn-windows-portable`。
- **系统不变量总账**：参见 [docs/INVARIANTS.md](docs/INVARIANTS.md)（I1–I18）。
- **架构设计说明**：参见 [ARCHITECTURE.md](ARCHITECTURE.md)。