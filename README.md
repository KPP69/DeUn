<div align="center">
  <img src="./docs/assets/logo.svg" alt="DeUn" width="84" height="84" />
  <h3>DeUn</h3>
  <p>便携式桌面策略交易终端</p>
</div>

<br />

## 核心功能

深色低眩光默认主题（支持石纸浅色切换），固定 5 个页面经 `React.lazy` 按路由懒加载（主 JS gzip `~86 kB`，`199` 项前端测试），切页保留草稿与视图状态：

- **账户**：多所凭证本地 AES-256-GCM 加密（Vault）、单行独立连接/断开与同主钱包去重权益统计。
- **策略**：跨所价差均值回归（`spread`）与费率对冲轮换（`rotation`）双引擎、24h 标定 / 信号数据面板与一键「全部停止」。
- **交易**：实时持仓分组与一键平仓、部分减仓 IOC、原生止盈止损保护单、活动委托、策略回合与成交明细。
- **数据**：本地标的目录搜索、七所实时盘口（5 Hz BBO 批量 `market://books`）与资金费率对比、锁定排序防跳行。
- **系统**：主题切换、全局本地代理（REST + WS 热生效）、目录状态与数据/日志目录快捷入口。

内置 7 家永续 DEX（Hyperliquid、Lighter、RH Lighter、Entropy `io`、Arcus、Arch、PopDEX），详见 [`docs/VENUES.md`](./docs/VENUES.md)；策略算法与风控详见 [`docs/STRATEGIES.md`](./docs/STRATEGIES.md)。

## 架构与存储

Tauri v2（Rust + React 18 / TypeScript / Tailwind CSS / Zustand + SQLite WAL），TLS 统一纯 Rust `ring`。前端零直连外网（CSP `connect-src` 仅允许 `'self'`、`ipc:`、`http://ipc.localhost`）；写路径统一经 `execution/` 与 `net::send_write`（绝不重试），超时交 `reconcile/` 对账。

所有数据仅读写可执行文件同级 `./data`：

```text
DeUn/
  deun.exe
  data/
    deun.db      # SQLite WAL（基础 7 表 + v1 迁移 2 表）
    vault.key    # AES-256-GCM 主密钥（迁移需与 vault.enc 同拷）
    vault.enc    # 加密后的交易所凭证
    proxy.json   # 自定义本地代理配置（可选）
    logs/        # app.log（5 MB 滚动）与 crash.log
    webview/     # WebView2 本地缓存
```

## 快速开始

```bash
npm install
python scripts/gen_icon.py    # 首次本地构建生成图标
npm run tauri dev             # 启动桌面端开发模式

npm run build                 # 前端类型检查与生产构建
npm test                      # 前端 Vitest + fast-check 测试
cargo clippy --locked --manifest-path src-tauri/Cargo.toml \
  --all-targets -- -D warnings
cargo test --locked --manifest-path src-tauri/Cargo.toml
```

推送分支或 PR 后，`.github/workflows/build.yml` 自动执行 Linux 全量检查与 Windows 便携包构建（含 39 项后端静态门禁、全量前后端回归测试与打包体积预算校验，v2 实盘加固已全面覆盖 7 家永续 DEX 与双策略引擎）。

## 文档索引

| 文档 | 说明 |
| --- | --- |
| [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) | 目录边界、核心数据流、存储约定与自动化门禁 |
| [`docs/VENUES.md`](./docs/VENUES.md) | 7 家永续 DEX 能力、签名协议、统一对账与接入清单 |
| [`docs/STRATEGIES.md`](./docs/STRATEGIES.md) | `spread` 与 `rotation` 策略引擎、风控守卫与参数表 |
| [`docs/TECH_DEBT.md`](./docs/TECH_DEBT.md) | 已知技术债台账（定位、根因与退出标准） |
| [`docs/BASELINES.md`](./docs/BASELINES.md) | 预算阈值、可复现验证命令与指令消融协议 |
| [`AGENTS.md`](./AGENTS.md) | 开发者与 AI Agent 工程入口 |
