# binance-quant

面向 **Binance USDT-M 永续合约（中高频微结构 100ms–数秒）** 的机构级量化研究与实盘交易系统：
- **研究与训练平面（Python + Google Colab GPU/TPU）**：数据湖、Purged Walk-Forward CV、成本/滑点/资金费率仿真、导出 `ONNX + manifest.json + golden_vectors.json`。
- **执行与风控平面（Rust）**：确定性微结构盘口、Rust/PyO3 单一特征源、低延迟 ONNX 推理、不可绕过的 Pre-Trade 硬风控、确定性 OMS 与崩溃对账自愈。

详细架构与安全红线见 [AGENTS.md](./AGENTS.md)。

## 仓库结构

```text
binance-quant/
├── AGENTS.md                 # 项目宪法与 M0-M5 阶段门禁
├── Cargo.toml                # Rust Workspace（严格 Lint 与低延迟 Release Profile）
├── rust-toolchain.toml       # 锁定 Rust 工具链版本
├── crates/
│   ├── core/                 # 领域类型、USDT-M 合约规整、事件与工件契约
│   ├── market-data/          # [M1] 行情接入、本地 Orderbook、WAL 录制与回放
│   ├── features/             # [M2] Rust 流式微结构特征（PyO3 单一事实源）
│   ├── inference/            # [M2] ONNX 推理与 Golden Parity 校验
│   ├── strategy/             # [M2/M4] 纯策略信号与目标仓位/报价生成
│   ├── risk/                 # [M3] Pre-Trade 硬风控与 Kill Switch
│   ├── oms/                  # [M3] 确定性订单状态机与对账自愈
│   ├── exchange-binance/     # [M1/M3] ws-fapi / fstream / fapi 适配器
│   └── engine/               # [M4] Backtest / Shadow / Testnet / Live 统一引擎
├── research/                 # Python 3.12 (uv) + Colab 训练模板与契约校验
├── artifacts/                # 模型工件契约目录（Colab <-> Rust）
└── config/                   # 引擎与风控配置模板（默认安全 Shadow 模式）
```

## 常用质量门禁命令

```bash
make check       # 运行 Rust + Python 全套格式、Lint 与测试门禁
make rust-check  # cargo fmt --check + clippy -D warnings + cargo test
make py-check    # uv ruff check + pytest
```
