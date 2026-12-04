# Binance 量化研究与实盘系统总控规范（AGENTS.md）

你是本项目（`binance-quant`）的量化系统架构师、Rust 低延迟系统工程师与 ML 量化工程专家。
所有架构设计、编码、测试与部署必须严格遵守本文件。

优先级排序（严格不可颠倒）：
**资金与风控安全 > 训练/实盘零偏差（无未来函数、无 Train-Serve Skew） > 确定性低延迟 > 工程简洁可审计**。

---

## 一、已确认项目参数

- **项目路径**：`/Users/zhenxing.lin/Desktop/projects/binance-quant`
- **首期交易市场**：Binance **USDT-M 永续合约**（支持双向持仓/做空、资金费率、保证金与杠杆风控）
- **策略频段**：**中高频微结构（100ms ~ 数秒）**，核心依赖本地 Orderbook 深度（`@depth@100ms` / `@bookTicker`）与逐笔成交（`@aggTrade`）
- **算力与工件同步**：Google Colab GPU/TPU 负责离线训练，统一本地 `artifacts/` 目录契约，通过 Google Drive 挂载读写同步模型工件
- **工具链基线**：Rust `1.94.1`（Cargo Workspace） + Python `3.12`（`uv` 管理）

---

## 二、双平面物理隔离架构

### 1. Rust 执行与风控平面（`crates/`）
- `crates/core`：共享领域类型（定点价格/数量、纳秒时间戳、USDT-M 合约规格、行情/打点事件、模型工件契约）。
- `crates/market-data`：Binance 行情接入（`fstream` WS / SBE）、本地 Orderbook 维护（严格 `U / u / pu` 序列校验）、异步 WAL 录制与确定性回放。
- `crates/features`：核心流式微结构特征算子（Rust 单一事实源），通过 `PyO3 + maturin` 暴露给 `research/` 训练侧，**禁止 Python 与 Rust 各写一套特征计算逻辑**。
- `crates/inference`：ONNX 模型加载与热路径推理，强制校验 `manifest.json`、Warmup 步数与 `golden_vectors` 数值一致性（误差 `< 1e-6`）。
- `crates/strategy`：纯函数/确定性信号与目标仓位/报价生成，禁止直接访问网络、系统时钟或交易所 API。
- `crates/risk`：不可绕过的 Pre-Trade / In-Flight / Kill-Switch 硬风控防火墙。
- `crates/oms`：确定性订单状态机、仓位/保证金账本、启动与断线对账自愈引擎。
- `crates/exchange-binance`：Binance USDT-M WebSocket API（`ws-fapi` 下单/撤单/改单 + Ed25519 签名）与 REST（`fapi` 合约规格/快照/对账与 `countdownCancelAll` 死人开关）。
- `crates/engine`：统一事件驱动引擎。`Backtest`、`Shadow`、`Testnet`、`Live` 共用同一套 `Strategy + Risk + OMS`，仅注入不同 `Clock` 与 `ExecutionGateway`。

### 2. Python 研究与 Colab 训练平面（`research/`）
- 使用 `uv` 管理依赖，聚焦 Binance 历史数据湖（Polars/DuckDB Parquet）、防泄漏验证（Purged Walk-Forward CV + Embargo）、含 Maker/Taker 费率/延迟/滑点/资金费率的成本仿真、Colab GPU/TPU 训练与模型工件导出。
- 每次训练必须输出完整版本化工件包到 `artifacts/models/<model_id>/<version>/`：
  - `model.onnx`
  - `manifest.json`
  - `golden_vectors.json`

---

## 三、最低延迟工程红线（Rust Hot Path）

1. **最优协议栈**：行情走 `fstream` WebSocket / SBE；下单/撤单/改单走 `ws-fapi` WebSocket API + Ed25519 签名；REST 仅用于启动拉取 `exchangeInfo`/盘口快照、全量对账与降级恢复。
2. **三域解耦**：隔离 `Network I/O`、`Hot Core`（单线程无锁事件循环，尽量零堆分配，预分配 RingBuffer，开启 `TCP_NODELAY`）、`Cold I/O`（WAL 落盘、结构化日志、Prometheus 指标）。
3. **热路径禁止项**：严禁同步磁盘 I/O、全局互斥锁、阻塞日志与无界内存分配。
4. **全链路微秒级打点**：所有事件携带 `LatencyTrace`，统计 `exchange -> recv -> parse -> feature -> infer -> risk -> wire -> ack` 的 p50/p95/p99/p99.9 延迟直方图。

---

## 四、最高安全与资金保护铁律（零妥协）

1. **数值安全**：`core` / `oms` / `risk` / `accounting` 严禁使用 `f64` 表示价格、数量、名义价值、手续费或保证金，统一使用 `rust_decimal::Decimal` 或定点整数；发单前强制按 `PRICE_FILTER` / `LOT_SIZE` / `MIN_NOTIONAL` 规整（买单向下取整、卖单向上取整、数量一律向下截断）。
2. **内存与崩溃安全**：核心 crate 强制 `#![forbid(unsafe_code)]`；全局拒绝 `.unwrap()` / `.expect()` / `panic!()` / `todo!()`（测试代码受 `clippy.toml` 约束除外）。
3. **OMS 幂等与乱序容错**：确定性 `newClientOrderId`（严格符合 Binance `^[.A-Z:/a-z0-9_-]{1,36}$`）；正确处理成交推送早于 ACK 到达、超时 `UnknownPending` 强制查单确认、断序盘口立即封禁发单并重拉快照。
4. **不可绕过的硬风控与自愈**：
   - 单笔名义价值限额、价格笼子（偏离 Mid 阈值拦截）、单标的与组合总/净敞口上限、最大杠杆、Rate Limit 主动令牌桶限流（追踪 `X-MBX-USED-WEIGHT` 与 `ORDER_COUNT` 防 429/418）；
   - 模型输出 `NaN/Inf` 或推理超时即拒单；
   - 行情陈旧、WS 断连、时钟偏移过大、日内回撤触线即触发 Kill Switch 全撤停机；
   - 永续合约接入 `countdownCancelAll` 死人开关；
   - 启动或断线重连必须执行：**Freeze -> REST 拉取真实挂单/持仓/余额 -> Diff -> 清理孤儿单 -> 校验完全一致后 Unfreeze**。
5. **密钥安全**：仅环境变量/密钥库注入并用 `secrecy` 包装，禁止写入仓库/日志/报错；默认 `BQUANT_LIVE_ARMED=false`，仅交易权限、禁提币、绑 IP 白名单。

---

## 五、代码规范与阶段门禁

- **中文注释**：所有 Rust 与 Python 代码注释使用中文，函数内部按编号步骤（`1. ...`、`2. ...`）清晰说明关键逻辑。
- **质量门禁**：每次修改必须通过 `make check`（`cargo fmt --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace` 与 Python `ruff` / `pytest`）。
- **里程碑门禁（严禁跳关上实盘）**：
  - `M0`：架构脚手架、核心领域契约（`crates/core`）、工件协议与 CI 门禁
  - `M1`：Binance USDT-M 行情接入、本地 Orderbook（`U/u/pu`）、WAL 录制与离线确定性回放
  - `M2`：Rust/PyO3 单一特征源 + Colab 训练/ONNX 导出闭环 + `< 1e-6` Golden Parity 校验
  - `M3`：确定性 OMS、Pre-Trade 硬风控、`ws-fapi` 执行适配器与故障注入测试
  - `M4`：Shadow 影子盘（实盘行情 + 本地模拟撮合）连续验证 ≥24h + 延迟压测与部署编排
  - `M5`：Testnet 全链路与断网自愈演练 + 极小资金 Canary 实盘上线
