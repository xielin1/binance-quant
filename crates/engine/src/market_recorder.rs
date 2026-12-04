//! M1 实盘公开行情同步、异步 WAL 录制与离线双回放确定性校验模块。
//!
//! 职责边界：
//! - 编排 `bquant-exchange-binance`（REST 合约信息/深度快照 + `fstream` 四类公开行情流）与
//!   `bquant-market-data`（本地 L2 `OrderBook`、`AsyncWalWriter`、`replay_orderbook`）；
//! - 全程零 `f64` 价量、零静默环境回退、零热路径阻塞磁盘 I/O；
//! - 录制结束后连续执行两次独立离线回放，严格校验双回放哈希与实时盘口终态 100% 一致。

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bquant_core::{
    BookLevel, CoreError, DepthSnapshotEvent, FeedStatusEvent, FeedStatusKind, LatencyTrace,
    MarketEvent, Symbol, TimestampNs,
};
use bquant_exchange_binance::{
    ALLOWED_DEPTH_LIMITS, BinanceEndpoints, BinanceMarketStream, BinanceRestClient, ExchangeError,
    MarketStreamConfig, MarketStreamKind, ProxyConfig, ReconnectBackoffConfig, RestClientConfig,
    StreamEvent, SymbolExchangeInfo,
};
use bquant_market_data::{
    ApplyOutcome, AsyncWalWriter, BookState, MarketDataError, OrderBook, OrderBookReplaySummary,
    WalWriteStats, replay_orderbook,
};
use rust_decimal::Decimal;
use thiserror::Error;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tracing::{info, warn};

/// 默认目标交易对。
pub const DEFAULT_SYMBOL: &str = "BTCUSDT";
/// 默认录制时长（秒）。
pub const DEFAULT_DURATION_SECS: u64 = 30;
/// 默认 REST `/fapi/v1/depth` 快照深度档位。
pub const DEFAULT_DEPTH_LIMIT: u16 = 1000;
/// 建连后未收到增量时兜底触发快照拉取的默认等待时长（毫秒）。
const DEFAULT_SNAPSHOT_FALLBACK_MS: u64 = 500;
/// 快照拉取失败或重同步后的默认冷却时长（毫秒）。
const DEFAULT_SNAPSHOT_RETRY_COOLDOWN_MS: u64 = 1_000;
/// 默认 WebSocket 建连超时（秒）。
const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 10;
/// 默认 WebSocket 读超时（秒）。
const DEFAULT_READ_TIMEOUT_SECS: u64 = 15;
/// 默认 REST 单次请求总超时（秒）。
const DEFAULT_REST_REQUEST_TIMEOUT_SECS: u64 = 10;
/// 单条 `FeedStatusEvent.reason` 最大保留字节数（严格低于 WAL 编码上限）。
const MAX_FEED_STATUS_REASON_BYTES: usize = 1024;

/// 生成唯一临时 WAL 文件名所使用的进程内单调计数器。
static TEMP_WAL_SEQ: AtomicU64 = AtomicU64::new(1);

/// M1 行情录制与校验模块的显式错误类型。
#[derive(Debug, Error)]
pub enum RecorderError {
    /// CLI 参数或环境变量输入非法。
    #[error("参数错误: {0}")]
    InvalidArgument(String),

    /// 运行配置未通过前置校验。
    #[error("配置非法: {0}")]
    InvalidConfig(String),

    /// 目标 WAL 文件已存在且非空，拒绝混入历史会话帧。
    #[error("目标 WAL 文件已存在且非空，请指定新的 --wal-path 避免混入历史录制: {0}")]
    WalFileAlreadyExists(PathBuf),

    /// 交易所 REST / WebSocket 适配器错误。
    #[error("交易所通道错误: {0}")]
    Exchange(#[from] ExchangeError),

    /// 本地订单簿或 WAL 编解码/回放错误。
    #[error("行情与 WAL 处理错误: {0}")]
    MarketData(#[from] MarketDataError),

    /// 核心领域值对象构造错误。
    #[error("核心领域校验错误: {0}")]
    Core(#[from] CoreError),

    /// WebSocket 流在到达录制时长前不可恢复终止。
    #[error("行情流在录制完成前意外终止且不再重连: {reason}")]
    StreamTerminatedUnexpectedly {
        /// 终止原因详情。
        reason: String,
    },

    /// 异步 WAL 录制器出现丢帧，导致无法保证录制与回放完整性。
    #[error("WAL 录制期间发生丢帧（dropped_records={dropped_records}），校验失败")]
    WalDroppedRecords {
        /// 丢弃记录数。
        dropped_records: u64,
    },

    /// 两次独立离线回放结果出现差异。
    #[error("两次离线回放结果不一致: {detail}")]
    ReplayMismatch {
        /// 差异详情。
        detail: String,
    },

    /// 终态已同步的实时盘口与离线回放盘口状态不一致。
    #[error("实时盘口与离线回放状态不一致: {detail}")]
    LiveReplayMismatch {
        /// 差异详情。
        detail: String,
    },

    /// 文件系统 I/O 错误。
    #[error("文件 I/O 失败（{operation}）: {source}")]
    Io {
        /// 失败的操作标识。
        operation: &'static str,
        /// 底层系统 I/O 错误。
        #[source]
        source: std::io::Error,
    },
}

/// 行情录制目标环境（必须显式选择，严禁失败时静默切换环境）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarketEnvironment {
    /// Binance USDT-M 主网。
    Mainnet,
    /// Binance USDT-M Testnet。
    Testnet,
    /// 自定义 REST / WS 端点（主要用于本地回环 Mock 验证）。
    Custom {
        /// 自定义 REST 基础地址。
        rest_base_url: String,
        /// 自定义 WebSocket 基础地址。
        ws_base_url: String,
    },
}

impl MarketEnvironment {
    /// 严格解析环境标识（仅接受 `mainnet` 或 `testnet`，禁止未知值回退）。
    pub fn parse(raw: &str) -> Result<Self, RecorderError> {
        // 1. 归一化首尾空白与大小写，严格匹配已知环境名。
        match raw.trim().to_ascii_lowercase().as_str() {
            "mainnet" => Ok(Self::Mainnet),
            "testnet" => Ok(Self::Testnet),
            other => Err(RecorderError::InvalidArgument(format!(
                "不支持的 --env 值 '{other}'，仅允许 mainnet 或 testnet"
            ))),
        }
    }

    /// 返回用于报告展示的简洁环境标签。
    #[must_use]
    pub const fn as_label(&self) -> &'static str {
        // 1. 按环境变体返回固定标签。
        match self {
            Self::Mainnet => "mainnet",
            Self::Testnet => "testnet",
            Self::Custom { .. } => "custom",
        }
    }

    /// 转换为 `BinanceEndpoints` 实例（显式映射，绝不静默降级）。
    pub fn to_endpoints(&self) -> Result<BinanceEndpoints, ExchangeError> {
        // 1. 按所选环境返回对应官方预设或经过校验的自定义端点。
        match self {
            Self::Mainnet => Ok(BinanceEndpoints::mainnet()),
            Self::Testnet => Ok(BinanceEndpoints::testnet()),
            Self::Custom {
                rest_base_url,
                ws_base_url,
            } => BinanceEndpoints::custom(rest_base_url.clone(), ws_base_url.clone()),
        }
    }
}

/// 代理配置模式（支持环境自动探测、显式直连与显式代理 URL，调试输出自动脱敏）。
#[derive(Clone, PartialEq, Eq)]
pub enum ProxyMode {
    /// 自动读取大小写代理环境变量（`HTTPS_PROXY` / `https_proxy` 等）。
    Auto,
    /// 显式直连，忽略进程代理环境变量。
    Direct,
    /// 显式指定代理 URL。
    Explicit(String),
}

impl ProxyMode {
    /// 解析并校验代理模式字符串（`auto` / `direct` / 合法代理 URL）。
    pub fn parse(raw: &str) -> Result<Self, RecorderError> {
        // 1. 去除首尾空白并拦截空字符串。
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(RecorderError::InvalidArgument(
                "--proxy 不能为空，支持 auto | direct | <proxy_url>".to_owned(),
            ));
        }

        // 2. 匹配内置模式或严格校验并归一化显式代理 URL（兼容省略 `http://` 前缀）。
        match trimmed.to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "direct" => Ok(Self::Direct),
            _ => {
                let validated = ProxyConfig::explicit(trimmed).map_err(|err| {
                    RecorderError::InvalidArgument(format!("--proxy URL 非法: {err}"))
                })?;
                let normalized = validated
                    .https_proxy()
                    .map(str::to_owned)
                    .unwrap_or_else(|| trimmed.to_owned());
                Ok(Self::Explicit(normalized))
            }
        }
    }

    /// 转换为底层 `ProxyConfig`。
    pub fn to_proxy_config(&self) -> Result<ProxyConfig, ExchangeError> {
        // 1. 按代理模式装配对应 `ProxyConfig`。
        match self {
            Self::Auto => Ok(ProxyConfig::from_env()),
            Self::Direct => Ok(ProxyConfig::direct()),
            Self::Explicit(url) => ProxyConfig::explicit(url.clone()),
        }
    }

    /// 返回脱敏后的代理模式描述文本（绝不泄露代理用户名与密码）。
    #[must_use]
    pub fn display_label(&self) -> String {
        // 1. 显式 URL 需剥离可能存在的认证信息再输出。
        match self {
            Self::Auto => "auto".to_owned(),
            Self::Direct => "direct".to_owned(),
            Self::Explicit(url) => format!("explicit({})", sanitize_proxy_for_log(url)),
        }
    }
}

impl fmt::Debug for ProxyMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // 1. 统一输出脱敏标签，防止日志或错误上下文泄露代理凭据。
        f.write_str(&self.display_label())
    }
}

/// CLI 参数解析结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CliParseOutcome {
    /// 调用方请求显示帮助文本。
    Help(String),
    /// 已通过校验的录制与校验配置。
    Config(Box<MarketRecorderConfig>),
}

/// M1 实盘公开行情录制与双回放校验完整配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketRecorderConfig {
    /// 目标交易所环境。
    pub env: MarketEnvironment,
    /// 订阅与录制的永续合约交易对。
    pub symbol: Symbol,
    /// 录制总时长。
    pub duration: Duration,
    /// 二进制 WAL 输出文件路径。
    pub wal_path: PathBuf,
    /// REST `/fapi/v1/depth` 快照深度档位。
    pub depth_limit: u16,
    /// 代理模式配置。
    pub proxy: ProxyMode,
    /// 建连后若长时间未收到深度增量时的兜底快照触发等待时长。
    pub snapshot_trigger_fallback: Duration,
    /// 快照拉取失败或触发重同步后的重试冷却时长。
    pub snapshot_retry_cooldown: Duration,
    /// WebSocket 建连超时。
    pub connect_timeout: Duration,
    /// WebSocket 读超时（陈旧流判定）。
    pub read_timeout: Duration,
    /// REST 单次请求总超时。
    pub rest_request_timeout: Duration,
    /// WebSocket 断线重连退避参数。
    pub backoff: ReconnectBackoffConfig,
}

impl MarketRecorderConfig {
    /// 构造带默认超时与退避参数的录制配置。
    #[must_use]
    pub fn new(
        env: MarketEnvironment,
        symbol: Symbol,
        duration: Duration,
        wal_path: PathBuf,
    ) -> Self {
        // 1. 填充 M1 默认深度档位、自动代理及安全超时参数。
        Self {
            env,
            symbol,
            duration,
            wal_path,
            depth_limit: DEFAULT_DEPTH_LIMIT,
            proxy: ProxyMode::Auto,
            snapshot_trigger_fallback: Duration::from_millis(DEFAULT_SNAPSHOT_FALLBACK_MS),
            snapshot_retry_cooldown: Duration::from_millis(DEFAULT_SNAPSHOT_RETRY_COOLDOWN_MS),
            connect_timeout: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
            read_timeout: Duration::from_secs(DEFAULT_READ_TIMEOUT_SECS),
            rest_request_timeout: Duration::from_secs(DEFAULT_REST_REQUEST_TIMEOUT_SECS),
            backoff: ReconnectBackoffConfig::default(),
        }
    }

    /// 返回 `m1_live_wal_verify` 命令行帮助说明。
    #[must_use]
    pub fn usage_text() -> String {
        // 1. 输出与参数解析器完全对齐的参数说明与环境变量清单。
        concat!(
            "用法: cargo run -p bquant-engine --example m1_live_wal_verify -- [选项]\n",
            "\n",
            "选项（CLI 优先于环境变量；不会在环境不可达时静默回退）：\n",
            "  --env <mainnet|testnet>      目标环境（默认 mainnet；环境变量 BQUANT_ENV）\n",
            "  --symbol <SYMBOL>            永续合约交易对（默认 BTCUSDT；环境变量 BQUANT_SYMBOL）\n",
            "  --duration-secs <N>          录制时长秒数，必须 >= 1（默认 30；环境变量 BQUANT_DURATION_SECS）\n",
            "  --wal-path <PATH>            WAL 输出路径（默认临时目录唯一路径；环境变量 BQUANT_WAL_PATH）\n",
            "  --depth-limit <LIMIT>        REST 深度快照档位 [5,10,20,50,100,500,1000]（默认 1000；环境变量 BQUANT_DEPTH_LIMIT）\n",
            "  --proxy <auto|direct|URL>    代理模式（默认 auto；环境变量 BQUANT_PROXY）\n",
            "  -h, --help                   打印本帮助信息\n"
        )
        .to_owned()
    }

    /// 从当前进程命令行参数与环境变量解析配置。
    pub fn from_process_args() -> Result<CliParseOutcome, RecorderError> {
        // 1. 跳过 argv[0] 程序名并委托可测试解析入口。
        Self::from_args_and_env(std::env::args().skip(1), |key| std::env::var(key).ok())
    }

    /// 从显式参数迭代器和环境变量查询闭包解析并校验配置（便于无 `unsafe` 并发单元测试）。
    pub fn from_args_and_env<I, S, F>(
        args: I,
        env_lookup: F,
    ) -> Result<CliParseOutcome, RecorderError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
        F: Fn(&str) -> Option<String>,
    {
        // 1. 先加载环境变量默认值，再按顺序解析 CLI 参数覆盖。
        let mut env_raw = non_empty_env(&env_lookup, "BQUANT_ENV");
        let mut symbol_raw = non_empty_env(&env_lookup, "BQUANT_SYMBOL");
        let mut duration_raw = non_empty_env(&env_lookup, "BQUANT_DURATION_SECS");
        let mut wal_path_raw = non_empty_env(&env_lookup, "BQUANT_WAL_PATH");
        let mut depth_limit_raw = non_empty_env(&env_lookup, "BQUANT_DEPTH_LIMIT");
        let mut proxy_raw = non_empty_env(&env_lookup, "BQUANT_PROXY");

        let collected: Vec<String> = args
            .into_iter()
            .map(|arg| arg.as_ref().to_owned())
            .collect();
        let mut index = 0usize;

        while index < collected.len() {
            let token = collected[index].as_str();
            if token == "-h" || token == "--help" {
                return Ok(CliParseOutcome::Help(Self::usage_text()));
            }

            let (flag, inline_value) = match token.split_once('=') {
                Some((name, val)) => (name, Some(val)),
                None => (token, None),
            };

            let value = match inline_value {
                Some(val) => {
                    index += 1;
                    val.to_owned()
                }
                None => {
                    let Some(next) = collected.get(index + 1) else {
                        return Err(RecorderError::InvalidArgument(format!(
                            "参数 {flag} 缺少取值"
                        )));
                    };
                    index += 2;
                    next.clone()
                }
            };

            match flag {
                "--env" => env_raw = Some(value),
                "--symbol" => symbol_raw = Some(value),
                "--duration-secs" => duration_raw = Some(value),
                "--wal-path" => wal_path_raw = Some(value),
                "--depth-limit" => depth_limit_raw = Some(value),
                "--proxy" => proxy_raw = Some(value),
                other => {
                    return Err(RecorderError::InvalidArgument(format!(
                        "未知参数 '{other}'，请使用 --help 查看合法选项"
                    )));
                }
            }
        }

        // 2. 逐项严格解析并校验强类型配置，绝不静默使用非法值。
        let env = match env_raw {
            Some(raw) => MarketEnvironment::parse(&raw)?,
            None => MarketEnvironment::Mainnet,
        };

        let symbol = Symbol::new(symbol_raw.unwrap_or_else(|| DEFAULT_SYMBOL.to_owned()))?;

        let duration_secs = match duration_raw {
            Some(raw) => raw.trim().parse::<u64>().map_err(|_| {
                RecorderError::InvalidArgument(format!(
                    "--duration-secs 必须为正整数，实际输入: '{raw}'"
                ))
            })?,
            None => DEFAULT_DURATION_SECS,
        };
        if duration_secs < 1 {
            return Err(RecorderError::InvalidArgument(
                "--duration-secs 必须大于等于 1".to_owned(),
            ));
        }

        let depth_limit = match depth_limit_raw {
            Some(raw) => raw.trim().parse::<u16>().map_err(|_| {
                RecorderError::InvalidArgument(format!(
                    "--depth-limit 必须为合法无符号整数，实际输入: '{raw}'"
                ))
            })?,
            None => DEFAULT_DEPTH_LIMIT,
        };
        if !ALLOWED_DEPTH_LIMITS.contains(&depth_limit) {
            return Err(RecorderError::InvalidArgument(format!(
                "--depth-limit={depth_limit} 非法，仅允许 {:?}",
                ALLOWED_DEPTH_LIMITS
            )));
        }

        let proxy = match proxy_raw {
            Some(raw) => ProxyMode::parse(&raw)?,
            None => ProxyMode::Auto,
        };

        let wal_path = match wal_path_raw {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(RecorderError::InvalidArgument(
                        "--wal-path 不能为空".to_owned(),
                    ));
                }
                PathBuf::from(trimmed)
            }
            None => default_temp_wal_path(&symbol),
        };

        // 3. 构造完整配置并执行统一前置校验。
        let mut config = Self::new(env, symbol, Duration::from_secs(duration_secs), wal_path);
        config.depth_limit = depth_limit;
        config.proxy = proxy;
        config.validate()?;

        Ok(CliParseOutcome::Config(Box::new(config)))
    }

    /// 校验全部录制配置字段合法性。
    pub fn validate(&self) -> Result<(), RecorderError> {
        // 1. 校验录制时长、深度档位与输出路径。
        if self.duration.is_zero() {
            return Err(RecorderError::InvalidConfig(
                "duration 必须大于 0".to_owned(),
            ));
        }
        if !ALLOWED_DEPTH_LIMITS.contains(&self.depth_limit) {
            return Err(RecorderError::InvalidConfig(format!(
                "depth_limit={} 不在允许白名单 {:?} 内",
                self.depth_limit, ALLOWED_DEPTH_LIMITS
            )));
        }
        if self.wal_path.as_os_str().is_empty() {
            return Err(RecorderError::InvalidConfig("wal_path 不能为空".to_owned()));
        }

        // 2. 校验超时与冷却参数大于零，避免零耗时忙等或永不超时。
        if self.snapshot_trigger_fallback.is_zero() {
            return Err(RecorderError::InvalidConfig(
                "snapshot_trigger_fallback 必须大于 0".to_owned(),
            ));
        }
        if self.snapshot_retry_cooldown.is_zero() {
            return Err(RecorderError::InvalidConfig(
                "snapshot_retry_cooldown 必须大于 0".to_owned(),
            ));
        }
        if self.connect_timeout.is_zero() {
            return Err(RecorderError::InvalidConfig(
                "connect_timeout 必须大于 0".to_owned(),
            ));
        }
        if self.read_timeout.is_zero() {
            return Err(RecorderError::InvalidConfig(
                "read_timeout 必须大于 0".to_owned(),
            ));
        }
        if self.rest_request_timeout.is_zero() {
            return Err(RecorderError::InvalidConfig(
                "rest_request_timeout 必须大于 0".to_owned(),
            ));
        }

        // 3. 校验端点、代理与退避配置合法性。
        let _ = self.env.to_endpoints()?;
        let _ = self.proxy.to_proxy_config()?;
        self.backoff.validate()?;

        Ok(())
    }
}

/// 录制期间按事件类型分类统计的计数结构。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RecordedEventCounts {
    /// 写入 WAL 的全量深度快照数（`MarketEvent::DepthSnapshot`）。
    pub depth_snapshots: u64,
    /// 写入 WAL 的深度增量更新数（`MarketEvent::DepthDelta`）。
    pub depth_deltas: u64,
    /// 写入 WAL 的最优买卖一档数（`MarketEvent::BookTicker`）。
    pub book_tickers: u64,
    /// 写入 WAL 的逐笔归集成交数（`MarketEvent::AggTrade`）。
    pub agg_trades: u64,
    /// 写入 WAL 的标记价格与资金费率数（`MarketEvent::MarkPrice`）。
    pub mark_prices: u64,
    /// 写入 WAL 的行情通道状态事件数（`MarketEvent::FeedStatus`）。
    pub feed_status_events: u64,
}

impl RecordedEventCounts {
    /// 按事件变体累加对应计数器。
    pub fn record(&mut self, event: &MarketEvent) {
        // 1. 严格覆盖全部六类市场事件变体。
        match event {
            MarketEvent::DepthSnapshot(_) => {
                self.depth_snapshots = self.depth_snapshots.saturating_add(1);
            }
            MarketEvent::DepthDelta(_) => {
                self.depth_deltas = self.depth_deltas.saturating_add(1);
            }
            MarketEvent::BookTicker(_) => {
                self.book_tickers = self.book_tickers.saturating_add(1);
            }
            MarketEvent::AggTrade(_) => {
                self.agg_trades = self.agg_trades.saturating_add(1);
            }
            MarketEvent::MarkPrice(_) => {
                self.mark_prices = self.mark_prices.saturating_add(1);
            }
            MarketEvent::FeedStatus(_) => {
                self.feed_status_events = self.feed_status_events.saturating_add(1);
            }
        }
    }

    /// 返回全部六类事件合计写入总数。
    #[must_use]
    pub const fn total(&self) -> u64 {
        // 1. 防溢出累加六类市场事件计数。
        self.depth_snapshots
            .saturating_add(self.depth_deltas)
            .saturating_add(self.book_tickers)
            .saturating_add(self.agg_trades)
            .saturating_add(self.mark_prices)
            .saturating_add(self.feed_status_events)
    }
}

/// 录制结束时实时 `OrderBook` 的不可变终态快照。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveOrderBookSnapshot {
    /// 实时盘口最终同步状态。
    pub state: BookState,
    /// 实时盘口末更新号。
    pub last_update_id: Option<u64>,
    /// 买盘有效档位数。
    pub bid_depth: usize,
    /// 卖盘有效档位数。
    pub ask_depth: usize,
    /// 最优买一档。
    pub best_bid: Option<BookLevel>,
    /// 最优卖一档。
    pub best_ask: Option<BookLevel>,
    /// 定点中间价。
    pub mid_price: Option<Decimal>,
    /// 定点买卖价差。
    pub spread: Option<Decimal>,
    /// 累计重同步次数。
    pub resync_count: u64,
    /// 缓冲满淘汰最旧增量次数。
    pub dropped_buffered_deltas: u64,
    /// 实时盘口确定性 SHA-256 哈希字节。
    pub state_hash: [u8; 32],
    /// 实时盘口确定性 SHA-256 小写十六进制字符串。
    pub state_hash_hex: String,
}

impl LiveOrderBookSnapshot {
    /// 从实时 `OrderBook` 提取终态快照。
    #[must_use]
    pub fn from_book(book: &OrderBook) -> Self {
        // 1. 一次性采集状态、深度、最优档位、定点价差与确定性哈希。
        Self {
            state: book.state().clone(),
            last_update_id: book.last_update_id(),
            bid_depth: book.bid_depth(),
            ask_depth: book.ask_depth(),
            best_bid: book.best_bid(),
            best_ask: book.best_ask(),
            mid_price: book.mid_price(),
            spread: book.spread(),
            resync_count: book.resync_count(),
            dropped_buffered_deltas: book.dropped_buffered_deltas(),
            state_hash: book.state_hash(),
            state_hash_hex: book.state_hash_hex(),
        }
    }
}

/// 两次独立离线回放与可选实时盘口终态一致性校验结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DualReplayVerification {
    /// 第一次离线回放摘要。
    pub first: OrderBookReplaySummary,
    /// 第二次离线回放摘要。
    pub second: OrderBookReplaySummary,
    /// 两次离线回放是否 100% 一致。
    pub replays_match: bool,
    /// 实时盘口终态为 `Synced` 时与离线回放的核对结果（非 `Synced` 时为 `None`）。
    pub live_matched_replay: Option<bool>,
}

/// M1 实盘公开行情录制与双回放验收结构化报告。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketRecordingReport {
    /// 环境标签（`mainnet` / `testnet` / `custom`）。
    pub env_label: &'static str,
    /// 实际使用的 REST 基础地址。
    pub rest_base_url: String,
    /// 实际使用的 WebSocket 基础地址。
    pub ws_base_url: String,
    /// 脱敏后的代理模式标签。
    pub proxy_label: String,
    /// 启动时校验通过的永续合约规则。
    pub symbol_info: SymbolExchangeInfo,
    /// 启动拉取 `exchangeInfo` 后观测到的 `X-MBX-USED-WEIGHT-1M`。
    pub startup_used_weight_1m: u32,
    /// 录制结束时最新观测到的 `X-MBX-USED-WEIGHT-1M`。
    pub final_used_weight_1m: u32,
    /// 配置的录制时长。
    pub configured_duration: Duration,
    /// 实际录制持续时长。
    pub elapsed: Duration,
    /// WAL 文件路径。
    pub wal_path: PathBuf,
    /// 落盘后的 WAL 文件大小（字节）。
    pub wal_file_size_bytes: u64,
    /// WAL 写入器统计快照。
    pub wal_stats: WalWriteStats,
    /// 按类型统计的已录制市场事件数。
    pub event_counts: RecordedEventCounts,
    /// WebSocket 建连/重连成功总次数。
    pub connect_count: u64,
    /// WebSocket 断开/陈旧超时总次数。
    pub disconnect_count: u64,
    /// REST 深度快照拉取尝试次数。
    pub snapshot_fetch_attempts: u64,
    /// REST 深度快照拉取失败次数。
    pub snapshot_fetch_failures: u64,
    /// 单条报文解析失败被跳过的次数。
    pub parse_error_count: u64,
    /// 实时循环中触发重同步（`ResyncRequired` + `Disconnected`）总次数。
    pub live_resync_triggers: u64,
    /// 实时 `OrderBook` 终态快照。
    pub live_book: LiveOrderBookSnapshot,
    /// 两次离线回放与实时盘口一致性核验结果。
    pub replay: DualReplayVerification,
}

impl MarketRecordingReport {
    /// 渲染清晰可读的结构化验收报告文本。
    #[must_use]
    pub fn format_report(&self) -> String {
        // 1. 准备买卖一档、中间价与实时盘口核对结论的展示文本。
        let best_bid = format_optional_level(self.replay.first.final_best_bid);
        let best_ask = format_optional_level(self.replay.first.final_best_ask);
        let mid_price = self
            .live_book
            .mid_price
            .map_or_else(|| "N/A".to_owned(), |val| val.to_string());
        let spread = self
            .live_book
            .spread
            .map_or_else(|| "N/A".to_owned(), |val| val.to_string());
        let live_match_label = match self.replay.live_matched_replay {
            Some(true) => "MATCHED (live Synced == offline replay)",
            Some(false) => "MISMATCH",
            None => "SKIPPED (live book not Synced at shutdown)",
        };

        // 2. 按验收项分节输出，确保人工与自动化脚本均可直接核验。
        format!(
            concat!(
                "==================== M1 行情录制与双回放验收报告 ====================\n",
                "[环境与端点]\n",
                "  env                : {}\n",
                "  rest_base_url      : {}\n",
                "  ws_base_url        : {}\n",
                "  proxy              : {}\n",
                "  symbol             : {} (status={}, contract_type={})\n",
                "  filters            : price_tick={}, qty_step={}, min_qty={}, min_notional={}\n",
                "  used_weight_1m     : startup={}, final={}\n",
                "[录制统计]\n",
                "  configured_duration: {:?}\n",
                "  actual_elapsed     : {:?}\n",
                "  ws_connections     : connected={}, disconnected={}, parse_errors={}\n",
                "  snapshot_fetches   : attempts={}, failures={}\n",
                "  events_recorded    : total={} (depth_snapshot={}, depth_delta={}, book_ticker={}, agg_trade={}, mark_price={}, feed_status={})\n",
                "  wal_file           : {}\n",
                "  wal_stats          : size_bytes={}, written_records={}, written_bytes={}, dropped_records={}, last_seq={}\n",
                "[盘口终态与重同步]\n",
                "  live_state         : {:?} (resync_count={}, live_resync_triggers={}, dropped_buffered_deltas={})\n",
                "  replay_state       : {:?} (resync_required_count={}, feed_status_events={}, final_update_id={:?})\n",
                "  depth              : bid_depth={}, ask_depth={}\n",
                "  top_of_book        : best_bid={}, best_ask={}, mid={}, spread={}\n",
                "[确定性哈希核验]\n",
                "  live_book_hash     : {}\n",
                "  replay_1_hash      : {}\n",
                "  replay_2_hash      : {}\n",
                "  dual_replay_check  : {}\n",
                "  live_vs_replay     : {}\n",
                "====================================================================="
            ),
            self.env_label,
            self.rest_base_url,
            self.ws_base_url,
            self.proxy_label,
            self.symbol_info.symbol,
            self.symbol_info.status,
            self.symbol_info.contract_type,
            self.symbol_info.price_tick,
            self.symbol_info.qty_step,
            self.symbol_info.min_qty,
            self.symbol_info.min_notional,
            self.startup_used_weight_1m,
            self.final_used_weight_1m,
            self.configured_duration,
            self.elapsed,
            self.connect_count,
            self.disconnect_count,
            self.parse_error_count,
            self.snapshot_fetch_attempts,
            self.snapshot_fetch_failures,
            self.event_counts.total(),
            self.event_counts.depth_snapshots,
            self.event_counts.depth_deltas,
            self.event_counts.book_tickers,
            self.event_counts.agg_trades,
            self.event_counts.mark_prices,
            self.event_counts.feed_status_events,
            self.wal_path.display(),
            self.wal_file_size_bytes,
            self.wal_stats.written_records,
            self.wal_stats.written_bytes,
            self.wal_stats.dropped_records,
            self.wal_stats.last_seq,
            self.live_book.state,
            self.live_book.resync_count,
            self.live_resync_triggers,
            self.live_book.dropped_buffered_deltas,
            self.replay.first.final_state,
            self.replay.first.resync_required_count,
            self.replay.first.feed_status_events,
            self.replay.first.final_last_update_id,
            self.replay.first.final_bid_depth,
            self.replay.first.final_ask_depth,
            best_bid,
            best_ask,
            mid_price,
            spread,
            self.live_book.state_hash_hex,
            self.replay.first.final_book_hash_hex,
            self.replay.second.final_book_hash_hex,
            if self.replay.replays_match {
                "PASS (100% identical)"
            } else {
                "FAIL"
            },
            live_match_label,
        )
    }
}

/// 连续执行两次独立离线 WAL 回放，严格断言双回放 100% 一致，并在实时盘口为 `Synced` 时交叉校验哈希与终态。
pub fn verify_dual_replay(
    wal_path: &Path,
    symbol: &Symbol,
    live_book: Option<&OrderBook>,
) -> Result<DualReplayVerification, RecorderError> {
    // 1. 连续执行两次完全独立的磁盘 WAL 离线回放。
    let first = replay_orderbook(wal_path, symbol)?;
    let second = replay_orderbook(wal_path, symbol)?;

    // 2. 严格核对两次回放的哈希、更新号、深度、最优档位、通道状态与全部事件统计 100% 一致。
    if first != second {
        return Err(RecorderError::ReplayMismatch {
            detail: format!(
                "hash1={} vs hash2={}, update_id1={:?} vs update_id2={:?}, depth1=({},{}) vs depth2=({},{}), feed_status1={} vs feed_status2={}",
                first.final_book_hash_hex,
                second.final_book_hash_hex,
                first.final_last_update_id,
                second.final_last_update_id,
                first.final_bid_depth,
                first.final_ask_depth,
                second.final_bid_depth,
                second.final_ask_depth,
                first.feed_status_events,
                second.feed_status_events,
            ),
        });
    }

    // 3. 若提供了实时 OrderBook，先校验其不变量；终态为 Synced 时强制要求与离线回放 100% 吻合。
    let live_matched_replay = match live_book {
        Some(live) => {
            live.validate_invariants()?;
            if live.is_synced() {
                let live_hash = live.state_hash();
                let live_hash_hex = live.state_hash_hex();
                let matches = first.final_state == BookState::Synced
                    && first.final_book_hash == live_hash
                    && first.final_book_hash_hex == live_hash_hex
                    && first.final_last_update_id == live.last_update_id()
                    && first.final_bid_depth == live.bid_depth()
                    && first.final_ask_depth == live.ask_depth()
                    && first.final_best_bid == live.best_bid()
                    && first.final_best_ask == live.best_ask();

                if !matches {
                    return Err(RecorderError::LiveReplayMismatch {
                        detail: format!(
                            "live(state={:?}, hash={}, update_id={:?}, depth=({},{})) != replay(state={:?}, hash={}, update_id={:?}, depth=({},{}))",
                            live.state(),
                            live_hash_hex,
                            live.last_update_id(),
                            live.bid_depth(),
                            live.ask_depth(),
                            first.final_state,
                            first.final_book_hash_hex,
                            first.final_last_update_id,
                            first.final_bid_depth,
                            first.final_ask_depth,
                        ),
                    });
                }
                Some(true)
            } else {
                None
            }
        }
        None => None,
    };

    Ok(DualReplayVerification {
        first,
        second,
        replays_match: true,
        live_matched_replay,
    })
}

/// 快照调度器状态（保证单在途快照请求、断连中止旧快照与重同步冷却限流）。
#[derive(Debug)]
struct SnapshotScheduler {
    /// WebSocket 当前是否已连通。
    ws_connected: bool,
    /// 当前未同步阶段已缓冲的深度增量计数。
    deltas_since_unsynced: u32,
    /// 触发下一次 REST 快照前期望至少收到的深度增量数（初始为 1，断连重连后为 2）。
    required_deltas_before_snapshot: u32,
    /// 建连或重同步后兜底触发快照拉取的最晚时刻（防止低频盘口干等）。
    fallback_trigger_at: Option<Instant>,
    /// 重试冷却截止时刻（防止快照异常或连续重同步打爆 REST 权重）。
    cooldown_until: Option<Instant>,
    /// 当前唯一的在途 REST 快照任务句柄。
    in_flight: Option<JoinHandle<Result<DepthSnapshotEvent, ExchangeError>>>,
}

impl SnapshotScheduler {
    /// 创建初始调度器状态。
    fn new() -> Self {
        // 1. 初始状态等待 WS 建连并缓冲首条增量后触发快照。
        Self {
            ws_connected: false,
            deltas_since_unsynced: 0,
            required_deltas_before_snapshot: 1,
            fallback_trigger_at: None,
            cooldown_until: None,
            in_flight: None,
        }
    }

    /// 处理 WS 建连/重连成功事件。
    fn on_connected(&mut self, book_synced: bool, now: Instant, fallback_delay: Duration) {
        // 1. 标记通道连通；若盘口尚未同步，开启兜底快照计时器。
        self.ws_connected = true;
        if !book_synced {
            self.deltas_since_unsynced = 0;
            self.fallback_trigger_at = Some(now + fallback_delay);
        }
    }

    /// 处理 WS 断连事件：取消在途旧快照，等待重连并缓冲首条增量后重新拉取快照桥接。
    fn on_disconnected(&mut self) {
        // 1. 中止在途旧快照任务，避免断连前的陈旧快照污染新连接盘口；
        //    因 `FeedStatus(Disconnected)` 已写入 WAL 并同步驱动实时与回放状态机置脏，重连后等待 1 条增量即可触发快照。
        self.ws_connected = false;
        self.deltas_since_unsynced = 0;
        self.required_deltas_before_snapshot = 1;
        self.fallback_trigger_at = None;
        self.abort_in_flight();
    }

    /// 处理单条深度增量被缓冲事件。
    fn on_buffered_delta(&mut self) {
        // 1. 累加未同步阶段已缓冲增量条数。
        self.deltas_since_unsynced = self.deltas_since_unsynced.saturating_add(1);
    }

    /// 处理 `ApplyOutcome::ResyncRequired`（序列缺口或桥接缺口）。
    fn on_resync_required(
        &mut self,
        now: Instant,
        fallback_delay: Duration,
        cooldown: Option<Duration>,
    ) {
        // 1. 序列缺口后下一条增量即会在实时与回放两端同时被缓冲，因此仅需等待 1 条增量。
        self.deltas_since_unsynced = 0;
        self.required_deltas_before_snapshot = 1;
        self.fallback_trigger_at = Some(now + fallback_delay);
        if let Some(delay) = cooldown {
            self.cooldown_until = Some(now + delay);
        }
    }

    /// 处理快照成功应用且盘口处于同步状态。
    fn on_snapshot_synced(&mut self) {
        // 1. 清除兜底计时与冷却时间。
        self.deltas_since_unsynced = 0;
        self.fallback_trigger_at = None;
        self.cooldown_until = None;
    }

    /// 处理快照拉取失败，进入冷却后再试。
    fn on_snapshot_failed(&mut self, now: Instant, cooldown: Duration) {
        // 1. 记录冷却截止时间并保留兜底唤醒时刻。
        let retry_at = now + cooldown;
        self.cooldown_until = Some(retry_at);
        self.fallback_trigger_at = Some(retry_at);
    }

    /// 判断当前时刻是否应当立即发起一次新的 REST 快照拉取。
    fn should_trigger_snapshot(&self, book_synced: bool, now: Instant) -> bool {
        // 1. 仅当 WS 在线、盘口未同步、无在途快照请求且已过冷却期时允许触发。
        if !self.ws_connected || book_synced || self.in_flight.is_some() {
            return false;
        }
        if self.cooldown_until.is_some_and(|until| now < until) {
            return false;
        }

        // 2. 缓冲增量数达到阈值，或已到达兜底等待时刻即刻触发。
        self.deltas_since_unsynced >= self.required_deltas_before_snapshot
            || self.fallback_trigger_at.is_some_and(|at| now >= at)
    }

    /// 计算下一次快照定时器应当唤醒的时刻（用于 `tokio::select!` 零忙等等待）。
    fn next_wake_at(&self, book_synced: bool) -> Option<Instant> {
        // 1. 若不满足等待快照条件，则无需设置定时器。
        if !self.ws_connected || book_synced || self.in_flight.is_some() {
            return None;
        }

        // 2. 若已收够增量仅在等冷却，则按冷却截止唤醒；否则取兜底时刻与冷却时刻的较晚者。
        if self.deltas_since_unsynced >= self.required_deltas_before_snapshot {
            self.cooldown_until
        } else {
            match (self.fallback_trigger_at, self.cooldown_until) {
                (Some(fallback), Some(cooldown)) => Some(fallback.max(cooldown)),
                (Some(fallback), None) => Some(fallback),
                (None, Some(cooldown)) => Some(cooldown),
                (None, None) => None,
            }
        }
    }

    /// 中止并清理在途快照任务。
    fn abort_in_flight(&mut self) {
        // 1. 存在在途任务时显式中止并释放句柄。
        if let Some(handle) = self.in_flight.take() {
            handle.abort();
        }
    }
}

/// 执行完整的 M1 实盘/Testnet/Mock 行情录制、实时 `U/u/pu` 盘口同步与双次离线回放校验。
pub async fn record_and_verify(
    config: &MarketRecorderConfig,
) -> Result<MarketRecordingReport, RecorderError> {
    // 1. 校验配置并确保目标 WAL 文件不存在非空历史数据（严格防止跨会话数据混入）。
    config.validate()?;
    ensure_wal_path_is_fresh(&config.wal_path)?;

    let endpoints = config.env.to_endpoints()?;
    let proxy = config.proxy.to_proxy_config()?;
    let proxy_label = config.proxy.display_label();

    // 2. 构造 REST 客户端并在启动阶段拉取校验目标永续合约规格与当前限流权重。
    let rest_config = RestClientConfig::new(endpoints.clone())
        .with_proxy(proxy.clone())
        .with_connect_timeout(config.connect_timeout)
        .with_request_timeout(config.rest_request_timeout);
    let rest_client = Arc::new(BinanceRestClient::new(rest_config)?);

    let symbol_info = rest_client.fetch_symbol_info(&config.symbol).await?;
    let startup_used_weight_1m = rest_client.last_used_weight_1m();
    info!(
        env = config.env.as_label(),
        symbol = %symbol_info.symbol,
        status = %symbol_info.status,
        price_tick = %symbol_info.price_tick,
        qty_step = %symbol_info.qty_step,
        min_qty = %symbol_info.min_qty,
        min_notional = %symbol_info.min_notional,
        used_weight_1m = startup_used_weight_1m,
        "启动合约规则校验通过"
    );

    // 3. 启动订阅全部 4 类微结构流的 WebSocket 任务，并打开异步只追加 WAL 录制器与实时 OrderBook。
    let stream_config = MarketStreamConfig::new(vec![config.symbol.clone()])
        .with_endpoints(endpoints.clone())
        .with_proxy(proxy)
        .with_streams(MarketStreamKind::default_all())
        .with_connect_timeout(config.connect_timeout)
        .with_read_timeout(config.read_timeout)
        .with_backoff(config.backoff);
    let market_stream = BinanceMarketStream::new(stream_config)?;

    let wal = AsyncWalWriter::open(&config.wal_path).await?;
    let mut book = OrderBook::new(config.symbol.clone());
    let mut stream_handle = market_stream.spawn();

    // 4. 进入统一单任务事件循环：消费 WS 帧、并发拉取快照、双写 WAL 与实时盘口并响应断连/断序重同步。
    let started_at = Instant::now();
    let deadline = started_at + config.duration;

    let mut scheduler = SnapshotScheduler::new();
    let mut event_counts = RecordedEventCounts::default();
    let mut connect_count: u64 = 0;
    let mut disconnect_count: u64 = 0;
    let mut snapshot_fetch_attempts: u64 = 0;
    let mut snapshot_fetch_failures: u64 = 0;
    let mut parse_error_count: u64 = 0;
    let mut live_resync_triggers: u64 = 0;
    let mut fatal_error: Option<RecorderError> = None;

    loop {
        let now = Instant::now();
        if now >= deadline {
            break;
        }

        // 4.1 满足触发条件时异步拉取 REST 深度快照，绝不阻塞 WS 实时帧消费。
        if scheduler.should_trigger_snapshot(book.is_synced(), now) {
            snapshot_fetch_attempts = snapshot_fetch_attempts.saturating_add(1);
            scheduler.fallback_trigger_at = None;
            let client = Arc::clone(&rest_client);
            let symbol = config.symbol.clone();
            let depth_limit = config.depth_limit;
            scheduler.in_flight = Some(tokio::spawn(async move {
                client.fetch_depth_snapshot(&symbol, depth_limit).await
            }));
        }

        let next_wake = scheduler.next_wake_at(book.is_synced());

        // 4.2 多路复用等待录制截止时间、WS 行情流事件、在途快照结果或快照定时唤醒。
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => {
                break;
            }
            snapshot_res = poll_optional_snapshot(&mut scheduler.in_flight) => {
                match snapshot_res {
                    Ok(Ok(snapshot)) => {
                        let event = MarketEvent::DepthSnapshot(snapshot);
                        event_counts.record(&event);
                        // 注：M1 录制器使用 `wal.append().await` 保证无丢帧，M4 低延迟热路径切换为非阻塞 `try_append()`。
                        if let Err(err) = wal.append(event.clone()).await {
                            fatal_error = Some(err.into());
                            break;
                        }
                        match book.apply_market_event(&event) {
                            Ok(ApplyOutcome::ResyncRequired { reason }) => {
                                live_resync_triggers = live_resync_triggers.saturating_add(1);
                                warn!(reason = ?reason, "快照应用或缓冲桥接检测到缺口/交叉盘口，将冷却后重拉快照");
                                scheduler.on_resync_required(
                                    Instant::now(),
                                    config.snapshot_trigger_fallback,
                                    Some(config.snapshot_retry_cooldown),
                                );
                            }
                            Ok(_) => {
                                scheduler.on_snapshot_synced();
                                info!(
                                    last_update_id = ?book.last_update_id(),
                                    bid_depth = book.bid_depth(),
                                    ask_depth = book.ask_depth(),
                                    "REST 深度快照已写入 WAL 并完成实时盘口同步"
                                );
                            }
                            Err(err) => {
                                fatal_error = Some(err.into());
                                break;
                            }
                        }
                    }
                    Ok(Err(err)) => {
                        snapshot_fetch_failures = snapshot_fetch_failures.saturating_add(1);
                        warn!(error = %err, "拉取 REST 深度快照失败，冷却后自动重试");
                        scheduler.on_snapshot_failed(Instant::now(), config.snapshot_retry_cooldown);
                    }
                    Err(join_err) => {
                        snapshot_fetch_failures = snapshot_fetch_failures.saturating_add(1);
                        warn!(error = %join_err, "REST 快照后台任务异常中止，冷却后自动重试");
                        scheduler.on_snapshot_failed(Instant::now(), config.snapshot_retry_cooldown);
                    }
                }
            }
            maybe_stream_event = stream_handle.next_event() => {
                let Some(stream_event) = maybe_stream_event else {
                    fatal_error = Some(RecorderError::StreamTerminatedUnexpectedly {
                        reason: "行情流接收通道提前关闭".to_owned(),
                    });
                    break;
                };

                match stream_event {
                    StreamEvent::Connected { attempt, url } => {
                        connect_count = connect_count.saturating_add(1);
                        info!(attempt, url = %url, "WebSocket 行情流已连接");
                        // 1. 构造 FeedStatus(Connected) 事件，先落 WAL 再过实时盘口（所有状态机输入 100% 过 WAL）。
                        let status_event = MarketEvent::FeedStatus(FeedStatusEvent {
                            symbol: config.symbol.clone(),
                            status: FeedStatusKind::Connected,
                            reason: format!("attempt={attempt}"),
                            trace: local_status_trace(),
                        });
                        event_counts.record(&status_event);
                        if let Err(err) = wal.append(status_event.clone()).await {
                            fatal_error = Some(err.into());
                            break;
                        }
                        if let Err(err) = book.apply_market_event(&status_event) {
                            fatal_error = Some(err.into());
                            break;
                        }
                        // 2. 更新快照调度状态，未同步时开启兜底快照计时器。
                        scheduler.on_connected(
                            book.is_synced(),
                            Instant::now(),
                            config.snapshot_trigger_fallback,
                        );
                    }
                    StreamEvent::Market(event) => {
                        event_counts.record(&event);
                        // 注：M1 录制器使用 `wal.append().await` 保证无丢帧，M4 低延迟热路径切换为非阻塞 `try_append()`。
                        if let Err(err) = wal.append(event.clone()).await {
                            fatal_error = Some(err.into());
                            break;
                        }
                        match book.apply_market_event(&event) {
                            Ok(ApplyOutcome::Buffered { .. }) => {
                                scheduler.on_buffered_delta();
                            }
                            Ok(ApplyOutcome::ResyncRequired { reason }) => {
                                live_resync_triggers = live_resync_triggers.saturating_add(1);
                                warn!(reason = ?reason, "实时盘口触发重同步（断序/交叉盘口），已置脏并调度快照恢复");
                                scheduler.on_resync_required(
                                    Instant::now(),
                                    config.snapshot_trigger_fallback,
                                    None,
                                );
                            }
                            Ok(
                                ApplyOutcome::Applied
                                | ApplyOutcome::IgnoredStale
                                | ApplyOutcome::IgnoredNonDepth,
                            ) => {}
                            Err(err) => {
                                fatal_error = Some(err.into());
                                break;
                            }
                        }
                    }
                    StreamEvent::Disconnected {
                        reason,
                        will_reconnect,
                    } => {
                        disconnect_count = disconnect_count.saturating_add(1);
                        warn!(
                            reason = %reason,
                            will_reconnect,
                            "WebSocket 行情流断开，通过 WAL 写入 FeedStatus(Disconnected) 并驱动盘口置脏"
                        );
                        // 1. 构造 FeedStatus(Disconnected) 事件，先落 WAL 再驱动实时盘口，彻底消除绕过 WAL 的旁路状态变更。
                        let status_event = MarketEvent::FeedStatus(FeedStatusEvent {
                            symbol: config.symbol.clone(),
                            status: FeedStatusKind::Disconnected,
                            reason: truncate_status_reason(&reason),
                            trace: local_status_trace(),
                        });
                        event_counts.record(&status_event);
                        if let Err(err) = wal.append(status_event.clone()).await {
                            fatal_error = Some(err.into());
                            break;
                        }
                        match book.apply_market_event(&status_event) {
                            Ok(ApplyOutcome::ResyncRequired { .. }) => {
                                live_resync_triggers = live_resync_triggers.saturating_add(1);
                            }
                            Ok(_) => {}
                            Err(err) => {
                                fatal_error = Some(err.into());
                                break;
                            }
                        }
                        // 2. 中止在途旧快照任务，等待重连后自动重拉快照桥接。
                        scheduler.on_disconnected();

                        if !will_reconnect {
                            fatal_error = Some(RecorderError::StreamTerminatedUnexpectedly { reason });
                            break;
                        }
                    }
                    StreamEvent::ParseError { reason } => {
                        parse_error_count = parse_error_count.saturating_add(1);
                        warn!(reason = %reason, "收到异常行情报文并被解析器拒收");
                    }
                }
            }
            _ = sleep_until_optional(next_wake) => {
                // 定时唤醒后回到循环顶部重新评估快照拉取条件。
            }
        }
    }

    let elapsed = started_at.elapsed();

    // 5. 优雅清理在途快照、关闭 WebSocket 任务并排空落盘 WAL（即便录制作业中发生错误亦确保资源安全释放）。
    scheduler.abort_in_flight();
    let ws_shutdown_result = stream_handle.shutdown().await;
    let wal_close_result = wal.close().await;

    if let Some(err) = fatal_error {
        return Err(err);
    }
    ws_shutdown_result?;
    let wal_stats = wal_close_result?;

    // 6. 校验 WAL 无丢帧，采集文件大小与实时盘口终态快照。
    if wal_stats.dropped_records > 0 {
        return Err(RecorderError::WalDroppedRecords {
            dropped_records: wal_stats.dropped_records,
        });
    }

    let wal_file_size_bytes = std::fs::metadata(&config.wal_path)
        .map_err(|source| RecorderError::Io {
            operation: "stat_recorded_wal",
            source,
        })?
        .len();

    book.validate_invariants()?;
    let live_book = LiveOrderBookSnapshot::from_book(&book);

    // 7. 连续执行两次独立离线回放并严格断言双回放与实时盘口终态一致。
    let replay = verify_dual_replay(&config.wal_path, &config.symbol, Some(&book))?;

    Ok(MarketRecordingReport {
        env_label: config.env.as_label(),
        rest_base_url: endpoints.rest_base_url().to_owned(),
        ws_base_url: endpoints.ws_base_url().to_owned(),
        proxy_label,
        symbol_info,
        startup_used_weight_1m,
        final_used_weight_1m: rest_client.last_used_weight_1m(),
        configured_duration: config.duration,
        elapsed,
        wal_path: config.wal_path.clone(),
        wal_file_size_bytes,
        wal_stats,
        event_counts,
        connect_count,
        disconnect_count,
        snapshot_fetch_attempts,
        snapshot_fetch_failures,
        parse_error_count,
        live_resync_triggers,
        live_book,
        replay,
    })
}

/// 检查目标 WAL 路径不存在已有非空文件（允许不存在或由 `mktemp` 创建的 0 字节空文件）。
fn ensure_wal_path_is_fresh(path: &Path) -> Result<(), RecorderError> {
    // 1. 若文件已存在且大小大于 0 字节，直接拒收以防跨会话记录混合。
    match std::fs::metadata(path) {
        Ok(meta) if meta.len() > 0 => Err(RecorderError::WalFileAlreadyExists(path.to_path_buf())),
        Ok(_) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(RecorderError::Io {
            operation: "check_wal_path",
            source,
        }),
    }
}

/// Cancel-safe 轮询可选在途快照任务句柄（完成后清空槽位，无任务时保持 `pending`）。
async fn poll_optional_snapshot(
    slot: &mut Option<JoinHandle<Result<DepthSnapshotEvent, ExchangeError>>>,
) -> Result<Result<DepthSnapshotEvent, ExchangeError>, tokio::task::JoinError> {
    // 1. `JoinHandle` 自身具备 cancel-safety，仅在真正完成时清空槽位。
    match slot.as_mut() {
        Some(handle) => {
            let result = handle.await;
            *slot = None;
            result
        }
        None => std::future::pending().await,
    }
}

/// 可选时刻唤醒辅助函数（`None` 时保持 `pending`，避免零开销空转）。
async fn sleep_until_optional(target: Option<Instant>) {
    // 1. 存在唤醒时刻时等待至该时刻，否则挂起交出调度权。
    match target {
        Some(instant) => tokio::time::sleep_until(instant).await,
        None => std::future::pending().await,
    }
}

/// 读取非空环境变量值（忽略纯空白字符串）。
fn non_empty_env<F>(lookup: &F, key: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    // 1. 查询环境变量并过滤空串。
    lookup(key).and_then(|val| {
        let trimmed = val.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_owned())
        }
    })
}

/// 生成唯一的默认临时 WAL 文件路径（调用方验收后自行清理）。
fn default_temp_wal_path(symbol: &Symbol) -> PathBuf {
    // 1. 组合交易对、进程号、时间戳毫秒与进程内自增序号，确保并发调用不冲突。
    let epoch_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0);
    let pid = std::process::id();
    let seq = TEMP_WAL_SEQ.fetch_add(1, Ordering::Relaxed);
    let sym_lower = symbol.as_str().to_ascii_lowercase();
    std::env::temp_dir().join(format!("bquant-m1-{sym_lower}-{pid}-{epoch_ms}-{seq}.wal"))
}

/// 剥离代理 URL（含省略协议前缀与密码包含 `@` 的场景）中的 `userinfo@` 凭据段用于安全日志输出。
fn sanitize_proxy_for_log(raw: &str) -> String {
    // 1. 分离可选协议前缀（如 `http://`、`socks5h://`），兼容无 `://` 的 `userinfo@host:port`。
    let trimmed = raw.trim();
    let (scheme_prefix, after_scheme) = match trimmed.split_once("://") {
        Some((scheme, rest)) => (Some(scheme), rest),
        None => (None, trimmed),
    };

    // 2. 仅在 authority 段（首个 `/`、`?`、`#` 之前）内使用 `rsplit_once('@')` 剥离全部凭据，
    //    既可完整覆盖密码本身包含 `@` 的场景，又不误伤路径或查询串。
    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let (authority, suffix) = after_scheme.split_at(authority_end);

    if let Some((_, host_port)) = authority.rsplit_once('@') {
        return match scheme_prefix {
            Some(scheme) => format!("{scheme}://***@{host_port}{suffix}"),
            None => format!("***@{host_port}{suffix}"),
        };
    }

    trimmed.to_owned()
}

/// 格式化可选盘口档位展示字符串。
fn format_optional_level(level: Option<BookLevel>) -> String {
    // 1. 有档位时输出 `price x qty`，无档位时输出 `NONE`。
    match level {
        Some(book_level) => format!("{} x {}", book_level.price.as_decimal(), book_level.qty),
        None => "NONE".to_owned(),
    }
}

/// 构造本地通道状态事件的延迟打点（对齐当前 UTC 纳秒时间戳）。
fn local_status_trace() -> LatencyTrace {
    // 1. 安全采集系统时钟纳秒值并填充状态事件打点。
    let now_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_nanos()).ok())
        .unwrap_or(0);
    let ts = TimestampNs(now_ns);
    LatencyTrace {
        exchange_ts: ts,
        recv_ts: ts,
        parse_done_ts: Some(ts),
        ..LatencyTrace::default()
    }
}

/// 按 UTF-8 字符边界截断通道状态原因文本，确保不超过 WAL 编码上限。
fn truncate_status_reason(raw: &str) -> String {
    // 1. 未超限时原样保留；超限时向前回退到合法 UTF-8 字符边界。
    if raw.len() <= MAX_FEED_STATUS_REASON_BYTES {
        return raw.to_owned();
    }
    let mut end = MAX_FEED_STATUS_REASON_BYTES;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    raw[..end].to_owned()
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;

    use bquant_core::{
        AggTradeEvent, BookTickerEvent, DepthDeltaEvent, LatencyTrace, MarkPriceEvent, Price,
        Quantity, Side, TimestampNs,
    };
    use futures_util::SinkExt;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::Notify;
    use tokio_tungstenite::accept_async;
    use tokio_tungstenite::tungstenite::Message;

    use super::*;

    fn test_wal_path(tag: &str) -> PathBuf {
        // 1. 为每个单元测试生成独立的临时 WAL 路径，避免并发互相干扰。
        let seq = TEMP_WAL_SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "bquant-engine-test-{tag}-{}-{seq}.wal",
            std::process::id()
        ))
    }

    fn make_level(price: i64, qty: i64) -> BookLevel {
        // 1. 使用定点十进制构造测试档位，零 f64。
        BookLevel {
            price: Price::new(Decimal::new(price, 1)).unwrap(),
            qty: Decimal::new(qty, 2),
        }
    }

    fn make_trace(ts: i64) -> LatencyTrace {
        // 1. 构造确定性纳秒延迟打点。
        LatencyTrace {
            exchange_ts: TimestampNs(ts),
            recv_ts: TimestampNs(ts + 100),
            parse_done_ts: Some(TimestampNs(ts + 150)),
            ..LatencyTrace::default()
        }
    }

    #[test]
    fn cli_parser_applies_defaults_env_and_cli_override_strictly() {
        // 1. 空参数与空环境变量应严格落到 mainnet / BTCUSDT / 30s / 1000 / auto 默认值。
        let outcome = MarketRecorderConfig::from_args_and_env(Vec::<&str>::new(), |_| None)
            .expect("默认参数解析应成功");
        let cfg = match outcome {
            CliParseOutcome::Config(cfg) => Some(cfg),
            CliParseOutcome::Help(_) => None,
        }
        .expect("预期返回 Config");
        assert_eq!(cfg.env, MarketEnvironment::Mainnet);
        assert_eq!(cfg.symbol, Symbol::new("BTCUSDT").unwrap());
        assert_eq!(cfg.duration, Duration::from_secs(30));
        assert_eq!(cfg.depth_limit, 1000);
        assert_eq!(cfg.proxy, ProxyMode::Auto);

        // 2. 校验 CLI 参数优先覆盖环境变量，同时支持 `--flag=val` 与 `--flag val`。
        let env_map: HashMap<&str, &str> = HashMap::from([
            ("BQUANT_ENV", "mainnet"),
            ("BQUANT_SYMBOL", "ETHUSDT"),
            ("BQUANT_DURATION_SECS", "45"),
            ("BQUANT_DEPTH_LIMIT", "500"),
            ("BQUANT_PROXY", "direct"),
        ]);
        let outcome = MarketRecorderConfig::from_args_and_env(
            [
                "--env=testnet",
                "--symbol",
                "BTCUSDT",
                "--duration-secs=12",
                "--depth-limit",
                "100",
                "--wal-path",
                "/tmp/bquant_cli_test.wal",
                "--proxy",
                "http://alice:secret@127.0.0.1:7897",
            ],
            |k| env_map.get(k).map(|v| (*v).to_owned()),
        )
        .expect("覆盖参数解析应成功");
        let cfg = match outcome {
            CliParseOutcome::Config(cfg) => Some(cfg),
            CliParseOutcome::Help(_) => None,
        }
        .expect("预期返回 Config");
        assert_eq!(cfg.env, MarketEnvironment::Testnet);
        assert_eq!(cfg.symbol, Symbol::new("BTCUSDT").unwrap());
        assert_eq!(cfg.duration, Duration::from_secs(12));
        assert_eq!(cfg.depth_limit, 100);
        assert_eq!(cfg.wal_path, PathBuf::from("/tmp/bquant_cli_test.wal"));

        // 3. 校验代理调试与展示输出均严格脱敏，绝不泄露密码。
        let debug_str = format!("{:?}", cfg.proxy);
        assert!(!debug_str.contains("secret"));
        assert!(!debug_str.contains("alice"));
        assert!(debug_str.contains("127.0.0.1:7897"));
    }

    #[test]
    fn cli_parser_rejects_invalid_env_duration_limit_and_unknown_flags() {
        // 1. 拒绝未知环境（严禁静默回退）。
        assert!(
            MarketRecorderConfig::from_args_and_env(["--env", "staging"], |_| None).is_err(),
            "未知环境必须显式报错"
        );

        // 2. 拒绝 duration-secs == 0。
        assert!(
            MarketRecorderConfig::from_args_and_env(["--duration-secs", "0"], |_| None).is_err(),
            "duration-secs=0 必须显式报错"
        );

        // 3. 拒绝非法 depth-limit。
        assert!(
            MarketRecorderConfig::from_args_and_env(["--depth-limit", "999"], |_| None).is_err(),
            "不在白名单内的 depth-limit 必须显式报错"
        );

        // 4. 拒绝未知标志。
        assert!(
            MarketRecorderConfig::from_args_and_env(["--unknown-flag", "1"], |_| None).is_err(),
            "未知参数必须显式报错"
        );

        // 5. 校验 `--help` 正常返回帮助文本。
        let help = MarketRecorderConfig::from_args_and_env(["--help"], |_| None)
            .expect("--help 应返回帮助文本");
        assert!(matches!(help, CliParseOutcome::Help(text) if text.contains("--env")));
    }

    #[test]
    fn proxy_redaction_covers_schemeless_and_at_sign_in_password() {
        // 1. 覆盖通过 CLI 解析无协议前缀凭据与密码含 `@` 的两类代理输入。
        for raw_proxy in [
            "alice:secret@127.0.0.1:7897",
            "alice:s@ecret@127.0.0.1:7897",
            "http://alice:s@ecret@127.0.0.1:7897",
        ] {
            let outcome = MarketRecorderConfig::from_args_and_env(["--proxy", raw_proxy], |_| None)
                .expect("合法代理参数应解析成功");
            let cfg = match outcome {
                CliParseOutcome::Config(cfg) => Some(cfg),
                CliParseOutcome::Help(_) => None,
            }
            .expect("预期返回 Config");

            let label = cfg.proxy.display_label();
            let debug = format!("{:?}", cfg.proxy);
            for rendered in [&label, &debug] {
                assert!(!rendered.contains("alice"), "不应泄露用户名: {rendered}");
                assert!(!rendered.contains("secret"), "不应泄露密码: {rendered}");
                assert!(
                    !rendered.contains("ecret"),
                    "不应泄露含@密码片段: {rendered}"
                );
                assert!(
                    !rendered.contains("%40"),
                    "不应泄露编码后密码片段: {rendered}"
                );
                assert!(
                    rendered.contains("127.0.0.1:7897"),
                    "应保留脱敏后的主机与端口: {rendered}"
                );
            }
        }

        // 2. 覆盖直接构造未归一化 `ProxyMode::Explicit`（无 `://`、密码含 `@`、路径含 `@`）的兜底脱敏。
        let direct_schemeless = ProxyMode::Explicit("alice:secret@127.0.0.1:7897".to_owned());
        assert_eq!(
            direct_schemeless.display_label(),
            "explicit(***@127.0.0.1:7897)"
        );

        let direct_multi_at = ProxyMode::Explicit("alice:s@ecret@127.0.0.1:7897".to_owned());
        assert_eq!(
            direct_multi_at.display_label(),
            "explicit(***@127.0.0.1:7897)"
        );
        assert_eq!(
            format!("{direct_multi_at:?}"),
            "explicit(***@127.0.0.1:7897)"
        );

        let direct_with_path_at =
            ProxyMode::Explicit("http://alice:s@ecret@127.0.0.1:7897/relay?tag=a@b".to_owned());
        assert_eq!(
            direct_with_path_at.display_label(),
            "explicit(http://***@127.0.0.1:7897/relay?tag=a@b)"
        );
    }

    #[tokio::test]
    async fn offline_dual_replay_matches_live_book_across_bridge_gap_and_resync() {
        // 1. 准备独立 WAL 文件、实时 OrderBook 与覆盖初始桥接/四类事件/断序重同步的事件序列。
        let wal_path = test_wal_path("dual_replay_sync");
        let symbol = Symbol::new("BTCUSDT").unwrap();

        let events = vec![
            // 快照前到达并缓冲的增量：一条过时、一条桥接快照、一条续接
            MarketEvent::DepthDelta(DepthDeltaEvent {
                symbol: symbol.clone(),
                first_update_id: 95,
                final_update_id: 99,
                prev_final_update_id: 94,
                bids: vec![make_level(950_000, 100)],
                asks: vec![],
                trace: make_trace(1_000),
            }),
            MarketEvent::DepthDelta(DepthDeltaEvent {
                symbol: symbol.clone(),
                first_update_id: 100,
                final_update_id: 105,
                prev_final_update_id: 99,
                bids: vec![make_level(950_010, 250)],
                asks: vec![make_level(950_030, 180)],
                trace: make_trace(2_000),
            }),
            MarketEvent::DepthSnapshot(DepthSnapshotEvent {
                symbol: symbol.clone(),
                last_update_id: 102,
                bids: vec![make_level(950_000, 500), make_level(949_990, 300)],
                asks: vec![make_level(950_020, 400), make_level(950_040, 200)],
                trace: make_trace(2_500),
            }),
            // 同步后其他三类非深度公开流事件
            MarketEvent::BookTicker(BookTickerEvent {
                symbol: symbol.clone(),
                update_id: 106,
                bid_price: Price::new(Decimal::new(950_010, 1)).unwrap(),
                bid_qty: Quantity::new(Decimal::new(250, 2)).unwrap(),
                ask_price: Price::new(Decimal::new(950_020, 1)).unwrap(),
                ask_qty: Quantity::new(Decimal::new(400, 2)).unwrap(),
                trace: make_trace(3_000),
            }),
            MarketEvent::AggTrade(AggTradeEvent {
                symbol: symbol.clone(),
                agg_trade_id: 1,
                price: Price::new(Decimal::new(950_020, 1)).unwrap(),
                qty: Quantity::new(Decimal::new(50, 2)).unwrap(),
                taker_side: Side::Buy,
                trace: make_trace(3_100),
            }),
            MarketEvent::MarkPrice(MarkPriceEvent {
                symbol: symbol.clone(),
                mark_price: Price::new(Decimal::new(950_015, 1)).unwrap(),
                index_price: Price::new(Decimal::new(950_012, 1)).unwrap(),
                funding_rate: Decimal::new(1, 4),
                next_funding_time: TimestampNs(9_000_000),
                trace: make_trace(3_200),
            }),
            // 注入序列缺口（pu=110 != 105）触发 Dirty 重同步，随后缓冲新增量并应用新快照
            MarketEvent::DepthDelta(DepthDeltaEvent {
                symbol: symbol.clone(),
                first_update_id: 111,
                final_update_id: 115,
                prev_final_update_id: 110,
                bids: vec![make_level(950_010, 999)],
                asks: vec![],
                trace: make_trace(4_000),
            }),
            MarketEvent::DepthDelta(DepthDeltaEvent {
                symbol: symbol.clone(),
                first_update_id: 116,
                final_update_id: 120,
                prev_final_update_id: 115,
                bids: vec![make_level(950_015, 320)],
                asks: vec![make_level(950_020, 0)],
                trace: make_trace(4_500),
            }),
            MarketEvent::DepthSnapshot(DepthSnapshotEvent {
                symbol: symbol.clone(),
                last_update_id: 118,
                bids: vec![make_level(950_010, 400)],
                asks: vec![make_level(950_020, 150), make_level(950_035, 220)],
                trace: make_trace(4_800),
            }),
            MarketEvent::DepthDelta(DepthDeltaEvent {
                symbol: symbol.clone(),
                first_update_id: 121,
                final_update_id: 125,
                prev_final_update_id: 120,
                bids: vec![make_level(950_010, 410)],
                asks: vec![make_level(950_035, 260)],
                trace: make_trace(5_000),
            }),
        ];

        // 2. 同时驱动实时 OrderBook 并写入 WAL，关闭 WAL 强制落盘。
        let wal = AsyncWalWriter::open(&wal_path).await.unwrap();
        let mut live_book = OrderBook::new(symbol.clone());
        for event in &events {
            wal.append(event.clone()).await.unwrap();
            let _ = live_book.apply_market_event(event).unwrap();
        }
        let stats = wal.close().await.unwrap();
        assert_eq!(stats.written_records, events.len() as u64);
        assert!(live_book.is_synced());
        assert_eq!(live_book.resync_count(), 1);
        assert_eq!(live_book.last_update_id(), Some(125));

        // 3. 校验两次独立离线回放与实时盘口终态 100% 一致。
        let verification = verify_dual_replay(&wal_path, &symbol, Some(&live_book)).unwrap();
        assert!(verification.replays_match);
        assert_eq!(verification.live_matched_replay, Some(true));
        assert_eq!(
            verification.first.final_book_hash_hex,
            verification.second.final_book_hash_hex
        );
        assert_eq!(
            verification.first.final_book_hash_hex,
            live_book.state_hash_hex()
        );
        assert_eq!(verification.first.snapshot_events, 2);
        assert_eq!(verification.first.delta_events, 5);
        assert_eq!(verification.first.non_depth_events, 3);
        assert_eq!(verification.first.resync_required_count, 1);

        // 4. 构造实时盘口偏移后，verify_dual_replay 必须显式报错拦截。
        let mut diverged = live_book.clone();
        let extra = DepthDeltaEvent {
            symbol: symbol.clone(),
            first_update_id: 126,
            final_update_id: 127,
            prev_final_update_id: 125,
            bids: vec![make_level(950_016, 100)],
            asks: vec![],
            trace: make_trace(6_000),
        };
        let _ = diverged.apply_delta(&extra).unwrap();
        let mismatch = verify_dual_replay(&wal_path, &symbol, Some(&diverged));
        assert!(matches!(
            mismatch,
            Err(RecorderError::LiveReplayMismatch { .. })
        ));

        let _ = std::fs::remove_file(&wal_path);
    }

    async fn spawn_mock_rest_server(
        snapshots: Vec<(String, Duration)>,
    ) -> (String, Arc<AtomicUsize>, JoinHandle<()>) {
        // 1. 启动本地回环 HTTP 服务器模拟 /fapi/v1/exchangeInfo 与可配置延迟的 /fapi/v1/depth。
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let snapshot_calls = Arc::new(AtomicUsize::new(0));
        let calls_clone = Arc::clone(&snapshot_calls);

        let handle = tokio::spawn(async move {
            let exchange_info_body = r#"{
                "serverTime": 1700000000000,
                "symbols": [
                    {
                        "symbol": "BTCUSDT",
                        "status": "TRADING",
                        "contractType": "PERPETUAL",
                        "quoteAsset": "USDT",
                        "pricePrecision": 2,
                        "quantityPrecision": 3,
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.10"},
                            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                            {"filterType": "MIN_NOTIONAL", "notional": "5.0"}
                        ]
                    }
                ]
            }"#;

            while let Ok((mut stream, _)) = listener.accept().await {
                let mut req_buf = [0u8; 4096];
                let Ok(n) = stream.read(&mut req_buf).await else {
                    continue;
                };
                let req = String::from_utf8_lossy(&req_buf[..n]);
                let (body, weight) = if req.starts_with("GET /fapi/v1/exchangeInfo") {
                    (exchange_info_body.to_owned(), 10u32)
                } else if req.starts_with("GET /fapi/v1/depth") {
                    let idx = calls_clone.fetch_add(1, Ordering::SeqCst);
                    let (chosen, delay) = snapshots
                        .get(idx)
                        .or_else(|| snapshots.last())
                        .cloned()
                        .unwrap_or_else(|| (String::new(), Duration::ZERO));
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    (chosen, 20 + (idx as u32) * 5)
                } else {
                    (r#"{"code":-1100,"msg":"unknown"}"#.to_owned(), 1u32)
                };

                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-MBX-USED-WEIGHT-1M: {weight}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });

        (format!("http://{addr}"), snapshot_calls, handle)
    }

    #[tokio::test]
    async fn end_to_end_mock_recording_handles_all_streams_disconnect_resync_and_dual_replay() {
        // 1. 准备两份 REST 深度快照：首次连接快照 lastUpdateId=102，断连重连后快照 lastUpdateId=208。
        let snap1 = r#"{
            "lastUpdateId": 102,
            "E": 1700000001000,
            "T": 1700000001000,
            "bids": [["95000.0", "1.500"], ["94999.0", "2.000"]],
            "asks": [["95001.0", "1.200"], ["95002.0", "3.000"]]
        }"#
        .to_owned();
        let snap2 = r#"{
            "lastUpdateId": 208,
            "E": 1700000002000,
            "T": 1700000002000,
            "bids": [["95010.0", "2.500"], ["95009.0", "1.000"]],
            "asks": [["95011.0", "1.800"], ["95012.0", "4.000"]]
        }"#
        .to_owned();

        let (rest_base_url, snapshot_calls, rest_handle) =
            spawn_mock_rest_server(vec![(snap1, Duration::ZERO), (snap2, Duration::ZERO)]).await;

        // 2. 启动本地回环 Mock WebSocket 服务：
        //    第 1 连接推送全部 4 类流与连续深度增量，随后主动断开模拟网络抖动；
        //    第 2 连接推送跳号增量（200..205, 206..210, 211..215），验证自动重拉快照与实时/回放一致性。
        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        let second_conn_done = Arc::new(Notify::new());
        let second_conn_done_tx = Arc::clone(&second_conn_done);

        let ws_handle = tokio::spawn(async move {
            // 连接 1
            if let Ok((stream, _)) = ws_listener.accept().await {
                let mut ws = accept_async(stream).await.unwrap();
                let conn1_frames = [
                    r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000001010,"T":1700000001010,"s":"BTCUSDT","U":100,"u":105,"pu":99,"b":[["95000.5","0.800"]],"a":[["95001.5","0.900"]]}}"#,
                    r#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":105,"E":1700000001020,"T":1700000001020,"s":"BTCUSDT","b":"95000.5","B":"0.800","a":"95001.0","A":"1.200"}}"#,
                    r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1700000001030,"a":5001,"s":"BTCUSDT","p":"95001.0","q":"0.250","f":1,"l":1,"T":1700000001030,"m":false}}"#,
                    r#"{"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","E":1700000001040,"s":"BTCUSDT","p":"95000.8","i":"95000.6","r":"0.00010000","T":1700003600000}}"#,
                    r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000001090,"T":1700000001090,"s":"BTCUSDT","U":106,"u":110,"pu":105,"b":[["95000.5","1.100"]],"a":[]}}"#,
                ];
                for frame in conn1_frames {
                    ws.send(Message::Text(frame.into())).await.unwrap();
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                // 留出时间让第 1 次 REST 快照落盘同步，然后主动断开连接 1。
                tokio::time::sleep(Duration::from_millis(120)).await;
                let _ = ws.close(None).await;
            }

            // 连接 2（断线重连后跳号推送）
            if let Ok((stream, _)) = ws_listener.accept().await {
                let mut ws = accept_async(stream).await.unwrap();
                let conn2_frames = [
                    r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000002010,"T":1700000002010,"s":"BTCUSDT","U":200,"u":205,"pu":199,"b":[["95009.5","0.500"]],"a":[]}}"#,
                    r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000002050,"T":1700000002050,"s":"BTCUSDT","U":206,"u":210,"pu":205,"b":[["95010.5","0.900"]],"a":[["95011.0","1.600"]]}}"#,
                    r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000002150,"T":1700000002150,"s":"BTCUSDT","U":211,"u":215,"pu":210,"b":[["95010.5","1.250"]],"a":[["95012.0","0"]]}}"#,
                ];
                for frame in conn2_frames {
                    ws.send(Message::Text(frame.into())).await.unwrap();
                    tokio::time::sleep(Duration::from_millis(80)).await;
                }
                second_conn_done_tx.notify_one();
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });

        // 3. 配置并执行完整录制与双回放校验。
        let wal_path = test_wal_path("e2e_mock_resync");
        let mut config = MarketRecorderConfig::new(
            MarketEnvironment::Custom {
                rest_base_url,
                ws_base_url: format!("ws://{ws_addr}"),
            },
            Symbol::new("BTCUSDT").unwrap(),
            Duration::from_millis(900),
            wal_path.clone(),
        );
        config.proxy = ProxyMode::Direct;
        config.depth_limit = 5;
        config.snapshot_trigger_fallback = Duration::from_millis(120);
        config.snapshot_retry_cooldown = Duration::from_millis(100);
        config.backoff = ReconnectBackoffConfig {
            initial_delay: Duration::from_millis(20),
            max_delay: Duration::from_millis(100),
            multiplier: 2,
            jitter_ratio_bps: 0,
            jitter_seed: 1,
            max_retries: Some(5),
        };

        let report = record_and_verify(&config)
            .await
            .expect("离线 Mock 端到端录制与双回放校验应全部通过");

        // 4. 严格校验四类流计数、断连重同步、快照次数、双回放与实时盘口哈希 100% 一致。
        assert_eq!(report.env_label, "custom");
        assert_eq!(report.startup_used_weight_1m, 10);
        assert!(report.final_used_weight_1m >= 25);
        assert!(report.connect_count >= 2);
        assert!(report.disconnect_count >= 1);
        assert!(report.snapshot_fetch_attempts >= 2);
        assert!(snapshot_calls.load(Ordering::SeqCst) >= 2);
        assert_eq!(report.event_counts.depth_snapshots, 2);
        assert_eq!(report.event_counts.depth_deltas, 5);
        assert_eq!(report.event_counts.book_tickers, 1);
        assert_eq!(report.event_counts.agg_trades, 1);
        assert_eq!(report.event_counts.mark_prices, 1);
        assert!(report.event_counts.feed_status_events >= 3);
        assert_eq!(
            report.replay.first.feed_status_events,
            report.event_counts.feed_status_events
        );
        assert_eq!(report.wal_stats.dropped_records, 0);
        assert!(report.wal_file_size_bytes > 8);
        assert_eq!(report.live_book.state, BookState::Synced);
        assert_eq!(report.live_book.last_update_id, Some(215));
        assert!(report.replay.replays_match);
        assert_eq!(report.replay.live_matched_replay, Some(true));
        assert_eq!(
            report.live_book.state_hash_hex,
            report.replay.first.final_book_hash_hex
        );
        assert_eq!(
            report.replay.first.final_book_hash_hex,
            report.replay.second.final_book_hash_hex
        );

        let rendered = report.format_report();
        assert!(rendered.contains("PASS (100% identical)"));
        assert!(rendered.contains("MATCHED (live Synced == offline replay)"));
        assert!(rendered.contains("feed_status="));

        // 5. 验证已存在的非空 WAL 文件会被再次录制显式拦截，避免混入脏数据。
        let reuse_err = record_and_verify(&config).await;
        assert!(matches!(
            reuse_err,
            Err(RecorderError::WalFileAlreadyExists(_))
        ));

        rest_handle.abort();
        ws_handle.abort();
        let _ = std::fs::remove_file(&wal_path);
    }

    #[tokio::test]
    async fn end_to_end_mock_p1_1_disconnect_then_snapshot_inside_first_delta_matches_dual_replay()
    {
        // 1. 精确构造用户 P1-1 触发路径：
        //    连接 1 同步至 Synced(u=100) -> 服务端断连 -> 重连后先写入 delta1(U=200, u=205, pu=199)
        //    与 delta2(U=206, u=210, pu=205) -> 随后 REST 快照返回 lastUpdateId=203（落于 delta1 内部）。
        let snap1 = r#"{
            "lastUpdateId": 99,
            "E": 1700000001000,
            "T": 1700000001000,
            "bids": [["95000.0", "1.000"]],
            "asks": [["95001.0", "1.000"]]
        }"#
        .to_owned();
        let snap2 = r#"{
            "lastUpdateId": 203,
            "E": 1700000002000,
            "T": 1700000002000,
            "bids": [["95020.0", "2.000"], ["95019.0", "1.500"]],
            "asks": [["95021.0", "2.500"], ["95022.0", "3.000"]]
        }"#
        .to_owned();

        // 对第 2 份快照人为延迟 80ms，确保 delta1(200..205) 与 delta2(206..210) 均先于快照落入 WAL。
        let (rest_base_url, snapshot_calls, rest_handle) = spawn_mock_rest_server(vec![
            (snap1, Duration::ZERO),
            (snap2, Duration::from_millis(80)),
        ])
        .await;

        // 2. 启动本地回环 Mock WebSocket 服务复现断连与重连后双增量。
        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();

        let ws_handle = tokio::spawn(async move {
            // 连接 1：推送 delta(U=98, u=100, pu=97) 与 snap1(99) 桥接至 Synced(u=100)，随后断开。
            if let Ok((stream, _)) = ws_listener.accept().await {
                let mut ws = accept_async(stream).await.unwrap();
                let delta0 = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000001010,"T":1700000001010,"s":"BTCUSDT","U":98,"u":100,"pu":97,"b":[["95000.5","0.500"]],"a":[["95001.5","0.600"]]}}"#;
                ws.send(Message::Text(delta0.into())).await.unwrap();
                tokio::time::sleep(Duration::from_millis(120)).await;
                let _ = ws.close(None).await;
            }

            // 连接 2：重连后间隔 15ms 连续发送 delta1(200..205) 与 delta2(206..210)，均早于 80ms 后的 snap2(203)。
            if let Ok((stream, _)) = ws_listener.accept().await {
                let mut ws = accept_async(stream).await.unwrap();
                let delta1 = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000002010,"T":1700000002010,"s":"BTCUSDT","U":200,"u":205,"pu":199,"b":[["95020.5","1.200"]],"a":[["95021.0","2.100"]]}}"#;
                let delta2 = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000002025,"T":1700000002025,"s":"BTCUSDT","U":206,"u":210,"pu":205,"b":[["95020.5","1.750"]],"a":[["95022.0","0"]]}}"#;
                ws.send(Message::Text(delta1.into())).await.unwrap();
                tokio::time::sleep(Duration::from_millis(15)).await;
                ws.send(Message::Text(delta2.into())).await.unwrap();
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });

        // 3. 运行录制与双回放校验。
        let wal_path = test_wal_path("p1_1_disconnect_snap_in_delta1");
        let mut config = MarketRecorderConfig::new(
            MarketEnvironment::Custom {
                rest_base_url,
                ws_base_url: format!("ws://{ws_addr}"),
            },
            Symbol::new("BTCUSDT").unwrap(),
            Duration::from_millis(700),
            wal_path.clone(),
        );
        config.proxy = ProxyMode::Direct;
        config.depth_limit = 5;
        config.snapshot_trigger_fallback = Duration::from_millis(120);
        config.snapshot_retry_cooldown = Duration::from_millis(100);
        config.backoff = ReconnectBackoffConfig {
            initial_delay: Duration::from_millis(20),
            max_delay: Duration::from_millis(100),
            multiplier: 2,
            jitter_ratio_bps: 0,
            jitter_seed: 7,
            max_retries: Some(5),
        };

        let report = record_and_verify(&config)
            .await
            .expect("P1-1 断连重同步与双回放回归测试应全部通过");

        // 4. 断言实时与两次独立离线回放均最终 Synced(u=210)、三方 state_hash 100% 一致且记录了 FeedStatus 事件。
        assert!(report.disconnect_count >= 1);
        assert!(snapshot_calls.load(Ordering::SeqCst) >= 2);
        assert!(report.event_counts.feed_status_events >= 2);
        assert_eq!(
            report.replay.first.feed_status_events,
            report.event_counts.feed_status_events
        );
        assert_eq!(report.live_book.state, BookState::Synced);
        assert_eq!(report.live_book.last_update_id, Some(210));
        assert_eq!(report.replay.first.final_state, BookState::Synced);
        assert_eq!(report.replay.first.final_last_update_id, Some(210));
        assert!(report.replay.replays_match);
        assert_eq!(report.replay.live_matched_replay, Some(true));
        assert_eq!(
            report.live_book.state_hash_hex,
            report.replay.first.final_book_hash_hex
        );
        assert_eq!(
            report.replay.first.final_book_hash_hex,
            report.replay.second.final_book_hash_hex
        );

        rest_handle.abort();
        ws_handle.abort();
        let _ = std::fs::remove_file(&wal_path);
    }
}
