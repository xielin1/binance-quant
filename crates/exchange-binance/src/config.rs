//! Binance USDT-M 端点、大小写代理环境变量解析、`NO_PROXY` 匹配与重连退避配置。

use std::collections::HashSet;
use std::fmt;
use std::time::Duration;

use bquant_core::Symbol;
use url::Url;

use crate::error::ExchangeError;

/// Binance USDT-M 主网 REST 基础地址。
pub const MAINNET_REST_BASE_URL: &str = "https://fapi.binance.com";
/// Binance USDT-M 主网 WebSocket 基础地址。
pub const MAINNET_WS_BASE_URL: &str = "wss://fstream.binance.com";
/// Binance USDT-M Testnet REST 基础地址。
pub const TESTNET_REST_BASE_URL: &str = "https://testnet.binancefuture.com";
/// Binance USDT-M Testnet WebSocket 基础地址。
pub const TESTNET_WS_BASE_URL: &str = "wss://fstream.binancefuture.com";

/// 默认行情流有界通道容量。
pub const DEFAULT_CHANNEL_CAPACITY: usize = 4096;
/// 默认网络连接与握手超时。
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// 默认行情流读超时（超时即视为陈旧连接触发重连）。
pub const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(15);
/// 默认 REST 连接超时。
pub const DEFAULT_REST_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// 默认 REST 单次请求总超时。
pub const DEFAULT_REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// 默认重连确定性抖动种子。
const DEFAULT_JITTER_SEED: u64 = 0xB0A1_7C3D_5E9F_1024;

/// Binance USDT-M REST 与 WebSocket 端点配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinanceEndpoints {
    /// `fapi` REST 基础地址（不含尾斜杠）。
    rest_base_url: String,
    /// `fstream` WebSocket 基础地址（不含尾斜杠）。
    ws_base_url: String,
}

impl BinanceEndpoints {
    /// 返回 Binance USDT-M 主网端点预设。
    #[must_use]
    pub fn mainnet() -> Self {
        // 1. 直接使用常量主网地址，无需重复解析。
        Self {
            rest_base_url: MAINNET_REST_BASE_URL.to_owned(),
            ws_base_url: MAINNET_WS_BASE_URL.to_owned(),
        }
    }

    /// 返回 Binance USDT-M Testnet 端点预设。
    #[must_use]
    pub fn testnet() -> Self {
        // 1. 直接使用常量 Testnet 地址。
        Self {
            rest_base_url: TESTNET_REST_BASE_URL.to_owned(),
            ws_base_url: TESTNET_WS_BASE_URL.to_owned(),
        }
    }

    /// 构造自定义 REST 与 WebSocket 端点（用于本地 Mock 测试或私有代理网关）。
    pub fn custom(
        rest_base_url: impl Into<String>,
        ws_base_url: impl Into<String>,
    ) -> Result<Self, ExchangeError> {
        // 1. 校验并归一化 REST 基础地址（仅允许 http / https 且必须包含主机名）。
        let rest_normalized = normalize_endpoint_url(&rest_base_url.into(), &["http", "https"])?;

        // 2. 校验并归一化 WebSocket 基础地址（仅允许 ws / wss 且必须包含主机名）。
        let ws_normalized = normalize_endpoint_url(&ws_base_url.into(), &["ws", "wss"])?;

        Ok(Self {
            rest_base_url: rest_normalized,
            ws_base_url: ws_normalized,
        })
    }

    /// 返回归一化后的 REST 基础地址。
    #[must_use]
    pub fn rest_base_url(&self) -> &str {
        &self.rest_base_url
    }

    /// 返回归一化后的 WebSocket 基础地址。
    #[must_use]
    pub fn ws_base_url(&self) -> &str {
        &self.ws_base_url
    }
}

impl Default for BinanceEndpoints {
    fn default() -> Self {
        Self::mainnet()
    }
}

/// 代理配置：支持大小写环境变量自动探测、显式指定代理与显式直连。
#[derive(Clone, PartialEq, Eq)]
pub struct ProxyConfig {
    /// HTTPS / WSS 流量使用的代理 URL（`None` 表示直连）。
    https_proxy: Option<String>,
    /// HTTP / WS 流量使用的代理 URL（`None` 表示直连）。
    http_proxy: Option<String>,
    /// `NO_PROXY` / `no_proxy` 排除规则列表。
    no_proxy: Vec<String>,
}

impl ProxyConfig {
    /// 显式直连配置（忽略进程代理环境变量）。
    #[must_use]
    pub fn direct() -> Self {
        // 1. 全部代理置空，确保 REST 与 WS 均直连目标地址。
        Self {
            https_proxy: None,
            http_proxy: None,
            no_proxy: Vec::new(),
        }
    }

    /// 从当前进程环境变量自动读取大小写代理配置：
    /// `HTTPS_PROXY` / `https_proxy`、`HTTP_PROXY` / `http_proxy`、`NO_PROXY` / `no_proxy`。
    #[must_use]
    pub fn from_env() -> Self {
        // 1. 通过无副作用查找函数读取进程环境变量。
        Self::from_env_lookup(|key| std::env::var(key).ok())
    }

    /// 通过自定义键值查找函数解析代理配置（便于无 `unsafe` 并发单元测试）。
    #[must_use]
    pub fn from_env_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        // 1. 读取 HTTPS 代理（兼容大写 HTTPS_PROXY 与小写 https_proxy，忽略纯空白值）。
        let https_proxy = first_non_empty(&lookup, &["HTTPS_PROXY", "https_proxy"]);

        // 2. 读取 HTTP 代理（兼容大写 HTTP_PROXY 与小写 http_proxy）。
        let http_proxy = first_non_empty(&lookup, &["HTTP_PROXY", "http_proxy"]);

        // 3. 合并解析大写 NO_PROXY 与小写 no_proxy 列表。
        let no_proxy_raw = first_non_empty(&lookup, &["NO_PROXY", "no_proxy"]);
        let no_proxy = no_proxy_raw
            .map(|raw| parse_no_proxy_list(&raw))
            .unwrap_or_default();

        Self {
            https_proxy,
            http_proxy,
            no_proxy,
        }
    }

    /// 显式指定统一代理地址（同时应用于 HTTP/HTTPS/WS/WSS 流量）。
    pub fn explicit(proxy_url: impl Into<String>) -> Result<Self, ExchangeError> {
        // 1. 先解析校验代理 URL 合法性，防止非法配置延迟到建连阶段才暴露。
        let parsed = parse_proxy_url(&proxy_url.into())?;
        let normalized = parsed.to_string();

        Ok(Self {
            https_proxy: Some(normalized.clone()),
            http_proxy: Some(normalized),
            no_proxy: Vec::new(),
        })
    }

    /// 按可选字符串构造代理配置：`Some(url)` 为显式代理，`None` 为直连。
    pub fn from_option(proxy_url: Option<String>) -> Result<Self, ExchangeError> {
        // 1. 按是否存在显式代理分派构造。
        match proxy_url {
            Some(url) if !url.trim().is_empty() => Self::explicit(url),
            _ => Ok(Self::direct()),
        }
    }

    /// 追加或替换 `NO_PROXY` 绕过规则列表。
    #[must_use]
    pub fn with_no_proxy(mut self, rules: Vec<String>) -> Self {
        // 1. 清洗每条规则的首尾空白并过滤空项。
        self.no_proxy = rules
            .into_iter()
            .map(|item| item.trim().to_owned())
            .filter(|item| !item.is_empty())
            .collect();
        self
    }

    /// 返回配置的 HTTPS/WSS 代理原始字符串（如有）。
    #[must_use]
    pub fn https_proxy(&self) -> Option<&str> {
        self.https_proxy.as_deref()
    }

    /// 返回配置的 HTTP/WS 代理原始字符串（如有）。
    #[must_use]
    pub fn http_proxy(&self) -> Option<&str> {
        self.http_proxy.as_deref()
    }

    /// 返回 `NO_PROXY` 排除规则切片。
    #[must_use]
    pub fn no_proxy(&self) -> &[String] {
        &self.no_proxy
    }

    /// 判断目标 URL 是否命中 `NO_PROXY` 规则从而应当直连。
    #[must_use]
    pub fn is_bypassed(&self, target: &Url) -> bool {
        // 1. 提取目标主机名（去除 IPv6 方括号并转为小写）与目标端口。
        let Some(raw_host) = target.host_str() else {
            return false;
        };
        let host = strip_ipv6_brackets(raw_host).to_ascii_lowercase();
        let port = target.port_or_known_default();

        // 2. 逐条匹配 NO_PROXY 规则（支持 `*`、精确匹配、后缀域名匹配与 `host:port` 匹配）。
        self.no_proxy
            .iter()
            .any(|rule| matches_no_proxy_rule(rule, &host, port))
    }

    /// 解析目标 URL 应当使用的代理地址（`Ok(None)` 表示直连）。
    pub fn resolve_for_url(&self, target: &Url) -> Result<Option<Url>, ExchangeError> {
        // 1. 命中 NO_PROXY 时优先直连。
        if self.is_bypassed(target) {
            return Ok(None);
        }

        // 2. 按目标协议选择对应的代理环境变量配置。
        let selected = match target.scheme() {
            "https" | "wss" => self.https_proxy.as_deref(),
            "http" | "ws" => self.http_proxy.as_deref(),
            _ => None,
        };

        // 3. 解析并校验代理 URL。
        match selected {
            Some(raw) => Ok(Some(parse_proxy_url(raw)?)),
            None => Ok(None),
        }
    }
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self::from_env()
    }
}

impl fmt::Debug for ProxyConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // 1. 输出代理配置时强制脱敏，禁止泄露代理认证用户名或密码。
        let https_safe = self.https_proxy.as_deref().map(sanitize_raw_url_for_log);
        let http_safe = self.http_proxy.as_deref().map(sanitize_raw_url_for_log);

        f.debug_struct("ProxyConfig")
            .field("https_proxy", &https_safe)
            .field("http_proxy", &http_safe)
            .field("no_proxy", &self.no_proxy)
            .finish()
    }
}

/// Binance USDT-M 公开行情流类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MarketStreamKind {
    /// 100ms 增量深度流（`@depth@100ms`）。
    Depth100ms,
    /// 实时最优买卖一档流（`@bookTicker`）。
    BookTicker,
    /// 逐笔归集成交流（`@aggTrade`）。
    AggTrade,
    /// 1s 标记价格与资金费率流（`@markPrice@1s`）。
    MarkPrice1s,
}

impl MarketStreamKind {
    /// 默认订阅的全部 4 类 USDT-M 微结构公开流。
    pub const ALL: [Self; 4] = [
        Self::Depth100ms,
        Self::BookTicker,
        Self::AggTrade,
        Self::MarkPrice1s,
    ];

    /// 返回全部默认流列表。
    #[must_use]
    pub fn default_all() -> Vec<Self> {
        Self::ALL.to_vec()
    }

    /// 返回 Binance `fstream` 流名称后缀。
    #[must_use]
    pub const fn stream_suffix(self) -> &'static str {
        match self {
            Self::Depth100ms => "@depth@100ms",
            Self::BookTicker => "@bookTicker",
            Self::AggTrade => "@aggTrade",
            Self::MarkPrice1s => "@markPrice@1s",
        }
    }

    /// 构造指定交易对的完整流名（例如 `btcusdt@depth@100ms`）。
    #[must_use]
    pub fn stream_name(self, symbol: &Symbol) -> String {
        // 1. Binance fstream 订阅流名要求交易对为小写。
        let mut name = symbol.as_str().to_ascii_lowercase();
        name.push_str(self.stream_suffix());
        name
    }
}

/// 断线重连指数退避与确定性抖动配置（全程整数计算，无浮点不确定性）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconnectBackoffConfig {
    /// 首次重连等待时长。
    pub initial_delay: Duration,
    /// 重连最大等待上限。
    pub max_delay: Duration,
    /// 指数退避倍率（整数倍，至少为 1，默认 2）。
    pub multiplier: u32,
    /// 确定性抖动比例（基点 bps，范围 `0..=5000`，默认 2000 即 ±20%）。
    pub jitter_ratio_bps: u16,
    /// 确定性抖动哈希种子（同一配置与重试次数永远得到完全一致的退避时长）。
    pub jitter_seed: u64,
    /// 最大重连次数上限（`None` 表示无限重连，`Some(0)` 表示断线不重连）。
    pub max_retries: Option<u32>,
}

impl ReconnectBackoffConfig {
    /// 校验重连退避配置合法性。
    pub fn validate(&self) -> Result<(), ExchangeError> {
        // 1. 校验指数倍率和最大退避时长约束。
        if self.multiplier == 0 {
            return Err(ExchangeError::InvalidConfig(
                "backoff.multiplier 必须大于等于 1".to_owned(),
            ));
        }
        if self.max_delay < self.initial_delay {
            return Err(ExchangeError::InvalidConfig(
                "backoff.max_delay 不能小于 initial_delay".to_owned(),
            ));
        }

        // 2. 校验抖动幅度不超过 50%（5000 bps），避免退避被抖动归零或过度放大。
        if self.jitter_ratio_bps > 5_000 {
            return Err(ExchangeError::InvalidConfig(format!(
                "backoff.jitter_ratio_bps 不能大于 5000，实际为 {}",
                self.jitter_ratio_bps
            )));
        }

        Ok(())
    }

    /// 计算第 `attempt` 次重连（从 1 开始）的确定性等待时长。
    #[must_use]
    pub fn delay_for_attempt(&self, attempt: u32) -> Duration {
        // 1. 初始退避为 0 时直接返回零等待（便于快速离线测试）。
        let base_ms = u64::try_from(self.initial_delay.as_millis()).unwrap_or(u64::MAX);
        let max_ms = u64::try_from(self.max_delay.as_millis()).unwrap_or(u64::MAX);
        if base_ms == 0 || max_ms == 0 {
            return Duration::ZERO;
        }

        // 2. 使用防溢出整数迭代计算指数退避，并立即钳制在 max_delay 内。
        let steps = attempt.saturating_sub(1);
        let mult = u64::from(self.multiplier.max(1));
        let mut current_ms = base_ms;
        for _ in 0..steps {
            current_ms = current_ms.saturating_mul(mult);
            if current_ms >= max_ms {
                current_ms = max_ms;
                break;
            }
        }
        current_ms = current_ms.min(max_ms);

        // 3. 若启用确定性抖动，使用 SplitMix64 生成可复现的 [-jitter, +jitter] 偏移。
        if self.jitter_ratio_bps == 0 {
            return Duration::from_millis(current_ms);
        }

        let max_delta = current_ms.saturating_mul(u64::from(self.jitter_ratio_bps)) / 10_000;
        if max_delta == 0 {
            return Duration::from_millis(current_ms);
        }

        let hash = splitmix64(self.jitter_seed ^ u64::from(attempt).wrapping_mul(0x9E37_79B9));
        let span = max_delta.saturating_mul(2).saturating_add(1);
        let offset = hash % span;
        let jittered_ms = current_ms
            .saturating_sub(max_delta)
            .saturating_add(offset)
            .clamp(1, max_ms);

        Duration::from_millis(jittered_ms)
    }
}

impl Default for ReconnectBackoffConfig {
    fn default() -> Self {
        Self {
            initial_delay: Duration::from_millis(200),
            max_delay: Duration::from_secs(30),
            multiplier: 2,
            jitter_ratio_bps: 2_000,
            jitter_seed: DEFAULT_JITTER_SEED,
            max_retries: None,
        }
    }
}

/// REST 客户端配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestClientConfig {
    /// Binance REST/WS 端点配置。
    pub endpoints: BinanceEndpoints,
    /// 代理配置（默认自动读取大小写环境变量）。
    pub proxy: ProxyConfig,
    /// TCP/TLS 建连超时。
    pub connect_timeout: Duration,
    /// 单次 HTTP 请求总超时。
    pub request_timeout: Duration,
}

impl RestClientConfig {
    /// 使用指定端点创建默认 REST 配置（自动加载环境代理）。
    #[must_use]
    pub fn new(endpoints: BinanceEndpoints) -> Self {
        Self {
            endpoints,
            proxy: ProxyConfig::from_env(),
            connect_timeout: DEFAULT_REST_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REST_REQUEST_TIMEOUT,
        }
    }

    /// 覆盖代理配置。
    #[must_use]
    pub fn with_proxy(mut self, proxy: ProxyConfig) -> Self {
        self.proxy = proxy;
        self
    }

    /// 覆盖建连超时。
    #[must_use]
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// 覆盖请求总超时。
    #[must_use]
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// 校验 REST 客户端配置合法性。
    pub fn validate(&self) -> Result<(), ExchangeError> {
        // 1. 建连与请求超时必须大于零，避免无限阻塞。
        if self.connect_timeout.is_zero() {
            return Err(ExchangeError::InvalidConfig(
                "rest.connect_timeout 必须大于零".to_owned(),
            ));
        }
        if self.request_timeout.is_zero() {
            return Err(ExchangeError::InvalidConfig(
                "rest.request_timeout 必须大于零".to_owned(),
            ));
        }
        Ok(())
    }
}

impl Default for RestClientConfig {
    fn default() -> Self {
        Self::new(BinanceEndpoints::mainnet())
    }
}

/// WebSocket 公开行情流订阅与运行配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketStreamConfig {
    /// Binance 端点配置。
    pub endpoints: BinanceEndpoints,
    /// 代理配置（自动读取大小写环境变量或显式覆盖）。
    pub proxy: ProxyConfig,
    /// 订阅的永续合约交易对列表。
    pub symbols: Vec<Symbol>,
    /// 订阅的流类型列表（默认全部 4 类微结构流）。
    pub streams: Vec<MarketStreamKind>,
    /// 有界事件通道容量（严禁无界队列）。
    pub channel_capacity: usize,
    /// TCP/代理/TLS/WS 建连总超时。
    pub connect_timeout: Duration,
    /// 读超时（超过该时间无任何帧到达即触发陈旧流断线重连）。
    pub read_timeout: Duration,
    /// 断线重连指数退避与确定性抖动参数。
    pub backoff: ReconnectBackoffConfig,
}

impl MarketStreamConfig {
    /// 为给定交易对列表创建默认行情流配置（默认主网、环境代理、全部 4 种流）。
    #[must_use]
    pub fn new(symbols: Vec<Symbol>) -> Self {
        Self {
            endpoints: BinanceEndpoints::mainnet(),
            proxy: ProxyConfig::from_env(),
            symbols,
            streams: MarketStreamKind::default_all(),
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            read_timeout: DEFAULT_READ_TIMEOUT,
            backoff: ReconnectBackoffConfig::default(),
        }
    }

    /// 覆盖端点配置。
    #[must_use]
    pub fn with_endpoints(mut self, endpoints: BinanceEndpoints) -> Self {
        self.endpoints = endpoints;
        self
    }

    /// 覆盖代理配置。
    #[must_use]
    pub fn with_proxy(mut self, proxy: ProxyConfig) -> Self {
        self.proxy = proxy;
        self
    }

    /// 覆盖订阅流类型列表。
    #[must_use]
    pub fn with_streams(mut self, streams: Vec<MarketStreamKind>) -> Self {
        self.streams = streams;
        self
    }

    /// 覆盖有界事件通道容量。
    #[must_use]
    pub fn with_channel_capacity(mut self, capacity: usize) -> Self {
        self.channel_capacity = capacity;
        self
    }

    /// 覆盖建连超时。
    #[must_use]
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// 覆盖读超时（陈旧流判定阈值）。
    #[must_use]
    pub fn with_read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    /// 覆盖重连退避配置。
    #[must_use]
    pub fn with_backoff(mut self, backoff: ReconnectBackoffConfig) -> Self {
        self.backoff = backoff;
        self
    }

    /// 校验全部行情流参数合法性。
    pub fn validate(&self) -> Result<(), ExchangeError> {
        // 1. 校验订阅交易对与流类型非空。
        if self.symbols.is_empty() {
            return Err(ExchangeError::InvalidConfig(
                "MarketStreamConfig.symbols 不能为空".to_owned(),
            ));
        }
        if self.streams.is_empty() {
            return Err(ExchangeError::InvalidConfig(
                "MarketStreamConfig.streams 不能为空".to_owned(),
            ));
        }

        // 2. 校验有界通道容量与超时参数。
        if self.channel_capacity == 0 {
            return Err(ExchangeError::InvalidConfig(
                "MarketStreamConfig.channel_capacity 必须大于零".to_owned(),
            ));
        }
        if self.connect_timeout.is_zero() {
            return Err(ExchangeError::InvalidConfig(
                "MarketStreamConfig.connect_timeout 必须大于零".to_owned(),
            ));
        }
        if self.read_timeout.is_zero() {
            return Err(ExchangeError::InvalidConfig(
                "MarketStreamConfig.read_timeout 必须大于零".to_owned(),
            ));
        }

        // 3. 校验重连退避配置。
        self.backoff.validate()
    }

    /// 构造 Binance `fstream` 组合流订阅 URL（按输入顺序去重）。
    pub fn build_stream_url(&self) -> Result<Url, ExchangeError> {
        // 1. 先执行完整配置校验。
        self.validate()?;

        // 2. 生成去重后的组合流名称列表。
        let mut seen = HashSet::with_capacity(self.symbols.len() * self.streams.len());
        let mut stream_names = Vec::with_capacity(self.symbols.len() * self.streams.len());
        for symbol in &self.symbols {
            for kind in &self.streams {
                let name = kind.stream_name(symbol);
                if seen.insert(name.clone()) {
                    stream_names.push(name);
                }
            }
        }

        // 3. 拼接 `/stream?streams=...` 并解析为标准 Url。
        let base = self.endpoints.ws_base_url().trim_end_matches('/');
        let full = format!("{base}/stream?streams={}", stream_names.join("/"));
        Url::parse(&full).map_err(|err| {
            ExchangeError::InvalidConfig(format!("构造组合流 URL 失败 ({full}): {err}"))
        })
    }
}

/// 将 URL 脱敏为可安全打印到日志/错误的文本（移除任何用户名与密码）。
pub(crate) fn sanitize_url_for_log(url: &Url) -> String {
    // 1. 复制 URL 并在包含认证信息时替换为占位符。
    let mut sanitized = url.clone();
    if !sanitized.username().is_empty() || sanitized.password().is_some() {
        let _ = sanitized.set_username("***");
        let _ = sanitized.set_password(Some("***"));
    }
    sanitized.to_string()
}

/// 对原始 URL 字符串进行脱敏（无法解析时仅返回脱敏提示，绝不回显原文中潜在密码）。
pub(crate) fn sanitize_raw_url_for_log(raw: &str) -> String {
    // 1. 优先尝试标准 URL 解析后脱敏；若缺少协议则补 `http://` 再脱敏。
    if let Ok(parsed) = Url::parse(raw) {
        return sanitize_url_for_log(&parsed);
    }
    if let Ok(parsed) = Url::parse(&format!("http://{raw}")) {
        return sanitize_url_for_log(&parsed);
    }
    "<invalid-url>".to_owned()
}

/// 校验并归一化基础端点 URL。
fn normalize_endpoint_url(raw: &str, allowed_schemes: &[&str]) -> Result<String, ExchangeError> {
    // 1. 去除空白并解析 URL。
    let trimmed = raw.trim();
    let parsed = Url::parse(trimmed)
        .map_err(|err| ExchangeError::InvalidConfig(format!("无效 URL `{trimmed}`: {err}")))?;

    // 2. 校验协议与主机名合法性。
    if !allowed_schemes.contains(&parsed.scheme()) {
        return Err(ExchangeError::InvalidConfig(format!(
            "不支持的协议 `{}`，仅允许 {:?}",
            parsed.scheme(),
            allowed_schemes
        )));
    }
    if parsed.host_str().is_none() {
        return Err(ExchangeError::InvalidConfig(format!(
            "端点 URL 缺少主机名: `{}`",
            sanitize_url_for_log(&parsed)
        )));
    }

    // 3. 去除末尾多余斜杠，便于后续统一拼接路径。
    Ok(parsed.as_str().trim_end_matches('/').to_owned())
}

/// 解析并校验代理 URL（兼容未写 `http://` 前缀的 `host:port` 环境变量值）。
pub(crate) fn parse_proxy_url(raw: &str) -> Result<Url, ExchangeError> {
    // 1. 清洗空白，必要时补全默认 `http://` 协议前缀。
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ExchangeError::InvalidConfig("代理地址不能为空".to_owned()));
    }
    let candidate = if trimmed.contains("://") {
        trimmed.to_owned()
    } else {
        format!("http://{trimmed}")
    };

    // 2. 解析 URL 并确保存在有效主机名与端口。
    let parsed = Url::parse(&candidate).map_err(|err| {
        ExchangeError::InvalidConfig(format!(
            "代理地址解析失败 ({}): {err}",
            sanitize_raw_url_for_log(trimmed)
        ))
    })?;
    if parsed.host_str().is_none() {
        return Err(ExchangeError::InvalidConfig(format!(
            "代理地址缺少主机名: {}",
            sanitize_url_for_log(&parsed)
        )));
    }
    if parsed.port_or_known_default().is_none() {
        return Err(ExchangeError::InvalidConfig(format!(
            "代理地址缺少端口: {}",
            sanitize_url_for_log(&parsed)
        )));
    }

    Ok(parsed)
}

/// 从一组候选环境变量键中提取首个非空白值。
fn first_non_empty<F>(lookup: &F, keys: &[&str]) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    // 1. 顺序检查每个候选键，忽略空串或全空白字符串。
    for key in keys {
        if let Some(val) = lookup(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

/// 解析逗号分隔的 `NO_PROXY` 字符串为清洗后的规则列表。
fn parse_no_proxy_list(raw: &str) -> Vec<String> {
    // 1. 按逗号切分并过滤空项。
    raw.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

/// 去除 IPv6 字面量首尾方括号（例如 `[::1]` -> `::1`）。
fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host)
}

/// 判断单条 `NO_PROXY` 规则是否匹配给定小写主机名与可选端口。
fn matches_no_proxy_rule(rule: &str, target_host_lower: &str, target_port: Option<u16>) -> bool {
    // 1. 规范化规则文本并处理通配符 `*`。
    let trimmed = rule.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed == "*" {
        return true;
    }

    // 2. 分离规则中可能携带的端口（同时兼容 `[::1]:8080`、裸 IPv6 `::1` 与 `host:port`）。
    let (rule_host_raw, rule_port) = split_rule_host_port(trimmed);
    if let Some(expected_port) = rule_port
        && target_port != Some(expected_port)
    {
        return false;
    }

    let rule_host = strip_ipv6_brackets(rule_host_raw).to_ascii_lowercase();
    if rule_host.is_empty() {
        return false;
    }

    // 3. 处理 `.example.com` 形式的后缀规则或精确/子域名匹配（防 `evilbinance.com` 误匹配）。
    if let Some(suffix) = rule_host.strip_prefix('.') {
        if suffix.is_empty() {
            return false;
        }
        return target_host_lower == suffix || target_host_lower.ends_with(&format!(".{suffix}"));
    }

    target_host_lower == rule_host || target_host_lower.ends_with(&format!(".{rule_host}"))
}

/// 拆分 `NO_PROXY` 规则中的主机部分与可选端口号。
fn split_rule_host_port(rule: &str) -> (&str, Option<u16>) {
    // 1. 先处理带方括号的 IPv6 地址（如 `[::1]:8080` 或 `[::1]`）。
    if let Some(rest) = rule.strip_prefix('[') {
        if let Some((addr, after)) = rest.split_once(']') {
            if let Some(port_str) = after.strip_prefix(':')
                && let Ok(port) = port_str.parse::<u16>()
            {
                return (addr, Some(port));
            }
            return (addr, None);
        }
        return (rule, None);
    }

    // 2. 包含多个冒号视为裸 IPv6 地址（如 `::1`），不拆分端口。
    let colon_count = rule.bytes().filter(|&b| b == b':').count();
    if colon_count == 1
        && let Some((host, port_str)) = rule.split_once(':')
        && let Ok(port) = port_str.parse::<u16>()
    {
        return (host, Some(port));
    }

    (rule, None)
}

/// SplitMix64 确定性混合哈希（用于可复现的重连退避抖动）。
const fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn endpoints_presets_and_custom_validation_work() {
        let mainnet = BinanceEndpoints::mainnet();
        assert_eq!(mainnet.rest_base_url(), "https://fapi.binance.com");
        assert_eq!(mainnet.ws_base_url(), "wss://fstream.binance.com");

        let testnet = BinanceEndpoints::testnet();
        assert_eq!(testnet.rest_base_url(), "https://testnet.binancefuture.com");
        assert_eq!(testnet.ws_base_url(), "wss://fstream.binancefuture.com");

        let custom =
            BinanceEndpoints::custom("http://127.0.0.1:8080/", "ws://127.0.0.1:9090/").unwrap();
        assert_eq!(custom.rest_base_url(), "http://127.0.0.1:8080");
        assert_eq!(custom.ws_base_url(), "ws://127.0.0.1:9090");

        // 协议不匹配必须明确拒收。
        assert!(BinanceEndpoints::custom("ftp://127.0.0.1", "ws://127.0.0.1").is_err());
        assert!(BinanceEndpoints::custom("http://127.0.0.1", "https://127.0.0.1").is_err());
    }

    #[test]
    fn proxy_config_reads_uppercase_and_lowercase_env_and_matches_no_proxy() {
        // 1. 验证大写 HTTPS_PROXY / NO_PROXY（匹配本机 #4 实测环境）。
        let env_upper = HashMap::from([
            ("HTTPS_PROXY", "http://127.0.0.1:7897"),
            ("HTTP_PROXY", "http://127.0.0.1:7897"),
            (
                "NO_PROXY",
                "localhost,127.0.0.1,::1,.internal.local,10.0.0.2:8080",
            ),
        ]);
        let proxy = ProxyConfig::from_env_lookup(|k| env_upper.get(k).map(|v| (*v).to_owned()));

        let binance_wss =
            Url::parse("wss://fstream.binance.com/stream?streams=btcusdt@aggTrade").unwrap();
        let resolved = proxy.resolve_for_url(&binance_wss).unwrap().unwrap();
        assert_eq!(resolved.as_str(), "http://127.0.0.1:7897/");

        // 2. 验证 NO_PROXY 命中 localhost / 127.0.0.1 / ::1 / 后缀域名与带端口规则。
        assert!(
            proxy
                .resolve_for_url(&Url::parse("ws://127.0.0.1:9999/stream").unwrap())
                .unwrap()
                .is_none()
        );
        assert!(
            proxy
                .resolve_for_url(&Url::parse("http://localhost:8080/fapi/v1/depth").unwrap())
                .unwrap()
                .is_none()
        );
        assert!(
            proxy
                .resolve_for_url(&Url::parse("http://[::1]:8080/fapi/v1/depth").unwrap())
                .unwrap()
                .is_none()
        );
        assert!(
            proxy
                .resolve_for_url(&Url::parse("https://api.internal.local/v1").unwrap())
                .unwrap()
                .is_none()
        );
        assert!(
            proxy
                .resolve_for_url(&Url::parse("http://10.0.0.2:8080/test").unwrap())
                .unwrap()
                .is_none()
        );
        // 不同端口或非边界后缀不能误跳过代理。
        assert!(
            proxy
                .resolve_for_url(&Url::parse("http://10.0.0.2:9090/test").unwrap())
                .unwrap()
                .is_some()
        );
        assert!(
            proxy
                .resolve_for_url(&Url::parse("https://evilinternal.local/v1").unwrap())
                .unwrap()
                .is_some()
        );

        // 3. 验证小写环境变量回退读取。
        let env_lower = HashMap::from([
            ("https_proxy", "http://127.0.0.1:10809"),
            ("no_proxy", "binancefuture.com"),
        ]);
        let proxy_lower =
            ProxyConfig::from_env_lookup(|k| env_lower.get(k).map(|v| (*v).to_owned()));
        assert_eq!(
            proxy_lower
                .resolve_for_url(&Url::parse("https://fapi.binance.com").unwrap())
                .unwrap()
                .unwrap()
                .as_str(),
            "http://127.0.0.1:10809/"
        );
        assert!(
            proxy_lower
                .resolve_for_url(&Url::parse("wss://fstream.binancefuture.com/stream").unwrap())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn proxy_debug_redacts_credentials() {
        let proxy = ProxyConfig::explicit("http://alice:supersecret@127.0.0.1:7897").unwrap();
        let debug_text = format!("{proxy:?}");
        assert!(!debug_text.contains("supersecret"));
        assert!(!debug_text.contains("alice"));
        assert!(debug_text.contains("127.0.0.1:7897"));
    }

    #[test]
    fn market_stream_url_builds_combined_streams_without_duplicates() {
        let btc = Symbol::new("BTCUSDT").unwrap();
        let eth = Symbol::new("ETHUSDT").unwrap();
        let cfg = MarketStreamConfig::new(vec![btc.clone(), btc, eth])
            .with_endpoints(BinanceEndpoints::mainnet())
            .with_proxy(ProxyConfig::direct());

        let url = cfg.build_stream_url().unwrap();
        assert_eq!(
            url.as_str(),
            "wss://fstream.binance.com/stream?streams=btcusdt@depth@100ms/btcusdt@bookTicker/btcusdt@aggTrade/btcusdt@markPrice@1s/ethusdt@depth@100ms/ethusdt@bookTicker/ethusdt@aggTrade/ethusdt@markPrice@1s"
        );
    }

    #[test]
    fn reconnect_backoff_is_deterministic_and_bounded() {
        let backoff = ReconnectBackoffConfig {
            initial_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(2),
            multiplier: 2,
            jitter_ratio_bps: 2_000,
            jitter_seed: 42,
            max_retries: Some(5),
        };
        backoff.validate().unwrap();

        let d1_a = backoff.delay_for_attempt(1);
        let d1_b = backoff.delay_for_attempt(1);
        assert_eq!(d1_a, d1_b);
        assert!(d1_a >= Duration::from_millis(80) && d1_a <= Duration::from_millis(120));

        let d10 = backoff.delay_for_attempt(10);
        assert!(d10 <= backoff.max_delay);
        assert!(d10 >= Duration::from_millis(1_600));
    }
}
