//! Binance USDT-M 协议适配器错误定义（显式分类，禁止静默降级）。

use std::time::Duration;

use bquant_core::CoreError;
use thiserror::Error;

/// `bquant-exchange-binance` 统一错误枚举。
#[derive(Debug, Error)]
pub enum ExchangeError {
    /// 端点、代理、订阅或重连退避配置不合法。
    #[error("无效配置: {0}")]
    InvalidConfig(String),

    /// `/fapi/v1/depth` 请求参数 `limit` 不在 Binance 允许集合内。
    #[error("非法的深度快照 limit={0}，仅允许 [5, 10, 20, 50, 100, 500, 1000]")]
    InvalidDepthLimit(u16),

    /// 底层 TCP / HTTP 网络或 I/O 失败。
    #[error("网络通信失败: {0}")]
    Network(String),

    /// TLS 引擎初始化或安全握手失败。
    #[error("TLS 握手或初始化失败: {0}")]
    Tls(String),

    /// HTTP CONNECT 代理隧道建连或握手失败。
    #[error("代理隧道失败 ({proxy}) [{status_line}]: {detail}")]
    ProxyTunnel {
        /// 已脱敏的代理端点标识（不含认证凭据）。
        proxy: String,
        /// 代理返回的 HTTP 状态行（未收到响应时为空或占位说明）。
        status_line: String,
        /// 具体失败原因。
        detail: String,
    },

    /// 触发 Binance 限流（HTTP 429）或 IP 封禁（HTTP 418）。
    #[error(
        "触发 Binance 限流/封禁 HTTP {status} (retry_after={retry_after_secs:?}s, used_weight_1m={used_weight_1m:?}): {body}"
    )]
    RateLimited {
        /// HTTP 状态码（429 或 418）。
        status: u16,
        /// 响应头 `Retry-After` 建议等待秒数（如有）。
        retry_after_secs: Option<u64>,
        /// 响应头 `X-MBX-USED-WEIGHT-1M` 已用权重（如有）。
        used_weight_1m: Option<u32>,
        /// 截断后的错误响应正文。
        body: String,
    },

    /// 其他非 2xx HTTP 状态码错误。
    #[error("HTTP 请求失败，状态码 {status}: {body}")]
    HttpStatus {
        /// 实际 HTTP 状态码。
        status: u16,
        /// 截断后的错误响应正文。
        body: String,
    },

    /// WebSocket 升级握手或协议帧读写失败。
    #[error("WebSocket 协议错误: {0}")]
    WebSocket(String),

    /// 行情流读取超时（触发陈旧流断线判定）。
    #[error("行情流读取超时（{0:?}），判定为陈旧连接")]
    ReadTimeout(Duration),

    /// JSON 反序列化失败。
    #[error("JSON 解析失败 ({context}): {source}")]
    JsonParse {
        /// 解析上下文标识。
        context: &'static str,
        /// 底层 `serde_json` 错误。
        #[source]
        source: serde_json::Error,
    },

    /// 定点小数字段格式非法（严禁降级为 `f64`）。
    #[error("非法定点小数字段 `{field}`: `{raw}`")]
    InvalidDecimal {
        /// 异常字段名。
        field: &'static str,
        /// 原始字符串内容。
        raw: String,
    },

    /// 数值范围或语义不合法（例如负数量、零价格、反转的 `U > u` 或缺失必填字段）。
    #[error("非法数值或必填字段 `{field}`: {detail}")]
    InvalidNumber {
        /// 异常字段名。
        field: &'static str,
        /// 详细错误说明。
        detail: String,
    },

    /// 交易对在 `exchangeInfo` 中的过滤器配置缺失或不合法。
    #[error("合约过滤器不合法 ({symbol}): {detail}")]
    InvalidExchangeFilter {
        /// 异常合约名。
        symbol: String,
        /// 具体过滤器错误。
        detail: String,
    },

    /// 指定交易对在 `exchangeInfo` 永续合约列表中不存在。
    #[error("未找到永续合约交易对: {0}")]
    SymbolNotFound(String),

    /// 收到未知或不支持的 `fstream` 事件类型。
    #[error("未知的 Binance fstream 事件类型: {event_type}")]
    UnknownStream {
        /// 原始事件类型或流标识。
        event_type: String,
    },

    /// 底层核心领域校验失败。
    #[error(transparent)]
    Core(#[from] CoreError),

    /// 下游事件通道已关闭。
    #[error("下游事件通道已关闭")]
    ChannelClosed,
}
