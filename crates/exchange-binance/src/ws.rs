//! Binance USDT-M `fstream` WebSocket 行情流：显式 `TCP_NODELAY`、HTTP CONNECT 代理隧道与断线自动重连。

use std::fmt;

use bquant_core::MarketEvent;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{Duration, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use url::{Host, Url};

use crate::config::{MarketStreamConfig, sanitize_url_for_log};
use crate::error::ExchangeError;
use crate::parser::parse_fstream_bytes;
use crate::rest::{current_timestamp_ns, ensure_rustls_crypto_provider};

/// HTTP CONNECT 代理响应头最大字节限制，防止异常代理耗尽内存。
const MAX_PROXY_RESPONSE_BYTES: usize = 8 * 1024;
/// 优雅停机发送 WebSocket Close 帧的最大等待时长。
const GRACEFUL_CLOSE_TIMEOUT: Duration = Duration::from_millis(500);

/// WebSocket 行情流向上层引擎输出的结构化事件。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEvent {
    /// 成功建立（或重连恢复）WebSocket 行情连接。
    Connected {
        /// 建连尝试序号（首次成功为 1，每次重连递增）。
        attempt: u32,
        /// 已脱敏的订阅完整 URL。
        url: String,
    },
    /// 成功解析的 Binance USDT-M 公开市场事件。
    Market(MarketEvent),
    /// 建连失败、连接中断或读取超时（陈旧流判定）。
    Disconnected {
        /// 断开或建连失败原因说明。
        reason: String,
        /// 是否将在指数退避后继续自动重连。
        will_reconnect: bool,
    },
    /// 收到单条畸形或未知报文并被拒收（不中断健康连接，显式上报审计）。
    ParseError {
        /// 解析失败详情。
        reason: String,
    },
}

/// 后台行情流任务的控制与消费句柄。
#[derive(Debug)]
pub struct MarketStreamHandle {
    /// 有界事件接收端。
    rx: mpsc::Receiver<StreamEvent>,
    /// 优雅停机通知句柄。
    shutdown: StreamShutdownHandle,
}

impl MarketStreamHandle {
    /// 异步读取下一条行情流事件（后台任务退出且队列排空后返回 `None`）。
    pub async fn next_event(&mut self) -> Option<StreamEvent> {
        self.rx.recv().await
    }

    /// 获取有界接收端的可变引用（便于在 `tokio::select!` 中直接消费）。
    pub fn receiver_mut(&mut self) -> &mut mpsc::Receiver<StreamEvent> {
        &mut self.rx
    }

    /// 拆分为独立的事件接收端与停机控制句柄。
    #[must_use]
    pub fn split(self) -> (mpsc::Receiver<StreamEvent>, StreamShutdownHandle) {
        (self.rx, self.shutdown)
    }

    /// 触发优雅停机并等待后台行情流任务安全结束。
    pub async fn shutdown(self) -> Result<(), ExchangeError> {
        // 1. 先丢弃接收端前发出停机信号，让后台循环发送 Close 帧并退出。
        self.shutdown.request_shutdown();
        drop(self.rx);
        self.shutdown.wait().await
    }
}

/// 独立的优雅停机控制句柄。
#[derive(Debug)]
pub struct StreamShutdownHandle {
    /// 停机标志发送端。
    shutdown_tx: watch::Sender<bool>,
    /// 后台任务 JoinHandle。
    join_handle: JoinHandle<Result<(), ExchangeError>>,
}

impl StreamShutdownHandle {
    /// 发送非阻塞停机信号。
    pub fn request_shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    /// 等待后台任务退出并传播结果。
    pub async fn wait(self) -> Result<(), ExchangeError> {
        self.join_handle
            .await
            .map_err(|err| ExchangeError::WebSocket(format!("行情流后台任务异常终止: {err}")))?
    }
}

/// Binance USDT-M 公开行情 WebSocket 客户端（支持 HTTP CONNECT 隧道与自动重连）。
#[derive(Debug, Clone)]
pub struct BinanceMarketStream {
    /// 已通过校验的行情流配置。
    config: MarketStreamConfig,
    /// 预先构造完成的组合流订阅 URL。
    stream_url: Url,
}

impl BinanceMarketStream {
    /// 校验配置并创建公开行情流实例。
    pub fn new(config: MarketStreamConfig) -> Result<Self, ExchangeError> {
        // 1. 严格校验配置并预先构造完整的组合流 URL。
        let stream_url = config.build_stream_url()?;
        Ok(Self { config, stream_url })
    }

    /// 返回当前行情流配置引用。
    #[must_use]
    pub fn config(&self) -> &MarketStreamConfig {
        &self.config
    }

    /// 返回组合流订阅 URL 引用。
    #[must_use]
    pub fn stream_url(&self) -> &Url {
        &self.stream_url
    }

    /// 创建有界通道并在 Tokio 运行时上启动后台行情流任务。
    #[must_use]
    pub fn spawn(self) -> MarketStreamHandle {
        // 1. 严格创建有界 mpsc 事件通道与 watch 停机信号通道。
        let (tx, rx) = mpsc::channel(self.config.channel_capacity);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        // 2. 启动后台连接与重连循环任务。
        let join_handle = tokio::spawn(async move { self.run(tx, shutdown_rx).await });

        MarketStreamHandle {
            rx,
            shutdown: StreamShutdownHandle {
                shutdown_tx,
                join_handle,
            },
        }
    }

    /// 在调用方提供的有界通道与停机信号上运行行情流主循环。
    pub async fn run(
        self,
        tx: mpsc::Sender<StreamEvent>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), ExchangeError> {
        // 1. 确保 rustls ring 加密提供者已初始化。
        ensure_rustls_crypto_provider();

        let sanitized_url = sanitize_url_for_log(&self.stream_url);
        let mut total_attempts: u32 = 0;
        let mut reconnect_count: u32 = 0;
        let mut backoff_attempt: u32 = 0;

        // 2. 外层建连与自动重连循环。
        loop {
            if is_shutdown_requested(&shutdown) {
                return Ok(());
            }

            total_attempts = total_attempts.saturating_add(1);

            // 2.1 建立底层 TCP（TCP_NODELAY=true）、可选 HTTP CONNECT 隧道与 TLS/WS 握手。
            let connect_res = tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
                res = connect_ws_stream(&self.stream_url, &self.config) => res,
            };

            let disconnect_reason = match connect_res {
                Ok(mut ws) => {
                    // 建连成功：重置连续退避阶梯，向消费方发送 Connected 事件。
                    backoff_attempt = 0;
                    if !send_event_or_shutdown(
                        &tx,
                        &mut shutdown,
                        StreamEvent::Connected {
                            attempt: total_attempts,
                            url: sanitized_url.clone(),
                        },
                    )
                    .await
                    {
                        graceful_close_ws(&mut ws).await;
                        return Ok(());
                    }

                    // 2.2 进入单次会话收包循环，直到停机或发生断线/读超时。
                    match run_session_loop(&mut ws, self.config.read_timeout, &tx, &mut shutdown)
                        .await
                    {
                        SessionOutcome::ShutdownOrClosed => {
                            graceful_close_ws(&mut ws).await;
                            return Ok(());
                        }
                        SessionOutcome::Disconnected(reason) => reason,
                    }
                }
                Err(err) => err.to_string(),
            };

            // 2.3 判定是否满足重连配额并广播 Disconnected 事件。
            let can_reconnect = self
                .config
                .backoff
                .max_retries
                .is_none_or(|max| reconnect_count < max);

            if !send_event_or_shutdown(
                &tx,
                &mut shutdown,
                StreamEvent::Disconnected {
                    reason: disconnect_reason,
                    will_reconnect: can_reconnect,
                },
            )
            .await
            {
                return Ok(());
            }

            if !can_reconnect {
                return Ok(());
            }

            // 2.4 计算确定性指数退避 + 抖动时长，期间随时响应停机信号。
            reconnect_count = reconnect_count.saturating_add(1);
            backoff_attempt = backoff_attempt.saturating_add(1);
            let delay = self.config.backoff.delay_for_attempt(backoff_attempt);

            if !delay.is_zero() {
                tokio::select! {
                    biased;
                    _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
                    _ = tokio::time::sleep(delay) => {}
                }
            }
        }
    }
}

/// 统一封装明文（本地 Mock `ws://`）与 TLS（线上 `wss://`）WebSocket 流。
enum WsStream {
    Plain(Box<WebSocketStream<TcpStream>>),
    Tls(Box<WebSocketStream<MaybeTlsStream<TcpStream>>>),
}

impl WsStream {
    /// 读取下一条 WebSocket 协议帧。
    async fn next_message(
        &mut self,
    ) -> Option<Result<Message, tokio_tungstenite::tungstenite::Error>> {
        match self {
            Self::Plain(stream) => stream.next().await,
            Self::Tls(stream) => stream.next().await,
        }
    }

    /// 发送单条 WebSocket 协议帧（用于自动回复 Pong 或优雅 Close）。
    async fn send_message(
        &mut self,
        msg: Message,
    ) -> Result<(), tokio_tungstenite::tungstenite::Error> {
        match self {
            Self::Plain(stream) => stream.send(msg).await,
            Self::Tls(stream) => stream.send(msg).await,
        }
    }
}

impl fmt::Debug for WsStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plain(_) => f.write_str("WsStream::Plain"),
            Self::Tls(_) => f.write_str("WsStream::Tls"),
        }
    }
}

/// 单次 WebSocket 会话结束原因。
enum SessionOutcome {
    /// 外部请求停机或下游接收端已关闭。
    ShutdownOrClosed,
    /// 连接异常中断或读取超时，返回可读断开原因。
    Disconnected(String),
}

/// 在已建立的 WebSocket 连接上持续收包、自动回 Pong 并监测陈旧流超时。
async fn run_session_loop(
    ws: &mut WsStream,
    read_timeout: Duration,
    tx: &mpsc::Sender<StreamEvent>,
    shutdown: &mut watch::Receiver<bool>,
) -> SessionOutcome {
    loop {
        // 1. 并发等待停机信号或带陈旧超时的下一帧消息。
        let next_frame = tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown) => return SessionOutcome::ShutdownOrClosed,
            frame = timeout(read_timeout, ws.next_message()) => frame,
        };

        let frame = match next_frame {
            Ok(Some(Ok(msg))) => msg,
            Ok(Some(Err(err))) => {
                return SessionOutcome::Disconnected(format!("WebSocket 读取失败: {err}"));
            }
            Ok(None) => {
                return SessionOutcome::Disconnected("对端已关闭 WebSocket 连接".to_owned());
            }
            Err(_) => {
                return SessionOutcome::Disconnected(
                    ExchangeError::ReadTimeout(read_timeout).to_string(),
                );
            }
        };

        // 2. 按协议帧类型分派处理。
        match frame {
            Message::Text(text) => {
                if !handle_market_payload(text.as_bytes(), tx, shutdown).await {
                    return SessionOutcome::ShutdownOrClosed;
                }
            }
            Message::Binary(bin) => {
                if !handle_market_payload(&bin, tx, shutdown).await {
                    return SessionOutcome::ShutdownOrClosed;
                }
            }
            Message::Ping(payload) => {
                // 自动回复对端 Ping 帧，保持长连接活性。
                if let Err(err) = ws.send_message(Message::Pong(payload)).await {
                    return SessionOutcome::Disconnected(format!("发送 Pong 帧失败: {err}"));
                }
            }
            Message::Pong(_) | Message::Frame(_) => {}
            Message::Close(close_frame) => {
                let reason = close_frame.map_or_else(
                    || "服务端主动关闭连接".to_owned(),
                    |frame| format!("服务端关闭连接 ({}: {})", frame.code, frame.reason),
                );
                return SessionOutcome::Disconnected(reason);
            }
        }
    }
}

/// 解析单条行情载荷并通过有界通道发送，返回 `false` 表示应立即退出循环。
async fn handle_market_payload(
    raw: &[u8],
    tx: &mpsc::Sender<StreamEvent>,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    // 1. 记录本机收包纳秒时间戳。
    let recv_ts = match current_timestamp_ns() {
        Ok(ts) => ts,
        Err(err) => {
            return send_event_or_shutdown(
                tx,
                shutdown,
                StreamEvent::ParseError {
                    reason: err.to_string(),
                },
            )
            .await;
        }
    };

    // 2. 纯函数解析报文并补写精确的解析完成时间戳。
    let event = match parse_fstream_bytes(raw, recv_ts, recv_ts) {
        Ok(mut market_event) => {
            if let Ok(parse_done_ts) = current_timestamp_ns() {
                market_event.trace_mut().parse_done_ts = Some(parse_done_ts);
            }
            StreamEvent::Market(market_event)
        }
        Err(err) => StreamEvent::ParseError {
            reason: err.to_string(),
        },
    };

    send_event_or_shutdown(tx, shutdown, event).await
}

/// 尝试发送 WebSocket Close 帧（带短超时，避免断网停机时挂起）。
async fn graceful_close_ws(ws: &mut WsStream) {
    let _ = timeout(
        GRACEFUL_CLOSE_TIMEOUT,
        ws.send_message(Message::Close(None)),
    )
    .await;
}

/// 建立单次 WebSocket 连接：支持直连与 HTTP CONNECT 代理隧道，且显式设置 `TCP_NODELAY`。
async fn connect_ws_stream(
    stream_url: &Url,
    config: &MarketStreamConfig,
) -> Result<WsStream, ExchangeError> {
    // 1. 提取目标主机名与端口（wss 默认 443，ws 默认 80）。
    let target_authority = format_authority(stream_url)?;
    let target_port = stream_url.port_or_known_default().ok_or_else(|| {
        ExchangeError::InvalidConfig(format!(
            "WebSocket URL 缺少端口: {}",
            sanitize_url_for_log(stream_url)
        ))
    })?;
    let target_host = stream_url.host_str().ok_or_else(|| {
        ExchangeError::InvalidConfig(format!(
            "WebSocket URL 缺少主机名: {}",
            sanitize_url_for_log(stream_url)
        ))
    })?;
    let connect_host = target_host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(target_host);

    // 2. 按 ProxyConfig 与 NO_PROXY 规则判定走代理隧道还是直连，并对底层 TCP 显式开启 TCP_NODELAY。
    let proxy_opt = config.proxy.resolve_for_url(stream_url)?;
    let tcp = if let Some(proxy_url) = proxy_opt {
        connect_via_http_proxy(&proxy_url, &target_authority, config.connect_timeout).await?
    } else {
        connect_tcp_nodelay(connect_host, target_port, config.connect_timeout).await?
    };

    // 3. 按协议执行明文 WS（`ws://`）或 TLS WS（`wss://`）握手升级。
    match stream_url.scheme() {
        "wss" => {
            let (ws, _resp) = timeout(
                config.connect_timeout,
                tokio_tungstenite::client_async_tls_with_config(
                    stream_url.as_str(),
                    tcp,
                    None,
                    None,
                ),
            )
            .await
            .map_err(|_| ExchangeError::Tls("TLS/WebSocket 握手超时".to_owned()))?
            .map_err(|err| ExchangeError::WebSocket(format!("WSS 握手失败: {err}")))?;
            Ok(WsStream::Tls(Box::new(ws)))
        }
        "ws" => {
            let (ws, _resp) = timeout(
                config.connect_timeout,
                tokio_tungstenite::client_async(stream_url.as_str(), tcp),
            )
            .await
            .map_err(|_| ExchangeError::WebSocket("明文 WebSocket 握手超时".to_owned()))?
            .map_err(|err| ExchangeError::WebSocket(format!("WS 握手失败: {err}")))?;
            Ok(WsStream::Plain(Box::new(ws)))
        }
        other => Err(ExchangeError::InvalidConfig(format!(
            "不支持的 WebSocket 协议 `{other}`"
        ))),
    }
}

/// 建立 TCP 连接并强制开启 `TCP_NODELAY`（消除 Nagle 延迟）。
async fn connect_tcp_nodelay(
    host: &str,
    port: u16,
    connect_timeout: Duration,
) -> Result<TcpStream, ExchangeError> {
    // 1. 带超时建立底层 TCP 连接。
    let tcp = timeout(connect_timeout, TcpStream::connect((host, port)))
        .await
        .map_err(|_| ExchangeError::Network(format!("TCP 连接 {host}:{port} 超时")))?
        .map_err(|err| ExchangeError::Network(format!("TCP 连接 {host}:{port} 失败: {err}")))?;

    // 2. 显式开启 TCP_NODELAY（AGENTS.md 热路径硬性红线）。
    tcp.set_nodelay(true)
        .map_err(|err| ExchangeError::Network(format!("设置 TCP_NODELAY 失败: {err}")))?;

    Ok(tcp)
}

/// 连接 HTTP 代理并执行 HTTP CONNECT 隧道握手（绝不预读后续字节，确保零字节丢失）。
pub(crate) async fn connect_via_http_proxy(
    proxy_url: &Url,
    target_authority: &str,
    connect_timeout: Duration,
) -> Result<TcpStream, ExchangeError> {
    let proxy_label = sanitize_url_for_log(proxy_url);

    // 1. 仅允许 HTTP 协议代理执行 CONNECT 隧道（显式报错拒绝不支持的协议，不静默降级）。
    if proxy_url.scheme() != "http" {
        return Err(ExchangeError::ProxyTunnel {
            proxy: proxy_label,
            status_line: String::new(),
            detail: format!(
                "WebSocket 隧道当前仅支持 http:// 代理（HTTP CONNECT），实际为 `{}`",
                proxy_url.scheme()
            ),
        });
    }

    let proxy_host_raw = proxy_url
        .host_str()
        .ok_or_else(|| ExchangeError::ProxyTunnel {
            proxy: proxy_label.clone(),
            status_line: String::new(),
            detail: "代理 URL 缺少主机名".to_owned(),
        })?;
    let proxy_host = proxy_host_raw
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(proxy_host_raw);
    let proxy_port =
        proxy_url
            .port_or_known_default()
            .ok_or_else(|| ExchangeError::ProxyTunnel {
                proxy: proxy_label.clone(),
                status_line: String::new(),
                detail: "代理 URL 缺少端口".to_owned(),
            })?;

    // 2. 连接代理服务器并显式开启 TCP_NODELAY。
    let mut tcp = connect_tcp_nodelay(proxy_host, proxy_port, connect_timeout).await?;

    // 3. 构造标准 HTTP CONNECT 请求（如有代理凭据则附加 Basic 鉴权头，且绝不记录日志）。
    let mut request = format!(
        "CONNECT {target_authority} HTTP/1.1\r\nHost: {target_authority}\r\nProxy-Connection: Keep-Alive\r\n"
    );
    if !proxy_url.username().is_empty() || proxy_url.password().is_some() {
        let credentials = format!(
            "{}:{}",
            proxy_url.username(),
            proxy_url.password().unwrap_or("")
        );
        let encoded = encode_base64(credentials.as_bytes());
        request.push_str("Proxy-Authorization: Basic ");
        request.push_str(&encoded);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");

    // 4. 在建连超时预算内写入 CONNECT 请求并逐字节读取响应头至 `\r\n\r\n`。
    timeout(connect_timeout, async {
        tcp.write_all(request.as_bytes())
            .await
            .map_err(|err| ExchangeError::ProxyTunnel {
                proxy: proxy_label.clone(),
                status_line: String::new(),
                detail: format!("写入 CONNECT 请求失败: {err}"),
            })?;
        tcp.flush()
            .await
            .map_err(|err| ExchangeError::ProxyTunnel {
                proxy: proxy_label.clone(),
                status_line: String::new(),
                detail: format!("刷新 CONNECT 请求失败: {err}"),
            })?;

        let response_header = read_http_header_exact(&mut tcp, &proxy_label).await?;
        validate_connect_response(&response_header, &proxy_label)
    })
    .await
    .map_err(|_| ExchangeError::ProxyTunnel {
        proxy: proxy_label,
        status_line: String::new(),
        detail: "HTTP CONNECT 隧道握手超时".to_owned(),
    })??;

    Ok(tcp)
}

/// 逐字节读取代理响应头直到 `\r\n\r\n`，确保不预读后续任何 TLS/WS 字节。
async fn read_http_header_exact(
    tcp: &mut TcpStream,
    proxy_label: &str,
) -> Result<String, ExchangeError> {
    // 1. 预分配小型响应头缓冲并按单字节循环读取，避免多读后续 TLS/WS 首包。
    let mut buf = Vec::with_capacity(256);
    let mut byte = [0u8; 1];

    loop {
        let read_n = tcp
            .read(&mut byte)
            .await
            .map_err(|err| ExchangeError::ProxyTunnel {
                proxy: proxy_label.to_owned(),
                status_line: String::new(),
                detail: format!("读取 CONNECT 响应失败: {err}"),
            })?;
        if read_n == 0 {
            return Err(ExchangeError::ProxyTunnel {
                proxy: proxy_label.to_owned(),
                status_line: String::new(),
                detail: "代理在完成 CONNECT 握手前关闭连接".to_owned(),
            });
        }

        // 2. 追加入缓冲，命中 `\r\n\r\n` 立即停止并强制校验响应头最大长度。
        buf.push(byte[0]);
        if buf.ends_with(b"\r\n\r\n") {
            break;
        }
        if buf.len() >= MAX_PROXY_RESPONSE_BYTES {
            return Err(ExchangeError::ProxyTunnel {
                proxy: proxy_label.to_owned(),
                status_line: String::new(),
                detail: format!("代理响应头超过最大限制 {MAX_PROXY_RESPONSE_BYTES} 字节"),
            });
        }
    }

    Ok(String::from_utf8_lossy(&buf).into_owned())
}

/// 校验 HTTP CONNECT 响应状态行必须为 `HTTP/1.x 200`。
fn validate_connect_response(header: &str, proxy_label: &str) -> Result<(), ExchangeError> {
    // 1. 提取首行状态行。
    let status_line = header.lines().next().unwrap_or("").trim();
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or("");
    let status_code = parts.next().unwrap_or("");

    // 2. 校验协议前缀与 200 状态码。
    if (version == "HTTP/1.1" || version == "HTTP/1.0") && status_code == "200" {
        return Ok(());
    }

    Err(ExchangeError::ProxyTunnel {
        proxy: proxy_label.to_owned(),
        status_line: status_line.to_owned(),
        detail: "代理拒绝建立 CONNECT 隧道".to_owned(),
    })
}

/// 格式化用于 HTTP CONNECT 的 `host:port`（兼容 IPv6 方括号）。
fn format_authority(url: &Url) -> Result<String, ExchangeError> {
    // 1. 提取必填端口与主机名，缺失时显式报错。
    let port = url.port_or_known_default().ok_or_else(|| {
        ExchangeError::InvalidConfig(format!("URL 缺少端口: {}", sanitize_url_for_log(url)))
    })?;
    let host = url.host().ok_or_else(|| {
        ExchangeError::InvalidConfig(format!("URL 缺少主机名: {}", sanitize_url_for_log(url)))
    })?;

    // 2. 按 IPv6/IPv4/域名类型规范拼接 authority 字符串。
    let authority = match host {
        Host::Ipv6(addr) => format!("[{addr}]:{port}"),
        Host::Ipv4(addr) => format!("{addr}:{port}"),
        Host::Domain(domain) => format!("{domain}:{port}"),
    };
    Ok(authority)
}

/// 标准 RFC 4648 Base64 编码（用于可选 HTTP Proxy Basic 认证，零额外依赖）。
fn encode_base64(input: &[u8]) -> String {
    // 1. 初始化编码表并按 3 字节一组预分配输出容量。
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);

    // 2. 逐组将 24 bit 拆分为 4 个 6 bit Base64 字符，不足部分补 `=`。
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let triple = (b0 << 16) | (b1 << 8) | b2;

        out.push(char::from(TABLE[((triple >> 18) & 0x3F) as usize]));
        out.push(char::from(TABLE[((triple >> 12) & 0x3F) as usize]));
        if chunk.len() > 1 {
            out.push(char::from(TABLE[((triple >> 6) & 0x3F) as usize]));
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(char::from(TABLE[(triple & 0x3F) as usize]));
        } else {
            out.push('=');
        }
    }

    out
}

/// 检查当前停机标志是否已被触发。
fn is_shutdown_requested(shutdown: &watch::Receiver<bool>) -> bool {
    *shutdown.borrow()
}

/// 异步等待停机标志变为 `true`（发送端被丢弃同样视为停机）。
async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

/// 在停机信号保护下向有界通道发送事件（防止通道满时阻断停机）。
async fn send_event_or_shutdown(
    tx: &mpsc::Sender<StreamEvent>,
    shutdown: &mut watch::Receiver<bool>,
    event: StreamEvent,
) -> bool {
    tokio::select! {
        biased;
        _ = wait_for_shutdown(shutdown) => false,
        res = tx.send(event) => res.is_ok(),
    }
}

#[cfg(test)]
mod tests {
    use bquant_core::{Side, Symbol};
    use tokio::net::TcpListener;

    use crate::config::{BinanceEndpoints, MarketStreamKind, ProxyConfig, ReconnectBackoffConfig};

    use super::*;

    #[tokio::test]
    async fn ws_stream_receives_all_four_events_handles_ping_and_auto_reconnects() {
        // 1. 启动本地回环 Mock WS 服务端：
        //    第 1 次连接：发 Ping + 4 类市场事件 + 1 条畸形消息 -> 服务端主动断连；
        //    第 2 次连接（验证客户端自动重连）：再发 1 条 aggTrade -> 等待客户端关闭。
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = listener.local_addr().unwrap();

        let server_task = tokio::spawn(async move {
            // 会话 1
            let (tcp1, _) = listener.accept().await.unwrap();
            let mut ws1 = tokio_tungstenite::accept_async(tcp1).await.unwrap();

            // 发送 Ping 并验证客户端自动回复 Pong。
            ws1.send(Message::Ping(bytes::Bytes::from_static(b"hb-1")))
                .await
                .unwrap();
            let pong = timeout(Duration::from_secs(2), ws1.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(pong, Message::Pong(bytes::Bytes::from_static(b"hb-1")));

            // 推送 4 类 USDT-M 公开流事件与 1 条非法报文。
            let messages = [
                r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000000010,"s":"BTCUSDT","U":101,"u":102,"pu":100,"b":[["95000.1","1.5"]],"a":[["95000.2","2.0"]]}}"#,
                r#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":103,"E":1700000000020,"s":"BTCUSDT","b":"95000.1","B":"1.5","a":"95000.2","A":"2.0"}}"#,
                r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1700000000030,"a":9001,"s":"BTCUSDT","p":"95000.2","q":"0.25","m":false}}"#,
                r#"{"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","E":1700000000040,"s":"BTCUSDT","p":"95000.15","i":"95000.05","r":"0.0001","T":1700006400000}}"#,
                r#"{"stream":"btcusdt@unknown","data":{"e":"kline","E":1700000000050,"s":"BTCUSDT"}}"#,
            ];
            for msg in messages {
                ws1.send(Message::Text(msg.into())).await.unwrap();
            }
            // 服务端主动断开，触发客户端自动重连。
            let _ = ws1.close(None).await;
            drop(ws1);

            // 会话 2（验证自动重连成功并继续推包）
            let (tcp2, _) = timeout(Duration::from_secs(3), listener.accept())
                .await
                .unwrap()
                .unwrap();
            let mut ws2 = tokio_tungstenite::accept_async(tcp2).await.unwrap();
            let post_reconnect = r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1700000000090,"a":9002,"s":"BTCUSDT","p":"95001.0","q":"0.50","m":true}}"#;
            ws2.send(Message::Text(post_reconnect.into()))
                .await
                .unwrap();

            // 保持会话直到客户端优雅停机。
            let _ = timeout(Duration::from_secs(2), ws2.next()).await;
        });

        // 2. 启动客户端（显式直连、极短重连退避）。
        let endpoints =
            BinanceEndpoints::custom("http://127.0.0.1:1", format!("ws://{ws_addr}")).unwrap();
        let cfg = MarketStreamConfig::new(vec![Symbol::new("BTCUSDT").unwrap()])
            .with_endpoints(endpoints)
            .with_proxy(ProxyConfig::direct())
            .with_channel_capacity(64)
            .with_connect_timeout(Duration::from_secs(2))
            .with_read_timeout(Duration::from_secs(2))
            .with_backoff(ReconnectBackoffConfig {
                initial_delay: Duration::from_millis(20),
                max_delay: Duration::from_millis(100),
                multiplier: 2,
                jitter_ratio_bps: 0,
                jitter_seed: 1,
                max_retries: Some(3),
            });

        let mut handle = BinanceMarketStream::new(cfg).unwrap().spawn();

        // 3. 逐条断言会话 1 的 Connected + 4 类事件 + ParseError + Disconnected + 会话 2 重连收包。
        assert!(matches!(
            timeout(Duration::from_secs(2), handle.next_event())
                .await
                .unwrap()
                .unwrap(),
            StreamEvent::Connected { attempt: 1, .. }
        ));
        assert!(matches!(
            handle.next_event().await.unwrap(),
            StreamEvent::Market(MarketEvent::DepthDelta(_))
        ));
        assert!(matches!(
            handle.next_event().await.unwrap(),
            StreamEvent::Market(MarketEvent::BookTicker(_))
        ));
        assert!(matches!(
            handle.next_event().await.unwrap(),
            StreamEvent::Market(MarketEvent::AggTrade(ref t)) if t.agg_trade_id == 9001 && t.taker_side == Side::Buy
        ));
        assert!(matches!(
            handle.next_event().await.unwrap(),
            StreamEvent::Market(MarketEvent::MarkPrice(_))
        ));
        assert!(matches!(
            handle.next_event().await.unwrap(),
            StreamEvent::ParseError { .. }
        ));
        assert!(matches!(
            handle.next_event().await.unwrap(),
            StreamEvent::Disconnected {
                will_reconnect: true,
                ..
            }
        ));
        assert!(matches!(
            timeout(Duration::from_secs(2), handle.next_event())
                .await
                .unwrap()
                .unwrap(),
            StreamEvent::Connected { attempt: 2, .. }
        ));
        assert!(matches!(
            handle.next_event().await.unwrap(),
            StreamEvent::Market(MarketEvent::AggTrade(ref t)) if t.agg_trade_id == 9002 && t.taker_side == Side::Sell
        ));

        // 4. 触发优雅停机并等待服务端与客户端全部干净结束。
        handle.shutdown().await.unwrap();
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn ws_stream_connects_through_http_connect_proxy_tunnel() {
        // 1. 启动本地回环目标 Mock WS 服务端。
        let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = ws_listener.local_addr().unwrap();
        let ws_server = tokio::spawn(async move {
            let (tcp, _) = ws_listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let msg = r#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":77,"E":1700000000000,"s":"BTCUSDT","b":"100.1","B":"1.0","a":"100.2","A":"2.0"}}"#;
            ws.send(Message::Text(msg.into())).await.unwrap();
            let _ = timeout(Duration::from_secs(2), ws.next()).await;
        });

        // 2. 启动本地回环 Mock HTTP CONNECT 代理，校验 CONNECT 握手并透明双向转发字节流。
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let expected_connect = format!("CONNECT {ws_addr} HTTP/1.1");
        let proxy_server = tokio::spawn(async move {
            let (mut client_tcp, _) = proxy_listener.accept().await.unwrap();
            let mut header_buf = Vec::new();
            let mut b = [0u8; 1];
            while !header_buf.ends_with(b"\r\n\r\n") {
                client_tcp.read_exact(&mut b).await.unwrap();
                header_buf.push(b[0]);
            }
            let header_str = String::from_utf8_lossy(&header_buf);
            assert!(
                header_str.starts_with(&expected_connect),
                "收到非预期 CONNECT 握手: {header_str}"
            );

            let mut upstream = TcpStream::connect(ws_addr).await.unwrap();
            client_tcp
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let _ = tokio::io::copy_bidirectional(&mut client_tcp, &mut upstream).await;
        });

        // 3. 配置客户端显式走本地 Mock HTTP CONNECT 代理连接本地 WS 服务端。
        let endpoints =
            BinanceEndpoints::custom("http://127.0.0.1:1", format!("ws://{ws_addr}")).unwrap();
        let proxy = ProxyConfig::explicit(format!("http://{proxy_addr}")).unwrap();
        let cfg = MarketStreamConfig::new(vec![Symbol::new("BTCUSDT").unwrap()])
            .with_endpoints(endpoints)
            .with_proxy(proxy)
            .with_streams(vec![MarketStreamKind::BookTicker])
            .with_connect_timeout(Duration::from_secs(2))
            .with_read_timeout(Duration::from_secs(2))
            .with_backoff(ReconnectBackoffConfig {
                max_retries: Some(0),
                ..ReconnectBackoffConfig::default()
            });

        let mut handle = BinanceMarketStream::new(cfg).unwrap().spawn();
        assert!(matches!(
            timeout(Duration::from_secs(2), handle.next_event())
                .await
                .unwrap()
                .unwrap(),
            StreamEvent::Connected { attempt: 1, .. }
        ));
        assert!(matches!(
            timeout(Duration::from_secs(2), handle.next_event())
                .await
                .unwrap()
                .unwrap(),
            StreamEvent::Market(MarketEvent::BookTicker(ref bt)) if bt.update_id == 77
        ));

        handle.shutdown().await.unwrap();
        ws_server.await.unwrap();
        proxy_server.await.unwrap();
    }

    #[tokio::test]
    async fn ws_stream_triggers_read_timeout_on_stale_connection() {
        // 1. 服务端建连后静默不发任何帧，验证客户端读超时陈旧判定。
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws_addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let _ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
        });

        let endpoints =
            BinanceEndpoints::custom("http://127.0.0.1:1", format!("ws://{ws_addr}")).unwrap();
        let cfg = MarketStreamConfig::new(vec![Symbol::new("BTCUSDT").unwrap()])
            .with_endpoints(endpoints)
            .with_proxy(ProxyConfig::direct())
            .with_connect_timeout(Duration::from_secs(2))
            .with_read_timeout(Duration::from_millis(80))
            .with_backoff(ReconnectBackoffConfig {
                initial_delay: Duration::from_millis(10),
                max_delay: Duration::from_millis(20),
                multiplier: 1,
                jitter_ratio_bps: 0,
                jitter_seed: 1,
                max_retries: Some(0),
            });

        let mut handle = BinanceMarketStream::new(cfg).unwrap().spawn();
        assert!(matches!(
            handle.next_event().await.unwrap(),
            StreamEvent::Connected { attempt: 1, .. }
        ));
        let disconnected = timeout(Duration::from_secs(2), handle.next_event())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            disconnected,
            StreamEvent::Disconnected {
                will_reconnect: false,
                ref reason
            } if reason.contains("读取超时")
        ));

        handle.shutdown().await.unwrap();
        server_task.await.unwrap();
    }

    #[test]
    fn http_connect_rejects_non_200_proxy_status() {
        let err = validate_connect_response(
            "HTTP/1.1 407 Proxy Authentication Required\r\n\r\n",
            "http://127.0.0.1:7897/",
        )
        .unwrap_err();
        assert!(matches!(
            err,
            ExchangeError::ProxyTunnel {
                ref status_line,
                ..
            } if status_line.contains("407")
        ));
    }

    #[test]
    fn base64_encoder_matches_rfc4648_vectors() {
        assert_eq!(encode_base64(b""), "");
        assert_eq!(encode_base64(b"f"), "Zg==");
        assert_eq!(encode_base64(b"fo"), "Zm8=");
        assert_eq!(encode_base64(b"foo"), "Zm9v");
        assert_eq!(encode_base64(b"user:pass"), "dXNlcjpwYXNz");
    }

    #[tokio::test]
    async fn http_connect_proxy_sends_basic_auth_and_redacts_secret_on_407() {
        // 1. 启动返回 407 的本地 Mock 代理并校验客户端发送了正确的 Basic 认证头。
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        let proxy_server = tokio::spawn(async move {
            let (mut tcp, _) = proxy_listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut b = [0u8; 1];
            while !buf.ends_with(b"\r\n\r\n") {
                tcp.read_exact(&mut b).await.unwrap();
                buf.push(b[0]);
            }
            let req = String::from_utf8_lossy(&buf);
            assert!(req.contains("Proxy-Authorization: Basic dXNlcjpzZWNyZXQ=\r\n"));
            tcp.write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
                .await
                .unwrap();
        });

        let proxy_url = Url::parse(&format!("http://user:secret@{proxy_addr}")).unwrap();
        let err = connect_via_http_proxy(
            &proxy_url,
            "fstream.binance.com:443",
            Duration::from_secs(2),
        )
        .await
        .unwrap_err();

        // 2. 错误信息必须包含 407 状态行，且绝对不能泄露代理明文密码。
        let msg = err.to_string();
        assert!(msg.contains("407"));
        assert!(!msg.contains("secret"));
        assert!(!msg.contains("dXNlcjpzZWNyZXQ="));

        proxy_server.await.unwrap();
    }
}
