//! Binance USDT-M REST (`fapi`) 客户端：拉取 `exchangeInfo`、深度快照与限流权重追踪。

use std::fmt;
use std::sync::Once;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bquant_core::{DepthSnapshotEvent, Symbol, TimestampNs};
use reqwest::header::HeaderMap;
use reqwest::{Client, NoProxy, Proxy, StatusCode};

use crate::config::{
    BinanceEndpoints, ProxyConfig, RestClientConfig, parse_proxy_url, sanitize_raw_url_for_log,
};
use crate::error::ExchangeError;
use crate::parser::{ExchangeInfo, SymbolExchangeInfo, parse_depth_snapshot, parse_exchange_info};

/// Binance USDT-M `/fapi/v1/depth` 允许的 `limit` 枚举白名单。
pub const ALLOWED_DEPTH_LIMITS: [u16; 7] = [5, 10, 20, 50, 100, 500, 1000];

/// 错误响应正文日志/报错最大保留字节数，防止超大异常页污染内存与日志。
const MAX_ERROR_BODY_BYTES: usize = 512;

/// 安全一次性安装 `rustls` 的 `ring` 默认加密提供者（多线程并发调用绝对幂等）。
pub(crate) fn ensure_rustls_crypto_provider() {
    static INIT: Once = Once::new();
    INIT.call_once(|| {
        // 1. 仅在全局尚未安装默认 CryptoProvider 时安装 `ring`，避免与其他组件冲突；
        //    工作区 rustls 统一启用 `ring` 后端以与 reqwest 保持一致，因此局部放行弃用提示。
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            #[allow(deprecated)]
            let provider = rustls::crypto::ring::default_provider();
            let _ = provider.install_default();
        }
    });
}

/// 采集当前本机 UTC 纳秒时间戳（防溢出，禁止 `.unwrap()`）。
pub(crate) fn current_timestamp_ns() -> Result<TimestampNs, ExchangeError> {
    // 1. 读取系统时钟相对 UNIX_EPOCH 的偏移时长。
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|err| ExchangeError::InvalidNumber {
            field: "system_clock",
            detail: format!("系统时钟早于 UNIX_EPOCH: {err}"),
        })?;

    // 2. 安全转换为 i64 纳秒时间戳。
    let nanos = i64::try_from(duration.as_nanos()).map_err(|_| ExchangeError::InvalidNumber {
        field: "system_clock",
        detail: "本地纳秒时间戳超出 i64 范围".to_owned(),
    })?;

    Ok(TimestampNs(nanos))
}

/// Binance USDT-M `fapi` 公开 REST 客户端。
pub struct BinanceRestClient {
    /// 底层异步 HTTP 客户端（已注入 rustls、超时与显式代理规则）。
    http: Client,
    /// REST/WS 端点配置。
    endpoints: BinanceEndpoints,
    /// 代理配置（仅用于调试脱敏展示）。
    proxy: ProxyConfig,
    /// 最近一次响应头 `X-MBX-USED-WEIGHT-1M` 记录的一分钟已用权重。
    used_weight_1m: AtomicU32,
}

impl BinanceRestClient {
    /// 按完整配置构造 REST 客户端。
    pub fn new(config: RestClientConfig) -> Result<Self, ExchangeError> {
        // 1. 校验配置合法性并确保 rustls ring 加密提供者已初始化。
        config.validate()?;
        ensure_rustls_crypto_provider();

        // 2. 构造 reqwest 客户端：先清空隐式系统代理，再严格按 ProxyConfig 装配代理与 NO_PROXY。
        let mut builder = Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.request_timeout)
            .tcp_nodelay(true)
            .no_proxy();

        let no_proxy_rule = if config.proxy.no_proxy().is_empty() {
            None
        } else {
            NoProxy::from_string(&config.proxy.no_proxy().join(","))
        };

        // 3. 与 ws.rs 共用同一套代理 URL 归一化（兼容无 `http://` 前缀的 `host:port` 配置）。
        if let Some(https_raw) = config.proxy.https_proxy() {
            let parsed = parse_proxy_url(https_raw)?;
            let mut proxy = Proxy::https(parsed.as_str()).map_err(|err| {
                ExchangeError::InvalidConfig(format!(
                    "构造 HTTPS 代理失败 ({}): {err}",
                    sanitize_raw_url_for_log(https_raw)
                ))
            })?;
            if let Some(ref np) = no_proxy_rule {
                proxy = proxy.no_proxy(Some(np.clone()));
            }
            builder = builder.proxy(proxy);
        }

        if let Some(http_raw) = config.proxy.http_proxy() {
            let parsed = parse_proxy_url(http_raw)?;
            let mut proxy = Proxy::http(parsed.as_str()).map_err(|err| {
                ExchangeError::InvalidConfig(format!(
                    "构造 HTTP 代理失败 ({}): {err}",
                    sanitize_raw_url_for_log(http_raw)
                ))
            })?;
            if let Some(ref np) = no_proxy_rule {
                proxy = proxy.no_proxy(Some(np.clone()));
            }
            builder = builder.proxy(proxy);
        }

        let http = builder
            .build()
            .map_err(|err| ExchangeError::Tls(format!("初始化 reqwest 客户端失败: {err}")))?;

        Ok(Self {
            http,
            endpoints: config.endpoints,
            proxy: config.proxy,
            used_weight_1m: AtomicU32::new(0),
        })
    }

    /// 使用端点与代理配置快捷构造 REST 客户端（沿用默认超时）。
    pub fn with_endpoints(
        endpoints: BinanceEndpoints,
        proxy: ProxyConfig,
    ) -> Result<Self, ExchangeError> {
        // 1. 复用默认超时参数构造 RestClientConfig。
        Self::new(RestClientConfig::new(endpoints).with_proxy(proxy))
    }

    /// 返回客户端绑定的端点配置引用。
    #[must_use]
    pub fn endpoints(&self) -> &BinanceEndpoints {
        &self.endpoints
    }

    /// 返回最近一次 HTTP 响应头追踪到的 `X-MBX-USED-WEIGHT-1M` 值。
    #[must_use]
    pub fn last_used_weight_1m(&self) -> u32 {
        self.used_weight_1m.load(Ordering::Relaxed)
    }

    /// 拉取 `/fapi/v1/exchangeInfo` 并解析为永续合约规则集合。
    pub async fn fetch_exchange_info(&self) -> Result<ExchangeInfo, ExchangeError> {
        // 1. 拼接全量合约规则 URL 并发送 GET 请求。
        let url = format!("{}/fapi/v1/exchangeInfo", self.endpoints.rest_base_url());
        let (body, _recv_ts) = self.get_text(&url).await?;

        // 2. 纯函数解析全部永续合约与过滤器。
        parse_exchange_info(&body)
    }

    /// 拉取并提取单个交易对的永续合约规则（目标合约过滤器不合法时显式返回 `InvalidExchangeFilter`）。
    pub async fn fetch_symbol_info(
        &self,
        symbol: &Symbol,
    ) -> Result<SymbolExchangeInfo, ExchangeError> {
        // 1. 拉取全量 exchangeInfo 并执行严格查找，区分合法、过滤器异常与不存在三种结果。
        let info = self.fetch_exchange_info().await?;
        info.find_checked(symbol).cloned()
    }

    /// 拉取 `/fapi/v1/depth` 全量订单簿快照，严格校验 `limit` 白名单。
    pub async fn fetch_depth_snapshot(
        &self,
        symbol: &Symbol,
        limit: u16,
    ) -> Result<DepthSnapshotEvent, ExchangeError> {
        // 1. 发请求前严格校验深度档位 `limit` 属于 Binance 允许白名单。
        if !ALLOWED_DEPTH_LIMITS.contains(&limit) {
            return Err(ExchangeError::InvalidDepthLimit(limit));
        }

        // 2. 拼接请求 URL 并获取响应正文与接收时间戳。
        let url = format!(
            "{}/fapi/v1/depth?symbol={}&limit={limit}",
            self.endpoints.rest_base_url(),
            symbol.as_str()
        );
        let (body, recv_ts) = self.get_text(&url).await?;

        // 3. 解析快照并补充精确的解析完成时间戳。
        let mut snapshot = parse_depth_snapshot(symbol, &body, recv_ts, recv_ts)?;
        snapshot.trace.parse_done_ts = Some(current_timestamp_ns()?);
        Ok(snapshot)
    }

    /// 执行统一 GET 请求：追踪权重头、区分 429/418 限流与其他非 2xx 状态码。
    async fn get_text(&self, url: &str) -> Result<(String, TimestampNs), ExchangeError> {
        // 1. 发起异步 HTTP GET 请求。
        let response = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|err| ExchangeError::Network(format!("HTTP GET 失败: {err}")))?;

        // 2. 无论状态码成功与否，优先更新 `X-MBX-USED-WEIGHT-1M` 原子计数器。
        let status = response.status();
        let used_weight = extract_used_weight_1m(response.headers());
        if let Some(weight) = used_weight {
            self.used_weight_1m.store(weight, Ordering::Relaxed);
        }
        let retry_after_secs = extract_retry_after_secs(response.headers());

        // 3. 读取响应体并在读完后立即打上本机收包时间戳。
        let body = response
            .text()
            .await
            .map_err(|err| ExchangeError::Network(format!("读取 HTTP 响应体失败: {err}")))?;
        let recv_ts = current_timestamp_ns()?;

        // 4. 显式处理 429 限流 / 418 封禁与其他非 2xx 状态码。
        if status == StatusCode::TOO_MANY_REQUESTS || status.as_u16() == 418 {
            return Err(ExchangeError::RateLimited {
                status: status.as_u16(),
                retry_after_secs,
                used_weight_1m: used_weight,
                body: truncate_error_body(&body),
            });
        }
        if !status.is_success() {
            return Err(ExchangeError::HttpStatus {
                status: status.as_u16(),
                body: truncate_error_body(&body),
            });
        }

        Ok((body, recv_ts))
    }
}

impl fmt::Debug for BinanceRestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BinanceRestClient")
            .field("endpoints", &self.endpoints)
            .field("proxy", &self.proxy)
            .field("last_used_weight_1m", &self.last_used_weight_1m())
            .finish()
    }
}

/// 从响应头中提取 `X-MBX-USED-WEIGHT-1M` 整数值。
fn extract_used_weight_1m(headers: &HeaderMap) -> Option<u32> {
    headers
        .get("x-mbx-used-weight-1m")
        .and_then(|val| val.to_str().ok())
        .and_then(|s| s.trim().parse::<u32>().ok())
}

/// 从响应头中提取 `Retry-After` 等待秒数。
fn extract_retry_after_secs(headers: &HeaderMap) -> Option<u64> {
    headers
        .get("retry-after")
        .and_then(|val| val.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

/// 按 UTF-8 字符边界安全截断异常响应体。
fn truncate_error_body(body: &str) -> String {
    if body.len() <= MAX_ERROR_BODY_BYTES {
        return body.to_owned();
    }
    let mut end = MAX_ERROR_BODY_BYTES;
    while end > 0 && !body.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...(truncated)", &body[..end])
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;
    use std::time::Duration;

    use rust_decimal::Decimal;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// 启动一次性单轮或多轮本地回环 Mock HTTP 服务。
    async fn spawn_mock_http_server(
        responses: Vec<(&'static str, String)>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            for (expected_prefix, raw_response) in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = socket.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                assert!(
                    req.starts_with(expected_prefix),
                    "收到非预期请求: {req}, 期望前缀: {expected_prefix}"
                );
                socket.write_all(raw_response.as_bytes()).await.unwrap();
                socket.shutdown().await.unwrap();
            }
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test]
    async fn fetches_exchange_info_depth_snapshot_tracks_weight_and_handles_429() {
        // 1. 构造本地回环 Mock 响应：exchangeInfo -> depth(200) -> depth(429 限流)。
        let exchange_info_body = r#"{
            "timezone": "UTC",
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
                        {"filterType": "LOT_SIZE", "minQty": "0.001", "stepSize": "0.001"},
                        {"filterType": "MIN_NOTIONAL", "notional": "5"}
                    ]
                },
                {
                    "symbol": "BTCUSDT_260626",
                    "status": "TRADING",
                    "contractType": "CURRENT_QUARTER",
                    "quoteAsset": "USDT",
                    "pricePrecision": 2,
                    "quantityPrecision": 3,
                    "filters": []
                }
            ]
        }"#;
        let depth_body = r#"{
            "lastUpdateId": 555666,
            "E": 1700000000123,
            "T": 1700000000120,
            "bids": [["95000.10", "2.500"]],
            "asks": [["95000.20", "1.750"]]
        }"#;
        let rate_limit_body = r#"{"code":-1003,"msg":"Too many requests"}"#;

        let resp1 = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-MBX-USED-WEIGHT-1M: 40\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            exchange_info_body.len(),
            exchange_info_body
        );
        let resp2 = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-MBX-USED-WEIGHT-1M: 45\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            depth_body.len(),
            depth_body
        );
        let resp3 = format!(
            "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nRetry-After: 12\r\nX-MBX-USED-WEIGHT-1M: 2400\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            rate_limit_body.len(),
            rate_limit_body
        );

        let (base_url, server_handle) = spawn_mock_http_server(vec![
            ("GET /fapi/v1/exchangeInfo ", resp1),
            ("GET /fapi/v1/depth?symbol=BTCUSDT&limit=20 ", resp2),
            ("GET /fapi/v1/depth?symbol=BTCUSDT&limit=5 ", resp3),
        ])
        .await;

        // 2. 使用显式直连配置指向本地回环 Mock REST 地址。
        let endpoints = BinanceEndpoints::custom(base_url, "ws://127.0.0.1:1").unwrap();
        let cfg = RestClientConfig::new(endpoints)
            .with_proxy(ProxyConfig::direct())
            .with_connect_timeout(Duration::from_secs(2))
            .with_request_timeout(Duration::from_secs(2));
        let client = BinanceRestClient::new(cfg).unwrap();

        // 3. 验证非法 limit 在发网前即被拦截。
        let btc = Symbol::new("BTCUSDT").unwrap();
        assert!(matches!(
            client.fetch_depth_snapshot(&btc, 15).await,
            Err(ExchangeError::InvalidDepthLimit(15))
        ));

        // 4. 验证 exchangeInfo 解析与权重追踪。
        let sym = client.fetch_symbol_info(&btc).await.unwrap();
        assert_eq!(sym.price_tick, Decimal::from_str("0.10").unwrap());
        assert_eq!(client.last_used_weight_1m(), 40);

        // 5. 验证深度快照拉取与权重递增。
        let snap = client.fetch_depth_snapshot(&btc, 20).await.unwrap();
        assert_eq!(snap.last_update_id, 555_666);
        assert_eq!(snap.bids.len(), 1);
        assert_eq!(snap.asks.len(), 1);
        assert!(snap.trace.parse_done_ts.is_some());
        assert_eq!(client.last_used_weight_1m(), 45);

        // 6. 验证 HTTP 429 显式返回 RateLimited 且同步更新权重计数器。
        let err = client.fetch_depth_snapshot(&btc, 5).await.unwrap_err();
        let (status, retry_after_secs, used_weight_1m) = match err {
            ExchangeError::RateLimited {
                status,
                retry_after_secs,
                used_weight_1m,
                ..
            } => Some((status, retry_after_secs, used_weight_1m)),
            _ => None,
        }
        .expect("期望 RateLimited");
        assert_eq!(status, 429);
        assert_eq!(retry_after_secs, Some(12));
        assert_eq!(used_weight_1m, Some(2400));
        assert_eq!(client.last_used_weight_1m(), 2400);

        server_handle.await.unwrap();
    }

    #[tokio::test]
    async fn handles_418_ip_ban_500_http_error_and_missing_symbol() {
        let info_body = r#"{"serverTime":1700000000000,"symbols":[]}"#;
        let ban_body = r#"{"code":-1003,"msg":"IP banned"}"#;
        let err_body = r#"{"code":-1000,"msg":"Internal error"}"#;

        let resp_info = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            info_body.len(),
            info_body
        );
        let resp_418 = format!(
            "HTTP/1.1 418 I'm a teapot\r\nRetry-After: 120\r\nX-MBX-USED-WEIGHT-1M: 9999\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            ban_body.len(),
            ban_body
        );
        let resp_500 = format!(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            err_body.len(),
            err_body
        );

        let (base_url, server_handle) = spawn_mock_http_server(vec![
            ("GET /fapi/v1/exchangeInfo ", resp_info),
            ("GET /fapi/v1/depth?symbol=BTCUSDT&limit=5 ", resp_418),
            ("GET /fapi/v1/depth?symbol=BTCUSDT&limit=5 ", resp_500),
        ])
        .await;

        let endpoints = BinanceEndpoints::custom(base_url, "ws://127.0.0.1:1").unwrap();
        let client = BinanceRestClient::with_endpoints(endpoints, ProxyConfig::direct()).unwrap();
        let btc = Symbol::new("BTCUSDT").unwrap();

        assert!(matches!(
            client.fetch_symbol_info(&btc).await,
            Err(ExchangeError::SymbolNotFound(ref s)) if s == "BTCUSDT"
        ));
        assert!(matches!(
            client.fetch_depth_snapshot(&btc, 5).await,
            Err(ExchangeError::RateLimited {
                status: 418,
                retry_after_secs: Some(120),
                used_weight_1m: Some(9999),
                ..
            })
        ));
        assert!(matches!(
            client.fetch_depth_snapshot(&btc, 5).await,
            Err(ExchangeError::HttpStatus { status: 500, .. })
        ));

        server_handle.await.unwrap();
    }

    #[tokio::test]
    async fn fetch_symbol_info_isolates_invalid_filter_symbols_and_accepts_schemeless_proxy() {
        // 1. 构造含合法 BTCUSDT 与异常 TUSDT(minQty=0)/ELSAUSDT(tickSize=0) 的同包响应。
        let mixed_body = r#"{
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
                        {"filterType": "LOT_SIZE", "minQty": "0.001", "stepSize": "0.001"},
                        {"filterType": "MIN_NOTIONAL", "notional": "5"}
                    ]
                },
                {
                    "symbol": "TUSDT",
                    "status": "TRADING",
                    "contractType": "PERPETUAL",
                    "quoteAsset": "USDT",
                    "pricePrecision": 4,
                    "quantityPrecision": 0,
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                        {"filterType": "LOT_SIZE", "minQty": "0", "stepSize": "1"},
                        {"filterType": "MIN_NOTIONAL", "notional": "5"}
                    ]
                },
                {
                    "symbol": "ELSAUSDT",
                    "status": "PENDING_TRADING",
                    "contractType": "PERPETUAL",
                    "quoteAsset": "USDT",
                    "pricePrecision": 4,
                    "quantityPrecision": 0,
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "0"},
                        {"filterType": "LOT_SIZE", "minQty": "1", "stepSize": "1"},
                        {"filterType": "MIN_NOTIONAL", "notional": "5"}
                    ]
                }
            ]
        }"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            mixed_body.len(),
            mixed_body
        );
        let (base_url, server_handle) = spawn_mock_http_server(vec![
            ("GET /fapi/v1/exchangeInfo ", resp.clone()),
            ("GET /fapi/v1/exchangeInfo ", resp.clone()),
            ("GET /fapi/v1/exchangeInfo ", resp),
        ])
        .await;

        let endpoints = BinanceEndpoints::custom(base_url, "ws://127.0.0.1:1").unwrap();
        let client = BinanceRestClient::with_endpoints(endpoints, ProxyConfig::direct()).unwrap();

        let btc = Symbol::new("BTCUSDT").unwrap();
        let tusdt = Symbol::new("TUSDT").unwrap();
        let elsausdt = Symbol::new("ELSAUSDT").unwrap();

        // 2. 验证合法 BTCUSDT 不受异常合约拖累，异常合约返回精准 InvalidExchangeFilter。
        assert_eq!(client.fetch_symbol_info(&btc).await.unwrap().symbol, btc);
        assert!(matches!(
            client.fetch_symbol_info(&tusdt).await,
            Err(ExchangeError::InvalidExchangeFilter { ref symbol, .. }) if symbol == "TUSDT"
        ));
        assert!(matches!(
            client.fetch_symbol_info(&elsausdt).await,
            Err(ExchangeError::InvalidExchangeFilter { ref symbol, .. }) if symbol == "ELSAUSDT"
        ));

        // 3. 验证无 `http://` 前缀的 `host:port` 环境变量也能被 REST 客户端正确归一化构造。
        let env_proxy = ProxyConfig::from_env_lookup(|key| match key {
            "HTTPS_PROXY" | "HTTP_PROXY" => Some("127.0.0.1:7897".to_owned()),
            _ => None,
        });
        assert!(BinanceRestClient::with_endpoints(BinanceEndpoints::testnet(), env_proxy).is_ok());

        server_handle.await.unwrap();
    }
}
