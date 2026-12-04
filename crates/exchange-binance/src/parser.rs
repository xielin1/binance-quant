//! 零 `f64` 纯函数 Binance USDT-M 报文解析器（WS `fstream` 四类公开流 + REST 深度快照 + `exchangeInfo`）。

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use bquant_core::{
    AggTradeEvent, BookLevel, BookTickerEvent, CoreError, DepthDeltaEvent, DepthSnapshotEvent,
    InstrumentSpec, LatencyTrace, MarkPriceEvent, MarketEvent, Price, Quantity, Side, Symbol,
    TimestampNs,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

use crate::error::ExchangeError;

/// Binance USDT-M `/fapi/v1/exchangeInfo` 解析结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeInfo {
    /// 交易所服务器时间（毫秒转纳秒）。
    pub server_time: TimestampNs,
    /// 已通过校验的 USDT-M 永续合约列表。
    pub symbols: Vec<SymbolExchangeInfo>,
    /// 解析时跳过的非永续合约数量（如季交割 `BTCUSDT_260626` 或 `TRADIFI_PERPETUAL`）。
    pub skipped_non_perpetual: usize,
    /// 解析时因符号名不符合 `bquant_core::Symbol` 规则而跳过的特殊合约数量（如非 ASCII 合约名）。
    pub skipped_invalid_symbols: usize,
    /// 解析时因单合约过滤器不合法（如 `minQty=0`、`tickSize=0`）而跳过的永续合约数量。
    pub skipped_invalid_filters: usize,
    /// 被跳过永续合约的过滤器错误原因索引（用于精确区分目标合约非法与不存在）。
    invalid_filter_details: BTreeMap<Symbol, String>,
}

impl ExchangeInfo {
    /// 按交易对查找已通过过滤器校验的永续合约规则。
    #[must_use]
    pub fn find(&self, symbol: &Symbol) -> Option<&SymbolExchangeInfo> {
        // 1. 线性扫描已解析的合法永续合约列表（通常数百条，仅在启动/低频路径调用）。
        self.symbols.iter().find(|item| &item.symbol == symbol)
    }

    /// 查询指定交易对是否因过滤器不合法而被跳过，并返回原始失败原因。
    #[must_use]
    pub fn invalid_filter_reason(&self, symbol: &Symbol) -> Option<&str> {
        // 1. 从跳过索引中检索对应交易对的过滤器失败详情。
        self.invalid_filter_details.get(symbol).map(String::as_str)
    }

    /// 按交易对严格查找永续合约规则：合法返回 `Ok`，自身过滤器非法返回 `InvalidExchangeFilter`，其余返回 `SymbolNotFound`。
    pub fn find_checked(&self, symbol: &Symbol) -> Result<&SymbolExchangeInfo, ExchangeError> {
        // 1. 优先在已通过严格过滤器校验的永续合约中查找。
        if let Some(info) = self.find(symbol) {
            return Ok(info);
        }

        // 2. 若目标合约本身因过滤器不合法被跳过，显式返回 InvalidExchangeFilter。
        if let Some(detail) = self.invalid_filter_details.get(symbol) {
            return Err(ExchangeError::InvalidExchangeFilter {
                symbol: symbol.as_str().to_owned(),
                detail: detail.clone(),
            });
        }

        // 3. 既非合法永续合约也不在过滤器失败名单中，返回 SymbolNotFound。
        Err(ExchangeError::SymbolNotFound(symbol.as_str().to_owned()))
    }
}

/// 单个 USDT-M 永续合约的交易所规则与过滤器参数。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SymbolExchangeInfo {
    /// 交易对标识。
    pub symbol: Symbol,
    /// 交易状态（如 `TRADING` / `PENDING_TRADING` / `CLOSE`）。
    pub status: String,
    /// 合约类型（恒为 `PERPETUAL`）。
    pub contract_type: String,
    /// 计价资产（如 `USDT` / `USDC`）。
    pub quote_asset: String,
    /// 价格最小变动单位（`PRICE_FILTER.tickSize`）。
    pub price_tick: Decimal,
    /// 数量最小步长（`LOT_SIZE.stepSize`）。
    pub qty_step: Decimal,
    /// 最小下单量（`LOT_SIZE.minQty`）。
    pub min_qty: Decimal,
    /// 最小名义价值（`MIN_NOTIONAL.notional`）。
    pub min_notional: Decimal,
    /// 价格显示精度。
    pub price_precision: u32,
    /// 数量显示精度。
    pub quantity_precision: u32,
}

impl SymbolExchangeInfo {
    /// 将交易所元数据转换为核心领域 `InstrumentSpec`（强制复验全部过滤器不变量）。
    pub fn to_instrument_spec(
        &self,
        max_leverage: u32,
        maker_fee_bps: Decimal,
        taker_fee_bps: Decimal,
    ) -> Result<InstrumentSpec, CoreError> {
        // 1. 复用核心领域构造器，确保与风控/OMS 精度规整规则 100% 一致。
        InstrumentSpec::new(
            self.symbol.clone(),
            self.price_tick,
            self.qty_step,
            self.min_qty,
            self.min_notional,
            max_leverage,
            maker_fee_bps,
            taker_fee_bps,
        )
    }
}

/// 解析 Binance USDT-M `fstream` 文本报文（同时兼容组合流 `{"stream":...,"data":...}` 与单流裸报文）。
pub fn parse_fstream_message(
    raw: &str,
    recv_ts: TimestampNs,
    parse_done_ts: TimestampNs,
) -> Result<MarketEvent, ExchangeError> {
    // 1. 复用字节切片单一解析实现，确保文本与二进制帧行为完全一致。
    parse_fstream_bytes(raw.as_bytes(), recv_ts, parse_done_ts)
}

/// 解析 Binance USDT-M `fstream` 字节切片报文（热路径零 `Value`、零 `f64`、单趟反序列化）。
pub fn parse_fstream_bytes(
    raw: &[u8],
    recv_ts: TimestampNs,
    parse_done_ts: TimestampNs,
) -> Result<MarketEvent, ExchangeError> {
    // 1. 单趟反序列化外层组合流包装或单流裸报文。
    let envelope: RawFstreamEnvelope<'_> =
        serde_json::from_slice(raw).map_err(|source| ExchangeError::JsonParse {
            context: "fstream_message",
            source,
        })?;

    let stream_name = envelope.stream.as_deref();
    let payload = envelope.payload;

    // 2. 判定事件类型（优先依据 `e` 字段，缺省时按组合流后缀或 bookTicker 字段特征推断）。
    let kind = resolve_event_kind(stream_name, &payload)?;

    // 3. 按具体事件类型执行严格定点校验与领域对象构造。
    match kind {
        ResolvedStreamKind::DepthDelta => {
            parse_depth_delta_payload(payload, recv_ts, parse_done_ts)
        }
        ResolvedStreamKind::BookTicker => {
            parse_book_ticker_payload(payload, recv_ts, parse_done_ts)
        }
        ResolvedStreamKind::AggTrade => parse_agg_trade_payload(payload, recv_ts, parse_done_ts),
        ResolvedStreamKind::MarkPrice => parse_mark_price_payload(payload, recv_ts, parse_done_ts),
    }
}

/// 解析 Binance USDT-M REST `/fapi/v1/depth` 全量深度快照 JSON。
pub fn parse_depth_snapshot(
    symbol: &Symbol,
    raw: &str,
    recv_ts: TimestampNs,
    parse_done_ts: TimestampNs,
) -> Result<DepthSnapshotEvent, ExchangeError> {
    // 1. 直接反序列化快照结构（档位字符串在无转义场景零拷贝借用）。
    let wire: RawDepthSnapshot<'_> =
        serde_json::from_str(raw).map_err(|source| ExchangeError::JsonParse {
            context: "depth_snapshot",
            source,
        })?;

    // 2. 提取交易所事件时间（优先 `E`，缺省回退 `T`）。
    let exchange_ms =
        wire.event_time_ms
            .or(wire.tx_time_ms)
            .ok_or_else(|| ExchangeError::InvalidNumber {
                field: "E/T",
                detail: "深度快照缺少交易所时间戳 E 与 T".to_owned(),
            })?;
    let exchange_ts = parse_timestamp_ms("E/T", exchange_ms)?;

    // 3. 解析并校验全量买卖盘档位（快照价格必须 > 0，数量必须严格 > 0）。
    let bids = parse_book_levels("bids", wire.bids, false)?;
    let asks = parse_book_levels("asks", wire.asks, false)?;

    Ok(DepthSnapshotEvent {
        symbol: symbol.clone(),
        last_update_id: wire.last_update_id,
        bids,
        asks,
        trace: build_trace(exchange_ts, recv_ts, parse_done_ts),
    })
}

/// 解析 Binance USDT-M REST `/fapi/v1/exchangeInfo`，自动跳过交割合约与非标准符号。
pub fn parse_exchange_info(raw: &str) -> Result<ExchangeInfo, ExchangeError> {
    // 1. 反序列化顶层 `exchangeInfo` 报文。
    let wire: RawExchangeInfo =
        serde_json::from_str(raw).map_err(|source| ExchangeError::JsonParse {
            context: "exchange_info",
            source,
        })?;
    let server_time = parse_timestamp_ms("serverTime", wire.server_time)?;

    // 2. 遍历所有合约条目，仅保留合法 `PERPETUAL` 永续合约并隔离单条异常合约过滤器。
    let mut symbols = Vec::with_capacity(wire.symbols.len());
    let mut skipped_non_perpetual = 0usize;
    let mut skipped_invalid_symbols = 0usize;
    let mut skipped_invalid_filters = 0usize;
    let mut invalid_filter_details = BTreeMap::new();

    for item in wire.symbols {
        // 2.1 跳过季交割、周交割、传统金融或已下架空类型等非永续合约。
        if item.contract_type != "PERPETUAL" {
            skipped_non_perpetual += 1;
            continue;
        }

        // 2.2 跳过不符合 `bquant_core::Symbol` 规则的特殊符号（如含下划线或非 ASCII 合约名）。
        let Ok(symbol) = Symbol::new(item.symbol.clone()) else {
            skipped_invalid_symbols += 1;
            tracing::debug!(
                raw_symbol = %item.symbol,
                status = %item.status,
                "跳过非标准命名永续合约"
            );
            continue;
        };

        // 2.3 提取并严格校验 PRICE_FILTER、LOT_SIZE 与 MIN_NOTIONAL 过滤器；
        //     单条异常合约（如 minQty=0 / tickSize=0）记入错误索引并跳过，防止整包解析失败。
        let status_for_log = item.status.clone();
        match parse_symbol_filters(symbol.clone(), item) {
            Ok(parsed) => symbols.push(parsed),
            Err(ExchangeError::InvalidExchangeFilter {
                symbol: sym_name,
                detail,
            }) => {
                skipped_invalid_filters += 1;
                tracing::debug!(
                    symbol = %sym_name,
                    status = %status_for_log,
                    detail = %detail,
                    "跳过过滤器不合法的永续合约"
                );
                invalid_filter_details.insert(symbol, detail);
            }
            Err(other) => return Err(other),
        }
    }

    Ok(ExchangeInfo {
        server_time,
        symbols,
        skipped_non_perpetual,
        skipped_invalid_symbols,
        skipped_invalid_filters,
        invalid_filter_details,
    })
}

/// 内部识别出的四类公开流事件枚举。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResolvedStreamKind {
    DepthDelta,
    BookTicker,
    AggTrade,
    MarkPrice,
}

/// 根据报文 `e` 字段、组合流名称或 `bookTicker` 字段特征路由具体流类型。
fn resolve_event_kind(
    stream_name: Option<&str>,
    payload: &RawStreamPayload<'_>,
) -> Result<ResolvedStreamKind, ExchangeError> {
    // 1. 优先依据交易所显式 `e` 事件类型字段路由。
    if let Some(event_type) = payload.event_type.as_deref() {
        return match event_type {
            "depthUpdate" => Ok(ResolvedStreamKind::DepthDelta),
            "bookTicker" => Ok(ResolvedStreamKind::BookTicker),
            "aggTrade" => Ok(ResolvedStreamKind::AggTrade),
            "markPriceUpdate" => Ok(ResolvedStreamKind::MarkPrice),
            other => Err(ExchangeError::UnknownStream {
                event_type: other.to_owned(),
            }),
        };
    }

    // 2. 若缺省 `e` 字段，尝试依据组合流名称后缀识别（兼容部分省略 `e` 的 bookTicker 推送）。
    if let Some(stream) = stream_name {
        if stream.ends_with("@bookTicker") {
            return Ok(ResolvedStreamKind::BookTicker);
        }
        if stream.contains("@depth") {
            return Ok(ResolvedStreamKind::DepthDelta);
        }
        if stream.ends_with("@aggTrade") {
            return Ok(ResolvedStreamKind::AggTrade);
        }
        if stream.contains("@markPrice") {
            return Ok(ResolvedStreamKind::MarkPrice);
        }
        return Err(ExchangeError::UnknownStream {
            event_type: stream.to_owned(),
        });
    }

    // 3. 裸报文无 `e` 且具备完整 bookTicker 价量字段特征时兼容解析，其余一律拒收。
    let looks_like_book_ticker = payload.symbol.is_some()
        && payload.final_update_id.is_some()
        && matches!(payload.field_b, Some(FieldB::PriceStr(_)))
        && payload.bid_qty.is_some()
        && matches!(payload.field_a, Some(FieldA::PriceStr(_)))
        && payload.ask_qty.is_some();

    if looks_like_book_ticker {
        return Ok(ResolvedStreamKind::BookTicker);
    }

    Err(ExchangeError::UnknownStream {
        event_type: "<missing>".to_owned(),
    })
}

/// 解析 `@depth@100ms` 增量深度载荷。
fn parse_depth_delta_payload(
    payload: RawStreamPayload<'_>,
    recv_ts: TimestampNs,
    parse_done_ts: TimestampNs,
) -> Result<MarketEvent, ExchangeError> {
    // 1. 解析交易对、交易所时间戳与 `U / u / pu` 连续性序列号。
    let symbol = parse_symbol_field(payload.symbol)?;
    let exchange_ms = required_field("E", payload.event_time_ms)?;
    let exchange_ts = parse_timestamp_ms("E", exchange_ms)?;
    let first_update_id = required_field("U", payload.first_update_id)?;
    let final_update_id = required_field("u", payload.final_update_id)?;
    let prev_final_update_id = required_field("pu", payload.prev_final_update_id)?;

    // 2. 校验 `U <= u`，拦截反转的异常深度批次。
    if first_update_id > final_update_id {
        return Err(ExchangeError::InvalidNumber {
            field: "U/u",
            detail: format!("首更新号 U={first_update_id} 大于末更新号 u={final_update_id}"),
        });
    }

    // 3. 提取并校验增量买卖盘档位（增量中 `qty == 0` 表示撤空档位，`qty < 0` 必须拒收）。
    let raw_bids = match payload.field_b {
        Some(FieldB::Levels(levels)) => levels,
        Some(FieldB::PriceStr(_)) => {
            return Err(ExchangeError::InvalidNumber {
                field: "b",
                detail: "depthUpdate.b 必须是二维数组而非字符串".to_owned(),
            });
        }
        None => {
            return Err(ExchangeError::InvalidNumber {
                field: "b",
                detail: "depthUpdate 缺少买盘档位字段 b".to_owned(),
            });
        }
    };
    let raw_asks = match payload.field_a {
        Some(FieldA::Levels(levels)) => levels,
        Some(_) => {
            return Err(ExchangeError::InvalidNumber {
                field: "a",
                detail: "depthUpdate.a 必须是二维数组".to_owned(),
            });
        }
        None => {
            return Err(ExchangeError::InvalidNumber {
                field: "a",
                detail: "depthUpdate 缺少卖盘档位字段 a".to_owned(),
            });
        }
    };

    let bids = parse_book_levels("b", raw_bids, true)?;
    let asks = parse_book_levels("a", raw_asks, true)?;

    Ok(MarketEvent::DepthDelta(DepthDeltaEvent {
        symbol,
        first_update_id,
        final_update_id,
        prev_final_update_id,
        bids,
        asks,
        trace: build_trace(exchange_ts, recv_ts, parse_done_ts),
    }))
}

/// 解析 `@bookTicker` 最优买卖一档载荷。
fn parse_book_ticker_payload(
    payload: RawStreamPayload<'_>,
    recv_ts: TimestampNs,
    parse_done_ts: TimestampNs,
) -> Result<MarketEvent, ExchangeError> {
    // 1. 解析交易对、盘口更新号与交易所时间戳（优先 `E`，缺省回退 `T`）。
    let symbol = parse_symbol_field(payload.symbol)?;
    let update_id = required_field("u", payload.final_update_id)?;
    let exchange_ms = payload
        .event_time_ms
        .or(payload.tx_or_funding_time_ms)
        .ok_or_else(|| ExchangeError::InvalidNumber {
            field: "E/T",
            detail: "bookTicker 缺少时间戳字段 E 与 T".to_owned(),
        })?;
    let exchange_ts = parse_timestamp_ms("E/T", exchange_ms)?;

    // 2. 提取买一价/量与卖一价/量（全部严格 > 0）。
    let bid_price_str = match payload.field_b {
        Some(FieldB::PriceStr(s)) => s,
        _ => {
            return Err(ExchangeError::InvalidNumber {
                field: "b",
                detail: "bookTicker 缺少字符串类型的最优买价字段 b".to_owned(),
            });
        }
    };
    let bid_qty_str = required_field("B", payload.bid_qty)?;
    let ask_price_str = match payload.field_a {
        Some(FieldA::PriceStr(s)) => s,
        _ => {
            return Err(ExchangeError::InvalidNumber {
                field: "a",
                detail: "bookTicker 缺少字符串类型的最优卖价字段 a".to_owned(),
            });
        }
    };
    let ask_qty_str = required_field("A", payload.ask_qty)?;

    let bid_price = Price::new(parse_decimal_strict("b", &bid_price_str)?)?;
    let bid_qty = Quantity::new(parse_decimal_strict("B", &bid_qty_str)?)?;
    let ask_price = Price::new(parse_decimal_strict("a", &ask_price_str)?)?;
    let ask_qty = Quantity::new(parse_decimal_strict("A", &ask_qty_str)?)?;

    Ok(MarketEvent::BookTicker(BookTickerEvent {
        symbol,
        update_id,
        bid_price,
        bid_qty,
        ask_price,
        ask_qty,
        trace: build_trace(exchange_ts, recv_ts, parse_done_ts),
    }))
}

/// 解析 `@aggTrade` 归集成交载荷。
fn parse_agg_trade_payload(
    payload: RawStreamPayload<'_>,
    recv_ts: TimestampNs,
    parse_done_ts: TimestampNs,
) -> Result<MarketEvent, ExchangeError> {
    // 1. 解析交易对、归集成交 ID 与交易所时间戳（优先 `E`，缺省回退 `T`）。
    let symbol = parse_symbol_field(payload.symbol)?;
    let agg_trade_id = match payload.field_a {
        Some(FieldA::AggTradeId(id)) => id,
        _ => {
            return Err(ExchangeError::InvalidNumber {
                field: "a",
                detail: "aggTrade 缺少整数类型的归集成交 ID 字段 a".to_owned(),
            });
        }
    };
    let exchange_ms = payload
        .event_time_ms
        .or(payload.tx_or_funding_time_ms)
        .ok_or_else(|| ExchangeError::InvalidNumber {
            field: "E/T",
            detail: "aggTrade 缺少时间戳字段 E 与 T".to_owned(),
        })?;
    let exchange_ts = parse_timestamp_ms("E/T", exchange_ms)?;

    // 2. 解析成交价、成交量（严格 > 0）并按 `m` 还原主动吃单方向：
    //    `m == true` 表示买方挂单做市成交 -> 卖方主动吃单（`Side::Sell`）；
    //    `m == false` 表示卖方挂单做市成交 -> 买方主动吃单（`Side::Buy`）。
    let price_str = required_field("p", payload.price)?;
    let qty_str = required_field("q", payload.qty)?;
    let is_buyer_maker = required_field("m", payload.is_buyer_maker)?;

    let price = Price::new(parse_decimal_strict("p", &price_str)?)?;
    let qty = Quantity::new(parse_decimal_strict("q", &qty_str)?)?;
    let taker_side = if is_buyer_maker {
        Side::Sell
    } else {
        Side::Buy
    };

    Ok(MarketEvent::AggTrade(AggTradeEvent {
        symbol,
        agg_trade_id,
        price,
        qty,
        taker_side,
        trace: build_trace(exchange_ts, recv_ts, parse_done_ts),
    }))
}

/// 解析 `@markPrice@1s` 标记价格与资金费率载荷。
fn parse_mark_price_payload(
    payload: RawStreamPayload<'_>,
    recv_ts: TimestampNs,
    parse_done_ts: TimestampNs,
) -> Result<MarketEvent, ExchangeError> {
    // 1. 解析交易对、事件时间与下次资金费率结算时间。
    let symbol = parse_symbol_field(payload.symbol)?;
    let exchange_ms = required_field("E", payload.event_time_ms)?;
    let exchange_ts = parse_timestamp_ms("E", exchange_ms)?;
    let next_funding_ms = required_field("T", payload.tx_or_funding_time_ms)?;
    let next_funding_time = parse_timestamp_ms("T", next_funding_ms)?;

    // 2. 解析标记价、指数价（严格 > 0）与定点资金费率（可正、可负、可零）。
    let mark_price_str = required_field("p", payload.price)?;
    let index_price_str = required_field("i", payload.index_price)?;
    let funding_rate_str = required_field("r", payload.funding_rate)?;

    let mark_price = Price::new(parse_decimal_strict("p", &mark_price_str)?)?;
    let index_price = Price::new(parse_decimal_strict("i", &index_price_str)?)?;
    let funding_rate = parse_decimal_strict("r", &funding_rate_str)?;

    Ok(MarketEvent::MarkPrice(MarkPriceEvent {
        symbol,
        mark_price,
        index_price,
        funding_rate,
        next_funding_time,
        trace: build_trace(exchange_ts, recv_ts, parse_done_ts),
    }))
}

/// 将原始档位切片转换为强类型 `Vec<BookLevel>`。
/// `allow_zero_qty == true` 仅用于增量更新（0 表示撤空该档位）；快照必须为 `false`。
fn parse_book_levels(
    field: &'static str,
    raw_levels: Vec<RawBookLevel<'_>>,
    allow_zero_qty: bool,
) -> Result<Vec<BookLevel>, ExchangeError> {
    // 1. 预分配精确容量，避免热路径 Vec 扩容抖动。
    let mut levels = Vec::with_capacity(raw_levels.len());

    // 2. 逐档执行零 `f64` 定点解析与正负校验。
    for level in raw_levels {
        let price = Price::new(parse_decimal_strict(field, &level.price)?)?;
        let qty_dec = parse_decimal_strict(field, &level.qty)?;

        if allow_zero_qty {
            if qty_dec < Decimal::ZERO {
                return Err(ExchangeError::InvalidNumber {
                    field,
                    detail: format!("增量深度档位数量不能为负: {qty_dec}"),
                });
            }
        } else {
            // 快照档位必须严格大于零，拦截零量或负量异常快照。
            let _ = Quantity::new(qty_dec)?;
        }

        levels.push(BookLevel {
            price,
            qty: qty_dec,
        });
    }

    Ok(levels)
}

/// 从 `exchangeInfo` 单个永续合约对象中提取并校验核心过滤器。
fn parse_symbol_filters(
    symbol: Symbol,
    raw: RawSymbolInfo,
) -> Result<SymbolExchangeInfo, ExchangeError> {
    // 1. 扫描过滤器数组，提取 `PRICE_FILTER`、`LOT_SIZE` 与 `MIN_NOTIONAL`（单合约非法 Decimal 归类为过滤器错误）。
    let sym_name = symbol.as_str().to_owned();
    let mut price_tick: Option<Decimal> = None;
    let mut qty_step: Option<Decimal> = None;
    let mut min_qty: Option<Decimal> = None;
    let mut min_notional: Option<Decimal> = None;

    for filter in raw.filters {
        match filter.filter_type.as_str() {
            "PRICE_FILTER" => {
                if let Some(tick_raw) = filter.tick_size {
                    price_tick = Some(parse_filter_decimal(&sym_name, "tickSize", &tick_raw)?);
                }
            }
            "LOT_SIZE" => {
                if let Some(step_raw) = filter.step_size {
                    qty_step = Some(parse_filter_decimal(&sym_name, "stepSize", &step_raw)?);
                }
                if let Some(min_qty_raw) = filter.min_qty {
                    min_qty = Some(parse_filter_decimal(&sym_name, "minQty", &min_qty_raw)?);
                }
            }
            "MIN_NOTIONAL" => {
                if let Some(notional_raw) = filter.notional.or(filter.min_notional) {
                    min_notional =
                        Some(parse_filter_decimal(&sym_name, "notional", &notional_raw)?);
                }
            }
            _ => {}
        }
    }

    // 2. 校验全部必需过滤器均存在且满足正数/非负约束。
    let price_tick = price_tick.ok_or_else(|| ExchangeError::InvalidExchangeFilter {
        symbol: sym_name.clone(),
        detail: "缺少 PRICE_FILTER.tickSize".to_owned(),
    })?;
    let qty_step = qty_step.ok_or_else(|| ExchangeError::InvalidExchangeFilter {
        symbol: sym_name.clone(),
        detail: "缺少 LOT_SIZE.stepSize".to_owned(),
    })?;
    let min_qty = min_qty.ok_or_else(|| ExchangeError::InvalidExchangeFilter {
        symbol: sym_name.clone(),
        detail: "缺少 LOT_SIZE.minQty".to_owned(),
    })?;
    let min_notional = min_notional.ok_or_else(|| ExchangeError::InvalidExchangeFilter {
        symbol: sym_name.clone(),
        detail: "缺少 MIN_NOTIONAL.notional".to_owned(),
    })?;

    if price_tick <= Decimal::ZERO {
        return Err(ExchangeError::InvalidExchangeFilter {
            symbol: sym_name,
            detail: format!("PRICE_FILTER.tickSize 必须大于零，实际为 {price_tick}"),
        });
    }
    if qty_step <= Decimal::ZERO {
        return Err(ExchangeError::InvalidExchangeFilter {
            symbol: sym_name,
            detail: format!("LOT_SIZE.stepSize 必须大于零，实际为 {qty_step}"),
        });
    }
    if min_qty <= Decimal::ZERO {
        return Err(ExchangeError::InvalidExchangeFilter {
            symbol: sym_name,
            detail: format!("LOT_SIZE.minQty 必须大于零，实际为 {min_qty}"),
        });
    }
    if min_notional < Decimal::ZERO {
        return Err(ExchangeError::InvalidExchangeFilter {
            symbol: sym_name,
            detail: format!("MIN_NOTIONAL.notional 不能为负，实际为 {min_notional}"),
        });
    }

    Ok(SymbolExchangeInfo {
        symbol,
        status: raw.status,
        contract_type: raw.contract_type,
        quote_asset: raw.quote_asset,
        price_tick,
        qty_step,
        min_qty,
        min_notional,
        price_precision: raw.price_precision,
        quantity_precision: raw.quantity_precision,
    })
}

/// 解析单合约过滤器中的定点数值，失败时归类为 `InvalidExchangeFilter` 以便单条隔离跳过。
fn parse_filter_decimal(
    sym_name: &str,
    field: &'static str,
    raw: &str,
) -> Result<Decimal, ExchangeError> {
    // 1. 复用严格定点解析并将格式错误包装为对应合约的过滤器异常。
    parse_decimal_strict(field, raw).map_err(|err| ExchangeError::InvalidExchangeFilter {
        symbol: sym_name.to_owned(),
        detail: err.to_string(),
    })
}

/// 构造统一初始化的 `LatencyTrace`。
fn build_trace(
    exchange_ts: TimestampNs,
    recv_ts: TimestampNs,
    parse_done_ts: TimestampNs,
) -> LatencyTrace {
    LatencyTrace {
        exchange_ts,
        recv_ts,
        parse_done_ts: Some(parse_done_ts),
        ..LatencyTrace::default()
    }
}

/// 校验必填交易对字段并转换为 `Symbol`。
fn parse_symbol_field(raw: Option<Cow<'_, str>>) -> Result<Symbol, ExchangeError> {
    let raw_str = required_field("s", raw)?;
    Ok(Symbol::new(raw_str.as_ref())?)
}

/// 校验必填字段存在。
fn required_field<T>(field: &'static str, value: Option<T>) -> Result<T, ExchangeError> {
    value.ok_or_else(|| ExchangeError::InvalidNumber {
        field,
        detail: format!("缺少必填字段 `{field}`"),
    })
}

/// 将毫秒整数时间戳校验并无损转换为 `TimestampNs`。
fn parse_timestamp_ms(field: &'static str, ms: i64) -> Result<TimestampNs, ExchangeError> {
    // 1. 拒绝负数毫秒时间戳，防止异常时钟污染时序排序。
    if ms < 0 {
        return Err(ExchangeError::InvalidNumber {
            field,
            detail: format!("毫秒时间戳不能为负: {ms}"),
        });
    }
    Ok(TimestampNs::from_millis(ms)?)
}

/// 严格从十进制字符串解析 `Decimal`（兼容定点科学计数法如 `1e-8`，全程零 `f64`）。
fn parse_decimal_strict(field: &'static str, raw: &str) -> Result<Decimal, ExchangeError> {
    // 1. 去除首尾空白并拦截空串。
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ExchangeError::InvalidDecimal {
            field,
            raw: raw.to_owned(),
        });
    }

    // 2. 包含指数标记 `e`/`E` 时走纯定点 `from_scientific`，否则走 `Decimal::from_str`。
    let parsed = if trimmed.bytes().any(|b| b == b'e' || b == b'E') {
        Decimal::from_scientific(trimmed)
    } else {
        Decimal::from_str(trimmed)
    };

    parsed.map_err(|_| ExchangeError::InvalidDecimal {
        field,
        raw: raw.to_owned(),
    })
}

/// 零拷贝优先的 JSON 字符串包装（无转义直接借用输入切片，含转义平滑回退拥有态）。
struct BorrowedStr<'de>(Cow<'de, str>);

impl<'de> Deserialize<'de> for BorrowedStr<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct StrVisitor;

        impl<'de> Visitor<'de> for StrVisitor {
            type Value = BorrowedStr<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("JSON 字符串")
            }

            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(BorrowedStr(Cow::Borrowed(v)))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(BorrowedStr(Cow::Owned(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(BorrowedStr(Cow::Owned(v)))
            }
        }

        deserializer.deserialize_str(StrVisitor)
    }
}

/// 单档盘口 `[price_str, qty_str]` 零拷贝解析结构。
struct RawBookLevel<'de> {
    price: Cow<'de, str>,
    qty: Cow<'de, str>,
}

impl<'de> Deserialize<'de> for RawBookLevel<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct LevelVisitor;

        impl<'de> Visitor<'de> for LevelVisitor {
            type Value = RawBookLevel<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("包含 [price, qty] 两个字符串的数组")
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                // 1. 读取价位字符串与挂单量字符串。
                let price = seq
                    .next_element::<BorrowedStr<'de>>()?
                    .ok_or_else(|| de::Error::invalid_length(0, &self))?
                    .0;
                let qty = seq
                    .next_element::<BorrowedStr<'de>>()?
                    .ok_or_else(|| de::Error::invalid_length(1, &self))?
                    .0;

                // 2. 拒绝超过两个元素的畸形档位数组。
                if seq.next_element::<IgnoredAny>()?.is_some() {
                    return Err(de::Error::invalid_length(3, &self));
                }

                Ok(RawBookLevel { price, qty })
            }
        }

        deserializer.deserialize_seq(LevelVisitor)
    }
}

/// `b` 字段多态载体：在 `bookTicker` 中为最优买价字符串，在 `depthUpdate` 中为买盘档位数组。
enum FieldB<'de> {
    PriceStr(Cow<'de, str>),
    Levels(Vec<RawBookLevel<'de>>),
}

impl<'de> Deserialize<'de> for FieldB<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct FieldBVisitor;

        impl<'de> Visitor<'de> for FieldBVisitor {
            type Value = FieldB<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("价格字符串或盘口档位数组")
            }

            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(FieldB::PriceStr(Cow::Borrowed(v)))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(FieldB::PriceStr(Cow::Owned(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(FieldB::PriceStr(Cow::Owned(v)))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut levels = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(level) = seq.next_element::<RawBookLevel<'de>>()? {
                    levels.push(level);
                }
                Ok(FieldB::Levels(levels))
            }
        }

        deserializer.deserialize_any(FieldBVisitor)
    }
}

/// `a` 字段多态载体：在 `bookTicker` 为最优卖价字符串、在 `aggTrade` 为成交 ID、在 `depthUpdate` 为卖盘档位数组。
enum FieldA<'de> {
    PriceStr(Cow<'de, str>),
    AggTradeId(u64),
    Levels(Vec<RawBookLevel<'de>>),
}

impl<'de> Deserialize<'de> for FieldA<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct FieldAVisitor;

        impl<'de> Visitor<'de> for FieldAVisitor {
            type Value = FieldA<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("价格字符串、无符号整数成交 ID 或盘口档位数组")
            }

            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(FieldA::PriceStr(Cow::Borrowed(v)))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(FieldA::PriceStr(Cow::Owned(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(FieldA::PriceStr(Cow::Owned(v)))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(FieldA::AggTradeId(v))
            }

            fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let mut levels = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(level) = seq.next_element::<RawBookLevel<'de>>()? {
                    levels.push(level);
                }
                Ok(FieldA::Levels(levels))
            }
        }

        deserializer.deserialize_any(FieldAVisitor)
    }
}

/// 四类 USDT-M 公开流并集载荷（单趟流式填充，与 JSON 字段顺序无关）。
#[derive(Default)]
struct RawStreamPayload<'de> {
    event_type: Option<Cow<'de, str>>,
    symbol: Option<Cow<'de, str>>,
    event_time_ms: Option<i64>,
    tx_or_funding_time_ms: Option<i64>,
    first_update_id: Option<u64>,
    final_update_id: Option<u64>,
    prev_final_update_id: Option<u64>,
    field_b: Option<FieldB<'de>>,
    bid_qty: Option<Cow<'de, str>>,
    field_a: Option<FieldA<'de>>,
    ask_qty: Option<Cow<'de, str>>,
    price: Option<Cow<'de, str>>,
    qty: Option<Cow<'de, str>>,
    index_price: Option<Cow<'de, str>>,
    funding_rate: Option<Cow<'de, str>>,
    is_buyer_maker: Option<bool>,
}

impl<'de> RawStreamPayload<'de> {
    /// 读取单个载荷字段并写入对应槽位，未知字段零分配跳过。
    fn accept_field<A>(&mut self, key: &str, map: &mut A) -> Result<(), A::Error>
    where
        A: MapAccess<'de>,
    {
        // 1. 按 Binance fstream 协议短键名分派写入对应槽位。
        match key {
            "e" => self.event_type = Some(map.next_value::<BorrowedStr<'de>>()?.0),
            "s" => self.symbol = Some(map.next_value::<BorrowedStr<'de>>()?.0),
            "E" => self.event_time_ms = Some(map.next_value::<i64>()?),
            "T" => self.tx_or_funding_time_ms = Some(map.next_value::<i64>()?),
            "U" => self.first_update_id = Some(map.next_value::<u64>()?),
            "u" => self.final_update_id = Some(map.next_value::<u64>()?),
            "pu" => self.prev_final_update_id = Some(map.next_value::<u64>()?),
            "b" => self.field_b = Some(map.next_value::<FieldB<'de>>()?),
            "B" => self.bid_qty = Some(map.next_value::<BorrowedStr<'de>>()?.0),
            "a" => self.field_a = Some(map.next_value::<FieldA<'de>>()?),
            "A" => self.ask_qty = Some(map.next_value::<BorrowedStr<'de>>()?.0),
            "p" => self.price = Some(map.next_value::<BorrowedStr<'de>>()?.0),
            "q" => self.qty = Some(map.next_value::<BorrowedStr<'de>>()?.0),
            "i" => self.index_price = Some(map.next_value::<BorrowedStr<'de>>()?.0),
            "r" => self.funding_rate = Some(map.next_value::<BorrowedStr<'de>>()?.0),
            "m" => self.is_buyer_maker = Some(map.next_value::<bool>()?),
            // 2. 其余非热路径字段零分配直接跳过。
            _ => {
                let _ = map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(())
    }
}

impl<'de> Deserialize<'de> for RawStreamPayload<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct PayloadVisitor;

        impl<'de> Visitor<'de> for PayloadVisitor {
            type Value = RawStreamPayload<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("Binance fstream 载荷 JSON 对象")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut payload = RawStreamPayload::default();
                while let Some(key) = map.next_key::<BorrowedStr<'de>>()? {
                    payload.accept_field(&key.0, &mut map)?;
                }
                Ok(payload)
            }
        }

        deserializer.deserialize_map(PayloadVisitor)
    }
}

/// 顶层单趟解析容器：自动兼容组合流包装 `{"stream":...,"data":{...}}` 与单流裸报文 `{...}`。
struct RawFstreamEnvelope<'de> {
    stream: Option<Cow<'de, str>>,
    payload: RawStreamPayload<'de>,
}

impl<'de> Deserialize<'de> for RawFstreamEnvelope<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct EnvelopeVisitor;

        impl<'de> Visitor<'de> for EnvelopeVisitor {
            type Value = RawFstreamEnvelope<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("Binance fstream 组合流或单流 JSON 对象")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                // 1. 单趟遍历顶层键值，区分组合流字段与裸载荷字段。
                let mut stream: Option<Cow<'de, str>> = None;
                let mut data_payload: Option<RawStreamPayload<'de>> = None;
                let mut flat_payload = RawStreamPayload::default();

                while let Some(key) = map.next_key::<BorrowedStr<'de>>()? {
                    match key.0.as_ref() {
                        "stream" => stream = Some(map.next_value::<BorrowedStr<'de>>()?.0),
                        "data" => data_payload = Some(map.next_value::<RawStreamPayload<'de>>()?),
                        other => flat_payload.accept_field(other, &mut map)?,
                    }
                }

                // 2. 组合流优先取 `data` 载荷，否则使用顶层裸载荷。
                let payload = data_payload.unwrap_or(flat_payload);
                Ok(RawFstreamEnvelope { stream, payload })
            }
        }

        deserializer.deserialize_map(EnvelopeVisitor)
    }
}

/// REST `/fapi/v1/depth` 原始 JSON 结构（单趟借用解析，零中间拷贝）。
struct RawDepthSnapshot<'de> {
    last_update_id: u64,
    event_time_ms: Option<i64>,
    tx_time_ms: Option<i64>,
    bids: Vec<RawBookLevel<'de>>,
    asks: Vec<RawBookLevel<'de>>,
}

impl<'de> Deserialize<'de> for RawDepthSnapshot<'de> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct SnapshotVisitor;

        impl<'de> Visitor<'de> for SnapshotVisitor {
            type Value = RawDepthSnapshot<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("Binance /fapi/v1/depth 快照 JSON 对象")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                // 1. 单趟遍历深度快照键值，零拷贝提取买卖档位与更新号。
                let mut last_update_id: Option<u64> = None;
                let mut event_time_ms: Option<i64> = None;
                let mut tx_time_ms: Option<i64> = None;
                let mut bids: Option<Vec<RawBookLevel<'de>>> = None;
                let mut asks: Option<Vec<RawBookLevel<'de>>> = None;

                while let Some(key) = map.next_key::<BorrowedStr<'de>>()? {
                    match key.0.as_ref() {
                        "lastUpdateId" => last_update_id = Some(map.next_value::<u64>()?),
                        "E" => event_time_ms = Some(map.next_value::<i64>()?),
                        "T" => tx_time_ms = Some(map.next_value::<i64>()?),
                        "bids" => bids = Some(map.next_value::<Vec<RawBookLevel<'de>>>()?),
                        "asks" => asks = Some(map.next_value::<Vec<RawBookLevel<'de>>>()?),
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }

                // 2. 校验必填字段存在并组装原始快照结构。
                Ok(RawDepthSnapshot {
                    last_update_id: last_update_id
                        .ok_or_else(|| de::Error::missing_field("lastUpdateId"))?,
                    event_time_ms,
                    tx_time_ms,
                    bids: bids.ok_or_else(|| de::Error::missing_field("bids"))?,
                    asks: asks.ok_or_else(|| de::Error::missing_field("asks"))?,
                })
            }
        }

        deserializer.deserialize_map(SnapshotVisitor)
    }
}

/// REST `/fapi/v1/exchangeInfo` 顶层原始结构。
#[derive(Deserialize)]
struct RawExchangeInfo {
    #[serde(rename = "serverTime")]
    server_time: i64,
    symbols: Vec<RawSymbolInfo>,
}

/// `/fapi/v1/exchangeInfo` 中单个交易对条目。
#[derive(Deserialize)]
struct RawSymbolInfo {
    symbol: String,
    status: String,
    #[serde(rename = "contractType", default)]
    contract_type: String,
    #[serde(rename = "quoteAsset", default)]
    quote_asset: String,
    #[serde(rename = "pricePrecision", default)]
    price_precision: u32,
    #[serde(rename = "quantityPrecision", default)]
    quantity_precision: u32,
    #[serde(default)]
    filters: Vec<RawExchangeFilter>,
}

/// `/fapi/v1/exchangeInfo` 中单个过滤器条目。
#[derive(Deserialize)]
struct RawExchangeFilter {
    #[serde(rename = "filterType")]
    filter_type: String,
    #[serde(rename = "tickSize")]
    tick_size: Option<String>,
    #[serde(rename = "stepSize")]
    step_size: Option<String>,
    #[serde(rename = "minQty")]
    min_qty: Option<String>,
    notional: Option<String>,
    #[serde(rename = "minNotional")]
    min_notional: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    const RECV_TS: TimestampNs = TimestampNs(1_700_000_000_100_000_000);
    const PARSE_DONE_TS: TimestampNs = TimestampNs(1_700_000_000_100_005_000);

    #[test]
    fn parses_combined_and_raw_depth_delta_with_zero_qty_delete() {
        // 1. 组合流深度增量报文（包含 `qty == 0` 的撤档档位）。
        let combined = r#"{
            "stream": "btcusdt@depth@100ms",
            "data": {
                "e": "depthUpdate",
                "E": 1700000000050,
                "T": 1700000000048,
                "s": "BTCUSDT",
                "U": 1001,
                "u": 1005,
                "pu": 1000,
                "b": [["95123.40", "1.250"], ["95123.30", "0.000"]],
                "a": [["95123.50", "0.850"]]
            }
        }"#;

        let event = parse_fstream_message(combined, RECV_TS, PARSE_DONE_TS).unwrap();
        let delta = match event {
            MarketEvent::DepthDelta(delta) => Some(delta),
            _ => None,
        }
        .expect("期望 DepthDelta");
        assert_eq!(delta.symbol.as_str(), "BTCUSDT");
        assert_eq!(delta.first_update_id, 1001);
        assert_eq!(delta.final_update_id, 1005);
        assert_eq!(delta.prev_final_update_id, 1000);
        assert_eq!(delta.bids.len(), 2);
        assert_eq!(delta.bids[0].price.as_decimal(), Decimal::new(951_2340, 2));
        assert_eq!(delta.bids[1].qty, Decimal::ZERO);
        assert_eq!(delta.asks[0].qty, Decimal::new(850, 3));
        assert_eq!(
            delta.trace.exchange_ts,
            TimestampNs(1_700_000_000_050_000_000)
        );
        assert_eq!(delta.trace.recv_ts, RECV_TS);
        assert_eq!(delta.trace.parse_done_ts, Some(PARSE_DONE_TS));

        // 2. 单流裸报文应产出完全一致的领域事件。
        let raw = r#"{
            "e": "depthUpdate",
            "E": 1700000000050,
            "s": "BTCUSDT",
            "U": 1001,
            "u": 1005,
            "pu": 1000,
            "b": [["95123.40", "1.250"], ["95123.30", "0.000"]],
            "a": [["95123.50", "0.850"]]
        }"#;
        let raw_event = parse_fstream_bytes(raw.as_bytes(), RECV_TS, PARSE_DONE_TS).unwrap();
        assert_eq!(raw_event, MarketEvent::DepthDelta(delta));
    }

    #[test]
    fn parses_book_ticker_combined_and_without_e_field() {
        // 1. 标准组合流 bookTicker（含 `e` 与 `E`/`T`）。
        let combined = r#"{
            "stream": "ethusdt@bookTicker",
            "data": {
                "e": "bookTicker",
                "u": 888999,
                "E": 1700000000060,
                "T": 1700000000059,
                "s": "ETHUSDT",
                "b": "3200.10",
                "B": "12.500",
                "a": "3200.20",
                "A": "8.750"
            }
        }"#;
        let event = parse_fstream_message(combined, RECV_TS, PARSE_DONE_TS).unwrap();
        let ticker = match event {
            MarketEvent::BookTicker(ticker) => Some(ticker),
            _ => None,
        }
        .expect("期望 BookTicker");
        assert_eq!(ticker.symbol.as_str(), "ETHUSDT");
        assert_eq!(ticker.update_id, 888_999);
        assert_eq!(ticker.bid_price.as_decimal(), Decimal::new(320_010, 2));
        assert_eq!(ticker.bid_qty.as_decimal(), Decimal::new(12_500, 3));
        assert_eq!(ticker.ask_price.as_decimal(), Decimal::new(320_020, 2));
        assert_eq!(ticker.ask_qty.as_decimal(), Decimal::new(8_750, 3));
        assert_eq!(
            ticker.trace.exchange_ts,
            TimestampNs(1_700_000_000_060_000_000)
        );

        // 2. 兼容缺省 `e` 且仅提供 `T` 的裸 bookTicker 报文。
        let no_e = r#"{
            "u": 889000,
            "T": 1700000000065,
            "s": "ETHUSDT",
            "b": "3200.15",
            "B": "1.000",
            "a": "3200.25",
            "A": "2.000"
        }"#;
        let fallback = parse_fstream_message(no_e, RECV_TS, PARSE_DONE_TS).unwrap();
        assert!(matches!(fallback, MarketEvent::BookTicker(_)));
    }

    #[test]
    fn parses_agg_trade_and_maps_buyer_maker_to_taker_side() {
        // 1. `m == true`（买方挂单做市）-> 卖方主动吃单 `Side::Sell`。
        let sell_taker = r#"{
            "stream": "btcusdt@aggTrade",
            "data": {
                "e": "aggTrade",
                "E": 1700000000070,
                "a": 5933014,
                "s": "BTCUSDT",
                "p": "95123.40",
                "q": "0.025",
                "f": 100,
                "l": 105,
                "T": 1700000000068,
                "m": true
            }
        }"#;
        let event_sell = parse_fstream_message(sell_taker, RECV_TS, PARSE_DONE_TS).unwrap();
        let trade_sell = match event_sell {
            MarketEvent::AggTrade(trade) => Some(trade),
            _ => None,
        }
        .expect("期望 AggTrade");
        assert_eq!(trade_sell.agg_trade_id, 5_933_014);
        assert_eq!(trade_sell.taker_side, Side::Sell);
        assert_eq!(trade_sell.price.as_decimal(), Decimal::new(951_2340, 2));
        assert_eq!(trade_sell.qty.as_decimal(), Decimal::new(25, 3));

        // 2. `m == false`（卖方挂单做市）-> 买方主动吃单 `Side::Buy`。
        let buy_taker = r#"{
            "e": "aggTrade",
            "E": 1700000000075,
            "a": 5933015,
            "s": "BTCUSDT",
            "p": "95123.50",
            "q": "0.100",
            "m": false
        }"#;
        let event_buy = parse_fstream_message(buy_taker, RECV_TS, PARSE_DONE_TS).unwrap();
        let trade_buy = match event_buy {
            MarketEvent::AggTrade(trade) => Some(trade),
            _ => None,
        }
        .expect("期望 AggTrade");
        assert_eq!(trade_buy.taker_side, Side::Buy);
    }

    #[test]
    fn parses_mark_price_with_negative_and_scientific_funding_rate() {
        // 1. 验证负值资金费率与定点科学计数法字符串均可无损解析为 Decimal。
        let payload = r#"{
            "stream": "btcusdt@markPrice@1s",
            "data": {
                "e": "markPriceUpdate",
                "E": 1700000000080,
                "s": "BTCUSDT",
                "p": "95120.12345678",
                "i": "95119.50000000",
                "P": "95121.00000000",
                "r": "-2.5e-5",
                "T": 1700006400000
            }
        }"#;
        let event = parse_fstream_message(payload, RECV_TS, PARSE_DONE_TS).unwrap();
        let mark = match event {
            MarketEvent::MarkPrice(mark) => Some(mark),
            _ => None,
        }
        .expect("期望 MarkPrice");
        assert_eq!(mark.symbol.as_str(), "BTCUSDT");
        assert_eq!(
            mark.mark_price.as_decimal(),
            Decimal::from_str("95120.12345678").unwrap()
        );
        assert_eq!(
            mark.index_price.as_decimal(),
            Decimal::from_str("95119.50000000").unwrap()
        );
        assert_eq!(mark.funding_rate, Decimal::from_str("-0.000025").unwrap());
        assert_eq!(
            mark.next_funding_time,
            TimestampNs(1_700_006_400_000_000_000)
        );
    }

    #[test]
    fn rejects_malformed_negative_price_zero_qty_invalid_decimal_and_unknown_stream() {
        // 1. 负价格拒收。
        let neg_price = r#"{"e":"aggTrade","E":1700000000000,"a":1,"s":"BTCUSDT","p":"-10.0","q":"1.0","m":false}"#;
        assert!(matches!(
            parse_fstream_message(neg_price, RECV_TS, PARSE_DONE_TS),
            Err(ExchangeError::Core(CoreError::NonPositivePrice(_)))
        ));

        // 2. 成交零量拒收。
        let zero_qty = r#"{"e":"aggTrade","E":1700000000000,"a":1,"s":"BTCUSDT","p":"10.0","q":"0","m":false}"#;
        assert!(matches!(
            parse_fstream_message(zero_qty, RECV_TS, PARSE_DONE_TS),
            Err(ExchangeError::Core(CoreError::NonPositiveQuantity(_)))
        ));

        // 3. 深度增量负数量拒收。
        let neg_delta_qty = r#"{"e":"depthUpdate","E":1700000000000,"s":"BTCUSDT","U":1,"u":2,"pu":0,"b":[["100.0","-0.1"]],"a":[]}"#;
        assert!(matches!(
            parse_fstream_message(neg_delta_qty, RECV_TS, PARSE_DONE_TS),
            Err(ExchangeError::InvalidNumber { field: "b", .. })
        ));

        // 4. U > u 反转批次拒收。
        let inverted_seq = r#"{"e":"depthUpdate","E":1700000000000,"s":"BTCUSDT","U":10,"u":5,"pu":4,"b":[],"a":[]}"#;
        assert!(matches!(
            parse_fstream_message(inverted_seq, RECV_TS, PARSE_DONE_TS),
            Err(ExchangeError::InvalidNumber { field: "U/u", .. })
        ));

        // 5. 非法 Decimal（含 NaN）拒收。
        let nan_price = r#"{"e":"markPriceUpdate","E":1700000000000,"s":"BTCUSDT","p":"NaN","i":"100","r":"0.0001","T":1700006400000}"#;
        assert!(matches!(
            parse_fstream_message(nan_price, RECV_TS, PARSE_DONE_TS),
            Err(ExchangeError::InvalidDecimal { field: "p", .. })
        ));

        // 6. 未知流事件拒收。
        let unknown =
            r#"{"stream":"btcusdt@kline_1m","data":{"e":"kline","E":1700000000000,"s":"BTCUSDT"}}"#;
        assert!(matches!(
            parse_fstream_message(unknown, RECV_TS, PARSE_DONE_TS),
            Err(ExchangeError::UnknownStream { .. })
        ));

        // 7. 快照零量档位拒收。
        let btc = Symbol::new("BTCUSDT").unwrap();
        let bad_snapshot = r#"{"lastUpdateId":100,"E":1700000000000,"T":1700000000000,"bids":[["100.0","0"]],"asks":[]}"#;
        assert!(matches!(
            parse_depth_snapshot(&btc, bad_snapshot, RECV_TS, PARSE_DONE_TS),
            Err(ExchangeError::Core(CoreError::NonPositiveQuantity(_)))
        ));
    }

    #[test]
    fn parses_depth_snapshot_accurately() {
        let btc = Symbol::new("BTCUSDT").unwrap();
        let raw = r#"{
            "lastUpdateId": 494269132834,
            "E": 1796376254391,
            "T": 1796376254385,
            "bids": [["51039.60", "93.4347"], ["51039.50", "98.2058"]],
            "asks": [["51040.20", "693.6173"]]
        }"#;

        let snapshot = parse_depth_snapshot(&btc, raw, RECV_TS, PARSE_DONE_TS).unwrap();
        assert_eq!(snapshot.symbol, btc);
        assert_eq!(snapshot.last_update_id, 494_269_132_834);
        assert_eq!(snapshot.bids.len(), 2);
        assert_eq!(snapshot.asks.len(), 1);
        assert_eq!(
            snapshot.bids[0].price.as_decimal(),
            Decimal::from_str("51039.60").unwrap()
        );
        assert_eq!(snapshot.asks[0].qty, Decimal::from_str("693.6173").unwrap());
        assert_eq!(
            snapshot.trace.exchange_ts,
            TimestampNs(1_796_376_254_391_000_000)
        );
    }

    #[test]
    fn parses_exchange_info_skips_delivery_and_converts_instrument_spec() {
        let raw = r#"{
            "timezone": "UTC",
            "serverTime": 1796350068477,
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
                },
                {
                    "symbol": "测试测试USDT",
                    "status": "TRADING",
                    "contractType": "PERPETUAL",
                    "quoteAsset": "USDT",
                    "pricePrecision": 2,
                    "quantityPrecision": 3,
                    "filters": []
                }
            ]
        }"#;

        let info = parse_exchange_info(raw).unwrap();
        assert_eq!(info.server_time, TimestampNs(1_796_350_068_477_000_000));
        assert_eq!(info.symbols.len(), 1);
        assert_eq!(info.skipped_non_perpetual, 1);
        assert_eq!(info.skipped_invalid_symbols, 1);

        let btc = Symbol::new("BTCUSDT").unwrap();
        let sym_info = info.find(&btc).unwrap();
        assert_eq!(sym_info.status, "TRADING");
        assert_eq!(sym_info.contract_type, "PERPETUAL");
        assert_eq!(sym_info.quote_asset, "USDT");
        assert_eq!(sym_info.price_tick, Decimal::from_str("0.10").unwrap());
        assert_eq!(sym_info.qty_step, Decimal::from_str("0.001").unwrap());
        assert_eq!(sym_info.min_qty, Decimal::from_str("0.001").unwrap());
        assert_eq!(sym_info.min_notional, Decimal::from_str("5").unwrap());
        assert_eq!(sym_info.price_precision, 2);
        assert_eq!(sym_info.quantity_precision, 3);

        let spec = sym_info
            .to_instrument_spec(20, Decimal::new(2, 0), Decimal::new(5, 0))
            .unwrap();
        assert_eq!(spec.symbol, btc);
        assert_eq!(spec.price_tick, Decimal::from_str("0.10").unwrap());
        assert_eq!(spec.max_leverage, 20);
    }

    #[test]
    fn handles_field_order_independence_and_rejects_json_float_levels_or_bad_filters() {
        // 1. 组合流中 `data` 在 `stream` 之前仍能单趟无损解析。
        let reversed_envelope = r#"{
            "data": {
                "m": true,
                "q": "0.500",
                "p": "95000.50",
                "s": "BTCUSDT",
                "a": 42,
                "E": 1700000000000,
                "e": "aggTrade"
            },
            "stream": "btcusdt@aggTrade"
        }"#;
        let event = parse_fstream_message(reversed_envelope, RECV_TS, PARSE_DONE_TS).unwrap();
        assert!(matches!(
            event,
            MarketEvent::AggTrade(ref t) if t.agg_trade_id == 42 && t.taker_side == Side::Sell
        ));

        // 2. 价格/数量使用 JSON 浮点数字而非字符串必须拒收（零 f64 铁律）。
        let float_level = r#"{"e":"depthUpdate","E":1700000000000,"s":"BTCUSDT","U":1,"u":2,"pu":0,"b":[[95000.1, 1.0]],"a":[]}"#;
        assert!(matches!(
            parse_fstream_message(float_level, RECV_TS, PARSE_DONE_TS),
            Err(ExchangeError::JsonParse { .. })
        ));

        // 3. 同包同时含合法 BTCUSDT 与过滤器异常合约（TUSDT minQty=0、ELSAUSDT tickSize=0）时，
        //    不得拖垮整包解析：BTCUSDT 成功返回，查询异常合约明确返回 InvalidExchangeFilter。
        let mixed_exchange_info = r#"{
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
        let info = parse_exchange_info(mixed_exchange_info).unwrap();
        assert_eq!(info.symbols.len(), 1);
        assert_eq!(info.skipped_invalid_filters, 2);

        let btc = Symbol::new("BTCUSDT").unwrap();
        let tusdt = Symbol::new("TUSDT").unwrap();
        let elsausdt = Symbol::new("ELSAUSDT").unwrap();
        let missing = Symbol::new("NOPEUSDT").unwrap();

        assert_eq!(info.find_checked(&btc).unwrap().symbol, btc);
        assert!(info.invalid_filter_reason(&tusdt).is_some());
        assert!(matches!(
            info.find_checked(&tusdt),
            Err(ExchangeError::InvalidExchangeFilter { ref symbol, ref detail })
                if symbol == "TUSDT" && detail.contains("minQty")
        ));
        assert!(matches!(
            info.find_checked(&elsausdt),
            Err(ExchangeError::InvalidExchangeFilter { ref symbol, ref detail })
                if symbol == "ELSAUSDT" && detail.contains("tickSize")
        ));
        assert!(matches!(
            info.find_checked(&missing),
            Err(ExchangeError::SymbolNotFound(ref s)) if s == "NOPEUSDT"
        ));
    }
}
