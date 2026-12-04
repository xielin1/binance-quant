//! 确定性二进制 WAL 编解码器（零 `f64`、定长 16 字节 `Decimal`、`crc32fast` 帧校验）。
//!
//! 文件布局：
//! - 文件头（8 字节）：`[magic: 4B = b"BQWL"][version: u32 LE = 1]`
//! - 数据帧：`[seq: u64 LE][payload_len: u32 LE][crc32: u32 LE][payload: payload_len B]`
//!   其中 `crc32` 覆盖 `seq (8B) + payload_len (4B) + payload`。

use rust_decimal::Decimal;

use bquant_core::{
    AggTradeEvent, BookLevel, BookTickerEvent, DepthDeltaEvent, DepthSnapshotEvent,
    FeedStatusEvent, FeedStatusKind, LatencyTrace, MarkPriceEvent, MarketEvent, Price, Quantity,
    Side, Symbol, TimestampNs,
};

use crate::error::MarketDataError;

/// WAL 文件 4 字节魔数标识。
pub const WAL_MAGIC: [u8; 4] = *b"BQWL";

/// WAL 当前二进制协议版本。
pub const WAL_VERSION: u32 = 1;

/// WAL 文件头固定字节数（魔数 4 字节 + 版本 4 字节）。
pub const WAL_HEADER_LEN: usize = 8;

/// WAL 单帧固定头字节数（`seq: 8` + `payload_len: 4` + `crc32: 4`）。
pub const WAL_FRAME_HEADER_LEN: usize = 16;

/// WAL 单帧允许的最大载荷大小（16 MiB，防止损坏长度字段导致 OOM）。
pub const WAL_MAX_PAYLOAD_LEN: usize = 16 * 1024 * 1024;

/// `FeedStatusEvent.reason` 允许的最大 UTF-8 字节长度（防止异常日志或损坏帧导致无界写入/分配）。
pub const WAL_MAX_REASON_LEN: usize = 4096;

/// `rust_decimal::Decimal::serialize()` 固定字节长度。
const DECIMAL_WIRE_LEN: usize = 16;

/// 单个 `BookLevel` 编码后固定字节数（`Price` 16B + `qty` 16B）。
const BOOK_LEVEL_WIRE_LEN: usize = DECIMAL_WIRE_LEN * 2;

/// `MarketEvent` 变体编码标签。
const EVENT_TAG_BOOK_TICKER: u8 = 1;
const EVENT_TAG_DEPTH_SNAPSHOT: u8 = 2;
const EVENT_TAG_DEPTH_DELTA: u8 = 3;
const EVENT_TAG_AGG_TRADE: u8 = 4;
const EVENT_TAG_MARK_PRICE: u8 = 5;
const EVENT_TAG_FEED_STATUS: u8 = 6;

/// `Side` 变体编码标签。
const SIDE_TAG_BUY: u8 = 0;
const SIDE_TAG_SELL: u8 = 1;

/// `FeedStatusKind` 变体编码标签。
const FEED_STATUS_TAG_CONNECTED: u8 = 0;
const FEED_STATUS_TAG_DISCONNECTED: u8 = 1;
const FEED_STATUS_TAG_STALE: u8 = 2;

/// `LatencyTrace` 可选字段位掩码。
const TRACE_FLAG_PARSE_DONE: u8 = 1 << 0;
const TRACE_FLAG_FEATURE_DONE: u8 = 1 << 1;
const TRACE_FLAG_INFER_DONE: u8 = 1 << 2;
const TRACE_FLAG_RISK_DONE: u8 = 1 << 3;
const TRACE_FLAG_WIRE_SEND: u8 = 1 << 4;
const TRACE_FLAG_ACK_RECV: u8 = 1 << 5;
const TRACE_FLAGS_VALID_MASK: u8 = 0b0011_1111;

/// `rust_decimal` 序列化头部的合法保留位掩码（仅允许符号位 bit31 与 scale bits16..=23）。
const DECIMAL_FLAGS_RESERVED_MASK: u32 = 0x7F00_FFFF;

/// `rust_decimal` 最大允许小数位数。
const DECIMAL_MAX_SCALE: u32 = 28;

/// 单条已通过 CRC32 校验的 WAL 帧。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFrame {
    /// 严格单调递增的帧序列号（从 1 开始）。
    pub seq: u64,
    /// 解码还原的市场事件。
    pub event: MarketEvent,
}

/// 生成 8 字节 WAL 文件头。
#[must_use]
pub fn encode_file_header() -> [u8; WAL_HEADER_LEN] {
    // 1. 按固定小端格式拼装魔数与协议版本号。
    let mut header = [0u8; WAL_HEADER_LEN];
    header[0..4].copy_from_slice(&WAL_MAGIC);
    header[4..8].copy_from_slice(&WAL_VERSION.to_le_bytes());
    header
}

/// 严格校验 8 字节 WAL 文件头（魔数与版本号）。
pub fn validate_file_header(bytes: &[u8]) -> Result<(), MarketDataError> {
    // 1. 校验文件头长度不少于 8 字节。
    if bytes.len() < WAL_HEADER_LEN {
        return Err(MarketDataError::WalCorruptedHeader {
            expected_bytes: WAL_HEADER_LEN,
            actual_bytes: bytes.len(),
        });
    }

    // 2. 校验 4 字节魔数。
    let actual_magic = [bytes[0], bytes[1], bytes[2], bytes[3]];
    if actual_magic != WAL_MAGIC {
        return Err(MarketDataError::WalInvalidMagic {
            expected: WAL_MAGIC,
            actual: actual_magic,
        });
    }

    // 3. 校验小端 4 字节协议版本号。
    let actual_version = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
    if actual_version != WAL_VERSION {
        return Err(MarketDataError::WalUnsupportedVersion {
            expected: WAL_VERSION,
            actual: actual_version,
        });
    }

    Ok(())
}

/// 计算单帧 CRC32 校验和（严格覆盖 `seq + payload_len + payload`）。
#[must_use]
pub fn frame_crc32(seq: u64, payload_len: u32, payload: &[u8]) -> u32 {
    // 1. 使用 `crc32fast` 依次喂入小端 `seq`、小端 `payload_len` 与原始载荷。
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&seq.to_le_bytes());
    hasher.update(&payload_len.to_le_bytes());
    hasher.update(payload);
    hasher.finalize()
}

/// 将 `MarketEvent` 编码追加到目标字节缓冲区（支持全部 6 种变体，零 `f64`）。
pub fn encode_market_event(event: &MarketEvent, out: &mut Vec<u8>) -> Result<(), MarketDataError> {
    // 1. 记录初始偏移，确保出错时可回滚不留下脏字节。
    let start = out.len();
    let result = match event {
        MarketEvent::BookTicker(ev) => encode_book_ticker(ev, out),
        MarketEvent::DepthSnapshot(ev) => encode_depth_snapshot(ev, out),
        MarketEvent::DepthDelta(ev) => encode_depth_delta(ev, out),
        MarketEvent::AggTrade(ev) => encode_agg_trade(ev, out),
        MarketEvent::MarkPrice(ev) => encode_mark_price(ev, out),
        MarketEvent::FeedStatus(ev) => encode_feed_status(ev, out),
    };

    // 2. 若编码失败则截断回滚至调用前长度。
    if result.is_err() {
        out.truncate(start);
    }
    result
}

/// 将单条事件封装为完整 WAL 二进制帧并追加写入 `out`，返回本帧写入总字节数。
pub fn encode_frame(
    seq: u64,
    event: &MarketEvent,
    out: &mut Vec<u8>,
) -> Result<usize, MarketDataError> {
    // 1. 记录起始位置并预留 16 字节帧头占位。
    let start = out.len();
    out.extend_from_slice(&[0u8; WAL_FRAME_HEADER_LEN]);

    // 2. 将事件载荷写入帧头之后；失败时立即回滚缓冲。
    if let Err(err) = encode_market_event(event, out) {
        out.truncate(start);
        return Err(err);
    }

    // 3. 校验载荷大小未超过单帧上限且可无损转入 `u32`。
    let payload_start = start + WAL_FRAME_HEADER_LEN;
    let payload_len = out.len() - payload_start;
    if payload_len > WAL_MAX_PAYLOAD_LEN {
        out.truncate(start);
        return Err(MarketDataError::WalPayloadTooLarge {
            size: payload_len,
            max_size: WAL_MAX_PAYLOAD_LEN,
        });
    }
    let Ok(payload_len_u32) = u32::try_from(payload_len) else {
        out.truncate(start);
        return Err(MarketDataError::WalPayloadTooLarge {
            size: payload_len,
            max_size: WAL_MAX_PAYLOAD_LEN,
        });
    };

    // 4. 计算覆盖 `seq + payload_len + payload` 的 CRC32 并回填 16 字节帧头。
    let crc32 = frame_crc32(seq, payload_len_u32, &out[payload_start..]);
    out[start..start + 8].copy_from_slice(&seq.to_le_bytes());
    out[start + 8..start + 12].copy_from_slice(&payload_len_u32.to_le_bytes());
    out[start + 12..start + 16].copy_from_slice(&crc32.to_le_bytes());

    Ok(WAL_FRAME_HEADER_LEN + payload_len)
}

/// 从已通过 CRC 校验的载荷切片解码出 `MarketEvent`（严格校验尾部无多余字节）。
pub fn decode_market_event(seq: u64, payload: &[u8]) -> Result<MarketEvent, MarketDataError> {
    // 1. 构造边界安全的只读切片游标并读取事件变体标签。
    let mut reader = SliceReader::new(seq, payload);
    let tag = reader.read_u8()?;

    // 2. 按标签分发解码全部 6 种市场事件变体。
    let event = match tag {
        EVENT_TAG_BOOK_TICKER => MarketEvent::BookTicker(decode_book_ticker(&mut reader)?),
        EVENT_TAG_DEPTH_SNAPSHOT => MarketEvent::DepthSnapshot(decode_depth_snapshot(&mut reader)?),
        EVENT_TAG_DEPTH_DELTA => MarketEvent::DepthDelta(decode_depth_delta(&mut reader)?),
        EVENT_TAG_AGG_TRADE => MarketEvent::AggTrade(decode_agg_trade(&mut reader)?),
        EVENT_TAG_MARK_PRICE => MarketEvent::MarkPrice(decode_mark_price(&mut reader)?),
        EVENT_TAG_FEED_STATUS => MarketEvent::FeedStatus(decode_feed_status(&mut reader)?),
        other => {
            return Err(MarketDataError::WalInvalidPayload {
                seq,
                detail: format!("未知的 MarketEvent 变体标签: {other}"),
            });
        }
    };

    // 3. 拒绝载荷尾部存在未消费的多余字节，确保编解码格式严格唯一。
    if reader.remaining() != 0 {
        return Err(MarketDataError::WalInvalidPayload {
            seq,
            detail: format!("载荷尾部存在 {} 字节未解析残留数据", reader.remaining()),
        });
    }

    Ok(event)
}

/// 从字节切片起始处解码并校验一整条 WAL 帧，返回 `(WalFrame, 已消费字节数)`。
pub fn decode_frame(bytes: &[u8]) -> Result<(WalFrame, usize), MarketDataError> {
    // 1. 校验切片至少包含完整 16 字节帧头。
    if bytes.len() < WAL_FRAME_HEADER_LEN {
        return Err(MarketDataError::WalTruncatedFrame {
            offset: 0,
            expected_bytes: WAL_FRAME_HEADER_LEN,
            actual_bytes: bytes.len(),
        });
    }

    // 2. 解析小端 `seq`、`payload_len` 与 `crc32`。
    let seq = u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]);
    let payload_len_u32 = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    let expected_crc = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);

    // 3. 校验载荷长度上限与切片完整性。
    let payload_len = payload_len_u32 as usize;
    if payload_len > WAL_MAX_PAYLOAD_LEN {
        return Err(MarketDataError::WalPayloadTooLarge {
            size: payload_len,
            max_size: WAL_MAX_PAYLOAD_LEN,
        });
    }
    let total_len = WAL_FRAME_HEADER_LEN + payload_len;
    if bytes.len() < total_len {
        return Err(MarketDataError::WalTruncatedFrame {
            offset: 0,
            expected_bytes: total_len,
            actual_bytes: bytes.len(),
        });
    }

    // 4. 校验帧 CRC32，防止任何位翻转或篡改进入下游。
    let payload = &bytes[WAL_FRAME_HEADER_LEN..total_len];
    let actual_crc = frame_crc32(seq, payload_len_u32, payload);
    if actual_crc != expected_crc {
        return Err(MarketDataError::WalCrcMismatch {
            seq,
            expected: expected_crc,
            actual: actual_crc,
        });
    }

    // 5. 解码事件载荷并返回完整帧与消费字节数。
    let event = decode_market_event(seq, payload)?;
    Ok((WalFrame { seq, event }, total_len))
}

/// 编码 `BookTickerEvent`。
fn encode_book_ticker(ev: &BookTickerEvent, out: &mut Vec<u8>) -> Result<(), MarketDataError> {
    // 1. 写入变体标签、交易对、更新号、买卖一档定点价量及延迟打点。
    out.push(EVENT_TAG_BOOK_TICKER);
    encode_symbol(&ev.symbol, out)?;
    out.extend_from_slice(&ev.update_id.to_le_bytes());
    out.extend_from_slice(&ev.bid_price.as_decimal().serialize());
    out.extend_from_slice(&ev.bid_qty.as_decimal().serialize());
    out.extend_from_slice(&ev.ask_price.as_decimal().serialize());
    out.extend_from_slice(&ev.ask_qty.as_decimal().serialize());
    encode_latency_trace(&ev.trace, out);
    Ok(())
}

/// 编码 `DepthSnapshotEvent`。
fn encode_depth_snapshot(
    ev: &DepthSnapshotEvent,
    out: &mut Vec<u8>,
) -> Result<(), MarketDataError> {
    // 1. 写入变体标签、交易对、快照末更新号、全量买卖档位及延迟打点。
    out.push(EVENT_TAG_DEPTH_SNAPSHOT);
    encode_symbol(&ev.symbol, out)?;
    out.extend_from_slice(&ev.last_update_id.to_le_bytes());
    encode_book_levels(&ev.bids, out)?;
    encode_book_levels(&ev.asks, out)?;
    encode_latency_trace(&ev.trace, out);
    Ok(())
}

/// 编码 `DepthDeltaEvent`。
fn encode_depth_delta(ev: &DepthDeltaEvent, out: &mut Vec<u8>) -> Result<(), MarketDataError> {
    // 1. 写入变体标签、交易对、`U / u / pu` 序列号、买卖盘增量档位及延迟打点。
    out.push(EVENT_TAG_DEPTH_DELTA);
    encode_symbol(&ev.symbol, out)?;
    out.extend_from_slice(&ev.first_update_id.to_le_bytes());
    out.extend_from_slice(&ev.final_update_id.to_le_bytes());
    out.extend_from_slice(&ev.prev_final_update_id.to_le_bytes());
    encode_book_levels(&ev.bids, out)?;
    encode_book_levels(&ev.asks, out)?;
    encode_latency_trace(&ev.trace, out);
    Ok(())
}

/// 编码 `AggTradeEvent`。
fn encode_agg_trade(ev: &AggTradeEvent, out: &mut Vec<u8>) -> Result<(), MarketDataError> {
    // 1. 写入变体标签、交易对、归集成交 ID、价量、吃单方向及延迟打点。
    out.push(EVENT_TAG_AGG_TRADE);
    encode_symbol(&ev.symbol, out)?;
    out.extend_from_slice(&ev.agg_trade_id.to_le_bytes());
    out.extend_from_slice(&ev.price.as_decimal().serialize());
    out.extend_from_slice(&ev.qty.as_decimal().serialize());
    out.push(match ev.taker_side {
        Side::Buy => SIDE_TAG_BUY,
        Side::Sell => SIDE_TAG_SELL,
    });
    encode_latency_trace(&ev.trace, out);
    Ok(())
}

/// 编码 `MarkPriceEvent`。
fn encode_mark_price(ev: &MarkPriceEvent, out: &mut Vec<u8>) -> Result<(), MarketDataError> {
    // 1. 写入变体标签、交易对、标记价、指数价、资金费率、下次结算时间及延迟打点。
    out.push(EVENT_TAG_MARK_PRICE);
    encode_symbol(&ev.symbol, out)?;
    out.extend_from_slice(&ev.mark_price.as_decimal().serialize());
    out.extend_from_slice(&ev.index_price.as_decimal().serialize());
    out.extend_from_slice(&ev.funding_rate.serialize());
    out.extend_from_slice(&ev.next_funding_time.as_nanos().to_le_bytes());
    encode_latency_trace(&ev.trace, out);
    Ok(())
}

/// 编码 `FeedStatusEvent`（严格限制 `reason` 字节上限 `WAL_MAX_REASON_LEN`）。
fn encode_feed_status(ev: &FeedStatusEvent, out: &mut Vec<u8>) -> Result<(), MarketDataError> {
    // 1. 校验原因文本长度未超过上限，避免异常报文膨胀 WAL 帧。
    let reason_bytes = ev.reason.as_bytes();
    if reason_bytes.len() > WAL_MAX_REASON_LEN {
        return Err(MarketDataError::WalInvalidPayload {
            seq: 0,
            detail: format!(
                "FeedStatusEvent.reason 长度超限: 实际 {} 字节，最大允许 {WAL_MAX_REASON_LEN} 字节",
                reason_bytes.len()
            ),
        });
    }
    let reason_len =
        u16::try_from(reason_bytes.len()).map_err(|_| MarketDataError::WalInvalidPayload {
            seq: 0,
            detail: format!(
                "FeedStatusEvent.reason 长度超出 u16 范围: {}",
                reason_bytes.len()
            ),
        })?;

    // 2. 写入变体标签、交易对、状态枚举字节、限长 UTF-8 原因文本及延迟打点。
    out.push(EVENT_TAG_FEED_STATUS);
    encode_symbol(&ev.symbol, out)?;
    out.push(match ev.status {
        FeedStatusKind::Connected => FEED_STATUS_TAG_CONNECTED,
        FeedStatusKind::Disconnected => FEED_STATUS_TAG_DISCONNECTED,
        FeedStatusKind::Stale => FEED_STATUS_TAG_STALE,
    });
    out.extend_from_slice(&reason_len.to_le_bytes());
    out.extend_from_slice(reason_bytes);
    encode_latency_trace(&ev.trace, out);
    Ok(())
}

/// 编码交易对名称（2 字节小端长度 + ASCII 字节）。
fn encode_symbol(symbol: &Symbol, out: &mut Vec<u8>) -> Result<(), MarketDataError> {
    // 1. 将交易对长度安全转换为 `u16` 后写入长度与原始字节。
    let bytes = symbol.as_str().as_bytes();
    let len = u16::try_from(bytes.len()).map_err(|_| MarketDataError::WalInvalidPayload {
        seq: 0,
        detail: format!("交易对长度超出 u16 范围: {}", bytes.len()),
    })?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

/// 编码盘口档位列表（4 字节小端条数 + 逐条定长 32 字节价量）。
fn encode_book_levels(levels: &[BookLevel], out: &mut Vec<u8>) -> Result<(), MarketDataError> {
    // 1. 写入档位数量并预分配连续字节空间。
    let count = u32::try_from(levels.len()).map_err(|_| MarketDataError::WalInvalidPayload {
        seq: 0,
        detail: format!("盘口档位数量超出 u32 范围: {}", levels.len()),
    })?;
    out.extend_from_slice(&count.to_le_bytes());
    out.reserve(levels.len().saturating_mul(BOOK_LEVEL_WIRE_LEN));

    // 2. 按顺序以 16 字节定长二进制写入每个档位的价格与挂单量。
    for level in levels {
        out.extend_from_slice(&level.price.as_decimal().serialize());
        out.extend_from_slice(&level.qty.serialize());
    }
    Ok(())
}

/// 编码 `LatencyTrace`（固定 16 字节基础时间 + 1 字节位掩码 + 仅存在的可选时间戳）。
fn encode_latency_trace(trace: &LatencyTrace, out: &mut Vec<u8>) {
    // 1. 写入交易所事件时间与本机收包时间。
    out.extend_from_slice(&trace.exchange_ts.as_nanos().to_le_bytes());
    out.extend_from_slice(&trace.recv_ts.as_nanos().to_le_bytes());

    // 2. 组装 6 个可选阶段时间戳的存在位掩码。
    let mut flags = 0u8;
    if trace.parse_done_ts.is_some() {
        flags |= TRACE_FLAG_PARSE_DONE;
    }
    if trace.feature_done_ts.is_some() {
        flags |= TRACE_FLAG_FEATURE_DONE;
    }
    if trace.infer_done_ts.is_some() {
        flags |= TRACE_FLAG_INFER_DONE;
    }
    if trace.risk_done_ts.is_some() {
        flags |= TRACE_FLAG_RISK_DONE;
    }
    if trace.wire_send_ts.is_some() {
        flags |= TRACE_FLAG_WIRE_SEND;
    }
    if trace.ack_recv_ts.is_some() {
        flags |= TRACE_FLAG_ACK_RECV;
    }
    out.push(flags);

    // 3. 按固定顺序依次写入非空的可选纳秒时间戳。
    for ts in [
        trace.parse_done_ts,
        trace.feature_done_ts,
        trace.infer_done_ts,
        trace.risk_done_ts,
        trace.wire_send_ts,
        trace.ack_recv_ts,
    ]
    .into_iter()
    .flatten()
    {
        out.extend_from_slice(&ts.as_nanos().to_le_bytes());
    }
}

/// 解码 `BookTickerEvent`。
fn decode_book_ticker(reader: &mut SliceReader<'_>) -> Result<BookTickerEvent, MarketDataError> {
    // 1. 按编码顺序读取并校验每个强类型领域字段。
    let symbol = reader.read_symbol()?;
    let update_id = reader.read_u64()?;
    let bid_price = reader.read_price()?;
    let bid_qty = reader.read_quantity()?;
    let ask_price = reader.read_price()?;
    let ask_qty = reader.read_quantity()?;
    let trace = reader.read_latency_trace()?;

    Ok(BookTickerEvent {
        symbol,
        update_id,
        bid_price,
        bid_qty,
        ask_price,
        ask_qty,
        trace,
    })
}

/// 解码 `DepthSnapshotEvent`。
fn decode_depth_snapshot(
    reader: &mut SliceReader<'_>,
) -> Result<DepthSnapshotEvent, MarketDataError> {
    // 1. 按编码顺序读取交易对、快照末更新号、全量买卖档位与延迟打点。
    let symbol = reader.read_symbol()?;
    let last_update_id = reader.read_u64()?;
    let bids = reader.read_book_levels()?;
    let asks = reader.read_book_levels()?;
    let trace = reader.read_latency_trace()?;

    Ok(DepthSnapshotEvent {
        symbol,
        last_update_id,
        bids,
        asks,
        trace,
    })
}

/// 解码 `DepthDeltaEvent`。
fn decode_depth_delta(reader: &mut SliceReader<'_>) -> Result<DepthDeltaEvent, MarketDataError> {
    // 1. 按编码顺序读取交易对、`U / u / pu` 序列号、买卖增量与延迟打点。
    let symbol = reader.read_symbol()?;
    let first_update_id = reader.read_u64()?;
    let final_update_id = reader.read_u64()?;
    let prev_final_update_id = reader.read_u64()?;
    let bids = reader.read_book_levels()?;
    let asks = reader.read_book_levels()?;
    let trace = reader.read_latency_trace()?;

    Ok(DepthDeltaEvent {
        symbol,
        first_update_id,
        final_update_id,
        prev_final_update_id,
        bids,
        asks,
        trace,
    })
}

/// 解码 `AggTradeEvent`。
fn decode_agg_trade(reader: &mut SliceReader<'_>) -> Result<AggTradeEvent, MarketDataError> {
    // 1. 按编码顺序读取交易对、成交 ID、价量、方向与延迟打点。
    let symbol = reader.read_symbol()?;
    let agg_trade_id = reader.read_u64()?;
    let price = reader.read_price()?;
    let qty = reader.read_quantity()?;
    let taker_side = reader.read_side()?;
    let trace = reader.read_latency_trace()?;

    Ok(AggTradeEvent {
        symbol,
        agg_trade_id,
        price,
        qty,
        taker_side,
        trace,
    })
}

/// 解码 `MarkPriceEvent`。
fn decode_mark_price(reader: &mut SliceReader<'_>) -> Result<MarkPriceEvent, MarketDataError> {
    // 1. 按编码顺序读取交易对、标记价、指数价、资金费率、结算时间与延迟打点。
    let symbol = reader.read_symbol()?;
    let mark_price = reader.read_price()?;
    let index_price = reader.read_price()?;
    let funding_rate = reader.read_decimal()?;
    let next_funding_time = TimestampNs(reader.read_i64()?);
    let trace = reader.read_latency_trace()?;

    Ok(MarkPriceEvent {
        symbol,
        mark_price,
        index_price,
        funding_rate,
        next_funding_time,
        trace,
    })
}

/// 解码 `FeedStatusEvent`。
fn decode_feed_status(reader: &mut SliceReader<'_>) -> Result<FeedStatusEvent, MarketDataError> {
    // 1. 按编码顺序读取交易对、状态枚举、限长 UTF-8 原因文本与延迟打点。
    let symbol = reader.read_symbol()?;
    let status = reader.read_feed_status_kind()?;
    let reason = reader.read_bounded_utf8_string(WAL_MAX_REASON_LEN)?;
    let trace = reader.read_latency_trace()?;

    Ok(FeedStatusEvent {
        symbol,
        status,
        reason,
        trace,
    })
}

/// 边界安全的只读二进制载荷游标。
struct SliceReader<'a> {
    /// 所属 WAL 帧序号（用于精确错误定位）。
    seq: u64,
    /// 原始载荷字节切片。
    bytes: &'a [u8],
    /// 当前读取位置偏移。
    pos: usize,
}

impl<'a> SliceReader<'a> {
    /// 创建指向载荷头部的游标。
    const fn new(seq: u64, bytes: &'a [u8]) -> Self {
        Self { seq, bytes, pos: 0 }
    }

    /// 返回尚未消费的剩余字节数。
    const fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    /// 精确读取指定长度字节切片，不足时显式返回载荷非法错误。
    fn take(&mut self, len: usize) -> Result<&'a [u8], MarketDataError> {
        // 1. 检查剩余长度，严禁越界切片。
        if self.remaining() < len {
            return Err(MarketDataError::WalInvalidPayload {
                seq: self.seq,
                detail: format!(
                    "载荷过早结束: 需要 {len} 字节，仅剩 {} 字节",
                    self.remaining()
                ),
            });
        }
        let slice = &self.bytes[self.pos..self.pos + len];
        self.pos += len;
        Ok(slice)
    }

    /// 读取单个字节。
    fn read_u8(&mut self) -> Result<u8, MarketDataError> {
        let slice = self.take(1)?;
        Ok(slice[0])
    }

    /// 读取小端 `u16`。
    fn read_u16(&mut self) -> Result<u16, MarketDataError> {
        let slice = self.take(2)?;
        Ok(u16::from_le_bytes([slice[0], slice[1]]))
    }

    /// 读取小端 `u32`。
    fn read_u32(&mut self) -> Result<u32, MarketDataError> {
        let slice = self.take(4)?;
        Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
    }

    /// 读取小端 `u64`。
    fn read_u64(&mut self) -> Result<u64, MarketDataError> {
        let slice = self.take(8)?;
        Ok(u64::from_le_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    /// 读取小端 `i64`。
    fn read_i64(&mut self) -> Result<i64, MarketDataError> {
        let slice = self.take(8)?;
        Ok(i64::from_le_bytes([
            slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
        ]))
    }

    /// 读取并严格校验 16 字节定长 `Decimal`（拦截非法 flags 与超范围 scale）。
    fn read_decimal(&mut self) -> Result<Decimal, MarketDataError> {
        // 1. 读取固定 16 字节并验证头部标志位合法性。
        let slice = self.take(DECIMAL_WIRE_LEN)?;
        let mut raw = [0u8; DECIMAL_WIRE_LEN];
        raw.copy_from_slice(slice);

        let flags = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        let scale = (flags >> 16) & 0xFF;
        if (flags & DECIMAL_FLAGS_RESERVED_MASK) != 0 || scale > DECIMAL_MAX_SCALE {
            return Err(MarketDataError::WalInvalidPayload {
                seq: self.seq,
                detail: format!("非法 Decimal 二进制编码: flags={flags:#010x}, scale={scale}"),
            });
        }

        // 2. 通过合法性检查后反序列化为精确 `Decimal`。
        Ok(Decimal::deserialize(raw))
    }

    /// 读取并校验严格大于零的价格。
    fn read_price(&mut self) -> Result<Price, MarketDataError> {
        let value = self.read_decimal()?;
        Price::new(value).map_err(|err| MarketDataError::WalInvalidPayload {
            seq: self.seq,
            detail: format!("价格字段校验失败: {err}"),
        })
    }

    /// 读取并校验严格大于零的数量。
    fn read_quantity(&mut self) -> Result<Quantity, MarketDataError> {
        let value = self.read_decimal()?;
        Quantity::new(value).map_err(|err| MarketDataError::WalInvalidPayload {
            seq: self.seq,
            detail: format!("数量字段校验失败: {err}"),
        })
    }

    /// 读取并校验交易对标识。
    fn read_symbol(&mut self) -> Result<Symbol, MarketDataError> {
        // 1. 先读长度再切片，并验证 UTF-8 与 `Symbol` 字符规则。
        let len = usize::from(self.read_u16()?);
        let raw = self.take(len)?;
        let text = std::str::from_utf8(raw).map_err(|err| MarketDataError::WalInvalidPayload {
            seq: self.seq,
            detail: format!("交易对非合法 UTF-8: {err}"),
        })?;
        Symbol::new(text).map_err(|err| MarketDataError::WalInvalidPayload {
            seq: self.seq,
            detail: format!("交易对校验失败: {err}"),
        })
    }

    /// 读取并校验订单买卖方向。
    fn read_side(&mut self) -> Result<Side, MarketDataError> {
        match self.read_u8()? {
            SIDE_TAG_BUY => Ok(Side::Buy),
            SIDE_TAG_SELL => Ok(Side::Sell),
            other => Err(MarketDataError::WalInvalidPayload {
                seq: self.seq,
                detail: format!("非法 Side 标签: {other}"),
            }),
        }
    }

    /// 读取并校验行情通道状态枚举。
    fn read_feed_status_kind(&mut self) -> Result<FeedStatusKind, MarketDataError> {
        // 1. 读取 1 字节状态标签并严格拒绝未知取值。
        match self.read_u8()? {
            FEED_STATUS_TAG_CONNECTED => Ok(FeedStatusKind::Connected),
            FEED_STATUS_TAG_DISCONNECTED => Ok(FeedStatusKind::Disconnected),
            FEED_STATUS_TAG_STALE => Ok(FeedStatusKind::Stale),
            other => Err(MarketDataError::WalInvalidPayload {
                seq: self.seq,
                detail: format!("非法 FeedStatusKind 标签: {other}"),
            }),
        }
    }

    /// 读取并校验限长 UTF-8 字符串（先校验上限与剩余字节数，再解码 UTF-8）。
    fn read_bounded_utf8_string(&mut self, max_len: usize) -> Result<String, MarketDataError> {
        // 1. 读取 2 字节小端长度并校验未超过业务上限。
        let len = usize::from(self.read_u16()?);
        if len > max_len {
            return Err(MarketDataError::WalInvalidPayload {
                seq: self.seq,
                detail: format!("字符串长度超限: 实际 {len} 字节，最大允许 {max_len} 字节"),
            });
        }

        // 2. 边界安全切片并校验合法 UTF-8。
        let raw = self.take(len)?;
        let text = std::str::from_utf8(raw).map_err(|err| MarketDataError::WalInvalidPayload {
            seq: self.seq,
            detail: format!("字符串非合法 UTF-8: {err}"),
        })?;
        Ok(text.to_owned())
    }

    /// 读取并校验盘口档位数组（先验证剩余字节数防止恶意长度预分配 OOM）。
    fn read_book_levels(&mut self) -> Result<Vec<BookLevel>, MarketDataError> {
        // 1. 读取档位数量，并校验剩余字节数足够承载全部档位后再预分配。
        let count = self.read_u32()? as usize;
        let required_bytes = count.checked_mul(BOOK_LEVEL_WIRE_LEN).ok_or_else(|| {
            MarketDataError::WalInvalidPayload {
                seq: self.seq,
                detail: format!("档位数量乘法溢出: {count}"),
            }
        })?;
        if self.remaining() < required_bytes {
            return Err(MarketDataError::WalInvalidPayload {
                seq: self.seq,
                detail: format!(
                    "档位数组长度超出载荷剩余字节: count={count}, required={required_bytes}, remaining={}",
                    self.remaining()
                ),
            });
        }

        // 2. 逐档读取价格与数量（允许 `qty == 0` 表示删档）。
        let mut levels = Vec::with_capacity(count);
        for _ in 0..count {
            let price = self.read_price()?;
            let qty = self.read_decimal()?;
            levels.push(BookLevel { price, qty });
        }
        Ok(levels)
    }

    /// 读取并校验全链路延迟打点结构。
    fn read_latency_trace(&mut self) -> Result<LatencyTrace, MarketDataError> {
        // 1. 读取基础时间与存在位掩码，并拒绝保留位非零。
        let exchange_ts = TimestampNs(self.read_i64()?);
        let recv_ts = TimestampNs(self.read_i64()?);
        let flags = self.read_u8()?;
        if (flags & !TRACE_FLAGS_VALID_MASK) != 0 {
            return Err(MarketDataError::WalInvalidPayload {
                seq: self.seq,
                detail: format!("LatencyTrace 存在非法保留位掩码: {flags:#04x}"),
            });
        }

        // 2. 仅按掩码位读取存在的可选阶段时间戳。
        let parse_done_ts = if (flags & TRACE_FLAG_PARSE_DONE) != 0 {
            Some(TimestampNs(self.read_i64()?))
        } else {
            None
        };
        let feature_done_ts = if (flags & TRACE_FLAG_FEATURE_DONE) != 0 {
            Some(TimestampNs(self.read_i64()?))
        } else {
            None
        };
        let infer_done_ts = if (flags & TRACE_FLAG_INFER_DONE) != 0 {
            Some(TimestampNs(self.read_i64()?))
        } else {
            None
        };
        let risk_done_ts = if (flags & TRACE_FLAG_RISK_DONE) != 0 {
            Some(TimestampNs(self.read_i64()?))
        } else {
            None
        };
        let wire_send_ts = if (flags & TRACE_FLAG_WIRE_SEND) != 0 {
            Some(TimestampNs(self.read_i64()?))
        } else {
            None
        };
        let ack_recv_ts = if (flags & TRACE_FLAG_ACK_RECV) != 0 {
            Some(TimestampNs(self.read_i64()?))
        } else {
            None
        };

        Ok(LatencyTrace {
            exchange_ts,
            recv_ts,
            parse_done_ts,
            feature_done_ts,
            infer_done_ts,
            risk_done_ts,
            wire_send_ts,
            ack_recv_ts,
        })
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn full_trace(base: i64) -> LatencyTrace {
        LatencyTrace {
            exchange_ts: TimestampNs(base),
            recv_ts: TimestampNs(base + 100),
            parse_done_ts: Some(TimestampNs(base + 200)),
            feature_done_ts: Some(TimestampNs(base + 300)),
            infer_done_ts: Some(TimestampNs(base + 400)),
            risk_done_ts: Some(TimestampNs(base + 500)),
            wire_send_ts: Some(TimestampNs(base + 600)),
            ack_recv_ts: Some(TimestampNs(base + 700)),
        }
    }

    fn all_sample_events() -> Vec<MarketEvent> {
        let btc = Symbol::new("BTCUSDT").unwrap();
        let eth = Symbol::new("ETHUSDT").unwrap();
        let p1 = Price::new(Decimal::new(951_234, 1)).unwrap();
        let p2 = Price::new(Decimal::new(951_235, 1)).unwrap();
        let q1 = Quantity::new(Decimal::new(1_250, 3)).unwrap();
        let q2 = Quantity::new(Decimal::new(850, 3)).unwrap();

        vec![
            MarketEvent::BookTicker(BookTickerEvent {
                symbol: btc.clone(),
                update_id: 1001,
                bid_price: p1,
                bid_qty: q1,
                ask_price: p2,
                ask_qty: q2,
                trace: LatencyTrace {
                    exchange_ts: TimestampNs(1_700_000_000_000_000_000),
                    recv_ts: TimestampNs(1_700_000_000_000_500_000),
                    parse_done_ts: Some(TimestampNs(1_700_000_000_000_510_000)),
                    ..LatencyTrace::default()
                },
            }),
            MarketEvent::DepthSnapshot(DepthSnapshotEvent {
                symbol: btc.clone(),
                last_update_id: 2002,
                bids: vec![
                    BookLevel {
                        price: p1,
                        qty: Decimal::new(1_250, 3),
                    },
                    BookLevel {
                        price: Price::new(Decimal::new(951_200, 1)).unwrap(),
                        qty: Decimal::ZERO,
                    },
                ],
                asks: vec![BookLevel {
                    price: p2,
                    qty: Decimal::new(850, 3),
                }],
                trace: full_trace(20_000),
            }),
            MarketEvent::DepthDelta(DepthDeltaEvent {
                symbol: btc.clone(),
                first_update_id: 2003,
                final_update_id: 2005,
                prev_final_update_id: 2002,
                bids: vec![BookLevel {
                    price: p1,
                    qty: Decimal::ZERO,
                }],
                asks: vec![BookLevel {
                    price: p2,
                    qty: Decimal::new(12_345_678, 6),
                }],
                trace: full_trace(30_000),
            }),
            MarketEvent::AggTrade(AggTradeEvent {
                symbol: eth.clone(),
                agg_trade_id: 99_887_766,
                price: Price::new(Decimal::new(32_005, 1)).unwrap(),
                qty: Quantity::new(Decimal::new(42_500, 4)).unwrap(),
                taker_side: Side::Sell,
                trace: full_trace(40_000),
            }),
            MarketEvent::MarkPrice(MarkPriceEvent {
                symbol: eth,
                mark_price: Price::new(Decimal::new(32_001, 1)).unwrap(),
                index_price: Price::new(Decimal::new(32_002, 1)).unwrap(),
                funding_rate: Decimal::new(-125, 6),
                next_funding_time: TimestampNs(1_700_008_000_000_000_000),
                trace: full_trace(50_000),
            }),
            MarketEvent::FeedStatus(FeedStatusEvent {
                symbol: btc,
                status: FeedStatusKind::Disconnected,
                reason: "ws connection reset by peer".to_owned(),
                trace: full_trace(60_000),
            }),
        ]
    }

    #[test]
    fn wal_header_validation_checks_length_magic_and_version() {
        // 1. 正常 8 字节文件头校验通过。
        let header = encode_file_header();
        assert_eq!(header.len(), WAL_HEADER_LEN);
        assert!(validate_file_header(&header).is_ok());

        // 2. 截断头部报错。
        assert!(matches!(
            validate_file_header(&header[..4]),
            Err(MarketDataError::WalCorruptedHeader { .. })
        ));

        // 3. 魔数错误报错。
        let mut bad_magic = header;
        bad_magic[0] = b'X';
        assert!(matches!(
            validate_file_header(&bad_magic),
            Err(MarketDataError::WalInvalidMagic { .. })
        ));

        // 4. 版本号不匹配报错。
        let mut bad_ver = header;
        bad_ver[4..8].copy_from_slice(&2u32.to_le_bytes());
        assert!(matches!(
            validate_file_header(&bad_ver),
            Err(MarketDataError::WalUnsupportedVersion {
                expected: 1,
                actual: 2
            })
        ));
    }

    #[test]
    fn all_six_market_events_round_trip_bit_exact_and_detect_bit_flips() {
        // 1. 对全部 6 类事件分别编码、验证 CRC 并完整解码还原。
        let mut buf = Vec::new();
        for (idx, event) in all_sample_events().into_iter().enumerate() {
            let seq = (idx as u64) + 1;
            buf.clear();
            let written = encode_frame(seq, &event, &mut buf).unwrap();
            assert_eq!(written, buf.len());

            let (frame, consumed) = decode_frame(&buf).unwrap();
            assert_eq!(consumed, written);
            assert_eq!(frame.seq, seq);
            assert_eq!(frame.event, event);

            // 2. 篡改 seq / payload_len / crc / payload 中任意一位均触发 CRC 或长度校验错误。
            for flip_pos in [0usize, 7, 12, 15, WAL_FRAME_HEADER_LEN, buf.len() - 1] {
                let mut tampered = buf.clone();
                tampered[flip_pos] ^= 0x01;
                let err = decode_frame(&tampered).unwrap_err();
                assert!(matches!(err, MarketDataError::WalCrcMismatch { .. }));
            }
        }
    }

    #[test]
    fn decimal_binary_validation_accepts_extremes_and_rejects_corrupt_flags() {
        // 1. 验证 ZERO、负小数、最大与最小 Decimal 均可通过 16 字节校验无损往返。
        for dec in [
            Decimal::ZERO,
            Decimal::ONE,
            Decimal::NEGATIVE_ONE,
            Decimal::new(-123_456_789, 8),
            Decimal::new(1, 28),
            Decimal::MAX,
            Decimal::MIN,
        ] {
            let raw = dec.serialize();
            let mut reader = SliceReader::new(1, &raw);
            let decoded = reader.read_decimal().unwrap();
            assert_eq!(decoded, dec);
            assert_eq!(decoded.scale(), dec.scale());
        }

        // 2. 非法 scale (> 28) 或保留位非零必须显式报错拦截。
        let mut bad_scale = Decimal::ONE.serialize();
        bad_scale[0..4].copy_from_slice(&(29u32 << 16).to_le_bytes());
        let mut reader = SliceReader::new(7, &bad_scale);
        assert!(matches!(
            reader.read_decimal(),
            Err(MarketDataError::WalInvalidPayload { seq: 7, .. })
        ));

        let mut bad_reserved = Decimal::ONE.serialize();
        bad_reserved[0..4].copy_from_slice(&0x0000_0001u32.to_le_bytes());
        let mut reader2 = SliceReader::new(8, &bad_reserved);
        assert!(matches!(
            reader2.read_decimal(),
            Err(MarketDataError::WalInvalidPayload { seq: 8, .. })
        ));
    }

    #[test]
    fn decoder_rejects_trailing_bytes_unknown_tag_and_oom_level_count() {
        // 1. 载荷尾部附加多余字节必须报错。
        let event = all_sample_events().into_iter().next().unwrap();
        let mut payload = Vec::new();
        encode_market_event(&event, &mut payload).unwrap();
        payload.push(0xAA);
        assert!(matches!(
            decode_market_event(1, &payload),
            Err(MarketDataError::WalInvalidPayload { seq: 1, .. })
        ));

        // 2. 未知事件变体标签必须报错。
        assert!(matches!(
            decode_market_event(2, &[99u8]),
            Err(MarketDataError::WalInvalidPayload { seq: 2, .. })
        ));

        // 3. 伪造超大档位数量必须被剩余字节校验拦截，避免 OOM 预分配。
        let mut evil_snapshot = Vec::new();
        evil_snapshot.push(EVENT_TAG_DEPTH_SNAPSHOT);
        evil_snapshot.extend_from_slice(&7u16.to_le_bytes());
        evil_snapshot.extend_from_slice(b"BTCUSDT");
        evil_snapshot.extend_from_slice(&100u64.to_le_bytes());
        evil_snapshot.extend_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            decode_market_event(3, &evil_snapshot),
            Err(MarketDataError::WalInvalidPayload { seq: 3, .. })
        ));

        // 4. `FeedStatusEvent` 编解码超长 reason（> 4096）与未知 status 标签均必须显式报错。
        let oversized = MarketEvent::FeedStatus(FeedStatusEvent {
            symbol: Symbol::new("BTCUSDT").unwrap(),
            status: FeedStatusKind::Disconnected,
            reason: "x".repeat(WAL_MAX_REASON_LEN + 1),
            trace: full_trace(1),
        });
        let mut scratch = Vec::new();
        assert!(matches!(
            encode_frame(4, &oversized, &mut scratch),
            Err(MarketDataError::WalInvalidPayload { .. })
        ));
        assert!(scratch.is_empty());

        let mut bad_status_payload = Vec::new();
        bad_status_payload.push(EVENT_TAG_FEED_STATUS);
        bad_status_payload.extend_from_slice(&7u16.to_le_bytes());
        bad_status_payload.extend_from_slice(b"BTCUSDT");
        bad_status_payload.push(9u8);
        assert!(matches!(
            decode_market_event(5, &bad_status_payload),
            Err(MarketDataError::WalInvalidPayload { seq: 5, .. })
        ));

        let mut oversized_decode = Vec::new();
        oversized_decode.push(EVENT_TAG_FEED_STATUS);
        oversized_decode.extend_from_slice(&7u16.to_le_bytes());
        oversized_decode.extend_from_slice(b"BTCUSDT");
        oversized_decode.push(FEED_STATUS_TAG_STALE);
        oversized_decode.extend_from_slice(&((WAL_MAX_REASON_LEN + 1) as u16).to_le_bytes());
        assert!(matches!(
            decode_market_event(6, &oversized_decode),
            Err(MarketDataError::WalInvalidPayload { seq: 6, .. })
        ));
    }

    fn arb_price() -> impl Strategy<Value = Price> {
        (1i64..=5_000_000i64, 0u32..=6u32)
            .prop_map(|(m, s)| Price::new(Decimal::new(m, s)).unwrap())
    }

    fn arb_qty() -> impl Strategy<Value = Quantity> {
        (1i64..=1_000_000i64, 0u32..=6u32)
            .prop_map(|(m, s)| Quantity::new(Decimal::new(m, s)).unwrap())
    }

    fn arb_book_level() -> impl Strategy<Value = BookLevel> {
        (arb_price(), 0i64..=1_000_000i64, 0u32..=6u32).prop_map(|(price, m, s)| BookLevel {
            price,
            qty: Decimal::new(m, s),
        })
    }

    fn arb_trace() -> impl Strategy<Value = LatencyTrace> {
        (
            any::<i64>(),
            any::<i64>(),
            proptest::option::of(any::<i64>()),
            proptest::option::of(any::<i64>()),
            proptest::option::of(any::<i64>()),
            proptest::option::of(any::<i64>()),
            proptest::option::of(any::<i64>()),
            proptest::option::of(any::<i64>()),
        )
            .prop_map(|(ex, rx, p, f, i, r, w, a)| LatencyTrace {
                exchange_ts: TimestampNs(ex),
                recv_ts: TimestampNs(rx),
                parse_done_ts: p.map(TimestampNs),
                feature_done_ts: f.map(TimestampNs),
                infer_done_ts: i.map(TimestampNs),
                risk_done_ts: r.map(TimestampNs),
                wire_send_ts: w.map(TimestampNs),
                ack_recv_ts: a.map(TimestampNs),
            })
    }

    fn arb_market_event() -> impl Strategy<Value = MarketEvent> {
        let sym = prop_oneof![
            Just(Symbol::new("BTCUSDT").unwrap()),
            Just(Symbol::new("ETHUSDT").unwrap()),
            Just(Symbol::new("SOLUSDT").unwrap()),
        ];

        prop_oneof![
            (
                sym.clone(),
                any::<u64>(),
                arb_price(),
                arb_qty(),
                arb_price(),
                arb_qty(),
                arb_trace()
            )
                .prop_map(
                    |(symbol, update_id, bid_price, bid_qty, ask_price, ask_qty, trace)| {
                        MarketEvent::BookTicker(BookTickerEvent {
                            symbol,
                            update_id,
                            bid_price,
                            bid_qty,
                            ask_price,
                            ask_qty,
                            trace,
                        })
                    }
                ),
            (
                sym.clone(),
                any::<u64>(),
                prop::collection::vec(arb_book_level(), 0..8),
                prop::collection::vec(arb_book_level(), 0..8),
                arb_trace()
            )
                .prop_map(|(symbol, last_update_id, bids, asks, trace)| {
                    MarketEvent::DepthSnapshot(DepthSnapshotEvent {
                        symbol,
                        last_update_id,
                        bids,
                        asks,
                        trace,
                    })
                }),
            (
                sym.clone(),
                any::<u64>(),
                any::<u64>(),
                any::<u64>(),
                prop::collection::vec(arb_book_level(), 0..8),
                prop::collection::vec(arb_book_level(), 0..8),
                arb_trace()
            )
                .prop_map(
                    |(
                        symbol,
                        first_update_id,
                        final_update_id,
                        prev_final_update_id,
                        bids,
                        asks,
                        trace,
                    )| {
                        MarketEvent::DepthDelta(DepthDeltaEvent {
                            symbol,
                            first_update_id,
                            final_update_id,
                            prev_final_update_id,
                            bids,
                            asks,
                            trace,
                        })
                    }
                ),
            (
                sym.clone(),
                any::<u64>(),
                arb_price(),
                arb_qty(),
                prop_oneof![Just(Side::Buy), Just(Side::Sell)],
                arb_trace()
            )
                .prop_map(|(symbol, agg_trade_id, price, qty, taker_side, trace)| {
                    MarketEvent::AggTrade(AggTradeEvent {
                        symbol,
                        agg_trade_id,
                        price,
                        qty,
                        taker_side,
                        trace,
                    })
                }),
            (
                sym.clone(),
                arb_price(),
                arb_price(),
                -100_000i64..=100_000i64,
                0u32..=8u32,
                any::<i64>(),
                arb_trace()
            )
                .prop_map(
                    |(symbol, mark_price, index_price, fr_m, fr_s, next_ts, trace)| {
                        MarketEvent::MarkPrice(MarkPriceEvent {
                            symbol,
                            mark_price,
                            index_price,
                            funding_rate: Decimal::new(fr_m, fr_s),
                            next_funding_time: TimestampNs(next_ts),
                            trace,
                        })
                    }
                ),
            (
                sym,
                prop_oneof![
                    Just(FeedStatusKind::Connected),
                    Just(FeedStatusKind::Disconnected),
                    Just(FeedStatusKind::Stale),
                ],
                "[a-zA-Z0-9_=:/ .-]{0,128}",
                arb_trace()
            )
                .prop_map(|(symbol, status, reason, trace)| {
                    MarketEvent::FeedStatus(FeedStatusEvent {
                        symbol,
                        status,
                        reason,
                        trace,
                    })
                }),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn proptest_wal_frame_round_trip_and_crc_tamper_detection(
            seq in 1u64..=1_000_000u64,
            event in arb_market_event(),
            flip_seed in any::<usize>(),
            flip_bit in 0u8..8u8,
        ) {
            // 1. 编码并解码任意市场事件，验证完全一致且二次编码逐字节确定性一致。
            let mut buf1 = Vec::new();
            let mut buf2 = Vec::new();
            let len1 = encode_frame(seq, &event, &mut buf1).unwrap();
            let len2 = encode_frame(seq, &event, &mut buf2).unwrap();
            prop_assert_eq!(len1, len2);
            prop_assert_eq!(&buf1, &buf2);

            let (decoded, consumed) = decode_frame(&buf1).unwrap();
            prop_assert_eq!(consumed, len1);
            prop_assert_eq!(decoded.seq, seq);
            prop_assert_eq!(decoded.event, event);

            // 2. 任意字节任意比特翻转均必须被拒绝（CRC 校验失败、长度超限或截断）。
            let flip_idx = flip_seed % buf1.len();
            let mut corrupted = buf1;
            corrupted[flip_idx] ^= 1u8 << flip_bit;
            prop_assert!(decode_frame(&corrupted).is_err());
        }
    }
}
