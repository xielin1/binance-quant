//! 100% 确定性 WAL 顺序读取器与离线 Orderbook 回放器（零系统时钟、零随机源）。

use std::fs::File;
use std::io::{BufReader, ErrorKind, Read};
use std::path::Path;

use serde::{Deserialize, Serialize};

use bquant_core::{BookLevel, MarketEvent, Symbol};

use crate::error::MarketDataError;
use crate::orderbook::{ApplyOutcome, BookState, OrderBook, OrderBookConfig, ResyncReason};
use crate::wal::codec::{
    WAL_FRAME_HEADER_LEN, WAL_HEADER_LEN, WAL_MAX_PAYLOAD_LEN, WalFrame, decode_market_event,
    frame_crc32, validate_file_header,
};

/// 顺序 WAL 读取器（严格校验文件头、单调 `seq`、CRC32，并精确区分正常 EOF 与尾部截断）。
#[derive(Debug)]
pub struct WalReader<R> {
    /// 底层字节输入流。
    reader: R,
    /// 当前已读取的字节偏移量（含 8 字节文件头）。
    offset: u64,
    /// 上一条成功读取的帧序列号（初始为 0，首帧必须 `>= 1`）。
    last_seq: u64,
    /// 复用单帧载荷读取缓冲，降低回放分配开销。
    payload_buf: Vec<u8>,
    /// 迭代模式遇到错误后的短路标记，避免重复报错死循环。
    failed: bool,
}

impl WalReader<BufReader<File>> {
    /// 打开磁盘 WAL 文件并立即校验 8 字节文件头。
    pub fn open(path: impl AsRef<Path>) -> Result<Self, MarketDataError> {
        // 1. 以只读缓冲流打开目标 WAL 文件。
        let file = File::open(path.as_ref()).map_err(|source| MarketDataError::Io {
            operation: "open_wal_reader",
            source,
        })?;
        Self::new(BufReader::with_capacity(64 * 1024, file))
    }
}

impl<R: Read> WalReader<R> {
    /// 从任意 `Read` 实现构造读取器并立即校验 8 字节 WAL 文件头。
    pub fn new(mut reader: R) -> Result<Self, MarketDataError> {
        // 1. 读取 8 字节文件头；若不足 8 字节则显式报错。
        let mut header = [0u8; WAL_HEADER_LEN];
        let read_bytes = read_full_or_partial(&mut reader, &mut header, "read_wal_header")?;
        if read_bytes < WAL_HEADER_LEN {
            return Err(MarketDataError::WalCorruptedHeader {
                expected_bytes: WAL_HEADER_LEN,
                actual_bytes: read_bytes,
            });
        }

        // 2. 校验魔数与版本号。
        validate_file_header(&header)?;

        Ok(Self {
            reader,
            offset: WAL_HEADER_LEN as u64,
            last_seq: 0,
            payload_buf: Vec::with_capacity(4096),
            failed: false,
        })
    }

    /// 返回当前已消费的总字节数。
    #[must_use]
    pub const fn bytes_read(&self) -> u64 {
        self.offset
    }

    /// 返回最近一条已通过校验的帧序列号。
    #[must_use]
    pub const fn last_seq(&self) -> u64 {
        self.last_seq
    }

    /// 读取并校验下一条 WAL 帧；仅在帧边界遇到 EOF 时返回 `Ok(None)`，任何尾部截断均显式报错。
    pub fn next_frame(&mut self) -> Result<Option<WalFrame>, MarketDataError> {
        // 1. 在帧起始边界读取 16 字节帧头：读到 0 字节为正常 EOF，读到 1..16 字节为头部截断。
        let frame_offset = self.offset;
        let mut header = [0u8; WAL_FRAME_HEADER_LEN];
        let header_read =
            read_full_or_partial(&mut self.reader, &mut header, "read_wal_frame_header")?;
        if header_read == 0 {
            return Ok(None);
        }
        if header_read < WAL_FRAME_HEADER_LEN {
            return Err(MarketDataError::WalTruncatedFrame {
                offset: frame_offset,
                expected_bytes: WAL_FRAME_HEADER_LEN,
                actual_bytes: header_read,
            });
        }

        // 2. 解析小端 `seq`、`payload_len` 与 `expected_crc`。
        let seq = u64::from_le_bytes([
            header[0], header[1], header[2], header[3], header[4], header[5], header[6], header[7],
        ]);
        let payload_len_u32 = u32::from_le_bytes([header[8], header[9], header[10], header[11]]);
        let expected_crc = u32::from_le_bytes([header[12], header[13], header[14], header[15]]);

        // 3. 严格校验帧序列号单调递增。
        if seq <= self.last_seq {
            return Err(MarketDataError::WalNonMonotonicSeq {
                expected_min: self.last_seq.saturating_add(1),
                actual: seq,
            });
        }

        // 4. 校验载荷长度未超出安全上限，再调整缓冲容量读取完整载荷。
        let payload_len = payload_len_u32 as usize;
        if payload_len > WAL_MAX_PAYLOAD_LEN {
            return Err(MarketDataError::WalPayloadTooLarge {
                size: payload_len,
                max_size: WAL_MAX_PAYLOAD_LEN,
            });
        }
        self.payload_buf.resize(payload_len, 0);
        let payload_read =
            read_full_or_partial(&mut self.reader, &mut self.payload_buf, "read_wal_payload")?;
        if payload_read < payload_len {
            return Err(MarketDataError::WalTruncatedFrame {
                offset: frame_offset,
                expected_bytes: WAL_FRAME_HEADER_LEN + payload_len,
                actual_bytes: WAL_FRAME_HEADER_LEN + payload_read,
            });
        }

        // 5. 校验 CRC32（覆盖 `seq + payload_len + payload`）。
        let actual_crc = frame_crc32(seq, payload_len_u32, &self.payload_buf);
        if actual_crc != expected_crc {
            return Err(MarketDataError::WalCrcMismatch {
                seq,
                expected: expected_crc,
                actual: actual_crc,
            });
        }

        // 6. 解码强类型市场事件并推进序列号与字节偏移。
        let event = decode_market_event(seq, &self.payload_buf)?;
        self.last_seq = seq;
        self.offset = self
            .offset
            .saturating_add((WAL_FRAME_HEADER_LEN + payload_len) as u64);

        Ok(Some(WalFrame { seq, event }))
    }
}

impl<R: Read> Iterator for WalReader<R> {
    type Item = Result<WalFrame, MarketDataError>;

    fn next(&mut self) -> Option<Self::Item> {
        // 1. 发生过错误后直接结束迭代，防止调用方误入无限错误循环。
        if self.failed {
            return None;
        }
        match self.next_frame() {
            Ok(Some(frame)) => Some(Ok(frame)),
            Ok(None) => None,
            Err(err) => {
                self.failed = true;
                Some(Err(err))
            }
        }
    }
}

/// 离线确定性回放结果摘要（含最终盘口状态与 SHA-256 哈希）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderBookReplaySummary {
    /// 回放目标交易对。
    pub symbol: Symbol,
    /// WAL 文件中读取的总帧数。
    pub total_frames: u64,
    /// 命中目标交易对的事件数。
    pub symbol_events: u64,
    /// 跳过的其他交易对事件数。
    pub skipped_other_symbol_events: u64,
    /// 目标交易对收到的快照事件数。
    pub snapshot_events: u64,
    /// 目标交易对收到的深度增量事件数。
    pub delta_events: u64,
    /// 目标交易对忽略的非深度事件数（`BookTicker` / `AggTrade` / `MarkPrice`）。
    pub non_depth_events: u64,
    /// 目标交易对收到的行情通道状态事件数（`FeedStatus`）。
    pub feed_status_events: u64,
    /// 成功应用到盘口的次数。
    pub applied_updates: u64,
    /// 暂存到有界缓冲区的增量次数。
    pub buffered_deltas: u64,
    /// 丢弃的陈旧增量次数。
    pub ignored_stale_deltas: u64,
    /// 触发重同步（转入 `Dirty`）的总次数。
    pub resync_required_count: u64,
    /// 最后读取的 WAL 帧序列号。
    pub last_wal_seq: u64,
    /// 回放完成后的盘口同步状态。
    pub final_state: BookState,
    /// 回放完成后的盘口末更新号。
    pub final_last_update_id: Option<u64>,
    /// 回放完成后的最优买一档。
    pub final_best_bid: Option<BookLevel>,
    /// 回放完成后的最优卖一档。
    pub final_best_ask: Option<BookLevel>,
    /// 回放完成后的买盘有效档位数。
    pub final_bid_depth: usize,
    /// 回放完成后的卖盘有效档位数。
    pub final_ask_depth: usize,
    /// 100% 确定性的最终盘口状态 SHA-256 摘要字节。
    pub final_book_hash: [u8; 32],
    /// 100% 确定性的最终盘口状态 SHA-256 小写十六进制字符串。
    pub final_book_hash_hex: String,
}

/// 使用默认 `OrderBookConfig` 从磁盘 WAL 文件执行 100% 确定性离线回放。
pub fn replay_orderbook(
    path: &Path,
    symbol: &Symbol,
) -> Result<OrderBookReplaySummary, MarketDataError> {
    // 1. 委托带配置版本执行回放。
    replay_orderbook_with_config(path, symbol, OrderBookConfig::default())
}

/// 使用自定义 `OrderBookConfig` 从磁盘 WAL 文件执行 100% 确定性离线回放。
pub fn replay_orderbook_with_config(
    path: &Path,
    symbol: &Symbol,
    config: OrderBookConfig,
) -> Result<OrderBookReplaySummary, MarketDataError> {
    // 1. 打开 WAL 文件并委托通用流回放器，零系统时钟与随机源依赖。
    let file = File::open(path).map_err(|source| MarketDataError::Io {
        operation: "open_wal_for_replay",
        source,
    })?;
    replay_orderbook_from_reader(BufReader::with_capacity(64 * 1024, file), symbol, config)
}

/// 从任意 `Read` 流执行 100% 确定性离线回放（与实盘共用同一 `OrderBook` 状态机）。
pub fn replay_orderbook_from_reader<R: Read>(
    reader: R,
    symbol: &Symbol,
    config: OrderBookConfig,
) -> Result<OrderBookReplaySummary, MarketDataError> {
    // 1. 初始化校验后的 WAL 读取器与本地 L2 订单簿。
    let mut wal_reader = WalReader::new(reader)?;
    let mut book = OrderBook::with_config(symbol.clone(), config)?;

    let mut total_frames: u64 = 0;
    let mut symbol_events: u64 = 0;
    let mut skipped_other_symbol_events: u64 = 0;
    let mut snapshot_events: u64 = 0;
    let mut delta_events: u64 = 0;
    let mut non_depth_events: u64 = 0;
    let mut feed_status_events: u64 = 0;
    let mut applied_updates: u64 = 0;
    let mut buffered_deltas: u64 = 0;
    let mut ignored_stale_deltas: u64 = 0;

    // 2. 逐帧读取并通过 `OrderBook::apply_market_event` 确定性驱动盘口状态机。
    while let Some(frame) = wal_reader.next_frame()? {
        total_frames = total_frames.saturating_add(1);

        if frame.event.symbol() != symbol {
            skipped_other_symbol_events = skipped_other_symbol_events.saturating_add(1);
            continue;
        }

        symbol_events = symbol_events.saturating_add(1);
        match &frame.event {
            MarketEvent::DepthSnapshot(_) => {
                snapshot_events = snapshot_events.saturating_add(1);
            }
            MarketEvent::DepthDelta(_) => {
                delta_events = delta_events.saturating_add(1);
            }
            MarketEvent::FeedStatus(_) => {
                feed_status_events = feed_status_events.saturating_add(1);
            }
            MarketEvent::BookTicker(_) | MarketEvent::AggTrade(_) | MarketEvent::MarkPrice(_) => {
                non_depth_events = non_depth_events.saturating_add(1);
            }
        }

        match book.apply_market_event(&frame.event)? {
            ApplyOutcome::Applied => {
                applied_updates = applied_updates.saturating_add(1);
            }
            ApplyOutcome::Buffered { .. } => {
                buffered_deltas = buffered_deltas.saturating_add(1);
            }
            ApplyOutcome::IgnoredStale => {
                ignored_stale_deltas = ignored_stale_deltas.saturating_add(1);
            }
            ApplyOutcome::IgnoredNonDepth | ApplyOutcome::ResyncRequired { .. } => {}
        }
    }

    // 3. 回放结束后校验盘口不变量（若终态停留在尚未恢复的 `CrossedBook` 脏态则跳过交叉断言，保持与实盘状态机一致）并计算确定性 SHA-256 哈希。
    if !matches!(
        book.state(),
        BookState::Dirty {
            reason: ResyncReason::CrossedBook { .. }
        }
    ) {
        book.validate_invariants()?;
    }
    let final_book_hash = book.state_hash();
    let final_book_hash_hex = book.state_hash_hex();

    Ok(OrderBookReplaySummary {
        symbol: symbol.clone(),
        total_frames,
        symbol_events,
        skipped_other_symbol_events,
        snapshot_events,
        delta_events,
        non_depth_events,
        feed_status_events,
        applied_updates,
        buffered_deltas,
        ignored_stale_deltas,
        resync_required_count: book.resync_count(),
        last_wal_seq: wal_reader.last_seq(),
        final_state: book.state().clone(),
        final_last_update_id: book.last_update_id(),
        final_best_bid: book.best_bid(),
        final_best_ask: book.best_ask(),
        final_bid_depth: book.bid_depth(),
        final_ask_depth: book.ask_depth(),
        final_book_hash,
        final_book_hash_hex,
    })
}

/// 尽可能填满目标缓冲区，正确重试 `EINTR`，并返回实际读取字节数（短读意味着已达 EOF）。
fn read_full_or_partial<R: Read>(
    reader: &mut R,
    buf: &mut [u8],
    operation: &'static str,
) -> Result<usize, MarketDataError> {
    // 1. 循环读取直至填满缓冲或遇到真实 EOF。
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(source) => return Err(MarketDataError::Io { operation, source }),
        }
    }
    Ok(filled)
}
