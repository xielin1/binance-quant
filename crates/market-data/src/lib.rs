//! `bquant-market-data`：[M1] Binance USDT-M 本地 L2 Orderbook（`U/u/pu` 序列校验）、异步只追加二进制 WAL 录制与 100% 确定性离线回放。

pub mod error;
pub mod orderbook;
pub mod wal;

pub use bquant_core::{
    BookLevel, DepthDeltaEvent, DepthSnapshotEvent, FeedStatusEvent, FeedStatusKind, MarketEvent,
};
pub use error::MarketDataError;
pub use orderbook::{
    ApplyOutcome, BookState, DEFAULT_PENDING_DELTA_CAPACITY, OrderBook, OrderBookConfig,
    ResyncReason,
};
pub use wal::{
    AsyncWalWriter, OrderBookReplaySummary, WAL_FRAME_HEADER_LEN, WAL_HEADER_LEN, WAL_MAGIC,
    WAL_MAX_PAYLOAD_LEN, WAL_MAX_REASON_LEN, WAL_VERSION, WalFrame, WalReader, WalWriteStats,
    WalWriterConfig, decode_frame, decode_market_event, encode_file_header, encode_frame,
    encode_market_event, frame_crc32, replay_orderbook, replay_orderbook_from_reader,
    replay_orderbook_with_config, validate_file_header,
};
