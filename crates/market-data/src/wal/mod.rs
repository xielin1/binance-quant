//! 只追加二进制 WAL 子系统（编解码、冷 I/O 异步写入器与确定性离线回放器）。

pub mod codec;
pub mod replayer;
pub mod writer;

pub use codec::{
    WAL_FRAME_HEADER_LEN, WAL_HEADER_LEN, WAL_MAGIC, WAL_MAX_PAYLOAD_LEN, WAL_MAX_REASON_LEN,
    WAL_VERSION, WalFrame, decode_frame, decode_market_event, encode_file_header, encode_frame,
    encode_market_event, frame_crc32, validate_file_header,
};
pub use replayer::{
    OrderBookReplaySummary, WalReader, replay_orderbook, replay_orderbook_from_reader,
    replay_orderbook_with_config,
};
pub use writer::{
    AsyncWalWriter, DEFAULT_WAL_CHANNEL_CAPACITY, DEFAULT_WAL_FLUSH_BATCH_SIZE,
    DEFAULT_WAL_FLUSH_INTERVAL_MS, DEFAULT_WAL_WRITE_BUFFER_BYTES, WalWriteStats, WalWriterConfig,
};
