//! 行情与本地盘口、WAL 录制及离线回放统一错误定义（显式失败，绝不静默吞错）。

use rust_decimal::Decimal;
use thiserror::Error;

use bquant_core::{CoreError, Price, Side, Symbol};

/// `bquant-market-data` 统一错误枚举。
#[derive(Debug, Error)]
pub enum MarketDataError {
    /// 事件交易对与目标盘口或回放交易对不匹配。
    #[error("交易对不匹配: 期望 {expected}，实际 {actual}")]
    SymbolMismatch {
        /// 期望交易对。
        expected: Symbol,
        /// 实际收到交易对。
        actual: Symbol,
    },

    /// 盘口档位数量为负数（合法增量仅允许 `qty >= 0`，其中 `0` 表示删档）。
    #[error("盘口档位数量不能为负: side={side:?}, price={}, qty={qty}", price.as_decimal())]
    NegativeQuantity {
        /// 买卖方向。
        side: Side,
        /// 异常价位。
        price: Price,
        /// 异常负数数量。
        qty: Decimal,
    },

    /// 深度增量更新号区间非法（要求 `first_update_id <= final_update_id`）。
    #[error("非法深度增量序列区间: U={first_update_id} > u={final_update_id}")]
    InvalidUpdateIdRange {
        /// 本次增量首更新号 `U`。
        first_update_id: u64,
        /// 本次增量末更新号 `u`。
        final_update_id: u64,
    },

    /// 组件配置参数不合法。
    #[error("配置参数不合法 ({field}): {detail}")]
    InvalidConfig {
        /// 异常配置字段名。
        field: &'static str,
        /// 错误详情。
        detail: String,
    },

    /// 盘口尚未同步或已处于脏状态。
    #[error("盘口 {symbol} 未处于同步状态: {state}")]
    BookNotSynced {
        /// 交易对。
        symbol: Symbol,
        /// 当前状态说明。
        state: String,
    },

    /// 盘口结构或数值不变量被破坏。
    #[error("盘口 {symbol} 不变量校验失败: {detail}")]
    InvariantViolation {
        /// 交易对。
        symbol: Symbol,
        /// 破坏原因。
        detail: String,
    },

    /// 定点算术发生溢出。
    #[error("定点算术溢出: {0}")]
    ArithmeticOverflow(&'static str),

    /// WAL 文件头长度不足或损坏。
    #[error("WAL 文件头不完整: 期望 {expected_bytes} 字节，实际 {actual_bytes} 字节")]
    WalCorruptedHeader {
        /// 期望字节数。
        expected_bytes: usize,
        /// 实际读取字节数。
        actual_bytes: usize,
    },

    /// WAL 文件魔数不匹配。
    #[error("WAL 文件魔数不匹配: 期望 {expected:?}，实际 {actual:?}")]
    WalInvalidMagic {
        /// 期望魔数。
        expected: [u8; 4],
        /// 实际魔数。
        actual: [u8; 4],
    },

    /// WAL 文件格式版本不受支持。
    #[error("WAL 文件版本不受支持: 期望 {expected}，实际 {actual}")]
    WalUnsupportedVersion {
        /// 当前支持版本。
        expected: u32,
        /// 文件内版本号。
        actual: u32,
    },

    /// WAL 帧 CRC32 校验失败（存在位翻转或篡改）。
    #[error("WAL 帧 CRC32 校验失败 (seq={seq}): 期望 {expected:#010x}，实际 {actual:#010x}")]
    WalCrcMismatch {
        /// 异常帧序列号。
        seq: u64,
        /// 帧头记录的 CRC32。
        expected: u32,
        /// 重新计算得到的 CRC32。
        actual: u32,
    },

    /// WAL 尾部截断或帧数据不完整。
    #[error("WAL 帧在偏移 {offset} 处截断: 期望 {expected_bytes} 字节，实际 {actual_bytes} 字节")]
    WalTruncatedFrame {
        /// 帧起始字节偏移。
        offset: u64,
        /// 期望字节数。
        expected_bytes: usize,
        /// 实际字节数。
        actual_bytes: usize,
    },

    /// WAL 帧序列号未严格单调递增。
    #[error("WAL 帧序列号非严格递增: 期望 >= {expected_min}，实际 {actual}")]
    WalNonMonotonicSeq {
        /// 期望最小序列号。
        expected_min: u64,
        /// 实际序列号。
        actual: u64,
    },

    /// WAL 载荷解码失败或包含非法字段。
    #[error("WAL 帧载荷非法 (seq={seq}): {detail}")]
    WalInvalidPayload {
        /// 帧序列号。
        seq: u64,
        /// 解码错误详情。
        detail: String,
    },

    /// WAL 单帧载荷超过允许上限。
    #[error("WAL 单帧载荷超限: 实际 {size} 字节，最大允许 {max_size} 字节")]
    WalPayloadTooLarge {
        /// 实际载荷长度。
        size: usize,
        /// 最大允许长度。
        max_size: usize,
    },

    /// 热路径非阻塞写入时 WAL 有界通道已满。
    #[error("WAL 异步写入通道已满，拒绝阻塞热路径")]
    WalChannelFull,

    /// WAL 异步写入通道已关闭。
    #[error("WAL 异步写入通道已关闭")]
    WalChannelClosed,

    /// WAL 后台落盘任务异常退出。
    #[error("WAL 后台写入任务异常: {0}")]
    WalBackgroundTaskFailed(String),

    /// 底层文件或流 I/O 错误。
    #[error("WAL I/O 操作失败 ({operation}): {source}")]
    Io {
        /// 发生错误的操作名称。
        operation: &'static str,
        /// 原始 I/O 错误。
        #[source]
        source: std::io::Error,
    },

    /// 核心领域类型校验错误。
    #[error(transparent)]
    Core(#[from] CoreError),
}
