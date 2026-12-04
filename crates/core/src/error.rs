//! 核心领域错误定义（显式失败，禁止静默降级）。

use rust_decimal::Decimal;
use thiserror::Error;

/// `bquant-core` 统一错误枚举。
#[derive(Debug, Error, Clone, PartialEq)]
pub enum CoreError {
    /// 交易对名称不合法。
    #[error("无效交易对名称: {0}")]
    InvalidSymbol(String),

    /// 客户端订单号不符合 Binance USDT-M 规范。
    #[error("无效客户端订单号: {0}")]
    InvalidClientOrderId(String),

    /// 合约过滤器配置不合法。
    #[error("合约过滤器参数不合法 ({field}): {detail}")]
    InvalidInstrumentFilter {
        /// 异常字段名。
        field: &'static str,
        /// 异常原因说明。
        detail: String,
    },

    /// 价格必须严格大于零。
    #[error("价格必须大于零，实际值: {0}")]
    NonPositivePrice(Decimal),

    /// 数量必须严格大于零。
    #[error("数量必须大于零，实际值: {0}")]
    NonPositiveQuantity(Decimal),

    /// 名义价值不能为负。
    #[error("名义价值不能为负，实际值: {0}")]
    NegativeNotional(Decimal),

    /// 规整后数量低于交易所最小下单量。
    #[error("规整后数量 {actual} 低于最小下单量 {min}")]
    QuantityBelowMin {
        /// 实际规整后数量。
        actual: Decimal,
        /// 交易所最小下单量。
        min: Decimal,
    },

    /// 规整后名义价值低于交易所最小名义价值。
    #[error("名义价值 {actual} 低于最小名义价值 {min}")]
    NotionalBelowMin {
        /// 实际名义价值。
        actual: Decimal,
        /// 交易所最小名义价值。
        min: Decimal,
    },

    /// 定点数值或时间戳计算发生溢出。
    #[error("数值计算溢出: {0}")]
    ArithmeticOverflow(&'static str),

    /// 模型工件 Manifest 校验失败。
    #[error("模型工件契约不合法: {0}")]
    InvalidManifest(String),

    /// 模型推理结果与 Golden Vector 校验失败。
    #[error("模型 Golden Parity 校验失败: {0}")]
    GoldenParityMismatch(String),
}
