//! 核心强类型领域值对象（严禁使用 `f64` 表达价格、数量、名义价值与订单标识）。

use std::fmt;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::error::CoreError;

/// Binance USDT-M 交易对标识（如 `BTCUSDT`）。
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Symbol(String);

impl Symbol {
    /// 构造并校验交易对名称（仅允许大写 ASCII 字母与数字，长度 1..=20）。
    pub fn new(raw: impl Into<String>) -> Result<Self, CoreError> {
        // 1. 归一化去除首尾空白并校验长度。
        let value = raw.into().trim().to_owned();
        if value.is_empty() || value.len() > 20 {
            return Err(CoreError::InvalidSymbol(value));
        }

        // 2. 校验全部字符均为大写 ASCII 字母或数字，防止非法路由符号注入。
        if !value
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
        {
            return Err(CoreError::InvalidSymbol(value));
        }

        Ok(Self(value))
    }

    /// 返回字符串切片视图。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Symbol {
    type Error = CoreError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Symbol> for String {
    fn from(value: Symbol) -> Self {
        value.0
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// UTC 纳秒时间戳（区分交易所事件时间与本地接收时间）。
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
pub struct TimestampNs(pub i64);

impl TimestampNs {
    /// 从毫秒时间戳转换（使用防溢出乘法）。
    pub fn from_millis(ms: i64) -> Result<Self, CoreError> {
        // 1. 检查毫秒转纳秒是否发生 i64 溢出。
        let ns = ms
            .checked_mul(1_000_000)
            .ok_or(CoreError::ArithmeticOverflow("millis_to_nanos"))?;
        Ok(Self(ns))
    }

    /// 返回原始纳秒整数值。
    #[must_use]
    pub const fn as_nanos(self) -> i64 {
        self.0
    }
}

/// 严格大于零的定点价格。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "Decimal", into = "Decimal")]
pub struct Price(Decimal);

impl Price {
    /// 构造并校验正价格。
    pub fn new(value: Decimal) -> Result<Self, CoreError> {
        // 1. 价格必须严格大于零，拦截 0 或负数异常行情/报价。
        if value <= Decimal::ZERO {
            return Err(CoreError::NonPositivePrice(value));
        }
        Ok(Self(value))
    }

    /// 获取内部定点数值。
    #[must_use]
    pub const fn as_decimal(self) -> Decimal {
        self.0
    }
}

impl TryFrom<Decimal> for Price {
    type Error = CoreError;

    fn try_from(value: Decimal) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Price> for Decimal {
    fn from(value: Price) -> Self {
        value.0
    }
}

/// 严格大于零的定点下单数量。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "Decimal", into = "Decimal")]
pub struct Quantity(Decimal);

impl Quantity {
    /// 构造并校验正数量。
    pub fn new(value: Decimal) -> Result<Self, CoreError> {
        // 1. 数量必须严格大于零。
        if value <= Decimal::ZERO {
            return Err(CoreError::NonPositiveQuantity(value));
        }
        Ok(Self(value))
    }

    /// 获取内部定点数值。
    #[must_use]
    pub const fn as_decimal(self) -> Decimal {
        self.0
    }
}

impl TryFrom<Decimal> for Quantity {
    type Error = CoreError;

    fn try_from(value: Decimal) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Quantity> for Decimal {
    fn from(value: Quantity) -> Self {
        value.0
    }
}

/// 非负名义价值（单位：USDT）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "Decimal", into = "Decimal")]
pub struct Notional(Decimal);

impl Notional {
    /// 构造并校验非负名义价值。
    pub fn new(value: Decimal) -> Result<Self, CoreError> {
        // 1. 校验名义价值非负。
        if value < Decimal::ZERO {
            return Err(CoreError::NegativeNotional(value));
        }
        Ok(Self(value))
    }

    /// 获取内部定点数值。
    #[must_use]
    pub const fn as_decimal(self) -> Decimal {
        self.0
    }
}

impl TryFrom<Decimal> for Notional {
    type Error = CoreError;

    fn try_from(value: Decimal) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Notional> for Decimal {
    fn from(value: Notional) -> Self {
        value.0
    }
}

/// Binance USDT-M 客户端订单号（必须满足 `^[.A-Z:/a-z0-9_-]{1,36}$`）。
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ClientOrderId(String);

impl ClientOrderId {
    /// 构造并校验符合 Binance USDT-M 规范的客户端订单号。
    pub fn new(raw: impl Into<String>) -> Result<Self, CoreError> {
        // 1. 校验长度在 1..=36 之间。
        let value = raw.into();
        if value.is_empty() || value.len() > 36 {
            return Err(CoreError::InvalidClientOrderId(value));
        }

        // 2. 校验字符集严格符合 Binance 官方 `newClientOrderId` 正则约束。
        let is_valid = value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b':' | b'/' | b'_' | b'-')
        });
        if !is_valid {
            return Err(CoreError::InvalidClientOrderId(value));
        }

        Ok(Self(value))
    }

    /// 返回字符串切片视图。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for ClientOrderId {
    type Error = CoreError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<ClientOrderId> for String {
    fn from(value: ClientOrderId) -> Self {
        value.0
    }
}

/// Binance 交易所订单 ID。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExchangeOrderId(pub u64);

/// 订单买卖方向。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Side {
    /// 买入 / 做多。
    Buy,
    /// 卖出 / 做空。
    Sell,
}

/// USDT-M 永续合约持仓方向（支持单向与双向持仓模式）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum PositionSide {
    /// 单向持仓模式。
    Both,
    /// 双向持仓多头。
    Long,
    /// 双向持仓空头。
    Short,
}

/// 订单类型。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum OrderType {
    /// 限价单。
    Limit,
    /// 市价单。
    Market,
}

/// 有效时间策略（包含微结构做市核心 `GTX` Post-Only）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum TimeInForce {
    /// 成交为止。
    Gtc,
    /// 立即成交并取消剩余。
    Ioc,
    /// 全部成交或立即取消。
    Fok,
    /// 只做 Maker（Post-Only），避免意外吃单付 Taker 费率。
    Gtx,
}

/// 引擎运行模式（同一状态机在四种模式间零代码分叉）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExecutionMode {
    /// 历史 WAL 回放回测。
    Backtest,
    /// 影子盘：接入实盘行情，本地模拟撮合，严禁发真单。
    Shadow,
    /// Binance Futures Testnet 全链路演练。
    Testnet,
    /// Binance USDT-M 真实资金实盘。
    Live,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_order_id_enforces_binance_charset_and_length() {
        assert!(ClientOrderId::new("bq_20261204-0001:BTC").is_ok());
        assert!(ClientOrderId::new("").is_err());
        assert!(ClientOrderId::new("a".repeat(37)).is_err());
        assert!(ClientOrderId::new("bad space").is_err());
    }

    #[test]
    fn price_serializes_as_exact_string_without_float_loss() {
        let price = Price::new(Decimal::new(951_234, 1)).unwrap();
        let json = serde_json::to_string(&price).unwrap();
        assert_eq!(json, "\"95123.4\"");
        let parsed: Price = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, price);
    }
}
