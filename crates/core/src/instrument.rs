//! Binance USDT-M 永续合约规格与确定性精度规整（防拒单、防超预算）。

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::error::CoreError;
use crate::types::{Notional, Price, Quantity, Side, Symbol};

/// USDT-M 永续合约交易过滤器与费率规格。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentSpec {
    /// 交易对标识。
    pub symbol: Symbol,
    /// 价格最小变动单位（`PRICE_FILTER.tickSize`）。
    pub price_tick: Decimal,
    /// 数量最小变动步长（`LOT_SIZE.stepSize`）。
    pub qty_step: Decimal,
    /// 最小下单数量（`LOT_SIZE.minQty`）。
    pub min_qty: Decimal,
    /// 最小名义价值（`MIN_NOTIONAL.notional`，单位 USDT）。
    pub min_notional: Decimal,
    /// 允许的最大杠杆倍数。
    pub max_leverage: u32,
    /// Maker 费率（基点 bps，可为负表示返佣）。
    pub maker_fee_bps: Decimal,
    /// Taker 费率（基点 bps）。
    pub taker_fee_bps: Decimal,
}

/// 规整并通过过滤器校验的限价单参数。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuantizedOrder {
    /// 已按 `price_tick` 与方向保护规整的价格。
    pub price: Price,
    /// 已按 `qty_step` 向下截断的数量。
    pub qty: Quantity,
    /// 规整后实际名义价值（`price * qty`）。
    pub notional: Notional,
}

impl InstrumentSpec {
    /// 构造并严格校验合约过滤器参数。
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        symbol: Symbol,
        price_tick: Decimal,
        qty_step: Decimal,
        min_qty: Decimal,
        min_notional: Decimal,
        max_leverage: u32,
        maker_fee_bps: Decimal,
        taker_fee_bps: Decimal,
    ) -> Result<Self, CoreError> {
        // 1. 校验价格与数量步长必须严格大于零，防止后续除法除零或死循环。
        if price_tick <= Decimal::ZERO {
            return Err(CoreError::InvalidInstrumentFilter {
                field: "price_tick",
                detail: format!("必须大于零，实际为 {price_tick}"),
            });
        }
        if qty_step <= Decimal::ZERO {
            return Err(CoreError::InvalidInstrumentFilter {
                field: "qty_step",
                detail: format!("必须大于零，实际为 {qty_step}"),
            });
        }

        // 2. 校验最小下单量、最小名义价值与最大杠杆合法性。
        if min_qty <= Decimal::ZERO {
            return Err(CoreError::InvalidInstrumentFilter {
                field: "min_qty",
                detail: format!("必须大于零，实际为 {min_qty}"),
            });
        }
        if min_notional < Decimal::ZERO {
            return Err(CoreError::InvalidInstrumentFilter {
                field: "min_notional",
                detail: format!("不能为负，实际为 {min_notional}"),
            });
        }
        if max_leverage == 0 {
            return Err(CoreError::InvalidInstrumentFilter {
                field: "max_leverage",
                detail: "必须至少为 1".to_owned(),
            });
        }

        Ok(Self {
            symbol,
            price_tick,
            qty_step,
            min_qty,
            min_notional,
            max_leverage,
            maker_fee_bps,
            taker_fee_bps,
        })
    }

    /// 按交易方向将原始价格规整到合法 `price_tick`：
    /// - 买单向下取整（绝不溢价）
    /// - 卖单向上取整（绝不贱卖）
    pub fn quantize_price(&self, raw_price: Price, side: Side) -> Result<Price, CoreError> {
        // 1. 计算目标价格对应的 tick 倍数。
        let ratio = raw_price
            .as_decimal()
            .checked_div(self.price_tick)
            .ok_or(CoreError::ArithmeticOverflow("quantize_price_div"))?;

        // 2. 按买卖方向执行保守取整，确保策略滑点只往安全侧收紧。
        let ticks = match side {
            Side::Buy => ratio.floor(),
            Side::Sell => ratio.ceil(),
        };

        // 3. 还原为合法定点价格并校验严格大于零。
        let quantized = ticks
            .checked_mul(self.price_tick)
            .ok_or(CoreError::ArithmeticOverflow("quantize_price_mul"))?;
        Price::new(quantized)
    }

    /// 将下单数量严格向下截断到 `qty_step`（绝不超出风控预算），并校验不低于 `min_qty`。
    pub fn quantize_qty_down(&self, raw_qty: Quantity) -> Result<Quantity, CoreError> {
        // 1. 计算步长倍数并无条件向下取整。
        let steps = raw_qty
            .as_decimal()
            .checked_div(self.qty_step)
            .ok_or(CoreError::ArithmeticOverflow("quantize_qty_div"))?
            .floor();

        // 2. 还原规整后数量并校验满足最小下单量门槛。
        let quantized = steps
            .checked_mul(self.qty_step)
            .ok_or(CoreError::ArithmeticOverflow("quantize_qty_mul"))?;
        if quantized < self.min_qty {
            return Err(CoreError::QuantityBelowMin {
                actual: quantized,
                min: self.min_qty,
            });
        }

        Quantity::new(quantized)
    }

    /// 一次性完成限价单价格规整、数量截断与最小名义价值校验。
    pub fn quantize_and_validate_limit_order(
        &self,
        side: Side,
        raw_price: Price,
        raw_qty: Quantity,
    ) -> Result<QuantizedOrder, CoreError> {
        // 1. 按方向规整限价并向下截断数量。
        let price = self.quantize_price(raw_price, side)?;
        let qty = self.quantize_qty_down(raw_qty)?;

        // 2. 计算规整后名义价值，确保不会触发 Binance MIN_NOTIONAL 拒单。
        let notional_dec = price
            .as_decimal()
            .checked_mul(qty.as_decimal())
            .ok_or(CoreError::ArithmeticOverflow("order_notional_mul"))?;
        if notional_dec < self.min_notional {
            return Err(CoreError::NotionalBelowMin {
                actual: notional_dec,
                min: self.min_notional,
            });
        }

        let notional = Notional::new(notional_dec)?;
        Ok(QuantizedOrder {
            price,
            qty,
            notional,
        })
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use rust_decimal::Decimal;

    use super::*;

    fn btc_usdtm_spec() -> InstrumentSpec {
        InstrumentSpec::new(
            Symbol::new("BTCUSDT").unwrap(),
            Decimal::new(1, 1), // 0.1
            Decimal::new(1, 3), // 0.001
            Decimal::new(1, 3), // 0.001
            Decimal::new(5, 0), // 5 USDT
            20,
            Decimal::new(2, 0), // 2 bps
            Decimal::new(5, 0), // 5 bps
        )
        .unwrap()
    }

    #[test]
    fn buy_rounds_down_and_sell_rounds_up() {
        let spec = btc_usdtm_spec();
        let raw = Price::new(Decimal::new(9_512_345, 2)).unwrap(); // 95123.45

        let buy_px = spec.quantize_price(raw, Side::Buy).unwrap();
        let sell_px = spec.quantize_price(raw, Side::Sell).unwrap();

        assert_eq!(buy_px.as_decimal(), Decimal::new(951_234, 1));
        assert_eq!(sell_px.as_decimal(), Decimal::new(951_235, 1));
    }

    #[test]
    fn rejects_order_below_min_notional() {
        let spec = btc_usdtm_spec();
        let px = Price::new(Decimal::new(1000, 0)).unwrap();
        let qty = Quantity::new(Decimal::new(2, 3)).unwrap(); // 0.002 -> notional 2 < 5

        let err = spec
            .quantize_and_validate_limit_order(Side::Buy, px, qty)
            .unwrap_err();
        assert!(matches!(err, CoreError::NotionalBelowMin { .. }));
    }

    proptest! {
        #[test]
        fn prop_quantize_price_respects_side_and_tick_invariant(
            raw_cents in 100i64..20_000_000i64
        ) {
            let spec = btc_usdtm_spec();
            let raw = Price::new(Decimal::new(raw_cents, 2)).unwrap();

            let buy_px = spec.quantize_price(raw, Side::Buy).unwrap();
            let sell_px = spec.quantize_price(raw, Side::Sell).unwrap();

            // 1. 买价绝不高于原价，卖价绝不低于原价。
            prop_assert!(buy_px.as_decimal() <= raw.as_decimal());
            prop_assert!(sell_px.as_decimal() >= raw.as_decimal());

            // 2. 规整后价格必须严格整除 price_tick。
            prop_assert_eq!(buy_px.as_decimal() % spec.price_tick, Decimal::ZERO);
            prop_assert_eq!(sell_px.as_decimal() % spec.price_tick, Decimal::ZERO);
        }

        #[test]
        fn prop_quantize_qty_never_exceeds_raw_and_aligns_step(
            raw_ten_thousandths in 10i64..10_000_000i64
        ) {
            let spec = btc_usdtm_spec();
            let raw = Quantity::new(Decimal::new(raw_ten_thousandths, 4)).unwrap();

            let q = spec.quantize_qty_down(raw).unwrap();
            prop_assert!(q.as_decimal() <= raw.as_decimal());
            prop_assert!(q.as_decimal() >= spec.min_qty);
            prop_assert_eq!(q.as_decimal() % spec.qty_step, Decimal::ZERO);
        }
    }
}
