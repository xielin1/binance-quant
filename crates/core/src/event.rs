//! 微结构行情事件与全链路纳秒级延迟打点结构。

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::types::{Price, Quantity, Side, Symbol, TimestampNs};

/// 全链路延迟打点（用于 p50/p95/p99/p99.9 热路径延迟分析与滑点归因）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LatencyTrace {
    /// 交易所撮合/推送事件时间戳。
    pub exchange_ts: TimestampNs,
    /// 本机网卡/Socket 收到报文的本地时间戳。
    pub recv_ts: TimestampNs,
    /// 报文解析完成时间戳。
    pub parse_done_ts: Option<TimestampNs>,
    /// 流式特征更新完成时间戳。
    pub feature_done_ts: Option<TimestampNs>,
    /// ONNX 模型推理完成时间戳。
    pub infer_done_ts: Option<TimestampNs>,
    /// Pre-Trade 硬风控放行时间戳。
    pub risk_done_ts: Option<TimestampNs>,
    /// 下单请求写入网络缓冲时间戳。
    pub wire_send_ts: Option<TimestampNs>,
    /// 收到交易所 ACK 时间戳。
    pub ack_recv_ts: Option<TimestampNs>,
}

impl LatencyTrace {
    /// 计算本地收包到发出下单请求的内部处理延迟（纳秒，Tick-to-Trade）。
    #[must_use]
    pub fn tick_to_trade_ns(&self) -> Option<i64> {
        // 1. 仅当已记录发单时间戳时返回差值，并防溢出。
        self.wire_send_ts
            .and_then(|send| send.as_nanos().checked_sub(self.recv_ts.as_nanos()))
    }
}

/// 订单簿单档价量（增量更新中 `qty == 0` 表示删除该价位档）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookLevel {
    /// 价位。
    pub price: Price,
    /// 挂单量（0 代表撤空该档位）。
    pub qty: Decimal,
}

/// 最优买卖一档行情（`@bookTicker`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BookTickerEvent {
    /// 交易对。
    pub symbol: Symbol,
    /// 交易所盘口更新序列号 `u`。
    pub update_id: u64,
    /// 最优买一价。
    pub bid_price: Price,
    /// 最优买一量。
    pub bid_qty: Quantity,
    /// 最优卖一价。
    pub ask_price: Price,
    /// 最优卖一量。
    pub ask_qty: Quantity,
    /// 延迟打点。
    pub trace: LatencyTrace,
}

/// 深度增量更新事件（`@depth@100ms`，携带 Binance USDT-M `U / u / pu` 序列校验字段）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DepthDeltaEvent {
    /// 交易对。
    pub symbol: Symbol,
    /// 本次增量首更新号 `U`。
    pub first_update_id: u64,
    /// 本次增量末更新号 `u`。
    pub final_update_id: u64,
    /// 上一条推送的末更新号 `pu`（USDT-M 连续性核心校验字段）。
    pub prev_final_update_id: u64,
    /// 买盘增量档位。
    pub bids: Vec<BookLevel>,
    /// 卖盘增量档位。
    pub asks: Vec<BookLevel>,
    /// 延迟打点。
    pub trace: LatencyTrace,
}

/// 归集成交事件（`@aggTrade`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AggTradeEvent {
    /// 交易对。
    pub symbol: Symbol,
    /// 归集成交 ID。
    pub agg_trade_id: u64,
    /// 成交价。
    pub price: Price,
    /// 成交量。
    pub qty: Quantity,
    /// 主动吃单方向（根据 `is_buyer_maker` 还原：买方做市则卖方主动吃单）。
    pub taker_side: Side,
    /// 延迟打点。
    pub trace: LatencyTrace,
}

/// 标记价格与资金费率事件（`@markPrice@1s`）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkPriceEvent {
    /// 交易对。
    pub symbol: Symbol,
    /// 标记价格。
    pub mark_price: Price,
    /// 现货指数价格。
    pub index_price: Price,
    /// 当前预计资金费率（定点小数）。
    pub funding_rate: Decimal,
    /// 下次资金费率结算时间。
    pub next_funding_time: TimestampNs,
    /// 延迟打点。
    pub trace: LatencyTrace,
}

/// 统一市场事件枚举（用于 WAL 录制、离线回放与 Shadow/Live 热路径分发）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MarketEvent {
    /// 最优一档快照。
    BookTicker(BookTickerEvent),
    /// 盘口增量更新。
    DepthDelta(DepthDeltaEvent),
    /// 逐笔归集成交。
    AggTrade(AggTradeEvent),
    /// 标记价格与资金费率。
    MarkPrice(MarkPriceEvent),
}
