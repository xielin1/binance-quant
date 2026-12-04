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

/// 订单簿全量快照事件（来自 REST `/fapi/v1/depth` 初始化或断序恢复）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DepthSnapshotEvent {
    /// 交易对。
    pub symbol: Symbol,
    /// 快照对应的末更新号 `lastUpdateId`。
    pub last_update_id: u64,
    /// 买盘全量档位。
    pub bids: Vec<BookLevel>,
    /// 卖盘全量档位。
    pub asks: Vec<BookLevel>,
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

/// 行情通道状态枚举（随 WAL 落盘，确保实盘与离线回放对断连/陈旧事件同源响应）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FeedStatusKind {
    /// 行情流建连或重连成功（不代表盘口已同步，需等待快照桥接）。
    Connected,
    /// 行情流断开，必须立即将盘口标记为不可信脏状态。
    Disconnected,
    /// 行情流陈旧超时，必须立即将盘口标记为不可信脏状态。
    Stale,
}

/// 行情通道状态事件（显式写入 WAL，消灭实时盘口与离线回放之间的旁路状态差异）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FeedStatusEvent {
    /// 交易对。
    pub symbol: Symbol,
    /// 行情流状态变更类型。
    pub status: FeedStatusKind,
    /// 状态变更说明（如重连尝试次数、断连或超时原因）。
    pub reason: String,
    /// 延迟打点。
    pub trace: LatencyTrace,
}

/// 统一市场事件枚举（用于 WAL 录制、离线回放与 Shadow/Live 热路径分发）。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MarketEvent {
    /// 最优一档快照。
    BookTicker(BookTickerEvent),
    /// 盘口全量快照。
    DepthSnapshot(DepthSnapshotEvent),
    /// 盘口增量更新。
    DepthDelta(DepthDeltaEvent),
    /// 逐笔归集成交。
    AggTrade(AggTradeEvent),
    /// 标记价格与资金费率。
    MarkPrice(MarkPriceEvent),
    /// 行情通道状态变更。
    FeedStatus(FeedStatusEvent),
}

impl MarketEvent {
    /// 返回事件所属交易对引用。
    #[must_use]
    pub fn symbol(&self) -> &Symbol {
        // 1. 按具体事件变体提取统一的交易对字段。
        match self {
            Self::BookTicker(event) => &event.symbol,
            Self::DepthSnapshot(event) => &event.symbol,
            Self::DepthDelta(event) => &event.symbol,
            Self::AggTrade(event) => &event.symbol,
            Self::MarkPrice(event) => &event.symbol,
            Self::FeedStatus(event) => &event.symbol,
        }
    }

    /// 返回事件全链路延迟打点的只读引用。
    #[must_use]
    pub fn trace(&self) -> &LatencyTrace {
        // 1. 按具体事件变体提取统一的延迟打点字段。
        match self {
            Self::BookTicker(event) => &event.trace,
            Self::DepthSnapshot(event) => &event.trace,
            Self::DepthDelta(event) => &event.trace,
            Self::AggTrade(event) => &event.trace,
            Self::MarkPrice(event) => &event.trace,
            Self::FeedStatus(event) => &event.trace,
        }
    }

    /// 返回事件全链路延迟打点的可变引用（用于在解析、特征与推理等阶段补充打点）。
    #[must_use]
    pub fn trace_mut(&mut self) -> &mut LatencyTrace {
        // 1. 按具体事件变体提取可变的延迟打点字段。
        match self {
            Self::BookTicker(event) => &mut event.trace,
            Self::DepthSnapshot(event) => &mut event.trace,
            Self::DepthDelta(event) => &mut event.trace,
            Self::AggTrade(event) => &mut event.trace,
            Self::MarkPrice(event) => &mut event.trace,
            Self::FeedStatus(event) => &mut event.trace,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_trace(exchange_ns: i64, recv_ns: i64) -> LatencyTrace {
        // 1. 构造仅包含交易所时间与本地收包时间的基础延迟打点。
        LatencyTrace {
            exchange_ts: TimestampNs(exchange_ns),
            recv_ts: TimestampNs(recv_ns),
            ..LatencyTrace::default()
        }
    }

    #[test]
    fn depth_snapshot_event_round_trips_json_with_exact_decimals() {
        // 1. 构造包含买卖档位与延迟打点的全量盘口快照事件。
        let symbol = Symbol::new("BTCUSDT").unwrap();
        let snapshot = DepthSnapshotEvent {
            symbol: symbol.clone(),
            last_update_id: 98_765_432,
            bids: vec![BookLevel {
                price: Price::new(Decimal::new(951_234, 1)).unwrap(),
                qty: Decimal::new(1_250, 3),
            }],
            asks: vec![BookLevel {
                price: Price::new(Decimal::new(951_235, 1)).unwrap(),
                qty: Decimal::new(850, 3),
            }],
            trace: sample_trace(1_700_000_000_000_000_000, 1_700_000_000_001_000_000),
        };
        let event = MarketEvent::DepthSnapshot(snapshot);

        // 2. 序列化并校验枚举标签及定点字符串格式。
        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("\"kind\":\"depth_snapshot\""));
        assert!(json.contains("\"last_update_id\":98765432"));
        assert!(json.contains("\"95123.4\""));
        assert!(json.contains("\"1.250\""));

        // 3. 反序列化回 MarketEvent，确认字段无损一致。
        let decoded: MarketEvent = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, event);
        assert_eq!(decoded.symbol(), &symbol);
    }

    #[test]
    fn feed_status_event_round_trips_json_for_all_kinds() {
        // 1. 构造全部三种 FeedStatusKind 并校验 JSON 标签与往返无损性。
        let symbol = Symbol::new("BTCUSDT").unwrap();
        let cases = [
            (
                FeedStatusKind::Connected,
                "\"status\":\"connected\"",
                "attempt=1",
            ),
            (
                FeedStatusKind::Disconnected,
                "\"status\":\"disconnected\"",
                "peer closed",
            ),
            (
                FeedStatusKind::Stale,
                "\"status\":\"stale\"",
                "read timeout",
            ),
        ];

        for (status, expected_status_json, reason) in cases {
            let event = MarketEvent::FeedStatus(FeedStatusEvent {
                symbol: symbol.clone(),
                status,
                reason: reason.to_owned(),
                trace: sample_trace(1_700_000_000_000_000_000, 1_700_000_000_000_000_250),
            });

            // 2. 序列化校验枚举标签与状态字符串。
            let json = serde_json::to_string(&event).unwrap();
            assert!(json.contains("\"kind\":\"feed_status\""));
            assert!(json.contains(expected_status_json));

            // 3. 反序列化后确认完全一致。
            let decoded: MarketEvent = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, event);
            assert_eq!(decoded.symbol(), &symbol);
        }
    }

    #[test]
    fn market_event_accessors_cover_all_variants_and_mutate_trace() {
        // 1. 构造全部六类市场事件变体，校验统一的 symbol/trace/trace_mut 接口。
        let symbol = Symbol::new("ETHUSDT").unwrap();
        let price_bid = Price::new(Decimal::new(32_001, 1)).unwrap();
        let price_ask = Price::new(Decimal::new(32_002, 1)).unwrap();
        let qty = Quantity::new(Decimal::new(50, 2)).unwrap();

        let mut events = [
            MarketEvent::BookTicker(BookTickerEvent {
                symbol: symbol.clone(),
                update_id: 101,
                bid_price: price_bid,
                bid_qty: qty,
                ask_price: price_ask,
                ask_qty: qty,
                trace: sample_trace(10_000, 10_500),
            }),
            MarketEvent::DepthSnapshot(DepthSnapshotEvent {
                symbol: symbol.clone(),
                last_update_id: 202,
                bids: vec![BookLevel {
                    price: price_bid,
                    qty: qty.as_decimal(),
                }],
                asks: vec![BookLevel {
                    price: price_ask,
                    qty: qty.as_decimal(),
                }],
                trace: sample_trace(20_000, 20_500),
            }),
            MarketEvent::DepthDelta(DepthDeltaEvent {
                symbol: symbol.clone(),
                first_update_id: 203,
                final_update_id: 204,
                prev_final_update_id: 202,
                bids: vec![],
                asks: vec![],
                trace: sample_trace(30_000, 30_500),
            }),
            MarketEvent::AggTrade(AggTradeEvent {
                symbol: symbol.clone(),
                agg_trade_id: 303,
                price: price_ask,
                qty,
                taker_side: Side::Buy,
                trace: sample_trace(40_000, 40_500),
            }),
            MarketEvent::MarkPrice(MarkPriceEvent {
                symbol: symbol.clone(),
                mark_price: price_bid,
                index_price: price_ask,
                funding_rate: Decimal::new(1, 4),
                next_funding_time: TimestampNs(50_000),
                trace: sample_trace(50_000, 50_500),
            }),
            MarketEvent::FeedStatus(FeedStatusEvent {
                symbol: symbol.clone(),
                status: FeedStatusKind::Disconnected,
                reason: "ws_eof".to_owned(),
                trace: sample_trace(60_000, 60_500),
            }),
        ];

        // 2. 逐一校验 symbol、只读 trace 与通过 trace_mut 写回打点后的可见性。
        for (idx, event) in events.iter_mut().enumerate() {
            let base = i64::try_from(idx + 1).unwrap() * 10_000;
            assert_eq!(event.symbol(), &symbol);
            assert_eq!(event.trace().exchange_ts, TimestampNs(base));
            assert_eq!(event.trace().recv_ts, TimestampNs(base + 500));
            assert_eq!(event.trace().parse_done_ts, None);

            event.trace_mut().parse_done_ts = Some(TimestampNs(base + 700));
            event.trace_mut().wire_send_ts = Some(TimestampNs(base + 900));

            assert_eq!(event.trace().parse_done_ts, Some(TimestampNs(base + 700)));
            assert_eq!(event.trace().tick_to_trade_ns(), Some(400));
        }
    }
}
