//! `bquant-core`：Binance USDT-M 永续合约共享领域类型、精度规整规则、微结构事件与模型工件契约。

pub mod artifact;
pub mod error;
pub mod event;
pub mod instrument;
pub mod types;

pub use artifact::{ARTIFACT_SCHEMA_VERSION, ArtifactManifest, GoldenVector, GoldenVectorSet};
pub use error::CoreError;
pub use event::{
    AggTradeEvent, BookLevel, BookTickerEvent, DepthDeltaEvent, DepthSnapshotEvent,
    FeedStatusEvent, FeedStatusKind, LatencyTrace, MarkPriceEvent, MarketEvent,
};
pub use instrument::{InstrumentSpec, QuantizedOrder};
pub use types::{
    ClientOrderId, ExchangeOrderId, ExecutionMode, Notional, OrderType, PositionSide, Price,
    Quantity, Side, Symbol, TimeInForce, TimestampNs,
};
