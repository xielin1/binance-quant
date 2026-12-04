//! `bquant-exchange-binance`：[M1/M3] Binance USDT-M `fstream` / `ws-fapi`（Ed25519）/ `fapi` 协议适配器与 `countdownCancelAll` 死人开关。

pub mod config;
pub mod error;
pub mod parser;
pub mod rest;
pub mod ws;

pub use bquant_core::{ExecutionMode, InstrumentSpec, MarketEvent};
pub use config::{
    BinanceEndpoints, MarketStreamConfig, MarketStreamKind, ProxyConfig, ReconnectBackoffConfig,
    RestClientConfig,
};
pub use error::ExchangeError;
pub use parser::{
    ExchangeInfo, SymbolExchangeInfo, parse_depth_snapshot, parse_exchange_info,
    parse_fstream_bytes, parse_fstream_message,
};
pub use rest::{ALLOWED_DEPTH_LIMITS, BinanceRestClient};
pub use ws::{BinanceMarketStream, MarketStreamHandle, StreamEvent, StreamShutdownHandle};
