//! `bquant-engine`：[M1/M4] M1 公开行情录制与双回放校验串联，以及 Backtest / Shadow / Testnet / Live 统一事件驱动执行引擎。

pub mod market_recorder;

use bquant_core::ExecutionMode;

pub use market_recorder::{
    CliParseOutcome, DEFAULT_DEPTH_LIMIT, DEFAULT_DURATION_SECS, DEFAULT_SYMBOL,
    DualReplayVerification, LiveOrderBookSnapshot, MarketEnvironment, MarketRecorderConfig,
    MarketRecordingReport, ProxyMode, RecordedEventCounts, RecorderError, record_and_verify,
    verify_dual_replay,
};

/// 校验启动模式与实盘保险开关，防止误触真实资金下单。
pub fn verify_launch_guard(mode: ExecutionMode, live_armed: bool) -> Result<(), &'static str> {
    // 1. Live 模式必须显式开启 `BQUANT_LIVE_ARMED=true` 保险开关，否则直接拒绝启动。
    if mode == ExecutionMode::Live && !live_armed {
        return Err("拒绝启动 Live 模式：必须显式设置 BQUANT_LIVE_ARMED=true");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_mode_requires_explicit_arm_flag() {
        assert!(verify_launch_guard(ExecutionMode::Live, false).is_err());
        assert!(verify_launch_guard(ExecutionMode::Live, true).is_ok());
        assert!(verify_launch_guard(ExecutionMode::Shadow, false).is_ok());
    }
}
