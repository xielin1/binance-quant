//! 引擎二进制入口（M0 阶段仅做启动安全闸门自检，M4 接入完整事件主循环）。

use std::env;
use std::process::ExitCode;

use bquant_core::ExecutionMode;
use bquant_engine::verify_launch_guard;

fn parse_mode(raw: &str) -> Result<ExecutionMode, String> {
    // 1. 严格匹配四种运行模式，不接受未知字符串静默回退。
    match raw.trim().to_ascii_lowercase().as_str() {
        "backtest" => Ok(ExecutionMode::Backtest),
        "shadow" => Ok(ExecutionMode::Shadow),
        "testnet" => Ok(ExecutionMode::Testnet),
        "live" => Ok(ExecutionMode::Live),
        other => Err(format!("未知的 BQUANT_MODE: {other}")),
    }
}

fn main() -> ExitCode {
    // 1. 读取运行模式（未设置时默认安全模式 shadow）与实盘保险开关。
    let mode_raw = env::var("BQUANT_MODE").unwrap_or_else(|_| "shadow".to_owned());
    let mode = match parse_mode(&mode_raw) {
        Ok(mode) => mode,
        Err(err) => {
            eprintln!("启动失败: {err}");
            return ExitCode::FAILURE;
        }
    };
    let live_armed = env::var("BQUANT_LIVE_ARMED")
        .map(|val| val.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    // 2. 执行启动安全闸门校验。
    if let Err(err) = verify_launch_guard(mode, live_armed) {
        eprintln!("启动拦截: {err}");
        return ExitCode::FAILURE;
    }

    println!("bquant-engine 启动闸门校验通过（当前模式: {mode:?}，待 M1-M4 接入运行组件）");
    ExitCode::SUCCESS
}
