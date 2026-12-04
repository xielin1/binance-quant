//! M1 实盘公开行情录制与两次独立离线回放一致性验证入口。
//!
//! 运行示例：
//! `cargo run -p bquant-engine --example m1_live_wal_verify -- --env testnet --symbol BTCUSDT --duration-secs 30 --wal-path /tmp/m1_btcusdt.wal`

use std::process::ExitCode;

use bquant_engine::{CliParseOutcome, MarketRecorderConfig, record_and_verify};

fn main() -> ExitCode {
    // 1. 解析并严格校验命令行参数与环境变量（绝不静默切换目标环境）。
    let config = match MarketRecorderConfig::from_process_args() {
        Ok(CliParseOutcome::Help(usage)) => {
            println!("{usage}");
            return ExitCode::SUCCESS;
        }
        Ok(CliParseOutcome::Config(cfg)) => *cfg,
        Err(err) => {
            eprintln!("参数校验失败: {err}");
            eprintln!("\n{}", MarketRecorderConfig::usage_text());
            return ExitCode::FAILURE;
        }
    };

    // 2. 显式构建多线程 Tokio 运行时（避免 `#[tokio::main]` 宏展开引入 `expect`）。
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("初始化异步运行时失败: {err}");
            return ExitCode::FAILURE;
        }
    };

    // 3. 打印本次录制与验收启动摘要，便于实时观察运行状态。
    println!(
        "启动 M1 公开行情录制与双回放校验: env={}, symbol={}, duration={:?}, depth_limit={}, proxy={}, wal_path={}",
        config.env.as_label(),
        config.symbol,
        config.duration,
        config.depth_limit,
        config.proxy.display_label(),
        config.wal_path.display()
    );

    // 4. 执行完整 M1 同步录制链路与两次独立离线回放核验。
    match runtime.block_on(record_and_verify(&config)) {
        Ok(report) => {
            println!("{}", report.format_report());
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("M1 录制与回放校验失败: {err}");
            ExitCode::FAILURE
        }
    }
}
