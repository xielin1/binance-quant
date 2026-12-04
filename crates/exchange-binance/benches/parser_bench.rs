//! Binance USDT-M 报文解析热路径 `criterion` 延迟基准（零 `f64`、零 `unwrap`/`expect`/`panic`）。

use std::fmt::Write as _;

use bquant_core::{Symbol, TimestampNs};
use bquant_exchange_binance::{parse_depth_snapshot, parse_fstream_bytes};
use criterion::{Criterion, black_box, criterion_group, criterion_main};

const RECV_TS: TimestampNs = TimestampNs(1_700_000_000_100_000_000);
const PARSE_DONE_TS: TimestampNs = TimestampNs(1_700_000_000_100_001_000);

/// 构造指定档位数量的组合流 `@depth@100ms` 报文样本（纯整数拼接，零浮点）。
fn build_depth_delta_sample(levels: usize) -> String {
    // 1. 写入组合流与 depthUpdate 头部字段。
    let mut out = String::with_capacity(levels * 64 + 192);
    out.push_str(
        r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1700000000050,"T":1700000000048,"s":"BTCUSDT","U":100001,"u":100025,"pu":100000,"b":["#,
    );

    // 2. 写入买盘档位数组。
    for i in 0..levels {
        if i > 0 {
            out.push(',');
        }
        let price_tenths = 950_000usize.saturating_sub(i);
        let qty_milli = 100usize.saturating_add(i.saturating_mul(7));
        let _ = write!(
            out,
            r#"["{}.{}","{}.{:03}"]"#,
            price_tenths / 10,
            price_tenths % 10,
            qty_milli / 1_000,
            qty_milli % 1_000
        );
    }

    // 3. 写入卖盘档位数组并闭合 JSON。
    out.push_str(r#"],"a":["#);
    for i in 0..levels {
        if i > 0 {
            out.push(',');
        }
        let price_tenths = 950_001usize.saturating_add(i);
        let qty_milli = 120usize.saturating_add(i.saturating_mul(5));
        let _ = write!(
            out,
            r#"["{}.{}","{}.{:03}"]"#,
            price_tenths / 10,
            price_tenths % 10,
            qty_milli / 1_000,
            qty_milli % 1_000
        );
    }
    out.push_str(r#"]}}"#);
    out
}

/// 构造指定档位数量的 REST `/fapi/v1/depth` 全量快照 JSON 样本。
fn build_depth_snapshot_sample(levels: usize) -> String {
    // 1. 写入快照头部字段。
    let mut out = String::with_capacity(levels * 64 + 128);
    out.push_str(r#"{"lastUpdateId":494269132834,"E":1796376254391,"T":1796376254385,"bids":["#);

    // 2. 写入买盘全量档位。
    for i in 0..levels {
        if i > 0 {
            out.push(',');
        }
        let price_tenths = 950_000usize.saturating_sub(i);
        let qty_milli = 500usize.saturating_add(i.saturating_mul(11));
        let _ = write!(
            out,
            r#"["{}.{}","{}.{:03}"]"#,
            price_tenths / 10,
            price_tenths % 10,
            qty_milli / 1_000,
            qty_milli % 1_000
        );
    }

    // 3. 写入卖盘全量档位并闭合 JSON。
    out.push_str(r#"],"asks":["#);
    for i in 0..levels {
        if i > 0 {
            out.push(',');
        }
        let price_tenths = 950_001usize.saturating_add(i);
        let qty_milli = 450usize.saturating_add(i.saturating_mul(9));
        let _ = write!(
            out,
            r#"["{}.{}","{}.{:03}"]"#,
            price_tenths / 10,
            price_tenths % 10,
            qty_milli / 1_000,
            qty_milli % 1_000
        );
    }
    out.push_str(r#"]}"#);
    out
}

/// 基准组：压测 4 种 `fstream` WS 公开流报文与 REST 深度快照解析延迟。
fn bench_binance_parsers(c: &mut Criterion) {
    // 1. 准备五类真实结构报文样本（零 unwrap/expect）。
    let depth_delta_20 = build_depth_delta_sample(20);
    let book_ticker = br#"{"stream":"btcusdt@bookTicker","data":{"e":"bookTicker","u":494269132900,"E":1796376254400,"T":1796376254398,"s":"BTCUSDT","b":"95123.40","B":"12.450","a":"95123.50","A":"8.320"}}"#;
    let agg_trade = br#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1796376254410,"a":593301412,"s":"BTCUSDT","p":"95123.50","q":"0.125","f":1001,"l":1004,"T":1796376254408,"m":false}}"#;
    let mark_price = br#"{"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","E":1796376254500,"s":"BTCUSDT","p":"95120.12345678","i":"95119.50000000","P":"95121.00000000","r":"0.00010000","T":1796380800000}}"#;
    let depth_snapshot_100 = build_depth_snapshot_sample(100);

    let Ok(symbol) = Symbol::new("BTCUSDT") else {
        return;
    };

    // 2. 分别测量 4 种 WS 流与 100 档 REST 深度快照的纯函数解析延迟。
    let mut group = c.benchmark_group("exchange_binance_parser");

    group.bench_function("fstream_depth_delta_20_levels", |b| {
        b.iter(|| {
            black_box(parse_fstream_bytes(
                black_box(depth_delta_20.as_bytes()),
                RECV_TS,
                PARSE_DONE_TS,
            ))
        });
    });

    group.bench_function("fstream_book_ticker", |b| {
        b.iter(|| {
            black_box(parse_fstream_bytes(
                black_box(book_ticker),
                RECV_TS,
                PARSE_DONE_TS,
            ))
        });
    });

    group.bench_function("fstream_agg_trade", |b| {
        b.iter(|| {
            black_box(parse_fstream_bytes(
                black_box(agg_trade),
                RECV_TS,
                PARSE_DONE_TS,
            ))
        });
    });

    group.bench_function("fstream_mark_price", |b| {
        b.iter(|| {
            black_box(parse_fstream_bytes(
                black_box(mark_price),
                RECV_TS,
                PARSE_DONE_TS,
            ))
        });
    });

    group.bench_function("rest_depth_snapshot_100_levels", |b| {
        b.iter(|| {
            black_box(parse_depth_snapshot(
                black_box(&symbol),
                black_box(&depth_snapshot_100),
                RECV_TS,
                PARSE_DONE_TS,
            ))
        });
    });

    group.finish();
}

criterion_group!(benches, bench_binance_parsers);
criterion_main!(benches);
