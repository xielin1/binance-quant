//! `bquant-market-data` Criterion 微基准测试（零 `unwrap` / `expect` / `panic` / `f64` 价量）。

use criterion::{Criterion, black_box, criterion_group, criterion_main};
use rust_decimal::Decimal;

use bquant_core::{
    BookLevel, CoreError, DepthDeltaEvent, DepthSnapshotEvent, LatencyTrace, MarketEvent, Price,
    Symbol, TimestampNs,
};
use bquant_market_data::{OrderBook, decode_frame, encode_frame};

/// 基准夹具构造集合。
struct BenchFixtures {
    symbol: Symbol,
    snapshot_500: DepthSnapshotEvent,
    snapshot_100: DepthSnapshotEvent,
    delta_20_template: DepthDeltaEvent,
}

/// 构造定点档位列表（买盘递减或卖盘递增）。
fn build_side_levels(
    start_ticks: i64,
    step_ticks: i64,
    count: usize,
) -> Result<Vec<BookLevel>, CoreError> {
    // 1. 预分配固定长度档位向量并按跳动步长构造定点价格与挂单量。
    let mut levels = Vec::with_capacity(count);
    for idx in 0..count {
        let offset = i64::try_from(idx).unwrap_or(0);
        let ticks = start_ticks + step_ticks * offset;
        let price = Price::new(Decimal::new(ticks, 1))?;
        let qty = Decimal::new(1_000 + offset * 17, 3);
        levels.push(BookLevel { price, qty });
    }
    Ok(levels)
}

/// 构造全部基准测试共用夹具（返回 `Result`，严禁 panic）。
fn build_fixtures() -> Result<BenchFixtures, CoreError> {
    // 1. 构造交易对与通用延迟打点。
    let symbol = Symbol::new("BTCUSDT")?;
    let trace = LatencyTrace {
        exchange_ts: TimestampNs(1_700_000_000_000_000_000),
        recv_ts: TimestampNs(1_700_000_000_000_120_000),
        parse_done_ts: Some(TimestampNs(1_700_000_000_000_135_000)),
        ..LatencyTrace::default()
    };

    // 2. 构造 500 档（双边共 1000 档）与 100 档（双边共 200 档）全量快照。
    let snapshot_500 = DepthSnapshotEvent {
        symbol: symbol.clone(),
        last_update_id: 1_000_000,
        bids: build_side_levels(950_000, -1, 500)?,
        asks: build_side_levels(950_001, 1, 500)?,
        trace,
    };
    let snapshot_100 = DepthSnapshotEvent {
        symbol: symbol.clone(),
        last_update_id: 1_000_000,
        bids: build_side_levels(950_000, -1, 100)?,
        asks: build_side_levels(950_001, 1, 100)?,
        trace,
    };

    // 3. 构造单边各 10 档（合计 20 档）典型 `@depth@100ms` 增量模板。
    let mut delta_bids = build_side_levels(950_000, -2, 10)?;
    if let Some(last) = delta_bids.last_mut() {
        last.qty = Decimal::ZERO;
    }
    let mut delta_asks = build_side_levels(950_001, 2, 10)?;
    if let Some(last) = delta_asks.last_mut() {
        last.qty = Decimal::ZERO;
    }

    let delta_20_template = DepthDeltaEvent {
        symbol: symbol.clone(),
        first_update_id: 1_000_001,
        final_update_id: 1_000_001,
        prev_final_update_id: 1_000_000,
        bids: delta_bids,
        asks: delta_asks,
        trace,
    };

    Ok(BenchFixtures {
        symbol,
        snapshot_500,
        snapshot_100,
        delta_20_template,
    })
}

/// 压测本地 L2 Orderbook 快照加载、增量更新与确定性 SHA-256 哈希计算延迟。
fn bench_orderbook(c: &mut Criterion) {
    // 1. 准备夹具；若初始化失败则安全返回不触发 panic。
    let Ok(fixtures) = build_fixtures() else {
        return;
    };

    // 2. 基准一：应用 500+500 档全量快照。
    c.bench_function("orderbook_apply_snapshot_500x2", |b| {
        let mut book = OrderBook::new(fixtures.symbol.clone());
        b.iter(|| {
            let outcome = book.apply_snapshot(black_box(&fixtures.snapshot_500));
            let _ = black_box(outcome);
        });
    });

    // 3. 基准二：稳态同步盘口持续应用 20 档 `@depth@100ms` 增量（包含更新与删档）。
    c.bench_function("orderbook_apply_delta_20_levels", |b| {
        let mut book = OrderBook::new(fixtures.symbol.clone());
        if book.apply_snapshot(&fixtures.snapshot_500).is_err() {
            return;
        }
        let mut delta = fixtures.delta_20_template.clone();
        let mut prev_u = fixtures.snapshot_500.last_update_id;
        b.iter(|| {
            let next_u = prev_u.wrapping_add(1);
            delta.prev_final_update_id = prev_u;
            delta.first_update_id = next_u;
            delta.final_update_id = next_u;
            prev_u = next_u;
            let outcome = book.apply_delta(black_box(&delta));
            let _ = black_box(outcome);
        });
    });

    // 4. 基准三：对 100+100 档同步盘口计算确定性 SHA-256 状态哈希。
    c.bench_function("orderbook_state_hash_100x2", |b| {
        let mut book = OrderBook::new(fixtures.symbol.clone());
        if book.apply_snapshot(&fixtures.snapshot_100).is_err() {
            return;
        }
        b.iter(|| {
            let digest = book.state_hash();
            black_box(digest);
        });
    });
}

/// 压测二进制 WAL 帧编码（含 CRC32）与解码（含 CRC32 校验）延迟。
fn bench_wal_codec(c: &mut Criterion) {
    // 1. 准备 20 档增量事件与预编码帧字节。
    let Ok(fixtures) = build_fixtures() else {
        return;
    };
    let event = MarketEvent::DepthDelta(fixtures.delta_20_template);

    let mut encoded = Vec::with_capacity(2048);
    if encode_frame(1, &event, &mut encoded).is_err() {
        return;
    }

    // 2. 基准四：复用缓冲区的 WAL 帧编码 + CRC32。
    c.bench_function("wal_encode_frame_delta_20", |b| {
        let mut scratch = Vec::with_capacity(2048);
        let mut seq = 1u64;
        b.iter(|| {
            scratch.clear();
            let written = encode_frame(seq, black_box(&event), &mut scratch);
            seq = seq.wrapping_add(1);
            let _ = black_box(written);
        });
    });

    // 3. 基准五：WAL 帧解码 + CRC32 校验。
    c.bench_function("wal_decode_frame_delta_20", |b| {
        b.iter(|| {
            let decoded = decode_frame(black_box(&encoded));
            let _ = black_box(decoded);
        });
    });
}

criterion_group!(benches, bench_orderbook, bench_wal_codec);
criterion_main!(benches);
