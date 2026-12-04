//! WAL 异步录制器与 100% 确定性离线回放集成测试（覆盖磁盘落盘、追加续写、损坏检测与双次回放哈希一致）。

#[cfg(test)]
mod wal_replay_tests {
    use std::fs::{self, OpenOptions};
    use std::io::{Read, Seek, SeekFrom, Write};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use proptest::prelude::*;
    use rust_decimal::Decimal;

    use bquant_core::{
        AggTradeEvent, BookLevel, BookTickerEvent, DepthDeltaEvent, DepthSnapshotEvent,
        FeedStatusEvent, FeedStatusKind, LatencyTrace, MarkPriceEvent, MarketEvent, Price,
        Quantity, Side, Symbol, TimestampNs,
    };
    use bquant_market_data::{
        ApplyOutcome, AsyncWalWriter, BookState, MarketDataError, OrderBook, OrderBookConfig,
        ResyncReason, WAL_FRAME_HEADER_LEN, WAL_HEADER_LEN, WalReader, WalWriterConfig,
        encode_file_header, encode_frame, replay_orderbook, replay_orderbook_from_reader,
    };

    /// 生成测试专用独立临时 WAL 路径（基于进程号与原子递增编号，测试结束后自动清理）。
    struct TempWalFile {
        path: PathBuf,
    }

    impl TempWalFile {
        fn new(name: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(1);
            let id = COUNTER.fetch_add(1, Ordering::Relaxed);
            let mut path = std::env::temp_dir();
            path.push(format!(
                "bquant_wal_test_{}_{}_{}.wal",
                std::process::id(),
                name,
                id
            ));
            let _ = fs::remove_file(&path);
            Self { path }
        }
    }

    impl Drop for TempWalFile {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.path);
        }
    }

    fn btc() -> Symbol {
        Symbol::new("BTCUSDT").unwrap()
    }

    fn eth() -> Symbol {
        Symbol::new("ETHUSDT").unwrap()
    }

    fn price(ticks: i64) -> Price {
        Price::new(Decimal::new(ticks, 1)).unwrap()
    }

    fn level(price_ticks: i64, qty_milli: i64) -> BookLevel {
        BookLevel {
            price: price(price_ticks),
            qty: Decimal::new(qty_milli, 3),
        }
    }

    fn trace(seq: i64) -> LatencyTrace {
        LatencyTrace {
            exchange_ts: TimestampNs(1_700_000_000_000_000_000 + seq * 1_000_000),
            recv_ts: TimestampNs(1_700_000_000_000_250_000 + seq * 1_000_000),
            parse_done_ts: Some(TimestampNs(1_700_000_000_000_270_000 + seq * 1_000_000)),
            ..LatencyTrace::default()
        }
    }

    fn sample_session_events() -> Vec<MarketEvent> {
        vec![
            // 快照前先到达一条实时增量（测试回放器与盘口缓冲桥接一致性）。
            MarketEvent::DepthDelta(DepthDeltaEvent {
                symbol: btc(),
                first_update_id: 98,
                final_update_id: 102,
                prev_final_update_id: 97,
                bids: vec![level(950_000, 1_800)],
                asks: vec![level(950_010, 900)],
                trace: trace(1),
            }),
            // 混入其他交易对事件，验证回放器过滤且不报错。
            MarketEvent::BookTicker(BookTickerEvent {
                symbol: eth(),
                update_id: 500,
                bid_price: price(32_000),
                bid_qty: Quantity::new(Decimal::new(10, 0)).unwrap(),
                ask_price: price(32_001),
                ask_qty: Quantity::new(Decimal::new(12, 0)).unwrap(),
                trace: trace(2),
            }),
            // 全量快照到达，应自动桥接并应用上述缓冲增量。
            MarketEvent::DepthSnapshot(DepthSnapshotEvent {
                symbol: btc(),
                last_update_id: 100,
                bids: vec![level(950_000, 1_000), level(949_990, 2_500)],
                asks: vec![level(950_010, 1_200), level(950_020, 3_000)],
                trace: trace(3),
            }),
            // 非深度事件（成交与标记价）穿插其中。
            MarketEvent::AggTrade(AggTradeEvent {
                symbol: btc(),
                agg_trade_id: 77_001,
                price: price(950_010),
                qty: Quantity::new(Decimal::new(500, 3)).unwrap(),
                taker_side: Side::Buy,
                trace: trace(4),
            }),
            MarketEvent::MarkPrice(MarkPriceEvent {
                symbol: btc(),
                mark_price: price(950_005),
                index_price: price(950_004),
                funding_rate: Decimal::new(1, 4),
                next_funding_time: TimestampNs(1_700_008_000_000_000_000),
                trace: trace(5),
            }),
            // 连续增量更新：撤掉卖一档位并抬高买一。
            MarketEvent::DepthDelta(DepthDeltaEvent {
                symbol: btc(),
                first_update_id: 103,
                final_update_id: 106,
                prev_final_update_id: 102,
                bids: vec![level(950_005, 600)],
                asks: vec![level(950_010, 0)],
                trace: trace(6),
            }),
        ]
    }

    #[tokio::test]
    async fn async_wal_writer_writes_reopens_appends_and_replays_deterministically() {
        // 1. 首次打开 WAL 文件写入前半批事件并优雅关闭。
        let tmp = TempWalFile::new("append_replay");
        let events = sample_session_events();
        let split = 3;

        let writer1 = AsyncWalWriter::open_with_config(
            &tmp.path,
            WalWriterConfig {
                channel_capacity: 64,
                flush_batch_size: 2,
                flush_interval: Duration::from_millis(20),
                write_buffer_bytes: 4096,
                sync_on_flush: false,
            },
        )
        .await
        .unwrap();

        for ev in &events[..split] {
            writer1.append(ev.clone()).await.unwrap();
        }
        let stats1 = writer1.close().await.unwrap();
        assert_eq!(stats1.written_records, split as u64);
        assert_eq!(stats1.dropped_records, 0);
        assert_eq!(stats1.last_seq, split as u64);
        assert!(stats1.written_bytes > WAL_HEADER_LEN as u64);

        // 2. 以只追加方式重新打开已有 WAL 文件，校验头部并续写剩余事件（seq 从 4 开始严格递增）。
        let writer2 = AsyncWalWriter::open(&tmp.path).await.unwrap();
        for ev in &events[split..] {
            writer2.try_append(ev.clone()).unwrap();
        }
        let stats2 = writer2.close().await.unwrap();
        assert_eq!(stats2.written_records, (events.len() - split) as u64);
        assert_eq!(stats2.last_seq, events.len() as u64);

        // 3. 使用 WalReader 逐帧读取验证全部事件无损且序列号严格为 1..=N。
        let reader = WalReader::open(&tmp.path).unwrap();
        let frames: Vec<_> = reader.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(frames.len(), events.len());
        for (idx, frame) in frames.iter().enumerate() {
            assert_eq!(frame.seq, (idx as u64) + 1);
            assert_eq!(&frame.event, &events[idx]);
        }

        // 4. 两次独立离线回放必须产生 100% 一致的盘口摘要与 SHA-256 哈希。
        let summary_a = replay_orderbook(&tmp.path, &btc()).unwrap();
        let summary_b = replay_orderbook(&tmp.path, &btc()).unwrap();
        assert_eq!(summary_a, summary_b);
        assert_eq!(summary_a.total_frames, events.len() as u64);
        assert_eq!(summary_a.skipped_other_symbol_events, 1);
        assert_eq!(summary_a.snapshot_events, 1);
        assert_eq!(summary_a.delta_events, 2);
        assert_eq!(summary_a.non_depth_events, 2);
        assert_eq!(summary_a.buffered_deltas, 1);
        assert_eq!(summary_a.applied_updates, 2);
        assert_eq!(summary_a.final_state, BookState::Synced);
        assert_eq!(summary_a.final_last_update_id, Some(106));
        assert_eq!(summary_a.final_best_bid, Some(level(950_005, 600)));
        assert_eq!(summary_a.final_best_ask, Some(level(950_020, 3_000)));
        assert_eq!(summary_a.final_book_hash_hex.len(), 64);
    }

    #[tokio::test]
    async fn async_wal_writer_rejects_corrupt_existing_file_and_tracks_try_append_drops() {
        // 1. 构造坏魔数文件，验证重新打开追加时立即拒绝。
        let bad_tmp = TempWalFile::new("bad_magic");
        fs::write(&bad_tmp.path, b"BAD!1234").unwrap();
        let open_err = AsyncWalWriter::open(&bad_tmp.path).await.unwrap_err();
        assert!(matches!(open_err, MarketDataError::WalInvalidMagic { .. }));

        // 2. 验证极小有界队列下 `try_append` 在满队时不阻塞、返回 `WalChannelFull` 并累加 `dropped_records`。
        let drop_tmp = TempWalFile::new("bounded_drop");
        let writer = AsyncWalWriter::open_with_config(
            &drop_tmp.path,
            WalWriterConfig {
                channel_capacity: 1,
                flush_batch_size: 16,
                flush_interval: Duration::from_secs(60),
                write_buffer_bytes: 4096,
                sync_on_flush: false,
            },
        )
        .await
        .unwrap();

        let ev = sample_session_events().into_iter().next().unwrap();
        let mut dropped_local = 0u64;
        let mut accepted_local = 0u64;
        for _ in 0..200 {
            match writer.try_append(ev.clone()) {
                Ok(()) => accepted_local += 1,
                Err(MarketDataError::WalChannelFull) => dropped_local += 1,
                Err(other) => assert_eq!(format!("{other}"), ""),
            }
        }
        let stats = writer.close().await.unwrap();
        assert_eq!(stats.written_records, accepted_local);
        assert_eq!(stats.dropped_records, dropped_local);
        assert!(stats.written_records >= 1);
    }

    #[tokio::test]
    async fn wal_reader_distinguishes_clean_eof_truncation_crc_tamper_and_non_monotonic_seq() {
        // 1. 正常录制两条事件。
        let tmp = TempWalFile::new("corrupt_cases");
        let events = sample_session_events();
        let writer = AsyncWalWriter::open(&tmp.path).await.unwrap();
        writer.append(events[0].clone()).await.unwrap();
        writer.append(events[1].clone()).await.unwrap();
        let _ = writer.close().await.unwrap();

        let mut original_bytes = Vec::new();
        fs::File::open(&tmp.path)
            .unwrap()
            .read_to_end(&mut original_bytes)
            .unwrap();

        // 2. 尾部载荷截断必须返回 `WalTruncatedFrame`，而不是静默 EOF。
        let truncated_payload = &original_bytes[..original_bytes.len() - 3];
        let mut reader_trunc = WalReader::new(truncated_payload).unwrap();
        assert!(reader_trunc.next_frame().unwrap().is_some());
        assert!(matches!(
            reader_trunc.next_frame(),
            Err(MarketDataError::WalTruncatedFrame { .. })
        ));

        // 3. 帧头半截截断（仅多出 5 字节）必须返回 `WalTruncatedFrame`。
        let mut half_header = original_bytes.clone();
        half_header.extend_from_slice(&[1, 2, 3, 4, 5]);
        let mut reader_half = WalReader::new(half_header.as_slice()).unwrap();
        assert!(reader_half.next_frame().unwrap().is_some());
        assert!(reader_half.next_frame().unwrap().is_some());
        assert!(matches!(
            reader_half.next_frame(),
            Err(MarketDataError::WalTruncatedFrame { .. })
        ));

        // 4. 修改磁盘文件载荷中的单个字节必须触发 `WalCrcMismatch`。
        {
            let mut file = OpenOptions::new().write(true).open(&tmp.path).unwrap();
            let target_offset = (WAL_HEADER_LEN + WAL_FRAME_HEADER_LEN + 2) as u64;
            file.seek(SeekFrom::Start(target_offset)).unwrap();
            file.write_all(&[original_bytes[target_offset as usize] ^ 0xFF])
                .unwrap();
        }
        let replay_err = replay_orderbook(&tmp.path, &btc()).unwrap_err();
        assert!(matches!(
            replay_err,
            MarketDataError::WalCrcMismatch { seq: 1, .. }
        ));

        // 5. 非单调序列号（seq=2 后再出现 seq=2）必须触发 `WalNonMonotonicSeq`。
        let mut bad_seq_stream = Vec::new();
        bad_seq_stream.extend_from_slice(&encode_file_header());
        encode_frame(2, &events[0], &mut bad_seq_stream).unwrap();
        encode_frame(2, &events[1], &mut bad_seq_stream).unwrap();
        let mut reader_seq = WalReader::new(bad_seq_stream.as_slice()).unwrap();
        assert_eq!(reader_seq.next_frame().unwrap().unwrap().seq, 2);
        assert!(matches!(
            reader_seq.next_frame(),
            Err(MarketDataError::WalNonMonotonicSeq {
                expected_min: 3,
                actual: 2
            })
        ));
    }

    #[tokio::test]
    async fn feed_status_disconnect_in_wal_matches_live_book_and_dual_replay() {
        // 1. 精确构造 P1-1 回归事件序列：
        //    Synced(u=100) -> FeedStatus(Disconnected) -> FeedStatus(Connected)
        //    -> delta1(U=200, u=205, pu=199) -> delta2(U=206, u=210, pu=205)
        //    -> DepthSnapshot(lastUpdateId=203)。
        let snap1 = MarketEvent::DepthSnapshot(DepthSnapshotEvent {
            symbol: btc(),
            last_update_id: 100,
            bids: vec![level(950_000, 1_000), level(949_990, 2_000)],
            asks: vec![level(950_010, 1_500), level(950_020, 2_500)],
            trace: trace(1),
        });
        let disconnected = MarketEvent::FeedStatus(FeedStatusEvent {
            symbol: btc(),
            status: FeedStatusKind::Disconnected,
            reason: "ws peer closed".to_owned(),
            trace: trace(2),
        });
        let connected = MarketEvent::FeedStatus(FeedStatusEvent {
            symbol: btc(),
            status: FeedStatusKind::Connected,
            reason: "attempt=2".to_owned(),
            trace: trace(3),
        });
        let delta1 = MarketEvent::DepthDelta(DepthDeltaEvent {
            symbol: btc(),
            first_update_id: 200,
            final_update_id: 205,
            prev_final_update_id: 199,
            bids: vec![level(950_005, 1_200)],
            asks: vec![level(950_010, 800)],
            trace: trace(4),
        });
        let delta2 = MarketEvent::DepthDelta(DepthDeltaEvent {
            symbol: btc(),
            first_update_id: 206,
            final_update_id: 210,
            prev_final_update_id: 205,
            bids: vec![level(950_006, 700)],
            asks: vec![level(950_010, 0)],
            trace: trace(5),
        });
        let snap2 = MarketEvent::DepthSnapshot(DepthSnapshotEvent {
            symbol: btc(),
            last_update_id: 203,
            bids: vec![level(950_000, 900)],
            asks: vec![level(950_010, 1_000), level(950_020, 3_000)],
            trace: trace(6),
        });

        let events = [snap1, disconnected, connected, delta1, delta2, snap2];

        // 2. 实时侧逐条过 `OrderBook::apply_market_event` 并同时写入 WAL，核对断连后到快照前始终处于 `Dirty`。
        let tmp = TempWalFile::new("feed_status_regression");
        let writer = AsyncWalWriter::open(&tmp.path).await.unwrap();
        let mut live_book = OrderBook::new(btc());

        for (idx, event) in events.iter().enumerate() {
            writer.append(event.clone()).await.unwrap();
            let outcome = live_book.apply_market_event(event).unwrap();
            match idx {
                0 => {
                    assert_eq!(outcome, ApplyOutcome::Applied);
                    assert!(live_book.is_synced());
                    assert_eq!(live_book.last_update_id(), Some(100));
                }
                1 => {
                    assert_eq!(
                        outcome,
                        ApplyOutcome::ResyncRequired {
                            reason: ResyncReason::StreamDisconnected {
                                detail: "ws peer closed".to_owned(),
                            },
                        }
                    );
                    assert!(!live_book.is_synced());
                    assert!(matches!(
                        live_book.state(),
                        BookState::Dirty {
                            reason: ResyncReason::StreamDisconnected { .. }
                        }
                    ));
                }
                2 => {
                    assert_eq!(outcome, ApplyOutcome::IgnoredNonDepth);
                    assert!(!live_book.is_synced());
                }
                3 => {
                    assert_eq!(outcome, ApplyOutcome::Buffered { buffered_len: 1 });
                    assert!(!live_book.is_synced());
                }
                4 => {
                    assert_eq!(outcome, ApplyOutcome::Buffered { buffered_len: 2 });
                    assert!(!live_book.is_synced());
                }
                5 => {
                    assert_eq!(outcome, ApplyOutcome::Applied);
                    assert!(live_book.is_synced());
                    assert_eq!(live_book.last_update_id(), Some(210));
                }
                _ => {}
            }
        }
        let stats = writer.close().await.unwrap();
        assert_eq!(stats.written_records, events.len() as u64);
        assert_eq!(stats.dropped_records, 0);

        // 3. 执行两次独立离线回放，断言最终状态 `Synced(u=210)` 及三方哈希 100% 一致。
        let replay_1 = replay_orderbook(&tmp.path, &btc()).unwrap();
        let replay_2 = replay_orderbook(&tmp.path, &btc()).unwrap();

        assert_eq!(replay_1, replay_2);
        assert_eq!(replay_1.feed_status_events, 2);
        assert_eq!(replay_1.snapshot_events, 2);
        assert_eq!(replay_1.delta_events, 2);
        assert_eq!(replay_1.buffered_deltas, 2);
        assert_eq!(replay_1.resync_required_count, 1);
        assert_eq!(replay_1.final_state, BookState::Synced);
        assert_eq!(replay_1.final_last_update_id, Some(210));
        assert_eq!(replay_1.final_best_bid, Some(level(950_006, 700)));
        assert_eq!(replay_1.final_best_ask, Some(level(950_020, 3_000)));
        assert_eq!(replay_1.final_book_hash, live_book.state_hash());
        assert_eq!(replay_1.final_book_hash_hex, live_book.state_hash_hex());
    }

    #[tokio::test]
    async fn crossed_book_wal_replay_matches_live_dirty_and_recovered_hashes() {
        // 1. 构造先触发交叉盘口、再经干净快照恢复的两阶段 WAL，验证实时与离线哈希一致。
        let tmp = TempWalFile::new("crossed_book_replay");
        let snap1 = MarketEvent::DepthSnapshot(DepthSnapshotEvent {
            symbol: btc(),
            last_update_id: 100,
            bids: vec![level(950_000, 1_000)],
            asks: vec![level(950_010, 1_000)],
            trace: trace(1),
        });
        let crossing_delta = MarketEvent::DepthDelta(DepthDeltaEvent {
            symbol: btc(),
            first_update_id: 101,
            final_update_id: 102,
            prev_final_update_id: 100,
            bids: vec![level(950_015, 500)],
            asks: vec![],
            trace: trace(2),
        });

        let mut live_book = OrderBook::new(btc());
        let writer1 = AsyncWalWriter::open(&tmp.path).await.unwrap();
        for ev in [&snap1, &crossing_delta] {
            writer1.append(ev.clone()).await.unwrap();
            let _ = live_book.apply_market_event(ev).unwrap();
        }
        let _ = writer1.close().await.unwrap();
        assert_eq!(
            live_book.state(),
            &BookState::Dirty {
                reason: ResyncReason::CrossedBook {
                    best_bid: price(950_015),
                    best_ask: price(950_010),
                },
            }
        );

        let dirty_replay = replay_orderbook(&tmp.path, &btc()).unwrap();
        assert_eq!(dirty_replay.final_state, *live_book.state());
        assert_eq!(dirty_replay.final_book_hash, live_book.state_hash());

        // 2. 追加干净快照恢复 `Synced`，确认追加续写与恢复回放哈希仍 100% 一致。
        let clean_snap = MarketEvent::DepthSnapshot(DepthSnapshotEvent {
            symbol: btc(),
            last_update_id: 200,
            bids: vec![level(950_000, 1_500)],
            asks: vec![level(950_020, 1_500)],
            trace: trace(3),
        });
        let writer2 = AsyncWalWriter::open(&tmp.path).await.unwrap();
        writer2.append(clean_snap.clone()).await.unwrap();
        let _ = writer2.close().await.unwrap();
        assert_eq!(
            live_book.apply_market_event(&clean_snap).unwrap(),
            ApplyOutcome::Applied
        );

        let recovered_replay = replay_orderbook(&tmp.path, &btc()).unwrap();
        assert_eq!(recovered_replay.final_state, BookState::Synced);
        assert_eq!(recovered_replay.final_last_update_id, Some(200));
        assert_eq!(recovered_replay.final_book_hash, live_book.state_hash());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn proptest_two_offline_replays_produce_identical_book_hash(
            init_bids in prop::collection::vec((1_000i64..=50_000i64, 1i64..=10_000i64), 1..10),
            init_asks in prop::collection::vec((50_001i64..=100_000i64, 1i64..=10_000i64), 1..10),
            delta_steps in prop::collection::vec(
                (
                    1u64..=4u64,
                    prop::collection::vec((1_000i64..=50_000i64, 0i64..=10_000i64), 0..6),
                    prop::collection::vec((50_001i64..=100_000i64, 0i64..=10_000i64), 0..6),
                ),
                1..25
            ),
        ) {
            // 1. 构造完整二进制 WAL 字节流（包含快照与多步连续增量）。
            let mut wal_bytes = Vec::new();
            wal_bytes.extend_from_slice(&encode_file_header());

            let mut seq = 1u64;
            let mut last_u = 1_000u64;
            let snap = MarketEvent::DepthSnapshot(DepthSnapshotEvent {
                symbol: btc(),
                last_update_id: last_u,
                bids: init_bids.iter().map(|&(p, q)| level(p, q)).collect(),
                asks: init_asks.iter().map(|&(p, q)| level(p, q)).collect(),
                trace: trace(seq as i64),
            });
            encode_frame(seq, &snap, &mut wal_bytes).unwrap();
            seq += 1;

            for (span, bids, asks) in delta_steps {
                let first_u = last_u + 1;
                let final_u = first_u + span;
                let delta = MarketEvent::DepthDelta(DepthDeltaEvent {
                    symbol: btc(),
                    first_update_id: first_u,
                    final_update_id: final_u,
                    prev_final_update_id: last_u,
                    bids: bids.iter().map(|&(p, q)| level(p, q)).collect(),
                    asks: asks.iter().map(|&(p, q)| level(p, q)).collect(),
                    trace: trace(seq as i64),
                });
                encode_frame(seq, &delta, &mut wal_bytes).unwrap();
                seq += 1;
                last_u = final_u;
            }

            // 2. 对同一份 WAL 字节流执行两次完全独立的离线回放，断言最终盘口哈希 100% 一致。
            let first = replay_orderbook_from_reader(
                wal_bytes.as_slice(),
                &btc(),
                OrderBookConfig::default(),
            )
            .unwrap();
            let second = replay_orderbook_from_reader(
                wal_bytes.as_slice(),
                &btc(),
                OrderBookConfig::default(),
            )
            .unwrap();

            prop_assert_eq!(&first, &second);
            prop_assert_eq!(first.final_state, BookState::Synced);
            prop_assert_eq!(first.final_last_update_id, Some(last_u));
            prop_assert_eq!(first.final_book_hash, second.final_book_hash);
            prop_assert_eq!(first.final_book_hash_hex, second.final_book_hash_hex);
        }
    }
}
