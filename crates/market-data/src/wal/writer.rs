//! 异步只追加二进制 WAL 录制器（热路径与磁盘冷 I/O 彻底解耦，无锁统计，有界通道）。

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::{TryRecvError, TrySendError};
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

use bquant_core::MarketEvent;

use crate::error::MarketDataError;
use crate::wal::codec::{WAL_HEADER_LEN, encode_file_header, encode_frame};
use crate::wal::replayer::WalReader;

/// 默认热路径有界队列容量。
pub const DEFAULT_WAL_CHANNEL_CAPACITY: usize = 8192;

/// 默认批量刷盘帧数阈值。
pub const DEFAULT_WAL_FLUSH_BATCH_SIZE: usize = 256;

/// 默认后台定时刷盘周期（毫秒）。
pub const DEFAULT_WAL_FLUSH_INTERVAL_MS: u64 = 100;

/// 默认文件写缓冲区大小（64 KiB）。
pub const DEFAULT_WAL_WRITE_BUFFER_BYTES: usize = 64 * 1024;

/// 异步 WAL 录制器配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalWriterConfig {
    /// 热路径到冷 I/O 后台任务的有界通道容量（严禁无界增长）。
    pub channel_capacity: usize,
    /// 累计写入多少帧后触发一次批量 flush。
    pub flush_batch_size: usize,
    /// 定时刷盘间隔（即使流量低于批大小也能按时落盘）。
    pub flush_interval: Duration,
    /// 后台 `BufWriter` 缓冲字节数。
    pub write_buffer_bytes: usize,
    /// 每次定时/批量 flush 后是否立即调用 `sync_data`（默认关闭，`close` 时强制落盘）。
    pub sync_on_flush: bool,
}

impl Default for WalWriterConfig {
    fn default() -> Self {
        Self {
            channel_capacity: DEFAULT_WAL_CHANNEL_CAPACITY,
            flush_batch_size: DEFAULT_WAL_FLUSH_BATCH_SIZE,
            flush_interval: Duration::from_millis(DEFAULT_WAL_FLUSH_INTERVAL_MS),
            write_buffer_bytes: DEFAULT_WAL_WRITE_BUFFER_BYTES,
            sync_on_flush: false,
        }
    }
}

impl WalWriterConfig {
    /// 严格校验 WAL 写入器配置参数。
    pub fn validate(&self) -> Result<(), MarketDataError> {
        // 1. 校验队列容量、刷盘批大小、定时周期与写缓冲下限。
        if self.channel_capacity == 0 {
            return Err(MarketDataError::InvalidConfig {
                field: "channel_capacity",
                detail: "有界通道容量必须大于 0".to_owned(),
            });
        }
        if self.flush_batch_size == 0 {
            return Err(MarketDataError::InvalidConfig {
                field: "flush_batch_size",
                detail: "批量刷盘阈值必须大于 0".to_owned(),
            });
        }
        if self.flush_interval.is_zero() {
            return Err(MarketDataError::InvalidConfig {
                field: "flush_interval",
                detail: "定时刷盘间隔必须大于 0".to_owned(),
            });
        }
        if self.write_buffer_bytes < 1024 {
            return Err(MarketDataError::InvalidConfig {
                field: "write_buffer_bytes",
                detail: "写缓冲区大小不能小于 1024 字节".to_owned(),
            });
        }
        Ok(())
    }
}

/// WAL 写入运行统计快照。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct WalWriteStats {
    /// 后台任务已成功写入的记录总条数。
    pub written_records: u64,
    /// 本次会话累计写入文件的总字节数（新文件包含 8 字节文件头）。
    pub written_bytes: u64,
    /// 热路径 `try_append` 因有界队列已满被拒收的记录数。
    pub dropped_records: u64,
    /// 当前最后成功写入文件的帧序列号。
    pub last_seq: u64,
}

/// 热路径与后台冷 I/O 任务共享的无锁原子统计器。
#[derive(Debug, Default)]
struct WalSharedStats {
    written_records: AtomicU64,
    written_bytes: AtomicU64,
    dropped_records: AtomicU64,
    last_seq: AtomicU64,
}

impl WalSharedStats {
    /// 读取一致性统计快照。
    fn snapshot(&self) -> WalWriteStats {
        WalWriteStats {
            written_records: self.written_records.load(Ordering::Acquire),
            written_bytes: self.written_bytes.load(Ordering::Acquire),
            dropped_records: self.dropped_records.load(Ordering::Acquire),
            last_seq: self.last_seq.load(Ordering::Acquire),
        }
    }
}

/// 异步只追加二进制 WAL 录制器（热路径无同步磁盘 I/O 与全局互斥锁）。
#[derive(Debug)]
pub struct AsyncWalWriter {
    /// WAL 文件路径。
    path: PathBuf,
    /// 热路径发送端（有界通道）。
    sender: mpsc::Sender<MarketEvent>,
    /// 共享无锁统计器。
    stats: Arc<WalSharedStats>,
    /// 后台冷 I/O 落盘任务句柄。
    worker: JoinHandle<Result<(), MarketDataError>>,
}

impl AsyncWalWriter {
    /// 使用默认配置打开或创建 WAL 文件并启动后台落盘任务。
    pub async fn open(path: impl AsRef<Path>) -> Result<Self, MarketDataError> {
        Self::open_with_config(path, WalWriterConfig::default()).await
    }

    /// 使用自定义配置打开或创建 WAL 文件：新文件写入头部，已有文件严格校验头部与既有帧后继续递增 `seq` 追加。
    pub async fn open_with_config(
        path: impl AsRef<Path>,
        config: WalWriterConfig,
    ) -> Result<Self, MarketDataError> {
        // 1. 校验写入配置并准备目标目录。
        config.validate()?;
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|source| MarketDataError::Io {
                    operation: "create_wal_dir",
                    source,
                })?;
        }

        // 2. 判断文件是否已存在且非空：已有文件先严格校验头部与全量既有帧，防止在损坏文件上继续追加。
        let existing_len = match tokio::fs::metadata(&path).await {
            Ok(meta) => Some(meta.len()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
            Err(source) => {
                return Err(MarketDataError::Io {
                    operation: "stat_wal_file",
                    source,
                });
            }
        };

        let (file, next_seq, initial_written_bytes) = match existing_len {
            Some(len) if len > 0 => {
                // 2.1 在阻塞线程池中逐帧验证已有 WAL 文件，提取末序列号确保追加后依然严格单调。
                let verify_path = path.clone();
                let existing_last_seq = tokio::task::spawn_blocking(move || {
                    let mut reader = WalReader::open(&verify_path)?;
                    while reader.next_frame()?.is_some() {}
                    Ok::<u64, MarketDataError>(reader.last_seq())
                })
                .await
                .map_err(|err| {
                    MarketDataError::WalBackgroundTaskFailed(format!(
                        "校验已有 WAL 文件任务异常: {err}"
                    ))
                })??;

                // 2.2 以严格只追加模式重新打开文件。
                let file = OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .await
                    .map_err(|source| MarketDataError::Io {
                        operation: "open_existing_wal_append",
                        source,
                    })?;
                let next_seq = existing_last_seq
                    .checked_add(1)
                    .ok_or(MarketDataError::ArithmeticOverflow("wal_next_seq"))?;
                (file, next_seq, 0u64)
            }
            _ => {
                // 2.3 新建或空文件：写入 8 字节文件头并立即同步落盘，保证头部原子就绪。
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .await
                    .map_err(|source| MarketDataError::Io {
                        operation: "create_wal_file",
                        source,
                    })?;
                let header = encode_file_header();
                file.write_all(&header)
                    .await
                    .map_err(|source| MarketDataError::Io {
                        operation: "write_wal_header",
                        source,
                    })?;
                file.sync_data()
                    .await
                    .map_err(|source| MarketDataError::Io {
                        operation: "sync_wal_header",
                        source,
                    })?;
                (file, 1u64, WAL_HEADER_LEN as u64)
            }
        };

        // 3. 初始化共享无锁统计器与有界消息通道。
        let stats = Arc::new(WalSharedStats::default());
        stats
            .written_bytes
            .store(initial_written_bytes, Ordering::Release);
        stats
            .last_seq
            .store(next_seq.saturating_sub(1), Ordering::Release);

        let (sender, receiver) = mpsc::channel(config.channel_capacity);
        let worker_stats = Arc::clone(&stats);

        // 4. 启动独立后台 Tokio 写盘任务，彻底隔离热路径与磁盘 I/O。
        let worker = tokio::spawn(run_wal_writer_loop(
            file,
            receiver,
            config,
            next_seq,
            worker_stats,
        ));

        Ok(Self {
            path,
            sender,
            stats,
            worker,
        })
    }

    /// 返回当前 WAL 文件路径。
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// 热路径非阻塞写入：若队列已满则无锁原子累加丢弃计数并返回 `WalChannelFull`，严禁阻塞事件循环或输出同步日志。
    pub fn try_append(&self, event: MarketEvent) -> Result<(), MarketDataError> {
        // 1. 尝试向有界通道投递事件，队列满时仅执行无锁原子计数并显式返回错误。
        match self.sender.try_send(event) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                self.stats.dropped_records.fetch_add(1, Ordering::Relaxed);
                Err(MarketDataError::WalChannelFull)
            }
            Err(TrySendError::Closed(_)) => Err(MarketDataError::WalChannelClosed),
        }
    }

    /// 异步写入事件（当有界队列满时挂起等待背压释放，适用于允许背压的录制场景）。
    pub async fn append(&self, event: MarketEvent) -> Result<(), MarketDataError> {
        // 1. 异步投递至后台写盘队列，若后台已退出则显式返回关闭错误。
        self.sender
            .send(event)
            .await
            .map_err(|_| MarketDataError::WalChannelClosed)
    }

    /// 返回当前实时无锁写入统计快照。
    #[must_use]
    pub fn stats(&self) -> WalWriteStats {
        self.stats.snapshot()
    }

    /// 优雅关闭 WAL 录制器：停止接收新事件，排空队列全部数据，执行 `flush` 与 `sync_data`，返回最终统计。
    pub async fn close(self) -> Result<WalWriteStats, MarketDataError> {
        // 1. 释放发送端，通知后台任务排空全部剩余队列后退出。
        drop(self.sender);

        // 2. 等待后台任务完成刷盘与 `sync_data`，透传任何写盘错误。
        let join_result = self.worker.await.map_err(|err| {
            MarketDataError::WalBackgroundTaskFailed(format!("等待 WAL 后台任务退出失败: {err}"))
        })?;
        join_result?;

        // 3. 返回排空落盘后的最终准确统计。
        Ok(self.stats.snapshot())
    }
}

/// 独立后台冷 I/O 落盘循环（复用帧编码缓冲区、按批/定时刷盘、退出前强制 `sync_data`）。
async fn run_wal_writer_loop(
    file: File,
    mut rx: mpsc::Receiver<MarketEvent>,
    config: WalWriterConfig,
    mut next_seq: u64,
    stats: Arc<WalSharedStats>,
) -> Result<(), MarketDataError> {
    // 1. 预分配带缓冲的异步文件写入器、可复用帧编码缓冲区与定时刷盘计时器。
    let mut writer = BufWriter::with_capacity(config.write_buffer_bytes, file);
    let mut frame_buf = Vec::with_capacity(4096);
    let mut pending_since_flush: usize = 0;

    let mut flush_timer = tokio::time::interval(config.flush_interval);
    flush_timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // 跳过 `interval` 创建后立即触发的首个 0ms tick。
    let _ = flush_timer.tick().await;

    // 2. 主循环：并发等待新事件到达或定时刷盘事件。
    loop {
        tokio::select! {
            maybe_event = rx.recv() => {
                let Some(first_event) = maybe_event else {
                    break;
                };

                // 2.1 写入本轮首条事件。
                write_single_event(
                    &mut writer,
                    &mut frame_buf,
                    &mut next_seq,
                    &first_event,
                    &stats,
                ).await?;
                pending_since_flush += 1;

                // 2.2 批量排空当前已就绪的队列事件，减少异步调度与系统调用开销。
                let mut channel_closed = false;
                while pending_since_flush < config.flush_batch_size {
                    match rx.try_recv() {
                        Ok(event) => {
                            write_single_event(
                                &mut writer,
                                &mut frame_buf,
                                &mut next_seq,
                                &event,
                                &stats,
                            ).await?;
                            pending_since_flush += 1;
                        }
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            channel_closed = true;
                            break;
                        }
                    }
                }

                // 2.3 达到批大小阈值时执行刷盘。
                if pending_since_flush >= config.flush_batch_size {
                    flush_writer(&mut writer, config.sync_on_flush).await?;
                    pending_since_flush = 0;
                }

                if channel_closed {
                    break;
                }
            }
            _ = flush_timer.tick() => {
                // 2.4 定时刷盘：仅在存在未刷出数据时执行 I/O。
                if pending_since_flush > 0 {
                    flush_writer(&mut writer, config.sync_on_flush).await?;
                    pending_since_flush = 0;
                }
            }
        }
    }

    // 3. 队列全部排空后强制刷出内核缓冲并调用 `sync_data` 确保落盘持久化。
    writer.flush().await.map_err(|source| MarketDataError::Io {
        operation: "final_flush_wal",
        source,
    })?;
    writer
        .get_ref()
        .sync_data()
        .await
        .map_err(|source| MarketDataError::Io {
            operation: "final_sync_wal",
            source,
        })?;

    Ok(())
}

/// 编码单条事件并写入缓冲文件流，同时更新无锁统计器。
async fn write_single_event(
    writer: &mut BufWriter<File>,
    frame_buf: &mut Vec<u8>,
    next_seq: &mut u64,
    event: &MarketEvent,
    stats: &WalSharedStats,
) -> Result<(), MarketDataError> {
    // 1. 复用帧缓冲区完成二进制序列化与 CRC32 计算。
    let seq = *next_seq;
    frame_buf.clear();
    let frame_len = encode_frame(seq, event, frame_buf)?;

    // 2. 写入 `BufWriter` 并更新统计计数器与下一帧序列号。
    writer
        .write_all(frame_buf)
        .await
        .map_err(|source| MarketDataError::Io {
            operation: "write_wal_frame",
            source,
        })?;

    *next_seq = seq
        .checked_add(1)
        .ok_or(MarketDataError::ArithmeticOverflow("wal_next_seq"))?;
    stats.written_records.fetch_add(1, Ordering::Release);
    stats
        .written_bytes
        .fetch_add(frame_len as u64, Ordering::Release);
    stats.last_seq.store(seq, Ordering::Release);

    Ok(())
}

/// 刷出 `BufWriter` 并按配置决定是否执行 `sync_data`。
async fn flush_writer(
    writer: &mut BufWriter<File>,
    sync_on_flush: bool,
) -> Result<(), MarketDataError> {
    // 1. 将用户态缓冲刷入操作系统页缓存。
    writer.flush().await.map_err(|source| MarketDataError::Io {
        operation: "flush_wal",
        source,
    })?;

    // 2. 若启用强持久化刷盘则同步落盘。
    if sync_on_flush {
        writer
            .get_ref()
            .sync_data()
            .await
            .map_err(|source| MarketDataError::Io {
                operation: "sync_wal_on_flush",
                source,
            })?;
    }
    Ok(())
}
