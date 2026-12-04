//! Binance USDT-M 本地 L2 Orderbook 实现（严格遵守 `U / u / pu` 连续性规则，零 `f64`）。

use std::collections::{BTreeMap, VecDeque};

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use bquant_core::{
    BookLevel, DepthDeltaEvent, DepthSnapshotEvent, FeedStatusKind, MarketEvent, Price, Side,
    Symbol,
};

use crate::error::MarketDataError;

/// 未同步/脏状态下增量有界缓冲区的默认最大容量。
pub const DEFAULT_PENDING_DELTA_CAPACITY: usize = 4096;

/// 十六进制小写编码查找表（用于零依赖确定性哈希渲染）。
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// 订单簿状态哈希域分隔前缀。
const ORDERBOOK_HASH_DOMAIN: &[u8] = b"bquant-orderbook-v1";

/// 本地 Orderbook 配置参数。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderBookConfig {
    /// 未同步或脏状态下允许暂存的最大增量帧数（严禁无界增长）。
    pub max_pending_deltas: usize,
}

impl Default for OrderBookConfig {
    fn default() -> Self {
        Self {
            max_pending_deltas: DEFAULT_PENDING_DELTA_CAPACITY,
        }
    }
}

impl OrderBookConfig {
    /// 校验配置合法性。
    pub fn validate(&self) -> Result<(), MarketDataError> {
        // 1. 缓冲区容量必须至少为 1，确保重同步期间能缓存实时增量。
        if self.max_pending_deltas == 0 {
            return Err(MarketDataError::InvalidConfig {
                field: "max_pending_deltas",
                detail: "待桥接增量缓冲区容量必须大于等于 1".to_owned(),
            });
        }
        Ok(())
    }
}

/// 盘口触发重同步（转入 `Dirty`）的具体原因。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ResyncReason {
    /// 快照后首条有效增量与快照 `lastUpdateId` 存在缺口（`U > lastUpdateId && pu != lastUpdateId`）。
    InitialGap {
        /// 快照末更新号 `lastUpdateId`。
        snapshot_last_update_id: u64,
        /// 首条增量首更新号 `U`。
        first_update_id: u64,
        /// 首条增量上一末更新号 `pu`。
        prev_final_update_id: u64,
    },
    /// 桥接后连续性校验失败（`pu != self.last_update_id` 或更新号回退）。
    SequenceGap {
        /// 本地盘口期望的上一末更新号。
        expected_prev_update_id: u64,
        /// 报文携带的实际 `pu`。
        actual_prev_update_id: u64,
        /// 报文首更新号 `U`。
        first_update_id: u64,
        /// 报文末更新号 `u`。
        final_update_id: u64,
    },
    /// 外部行情连接断开。
    StreamDisconnected {
        /// 断连说明。
        detail: String,
    },
    /// 外部行情超过新鲜度阈值（陈旧告警）。
    StaleFeed {
        /// 陈旧告警说明。
        detail: String,
    },
    /// 外部显式触发的重同步标记。
    Manual {
        /// 人工或上游组件备注。
        detail: String,
    },
    /// 盘口出现交叉报价（`best_bid >= best_ask`），立即封禁可信状态并要求重同步。
    CrossedBook {
        /// 交叉时的最优买一价。
        best_bid: Price,
        /// 交叉时的最优卖一价。
        best_ask: Price,
    },
}

/// 本地盘口同步状态机。
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BookState {
    /// 尚未收到全量快照，盘口不可信。
    Uninitialized,
    /// 已通过快照初始化且 `U / u / pu` 序列连续，盘口可信。
    Synced,
    /// 检测到序列缺口、断连或陈旧告警，盘口不可信，严禁发单并等待重拉快照。
    Dirty {
        /// 触发脏状态的具体原因。
        reason: ResyncReason,
    },
}

/// 向本地盘口投递事件后的显式处理结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApplyOutcome {
    /// 快照或增量已成功应用，盘口处于 `Synced`。
    Applied,
    /// 盘口尚未同步，增量已写入有界缓冲区等待快照到达后自动桥接重放。
    Buffered {
        /// 当前缓冲区中暂存的增量条数。
        buffered_len: usize,
    },
    /// 增量过时（`u < lastUpdateId`），已按规范安全丢弃。
    IgnoredStale,
    /// 非盘口深度事件（如 `BookTicker`、`AggTrade`、`MarkPrice`），已忽略。
    IgnoredNonDepth,
    /// 检测到序列缺口，盘口已立即转入 `Dirty`，调用方必须重新拉取快照。
    ResyncRequired {
        /// 触发重同步的具体原因。
        reason: ResyncReason,
    },
}

/// Binance USDT-M 本地 L2 订单簿。
#[derive(Debug, Clone)]
pub struct OrderBook {
    /// 所属交易对。
    symbol: Symbol,
    /// 订单簿配置。
    config: OrderBookConfig,
    /// 当前同步状态。
    state: BookState,
    /// 当前本地盘口对应的最后更新序列号。
    last_update_id: Option<u64>,
    /// 刚应用全量快照后尚未完成首条增量桥接的标记。
    awaiting_bridge_delta: bool,
    /// 累计触发重同步（转入 `Dirty`）次数。
    resync_count: u64,
    /// 有界缓冲区满时淘汰最旧增量的累计次数。
    dropped_buffered_deltas: u64,
    /// 买盘档位映射（内部按价位升序存储，通过逆序遍历获得降序最优买一）。
    bids: BTreeMap<Price, Decimal>,
    /// 卖盘档位映射（内部按价位升序存储，首项即最优卖一）。
    asks: BTreeMap<Price, Decimal>,
    /// 未同步/脏状态下暂存实时增量的有界队列。
    pending_deltas: VecDeque<DepthDeltaEvent>,
}

impl OrderBook {
    /// 使用默认配置（有界缓冲区容量 `4096`）创建未同步的本地订单簿。
    #[must_use]
    pub fn new(symbol: Symbol) -> Self {
        // 1. 初始化空盘口与默认有界增量缓冲区。
        let config = OrderBookConfig::default();
        Self {
            symbol,
            config,
            state: BookState::Uninitialized,
            last_update_id: None,
            awaiting_bridge_delta: false,
            resync_count: 0,
            dropped_buffered_deltas: 0,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            pending_deltas: VecDeque::with_capacity(config.max_pending_deltas.min(256)),
        }
    }

    /// 使用自定义配置创建本地订单簿并校验参数合法性。
    pub fn with_config(symbol: Symbol, config: OrderBookConfig) -> Result<Self, MarketDataError> {
        // 1. 严格校验配置，防止出现零容量缓冲区等非法状态。
        config.validate()?;

        // 2. 构造初始未同步订单簿。
        Ok(Self {
            symbol,
            config,
            state: BookState::Uninitialized,
            last_update_id: None,
            awaiting_bridge_delta: false,
            resync_count: 0,
            dropped_buffered_deltas: 0,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            pending_deltas: VecDeque::with_capacity(config.max_pending_deltas.min(256)),
        })
    }

    /// 返回订单簿所属交易对。
    #[must_use]
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// 返回当前订单簿配置。
    #[must_use]
    pub const fn config(&self) -> OrderBookConfig {
        self.config
    }

    /// 返回当前同步状态。
    #[must_use]
    pub fn state(&self) -> &BookState {
        &self.state
    }

    /// 返回盘口当前是否处于可信的 `Synced` 状态。
    #[must_use]
    pub fn is_synced(&self) -> bool {
        matches!(self.state, BookState::Synced)
    }

    /// 返回当前盘口最新已应用的更新号。
    #[must_use]
    pub const fn last_update_id(&self) -> Option<u64> {
        self.last_update_id
    }

    /// 返回累计触发重同步的次数。
    #[must_use]
    pub const fn resync_count(&self) -> u64 {
        self.resync_count
    }

    /// 返回当前缓冲区内等待桥接的增量数量。
    #[must_use]
    pub fn pending_delta_len(&self) -> usize {
        self.pending_deltas.len()
    }

    /// 返回因有界缓冲区满而被淘汰的最旧增量总数。
    #[must_use]
    pub const fn dropped_buffered_deltas(&self) -> u64 {
        self.dropped_buffered_deltas
    }

    /// 返回当前买盘有效档位数。
    #[must_use]
    pub fn bid_depth(&self) -> usize {
        self.bids.len()
    }

    /// 返回当前卖盘有效档位数。
    #[must_use]
    pub fn ask_depth(&self) -> usize {
        self.asks.len()
    }

    /// 返回最优买一档（价格最高买单）。
    #[must_use]
    pub fn best_bid(&self) -> Option<BookLevel> {
        // 1. `BTreeMap` 按价位升序组织，最大键即最优买一。
        self.bids
            .last_key_value()
            .map(|(&price, &qty)| BookLevel { price, qty })
    }

    /// 返回最优卖一档（价格最低卖单）。
    #[must_use]
    pub fn best_ask(&self) -> Option<BookLevel> {
        // 1. `BTreeMap` 按价位升序组织，最小键即最优卖一。
        self.asks
            .first_key_value()
            .map(|(&price, &qty)| BookLevel { price, qty })
    }

    /// 返回前 `limit` 档买盘（按价格严格降序）。
    #[must_use]
    pub fn top_bids(&self, limit: usize) -> Vec<BookLevel> {
        // 1. 逆序截取最多 `limit` 个买盘档位。
        self.bids
            .iter()
            .rev()
            .take(limit)
            .map(|(&price, &qty)| BookLevel { price, qty })
            .collect()
    }

    /// 返回前 `limit` 档卖盘（按价格严格升序）。
    #[must_use]
    pub fn top_asks(&self, limit: usize) -> Vec<BookLevel> {
        // 1. 正序截取最多 `limit` 个卖盘档位。
        self.asks
            .iter()
            .take(limit)
            .map(|(&price, &qty)| BookLevel { price, qty })
            .collect()
    }

    /// 计算定点中间价 `(best_bid + best_ask) / 2`（全程使用 `Decimal`，零 `f64`）。
    #[must_use]
    pub fn mid_price(&self) -> Option<Decimal> {
        // 1. 仅当买卖一档同时存在时计算防溢出定点均值。
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        bid.price
            .as_decimal()
            .checked_add(ask.price.as_decimal())?
            .checked_div(Decimal::TWO)
    }

    /// 计算定点买卖价差 `best_ask - best_bid`（全程使用 `Decimal`，零 `f64`）。
    #[must_use]
    pub fn spread(&self) -> Option<Decimal> {
        // 1. 仅当买卖一档同时存在时计算防溢出定点价差。
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        ask.price.as_decimal().checked_sub(bid.price.as_decimal())
    }

    /// 显式将盘口标记为脏状态（供断连、行情陈旧告警等调用），清空旧连接残留缓冲并累加 `resync_count`。
    pub fn mark_dirty(&mut self, reason: ResyncReason) {
        // 1. 清空旧缓冲增量并切换至 `Dirty` 状态，等待外部重新拉取快照。
        self.transition_to_dirty(reason);
    }

    /// 应用来自 REST `/fapi/v1/depth` 的全量快照，并自动重放已缓冲的实时增量完成桥接。
    pub fn apply_snapshot(
        &mut self,
        snapshot: &DepthSnapshotEvent,
    ) -> Result<ApplyOutcome, MarketDataError> {
        // 1. 先完整校验交易对与所有档位数量，确保非法快照不会污染当前盘口。
        self.validate_symbol(&snapshot.symbol)?;
        validate_levels(Side::Buy, &snapshot.bids)?;
        validate_levels(Side::Sell, &snapshot.asks)?;

        // 2. 用全量快照重建本地买卖档位（`qty == 0` 的档位不写入）。
        self.bids.clear();
        self.asks.clear();
        apply_side_levels(&mut self.bids, &snapshot.bids);
        apply_side_levels(&mut self.asks, &snapshot.asks);

        // 3. 将状态切换为 `Synced` 并进入等待首条有效增量桥接阶段，随后立即执行 O(1) 交叉盘口守卫。
        self.last_update_id = Some(snapshot.last_update_id);
        self.state = BookState::Synced;
        self.awaiting_bridge_delta = true;
        if let Some(resync) = self.guard_crossed_book() {
            return Ok(resync);
        }

        // 4. 若初始化或重同步期间已暂存增量，按 FIFO 顺序自动重放完成桥接（每条均经 O(1) 交叉守卫）。
        if self.pending_deltas.is_empty() {
            return Ok(ApplyOutcome::Applied);
        }

        let buffered = std::mem::take(&mut self.pending_deltas);
        for delta in buffered {
            let outcome = self.apply_delta_when_synced(&delta)?;
            if let ApplyOutcome::ResyncRequired { reason } = outcome {
                return Ok(ApplyOutcome::ResyncRequired { reason });
            }
        }

        Ok(ApplyOutcome::Applied)
    }

    /// 应用一条 `@depth@100ms` 增量更新（严格执行 `U / u / pu` 桥接与连续性校验）。
    pub fn apply_delta(
        &mut self,
        delta: &DepthDeltaEvent,
    ) -> Result<ApplyOutcome, MarketDataError> {
        // 1. 在修改任何状态前完整校验交易对、序列区间及档位数量合法性。
        self.validate_symbol(&delta.symbol)?;
        validate_delta_structure(delta)?;

        // 2. 若当前尚未同步或已脏，将合法增量写入有界缓冲区等待下一次快照桥接。
        if !self.is_synced() {
            if self.pending_deltas.len() >= self.config.max_pending_deltas {
                let _ = self.pending_deltas.pop_front();
                self.dropped_buffered_deltas = self.dropped_buffered_deltas.saturating_add(1);
            }
            self.pending_deltas.push_back(delta.clone());
            return Ok(ApplyOutcome::Buffered {
                buffered_len: self.pending_deltas.len(),
            });
        }

        // 3. 处于 `Synced` 状态时执行严格的桥接/连续性判定与档位更新。
        self.apply_delta_when_synced(delta)
    }

    /// 统一市场事件分发入口（使实盘与离线回放严格共用同一套盘口状态机）。
    pub fn apply_market_event(
        &mut self,
        event: &MarketEvent,
    ) -> Result<ApplyOutcome, MarketDataError> {
        // 1. 先校验交易对一致，防止多交易对事件误路由至当前盘口。
        self.validate_symbol(event.symbol())?;

        // 2. 分发深度快照、深度增量与行情通道状态事件；其余非深度事件显式返回忽略结果。
        match event {
            MarketEvent::DepthSnapshot(snapshot) => self.apply_snapshot(snapshot),
            MarketEvent::DepthDelta(delta) => self.apply_delta(delta),
            MarketEvent::FeedStatus(status_ev) => match status_ev.status {
                FeedStatusKind::Disconnected => {
                    let reason = ResyncReason::StreamDisconnected {
                        detail: status_ev.reason.clone(),
                    };
                    self.mark_dirty(reason.clone());
                    Ok(ApplyOutcome::ResyncRequired { reason })
                }
                FeedStatusKind::Stale => {
                    let reason = ResyncReason::StaleFeed {
                        detail: status_ev.reason.clone(),
                    };
                    self.mark_dirty(reason.clone());
                    Ok(ApplyOutcome::ResyncRequired { reason })
                }
                FeedStatusKind::Connected => Ok(ApplyOutcome::IgnoredNonDepth),
            },
            MarketEvent::BookTicker(_) | MarketEvent::AggTrade(_) | MarketEvent::MarkPrice(_) => {
                Ok(ApplyOutcome::IgnoredNonDepth)
            }
        }
    }

    /// 校验本地盘口全部结构与价格不变量（无零/负量残留、严格有序、非交叉盘口与状态一致性）。
    pub fn validate_invariants(&self) -> Result<(), MarketDataError> {
        // 1. 校验同步状态与 `last_update_id` 一致性。
        if matches!(self.state, BookState::Synced) && self.last_update_id.is_none() {
            return Err(MarketDataError::InvariantViolation {
                symbol: self.symbol.clone(),
                detail: "Synced 状态必须包含有效的 last_update_id".to_owned(),
            });
        }

        // 2. 校验买盘无零/负量残留且按价格严格降序。
        let mut prev_bid: Option<Price> = None;
        for (&price, &qty) in self.bids.iter().rev() {
            if qty <= Decimal::ZERO {
                return Err(MarketDataError::InvariantViolation {
                    symbol: self.symbol.clone(),
                    detail: format!(
                        "买盘档位存在非正数量: price={}, qty={qty}",
                        price.as_decimal()
                    ),
                });
            }
            if let Some(prev) = prev_bid
                && price >= prev
            {
                return Err(MarketDataError::InvariantViolation {
                    symbol: self.symbol.clone(),
                    detail: format!(
                        "买盘档位未严格降序: prev={}, curr={}",
                        prev.as_decimal(),
                        price.as_decimal()
                    ),
                });
            }
            prev_bid = Some(price);
        }

        // 3. 校验卖盘无零/负量残留且按价格严格升序。
        let mut prev_ask: Option<Price> = None;
        for (&price, &qty) in &self.asks {
            if qty <= Decimal::ZERO {
                return Err(MarketDataError::InvariantViolation {
                    symbol: self.symbol.clone(),
                    detail: format!(
                        "卖盘档位存在非正数量: price={}, qty={qty}",
                        price.as_decimal()
                    ),
                });
            }
            if let Some(prev) = prev_ask
                && price <= prev
            {
                return Err(MarketDataError::InvariantViolation {
                    symbol: self.symbol.clone(),
                    detail: format!(
                        "卖盘档位未严格升序: prev={}, curr={}",
                        prev.as_decimal(),
                        price.as_decimal()
                    ),
                });
            }
            prev_ask = Some(price);
        }

        // 4. 校验非交叉盘口：`best_bid < best_ask`。
        if let (Some(best_bid), Some(best_ask)) = (self.best_bid(), self.best_ask())
            && best_bid.price >= best_ask.price
        {
            return Err(MarketDataError::InvariantViolation {
                symbol: self.symbol.clone(),
                detail: format!(
                    "检测到交叉盘口: best_bid={} >= best_ask={}",
                    best_bid.price.as_decimal(),
                    best_ask.price.as_decimal()
                ),
            });
        }

        Ok(())
    }

    /// 计算 100% 确定性的盘口状态 SHA-256 哈希（规范化所有 `Decimal` 后按固定顺序编码）。
    #[must_use]
    pub fn state_hash(&self) -> [u8; 32] {
        // 1. 写入域分隔前缀与交易对标识。
        let mut hasher = Sha256::new();
        hasher.update(ORDERBOOK_HASH_DOMAIN);
        let symbol_bytes = self.symbol.as_str().as_bytes();
        hasher.update((symbol_bytes.len() as u64).to_le_bytes());
        hasher.update(symbol_bytes);

        // 2. 编码同步状态与脏状态原因（保证不同状态具备可区分的确定性哈希）。
        match &self.state {
            BookState::Uninitialized => hasher.update([0u8]),
            BookState::Synced => hasher.update([1u8]),
            BookState::Dirty { reason } => {
                hasher.update([2u8]);
                hash_resync_reason(&mut hasher, reason);
            }
        }

        // 3. 编码末更新号 `last_update_id`。
        match self.last_update_id {
            None => hasher.update([0u8]),
            Some(id) => {
                hasher.update([1u8]);
                hasher.update(id.to_le_bytes());
            }
        }

        // 4. 按降序编码全部规范化后的买盘档位。
        hasher.update((self.bids.len() as u64).to_le_bytes());
        for (&price, &qty) in self.bids.iter().rev() {
            hasher.update(price.as_decimal().normalize().serialize());
            hasher.update(qty.normalize().serialize());
        }

        // 5. 按升序编码全部规范化后的卖盘档位。
        hasher.update((self.asks.len() as u64).to_le_bytes());
        for (&price, &qty) in &self.asks {
            hasher.update(price.as_decimal().normalize().serialize());
            hasher.update(qty.normalize().serialize());
        }

        hasher.finalize().into()
    }

    /// 返回 64 字符小写十六进制格式的盘口确定性 SHA-256 哈希。
    #[must_use]
    pub fn state_hash_hex(&self) -> String {
        // 1. 将 32 字节摘要转换为固定长度的小写十六进制字符串。
        bytes_to_hex(&self.state_hash())
    }

    /// 校验输入事件交易对与当前订单簿一致。
    fn validate_symbol(&self, actual: &Symbol) -> Result<(), MarketDataError> {
        // 1. 交易对不匹配时显式报错拒绝。
        if actual != &self.symbol {
            return Err(MarketDataError::SymbolMismatch {
                expected: self.symbol.clone(),
                actual: actual.clone(),
            });
        }
        Ok(())
    }

    /// 在 `Synced` 状态下执行单条已校验增量的桥接或连续性检查并更新档位。
    fn apply_delta_when_synced(
        &mut self,
        delta: &DepthDeltaEvent,
    ) -> Result<ApplyOutcome, MarketDataError> {
        // 1. 取出当前已同步盘口的末更新号。
        let Some(current_last_id) = self.last_update_id else {
            return Err(MarketDataError::InvariantViolation {
                symbol: self.symbol.clone(),
                detail: "Synced 状态缺少 last_update_id".to_owned(),
            });
        };

        // 2. 快照后尚未桥接首条有效增量时，执行 Binance USDT-M 首帧桥接规则。
        if self.awaiting_bridge_delta {
            // 2.1 丢弃所有 `u < lastUpdateId` 的陈旧增量。
            if delta.final_update_id < current_last_id {
                return Ok(ApplyOutcome::IgnoredStale);
            }

            // 2.2 校验首条 `u >= lastUpdateId` 增量是否覆盖快照或紧邻批次边界 `pu == lastUpdateId`。
            let bridges_snapshot = (delta.first_update_id <= current_last_id
                && delta.final_update_id >= current_last_id)
                || delta.prev_final_update_id == current_last_id;

            if !bridges_snapshot {
                let reason = ResyncReason::InitialGap {
                    snapshot_last_update_id: current_last_id,
                    first_update_id: delta.first_update_id,
                    prev_final_update_id: delta.prev_final_update_id,
                };
                self.transition_to_dirty(reason.clone());
                return Ok(ApplyOutcome::ResyncRequired { reason });
            }

            // 2.3 桥接成功，应用档位并关闭待桥接标记，随后执行 O(1) 交叉盘口守卫。
            apply_side_levels(&mut self.bids, &delta.bids);
            apply_side_levels(&mut self.asks, &delta.asks);
            self.last_update_id = Some(delta.final_update_id);
            self.awaiting_bridge_delta = false;
            if let Some(resync) = self.guard_crossed_book() {
                return Ok(resync);
            }
            return Ok(ApplyOutcome::Applied);
        }

        // 3. 桥接完成后，每条后续增量必须严格满足 `pu == self.last_update_id` 且更新号不回退。
        if delta.prev_final_update_id != current_last_id || delta.final_update_id < current_last_id
        {
            let reason = ResyncReason::SequenceGap {
                expected_prev_update_id: current_last_id,
                actual_prev_update_id: delta.prev_final_update_id,
                first_update_id: delta.first_update_id,
                final_update_id: delta.final_update_id,
            };
            self.transition_to_dirty(reason.clone());
            return Ok(ApplyOutcome::ResyncRequired { reason });
        }

        // 4. 连续性校验通过，应用买卖盘增量并推进 `last_update_id`，随后执行 O(1) 交叉盘口守卫。
        apply_side_levels(&mut self.bids, &delta.bids);
        apply_side_levels(&mut self.asks, &delta.asks);
        self.last_update_id = Some(delta.final_update_id);
        if let Some(resync) = self.guard_crossed_book() {
            return Ok(resync);
        }
        Ok(ApplyOutcome::Applied)
    }

    /// 热路径 O(1) 交叉盘口守卫：检查 `best_bid >= best_ask`，若交叉立即转脏并要求重同步。
    #[inline]
    fn guard_crossed_book(&mut self) -> Option<ApplyOutcome> {
        // 1. 直接读取买卖盘最优价位，零堆分配。
        let (Some((&best_bid, _)), Some((&best_ask, _))) =
            (self.bids.last_key_value(), self.asks.first_key_value())
        else {
            return None;
        };

        // 2. 若最优买价大于等于最优卖价，立即置为 `Dirty { CrossedBook }` 封禁可信状态。
        if best_bid >= best_ask {
            let reason = ResyncReason::CrossedBook { best_bid, best_ask };
            self.transition_to_dirty(reason.clone());
            return Some(ApplyOutcome::ResyncRequired { reason });
        }

        None
    }

    /// 将盘口切换至 `Dirty` 状态，清空历史缓冲队列并递增 `resync_count`。
    fn transition_to_dirty(&mut self, reason: ResyncReason) {
        // 1. 记录脏状态原因、重置桥接标记、清空待重放队列并递增重同步计数。
        self.state = BookState::Dirty { reason };
        self.awaiting_bridge_delta = false;
        self.pending_deltas.clear();
        self.resync_count = self.resync_count.saturating_add(1);
    }
}

/// 校验增量事件的序列区间（`U <= u`）及买卖档位非负数量。
fn validate_delta_structure(delta: &DepthDeltaEvent) -> Result<(), MarketDataError> {
    // 1. 校验 `U <= u`。
    if delta.first_update_id > delta.final_update_id {
        return Err(MarketDataError::InvalidUpdateIdRange {
            first_update_id: delta.first_update_id,
            final_update_id: delta.final_update_id,
        });
    }

    // 2. 校验买盘与卖盘均不包含负数数量。
    validate_levels(Side::Buy, &delta.bids)?;
    validate_levels(Side::Sell, &delta.asks)?;
    Ok(())
}

/// 校验单边档位切片中不存在负数挂单量。
fn validate_levels(side: Side, levels: &[BookLevel]) -> Result<(), MarketDataError> {
    // 1. 扫描所有档位，遇到 `qty < 0` 立即显式报错。
    for level in levels {
        if level.qty < Decimal::ZERO {
            return Err(MarketDataError::NegativeQuantity {
                side,
                price: level.price,
                qty: level.qty,
            });
        }
    }
    Ok(())
}

/// 将已校验的单边档位增量应用到 `BTreeMap`（`qty == 0` 删档，`qty > 0` 覆盖写入）。
fn apply_side_levels(book_side: &mut BTreeMap<Price, Decimal>, levels: &[BookLevel]) {
    // 1. 逐档更新或删除价位，确保映射中永不残留零量档位。
    for level in levels {
        if level.qty.is_zero() {
            let _ = book_side.remove(&level.price);
        } else {
            let _ = book_side.insert(level.price, level.qty);
        }
    }
}

/// 将 `ResyncReason` 以确定性字节序列写入 SHA-256 摘要器。
fn hash_resync_reason(hasher: &mut Sha256, reason: &ResyncReason) {
    // 1. 按变体编号与定长小端字节依次写入所有字段。
    match reason {
        ResyncReason::InitialGap {
            snapshot_last_update_id,
            first_update_id,
            prev_final_update_id,
        } => {
            hasher.update([1u8]);
            hasher.update(snapshot_last_update_id.to_le_bytes());
            hasher.update(first_update_id.to_le_bytes());
            hasher.update(prev_final_update_id.to_le_bytes());
        }
        ResyncReason::SequenceGap {
            expected_prev_update_id,
            actual_prev_update_id,
            first_update_id,
            final_update_id,
        } => {
            hasher.update([2u8]);
            hasher.update(expected_prev_update_id.to_le_bytes());
            hasher.update(actual_prev_update_id.to_le_bytes());
            hasher.update(first_update_id.to_le_bytes());
            hasher.update(final_update_id.to_le_bytes());
        }
        ResyncReason::StreamDisconnected { detail } => {
            hasher.update([3u8]);
            let bytes = detail.as_bytes();
            hasher.update((bytes.len() as u64).to_le_bytes());
            hasher.update(bytes);
        }
        ResyncReason::StaleFeed { detail } => {
            hasher.update([4u8]);
            let bytes = detail.as_bytes();
            hasher.update((bytes.len() as u64).to_le_bytes());
            hasher.update(bytes);
        }
        ResyncReason::Manual { detail } => {
            hasher.update([5u8]);
            let bytes = detail.as_bytes();
            hasher.update((bytes.len() as u64).to_le_bytes());
            hasher.update(bytes);
        }
        ResyncReason::CrossedBook { best_bid, best_ask } => {
            hasher.update([6u8]);
            hasher.update(best_bid.as_decimal().normalize().serialize());
            hasher.update(best_ask.as_decimal().normalize().serialize());
        }
    }
}

/// 将任意字节数组编码为小写十六进制字符串。
pub(crate) fn bytes_to_hex(bytes: &[u8]) -> String {
    // 1. 预分配精确容量，逐字节展开高低四位。
    let mut hex = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        hex.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
        hex.push(char::from(HEX_DIGITS[usize::from(byte & 0x0F)]));
    }
    hex
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use bquant_core::{
        AggTradeEvent, BookTickerEvent, FeedStatusEvent, LatencyTrace, MarkPriceEvent, Quantity,
        TimestampNs,
    };

    use super::*;

    fn btc() -> Symbol {
        Symbol::new("BTCUSDT").unwrap()
    }

    fn eth() -> Symbol {
        Symbol::new("ETHUSDT").unwrap()
    }

    fn price(ticks: i64) -> Price {
        // 1. 使用 0.1 最小跳动价位构造定点价格。
        Price::new(Decimal::new(ticks, 1)).unwrap()
    }

    fn qty_dec(milli: i64) -> Decimal {
        Decimal::new(milli, 3)
    }

    fn level(price_ticks: i64, qty_milli: i64) -> BookLevel {
        BookLevel {
            price: price(price_ticks),
            qty: qty_dec(qty_milli),
        }
    }

    fn sample_trace(seq: i64) -> LatencyTrace {
        LatencyTrace {
            exchange_ts: TimestampNs(1_700_000_000_000_000_000 + seq * 1_000_000),
            recv_ts: TimestampNs(1_700_000_000_000_100_000 + seq * 1_000_000),
            ..LatencyTrace::default()
        }
    }

    fn make_snapshot(
        symbol: Symbol,
        last_update_id: u64,
        bids: Vec<BookLevel>,
        asks: Vec<BookLevel>,
    ) -> DepthSnapshotEvent {
        DepthSnapshotEvent {
            symbol,
            last_update_id,
            bids,
            asks,
            trace: sample_trace(last_update_id as i64),
        }
    }

    fn make_delta(
        symbol: Symbol,
        first_update_id: u64,
        final_update_id: u64,
        prev_final_update_id: u64,
        bids: Vec<BookLevel>,
        asks: Vec<BookLevel>,
    ) -> DepthDeltaEvent {
        DepthDeltaEvent {
            symbol,
            first_update_id,
            final_update_id,
            prev_final_update_id,
            bids,
            asks,
            trace: sample_trace(final_update_id as i64),
        }
    }

    #[test]
    fn snapshot_and_overlapping_bridge_then_continuous_deltas_succeed() {
        // 1. 初始化订单簿并应用初始快照（同时过滤零量档位）。
        let mut book = OrderBook::new(btc());
        assert_eq!(book.state(), &BookState::Uninitialized);
        assert!(!book.is_synced());

        let snap = make_snapshot(
            btc(),
            100,
            vec![
                level(950_000, 1_500),
                level(949_990, 2_000),
                level(949_980, 0),
            ],
            vec![level(950_010, 800), level(950_020, 1_200)],
        );
        assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);
        assert!(book.is_synced());
        assert_eq!(book.last_update_id(), Some(100));
        assert_eq!(book.bid_depth(), 2);
        assert_eq!(book.ask_depth(), 2);
        assert_eq!(book.mid_price(), Some(Decimal::new(950_005, 1)));
        assert_eq!(book.spread(), Some(Decimal::new(10, 1)));

        // 2. 陈旧增量（u < 100）被安全丢弃且不破坏待桥接状态。
        let stale = make_delta(btc(), 95, 99, 94, vec![level(950_000, 9_999)], vec![]);
        assert_eq!(
            book.apply_delta(&stale).unwrap(),
            ApplyOutcome::IgnoredStale
        );
        assert_eq!(book.best_bid(), Some(level(950_000, 1_500)));

        // 3. 首条有效增量满足 `U <= 100 && u >= 100`，完成桥接并删除买一档位。
        let bridge = make_delta(
            btc(),
            100,
            105,
            99,
            vec![level(950_000, 0), level(949_995, 3_000)],
            vec![level(950_010, 500)],
        );
        assert_eq!(book.apply_delta(&bridge).unwrap(), ApplyOutcome::Applied);
        assert_eq!(book.last_update_id(), Some(105));
        assert_eq!(book.best_bid(), Some(level(949_995, 3_000)));
        assert_eq!(book.best_ask(), Some(level(950_010, 500)));

        // 4. 后续增量严格满足 `pu == 105`。
        let next = make_delta(
            btc(),
            106,
            108,
            105,
            vec![level(949_995, 4_500)],
            vec![level(950_010, 0)],
        );
        assert_eq!(book.apply_delta(&next).unwrap(), ApplyOutcome::Applied);
        assert_eq!(book.last_update_id(), Some(108));
        assert_eq!(book.best_ask(), Some(level(950_020, 1_200)));
        assert_eq!(
            book.top_bids(2),
            vec![level(949_995, 4_500), level(949_990, 2_000)]
        );
        assert_eq!(book.top_asks(2), vec![level(950_020, 1_200)]);
        assert!(book.validate_invariants().is_ok());
    }

    #[test]
    fn snapshot_bridges_exact_boundary_when_pu_equals_last_update_id() {
        // 1. 快照恰好落在批次边界：首条增量 `U = 101 > 100`，但 `pu == 100` 必须合法桥接。
        let mut book = OrderBook::new(btc());
        let snap = make_snapshot(
            btc(),
            100,
            vec![level(10_000, 500)],
            vec![level(10_010, 500)],
        );
        assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);

        let boundary = make_delta(btc(), 101, 104, 100, vec![level(10_005, 700)], vec![]);
        assert_eq!(book.apply_delta(&boundary).unwrap(), ApplyOutcome::Applied);
        assert_eq!(book.last_update_id(), Some(104));
        assert_eq!(book.best_bid(), Some(level(10_005, 700)));
        assert!(book.validate_invariants().is_ok());
    }

    #[test]
    fn buffered_deltas_before_snapshot_replay_and_evict_when_bounded() {
        // 1. 设置容量为 2 的有界缓冲区，在快照到达前投递 3 条增量触发淘汰最旧。
        let config = OrderBookConfig {
            max_pending_deltas: 2,
        };
        let mut book = OrderBook::with_config(btc(), config).unwrap();

        let d1 = make_delta(btc(), 90, 95, 89, vec![level(10_000, 100)], vec![]);
        let d2 = make_delta(btc(), 96, 102, 95, vec![level(10_001, 200)], vec![]);
        let d3 = make_delta(btc(), 103, 105, 102, vec![level(10_002, 300)], vec![]);

        assert_eq!(
            book.apply_delta(&d1).unwrap(),
            ApplyOutcome::Buffered { buffered_len: 1 }
        );
        assert_eq!(
            book.apply_delta(&d2).unwrap(),
            ApplyOutcome::Buffered { buffered_len: 2 }
        );
        assert_eq!(
            book.apply_delta(&d3).unwrap(),
            ApplyOutcome::Buffered { buffered_len: 2 }
        );
        assert_eq!(book.dropped_buffered_deltas(), 1);
        assert_eq!(book.pending_delta_len(), 2);

        // 2. 快照 `lastUpdateId = 100` 到达后，自动用保留的 `d2` 桥接并继续重放 `d3`。
        let snap = make_snapshot(
            btc(),
            100,
            vec![level(9_990, 1_000)],
            vec![level(10_050, 1_000)],
        );
        assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);
        assert!(book.is_synced());
        assert_eq!(book.pending_delta_len(), 0);
        assert_eq!(book.last_update_id(), Some(105));
        assert_eq!(book.best_bid(), Some(level(10_002, 300)));
        assert!(book.validate_invariants().is_ok());
    }

    #[test]
    fn initial_gap_and_sequence_gap_mark_dirty_and_refuse_corrupt_updates() {
        // 1. 快照后首条增量存在缺口（`U=105 > 100 && pu=104 != 100`）立即转脏且不应用该增量。
        let mut book = OrderBook::new(btc());
        let snap = make_snapshot(
            btc(),
            100,
            vec![level(10_000, 1_000)],
            vec![level(10_010, 1_000)],
        );
        assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);

        let initial_gap = make_delta(btc(), 105, 107, 104, vec![level(10_005, 999)], vec![]);
        let outcome = book.apply_delta(&initial_gap).unwrap();
        assert_eq!(
            outcome,
            ApplyOutcome::ResyncRequired {
                reason: ResyncReason::InitialGap {
                    snapshot_last_update_id: 100,
                    first_update_id: 105,
                    prev_final_update_id: 104,
                },
            }
        );
        assert!(!book.is_synced());
        assert_eq!(book.resync_count(), 1);
        assert_eq!(book.best_bid(), Some(level(10_000, 1_000)));

        // 2. 重新拉取快照同步后，模拟正常桥接 + 中途 `pu` 断序。
        let recovery = make_snapshot(
            btc(),
            200,
            vec![level(10_000, 1_000)],
            vec![level(10_010, 1_000)],
        );
        assert_eq!(
            book.apply_snapshot(&recovery).unwrap(),
            ApplyOutcome::Applied
        );
        let bridge = make_delta(btc(), 201, 205, 200, vec![level(10_001, 1_500)], vec![]);
        assert_eq!(book.apply_delta(&bridge).unwrap(), ApplyOutcome::Applied);

        let seq_gap = make_delta(btc(), 208, 210, 207, vec![level(10_009, 5_000)], vec![]);
        let gap_outcome = book.apply_delta(&seq_gap).unwrap();
        assert_eq!(
            gap_outcome,
            ApplyOutcome::ResyncRequired {
                reason: ResyncReason::SequenceGap {
                    expected_prev_update_id: 205,
                    actual_prev_update_id: 207,
                    first_update_id: 208,
                    final_update_id: 210,
                },
            }
        );
        assert!(!book.is_synced());
        assert_eq!(book.resync_count(), 2);
        // 确认脏增量未被写入买盘。
        assert_eq!(book.best_bid(), Some(level(10_001, 1_500)));

        // 3. 在脏状态下新到增量进入缓冲区，待新快照到达后无缝恢复同步。
        let buffered_next = make_delta(btc(), 220, 225, 219, vec![level(10_003, 2_000)], vec![]);
        assert_eq!(
            book.apply_delta(&buffered_next).unwrap(),
            ApplyOutcome::Buffered { buffered_len: 1 }
        );
        let snap2 = make_snapshot(
            btc(),
            222,
            vec![level(10_000, 800)],
            vec![level(10_020, 800)],
        );
        assert_eq!(book.apply_snapshot(&snap2).unwrap(), ApplyOutcome::Applied);
        assert!(book.is_synced());
        assert_eq!(book.last_update_id(), Some(225));
        assert_eq!(book.best_bid(), Some(level(10_003, 2_000)));
    }

    #[test]
    fn invalid_inputs_fail_explicitly_without_mutating_state() {
        // 1. 零容量配置应立即报错。
        let bad_cfg = OrderBookConfig {
            max_pending_deltas: 0,
        };
        assert!(matches!(
            OrderBook::with_config(btc(), bad_cfg),
            Err(MarketDataError::InvalidConfig { .. })
        ));

        let mut book = OrderBook::new(btc());
        let snap = make_snapshot(
            btc(),
            100,
            vec![level(10_000, 1_000)],
            vec![level(10_010, 1_000)],
        );
        assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);
        let hash_before = book.state_hash();

        // 2. 交易对不匹配应显式报错。
        let wrong_sym = make_delta(eth(), 101, 102, 100, vec![], vec![]);
        assert!(matches!(
            book.apply_delta(&wrong_sym),
            Err(MarketDataError::SymbolMismatch { .. })
        ));

        // 3. 非法区间 `U > u` 应显式报错。
        let bad_range = make_delta(btc(), 105, 102, 100, vec![], vec![]);
        assert!(matches!(
            book.apply_delta(&bad_range),
            Err(MarketDataError::InvalidUpdateIdRange { .. })
        ));

        // 4. 负数数量应显式报错且不污染盘口。
        let neg_qty = make_delta(
            btc(),
            101,
            102,
            100,
            vec![level(10_000, 500), level(9_990, -1)],
            vec![],
        );
        assert!(matches!(
            book.apply_delta(&neg_qty),
            Err(MarketDataError::NegativeQuantity {
                side: Side::Buy,
                ..
            })
        ));
        assert_eq!(book.state_hash(), hash_before);
    }

    #[test]
    fn state_hash_is_scale_invariant_and_decimal_scale_deletion_works() {
        // 1. 不同小数尾零表示的等价价格与数量应计算出完全相同的确定性 SHA-256 哈希。
        let mut book_a = OrderBook::new(btc());
        let mut book_b = OrderBook::new(btc());

        let snap_a = DepthSnapshotEvent {
            symbol: btc(),
            last_update_id: 500,
            bids: vec![BookLevel {
                price: Price::new(Decimal::new(1000, 1)).unwrap(),
                qty: Decimal::new(250, 2),
            }],
            asks: vec![BookLevel {
                price: Price::new(Decimal::new(1005, 1)).unwrap(),
                qty: Decimal::new(1000, 3),
            }],
            trace: sample_trace(1),
        };
        let snap_b = DepthSnapshotEvent {
            symbol: btc(),
            last_update_id: 500,
            bids: vec![BookLevel {
                price: Price::new(Decimal::new(100000, 3)).unwrap(),
                qty: Decimal::new(25, 1),
            }],
            asks: vec![BookLevel {
                price: Price::new(Decimal::new(10050, 2)).unwrap(),
                qty: Decimal::new(1, 0),
            }],
            trace: sample_trace(2),
        };

        book_a.apply_snapshot(&snap_a).unwrap();
        book_b.apply_snapshot(&snap_b).unwrap();
        assert_eq!(book_a.state_hash(), book_b.state_hash());
        assert_eq!(book_a.state_hash_hex(), book_b.state_hash_hex());
        assert_eq!(book_a.state_hash_hex().len(), 64);

        // 2. 用不同小数尾零的同价位 `qty == 0` 增量删除该档位应成功清除。
        let delete_delta = DepthDeltaEvent {
            symbol: btc(),
            first_update_id: 501,
            final_update_id: 501,
            prev_final_update_id: 500,
            bids: vec![BookLevel {
                price: Price::new(Decimal::new(10000, 2)).unwrap(),
                qty: Decimal::new(0, 4),
            }],
            asks: vec![],
            trace: sample_trace(3),
        };
        assert_eq!(
            book_a.apply_delta(&delete_delta).unwrap(),
            ApplyOutcome::Applied
        );
        assert_eq!(book_a.bid_depth(), 0);
        assert_eq!(book_a.best_bid(), None);
        assert_ne!(book_a.state_hash(), book_b.state_hash());
    }

    #[test]
    fn mark_dirty_and_apply_market_event_and_crossed_book_invariant() {
        // 1. 验证 `apply_market_event` 对非深度事件返回 `IgnoredNonDepth`。
        let mut book = OrderBook::new(btc());
        let ticker = MarketEvent::BookTicker(BookTickerEvent {
            symbol: btc(),
            update_id: 1,
            bid_price: price(10_000),
            bid_qty: Quantity::new(Decimal::ONE).unwrap(),
            ask_price: price(10_010),
            ask_qty: Quantity::new(Decimal::ONE).unwrap(),
            trace: sample_trace(1),
        });
        let trade = MarketEvent::AggTrade(AggTradeEvent {
            symbol: btc(),
            agg_trade_id: 1,
            price: price(10_005),
            qty: Quantity::new(Decimal::ONE).unwrap(),
            taker_side: Side::Buy,
            trace: sample_trace(2),
        });
        let mark = MarketEvent::MarkPrice(MarkPriceEvent {
            symbol: btc(),
            mark_price: price(10_005),
            index_price: price(10_004),
            funding_rate: Decimal::new(1, 4),
            next_funding_time: TimestampNs(1_700_003_600_000_000_000),
            trace: sample_trace(3),
        });
        assert_eq!(
            book.apply_market_event(&ticker).unwrap(),
            ApplyOutcome::IgnoredNonDepth
        );
        assert_eq!(
            book.apply_market_event(&trade).unwrap(),
            ApplyOutcome::IgnoredNonDepth
        );
        assert_eq!(
            book.apply_market_event(&mark).unwrap(),
            ApplyOutcome::IgnoredNonDepth
        );

        // 2. 验证外部 `mark_dirty` 正确切换状态并清空缓冲。
        let snap = make_snapshot(
            btc(),
            10,
            vec![level(10_000, 1_000)],
            vec![level(10_010, 1_000)],
        );
        assert_eq!(
            book.apply_market_event(&MarketEvent::DepthSnapshot(snap))
                .unwrap(),
            ApplyOutcome::Applied
        );
        book.mark_dirty(ResyncReason::StreamDisconnected {
            detail: "ws eof".to_owned(),
        });
        assert!(!book.is_synced());
        assert_eq!(book.resync_count(), 1);

        // 3. 验证交叉快照立即由 O(1) 守卫置为 `Dirty { CrossedBook }` 且仍被 `validate_invariants` 拦截。
        let crossed = make_snapshot(
            btc(),
            20,
            vec![level(10_020, 1_000)],
            vec![level(10_010, 1_000)],
        );
        assert_eq!(
            book.apply_snapshot(&crossed).unwrap(),
            ApplyOutcome::ResyncRequired {
                reason: ResyncReason::CrossedBook {
                    best_bid: price(10_020),
                    best_ask: price(10_010),
                },
            }
        );
        assert!(!book.is_synced());
        assert_eq!(book.resync_count(), 2);
        assert!(matches!(
            book.validate_invariants(),
            Err(MarketDataError::InvariantViolation { .. })
        ));
    }

    #[test]
    fn feed_status_events_drive_dirty_state_without_falsely_syncing() {
        // 1. `Uninitialized` 收到 `Connected` 必须返回 `IgnoredNonDepth`，绝不能误置为 `Synced`。
        let mut book = OrderBook::new(btc());
        let connected = MarketEvent::FeedStatus(FeedStatusEvent {
            symbol: btc(),
            status: FeedStatusKind::Connected,
            reason: "attempt=1".to_owned(),
            trace: sample_trace(1),
        });
        assert_eq!(
            book.apply_market_event(&connected).unwrap(),
            ApplyOutcome::IgnoredNonDepth
        );
        assert_eq!(book.state(), &BookState::Uninitialized);
        assert!(!book.is_synced());

        // 2. 交易对不匹配的 `FeedStatus` 必须报错拒绝。
        let wrong_sym = MarketEvent::FeedStatus(FeedStatusEvent {
            symbol: eth(),
            status: FeedStatusKind::Disconnected,
            reason: "other".to_owned(),
            trace: sample_trace(2),
        });
        assert!(matches!(
            book.apply_market_event(&wrong_sym),
            Err(MarketDataError::SymbolMismatch { .. })
        ));

        // 3. 同步后收到 `Disconnected` 立即转 `Dirty { StreamDisconnected }`，收到 `Connected` 仍保持 `Dirty`。
        let snap = make_snapshot(
            btc(),
            100,
            vec![level(10_000, 1_000)],
            vec![level(10_010, 1_000)],
        );
        assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);
        assert!(book.is_synced());

        let disconnected = MarketEvent::FeedStatus(FeedStatusEvent {
            symbol: btc(),
            status: FeedStatusKind::Disconnected,
            reason: "ws eof".to_owned(),
            trace: sample_trace(3),
        });
        assert_eq!(
            book.apply_market_event(&disconnected).unwrap(),
            ApplyOutcome::ResyncRequired {
                reason: ResyncReason::StreamDisconnected {
                    detail: "ws eof".to_owned(),
                },
            }
        );
        assert!(!book.is_synced());
        assert_eq!(book.resync_count(), 1);
        assert_eq!(
            book.apply_market_event(&connected).unwrap(),
            ApplyOutcome::IgnoredNonDepth
        );
        assert!(!book.is_synced());

        // 4. 重同步后再收到 `Stale` 立即转 `Dirty { StaleFeed }`。
        assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);
        let stale = MarketEvent::FeedStatus(FeedStatusEvent {
            symbol: btc(),
            status: FeedStatusKind::Stale,
            reason: "read timeout 15s".to_owned(),
            trace: sample_trace(4),
        });
        assert_eq!(
            book.apply_market_event(&stale).unwrap(),
            ApplyOutcome::ResyncRequired {
                reason: ResyncReason::StaleFeed {
                    detail: "read timeout 15s".to_owned(),
                },
            }
        );
        assert!(!book.is_synced());
        assert_eq!(book.resync_count(), 2);
    }

    #[test]
    fn crossed_snapshot_delta_and_buffered_delta_immediately_mark_dirty_until_clean_resync() {
        // 1. 正常同步后收到连续 `pu` 但买一 >= 卖一的交叉增量（含相等边界 `==`），立即置脏。
        let mut book = OrderBook::new(btc());
        let snap = make_snapshot(
            btc(),
            100,
            vec![level(10_000, 1_000)],
            vec![level(10_010, 1_000)],
        );
        assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);

        let crossing_delta = make_delta(btc(), 101, 102, 100, vec![level(10_010, 500)], vec![]);
        assert_eq!(
            book.apply_delta(&crossing_delta).unwrap(),
            ApplyOutcome::ResyncRequired {
                reason: ResyncReason::CrossedBook {
                    best_bid: price(10_010),
                    best_ask: price(10_010),
                },
            }
        );
        assert!(!book.is_synced());
        assert_eq!(book.resync_count(), 1);

        // 2. 置脏后后续增量严禁直接应用（仅进入待重同步缓冲区），且若缓冲增量在快照重放时引发交叉同样立即拦截。
        let crossed_buffered = make_delta(btc(), 200, 205, 199, vec![level(10_050, 800)], vec![]);
        assert_eq!(
            book.apply_delta(&crossed_buffered).unwrap(),
            ApplyOutcome::Buffered { buffered_len: 1 }
        );
        let snap_replaying_cross = make_snapshot(
            btc(),
            202,
            vec![level(10_000, 1_000)],
            vec![level(10_020, 1_000)],
        );
        assert_eq!(
            book.apply_snapshot(&snap_replaying_cross).unwrap(),
            ApplyOutcome::ResyncRequired {
                reason: ResyncReason::CrossedBook {
                    best_bid: price(10_050),
                    best_ask: price(10_020),
                },
            }
        );
        assert!(!book.is_synced());
        assert_eq!(book.resync_count(), 2);

        // 3. 干净快照到达后恢复 `Synced` 且通过全部不变量校验。
        let clean_recovery = make_snapshot(
            btc(),
            300,
            vec![level(10_000, 1_000)],
            vec![level(10_020, 1_000)],
        );
        assert_eq!(
            book.apply_snapshot(&clean_recovery).unwrap(),
            ApplyOutcome::Applied
        );
        assert!(book.is_synced());
        assert!(book.validate_invariants().is_ok());
    }

    #[derive(Debug, Clone)]
    enum PropOp {
        ContinuousDelta {
            span: u64,
            bids: Vec<(i64, i64)>,
            asks: Vec<(i64, i64)>,
        },
        GapAndRecover {
            gap_jump: u64,
            recovery_bids: Vec<(i64, i64)>,
            recovery_asks: Vec<(i64, i64)>,
        },
        MarkDirtyAndRecover {
            buffered_count: usize,
            recovery_bids: Vec<(i64, i64)>,
            recovery_asks: Vec<(i64, i64)>,
        },
        CrossedDeltaAndRecover {
            cross_offset: i64,
            recovery_bids: Vec<(i64, i64)>,
            recovery_asks: Vec<(i64, i64)>,
        },
    }

    fn bid_levels_strategy() -> impl Strategy<Value = Vec<(i64, i64)>> {
        prop::collection::vec((1_000i64..=50_000i64, 0i64..=50_000i64), 0..12)
    }

    fn ask_levels_strategy() -> impl Strategy<Value = Vec<(i64, i64)>> {
        prop::collection::vec((50_001i64..=100_000i64, 0i64..=50_000i64), 0..12)
    }

    fn prop_op_strategy() -> impl Strategy<Value = PropOp> {
        prop_oneof![
            6 => (0u64..=5u64, bid_levels_strategy(), ask_levels_strategy()).prop_map(
                |(span, bids, asks)| PropOp::ContinuousDelta { span, bids, asks }
            ),
            2 => (2u64..=20u64, bid_levels_strategy(), ask_levels_strategy()).prop_map(
                |(gap_jump, recovery_bids, recovery_asks)| PropOp::GapAndRecover {
                    gap_jump,
                    recovery_bids,
                    recovery_asks,
                }
            ),
            2 => (0usize..=4usize, bid_levels_strategy(), ask_levels_strategy()).prop_map(
                |(buffered_count, recovery_bids, recovery_asks)| PropOp::MarkDirtyAndRecover {
                    buffered_count,
                    recovery_bids,
                    recovery_asks,
                }
            ),
            2 => (0i64..=100i64, bid_levels_strategy(), ask_levels_strategy()).prop_map(
                |(cross_offset, recovery_bids, recovery_asks)| PropOp::CrossedDeltaAndRecover {
                    cross_offset,
                    recovery_bids,
                    recovery_asks,
                }
            ),
        ]
    }

    fn to_levels(raw: &[(i64, i64)]) -> Vec<BookLevel> {
        raw.iter().map(|&(p, q)| level(p, q)).collect()
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn proptest_orderbook_preserves_all_invariants_across_updates_gaps_and_resyncs(
            init_bids in bid_levels_strategy(),
            init_asks in ask_levels_strategy(),
            stale_count in 0u64..=3u64,
            ops in prop::collection::vec(prop_op_strategy(), 1..40),
        ) {
            // 1. 初始化盘口并注入初始快照，随后注入若干陈旧增量验证安全丢弃。
            let mut book = OrderBook::new(btc());
            let mut last_u: u64 = 1_000;
            let init_snap = make_snapshot(btc(), last_u, to_levels(&init_bids), to_levels(&init_asks));
            let outcome = book.apply_snapshot(&init_snap).unwrap();
            prop_assert_eq!(outcome, ApplyOutcome::Applied);
            prop_assert!(book.validate_invariants().is_ok());

            for offset in 1..=stale_count {
                let stale = make_delta(
                    btc(),
                    last_u - offset - 1,
                    last_u - offset,
                    last_u - offset - 2,
                    vec![level(10_000, 9_999)],
                    vec![],
                );
                prop_assert_eq!(book.apply_delta(&stale).unwrap(), ApplyOutcome::IgnoredStale);
            }

            // 2. 依次执行连续增量、断序置脏与重同步恢复操作，每步验证全部盘口不变量。
            for op in ops {
                match op {
                    PropOp::ContinuousDelta { span, bids, asks } => {
                        let first_u = last_u + 1;
                        let final_u = first_u + span;
                        let delta = make_delta(
                            btc(),
                            first_u,
                            final_u,
                            last_u,
                            to_levels(&bids),
                            to_levels(&asks),
                        );
                        prop_assert_eq!(book.apply_delta(&delta).unwrap(), ApplyOutcome::Applied);
                        last_u = final_u;
                        prop_assert!(book.is_synced());
                        prop_assert_eq!(book.last_update_id(), Some(last_u));
                    }
                    PropOp::GapAndRecover {
                        gap_jump,
                        recovery_bids,
                        recovery_asks,
                    } => {
                        let prev_resync = book.resync_count();
                        let prev_hash = book.state_hash();
                        let bad_pu = last_u + gap_jump;
                        let bad_u = bad_pu + 1;
                        let gap_delta = make_delta(
                            btc(),
                            bad_u,
                            bad_u + 1,
                            bad_pu,
                            vec![level(49_999, 77_777)],
                            vec![],
                        );
                        let res = book.apply_delta(&gap_delta).unwrap();
                        let is_resync = matches!(res, ApplyOutcome::ResyncRequired { .. });
                        prop_assert!(is_resync, "expected ResyncRequired, got {:?}", res);
                        prop_assert!(!book.is_synced());
                        prop_assert_eq!(book.resync_count(), prev_resync + 1);
                        prop_assert_ne!(book.state_hash(), prev_hash);

                        // 恢复快照并继续推进序列号。
                        last_u = bad_u + 10;
                        let snap = make_snapshot(
                            btc(),
                            last_u,
                            to_levels(&recovery_bids),
                            to_levels(&recovery_asks),
                        );
                        prop_assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);
                        prop_assert!(book.is_synced());
                    }
                    PropOp::MarkDirtyAndRecover {
                        buffered_count,
                        recovery_bids,
                        recovery_asks,
                    } => {
                        book.mark_dirty(ResyncReason::StaleFeed {
                            detail: "proptest stale".to_owned(),
                        });
                        prop_assert!(!book.is_synced());

                        // 在脏状态下缓冲若干连续增量，随后用覆盖首条增量的快照完成桥接。
                        let base_u = last_u + 100;
                        let mut cursor_u = base_u;
                        for idx in 0..buffered_count {
                            let d_first = cursor_u + 1;
                            let d_final = d_first + 2;
                            let buffered = make_delta(
                                btc(),
                                d_first,
                                d_final,
                                cursor_u,
                                vec![level(20_000 + idx as i64, 1_000)],
                                vec![level(60_000 + idx as i64, 1_000)],
                            );
                            let out = book.apply_delta(&buffered).unwrap();
                            let is_buffered = matches!(out, ApplyOutcome::Buffered { .. });
                            prop_assert!(is_buffered, "expected Buffered, got {:?}", out);
                            cursor_u = d_final;
                        }

                        let snap = make_snapshot(
                            btc(),
                            base_u,
                            to_levels(&recovery_bids),
                            to_levels(&recovery_asks),
                        );
                        prop_assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);
                        prop_assert!(book.is_synced());
                        last_u = cursor_u;
                        prop_assert_eq!(book.last_update_id(), Some(last_u));
                    }
                    PropOp::CrossedDeltaAndRecover {
                        cross_offset,
                        recovery_bids,
                        recovery_asks,
                    } => {
                        // 在有效 `pu` 下注入使 `best_bid >= best_ask` 的交叉增量，验证热路径 O(1) 守卫立刻置脏。
                        let prev_resync = book.resync_count();
                        let ask_tick = book
                            .best_ask()
                            .map(|l| (l.price.as_decimal() * Decimal::TEN).trunc())
                            .and_then(|d| i64::try_from(d).ok())
                            .unwrap_or(60_000);
                        let bid_tick = ask_tick + cross_offset;
                        let first_u = last_u + 1;
                        let final_u = first_u + 1;
                        let crossing = make_delta(
                            btc(),
                            first_u,
                            final_u,
                            last_u,
                            vec![level(bid_tick, 1_500)],
                            vec![level(ask_tick, 1_500)],
                        );
                        let res = book.apply_delta(&crossing).unwrap();
                        let is_crossed = matches!(
                            res,
                            ApplyOutcome::ResyncRequired {
                                reason: ResyncReason::CrossedBook { .. }
                            }
                        );
                        prop_assert!(is_crossed, "expected CrossedBook resync, got {:?}", res);
                        prop_assert!(!book.is_synced());
                        prop_assert_eq!(book.resync_count(), prev_resync + 1);

                        // 置脏后后续增量仅缓冲不应用，直至干净快照重同步恢复。
                        let ignored_while_dirty = make_delta(
                            btc(),
                            final_u + 1,
                            final_u + 2,
                            final_u,
                            vec![level(10_000, 1_000)],
                            vec![],
                        );
                        let buffered = book.apply_delta(&ignored_while_dirty).unwrap();
                        let is_buffered = matches!(buffered, ApplyOutcome::Buffered { .. });
                        prop_assert!(is_buffered, "expected Buffered while dirty, got {:?}", buffered);
                        prop_assert!(!book.is_synced());

                        last_u = final_u + 10;
                        let snap = make_snapshot(
                            btc(),
                            last_u,
                            to_levels(&recovery_bids),
                            to_levels(&recovery_asks),
                        );
                        prop_assert_eq!(book.apply_snapshot(&snap).unwrap(), ApplyOutcome::Applied);
                        prop_assert!(book.is_synced());
                    }
                }

                // 3. 校验无零/负量、买卖有序、非交叉盘口、定点价差与确定性哈希。
                prop_assert!(book.validate_invariants().is_ok());
                let bids = book.top_bids(book.bid_depth());
                let asks = book.top_asks(book.ask_depth());
                prop_assert!(bids.iter().all(|l| l.qty > Decimal::ZERO));
                prop_assert!(asks.iter().all(|l| l.qty > Decimal::ZERO));
                prop_assert!(bids.windows(2).all(|w| w[0].price > w[1].price));
                prop_assert!(asks.windows(2).all(|w| w[0].price < w[1].price));
                if let (Some(bb), Some(ba)) = (book.best_bid(), book.best_ask()) {
                    prop_assert!(bb.price < ba.price);
                    prop_assert_eq!(
                        book.spread(),
                        Some(ba.price.as_decimal() - bb.price.as_decimal())
                    );
                    prop_assert_eq!(
                        book.mid_price(),
                        Some((bb.price.as_decimal() + ba.price.as_decimal()) / Decimal::TWO)
                    );
                }
                prop_assert_eq!(book.state_hash(), book.state_hash());
            }
        }
    }
}
