//! Full engine checkpoints.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Sub;

use orderbook_l2::{OrderBook, Side};
use tokio::sync::broadcast;

use super::{DEFAULT_CAPACITY, Engine, LiveOrder};
use crate::error::CheckpointError;
use crate::event::Sequence;
use crate::order::{OrderId, RestingOrder};
use crate::quantity::CheckedQuantity;

/// The checkpoint layout this crate writes and accepts.
pub const CHECKPOINT_FORMAT_VERSION: u16 = 1;

/// A full in-memory state export of an [`Engine`].
///
/// A checkpoint carries the engine's watermarks and every live order in FIFO
/// order. Aggregated book levels are derived from the orders and are not
/// stored. Serialization and durability belong to the caller.
#[derive(Clone, Debug, Eq, PartialEq)]
#[must_use]
pub struct Checkpoint<P, Q> {
    /// The checkpoint layout version.
    pub format_version: u16,
    /// The next order id the engine would assign.
    pub next_id: OrderId,
    /// The last published event sequence.
    pub sequence: Sequence,
    /// Live levels, sorted by side and price.
    pub levels: Vec<CheckpointLevel<P, Q>>,
}

impl<P, Q> Checkpoint<P, Q> {
    /// Creates a checkpoint using the current format version.
    pub fn new(next_id: OrderId, sequence: Sequence, levels: Vec<CheckpointLevel<P, Q>>) -> Self {
        Self {
            format_version: CHECKPOINT_FORMAT_VERSION,
            next_id,
            sequence,
            levels,
        }
    }
}

/// One checkpointed price level.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointLevel<P, Q> {
    /// The side the level belongs to.
    pub side: Side,
    /// The price of the level.
    pub price: P,
    /// The live orders at the level, in FIFO priority order.
    pub orders: Vec<CheckpointOrder<Q>>,
}

/// One checkpointed live order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointOrder<Q> {
    /// The order's identity.
    pub id: OrderId,
    /// The quantity still available to trade.
    pub remaining: Q,
    /// The quantity that already traded over the order's life.
    pub filled: Q,
}

impl<P, Q> Engine<P, Q>
where
    P: Copy + Ord + Sub<Output = P>,
    Q: CheckedQuantity,
{
    /// Captures the full engine state.
    ///
    /// The checkpoint contains every live order in FIFO order plus the id and
    /// sequence watermarks. It emits no events and must be taken between
    /// commands.
    pub fn checkpoint(&self) -> Checkpoint<P, Q> {
        let levels = self
            .queues
            .iter()
            .filter_map(|((side, price), queue)| {
                let orders: Vec<_> = queue
                    .iter()
                    .filter_map(|id| self.orders.get(id))
                    .map(|live| CheckpointOrder {
                        id: live.resting.id,
                        remaining: live.resting.quantity,
                        filled: live.filled,
                    })
                    .collect();

                if orders.is_empty() {
                    None
                } else {
                    Some(CheckpointLevel {
                        side: *side,
                        price: *price,
                        orders,
                    })
                }
            })
            .collect();

        Checkpoint::new(OrderId::new(self.next_id), self.sequence, levels)
    }

    /// Restores an engine from a checkpoint.
    ///
    /// The checkpoint is validated and rebuilt atomically. No events are
    /// emitted; the restored engine continues from the checkpoint's sequence.
    ///
    /// # Errors
    ///
    /// Returns [`CheckpointError`] when the checkpoint has an unsupported
    /// version, an inconsistent level, duplicate ids, invalid quantities or
    /// would produce a crossed book.
    pub fn restore(checkpoint: Checkpoint<P, Q>) -> Result<Self, CheckpointError> {
        Self::restore_with_capacity(checkpoint, DEFAULT_CAPACITY)
    }

    /// Restores an engine with a chosen subscription buffer capacity.
    ///
    /// # Panics
    ///
    /// Panics when `capacity` is zero.
    pub fn restore_with_capacity(
        checkpoint: Checkpoint<P, Q>,
        capacity: usize,
    ) -> Result<Self, CheckpointError> {
        assert!(capacity > 0, "broadcast capacity must be positive");

        let Checkpoint {
            format_version,
            next_id,
            sequence,
            levels,
        } = checkpoint;

        if format_version != CHECKPOINT_FORMAT_VERSION {
            return Err(CheckpointError::UnsupportedVersion {
                found: format_version,
            });
        }
        if next_id.get() == 0 {
            return Err(CheckpointError::InvalidNextId(next_id));
        }
        if next_id.get() == u64::MAX {
            return Err(CheckpointError::IdExhausted);
        }
        if sequence.get() == u64::MAX {
            return Err(CheckpointError::SequenceExhausted);
        }

        let mut book = OrderBook::new();
        let mut orders = HashMap::new();
        let mut queues = BTreeMap::new();
        let mut seen_levels = BTreeSet::new();
        let mut seen_ids = BTreeSet::new();

        for level in levels {
            let key = (level.side, level.price);

            if !seen_levels.insert(key) {
                return Err(CheckpointError::DuplicateLevel);
            }
            if level.orders.is_empty() {
                return Err(CheckpointError::EmptyLevel);
            }

            let mut total = Q::default();
            let mut queue = VecDeque::new();

            for order in level.orders {
                if order.id.get() == 0 {
                    return Err(CheckpointError::InvalidOrderId(order.id));
                }
                if order.id.get() >= next_id.get() {
                    return Err(CheckpointError::OrderIdNotBelowNextId(order.id));
                }
                if !seen_ids.insert(order.id) {
                    return Err(CheckpointError::DuplicateOrder(order.id));
                }
                if !order.remaining.is_positive() {
                    return Err(CheckpointError::NonPositiveQuantity(order.id));
                }

                total = total
                    .checked_add(order.remaining)
                    .ok_or(CheckpointError::QuantityOverflow)?;
                orders.insert(
                    order.id,
                    LiveOrder {
                        resting: RestingOrder {
                            id: order.id,
                            side: level.side,
                            price: level.price,
                            quantity: order.remaining,
                        },
                        filled: order.filled,
                    },
                );
                queue.push_back(order.id);
            }

            book.set_level(level.side, level.price, total)
                .expect("checkpoint totals are positive");
            queues.insert(key, queue);
        }

        if book.is_crossed() {
            return Err(CheckpointError::CrossedBook);
        }

        let (broadcast, _) = broadcast::channel(capacity);

        Ok(Self {
            book,
            orders,
            queues,
            broadcast,
            plan: Vec::new(),
            sequence,
            next_id: next_id.get(),
        })
    }
}
