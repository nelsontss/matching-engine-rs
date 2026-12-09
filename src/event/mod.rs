//! The ordered stream of changes an engine publishes.

use orderbook_l2::{Level, Side};

use crate::order::{OrderId, TimeInForce};

#[cfg(test)]
mod tests;

/// A position in the engine's event stream.
///
/// Sequences start at zero and increase by one per published event, giving a
/// total order to everything the engine reports.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Sequence(u64);

impl Sequence {
    /// Creates a sequence number from its raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw value.
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// One committed change, numbered in the order it happened.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Event<P, Q> {
    /// Where this event sits in the stream.
    pub sequence: Sequence,
    /// What changed.
    pub kind: EventKind<P, Q>,
}

/// The changes an engine publishes.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum EventKind<P, Q> {
    /// The engine accepted an order.
    Accepted {
        /// The accepted order's identity.
        id: OrderId,
        /// The side the order trades on.
        side: Side,
        /// The order's limit price.
        price: P,
        /// The quantity the order asked for.
        quantity: Q,
        /// How long the order stays eligible to trade.
        time_in_force: TimeInForce,
    },
    /// Two orders traded.
    Fill(Fill<P, Q>),
    /// An order's remaining quantity joined the book.
    Rested {
        /// The order's identity.
        id: OrderId,
        /// The price the remainder rests at.
        price: P,
        /// The quantity that joined the book.
        remaining: Q,
    },
    /// An order left the engine for good.
    Done {
        /// The order's identity.
        id: OrderId,
        /// Whether the order filled completely or was cancelled.
        reason: DoneReason,
        /// The total quantity that traded over the order's life.
        filled: Q,
        /// The quantity that never traded.
        remaining: Q,
    },
    /// The total quantity resting at a price changed.
    ///
    /// Emitted once per price level touched by a command, after that level's
    /// fills, rest or cancellation.
    LevelChanged {
        /// The side of the book the level belongs to.
        side: Side,
        /// The price of the level.
        price: P,
        /// The total quantity now resting there, zero when the level is gone.
        quantity: Q,
    },
    /// The best bid or best ask changed.
    ///
    /// Emitted after the [`EventKind::LevelChanged`] that produced the new top
    /// of book. A quantity-only change at the best price counts, and a side
    /// with no levels reports `None`.
    BboChanged {
        /// The highest bid, or `None` when the bid side is empty.
        bid: Option<Level<P, Q>>,
        /// The lowest ask, or `None` when the ask side is empty.
        ask: Option<Level<P, Q>>,
    },
}

/// A trade between a taker and a maker.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Fill<P, Q> {
    /// The order that submitted and crossed.
    pub taker: OrderId,
    /// The resting order it traded against.
    pub maker: OrderId,
    /// The taker's side.
    pub taker_side: Side,
    /// The maker's price, which is the price the trade executes at.
    pub price: P,
    /// How much traded.
    pub quantity: Q,
}

/// Why an order left the engine.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum DoneReason {
    /// The order traded its full quantity.
    Filled,
    /// The order was cancelled with quantity still open.
    Cancelled,
}
