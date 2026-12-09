//! Orders as they arrive at the engine, and the identity it assigns them.

use orderbook_l2::Side;

#[cfg(test)]
mod tests;

/// The engine-assigned identity of an accepted order.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OrderId(u64);

impl OrderId {
    /// Creates an identifier from its raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw value.
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// How long an order stays eligible to trade.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TimeInForce {
    /// Matches what it can and rests the remainder until it fills or is
    /// cancelled.
    Gtc,
    /// Rests, but is rejected if it would trade immediately.
    PostOnly,
    /// Matches what it can and cancels the remainder immediately.
    Ioc,
    /// Matches only when the whole quantity can fill immediately.
    Fok,
}

/// A buy or sell order before the engine accepts it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub struct NewOrder<P, Q> {
    /// The side the order wants to trade on.
    pub side: Side,
    /// The limit price the order is willing to trade at.
    pub price: P,
    /// The quantity the order wants to trade.
    pub quantity: Q,
    /// How long the order stays eligible to trade.
    pub time_in_force: TimeInForce,
}

impl<P, Q> NewOrder<P, Q> {
    /// Creates a good-till-cancelled buy order.
    pub fn buy(price: P, quantity: Q) -> Self {
        Self {
            side: Side::Bid,
            price,
            quantity,
            time_in_force: TimeInForce::Gtc,
        }
    }

    /// Creates a good-till-cancelled sell order.
    pub fn sell(price: P, quantity: Q) -> Self {
        Self {
            side: Side::Ask,
            price,
            quantity,
            time_in_force: TimeInForce::Gtc,
        }
    }

    /// Sets how long the order stays eligible to trade.
    pub fn time_in_force(mut self, time_in_force: TimeInForce) -> Self {
        self.time_in_force = time_in_force;
        self
    }
}

/// An order that is still live in the book.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct RestingOrder<P, Q> {
    /// The order's identity.
    pub id: OrderId,
    /// The side the order trades on.
    pub side: Side,
    /// The price the order rests at.
    pub price: P,
    /// The quantity still available to trade.
    pub quantity: Q,
}
