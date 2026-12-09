//! A naive reference matcher used by differential tests and fuzzing.
//!
//! The implementation intentionally scans resting orders linearly and repeats
//! the matching rules directly, so it can serve as an independent oracle.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use orderbook_l2::Level;

use crate::{CancelError, Fill, NewOrder, OrderId, Reject, Side, TimeInForce};

struct ReferenceOrder {
    id: OrderId,
    side: Side,
    price: i64,
    remaining: u64,
    filled: u64,
    rest_sequence: u64,
}

/// The bid and ask levels produced by a [`ReferenceEngine`].
pub type Levels = (Vec<Level<i64, u64>>, Vec<Level<i64, u64>>);

/// A deliberately naive matching engine used as an independent oracle.
pub struct ReferenceEngine {
    orders: Vec<ReferenceOrder>,
    next_id: u64,
    next_rest: u64,
}

impl Default for ReferenceEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl ReferenceEngine {
    /// Creates an empty reference engine.
    pub fn new() -> Self {
        Self {
            orders: Vec::new(),
            next_id: 1,
            next_rest: 0,
        }
    }

    /// Submits an order and returns the outcome plus the fills it produced.
    pub fn submit(
        &mut self,
        order: NewOrder<i64, u64>,
    ) -> (Result<OrderId, Reject>, Vec<Fill<i64, u64>>) {
        if order.quantity == 0 {
            return (Err(Reject::QuantityNotPositive), Vec::new());
        }
        if order.time_in_force == TimeInForce::PostOnly && self.would_cross(order.side, order.price)
        {
            return (Err(Reject::WouldCross), Vec::new());
        }
        if order.time_in_force == TimeInForce::Fok
            && self.available(order.side, order.price) < order.quantity
        {
            return (Err(Reject::InsufficientLiquidity), Vec::new());
        }

        let id = OrderId::new(self.next_id);
        self.next_id += 1;

        let mut remaining = order.quantity;
        let mut filled = 0;
        let mut fills = Vec::new();

        if order.time_in_force != TimeInForce::PostOnly {
            while remaining > 0 {
                let Some((price, index)) = self.best_maker(order.side, order.price) else {
                    break;
                };
                let maker_id = self.orders[index].id;
                let quantity = remaining.min(self.orders[index].remaining);

                fills.push(Fill {
                    taker: id,
                    maker: maker_id,
                    taker_side: order.side,
                    price,
                    quantity,
                });

                remaining -= quantity;
                filled += quantity;

                let maker = &mut self.orders[index];
                maker.remaining -= quantity;
                maker.filled += quantity;

                if maker.remaining == 0 {
                    self.orders.remove(index);
                }
            }
        }

        if remaining > 0 {
            match order.time_in_force {
                TimeInForce::Gtc | TimeInForce::PostOnly => {
                    let rest_sequence = self.next_rest;
                    self.next_rest += 1;
                    self.orders.push(ReferenceOrder {
                        id,
                        side: order.side,
                        price: order.price,
                        remaining,
                        filled,
                        rest_sequence,
                    });
                }
                TimeInForce::Ioc => {}
                TimeInForce::Fok => unreachable!("fill-or-kill liquidity was checked"),
            }
        }

        (Ok(id), fills)
    }

    /// Cancels a resting order and returns its remaining quantity.
    pub fn cancel(&mut self, id: OrderId) -> Result<u64, CancelError> {
        let Some(index) = self.orders.iter().position(|order| order.id == id) else {
            return Err(CancelError::Unknown(id));
        };

        Ok(self.orders.remove(index).remaining)
    }

    /// Returns the reference bid and ask levels.
    pub fn levels(&self) -> Levels {
        let mut bids = BTreeMap::new();
        let mut asks = BTreeMap::new();

        for order in &self.orders {
            let levels = match order.side {
                Side::Bid => &mut bids,
                Side::Ask => &mut asks,
            };
            *levels.entry(order.price).or_insert(0) += order.remaining;
        }

        let bids = bids
            .into_iter()
            .rev()
            .map(|(price, quantity)| Level { price, quantity })
            .collect();
        let asks = asks
            .into_iter()
            .map(|(price, quantity)| Level { price, quantity })
            .collect();

        (bids, asks)
    }

    /// Returns every resting order as `(id, side, price, remaining, filled)`.
    pub fn live_orders(&self) -> Vec<(OrderId, Side, i64, u64, u64)> {
        let mut orders: Vec<_> = self
            .orders
            .iter()
            .map(|order| {
                (
                    order.id,
                    order.side,
                    order.price,
                    order.remaining,
                    order.filled,
                )
            })
            .collect();
        orders.sort_by_key(|order| order.0);

        orders
    }

    fn would_cross(&self, side: Side, price: i64) -> bool {
        match side {
            Side::Bid => self
                .orders
                .iter()
                .any(|order| order.side == Side::Ask && order.price <= price),
            Side::Ask => self
                .orders
                .iter()
                .any(|order| order.side == Side::Bid && order.price >= price),
        }
    }

    fn available(&self, side: Side, price: i64) -> u64 {
        self.orders
            .iter()
            .filter(|order| {
                order.side == side.opposite()
                    && match side {
                        Side::Bid => order.price <= price,
                        Side::Ask => order.price >= price,
                    }
            })
            .map(|order| order.remaining)
            .sum()
    }

    fn best_maker(&self, taker_side: Side, limit: i64) -> Option<(i64, usize)> {
        match taker_side {
            Side::Bid => self
                .orders
                .iter()
                .enumerate()
                .filter(|(_, order)| order.side == Side::Ask && order.price <= limit)
                .min_by_key(|(_, order)| (order.price, order.rest_sequence))
                .map(|(index, order)| (order.price, index)),
            Side::Ask => self
                .orders
                .iter()
                .enumerate()
                .filter(|(_, order)| order.side == Side::Bid && order.price >= limit)
                .min_by_key(|(_, order)| (Reverse(order.price), order.rest_sequence))
                .map(|(index, order)| (order.price, index)),
        }
    }
}
