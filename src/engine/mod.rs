//! The matching engine and its query surface.

use std::cmp::min;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Sub;

use orderbook_l2::{Level, OrderBook, Side};
use tokio::sync::broadcast;

use crate::error::{CancelError, Reject};
use crate::event::{DoneReason, Event, EventKind, Fill, Sequence};
use crate::order::{NewOrder, OrderId, RestingOrder, TimeInForce};
use crate::quantity::CheckedQuantity;

#[cfg(test)]
mod tests;

mod checkpoint;

pub use checkpoint::{CHECKPOINT_FORMAT_VERSION, Checkpoint, CheckpointLevel, CheckpointOrder};

/// The number of events an engine buffers for subscribers by default.
pub const DEFAULT_CAPACITY: usize = 4_096;

struct LiveOrder<P, Q> {
    resting: RestingOrder<P, Q>,
    filled: Q,
}

type TopOfBook<P, Q> = (Option<Level<P, Q>>, Option<Level<P, Q>>);

trait EventSink<P, Q> {
    fn emit(&mut self, event: Event<P, Q>);
}

struct BroadcastSink<P, Q> {
    sender: broadcast::Sender<Event<P, Q>>,
}

impl<P, Q> EventSink<P, Q> for BroadcastSink<P, Q> {
    fn emit(&mut self, event: Event<P, Q>) {
        let _ = self.sender.send(event);
    }
}

struct VecSink<'a, P, Q> {
    events: &'a mut Vec<Event<P, Q>>,
}

impl<P, Q> EventSink<P, Q> for VecSink<'_, P, Q> {
    fn emit(&mut self, event: Event<P, Q>) {
        self.events.push(event);
    }
}

struct CallbackSink<F>(F);

impl<P, Q, F> EventSink<P, Q> for CallbackSink<F>
where
    F: FnMut(Event<P, Q>),
{
    fn emit(&mut self, event: Event<P, Q>) {
        (self.0)(event);
    }
}

struct Emitter<'a, S> {
    sequence: &'a mut Sequence,
    sink: &'a mut S,
}

impl<S> Emitter<'_, S> {
    fn emit<P, Q>(&mut self, kind: EventKind<P, Q>)
    where
        S: EventSink<P, Q>,
    {
        *self.sequence = Sequence::new(
            self.sequence
                .get()
                .checked_add(1)
                .expect("event sequence exhausted"),
        );
        self.sink.emit(Event {
            sequence: *self.sequence,
            kind,
        });
    }
}

/// A generic, exchange-agnostic matching engine.
///
/// Orders enter through [`submit`](Engine::submit) and leave as an ordered
/// stream of [`Event`]s obtained from [`subscribe`](Engine::subscribe), or
/// synchronously through [`submit_with_events`](Engine::submit_with_events).
/// The aggregated book is readable through [`book`](Engine::book).
///
/// The engine is not concurrent: every mutation takes `&mut self`, so a single
/// writer feeds it a totally ordered input stream.
///
/// # Examples
///
/// ```
/// use matching_engine_rs::{Engine, Level, NewOrder};
///
/// let mut engine: Engine = Engine::new();
/// engine.submit(NewOrder::buy(100, 5)).unwrap();
///
/// assert_eq!(engine.book().best_bid(), Some(Level { price: 100, quantity: 5 }));
/// ```
pub struct Engine<P = i64, Q = u64> {
    book: OrderBook<P, Q>,
    /// Live orders only, keyed by identity.
    orders: HashMap<OrderId, LiveOrder<P, Q>>,
    /// FIFO order ids per price level. May contain ids no longer in `orders`.
    queues: BTreeMap<(Side, P), VecDeque<OrderId>>,
    broadcast: broadcast::Sender<Event<P, Q>>,
    /// Reused crossing-level plan for the next submit.
    plan: Vec<(P, Q)>,
    sequence: Sequence,
    next_id: u64,
}

impl<P, Q> Engine<P, Q>
where
    P: Copy + Ord + Sub<Output = P>,
    Q: CheckedQuantity,
{
    /// Creates an engine with an empty book and the default subscription buffer.
    pub fn new() -> Self {
        Self::with_capacity(DEFAULT_CAPACITY)
    }

    /// Creates an engine whose subscription buffer holds `capacity` events.
    ///
    /// Subscribers that fall further than this behind lose the oldest events.
    ///
    /// # Panics
    ///
    /// Panics when `capacity` is zero.
    pub fn with_capacity(capacity: usize) -> Self {
        assert!(capacity > 0, "broadcast capacity must be positive");
        let (broadcast, _) = broadcast::channel(capacity);

        Self {
            book: OrderBook::new(),
            orders: HashMap::new(),
            queues: BTreeMap::new(),
            broadcast,
            plan: Vec::new(),
            sequence: Sequence::new(0),
            next_id: 1,
        }
    }

    /// Submits an order and returns the identity assigned to it.
    ///
    /// A successful submit means the order was accepted. Whether it filled,
    /// rested or was cancelled is reported on the event stream. A rejected
    /// submit changes nothing and publishes nothing.
    ///
    /// Events are published to [`subscribe`](Engine::subscribe) subscribers.
    /// To receive a command's events synchronously instead, see
    /// [`submit_with_events`](Engine::submit_with_events) and
    /// [`submit_to`](Engine::submit_to).
    ///
    /// # Errors
    ///
    /// Returns [`Reject::QuantityNotPositive`] when the quantity is not
    /// positive, [`Reject::WouldCross`] when a post-only order would trade
    /// immediately, [`Reject::InsufficientLiquidity`] when a fill-or-kill
    /// order cannot fill completely, [`Reject::QuantityOverflow`] when the
    /// order's level would overflow the quantity type, and
    /// [`Reject::IdExhausted`] when no order ids remain.
    pub fn submit(&mut self, order: NewOrder<P, Q>) -> Result<OrderId, Reject> {
        let mut sink = BroadcastSink {
            sender: self.broadcast.clone(),
        };
        self.submit_with_sink(order, &mut sink)
    }

    /// Submits an order and returns its identity together with every event the
    /// command produced, in order.
    ///
    /// Events are collected synchronously into the returned vector and never
    /// pass through the bounded broadcast ring, so a command that emits more
    /// events than the ring capacity loses nothing. Sequence numbers and event
    /// order are identical to [`submit`](Engine::submit).
    ///
    /// This method does not publish to [`subscribe`](Engine::subscribe)
    /// subscribers. Use [`submit`](Engine::submit) when subscribers must
    /// observe the command; mixing the two leaves gaps in a subscriber's
    /// stream because the engine sequence still advances.
    ///
    /// A rejected submit returns the same [`Reject`] as [`submit`](Engine::submit), emits no
    /// events and leaves the engine unchanged.
    ///
    /// # Examples
    ///
    /// ```
    /// use matching_engine_rs::{Engine, EventKind, NewOrder};
    ///
    /// let mut engine: Engine = Engine::new();
    /// let (id, events) = engine.submit_with_events(NewOrder::buy(100, 5)).unwrap();
    ///
    /// assert!(matches!(
    ///     events.first().map(|event| &event.kind),
    ///     Some(EventKind::Accepted { id: accepted, .. }) if *accepted == id
    /// ));
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the same rejections as [`submit`](Engine::submit).
    pub fn submit_with_events(
        &mut self,
        order: NewOrder<P, Q>,
    ) -> Result<(OrderId, Vec<Event<P, Q>>), Reject> {
        let mut events = Vec::new();
        let result = {
            let mut sink = VecSink {
                events: &mut events,
            };
            self.submit_with_sink(order, &mut sink)
        };
        result.map(|id| (id, events))
    }

    /// Submits an order and hands each produced event to `sink` in order.
    ///
    /// This is the allocation-free form of
    /// [`submit_with_events`](Engine::submit_with_events): no intermediate
    /// event vector is built. `sink` runs synchronously while the command is
    /// applied; it must be cheap and infallible and must not perform I/O or
    /// call back into the engine. A panic in `sink` leaves the engine
    /// partially updated.
    ///
    /// Like [`submit_with_events`](Engine::submit_with_events), this does not
    /// publish to [`subscribe`](Engine::subscribe) subscribers.
    ///
    /// A rejected submit does not call `sink` and returns the same [`Reject`]
    /// as [`submit`](Engine::submit).
    ///
    /// # Errors
    ///
    /// Returns the same rejections as [`submit`](Engine::submit).
    pub fn submit_to<F>(&mut self, order: NewOrder<P, Q>, sink: F) -> Result<OrderId, Reject>
    where
        F: FnMut(Event<P, Q>),
    {
        let mut sink = CallbackSink(sink);
        self.submit_with_sink(order, &mut sink)
    }

    fn submit_with_sink<S>(
        &mut self,
        order: NewOrder<P, Q>,
        sink: &mut S,
    ) -> Result<OrderId, Reject>
    where
        S: EventSink<P, Q>,
    {
        let mut plan = std::mem::take(&mut self.plan);
        let result = self.submit_with_plan(order, &mut plan, sink);
        self.plan = plan;
        result
    }

    fn submit_with_plan<S>(
        &mut self,
        order: NewOrder<P, Q>,
        plan: &mut Vec<(P, Q)>,
        sink: &mut S,
    ) -> Result<OrderId, Reject>
    where
        S: EventSink<P, Q>,
    {
        plan.clear();

        if !order.quantity.is_positive() {
            return Err(Reject::QuantityNotPositive);
        }
        if order.time_in_force == TimeInForce::PostOnly && self.would_cross(order.side, order.price)
        {
            return Err(Reject::WouldCross);
        }

        let covers = if order.time_in_force != TimeInForce::PostOnly {
            self.crossing_plan_into(plan, order.side, order.price, order.quantity)
        } else {
            false
        };

        if order.time_in_force == TimeInForce::Fok && !covers {
            return Err(Reject::InsufficientLiquidity);
        }

        if matches!(
            order.time_in_force,
            TimeInForce::Gtc | TimeInForce::PostOnly
        ) {
            let existing = self
                .book
                .level(order.side, order.price)
                .map_or(Q::default(), |level| level.quantity);
            if existing.checked_add(order.quantity).is_none() {
                return Err(Reject::QuantityOverflow);
            }
        }

        let id = self.assign_id()?;
        let Self {
            book,
            orders,
            queues,
            sequence,
            ..
        } = self;
        let mut emitter = Emitter { sequence, sink };

        emitter.emit(EventKind::Accepted {
            id,
            side: order.side,
            price: order.price,
            quantity: order.quantity,
            time_in_force: order.time_in_force,
        });
        let filled = match_order(book, orders, queues, id, &order, plan, &mut emitter);
        let remaining = order.quantity - filled;

        if remaining.is_zero() {
            emitter.emit(EventKind::Done {
                id,
                reason: DoneReason::Filled,
                filled,
                remaining,
            });
        } else {
            match order.time_in_force {
                TimeInForce::Gtc | TimeInForce::PostOnly => {
                    rest(
                        book,
                        orders,
                        queues,
                        id,
                        &order,
                        remaining,
                        filled,
                        &mut emitter,
                    );
                }
                TimeInForce::Ioc => emitter.emit(EventKind::Done {
                    id,
                    reason: DoneReason::Cancelled,
                    filled,
                    remaining,
                }),
                TimeInForce::Fok => {
                    unreachable!("fill-or-kill validation guarantees a complete fill")
                }
            }
        }

        Ok(id)
    }

    /// Cancels a live order and returns the quantity removed from the book.
    ///
    /// Events are published to [`subscribe`](Engine::subscribe) subscribers.
    /// To receive the command's events synchronously instead, see
    /// [`cancel_with_events`](Engine::cancel_with_events) and
    /// [`cancel_to`](Engine::cancel_to).
    ///
    /// # Errors
    ///
    /// Returns [`CancelError::Unknown`] when no live order carries the
    /// identity.
    pub fn cancel(&mut self, id: OrderId) -> Result<Q, CancelError> {
        let mut sink = BroadcastSink {
            sender: self.broadcast.clone(),
        };
        self.cancel_with_sink(id, &mut sink)
    }

    /// Cancels a live order and returns the removed quantity together with
    /// every event the command produced, in order.
    ///
    /// Events are collected synchronously and never pass through the bounded
    /// broadcast ring. Sequence numbers and event order are identical to
    /// [`cancel`](Engine::cancel).
    ///
    /// This method does not publish to [`subscribe`](Engine::subscribe)
    /// subscribers.
    ///
    /// # Errors
    ///
    /// Returns [`CancelError::Unknown`] when no live order carries the
    /// identity; no events are emitted and the engine is unchanged.
    pub fn cancel_with_events(
        &mut self,
        id: OrderId,
    ) -> Result<(Q, Vec<Event<P, Q>>), CancelError> {
        let mut events = Vec::new();
        let result = {
            let mut sink = VecSink {
                events: &mut events,
            };
            self.cancel_with_sink(id, &mut sink)
        };
        result.map(|removed| (removed, events))
    }

    /// Cancels a live order and hands each produced event to `sink` in order.
    ///
    /// The allocation-free form of
    /// [`cancel_with_events`](Engine::cancel_with_events). The callback runs
    /// synchronously during the command, must be cheap and infallible, and
    /// must not perform I/O or call back into the engine. Like
    /// [`cancel_with_events`](Engine::cancel_with_events), this does not
    /// publish to [`subscribe`](Engine::subscribe) subscribers.
    ///
    /// # Errors
    ///
    /// Returns [`CancelError::Unknown`] when no live order carries the
    /// identity; the callback is not called and the engine is unchanged.
    pub fn cancel_to<F>(&mut self, id: OrderId, sink: F) -> Result<Q, CancelError>
    where
        F: FnMut(Event<P, Q>),
    {
        let mut sink = CallbackSink(sink);
        self.cancel_with_sink(id, &mut sink)
    }

    fn cancel_with_sink<S>(&mut self, id: OrderId, sink: &mut S) -> Result<Q, CancelError>
    where
        S: EventSink<P, Q>,
    {
        let Some(live) = self.orders.get(&id) else {
            return Err(CancelError::Unknown(id));
        };
        let side = live.resting.side;
        let price = live.resting.price;
        let remaining = live.resting.quantity;
        let filled = live.filled;

        let bbo_before = self.bbo();
        self.orders.remove(&id);
        self.book
            .remove(side, price, remaining)
            .expect("the engine maintains book invariants");

        let level_quantity = self
            .book
            .level(side, price)
            .map_or(Q::default(), |level| level.quantity);

        if level_quantity.is_zero() {
            self.queues.remove(&(side, price));
        } else {
            let queue = self
                .queues
                .get_mut(&(side, price))
                .expect("a booked level has a queue");
            if queue.front() == Some(&id) {
                queue.pop_front();
            } else if queue.back() == Some(&id) {
                queue.pop_back();
            }
            assert!(
                !queue.is_empty(),
                "a booked level keeps at least one live order"
            );
        }

        let bbo_after = self.bbo();
        let mut emitter = Emitter {
            sequence: &mut self.sequence,
            sink,
        };
        emitter.emit(EventKind::LevelChanged {
            side,
            price,
            quantity: level_quantity,
        });
        if bbo_after != bbo_before {
            emitter.emit(EventKind::BboChanged {
                bid: bbo_after.0,
                ask: bbo_after.1,
            });
        }
        emitter.emit(EventKind::Done {
            id,
            reason: DoneReason::Cancelled,
            filled,
            remaining,
        });

        Ok(remaining)
    }

    /// Creates an independent subscription to the event stream.
    ///
    /// Subscriptions share the engine's bounded broadcast buffer. A subscriber
    /// that falls behind loses the oldest events and observes
    /// [`Lagged`](broadcast::error::RecvError::Lagged); the sequence numbers of
    /// the events it still receives reveal the gap.
    pub fn subscribe(&self) -> broadcast::Receiver<Event<P, Q>> {
        self.broadcast.subscribe()
    }

    /// Returns the aggregated book the engine maintains.
    pub fn book(&self) -> &OrderBook<P, Q> {
        &self.book
    }

    /// Returns the live order with this identity, if there is one.
    pub fn order(&self, id: OrderId) -> Option<&RestingOrder<P, Q>> {
        self.orders.get(&id).map(|order| &order.resting)
    }

    /// Returns the sequence number of the last published event.
    pub fn sequence(&self) -> Sequence {
        self.sequence
    }

    fn crossing_plan_into(
        &self,
        plan: &mut Vec<(P, Q)>,
        side: Side,
        price: P,
        quantity: Q,
    ) -> bool {
        let mut total = Q::default();

        match side {
            Side::Bid => {
                for level in self.book.asks().take_while(|level| level.price <= price) {
                    plan.push((level.price, level.quantity));
                    let Some(next) = total.checked_add(level.quantity) else {
                        return true;
                    };
                    total = next;
                    if total >= quantity {
                        return true;
                    }
                }
            }
            Side::Ask => {
                for level in self.book.bids().take_while(|level| level.price >= price) {
                    plan.push((level.price, level.quantity));
                    let Some(next) = total.checked_add(level.quantity) else {
                        return true;
                    };
                    total = next;
                    if total >= quantity {
                        return true;
                    }
                }
            }
        }

        false
    }

    fn assign_id(&mut self) -> Result<OrderId, Reject> {
        if self.next_id == u64::MAX {
            return Err(Reject::IdExhausted);
        }

        let id = OrderId::new(self.next_id);
        self.next_id += 1;

        Ok(id)
    }

    fn bbo(&self) -> TopOfBook<P, Q> {
        (self.book.best_bid(), self.book.best_ask())
    }

    fn would_cross(&self, side: Side, price: P) -> bool {
        match side {
            Side::Bid => self
                .book
                .best_ask()
                .is_some_and(|level| level.price <= price),
            Side::Ask => self
                .book
                .best_bid()
                .is_some_and(|level| level.price >= price),
        }
    }
}

fn match_order<P, Q, S>(
    book: &mut OrderBook<P, Q>,
    orders: &mut HashMap<OrderId, LiveOrder<P, Q>>,
    queues: &mut BTreeMap<(Side, P), VecDeque<OrderId>>,
    taker: OrderId,
    order: &NewOrder<P, Q>,
    plan: &[(P, Q)],
    emitter: &mut Emitter<'_, S>,
) -> Q
where
    P: Copy + Ord + Sub<Output = P>,
    Q: CheckedQuantity,
    S: EventSink<P, Q>,
{
    let maker_side = order.side.opposite();
    let opposite_best = match order.side {
        Side::Bid => book.best_bid(),
        Side::Ask => book.best_ask(),
    };
    let mut last_bbo = (book.best_bid(), book.best_ask());
    let mut remaining = order.quantity;
    let mut filled = Q::default();

    for &(price, level_quantity) in plan {
        if remaining.is_zero() {
            break;
        }

        let mut level_remaining = level_quantity;
        let mut pending_done: Vec<(OrderId, Q)> = Vec::new();

        {
            let queue = queues
                .get_mut(&(maker_side, price))
                .expect("a planned level has a queue");

            while !level_remaining.is_zero() && remaining.is_positive() {
                let maker_id = *queue.front().expect("a planned level has a live order");
                let Some(maker) = orders.get(&maker_id) else {
                    queue.pop_front();
                    continue;
                };

                let maker_remaining = maker.resting.quantity;
                let maker_filled = maker.filled;
                let quantity = min(remaining, maker_remaining);

                remaining = remaining - quantity;
                filled = filled + quantity;
                level_remaining = level_remaining - quantity;

                let maker_remaining_after = maker_remaining - quantity;
                let maker_filled_after = maker_filled + quantity;

                let maker = orders.get_mut(&maker_id).expect("a queued order is live");
                maker.resting.quantity = maker_remaining_after;
                maker.filled = maker_filled_after;

                if maker_remaining_after.is_zero() {
                    orders.remove(&maker_id);
                    queue.pop_front();
                    pending_done.push((maker_id, maker_filled_after));
                }

                emitter.emit(EventKind::Fill(Fill {
                    taker,
                    maker: maker_id,
                    taker_side: order.side,
                    price,
                    quantity,
                }));
            }

            if level_remaining.is_zero() {
                queue.clear();
            }
        }

        if level_remaining.is_zero() {
            book.remove_level(maker_side, price)
                .expect("a planned level exists");
            queues.remove(&(maker_side, price));
        } else {
            book.set_level(maker_side, price, level_remaining)
                .expect("the remaining quantity is positive");
        }

        emitter.emit(EventKind::LevelChanged {
            side: maker_side,
            price,
            quantity: level_remaining,
        });

        let maker_best = match maker_side {
            Side::Bid => book.best_bid(),
            Side::Ask => book.best_ask(),
        };
        let next_bbo = match maker_side {
            Side::Ask => (opposite_best, maker_best),
            Side::Bid => (maker_best, opposite_best),
        };
        if next_bbo != last_bbo {
            emitter.emit(EventKind::BboChanged {
                bid: next_bbo.0,
                ask: next_bbo.1,
            });
            last_bbo = next_bbo;
        }

        for (maker_id, maker_filled) in pending_done {
            emitter.emit(EventKind::Done {
                id: maker_id,
                reason: DoneReason::Filled,
                filled: maker_filled,
                remaining: Q::default(),
            });
        }
    }

    filled
}

#[allow(clippy::too_many_arguments)]
fn rest<P, Q, S>(
    book: &mut OrderBook<P, Q>,
    orders: &mut HashMap<OrderId, LiveOrder<P, Q>>,
    queues: &mut BTreeMap<(Side, P), VecDeque<OrderId>>,
    id: OrderId,
    order: &NewOrder<P, Q>,
    remaining: Q,
    filled: Q,
    emitter: &mut Emitter<'_, S>,
) where
    P: Copy + Ord + Sub<Output = P>,
    Q: CheckedQuantity,
    S: EventSink<P, Q>,
{
    let bbo_before = (book.best_bid(), book.best_ask());
    book.post(order.side, order.price, remaining)
        .expect("the residual is positive");
    let level_quantity = book
        .level(order.side, order.price)
        .map_or(Q::default(), |level| level.quantity);

    orders.insert(
        id,
        LiveOrder {
            resting: RestingOrder {
                id,
                side: order.side,
                price: order.price,
                quantity: remaining,
            },
            filled,
        },
    );
    queues
        .entry((order.side, order.price))
        .or_default()
        .push_back(id);

    emitter.emit(EventKind::Rested {
        id,
        price: order.price,
        remaining,
    });
    emitter.emit(EventKind::LevelChanged {
        side: order.side,
        price: order.price,
        quantity: level_quantity,
    });

    let bbo_after = (book.best_bid(), book.best_ask());
    if bbo_after != bbo_before {
        emitter.emit(EventKind::BboChanged {
            bid: bbo_after.0,
            ask: bbo_after.1,
        });
    }
}

#[cfg(any(test, feature = "fuzzing"))]
impl<P, Q> Engine<P, Q>
where
    P: Copy + Ord + Sub<Output = P> + std::fmt::Debug,
    Q: CheckedQuantity + std::fmt::Debug,
{
    /// Checks the engine's structural invariants, panicking on violation.
    ///
    /// Exposed for differential tests and fuzzing.
    #[doc(hidden)]
    pub fn check_invariants(&self) {
        assert!(!self.book.is_crossed(), "book is crossed");

        let mut totals: BTreeMap<(Side, P), Q> = BTreeMap::new();
        for (id, live) in &self.orders {
            assert_eq!(live.resting.id, *id, "order id mismatch");
            assert!(
                live.resting.quantity.is_positive(),
                "live order has no quantity"
            );
            assert!(
                id.get() < self.next_id,
                "live order id is not below next_id"
            );

            let total = totals
                .entry((live.resting.side, live.resting.price))
                .or_default();
            *total = *total + live.resting.quantity;

            let queue = self
                .queues
                .get(&(live.resting.side, live.resting.price))
                .expect("live order has no queue");
            assert_eq!(
                queue.iter().filter(|queued| *queued == id).count(),
                1,
                "live order is not queued exactly once"
            );
        }

        for ((side, price), total) in &totals {
            let level = self
                .book
                .level(*side, *price)
                .expect("live order has no book level");
            assert_eq!(
                level.quantity, *total,
                "book level does not match live orders"
            );
        }

        for level in self.book.bids() {
            assert_eq!(
                totals.get(&(Side::Bid, level.price)),
                Some(&level.quantity),
                "bid level does not match live orders"
            );
        }

        for level in self.book.asks() {
            assert_eq!(
                totals.get(&(Side::Ask, level.price)),
                Some(&level.quantity),
                "ask level does not match live orders"
            );
        }

        let mut live_entries = 0;
        for ((side, price), queue) in &self.queues {
            let level = self
                .book
                .level(*side, *price)
                .expect("queue has no book level");
            assert!(
                level.quantity.is_positive(),
                "queue exists at an empty level"
            );

            let mut seen = std::collections::BTreeSet::new();
            let mut live_total = Q::default();

            for id in queue {
                assert!(seen.insert(*id), "duplicate id in queue");
                if let Some(order) = self.orders.get(id) {
                    assert_eq!(order.resting.side, *side, "queued order side mismatch");
                    assert_eq!(order.resting.price, *price, "queued order price mismatch");
                    live_total = live_total + order.resting.quantity;
                    live_entries += 1;
                }
            }

            assert_eq!(
                live_total, level.quantity,
                "queued quantity does not match level"
            );
        }

        assert_eq!(
            live_entries,
            self.orders.len(),
            "live order count does not match queued entries"
        );
    }
}

impl<P, Q> Default for Engine<P, Q>
where
    P: Copy + Ord + Sub<Output = P>,
    Q: CheckedQuantity,
{
    fn default() -> Self {
        Self::new()
    }
}
