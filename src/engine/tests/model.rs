use std::collections::{BTreeMap, HashMap};

use orderbook_l2::Level;

use crate::engine::Engine;
use crate::{DoneReason, Event, EventKind, Fill, OrderId, Side};

#[derive(Clone, Copy)]
struct ModelOrder {
    side: Side,
    price: i64,
    original: u64,
    remaining: u64,
    filled: u64,
    booked: bool,
    rest_sequence: u64,
    done: bool,
}

pub(crate) type TopOfBook = (Option<Level<i64, u64>>, Option<Level<i64, u64>>);

pub(crate) struct ModelBook {
    orders: HashMap<OrderId, ModelOrder>,
}

impl ModelBook {
    pub(crate) fn new() -> Self {
        Self {
            orders: HashMap::new(),
        }
    }

    pub(crate) fn cancel_booked(&mut self, id: OrderId) {
        let order = self.orders.get_mut(&id).expect("cancel target is unknown");
        assert!(order.booked, "cancel target is not booked");
        order.booked = false;
    }

    pub(crate) fn filled(&self, id: OrderId) -> u64 {
        self.orders.get(&id).expect("order is unknown").filled
    }

    pub(crate) fn booked(&self, id: OrderId) -> bool {
        self.orders.get(&id).expect("order is unknown").booked
    }

    pub(crate) fn done(&self, id: OrderId) -> bool {
        self.orders.get(&id).expect("order is unknown").done
    }

    pub(crate) fn crossing_liquidity(&self, side: Side, price: i64) -> u64 {
        self.orders
            .values()
            .filter(|order| {
                order.booked
                    && order.side == side.opposite()
                    && match side {
                        Side::Bid => order.price <= price,
                        Side::Ask => order.price >= price,
                    }
            })
            .map(|order| order.remaining)
            .sum()
    }

    pub(crate) fn would_cross(&self, side: Side, price: i64) -> bool {
        match side {
            Side::Bid => self.best_price(Side::Ask).is_some_and(|ask| ask <= price),
            Side::Ask => self.best_price(Side::Bid).is_some_and(|bid| bid >= price),
        }
    }

    pub(crate) fn bbo(&self) -> TopOfBook {
        (self.best_level(Side::Bid), self.best_level(Side::Ask))
    }

    pub(crate) fn observe(&mut self, event: &Event<i64, u64>) {
        match &event.kind {
            EventKind::Accepted {
                id,
                side,
                price,
                quantity,
                ..
            } => {
                assert!(*quantity > 0, "accepted a non-positive quantity");
                assert!(!self.orders.contains_key(id), "accepted a duplicate id");
                self.orders.insert(
                    *id,
                    ModelOrder {
                        side: *side,
                        price: *price,
                        original: *quantity,
                        remaining: *quantity,
                        filled: 0,
                        booked: false,
                        rest_sequence: u64::MAX,
                        done: false,
                    },
                );
            }
            EventKind::Fill(fill) => self.apply_fill(*fill),
            EventKind::Rested {
                id,
                price,
                remaining,
            } => {
                let order = self.orders.get_mut(id).expect("rested order is unknown");
                assert!(!order.booked && !order.done, "rested order is not new");
                assert_eq!(order.price, *price, "rested price mismatch");
                assert_eq!(order.remaining, *remaining, "rested quantity mismatch");
                assert_eq!(
                    order.filled + *remaining,
                    order.original,
                    "rested quantity does not conserve"
                );
                order.booked = true;
                order.rest_sequence = event.sequence.get();
            }
            EventKind::Done {
                id,
                reason,
                filled,
                remaining,
            } => {
                let order = self.orders.get_mut(id).expect("done order is unknown");
                assert!(!order.done, "order is already done");
                assert_eq!(order.filled, *filled, "done filled mismatch");
                assert_eq!(order.remaining, *remaining, "done remaining mismatch");
                assert_eq!(
                    *filled + *remaining,
                    order.original,
                    "done quantity does not conserve"
                );

                match *reason {
                    DoneReason::Filled => {
                        assert_eq!(*remaining, 0, "filled order left quantity");
                        assert!(!order.booked, "filled order is still booked");
                    }
                    DoneReason::Cancelled => order.booked = false,
                }

                order.done = true;
            }
            EventKind::LevelChanged {
                side,
                price,
                quantity,
            } => {
                assert_eq!(
                    *quantity,
                    self.level_quantity(*side, *price),
                    "LevelChanged payload does not match the recorded book"
                );
            }
            EventKind::BboChanged { bid, ask } => {
                assert_eq!(
                    (*bid, *ask),
                    self.bbo(),
                    "BboChanged payload does not match the recorded book"
                );
            }
        }
    }

    pub(crate) fn assert_matches(&self, engine: &Engine<i64, u64>) {
        let mut totals = self.level_totals();
        for level in engine.book().bids() {
            assert_eq!(
                totals.remove(&(Side::Bid, level.price)),
                Some(level.quantity),
                "recorded bid level does not match the engine"
            );
        }
        for level in engine.book().asks() {
            assert_eq!(
                totals.remove(&(Side::Ask, level.price)),
                Some(level.quantity),
                "recorded ask level does not match the engine"
            );
        }
        assert!(
            totals.is_empty(),
            "recorded events have levels the engine does not"
        );

        assert_eq!(
            self.bbo(),
            (engine.book().best_bid(), engine.book().best_ask()),
            "recorded top of book does not match the engine"
        );

        let booked = self.orders.values().filter(|order| order.booked).count();
        assert_eq!(
            booked,
            engine.orders.len(),
            "recorded live order count does not match the engine"
        );

        for (id, live) in &engine.orders {
            let order = self
                .orders
                .get(id)
                .expect("engine order is missing from recorded events");
            assert!(order.booked, "engine live order is not booked");
            assert_eq!(order.side, live.resting.side, "live side mismatch");
            assert_eq!(order.price, live.resting.price, "live price mismatch");
            assert_eq!(
                order.remaining, live.resting.quantity,
                "live quantity mismatch"
            );
            assert_eq!(order.filled, live.filled, "live filled mismatch");
        }

        for order in self.orders.values() {
            assert!(
                order.booked || order.done,
                "recorded order is neither live nor done"
            );
        }
    }

    fn apply_fill(&mut self, fill: Fill<i64, u64>) {
        assert_ne!(fill.taker, fill.maker, "order traded against itself");

        let taker = *self.orders.get(&fill.taker).expect("fill taker is unknown");
        let maker = *self.orders.get(&fill.maker).expect("fill maker is unknown");

        assert_eq!(taker.side, fill.taker_side, "taker side mismatch");
        assert_eq!(maker.side, taker.side.opposite(), "maker side mismatch");
        assert!(maker.booked, "maker is not booked");
        assert!(!taker.booked, "taker is already booked");
        assert_eq!(fill.price, maker.price, "fill price is not the maker price");
        assert_eq!(
            self.best_price(maker.side),
            Some(fill.price),
            "fill did not hit the best price"
        );
        assert_eq!(
            self.fifo_front(maker.side, fill.price),
            Some(fill.maker),
            "fill did not hit the oldest order at the price"
        );

        match taker.side {
            Side::Bid => assert!(fill.price <= taker.price, "bid filled above its limit"),
            Side::Ask => assert!(fill.price >= taker.price, "ask filled below its limit"),
        }

        let quantity = taker.remaining.min(maker.remaining);
        assert!(quantity > 0, "fill has no quantity");
        assert_eq!(fill.quantity, quantity, "fill quantity is not the minimum");

        let taker = self.orders.get_mut(&fill.taker).unwrap();
        taker.remaining -= quantity;
        taker.filled += quantity;

        let maker = self.orders.get_mut(&fill.maker).unwrap();
        maker.remaining -= quantity;
        maker.filled += quantity;
        if maker.remaining == 0 {
            maker.booked = false;
        }
    }

    fn level_totals(&self) -> BTreeMap<(Side, i64), u64> {
        let mut totals = BTreeMap::new();
        for order in self.orders.values().filter(|order| order.booked) {
            *totals.entry((order.side, order.price)).or_insert(0) += order.remaining;
        }
        totals
    }

    fn level_quantity(&self, side: Side, price: i64) -> u64 {
        self.orders
            .values()
            .filter(|order| order.booked && order.side == side && order.price == price)
            .map(|order| order.remaining)
            .sum()
    }

    fn best_price(&self, side: Side) -> Option<i64> {
        match side {
            Side::Bid => self
                .orders
                .values()
                .filter(|order| order.booked && order.side == Side::Bid)
                .map(|order| order.price)
                .max(),
            Side::Ask => self
                .orders
                .values()
                .filter(|order| order.booked && order.side == Side::Ask)
                .map(|order| order.price)
                .min(),
        }
    }

    fn fifo_front(&self, side: Side, price: i64) -> Option<OrderId> {
        self.orders
            .iter()
            .filter(|(_, order)| order.booked && order.side == side && order.price == price)
            .min_by_key(|(_, order)| order.rest_sequence)
            .map(|(id, _)| *id)
    }

    fn best_level(&self, side: Side) -> Option<Level<i64, u64>> {
        self.best_price(side).map(|price| Level {
            price,
            quantity: self.level_quantity(side, price),
        })
    }
}
