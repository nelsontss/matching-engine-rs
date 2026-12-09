#![no_main]

use libfuzzer_sys::fuzz_target;
use matching_engine_rs::reference::ReferenceEngine;
use matching_engine_rs::{Engine, EventKind, NewOrder, OrderId, Side, TimeInForce};

enum Command {
    Submit {
        side: Side,
        price: i64,
        quantity: u64,
        time_in_force: TimeInForce,
    },
    Cancel(u64),
}

struct Cursor<'a> {
    data: &'a [u8],
    index: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, index: 0 }
    }

    fn next(&mut self) -> Option<u8> {
        let byte = *self.data.get(self.index)?;
        self.index += 1;
        Some(byte)
    }
}

fn decode(data: &[u8]) -> Vec<Command> {
    let mut cursor = Cursor::new(data);
    let mut commands = Vec::new();

    while commands.len() < 64 {
        let Some(tag) = cursor.next() else {
            break;
        };

        if tag % 2 == 0 {
            let Some(side) = cursor.next() else {
                break;
            };
            let Some(price) = cursor.next() else {
                break;
            };
            let Some(quantity) = cursor.next() else {
                break;
            };
            let Some(time_in_force) = cursor.next() else {
                break;
            };

            let side = if side % 2 == 0 { Side::Bid } else { Side::Ask };
            let price = 95 + (price % 11) as i64;
            let quantity = (quantity % 21) as u64;
            let time_in_force = match time_in_force % 4 {
                0 => TimeInForce::Gtc,
                1 => TimeInForce::PostOnly,
                2 => TimeInForce::Ioc,
                _ => TimeInForce::Fok,
            };

            commands.push(Command::Submit {
                side,
                price,
                quantity,
                time_in_force,
            });
        } else {
            let Some(id) = cursor.next() else {
                break;
            };
            commands.push(Command::Cancel(1 + id as u64));
        }
    }

    commands
}

fn new_order(
    side: Side,
    price: i64,
    quantity: u64,
    time_in_force: TimeInForce,
) -> NewOrder<i64, u64> {
    match side {
        Side::Bid => NewOrder::buy(price, quantity),
        Side::Ask => NewOrder::sell(price, quantity),
    }
    .time_in_force(time_in_force)
}

fuzz_target!(|data: &[u8]| {
    let mut engine: Engine<i64, u64> = Engine::with_capacity(65_536);
    let mut events = engine.subscribe();
    let mut reference = ReferenceEngine::new();

    for command in decode(data) {
        match command {
            Command::Submit {
                side,
                price,
                quantity,
                time_in_force,
            } => {
                let order = new_order(side, price, quantity, time_in_force);
                let (expected_result, expected_fills) = reference.submit(order);
                let actual_result = engine.submit(order);

                assert_eq!(actual_result, expected_result);

                let mut actual_fills = Vec::new();
                while let Ok(event) = events.try_recv() {
                    if let EventKind::Fill(fill) = event.kind {
                        actual_fills.push(fill);
                    }
                }
                assert_eq!(actual_fills, expected_fills);
            }
            Command::Cancel(id) => {
                let id = OrderId::new(id);
                let expected = reference.cancel(id);
                let actual = engine.cancel(id);

                assert_eq!(actual, expected);
                while events.try_recv().is_ok() {}
            }
        }

        engine.check_invariants();

        let (expected_bids, expected_asks) = reference.levels();
        assert_eq!(engine.book().bids().collect::<Vec<_>>(), expected_bids);
        assert_eq!(engine.book().asks().collect::<Vec<_>>(), expected_asks);

        for (id, side, price, remaining, _filled) in reference.live_orders() {
            let live = engine.order(id).expect("live order is missing");
            assert_eq!(live.side, side);
            assert_eq!(live.price, price);
            assert_eq!(live.quantity, remaining);
        }
    }
});
