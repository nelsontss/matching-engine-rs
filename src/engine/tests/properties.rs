use std::collections::BTreeSet;

use orderbook_l2::OrderBook;
use proptest::prelude::*;
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::TryRecvError;

use super::model::ModelBook;
use crate::engine::Engine;
use crate::reference::ReferenceEngine;
use crate::{Event, EventKind, NewOrder, OrderId, Side, TimeInForce};

#[derive(Clone, Debug)]
enum Command {
    Submit {
        side: Side,
        price: i64,
        quantity: u64,
        time_in_force: TimeInForce,
    },
    Cancel(u64),
}

enum Applied {
    Rejected,
    Submit {
        id: OrderId,
        side: Side,
        price: i64,
        quantity: u64,
        time_in_force: TimeInForce,
        expected_fill: u64,
    },
    Cancel,
}

fn time_in_force() -> impl Strategy<Value = TimeInForce> {
    prop_oneof![
        Just(TimeInForce::Gtc),
        Just(TimeInForce::PostOnly),
        Just(TimeInForce::Ioc),
        Just(TimeInForce::Fok),
    ]
}

fn command() -> impl Strategy<Value = Command> {
    let submit = (
        prop_oneof![Just(Side::Bid), Just(Side::Ask)],
        95i64..=105,
        0u64..=10,
        time_in_force(),
    )
        .prop_map(|(side, price, quantity, time_in_force)| Command::Submit {
            side,
            price,
            quantity,
            time_in_force,
        });

    prop_oneof![submit, (1u64..=200).prop_map(Command::Cancel)]
}

fn command_sequences() -> impl Strategy<Value = Vec<Command>> {
    prop::collection::vec(command(), 0..40)
}

fn commands_and_split() -> impl Strategy<Value = (Vec<Command>, usize)> {
    command_sequences().prop_flat_map(|commands| {
        let split = 0..=commands.len();
        (Just(commands), split)
    })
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

fn expectations(
    model: &ModelBook,
    side: Side,
    price: i64,
    quantity: u64,
    time_in_force: TimeInForce,
) -> (bool, u64) {
    if quantity == 0 {
        return (false, 0);
    }

    let available = model.crossing_liquidity(side, price);

    match time_in_force {
        TimeInForce::PostOnly => (!model.would_cross(side, price), 0),
        TimeInForce::Fok => (available >= quantity, quantity),
        TimeInForce::Gtc | TimeInForce::Ioc => (true, quantity.min(available)),
    }
}

fn apply(engine: &mut Engine<i64, u64>, command: &Command) -> bool {
    match command {
        Command::Submit {
            side,
            price,
            quantity,
            time_in_force,
        } => engine
            .submit(new_order(*side, *price, *quantity, *time_in_force))
            .is_ok(),
        Command::Cancel(id) => engine.cancel(OrderId::new(*id)).is_ok(),
    }
}

fn drain(events: &mut broadcast::Receiver<Event<i64, u64>>) -> Vec<Event<i64, u64>> {
    let mut collected = Vec::new();

    loop {
        match events.try_recv() {
            Ok(event) => collected.push(event),
            Err(TryRecvError::Lagged(skipped)) => {
                panic!("property test exceeded broadcast capacity: {skipped}")
            }
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
        }
    }

    collected
}

fn assert_books_equal(mirror: &OrderBook<i64, u64>, book: &OrderBook<i64, u64>) {
    let mirror_bids: Vec<_> = mirror.bids().collect();
    let book_bids: Vec<_> = book.bids().collect();
    assert_eq!(
        mirror_bids, book_bids,
        "mirrored bids differ from the engine"
    );

    let mirror_asks: Vec<_> = mirror.asks().collect();
    let book_asks: Vec<_> = book.asks().collect();
    assert_eq!(
        mirror_asks, book_asks,
        "mirrored asks differ from the engine"
    );
}

#[derive(Debug, PartialEq, Eq)]
struct Fingerprint {
    sequence: u64,
    next_id: u64,
    bids: Vec<(i64, u64)>,
    asks: Vec<(i64, u64)>,
    orders: Vec<(OrderId, Side, i64, u64, u64)>,
    queues: Vec<((Side, i64), Vec<OrderId>)>,
}

fn fingerprint(engine: &Engine<i64, u64>) -> Fingerprint {
    let mut orders: Vec<_> = engine
        .orders
        .iter()
        .map(|(id, live)| {
            (
                *id,
                live.resting.side,
                live.resting.price,
                live.resting.quantity,
                live.filled,
            )
        })
        .collect();
    orders.sort_by_key(|entry| entry.0);

    Fingerprint {
        sequence: engine.sequence().get(),
        next_id: engine.next_id,
        bids: engine
            .book()
            .bids()
            .map(|level| (level.price, level.quantity))
            .collect(),
        asks: engine
            .book()
            .asks()
            .map(|level| (level.price, level.quantity))
            .collect(),
        orders,
        queues: engine
            .queues
            .iter()
            .map(|(key, queue)| {
                (
                    *key,
                    queue
                        .iter()
                        .filter(|id| engine.orders.contains_key(*id))
                        .copied()
                        .collect(),
                )
            })
            .collect(),
    }
}

fn run(commands: &[Command]) -> (Fingerprint, Vec<Event<i64, u64>>) {
    let mut engine = Engine::new();
    let mut events = engine.subscribe();

    for command in commands {
        apply(&mut engine, command);
    }

    (fingerprint(&engine), drain(&mut events))
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 256, ..ProptestConfig::default() })]

    #[test]
    fn random_commands_keep_invariants(commands in command_sequences()) {
        let mut engine = Engine::new();
        let mut events = engine.subscribe();
        let mut model = ModelBook::new();
        let mut mirror = OrderBook::<i64, u64>::new();
        let mut previous = fingerprint(&engine);
        let mut last_sequence = engine.sequence();

        for command in &commands {
            let sequence = engine.sequence();
            let bbo_before = model.bbo();

            let applied = match command {
                Command::Submit {
                    side,
                    price,
                    quantity,
                    time_in_force,
                } => {
                    let (accept, expected_fill) =
                        expectations(&model, *side, *price, *quantity, *time_in_force);
                    let result =
                        engine.submit(new_order(*side, *price, *quantity, *time_in_force));

                    prop_assert_eq!(result.is_ok(), accept, "execution expectation mismatch");

                    match result {
                        Ok(id) => Applied::Submit {
                            id,
                            side: *side,
                            price: *price,
                            quantity: *quantity,
                            time_in_force: *time_in_force,
                            expected_fill,
                        },
                        Err(_) => Applied::Rejected,
                    }
                }
                Command::Cancel(id) => {
                    let id = OrderId::new(*id);

                    if engine.cancel(id).is_ok() {
                        model.cancel_booked(id);
                        Applied::Cancel
                    } else {
                        Applied::Rejected
                    }
                }
            };

            engine.check_invariants();

            let emitted = drain(&mut events);
            for event in &emitted {
                prop_assert_eq!(event.sequence.get(), last_sequence.get() + 1);
                last_sequence = event.sequence;

                model.observe(event);

                if let EventKind::LevelChanged { side, price, quantity } = &event.kind {
                    mirror.set_level(*side, *price, *quantity).unwrap();
                }
            }

            let level_events = emitted
                .iter()
                .filter(|event| matches!(&event.kind, EventKind::LevelChanged { .. }))
                .count();
            let fill_levels: BTreeSet<_> = emitted
                .iter()
                .filter_map(|event| match &event.kind {
                    EventKind::Fill(fill) => Some((fill.taker_side.opposite(), fill.price)),
                    _ => None,
                })
                .collect();
            let rests = emitted
                .iter()
                .filter(|event| matches!(&event.kind, EventKind::Rested { .. }))
                .count();
            let mutations =
                fill_levels.len() + rests + usize::from(matches!(&applied, Applied::Cancel));
            prop_assert_eq!(level_events, mutations, "level event count mismatch");

            for (index, event) in emitted.iter().enumerate() {
                if matches!(&event.kind, EventKind::BboChanged { .. }) {
                    prop_assert!(index > 0, "BBO event has no preceding level change");
                    prop_assert!(
                        matches!(&emitted[index - 1].kind, EventKind::LevelChanged { .. }),
                        "BBO event does not follow a level change"
                    );
                }
            }

            if model.bbo() != bbo_before {
                prop_assert!(
                    emitted
                        .iter()
                        .any(|event| matches!(&event.kind, EventKind::BboChanged { .. })),
                    "top of book changed without an event"
                );
            }

            match &applied {
                Applied::Rejected => {
                    prop_assert_eq!(&fingerprint(&engine), &previous);
                    prop_assert_eq!(engine.sequence(), sequence);
                    prop_assert!(emitted.is_empty());
                }
                Applied::Cancel => {
                    prop_assert!(engine.sequence() > sequence);
                }
                Applied::Submit {
                    id,
                    side,
                    price,
                    quantity,
                    time_in_force,
                    expected_fill,
                } => {
                    prop_assert!(engine.sequence() > sequence);

                    let accepted = emitted.first().expect("accepted submit emitted no events");
                    match &accepted.kind {
                        EventKind::Accepted {
                            id: event_id,
                            side: event_side,
                            price: event_price,
                            quantity: event_quantity,
                            time_in_force: event_time_in_force,
                        } => {
                            prop_assert_eq!(*event_id, *id);
                            prop_assert_eq!(*event_side, *side);
                            prop_assert_eq!(*event_price, *price);
                            prop_assert_eq!(*event_quantity, *quantity);
                            prop_assert_eq!(*event_time_in_force, *time_in_force);
                        }
                        _ => prop_assert!(false, "first event is not Accepted"),
                    }

                    prop_assert_eq!(
                        model.filled(*id),
                        *expected_fill,
                        "filled quantity does not match crossing liquidity"
                    );

                    if *expected_fill == *quantity {
                        prop_assert!(model.done(*id), "fully filled order is not done");
                    }

                    match *time_in_force {
                        TimeInForce::Gtc | TimeInForce::PostOnly => {
                            if *expected_fill < *quantity {
                                prop_assert!(model.booked(*id), "unfilled residual did not rest");
                            }
                        }
                        TimeInForce::Ioc => {
                            if *expected_fill < *quantity {
                                prop_assert!(
                                    model.done(*id) && !model.booked(*id),
                                    "IOC residual was not cancelled"
                                );
                            }
                        }
                        TimeInForce::Fok => {
                            prop_assert_eq!(*expected_fill, *quantity);
                            prop_assert!(model.done(*id), "filled FOK order is not done");
                        }
                    }
                }
            }

            prop_assert_eq!(engine.sequence(), last_sequence);

            model.assert_matches(&engine);
            assert_books_equal(&mirror, engine.book());

            previous = fingerprint(&engine);
        }
    }

    #[test]
    fn command_sequences_replay_identically(commands in command_sequences()) {
        let first = run(&commands);
        let second = run(&commands);

        prop_assert_eq!(first, second);
    }

    #[test]
    fn checkpoint_restores_state(commands in command_sequences()) {
        let mut engine = Engine::new();

        for command in &commands {
            apply(&mut engine, command);
        }

        let checkpoint = engine.checkpoint();
        let restored = Engine::<i64, u64>::restore(checkpoint.clone()).unwrap();

        prop_assert_eq!(&fingerprint(&engine), &fingerprint(&restored));
        prop_assert_eq!(restored.checkpoint(), checkpoint);
    }

    #[test]
    fn checkpoint_continues_identically((commands, split) in commands_and_split()) {
        let mut original = Engine::new();

        for command in &commands[..split] {
            apply(&mut original, command);
        }

        let mut restored = Engine::<i64, u64>::restore(original.checkpoint()).unwrap();
        let mut original_events = original.subscribe();
        let mut restored_events = restored.subscribe();

        for command in &commands[split..] {
            apply(&mut original, command);
            apply(&mut restored, command);
        }

        prop_assert_eq!(&fingerprint(&original), &fingerprint(&restored));
        prop_assert_eq!(drain(&mut original_events), drain(&mut restored_events));
    }

    #[test]
    fn engine_matches_reference(commands in command_sequences()) {
        let mut engine = Engine::new();
        let mut events = engine.subscribe();
        let mut reference = ReferenceEngine::new();

        for command in &commands {
            match command {
                Command::Submit {
                    side,
                    price,
                    quantity,
                    time_in_force,
                } => {
                    let order = new_order(*side, *price, *quantity, *time_in_force);
                    let (expected_result, expected_fills) = reference.submit(order);
                    let actual_result = engine.submit(order);

                    prop_assert_eq!(&actual_result, &expected_result);

                    let actual_fills: Vec<_> = drain(&mut events)
                        .into_iter()
                        .filter_map(|event| match event.kind {
                            EventKind::Fill(fill) => Some(fill),
                            _ => None,
                        })
                        .collect();
                    prop_assert_eq!(actual_fills, expected_fills);
                }
                Command::Cancel(id) => {
                    let id = OrderId::new(*id);
                    let expected = reference.cancel(id);
                    let actual = engine.cancel(id);

                    prop_assert_eq!(&actual, &expected);
                    let _ = drain(&mut events);
                }
            }

            let (expected_bids, expected_asks) = reference.levels();
            let actual_bids: Vec<_> = engine.book().bids().collect();
            let actual_asks: Vec<_> = engine.book().asks().collect();
            prop_assert_eq!(actual_bids, expected_bids);
            prop_assert_eq!(actual_asks, expected_asks);

            let mut actual_orders: Vec<_> = engine
                .orders
                .iter()
                .map(|(id, live)| {
                    (
                        *id,
                        live.resting.side,
                        live.resting.price,
                        live.resting.quantity,
                        live.filled,
                    )
                })
                .collect();
            actual_orders.sort_by_key(|order| order.0);

            prop_assert_eq!(actual_orders, reference.live_orders());
        }
    }

    #[test]
    fn collecting_and_broadcast_agree(commands in command_sequences()) {
        let mut broadcast_engine = Engine::new();
        let mut collecting_engine = Engine::new();
        let mut events = broadcast_engine.subscribe();

        for command in &commands {
            match command {
                Command::Submit {
                    side,
                    price,
                    quantity,
                    time_in_force,
                } => {
                    let order = new_order(*side, *price, *quantity, *time_in_force);
                    let broadcast_result = broadcast_engine.submit(order);
                    let collecting_result = collecting_engine.submit_with_events(order);
                    let published = drain(&mut events);

                    match (broadcast_result, collecting_result) {
                        (Ok(broadcast_id), Ok((collecting_id, collected))) => {
                            prop_assert_eq!(broadcast_id, collecting_id);
                            prop_assert_eq!(collected, published);
                        }
                        (Err(broadcast_error), Err(collecting_error)) => {
                            prop_assert_eq!(broadcast_error, collecting_error);
                            prop_assert!(published.is_empty());
                        }
                        (broadcast_outcome, collecting_outcome) => prop_assert!(
                            false,
                            "outcomes diverged: {:?} vs {:?}",
                            broadcast_outcome,
                            collecting_outcome
                        ),
                    }
                }
                Command::Cancel(id) => {
                    let id = OrderId::new(*id);
                    let broadcast_result = broadcast_engine.cancel(id);
                    let collecting_result = collecting_engine.cancel_with_events(id);
                    let published = drain(&mut events);

                    match (broadcast_result, collecting_result) {
                        (Ok(broadcast_quantity), Ok((collecting_quantity, collected))) => {
                            prop_assert_eq!(broadcast_quantity, collecting_quantity);
                            prop_assert_eq!(collected, published);
                        }
                        (Err(broadcast_error), Err(collecting_error)) => {
                            prop_assert_eq!(broadcast_error, collecting_error);
                            prop_assert!(published.is_empty());
                        }
                        (broadcast_outcome, collecting_outcome) => prop_assert!(
                            false,
                            "outcomes diverged: {:?} vs {:?}",
                            broadcast_outcome,
                            collecting_outcome
                        ),
                    }
                }
            }

            prop_assert_eq!(
                broadcast_engine.checkpoint(),
                collecting_engine.checkpoint()
            );
        }
    }
}
