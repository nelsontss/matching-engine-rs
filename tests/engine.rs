//! End-to-end behaviour of the public engine API.

use matching_engine_rs::{
    CancelError, DEFAULT_CAPACITY, DoneReason, Engine, Event, EventKind, Level, NewOrder, OrderId,
    Reject, Sequence, Side, TimeInForce,
};
use tokio::sync::broadcast;
use tokio::sync::broadcast::error::TryRecvError;

fn engine() -> Engine<i64, u64> {
    Engine::new()
}

fn drain(events: &mut broadcast::Receiver<Event<i64, u64>>) -> Vec<Event<i64, u64>> {
    let mut collected = Vec::new();

    loop {
        match events.try_recv() {
            Ok(event) => collected.push(event),
            Err(TryRecvError::Lagged(_)) => continue,
            Err(TryRecvError::Empty | TryRecvError::Closed) => break,
        }
    }

    collected
}

#[test]
fn a_gtc_order_rests_in_the_book() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    let id = engine.submit(NewOrder::buy(100, 5)).unwrap();

    assert_eq!(
        engine.book().best_bid(),
        Some(Level {
            price: 100,
            quantity: 5,
        })
    );
    assert_eq!(
        engine
            .order(id)
            .map(|order| (order.side, order.price, order.quantity)),
        Some((Side::Bid, 100, 5))
    );
    assert!(!engine.book().is_crossed());

    let events = drain(&mut subscription);
    assert!(matches!(
        events.first().map(|event| &event.kind),
        Some(EventKind::Accepted { id: accepted, .. }) if *accepted == id
    ));
    assert!(matches!(
        events.get(1).map(|event| &event.kind),
        Some(EventKind::Rested { id: rested, remaining: 5, .. }) if *rested == id
    ));
}

#[test]
fn a_crossing_order_trades_at_the_resting_price() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    let maker = engine.submit(NewOrder::sell(101, 4)).unwrap();
    let _ = drain(&mut subscription);
    let taker = engine.submit(NewOrder::buy(103, 3)).unwrap();

    assert_eq!(
        engine.book().best_ask(),
        Some(Level {
            price: 101,
            quantity: 1,
        })
    );
    assert!(!engine.book().is_crossed());

    let events = drain(&mut subscription);
    let fill = events
        .iter()
        .find_map(|event| match &event.kind {
            EventKind::Fill(fill) => Some(fill),
            _ => None,
        })
        .expect("expected a fill");

    assert_eq!(fill.taker, taker);
    assert_eq!(fill.maker, maker);
    assert_eq!(fill.taker_side, Side::Bid);
    assert_eq!(fill.price, 101);
    assert_eq!(fill.quantity, 3);
}

#[test]
fn a_fully_filled_taker_is_done() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    engine.submit(NewOrder::sell(101, 4)).unwrap();
    let taker = engine.submit(NewOrder::buy(101, 4)).unwrap();

    let events = drain(&mut subscription);
    let done = events.iter().find_map(|event| match &event.kind {
        EventKind::Done {
            id,
            reason,
            filled,
            remaining,
        } if *id == taker => Some((*reason, *filled, *remaining)),
        _ => None,
    });

    assert_eq!(done, Some((DoneReason::Filled, 4, 0)));
}

#[test]
fn an_ioc_order_cancels_its_unfilled_remainder() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    let id = engine
        .submit(NewOrder::buy(100, 5).time_in_force(TimeInForce::Ioc))
        .unwrap();

    assert!(engine.order(id).is_none());
    assert!(engine.book().is_empty());

    let events = drain(&mut subscription);
    assert!(events.iter().any(|event| matches!(
        &event.kind,
        EventKind::Done { id: done, reason: DoneReason::Cancelled, remaining: 5, .. } if *done == id
    )));
}

#[test]
fn a_fok_order_without_enough_liquidity_is_rejected() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();

    let result = engine.submit(NewOrder::buy(100, 5).time_in_force(TimeInForce::Fok));

    assert_eq!(result, Err(Reject::InsufficientLiquidity));
    assert!(engine.book().is_empty());
    assert!(drain(&mut subscription).is_empty());
}

#[test]
fn cancelling_a_resting_order_clears_its_level() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    let id = engine.submit(NewOrder::sell(101, 7)).unwrap();
    let _ = drain(&mut subscription);

    assert_eq!(engine.cancel(id), Ok(7));
    assert!(engine.order(id).is_none());
    assert!(engine.book().best_ask().is_none());
    assert_eq!(engine.cancel(id), Err(CancelError::Unknown(id)));

    let events = drain(&mut subscription);
    assert!(matches!(
        &events[0].kind,
        EventKind::LevelChanged {
            side: Side::Ask,
            price: 101,
            quantity: 0,
        }
    ));
    assert!(
        events
            .iter()
            .any(|event| matches!(&event.kind, EventKind::BboChanged { .. }))
    );
    assert!(matches!(
        events.last().map(|event| &event.kind),
        Some(EventKind::Done {
            id: done,
            reason: DoneReason::Cancelled,
            filled: 0,
            remaining: 7,
        }) if *done == id
    ));
}

#[test]
fn a_zero_quantity_order_changes_nothing() {
    let mut engine = engine();
    let before = engine.sequence();

    assert_eq!(
        engine.submit(NewOrder::buy(100, 0)),
        Err(Reject::QuantityNotPositive)
    );
    assert_eq!(engine.sequence(), before);
    assert!(engine.book().is_empty());
}

#[test]
fn every_subscription_receives_the_same_stream() {
    let mut engine = engine();
    let mut first = engine.subscribe();
    let mut second = engine.subscribe();

    engine.submit(NewOrder::buy(100, 5)).unwrap();

    let first_events = drain(&mut first);
    let second_events = drain(&mut second);

    assert!(!first_events.is_empty());
    assert_eq!(first_events, second_events);
}

#[test]
fn a_post_only_order_that_would_cross_is_rejected() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    engine.submit(NewOrder::sell(100, 5)).unwrap();
    let _ = drain(&mut subscription);

    let result = engine.submit(NewOrder::buy(100, 1).time_in_force(TimeInForce::PostOnly));

    assert_eq!(result, Err(Reject::WouldCross));
    assert_eq!(
        engine.book().best_ask(),
        Some(Level {
            price: 100,
            quantity: 5,
        })
    );
    assert!(drain(&mut subscription).is_empty());
}

#[test]
fn the_stream_publishes_the_best_bid_and_ask() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();

    engine.submit(NewOrder::buy(100, 5)).unwrap();
    engine.submit(NewOrder::sell(101, 3)).unwrap();

    let bbo: Vec<_> = drain(&mut subscription)
        .into_iter()
        .filter_map(|event| match event.kind {
            EventKind::BboChanged { bid, ask } => Some((bid, ask)),
            _ => None,
        })
        .collect();

    assert_eq!(
        bbo,
        vec![
            (
                Some(Level {
                    price: 100,
                    quantity: 5,
                }),
                None,
            ),
            (
                Some(Level {
                    price: 100,
                    quantity: 5,
                }),
                Some(Level {
                    price: 101,
                    quantity: 3,
                }),
            ),
        ]
    );
}

#[test]
fn a_fill_at_the_best_republishes_the_bbo() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    engine.submit(NewOrder::sell(100, 5)).unwrap();
    let _ = drain(&mut subscription);

    engine.submit(NewOrder::buy(100, 2)).unwrap();

    let last_bbo = drain(&mut subscription)
        .into_iter()
        .filter_map(|event| match event.kind {
            EventKind::BboChanged { bid, ask } => Some((bid, ask)),
            _ => None,
        })
        .next_back();

    assert_eq!(
        last_bbo,
        Some((
            None,
            Some(Level {
                price: 100,
                quantity: 3,
            }),
        ))
    );
}

#[test]
fn event_sequences_are_strictly_increasing() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();

    engine.submit(NewOrder::buy(100, 5)).unwrap();
    engine.submit(NewOrder::sell(101, 2)).unwrap();

    let events = drain(&mut subscription);
    assert!(
        events
            .windows(2)
            .all(|pair| pair[0].sequence < pair[1].sequence)
    );
    assert_eq!(
        events.last().map(|event| event.sequence),
        Some(engine.sequence())
    );
}

#[test]
fn a_negative_quantity_is_rejected() {
    let mut engine: Engine<i64, i64> = Engine::new();

    assert_eq!(
        engine.submit(NewOrder::buy(100, -5)),
        Err(Reject::QuantityNotPositive)
    );
    assert!(engine.book().is_empty());
}

#[test]
fn a_fok_order_with_enough_liquidity_fills_completely() {
    let mut engine = engine();
    let first = engine.submit(NewOrder::sell(100, 2)).unwrap();
    let second = engine.submit(NewOrder::sell(101, 3)).unwrap();

    let taker = engine
        .submit(NewOrder::buy(101, 5).time_in_force(TimeInForce::Fok))
        .unwrap();

    assert!(engine.order(first).is_none());
    assert!(engine.order(second).is_none());
    assert!(engine.order(taker).is_none());
    assert!(engine.book().is_empty());
}

#[test]
fn a_post_only_order_that_does_not_cross_rests() {
    let mut engine = engine();
    engine.submit(NewOrder::sell(101, 2)).unwrap();

    let id = engine
        .submit(NewOrder::buy(100, 5).time_in_force(TimeInForce::PostOnly))
        .unwrap();

    assert_eq!(engine.order(id).map(|order| order.quantity), Some(5));
    assert_eq!(
        engine.book().best_bid(),
        Some(Level {
            price: 100,
            quantity: 5,
        })
    );
}

#[test]
fn a_partially_filled_gtc_order_rests_its_remainder() {
    let mut engine = engine();
    engine.submit(NewOrder::sell(100, 2)).unwrap();

    let id = engine.submit(NewOrder::buy(100, 5)).unwrap();

    assert_eq!(engine.order(id).map(|order| order.quantity), Some(3));
    assert_eq!(
        engine.book().best_bid(),
        Some(Level {
            price: 100,
            quantity: 3,
        })
    );
}

#[test]
fn a_fully_consumed_maker_is_done() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    let maker = engine.submit(NewOrder::sell(100, 2)).unwrap();
    let _ = drain(&mut subscription);

    engine.submit(NewOrder::buy(100, 2)).unwrap();

    let events = drain(&mut subscription);
    assert!(events.iter().any(|event| matches!(
        &event.kind,
        EventKind::Done {
            id,
            reason: DoneReason::Filled,
            filled: 2,
            remaining: 0,
        } if *id == maker
    )));
}

#[test]
fn makers_fill_in_price_time_order() {
    let mut engine = engine();
    let first = engine.submit(NewOrder::sell(100, 2)).unwrap();
    let second = engine.submit(NewOrder::sell(100, 3)).unwrap();

    engine.submit(NewOrder::buy(100, 4)).unwrap();

    assert!(engine.order(first).is_none());
    assert_eq!(engine.order(second).map(|order| order.quantity), Some(1));
    assert_eq!(
        engine.book().best_ask(),
        Some(Level {
            price: 100,
            quantity: 1,
        })
    );
}

#[test]
fn the_first_order_gets_id_one() {
    let mut engine = engine();

    assert_eq!(
        engine.submit(NewOrder::buy(100, 5)).unwrap(),
        OrderId::new(1)
    );
}

#[test]
fn a_rejected_order_does_not_consume_an_id() {
    let mut engine = engine();

    assert!(engine.submit(NewOrder::buy(100, 0)).is_err());
    assert_eq!(
        engine.submit(NewOrder::buy(100, 5)).unwrap(),
        OrderId::new(1)
    );
}

#[test]
fn every_order_gets_exactly_one_done() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();

    let first_maker = engine.submit(NewOrder::sell(100, 5)).unwrap();
    let second_maker = engine.submit(NewOrder::sell(100, 5)).unwrap();
    let first_taker = engine.submit(NewOrder::buy(100, 7)).unwrap();
    let second_taker = engine.submit(NewOrder::buy(100, 3)).unwrap();

    let mut counts = std::collections::BTreeMap::new();
    for event in drain(&mut subscription) {
        if let EventKind::Done { id, .. } = event.kind {
            *counts.entry(id).or_insert(0_u32) += 1;
        }
    }

    assert_eq!(counts.get(&first_maker), Some(&1));
    assert_eq!(counts.get(&second_maker), Some(&1));
    assert_eq!(counts.get(&first_taker), Some(&1));
    assert_eq!(counts.get(&second_taker), Some(&1));
    assert_eq!(counts.len(), 4);
}

#[test]
fn cancelling_a_middle_order_preserves_fifo() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    let first = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let middle = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let last = engine.submit(NewOrder::sell(100, 1)).unwrap();
    assert_eq!(engine.cancel(middle), Ok(1));
    let _ = drain(&mut subscription);

    engine.submit(NewOrder::buy(100, 2)).unwrap();

    let fills: Vec<_> = drain(&mut subscription)
        .into_iter()
        .filter_map(|event| match event.kind {
            EventKind::Fill(fill) => Some(fill.maker),
            _ => None,
        })
        .collect();

    assert_eq!(fills, vec![first, last]);
}

#[test]
fn cancelling_a_partially_filled_order_reports_its_fill() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    let maker = engine.submit(NewOrder::sell(100, 5)).unwrap();
    engine.submit(NewOrder::buy(100, 2)).unwrap();
    let _ = drain(&mut subscription);

    assert_eq!(engine.cancel(maker), Ok(3));
    assert!(engine.book().best_ask().is_none());

    let events = drain(&mut subscription);
    assert!(events.iter().any(|event| matches!(
        &event.kind,
        EventKind::Done {
            id,
            reason: DoneReason::Cancelled,
            filled: 2,
            remaining: 3,
        } if *id == maker
    )));
}

#[test]
fn cancelling_behind_the_best_keeps_the_bbo() {
    let mut engine = engine();
    let best = engine.submit(NewOrder::buy(100, 5)).unwrap();
    let behind = engine.submit(NewOrder::buy(99, 3)).unwrap();
    let mut subscription = engine.subscribe();

    assert_eq!(engine.cancel(behind), Ok(3));

    assert!(engine.order(best).is_some());
    assert_eq!(
        engine.book().best_bid(),
        Some(Level {
            price: 100,
            quantity: 5,
        })
    );
    let events = drain(&mut subscription);
    assert!(
        !events
            .iter()
            .any(|event| matches!(&event.kind, EventKind::BboChanged { .. }))
    );
}

#[test]
fn cancelling_the_best_exposes_the_next_level() {
    let mut engine = engine();
    let top = engine.submit(NewOrder::buy(100, 5)).unwrap();
    let next = engine.submit(NewOrder::buy(99, 3)).unwrap();
    let mut subscription = engine.subscribe();

    assert_eq!(engine.cancel(top), Ok(5));

    let events = drain(&mut subscription);
    let bbo = events.iter().find_map(|event| match &event.kind {
        EventKind::BboChanged { bid, ask } => Some((*bid, *ask)),
        _ => None,
    });

    assert_eq!(
        bbo,
        Some((
            Some(Level {
                price: 99,
                quantity: 3,
            }),
            None,
        ))
    );
    assert!(engine.order(next).is_some());
}

#[test]
fn cancelling_an_unknown_order_changes_nothing() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    let unknown = OrderId::new(42);
    let before = engine.sequence();

    assert_eq!(engine.cancel(unknown), Err(CancelError::Unknown(unknown)));
    assert_eq!(engine.sequence(), before);
    assert!(drain(&mut subscription).is_empty());
}

#[test]
fn one_level_update_per_touched_level() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    engine.submit(NewOrder::sell(100, 1)).unwrap();
    engine.submit(NewOrder::sell(100, 1)).unwrap();
    let _ = drain(&mut subscription);

    engine.submit(NewOrder::buy(100, 2)).unwrap();

    let events = drain(&mut subscription);
    let level_changes: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::LevelChanged {
                side,
                price,
                quantity,
            } => Some((*side, *price, *quantity)),
            _ => None,
        })
        .collect();
    assert_eq!(level_changes, vec![(Side::Ask, 100, 0)]);

    let bbo_changes: Vec<_> = events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::BboChanged { bid, ask } => Some((*bid, *ask)),
            _ => None,
        })
        .collect();
    assert_eq!(bbo_changes, vec![(None, None)]);

    let fills = events
        .iter()
        .filter(|event| matches!(&event.kind, EventKind::Fill(_)))
        .count();
    assert_eq!(fills, 2);
}

#[test]
fn one_level_update_per_price_level_during_a_sweep() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    engine.submit(NewOrder::sell(100, 1)).unwrap();
    engine.submit(NewOrder::sell(101, 1)).unwrap();
    let _ = drain(&mut subscription);

    engine.submit(NewOrder::buy(101, 2)).unwrap();

    let level_changes: Vec<_> = drain(&mut subscription)
        .into_iter()
        .filter_map(|event| match event.kind {
            EventKind::LevelChanged {
                side,
                price,
                quantity,
            } => Some((side, price, quantity)),
            _ => None,
        })
        .collect();

    assert_eq!(
        level_changes,
        vec![(Side::Ask, 100, 0), (Side::Ask, 101, 0)]
    );
}

#[test]
fn cancelling_does_not_consume_an_id() {
    let mut engine = engine();
    let first = engine.submit(NewOrder::sell(100, 1)).unwrap();

    assert_eq!(engine.cancel(first), Ok(1));
    assert_eq!(
        engine.submit(NewOrder::sell(100, 1)).unwrap(),
        OrderId::new(2)
    );
}

#[test]
fn a_level_that_would_overflow_is_rejected() {
    let mut engine: Engine<i64, u64> = Engine::new();
    engine.submit(NewOrder::buy(100, u64::MAX)).unwrap();
    let sequence = engine.sequence();

    assert_eq!(
        engine.submit(NewOrder::buy(100, 1)),
        Err(Reject::QuantityOverflow)
    );
    assert_eq!(engine.sequence(), sequence);
    assert_eq!(
        engine.book().best_bid(),
        Some(Level {
            price: 100,
            quantity: u64::MAX,
        })
    );
}

#[test]
fn a_fok_plan_sum_does_not_overflow() {
    let mut engine = engine();
    engine.submit(NewOrder::sell(100, u64::MAX - 1)).unwrap();
    engine.submit(NewOrder::sell(101, u64::MAX)).unwrap();

    let id = engine
        .submit(NewOrder::buy(101, u64::MAX).time_in_force(TimeInForce::Fok))
        .unwrap();

    assert!(engine.order(id).is_none());
    assert_eq!(
        engine.book().best_ask(),
        Some(Level {
            price: 101,
            quantity: u64::MAX - 1,
        })
    );
}

#[test]
fn submit_with_events_collects_a_sweep_larger_than_the_broadcast_ring() {
    let mut engine: Engine<i64, u64> = Engine::new();
    for level in 0..1_024i64 {
        engine
            .submit_with_events(NewOrder::sell(100 + level, 1))
            .unwrap();
    }

    let before = engine.sequence();
    let (taker, events) = engine
        .submit_with_events(NewOrder::buy(2_000, 1_024))
        .unwrap();

    assert!(events.len() > DEFAULT_CAPACITY);
    let mut expected_sequence = before.get();
    for event in &events {
        expected_sequence += 1;
        assert_eq!(event.sequence, Sequence::new(expected_sequence));
    }
    assert_eq!(engine.sequence(), Sequence::new(expected_sequence));

    let mut accepted = 0;
    let mut fills = 0;
    let mut rested = 0;
    let mut done = 0;
    let mut level_changed = 0;
    let mut bbo_changed = 0;
    for event in &events {
        match event.kind {
            EventKind::Accepted { .. } => accepted += 1,
            EventKind::Fill(_) => fills += 1,
            EventKind::Rested { .. } => rested += 1,
            EventKind::Done { .. } => done += 1,
            EventKind::LevelChanged { .. } => level_changed += 1,
            EventKind::BboChanged { .. } => bbo_changed += 1,
            _ => {}
        }
    }
    assert_eq!(accepted, 1);
    assert_eq!(fills, 1_024);
    assert_eq!(rested, 0);
    assert_eq!(done, 1_025);
    assert_eq!(level_changed, 1_024);
    assert_eq!(bbo_changed, 1_024);
    assert_eq!(events.len(), 4_098);
    assert!(matches!(
        events.first().map(|event| &event.kind),
        Some(EventKind::Accepted { id, .. }) if *id == taker
    ));
    assert!(matches!(
        events.last().map(|event| &event.kind),
        Some(EventKind::Done {
            id,
            reason: DoneReason::Filled,
            ..
        }) if *id == taker
    ));
    assert!(engine.book().is_empty());
    assert!(engine.order(taker).is_none());
}

#[test]
fn collecting_and_broadcast_apis_produce_identical_events_and_state() {
    let mut broadcast_engine = engine();
    let mut subscription = broadcast_engine.subscribe();
    let mut collecting_engine = engine();

    let maker_b = broadcast_engine.submit(NewOrder::sell(100, 5)).unwrap();
    let (maker_c, maker_events) = collecting_engine
        .submit_with_events(NewOrder::sell(100, 5))
        .unwrap();
    assert_eq!(maker_b, maker_c);
    assert_eq!(maker_events, drain(&mut subscription));

    let second_b = broadcast_engine.submit(NewOrder::sell(100, 3)).unwrap();
    let (second_c, second_events) = collecting_engine
        .submit_with_events(NewOrder::sell(100, 3))
        .unwrap();
    assert_eq!(second_b, second_c);
    assert_eq!(second_events, drain(&mut subscription));

    let taker_b = broadcast_engine.submit(NewOrder::buy(100, 4)).unwrap();
    let (taker_c, taker_events) = collecting_engine
        .submit_with_events(NewOrder::buy(100, 4))
        .unwrap();
    assert_eq!(taker_b, taker_c);
    assert_eq!(taker_events, drain(&mut subscription));
    assert_eq!(
        broadcast_engine.checkpoint(),
        collecting_engine.checkpoint()
    );

    let cancelled_b = broadcast_engine.cancel(maker_b).unwrap();
    let (cancelled_c, cancel_events) = collecting_engine.cancel_with_events(maker_c).unwrap();
    assert_eq!(cancelled_b, cancelled_c);
    assert_eq!(cancel_events, drain(&mut subscription));
    assert_eq!(
        broadcast_engine.checkpoint(),
        collecting_engine.checkpoint()
    );
    assert_eq!(
        broadcast_engine.book().bids().collect::<Vec<_>>(),
        collecting_engine.book().bids().collect::<Vec<_>>()
    );
    assert_eq!(
        broadcast_engine.book().asks().collect::<Vec<_>>(),
        collecting_engine.book().asks().collect::<Vec<_>>()
    );

    assert_eq!(
        broadcast_engine.submit(NewOrder::buy(100, 0)),
        Err(Reject::QuantityNotPositive)
    );
    assert_eq!(
        collecting_engine.submit_with_events(NewOrder::buy(100, 0)),
        Err(Reject::QuantityNotPositive)
    );
    assert!(drain(&mut subscription).is_empty());
    assert_eq!(
        broadcast_engine.checkpoint(),
        collecting_engine.checkpoint()
    );
}

#[test]
fn rejected_collecting_commands_emit_nothing_and_leave_state_unchanged() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();
    engine.submit(NewOrder::sell(100, 1)).unwrap();
    let _ = drain(&mut subscription);
    let checkpoint = engine.checkpoint();
    let sequence = engine.sequence();
    let mut callback_events = Vec::new();

    assert_eq!(
        engine.submit_with_events(NewOrder::buy(100, 0)),
        Err(Reject::QuantityNotPositive)
    );
    assert_eq!(
        engine.submit_with_events(NewOrder::buy(100, 2).time_in_force(TimeInForce::PostOnly)),
        Err(Reject::WouldCross)
    );
    assert_eq!(
        engine.submit_with_events(NewOrder::buy(100, 2).time_in_force(TimeInForce::Fok)),
        Err(Reject::InsufficientLiquidity)
    );
    assert_eq!(
        engine.cancel_with_events(OrderId::new(999)),
        Err(CancelError::Unknown(OrderId::new(999)))
    );
    assert_eq!(
        engine.submit_to(NewOrder::buy(100, 0), |event| callback_events.push(event)),
        Err(Reject::QuantityNotPositive)
    );
    assert_eq!(
        engine.cancel_to(OrderId::new(999), |event| callback_events.push(event)),
        Err(CancelError::Unknown(OrderId::new(999)))
    );

    assert!(callback_events.is_empty());
    assert_eq!(engine.checkpoint(), checkpoint);
    assert_eq!(engine.sequence(), sequence);
    assert!(drain(&mut subscription).is_empty());

    let (id, _) = engine.submit_with_events(NewOrder::buy(99, 1)).unwrap();
    assert_eq!(id, OrderId::new(2));
}

#[test]
fn collecting_cancel_paths_match_broadcast() {
    let mut broadcast_engine = engine();
    let mut subscription = broadcast_engine.subscribe();
    let mut collecting_engine = engine();
    let mut callback_engine = engine();

    let id_b = broadcast_engine.submit(NewOrder::sell(100, 5)).unwrap();
    let _ = drain(&mut subscription);
    let (id_c, _) = collecting_engine
        .submit_with_events(NewOrder::sell(100, 5))
        .unwrap();
    let mut callback_events = Vec::new();
    let id_cb = callback_engine
        .submit_to(NewOrder::sell(100, 5), |event| callback_events.push(event))
        .unwrap();
    callback_events.clear();
    assert_eq!(id_b, id_c);
    assert_eq!(id_b, id_cb);

    let removed_b = broadcast_engine.cancel(id_b).unwrap();
    let broadcast_events = drain(&mut subscription);
    let (removed_c, collecting_events) = collecting_engine.cancel_with_events(id_c).unwrap();
    let removed_cb = callback_engine
        .cancel_to(id_cb, |event| callback_events.push(event))
        .unwrap();

    assert_eq!(removed_b, 5);
    assert_eq!(removed_b, removed_c);
    assert_eq!(removed_b, removed_cb);
    assert_eq!(collecting_events, broadcast_events);
    assert_eq!(callback_events, broadcast_events);
    assert_eq!(
        broadcast_engine.checkpoint(),
        collecting_engine.checkpoint()
    );
    assert_eq!(broadcast_engine.checkpoint(), callback_engine.checkpoint());
    assert!(
        collecting_events
            .iter()
            .any(|event| matches!(event.kind, EventKind::Done { .. }))
    );
}

#[test]
fn submit_to_streams_the_same_events_as_submit_with_events() {
    let mut collecting = engine();
    let mut callback_engine = engine();
    let (_, setup_events) = collecting
        .submit_with_events(NewOrder::sell(100, 3))
        .unwrap();
    let mut callback_events = Vec::new();
    callback_engine
        .submit_to(NewOrder::sell(100, 3), |event| callback_events.push(event))
        .unwrap();
    assert_eq!(callback_events, setup_events);
    callback_events.clear();

    let (taker_a, events_a) = collecting
        .submit_with_events(NewOrder::buy(100, 5))
        .unwrap();
    let taker_b = callback_engine
        .submit_to(NewOrder::buy(100, 5), |event| callback_events.push(event))
        .unwrap();

    assert_eq!(taker_a, taker_b);
    assert_eq!(callback_events, events_a);
    assert_eq!(collecting.checkpoint(), callback_engine.checkpoint());
}

#[test]
fn collecting_sequences_continue_after_restore() {
    let mut original = engine();
    original.submit_with_events(NewOrder::sell(100, 5)).unwrap();
    original.submit_with_events(NewOrder::sell(101, 5)).unwrap();
    let checkpoint = original.checkpoint();

    let mut restored = Engine::<i64, u64>::restore(checkpoint).unwrap();
    let restored_sequence = restored.sequence();
    let (maker, submit_events) = restored.submit_with_events(NewOrder::sell(102, 5)).unwrap();
    assert_eq!(
        submit_events.first().map(|event| event.sequence),
        Some(Sequence::new(restored_sequence.get() + 1))
    );
    let after_submit = restored.sequence();
    assert_eq!(
        submit_events.last().map(|event| event.sequence),
        Some(after_submit)
    );

    let (removed, cancel_events) = restored.cancel_with_events(maker).unwrap();
    assert_eq!(removed, 5);
    let mut expected = after_submit.get();
    for event in &cancel_events {
        expected += 1;
        assert_eq!(event.sequence, Sequence::new(expected));
    }
    assert_eq!(restored.sequence(), Sequence::new(expected));

    let mut live = engine();
    live.submit_with_events(NewOrder::sell(100, 5)).unwrap();
    live.submit_with_events(NewOrder::sell(101, 5)).unwrap();
    let live_maker = live.submit_with_events(NewOrder::sell(102, 5)).unwrap().0;
    assert_eq!(live.cancel_with_events(live_maker).unwrap().0, 5);
    assert_eq!(restored.checkpoint(), live.checkpoint());
}

#[test]
fn collecting_methods_do_not_publish_to_broadcast_subscribers() {
    let mut engine = engine();
    let mut subscription = engine.subscribe();

    let (id, events) = engine.submit_with_events(NewOrder::buy(100, 1)).unwrap();
    assert!(!events.is_empty());
    assert!(matches!(subscription.try_recv(), Err(TryRecvError::Empty)));

    engine.cancel_with_events(id).unwrap();
    assert!(matches!(subscription.try_recv(), Err(TryRecvError::Empty)));

    let mut callback_events = Vec::new();
    engine
        .submit_to(NewOrder::buy(101, 1), |event| callback_events.push(event))
        .unwrap();
    assert!(!callback_events.is_empty());
    assert!(matches!(subscription.try_recv(), Err(TryRecvError::Empty)));

    let broadcast_id = engine.submit(NewOrder::buy(102, 1)).unwrap();
    let broadcast_events = drain(&mut subscription);
    assert_eq!(
        broadcast_events.first().map(|event| event.sequence),
        Some(Sequence::new(
            engine.sequence().get() - broadcast_events.len() as u64 + 1
        ))
    );
    assert!(matches!(
        broadcast_events.first().map(|event| &event.kind),
        Some(EventKind::Accepted { id, .. }) if *id == broadcast_id
    ));
}
