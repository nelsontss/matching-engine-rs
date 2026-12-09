//! Checkpoint and restore behaviour of the public engine API.

use matching_engine_rs::{
    CHECKPOINT_FORMAT_VERSION, Checkpoint, CheckpointError, CheckpointLevel, CheckpointOrder,
    DoneReason, Engine, Event, EventKind, NewOrder, OrderId, Reject, Sequence, Side,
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

fn level(side: Side, price: i64, orders: Vec<(u64, u64, u64)>) -> CheckpointLevel<i64, u64> {
    CheckpointLevel {
        side,
        price,
        orders: orders
            .into_iter()
            .map(|(id, remaining, filled)| CheckpointOrder {
                id: OrderId::new(id),
                remaining,
                filled,
            })
            .collect(),
    }
}

fn checkpoint(levels: Vec<CheckpointLevel<i64, u64>>) -> Checkpoint<i64, u64> {
    Checkpoint::new(OrderId::new(10), Sequence::new(0), levels)
}

#[test]
fn checkpoint_round_trips_state() {
    let mut engine = engine();
    let ask = engine.submit(NewOrder::sell(101, 5)).unwrap();
    let bid = engine.submit(NewOrder::buy(100, 3)).unwrap();
    let checkpoint = engine.checkpoint();

    let restored = Engine::<i64, u64>::restore(checkpoint.clone()).unwrap();

    assert_eq!(restored.checkpoint(), checkpoint);
    assert_eq!(restored.book().best_ask(), engine.book().best_ask());
    assert_eq!(restored.book().best_bid(), engine.book().best_bid());
    assert_eq!(restored.order(ask), engine.order(ask));
    assert_eq!(restored.order(bid), engine.order(bid));
    assert_eq!(restored.sequence(), engine.sequence());
}

#[test]
fn restore_preserves_fifo_across_tombstones() {
    let mut engine = engine();
    let first = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let middle = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let last = engine.submit(NewOrder::sell(100, 1)).unwrap();
    assert_eq!(engine.cancel(middle), Ok(1));

    let mut restored = Engine::<i64, u64>::restore(engine.checkpoint()).unwrap();
    let mut events = restored.subscribe();
    restored.submit(NewOrder::buy(100, 2)).unwrap();

    let makers: Vec<_> = drain(&mut events)
        .into_iter()
        .filter_map(|event| match event.kind {
            EventKind::Fill(fill) => Some(fill.maker),
            _ => None,
        })
        .collect();

    assert_eq!(makers, vec![first, last]);
}

#[test]
fn restore_preserves_partial_fill_totals() {
    let mut engine = engine();
    let maker = engine.submit(NewOrder::sell(100, 5)).unwrap();
    engine.submit(NewOrder::buy(100, 2)).unwrap();

    let mut restored = Engine::<i64, u64>::restore(engine.checkpoint()).unwrap();
    let mut events = restored.subscribe();

    assert_eq!(restored.cancel(maker), Ok(3));

    let events = drain(&mut events);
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
fn restored_engine_continues_identically() {
    let mut original = engine();
    original.submit(NewOrder::sell(101, 2)).unwrap();
    let mut restored = Engine::<i64, u64>::restore(original.checkpoint()).unwrap();

    let mut original_events = original.subscribe();
    let mut restored_events = restored.subscribe();

    let order = NewOrder::buy(101, 2);
    original.submit(order).unwrap();
    restored.submit(order).unwrap();

    assert_eq!(drain(&mut original_events), drain(&mut restored_events));
    assert_eq!(original.sequence(), restored.sequence());
    assert_eq!(original.book().best_ask(), restored.book().best_ask());
}

#[test]
fn empty_checkpoint_restores_an_empty_engine() {
    let checkpoint = Checkpoint::<i64, u64>::new(OrderId::new(1), Sequence::new(0), Vec::new());

    let mut restored = Engine::<i64, u64>::restore(checkpoint).unwrap();

    assert!(restored.book().is_empty());
    assert_eq!(restored.sequence(), Sequence::new(0));
    assert_eq!(
        restored.submit(NewOrder::buy(100, 1)).unwrap(),
        OrderId::new(1)
    );
}

#[test]
fn rejects_unsupported_version() {
    let mut checkpoint = checkpoint(Vec::new());
    checkpoint.format_version = CHECKPOINT_FORMAT_VERSION + 1;

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::UnsupportedVersion { .. })
    ));
}

#[test]
fn rejects_zero_next_id() {
    let checkpoint = Checkpoint::<i64, u64>::new(OrderId::new(0), Sequence::new(0), Vec::new());

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::InvalidNextId(_))
    ));
}

#[test]
fn rejects_invalid_order_id() {
    let checkpoint = checkpoint(vec![level(Side::Bid, 100, vec![(0, 1, 0)])]);

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::InvalidOrderId(_))
    ));
}

#[test]
fn rejects_order_id_not_below_next_id() {
    let checkpoint = checkpoint(vec![level(Side::Bid, 100, vec![(10, 1, 0)])]);

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::OrderIdNotBelowNextId(_))
    ));
}

#[test]
fn rejects_duplicate_order() {
    let checkpoint = checkpoint(vec![
        level(Side::Bid, 100, vec![(1, 1, 0)]),
        level(Side::Bid, 99, vec![(1, 1, 0)]),
    ]);

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::DuplicateOrder(_))
    ));
}

#[test]
fn rejects_non_positive_quantity() {
    let checkpoint = checkpoint(vec![level(Side::Bid, 100, vec![(1, 0, 0)])]);

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::NonPositiveQuantity(_))
    ));
}

#[test]
fn rejects_duplicate_level() {
    let checkpoint = checkpoint(vec![
        level(Side::Bid, 100, vec![(1, 1, 0)]),
        level(Side::Bid, 100, vec![(2, 1, 0)]),
    ]);

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::DuplicateLevel)
    ));
}

#[test]
fn rejects_empty_level() {
    let checkpoint = checkpoint(vec![level(Side::Bid, 100, Vec::new())]);

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::EmptyLevel)
    ));
}

#[test]
fn rejects_crossed_book() {
    let checkpoint = checkpoint(vec![
        level(Side::Bid, 100, vec![(1, 1, 0)]),
        level(Side::Ask, 99, vec![(2, 1, 0)]),
    ]);

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::CrossedBook)
    ));
}

#[test]
fn rejects_exhausted_next_id() {
    let checkpoint =
        Checkpoint::<i64, u64>::new(OrderId::new(u64::MAX), Sequence::new(0), Vec::new());

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::IdExhausted)
    ));
}

#[test]
fn rejects_exhausted_sequence() {
    let checkpoint =
        Checkpoint::<i64, u64>::new(OrderId::new(1), Sequence::new(u64::MAX), Vec::new());

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::SequenceExhausted)
    ));
}

#[test]
fn rejects_level_quantity_overflow() {
    let checkpoint = checkpoint(vec![level(
        Side::Bid,
        100,
        vec![(1, u64::MAX, 0), (2, 1, 0)],
    )]);

    assert!(matches!(
        Engine::<i64, u64>::restore(checkpoint),
        Err(CheckpointError::QuantityOverflow)
    ));
}

#[test]
fn an_exhausted_id_space_rejects_further_orders() {
    let checkpoint =
        Checkpoint::<i64, u64>::new(OrderId::new(u64::MAX - 1), Sequence::new(0), Vec::new());
    let mut engine = Engine::<i64, u64>::restore(checkpoint).unwrap();

    assert_eq!(
        engine.submit(NewOrder::buy(100, 1)).unwrap(),
        OrderId::new(u64::MAX - 1)
    );
    assert_eq!(
        engine.submit(NewOrder::buy(100, 1)),
        Err(Reject::IdExhausted)
    );
}
