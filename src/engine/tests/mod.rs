mod model;
mod properties;

use super::Engine;
use crate::{NewOrder, OrderId, Sequence, Side};
use tokio::sync::broadcast::error::TryRecvError;

#[test]
fn a_new_engine_is_empty() {
    let engine: Engine = Engine::new();

    assert!(engine.book().is_empty());
    assert_eq!(engine.book().depth(), (0, 0));
    assert_eq!(engine.sequence(), Sequence::new(0));
}

#[test]
fn an_unknown_order_is_absent() {
    let engine: Engine = Engine::new();

    assert!(engine.order(OrderId::new(42)).is_none());
}

#[test]
fn the_book_starts_without_a_spread_or_mid() {
    let engine: Engine = Engine::new();

    assert!(engine.book().best_bid().is_none());
    assert!(engine.book().best_ask().is_none());
    assert!(engine.book().spread().is_none());
    assert!(engine.book().mid().is_none());
}

#[test]
fn a_new_engine_publishes_no_events() {
    let engine: Engine = Engine::new();
    let mut events = engine.subscribe();

    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
}

#[test]
fn cancelling_a_middle_order_leaves_a_tombstone() {
    let mut engine: Engine = Engine::new();
    let first = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let middle = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let last = engine.submit(NewOrder::sell(100, 1)).unwrap();

    assert_eq!(engine.cancel(middle), Ok(1));

    assert!(!engine.orders.contains_key(&middle));
    let queue = engine.queues.get(&(Side::Ask, 100)).expect("level queue");
    assert_eq!(
        queue.iter().copied().collect::<Vec<_>>(),
        vec![first, middle, last]
    );
}

#[test]
fn cancelling_the_front_or_back_does_not_tombstone() {
    let mut engine: Engine = Engine::new();
    let first = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let second = engine.submit(NewOrder::sell(100, 1)).unwrap();

    assert_eq!(engine.cancel(first), Ok(1));
    let queue = engine.queues.get(&(Side::Ask, 100)).expect("level queue");
    assert_eq!(queue.iter().copied().collect::<Vec<_>>(), vec![second]);

    assert_eq!(engine.cancel(second), Ok(1));
    assert!(!engine.queues.contains_key(&(Side::Ask, 100)));
}

#[test]
fn matching_skips_tombstones() {
    let mut engine: Engine = Engine::new();
    let first = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let middle = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let last = engine.submit(NewOrder::sell(100, 1)).unwrap();
    assert_eq!(engine.cancel(middle), Ok(1));

    engine.submit(NewOrder::buy(100, 2)).unwrap();

    assert!(engine.order(first).is_none());
    assert!(engine.order(last).is_none());
    assert!(!engine.queues.contains_key(&(Side::Ask, 100)));
}

#[test]
fn an_emptied_level_drops_its_tombstones() {
    let mut engine: Engine = Engine::new();
    let first = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let middle = engine.submit(NewOrder::sell(100, 1)).unwrap();
    let last = engine.submit(NewOrder::sell(100, 1)).unwrap();
    assert_eq!(engine.cancel(middle), Ok(1));

    assert_eq!(engine.cancel(first), Ok(1));
    assert_eq!(engine.cancel(last), Ok(1));
    assert!(!engine.queues.contains_key(&(Side::Ask, 100)));
}
