//! Submitting, matching, cancelling and reading the event stream.
//!
//! Run with `cargo run --example basic`.

use matching_engine_rs::{Engine, EventKind, Level, NewOrder, Reject, TimeInForce};

fn main() {
    let mut engine: Engine<i64, u64> = Engine::new();
    let mut events = engine.subscribe();

    let maker = engine.submit(NewOrder::sell(100, 5)).unwrap();
    let taker = engine
        .submit(NewOrder::buy(100, 3).time_in_force(TimeInForce::Ioc))
        .unwrap();

    let mut fills = Vec::new();
    while let Ok(event) = events.try_recv() {
        match event.kind {
            EventKind::Fill(fill) => fills.push(fill),
            EventKind::Done {
                id,
                filled,
                remaining,
                ..
            } => println!(
                "order {} done: filled {filled}, unfilled {remaining}",
                id.get()
            ),
            _ => {}
        }
    }

    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].taker, taker);
    assert_eq!(fills[0].maker, maker);
    assert_eq!(fills[0].price, 100);
    assert_eq!(fills[0].quantity, 3);

    let best_ask = engine.book().asks().next();
    assert_eq!(
        best_ask,
        Some(Level {
            price: 100,
            quantity: 2
        })
    );
    println!("best ask: {best_ask:?}");

    assert_eq!(engine.cancel(maker), Ok(2));

    let rejected = engine.submit(NewOrder::buy(100, 0));
    assert_eq!(rejected, Err(Reject::QuantityNotPositive));
    println!("zero quantity rejected: {rejected:?}");

    println!("last sequence: {}", engine.sequence().get());
}
