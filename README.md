# matching-engine-rs

A generic, exchange-agnostic **matching engine** in Rust.

It accepts limit orders, matches them against resting liquidity under price-time
priority, and publishes every state change as a totally ordered event stream.
It does no I/O, keeps no balances, owns no clock, and takes a single writer.

## Install

```toml
[dependencies]
matching-engine-rs = "0.2"
```

Rust 1.85 or newer. Pre-1.0: the API may change between minor versions.

## Quick start

```rust
use matching_engine_rs::{Engine, EventKind, NewOrder, TimeInForce};

fn main() {
    let mut engine: Engine<i64, u64> = Engine::new();
    let mut events = engine.subscribe();

    let maker = engine.submit(NewOrder::sell(100, 5)).unwrap();
    engine
        .submit(NewOrder::buy(100, 3).time_in_force(TimeInForce::Ioc))
        .unwrap();

    while let Ok(event) = events.try_recv() {
        if let EventKind::Fill(fill) = event.kind {
            println!(
                "{} traded {} @ {} against order {}",
                fill.taker.get(),
                fill.quantity,
                fill.price,
                fill.maker.get()
            );
        }
    }

    assert_eq!(engine.book().asks().next().unwrap().quantity, 2);
    engine.cancel(maker).unwrap();
}
```

`cargo run --example basic` runs a complete version of this with assertions on
the events, the book and the cancellation.

## How it works

**Submission returns an identity, not fills.** `Engine::submit` validates the
order, matches it, and returns `Ok(OrderId)` or a `Reject`. The fills, the
resting remainder and the final disposition arrive as events. `Engine::cancel`
returns the quantity removed and publishes the matching events.

**Events are the source of truth.** A submit publishes `Accepted` first.
Matching then emits `Fill` per trade, `LevelChanged` for each level after its
trades, `BboChanged` when the top of book moves, and `Done` for every maker that
filled. The taker's own `Rested` or `Done` comes last. Each event carries a
`Sequence` that increases by one per event, so a consumer can detect a gap and
resynchronise.

**Subscriptions share one bounded ring.** `Engine::subscribe` returns a
`tokio::sync::broadcast::Receiver<Event<P, Q>>`. The buffer holds
`DEFAULT_CAPACITY` (4,096) events unless `Engine::with_capacity` says otherwise.
A slow subscriber is not allowed to block matching: it loses the oldest events
and sees `RecvError::Lagged`. Subscribe before the commands you care about, and
use the sequence numbers to notice what was lost.

**Commands can collect their events synchronously.** `Engine::submit_with_events`
and `Engine::cancel_with_events` return every event a command produced, in
order, without touching the broadcast ring. A 1,024-level sweep emits 4,098
events and loses none of them. `Engine::submit_to` and `Engine::cancel_to` are
the callback forms and avoid allocating the event vector; the callback runs
synchronously, must be cheap and infallible, and must not do I/O or call back
into the engine. Collecting methods advance the sequence but do not publish to
broadcast subscribers, so do not mix them with a subscriber that expects a
complete stream; `submit` and `cancel` remain the broadcast sinks. Rejections
emit nothing and leave the engine unchanged on both paths.

**The book is a read-only view.** `Engine::book` exposes the aggregated
`orderbook_l2::OrderBook` the engine maintains, and `Engine::order` returns a
single live order. Both are for queries and reporting; they are not a second
source of truth.

**Time in force** is a property of the order, not a flag:

| Value | Behaviour |
| --- | --- |
| `Gtc` | Matches what it can, rests the remainder until filled or cancelled. |
| `PostOnly` | Rejected with `WouldCross` if it would trade immediately. |
| `Ioc` | Matches what it can, cancels the remainder. |
| `Fok` | Rejected with `InsufficientLiquidity` unless it fills completely. |

**Rejections** are explicit and leave the engine untouched:

| Error | Cause |
| --- | --- |
| `QuantityNotPositive` | Zero or negative quantity. |
| `WouldCross` | Post-only order that would trade immediately. |
| `InsufficientLiquidity` | Fill-or-kill order that cannot fill completely. |
| `QuantityOverflow` | The level total would overflow the quantity type. |
| `IdExhausted` | No order ids remain. |

**Checkpoints** export and rebuild the whole in-memory state.
`Engine::checkpoint()` captures the id and sequence watermarks plus every live
order in FIFO order; `Engine::restore()` validates that state and rebuilds an
engine from it. Serialization and durability belong to the caller, and
consumers resynchronise from the checkpoint's sequence.

**Quantities** must implement `CheckedQuantity`. Level and crossing sums are
checked, and a command that would overflow is rejected rather than wrapping.

## Performance

Single writer, single thread, in memory, no I/O, no persistence.
`Engine<i64, u64>`, Criterion mean estimates in a release build on an Apple M4
(24 GiB, macOS 26.6.2, rustc 1.94.1):

| Workload | Per operation | Rate |
| --- | --- | --- |
| Submit into an empty book | 251 ns | 4.0 M/s |
| Submit 10k orders at one price | 109 ns/order | 9.2 M/s |
| Submit 10k orders, new price each | 216 ns/order | 4.6 M/s |
| Submit 10k orders into a 10k-level book | 227 ns/order | 4.4 M/s |
| Cancel, 10k orders, front / middle / back | 94 / 100 / 99 ns | ~10 M/s |
| Cancel an unknown id | 5.8 ns | — |
| Sweep 1k price levels | 148 ns/fill | 6.8 M fills/s |
| Sweep 1k orders at one price | 49 ns/fill | 20 M fills/s |
| Sweep 1k levels with 16 subscribers | 256 ns/fill | 3.9 M fills/s |
| Mixed 50/50 submit/cancel, 1k operations | 152 ns/op | 6.6 M ops/s |
| Fill-or-kill accepted over 1k levels | 142 ns/fill | 7.0 M fills/s |
| Fill-or-kill rejected | 5.8 ns | — |
| Rest with 16 subscribers | 432 ns/submit | 2.3 M/s |

Read it as order-of-magnitude, not as a spec. The shape matters more than the
digits: cost tracks the number of price levels touched, not the number of
resting orders. Submitting at a new price and submitting into a 10k-level book
cost the same, and a sweep pays per level crossed. Cancellation is flat in queue
position because removal is tombstoned, so front, middle and back all land
around 100 ns. Fan-out is cheap: sixteen subscribers add about 100 ns per
touched level.

These are averages on a laptop, with no network, no WAL and no contention from
another thread. They say nothing about tail latency, long-run memory growth or
behaviour under a slow subscriber; those need a pinned target host and a soak
run, which this repository does not claim to have.

Reproduce with `cargo bench`; `benches/README.md` describes each suite and how
to read the elements-per-second numbers, and Criterion writes an HTML report to
`target/criterion/report/index.html`.

## What it is not

- **Not a market data tool.** Producing an aggregated L2 view is a separate
  concern with its own cost profile; the engine may publish one, it is not one.
- **Not concurrent.** Matching has a sequence, so the engine will take one
  writer and a totally ordered input stream. Ordering is the caller's job.
- **Not a storage layer.** Serialization and durability sit outside;
  `Engine::checkpoint` and `Engine::restore` export and rebuild the in-memory
  state for the caller to persist.
- **Not a risk system.** Balances, position limits, self-trade prevention and
  fees belong to the exchange around the engine.

## Layout

```text
src/lib.rs          crate root and re-exports
src/engine/         the engine, matching and checkpoints
src/order/          orders, identities and time in force
src/event/          events and subscriptions
src/error/          rejections and checkpoint errors
src/quantity/       the checked quantity bound
src/reference.rs    naive oracle for differential tests and fuzzing
examples/basic.rs   runnable quick start
benches/            criterion benchmarks
fuzz/               cargo-fuzz target
```

## Development

MSRV is **1.85**, the edition-2024 floor, and CI runs the full suite on it.

```sh
cargo fmt --all --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
cargo bench
```

Fuzzing needs nightly and `cargo-fuzz`:

```sh
cargo fuzz run engine -- -max_total_time=60
```

The target decodes arbitrary bytes into submit/cancel commands and compares the
engine against the reference matcher. See `fuzz/README.md`.

## Releasing

Pushing a `v*` tag whose name matches the manifest version publishes the crate
to crates.io and creates a GitHub Release from the matching `CHANGELOG.md`
section:

```sh
git tag v0.2.0
git push origin v0.2.0
```

The publish job runs in the `release` environment and needs a
`CARGO_REGISTRY_TOKEN` secret there. The GitHub Release is created only after
the crate is published, and a re-run leaves an existing release alone.

## License

Licensed under either of MIT or Apache-2.0, at your option.
