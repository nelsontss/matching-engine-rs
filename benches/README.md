# Benchmarks

Run the full suite:

```sh
cargo bench
```

Filter by name:

```sh
cargo bench -- submit
cargo bench -- 'cancel/(front|middle)'
```

Save and compare baselines:

```sh
cargo bench -- --save-baseline main
cargo bench -- --baseline main
```

Criterion writes an HTML report to `target/criterion/report/index.html`.

## Reading the numbers

Every case reports `time` for one iteration and `thrpt` in elements per second.
The number of operations per iteration, `K`, is part of the benchmark ID:

- `K = 1`: `time` is the average duration of the operation.
- `K > 1`: average duration is `time / K`, equivalently `1 / thrpt`.

Sweeps are one taker producing `depth` fills, so `time` is the sweep duration,
`time / depth` is the average fill, and `thrpt` is fills per second.

Setup is never measured: `iter_batched` builds the book before timing, and the
engine is returned so its drop stays outside the measurement.

Event cases run against the engine's bounded broadcast ring. Unread
subscribers do not grow memory; they fall behind and lose the oldest events.
The engine's default capacity is `DEFAULT_CAPACITY` (4,096); use
`Engine::with_capacity` to change it.

## Suites

- `submit`: cold submit, submit streams, submit into a populated book, partial
  rest, IOC partial and fill-or-kill.
- `cancel`: front, back and middle-out cancellations, plus unknown-id misses.
- `mixed`: fixed 1k-operation scripts at 100/0, 70/30, 50/50 and 30/70
  submit/cancel ratios.
- `sweep`: N price levels, N orders at one price, and a tombstoned level.
- `events`: one submit with 0, 1, 4 or 16 subscribers, resting and crossing.

Core sizes are 1k and 10k live orders; sweeps use 10, 100 and 1k.
