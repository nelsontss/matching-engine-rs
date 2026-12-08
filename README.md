# matching-engine-rs

A generic, exchange-agnostic **matching engine** in Rust.

Takes incoming orders, matches them against resting liquidity, and emits fills.
How matching is allocated — price-time priority, pro-rata, or something else —
is part of the design that has not been settled yet.

Status: **scaffolding only.** The public API is still to be designed; no
behaviour exists.

## What it is not

- **Not a market data tool.** Producing an aggregated L2 view is a separate
  concern with its own cost profile; the engine may publish one, it is not one.
- **Not concurrent.** Matching has a sequence, so the engine will take one
  writer and a totally ordered input stream. Ordering is the caller's job.
- **Not a storage layer.** Persistence, replay and snapshots sit outside.

## Layout

```text
src/lib.rs          crate root and re-exports
benches/engine.rs   criterion benchmarks
```

The module structure will follow the API: orders, sides, the engine itself,
fills and errors each get their own folder with a `mod.rs` and a sibling
`tests.rs`.

## Development

MSRV is **1.85**, the edition-2024 floor, and CI runs the full suite on it.

```sh
cargo fmt
cargo clippy --all-targets --all-features -- -D warnings
cargo test
cargo bench
```

Licensed under either of MIT or Apache-2.0, at your option.
