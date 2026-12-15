# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-15

### Added

- `Engine::submit_with_events` and `Engine::cancel_with_events`: synchronous
  per-command event collection returning every event in order without using
  the bounded broadcast ring, so sweeps larger than the ring capacity lose
  nothing.
- `Engine::submit_to` and `Engine::cancel_to`: callback variants of the
  collecting methods that avoid allocating a per-command event vector.
- All command paths share one internal emit path, so sequences, event order,
  state transitions and rejections are identical across broadcast and
  collecting APIs.
- Tests covering a 1,024-level sweep emitting 4,098 events, parity with the
  broadcast API, rejected commands, cancel collection, callback streaming and
  sequence continuation after checkpoint restore.

### Changed

- Collecting methods advance the engine sequence but do not publish to
  broadcast subscribers; `submit` and `cancel` remain the broadcast sinks.

## [0.1.0] - 2026-12-09

### Added

- Crate scaffolding: manifest, lints, license files, CI and benchmarks.
- `orderbook-l2` 0.1.1 as the aggregated L2 view.
- Public API surface: `Engine`, `NewOrder`, `RestingOrder`, `OrderId`,
  `TimeInForce`, the `Event`/`EventKind` stream with
  `tokio::sync::broadcast::Receiver` subscriptions, and
  `Reject`/`CancelError`.
- Post-only orders via `TimeInForce::PostOnly` and `Reject::WouldCross`.
- `EventKind::BboChanged`, carrying the live best bid and ask after any change
  to the top of book.
- `Engine::submit`: validation, price-time matching, partial fills, resting,
  IOC/FOK handling and event publication.
- `Engine::cancel`: O(1) removal backed by tombstoned price-level queues.
- Criterion benchmarks for submit, cancel, mixed workloads, sweeps, fan-out and
  rejection paths.
- Property-based command-sequence tests with a structural invariant checker,
  reject no-op checks, per-order quantity conservation and deterministic replay.
- Event-sourced book model: `LevelChanged`/`BboChanged` payload checks, mirrored
  book comparison, per-fill price-time assertions and an execution-quantity
  oracle for GTC/IOC/FOK/post-only.
- `Engine::checkpoint` and `Engine::restore` with `Checkpoint` data types and
  `CheckpointError` validation, covered by round-trip and continuation property
  tests.
- Matching builds a crossing-level plan and emits one `LevelChanged` /
  `BboChanged` per touched level instead of per fill.
- Checked quantity arithmetic through `CheckedQuantity`, level and crossing
  overflow rejection, and id/sequence exhaustion checks at checkpoint restore.
- Differential reference matcher property test comparing fill sequences,
  rejections, book levels and live orders against a naive independent engine.
- `cargo-fuzz` target with a `fuzzing` feature exposing the reference oracle and
  invariant checker, plus a scheduled fuzz workflow.
- Release workflow that publishes to crates.io and creates a GitHub Release from
  the matching changelog section on `v*` tags.
- Subscriptions use a single bounded `tokio::sync::broadcast` ring; lagging
  subscribers lose the oldest events and observe sequence gaps.
