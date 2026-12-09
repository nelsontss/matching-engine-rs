//! Criterion benchmarks for the matching engine.

#![allow(missing_docs)]

#[path = "engine/cancel.rs"]
mod cancel;
#[path = "engine/common.rs"]
mod common;
#[path = "engine/events.rs"]
mod events;
#[path = "engine/mixed.rs"]
mod mixed;
#[path = "engine/submit.rs"]
mod submit;
#[path = "engine/sweep.rs"]
mod sweep;

use criterion::{criterion_group, criterion_main};

criterion_group!(
    benches,
    submit::benches,
    cancel::benches,
    mixed::benches,
    sweep::benches,
    events::benches,
);
criterion_main!(benches);
