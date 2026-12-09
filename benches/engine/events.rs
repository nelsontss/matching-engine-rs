use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput};
use matching_engine_rs::{Event, NewOrder};
use tokio::sync::broadcast;

use super::common::{TestEngine, with_ask_levels, with_asks_at};

const REST_EVENTS: u64 = 4;
const CROSS_EVENTS: u64 = 6;

pub fn benches(c: &mut Criterion) {
    for subscribers in [0usize, 1, 4, 16] {
        rest(c, subscribers, 1, "rest_latency");
        rest(c, subscribers, REST_EVENTS, "rest_events");
        cross(c, subscribers, 1, "cross_latency");
        cross(c, subscribers, CROSS_EVENTS, "cross_events");
    }

    for depth in [100usize, 1_000] {
        for subscribers in [0usize, 1, 4, 16] {
            sweep(c, depth, subscribers);
        }
    }
}

fn rest(c: &mut Criterion, subscribers: usize, elements: u64, label: &str) {
    let mut group = c.benchmark_group("events");
    group.throughput(Throughput::Elements(elements));

    group.bench_with_input(
        BenchmarkId::new(label, subscribers),
        &subscribers,
        |b, &subscribers| {
            b.iter_batched(
                || {
                    let engine = TestEngine::new();
                    let receivers: Vec<broadcast::Receiver<Event<i64, u64>>> =
                        (0..subscribers).map(|_| engine.subscribe()).collect();
                    (engine, receivers)
                },
                |(mut engine, receivers)| {
                    let id = engine.submit(NewOrder::buy(100, 1)).unwrap();
                    black_box((engine, receivers, id))
                },
                BatchSize::SmallInput,
            );
        },
    );

    group.finish();
}

fn cross(c: &mut Criterion, subscribers: usize, elements: u64, label: &str) {
    let mut group = c.benchmark_group("events");
    group.throughput(Throughput::Elements(elements));

    group.bench_with_input(
        BenchmarkId::new(label, subscribers),
        &subscribers,
        |b, &subscribers| {
            b.iter_batched(
                || {
                    let engine = with_asks_at(100, 1);
                    let receivers: Vec<broadcast::Receiver<Event<i64, u64>>> =
                        (0..subscribers).map(|_| engine.subscribe()).collect();
                    (engine, receivers)
                },
                |(mut engine, receivers)| {
                    let id = engine.submit(NewOrder::buy(100, 1)).unwrap();
                    black_box((engine, receivers, id))
                },
                BatchSize::SmallInput,
            );
        },
    );

    group.finish();
}

fn sweep(c: &mut Criterion, depth: usize, subscribers: usize) {
    let events = depth as u64 * 4 + 2;
    let mut group = c.benchmark_group("events");
    group.sample_size(20);
    group.throughput(Throughput::Elements(events));

    group.bench_with_input(
        BenchmarkId::new("sweep", format!("{depth}/{subscribers}")),
        &depth,
        |b, &depth| {
            b.iter_batched(
                || {
                    let engine = with_ask_levels(depth);
                    let receivers: Vec<broadcast::Receiver<Event<i64, u64>>> =
                        (0..subscribers).map(|_| engine.subscribe()).collect();
                    (engine, receivers)
                },
                |(mut engine, receivers)| {
                    let id = engine
                        .submit(NewOrder::buy(100 + depth as i64, depth as u64))
                        .unwrap();
                    black_box((engine, receivers, id))
                },
                BatchSize::PerIteration,
            );
        },
    );

    group.finish();
}
