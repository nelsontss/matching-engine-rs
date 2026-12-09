use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput};
use matching_engine_rs::NewOrder;

use super::common::{with_ask_levels, with_asks_at, with_asks_at_ids};

pub fn benches(c: &mut Criterion) {
    for depth in [10usize, 100, 1_000] {
        levels(c, depth);
        same_price(c, depth);
    }

    for depth in [100usize, 1_000] {
        tombstoned(c, depth);
    }
}

fn levels(c: &mut Criterion, depth: usize) {
    let mut group = c.benchmark_group("sweep");
    group.sample_size(20);
    group.throughput(Throughput::Elements(depth as u64));

    group.bench_with_input(BenchmarkId::new("levels", depth), &depth, |b, &depth| {
        b.iter_batched(
            || with_ask_levels(depth),
            |mut engine| {
                let id = engine
                    .submit(NewOrder::buy(100 + depth as i64, depth as u64))
                    .unwrap();
                black_box((engine, id))
            },
            BatchSize::PerIteration,
        );
    });

    group.finish();
}

fn same_price(c: &mut Criterion, depth: usize) {
    let mut group = c.benchmark_group("sweep");
    group.sample_size(20);
    group.throughput(Throughput::Elements(depth as u64));

    group.bench_with_input(
        BenchmarkId::new("same_price", depth),
        &depth,
        |b, &depth| {
            b.iter_batched(
                || with_asks_at(100, depth),
                |mut engine| {
                    let id = engine.submit(NewOrder::buy(100, depth as u64)).unwrap();
                    black_box((engine, id))
                },
                BatchSize::PerIteration,
            );
        },
    );

    group.finish();
}

fn tombstoned(c: &mut Criterion, depth: usize) {
    let mut group = c.benchmark_group("sweep");
    group.sample_size(20);
    group.throughput(Throughput::Elements(depth as u64));

    group.bench_with_input(
        BenchmarkId::new("tombstoned", depth),
        &depth,
        |b, &depth| {
            b.iter_batched(
                || {
                    let (mut engine, ids) = with_asks_at_ids(100, depth * 2);
                    for &id in ids.iter().skip(1).step_by(2) {
                        engine.cancel(id).unwrap();
                    }
                    engine
                },
                |mut engine| {
                    let id = engine.submit(NewOrder::buy(100, depth as u64)).unwrap();
                    black_box((engine, id))
                },
                BatchSize::PerIteration,
            );
        },
    );

    group.finish();
}
