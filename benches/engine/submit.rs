use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput};
use matching_engine_rs::{NewOrder, TimeInForce};

use super::common::{TestEngine, bid_orders, with_ask_levels, with_asks_at, with_bid_levels};

pub fn benches(c: &mut Criterion) {
    cold(c);
    stream(c);
    at_book(c);
    partial(c);
    fill_or_kill(c);
    rejects(c);
}

fn cold(c: &mut Criterion) {
    let mut group = c.benchmark_group("submit");
    group.throughput(Throughput::Elements(1));
    group.bench_function("cold", |b| {
        b.iter_batched(
            TestEngine::new,
            |mut engine| {
                let id = engine.submit(NewOrder::buy(100, 1)).unwrap();
                black_box((engine, id))
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

fn stream(c: &mut Criterion) {
    let mut group = c.benchmark_group("submit");

    for count in [1_000usize, 10_000] {
        let same_price: Vec<NewOrder<i64, u64>> = vec![NewOrder::buy(100, 1); count];
        let new_price = bid_orders(1_000, count);

        group.throughput(Throughput::Elements(count as u64));
        group.bench_with_input(
            BenchmarkId::new("stream_same_price", count),
            &same_price,
            |b, orders| {
                b.iter_batched(
                    TestEngine::new,
                    |mut engine| {
                        for order in orders {
                            engine.submit(*order).unwrap();
                        }
                        black_box(engine)
                    },
                    BatchSize::PerIteration,
                );
            },
        );
        group.bench_with_input(
            BenchmarkId::new("stream_new_price", count),
            &new_price,
            |b, orders| {
                b.iter_batched(
                    TestEngine::new,
                    |mut engine| {
                        for order in orders {
                            engine.submit(*order).unwrap();
                        }
                        black_box(engine)
                    },
                    BatchSize::PerIteration,
                );
            },
        );
    }

    group.finish();
}

fn at_book(c: &mut Criterion) {
    let mut group = c.benchmark_group("submit");

    for count in [1_000usize, 10_000] {
        let orders = bid_orders(100 + count as i64, count);

        group.throughput(Throughput::Elements(count as u64));
        group.bench_with_input(BenchmarkId::new("at_book", count), &orders, |b, orders| {
            b.iter_batched(
                || with_bid_levels(count),
                |mut engine| {
                    for order in orders {
                        engine.submit(*order).unwrap();
                    }
                    black_box(engine)
                },
                BatchSize::PerIteration,
            );
        });
    }

    group.finish();
}

fn partial(c: &mut Criterion) {
    let mut group = c.benchmark_group("submit");
    group.throughput(Throughput::Elements(1));

    group.bench_function("partial_rest", |b| {
        b.iter_batched(
            || with_asks_at(100, 2),
            |mut engine| {
                let id = engine.submit(NewOrder::buy(100, 5)).unwrap();
                black_box((engine, id))
            },
            BatchSize::SmallInput,
        );
    });

    group.bench_function("ioc_partial", |b| {
        b.iter_batched(
            || with_asks_at(100, 2),
            |mut engine| {
                let id = engine
                    .submit(NewOrder::buy(100, 5).time_in_force(TimeInForce::Ioc))
                    .unwrap();
                black_box((engine, id))
            },
            BatchSize::SmallInput,
        );
    });

    group.finish();
}

fn fill_or_kill(c: &mut Criterion) {
    let mut group = c.benchmark_group("fok");
    group.sample_size(20);

    for depth in [10usize, 100, 1_000] {
        group.throughput(Throughput::Elements(depth as u64));
        group.bench_with_input(BenchmarkId::new("accepted", depth), &depth, |b, &depth| {
            b.iter_batched(
                || with_ask_levels(depth),
                |mut engine| {
                    let id = engine
                        .submit(
                            NewOrder::buy(100 + depth as i64, depth as u64)
                                .time_in_force(TimeInForce::Fok),
                        )
                        .unwrap();
                    black_box((engine, id))
                },
                BatchSize::PerIteration,
            );
        });
    }

    group.throughput(Throughput::Elements(1_000));
    group.bench_function("rejected", |b| {
        let mut engine = with_asks_at(100, 1);
        let order = NewOrder::buy(100, 5).time_in_force(TimeInForce::Fok);

        b.iter(|| {
            for _ in 0..1_000 {
                let _ = black_box(engine.submit(order));
            }
        });
    });

    group.finish();
}

fn rejects(c: &mut Criterion) {
    let mut group = c.benchmark_group("reject");
    group.throughput(Throughput::Elements(1_000));

    group.bench_function("zero_quantity", |b| {
        let mut engine = TestEngine::new();
        let order = NewOrder::buy(100, 0);

        b.iter(|| {
            for _ in 0..1_000 {
                let _ = black_box(engine.submit(order));
            }
        });
    });

    group.bench_function("would_cross", |b| {
        let mut engine = with_asks_at(100, 1);
        let order = NewOrder::buy(100, 1).time_in_force(TimeInForce::PostOnly);

        b.iter(|| {
            for _ in 0..1_000 {
                let _ = black_box(engine.submit(order));
            }
        });
    });

    group.finish();
}
