use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput};
use matching_engine_rs::OrderId;

use super::common::{middle_out, with_bids_at};

pub fn benches(c: &mut Criterion) {
    for count in [1_000usize, 10_000] {
        cancel(c, "front", count, |count| (0..count).collect());
        cancel(c, "back", count, |count| (0..count).rev().collect());
        cancel(c, "middle", count, middle_out);
    }

    unknown(c);
}

fn cancel(c: &mut Criterion, name: &str, count: usize, permutation: fn(usize) -> Vec<usize>) {
    let mut group = c.benchmark_group("cancel");
    group.sample_size(20);
    group.throughput(Throughput::Elements(count as u64));

    group.bench_with_input(BenchmarkId::new(name, count), &count, |b, &count| {
        let order = permutation(count);

        b.iter_batched(
            || with_bids_at(100, count),
            |(mut engine, ids)| {
                for &index in &order {
                    engine.cancel(ids[index]).unwrap();
                }
                black_box(engine)
            },
            BatchSize::PerIteration,
        );
    });

    group.finish();
}

fn unknown(c: &mut Criterion) {
    let mut group = c.benchmark_group("cancel");
    group.throughput(Throughput::Elements(1_000));

    group.bench_function("unknown", |b| {
        let (mut engine, _ids) = with_bids_at(100, 10_000);
        let unknown = OrderId::new(u64::MAX);

        b.iter(|| {
            for _ in 0..1_000 {
                let _ = black_box(engine.cancel(unknown));
            }
        });
    });

    group.finish();
}
