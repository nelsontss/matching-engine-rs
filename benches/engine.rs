//! Criterion benchmarks for the matching engine.

#![allow(missing_docs)]

use criterion::{Criterion, criterion_group, criterion_main};

fn engine(c: &mut Criterion) {
    let mut group = c.benchmark_group("engine");

    group.bench_function("placeholder", |bencher| {
        bencher.iter(|| 0_u64);
    });

    group.finish();
}

criterion_group!(benches, engine);
criterion_main!(benches);
