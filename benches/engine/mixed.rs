use std::collections::VecDeque;
use std::hint::black_box;

use criterion::{BatchSize, BenchmarkId, Criterion, Throughput};

use super::common::{TestEngine, bid_orders};

const OPS: usize = 1_000;

pub fn benches(c: &mut Criterion) {
    for (submits, cancels) in [(10usize, 0usize), (7, 3), (5, 5), (3, 7)] {
        let name = format!("{}_{}", submits * 10, cancels * 10);
        let orders = bid_orders(1_000, OPS);
        let plan: Vec<bool> = (0..OPS).map(|index| index % 10 < submits).collect();

        let mut group = c.benchmark_group("mixed");
        group.throughput(Throughput::Elements(OPS as u64));
        group.bench_with_input(BenchmarkId::new(name, OPS), &OPS, |b, &ops| {
            b.iter_batched(
                TestEngine::new,
                |mut engine| {
                    let mut live = VecDeque::new();
                    let mut next = 0;
                    let mut take_front = true;

                    for &submit in &plan {
                        if submit || live.is_empty() {
                            let id = engine.submit(orders[next]).unwrap();
                            next += 1;
                            live.push_back(id);
                        } else {
                            let id = if take_front {
                                live.pop_front()
                            } else {
                                live.pop_back()
                            }
                            .unwrap();
                            take_front = !take_front;
                            engine.cancel(id).unwrap();
                        }
                    }

                    black_box((engine, ops))
                },
                BatchSize::SmallInput,
            );
        });
        group.finish();
    }
}
