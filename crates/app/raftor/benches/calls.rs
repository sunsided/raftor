//! Baseline for local grain calls: latency of one call, throughput of many concurrent ones.

#[path = "../../../../examples/account/grain.rs"]
#[expect(
    dead_code,
    reason = "the benchmark uses only some of the example's methods"
)]
mod account;

use criterion::BatchSize;
use criterion::Criterion;
use criterion::Throughput;
use criterion::criterion_group;
use criterion::criterion_main;
use raftor::Node;
use tokio::runtime::Runtime;

use crate::account::Account;
use crate::account::AccountRef;

/// Concurrent calls per throughput iteration.
const BATCH: u64 = 1_000;

/// Grains the throughput batch is spread over.
const GRAINS: u64 = 100;

/// One call at a time to an activated grain: a shared read and an exclusive write.
fn latency(c: &mut Criterion) {
    let runtime = runtime();
    // Proxies queue calls when called, so calls must be made inside the runtime.
    let _entered = runtime.enter();
    let node = Node::builder().grain::<Account>().build();
    let account: AccountRef = node.get(1);
    runtime
        .block_on(account.deposit(1))
        .expect("the first deposit succeeds");

    let mut group = c.benchmark_group("latency");
    group.bench_function("shared", |b| {
        b.to_async(&runtime).iter(|| account.balance());
    });
    group.bench_function("exclusive", |b| {
        b.to_async(&runtime).iter(|| account.deposit(1));
    });
    group.finish();
}

/// [`BATCH`] concurrent exclusive calls spread over [`GRAINS`] grains.
fn throughput(c: &mut Criterion) {
    let runtime = runtime();
    // Proxies queue calls when called, so calls must be made inside the runtime.
    let _entered = runtime.enter();
    let node = Node::builder().grain::<Account>().build();
    let accounts: Vec<AccountRef> = (0..GRAINS).map(|key| node.get(key)).collect();

    let mut group = c.benchmark_group("throughput");
    group.throughput(Throughput::Elements(BATCH));
    group.bench_function("exclusive_batch", |b| {
        b.to_async(&runtime).iter_batched(
            || {
                accounts
                    .iter()
                    .cycle()
                    .zip(0..BATCH)
                    .map(|(account, _)| account.deposit(1))
            },
            |calls| async {
                for call in calls.map(tokio::spawn).collect::<Vec<_>>() {
                    call.await
                        .expect("the call task does not panic")
                        .expect("the deposit succeeds");
                }
            },
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

/// A multi-threaded tokio runtime, as a node would use.
fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime")
}

criterion_group!(benches, latency, throughput);
criterion_main!(benches);
