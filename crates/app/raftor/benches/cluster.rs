//! Calls between the nodes of one process (issue #131): ping-pong, fan-out and a hot spot,
//! on tokio's multi-threaded scheduler and on a thread-per-core prototype.
//!
//! Three nodes share a [`MemoryNetwork`], so a call to a grain on another node goes through
//! the node's routing and the wire encoding, but not through a socket. Each workload runs on
//! two [`Runtime`]s:
//!
//! - `tokio`: one multi-threaded tokio runtime, as a node runs today;
//! - `per_core`: [`PerCore`], one current-thread tokio runtime per core. A task spawned on a
//!   worker stays on that worker; one spawned from outside goes to the next worker in turn.
//!
//! The results and the decision are in ADR 0016.

use std::cell::Cell;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use criterion::Criterion;
use criterion::Throughput;
use criterion::criterion_group;
use criterion::criterion_main;
use raftor::__private::Grain as _;
use raftor::ControlView;
use raftor::ExclusiveContext;
use raftor::GrainId;
use raftor::GrainKey;
use raftor::MemoryNetwork;
use raftor::Node;
use raftor::NodeId;
use raftor::Runtime;
use raftor::RuntimeRef;
use raftor::TokioRuntime;
use raftor::Uuid;
use raftor_domain::BoxFuture;
use raftor_domain::control::Command;
use raftor_domain::control::ControlState;
use raftor_domain::control::Settings;
use raftor_rt::MonotonicClock;
use raftor_rt::Timestamp;
use raftor_rt::WallClock;
use tokio::sync::watch;

/// Round trips per ping-pong iteration.
const ROUNDS: u64 = 100;

/// Grains one fan-out iteration calls at once.
const FAN: u64 = 64;

/// Concurrent callers of the hot grain per iteration, spread over the nodes.
const HOT_CALLERS: u64 = 300;

/// The first key of the grains a fan-out calls; where they run follows from their shards,
/// about a third on each node.
const FAN_FIRST: u64 = 1_000;

/// Independent ping-pong pairs that run at once in the parallel workload.
const PAIRS: u64 = 12;

/// Round trips each pair makes per parallel iteration.
const PAIR_ROUNDS: u64 = 25;

/// The grains the workloads call, chosen from [`layout`] for the node each must run on.
static KEYS: LazyLock<Keys> = LazyLock::new(|| Keys::choose(&layout()));

/// The keys of the grains whose node matters to a workload.
struct Keys {
    /// The grain on node 1 that pings and fans out.
    first: u64,
    /// The grain on node 2 that `first` pings.
    second: u64,
    /// The grain on node 3 that every hot-spot caller calls.
    hot: u64,
    /// [`PAIRS`] pairs: a grain on node `i % 3 + 1` and one on the next node, which it
    /// pings.
    pairs: Vec<(u64, u64)>,
}

impl Keys {
    /// Keys below [`FAN_FIRST`], each the lowest not yet taken whose shard is on the node
    /// it must run on.
    fn choose(state: &ControlState) -> Self {
        let mut next = 1;
        let mut on = |node: u64| {
            let key = (next..FAN_FIRST)
                .find(|key| node_of(state, *key) == NodeId(node))
                .expect("every node owns a shard below FAN_FIRST");
            next = key.wrapping_add(1);
            key
        };
        let (first, second, hot) = (on(1), on(2), on(3));
        let pairs = (0..PAIRS)
            .map(|pair| {
                let node = pair.checked_rem(3).unwrap_or_default();
                let next = node.wrapping_add(1).checked_rem(3).unwrap_or_default();
                (on(node.wrapping_add(1)), on(next.wrapping_add(1)))
            })
            .collect();

        Self {
            first,
            second,
            hot,
            pairs,
        }
    }
}

/// The node that runs the grain with key `key`.
fn node_of(state: &ControlState, key: u64) -> NodeId {
    let grain = GrainId::new(Hop::TYPE_ID, GrainKey::from_u64(key));
    state.shard_of(&grain).expect("bootstrapped").owner
}

/// A grain that counts calls, and calls other grains of its type.
#[derive(Default)]
pub struct Hop {
    /// Calls this activation served.
    calls: u64,
}

#[raftor::grain(type_id = 200)]
impl Hop {
    /// Count the call; the count so far.
    #[method(id = 1)]
    fn ping(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> u64 {
        self.calls = self.calls.wrapping_add(1);
        self.calls
    }

    /// Call grain `peer` `rounds` times, one call after the other.
    #[method(id = 2)]
    async fn relay(&mut self, ctx: &mut ExclusiveContext<'_, Self>, peer: u64, rounds: u64) -> u64 {
        let peer: HopRef = ctx.get(peer);
        let mut last = 0;
        for _ in 0..rounds {
            last = peer.ping().await.expect("the ping runs");
        }

        last
    }

    /// Call grains `first..first + count` at once, and wait for all of them.
    #[method(id = 3)]
    async fn fan(&mut self, ctx: &mut ExclusiveContext<'_, Self>, first: u64, count: u64) -> u64 {
        // Proxies queue a call when it is made, so the calls run while the first is awaited.
        let peers: Vec<HopRef> = (first..first.wrapping_add(count))
            .map(|key| ctx.get(key))
            .collect();
        let calls: Vec<_> = peers.iter().map(HopRef::ping).collect();
        let mut total = 0_u64;
        for call in calls {
            total = total.wrapping_add(call.await.expect("the ping runs"));
        }

        total
    }
}

/// A control view that never changes.
struct Fixed(watch::Sender<Arc<ControlState>>);

impl ControlView for Fixed {
    fn current(&self) -> Arc<ControlState> {
        self.0.borrow().clone()
    }

    fn applied_past(&self, _index: u64) -> BoxFuture<'_, Arc<ControlState>> {
        Box::pin(std::future::pending())
    }
}

/// A three-node cluster whose shards are spread over the nodes in turn.
fn layout() -> ControlState {
    let mut state = ControlState::default();
    let bootstrap = Command::Bootstrap {
        cluster_id: Uuid::from_u128(1),
        node: NodeId(1),
        settings: Settings { voters: 1 },
    };
    let joins = [2, 3].map(|node| Command::Join { node: NodeId(node) });
    for (index, command) in (1..).zip([bootstrap].into_iter().chain(joins)) {
        state.apply(index, command).expect("the cluster forms");
    }

    // Whole shards are placed, one node after another, so a grain runs where its shard is
    // and no grain's placement moves another.
    let shards: Vec<u64> = state.shards().map(|shard| shard.first).collect();
    let owners = shards.into_iter().zip([1, 2, 3].into_iter().cycle());
    let moves = owners.filter(|(_, owner)| *owner != 1);
    for (index, (shard, owner)) in (4..).zip(moves) {
        let assign = Command::Assign {
            shard,
            owner: NodeId(owner),
        };
        state
            .apply(index, assign)
            .expect("a member takes the shard");
    }

    state
}

/// Three nodes of [`layout`] on one network, timed and spawning on `runtime`.
fn cluster(runtime: &RuntimeRef) -> Vec<Node> {
    let view: Arc<dyn ControlView> = Arc::new(Fixed(watch::Sender::new(Arc::new(layout()))));
    let network = MemoryNetwork::new();
    (1..=3)
        .map(|node| {
            Node::builder()
                .runtime(Arc::clone(runtime))
                .cluster(NodeId(node), Arc::clone(&view), &network)
                .grain::<Hop>()
                .build()
        })
        .collect()
}

/// Where a workload runs: blocks on a future until it completes.
trait Driver: Send + Sync {
    /// The runtime the nodes use.
    fn runtime(&self) -> RuntimeRef;

    /// Run `work` to completion and return how long it took.
    fn time(&self, work: BoxFuture<'static, ()>) -> Duration;

    /// A handle to a runtime to enter while the nodes are built, which spawn tasks.
    fn handle(&self) -> tokio::runtime::Handle;
}

/// tokio's multi-threaded scheduler.
struct Tokio(tokio::runtime::Runtime);

impl Driver for Tokio {
    fn runtime(&self) -> RuntimeRef {
        let _entered = self.0.enter();
        Arc::new(TokioRuntime::new())
    }

    fn time(&self, work: BoxFuture<'static, ()>) -> Duration {
        let started = Instant::now();
        // Spawned, so that the workload runs on the scheduler's workers, as on PerCore.
        let task = self.0.spawn(work);
        self.0.block_on(task).expect("the workload does not panic");
        started.elapsed()
    }

    fn handle(&self) -> tokio::runtime::Handle {
        self.0.handle().clone()
    }
}

thread_local! {
    /// The index of the [`PerCore`] worker this thread runs; `None` on other threads.
    static WORKER: Cell<Option<usize>> = const { Cell::new(None) };
}

/// The thread-per-core prototype: one current-thread tokio runtime per core.
struct PerCore {
    /// A handle to each worker's runtime.
    workers: Vec<tokio::runtime::Handle>,
    /// The worker the next task from outside goes to.
    next: AtomicUsize,
    /// Whether every task goes to the next worker in turn, even one spawned on a worker.
    spread: bool,
    /// Randomness and the clock, as tokio gives them.
    clock: TokioRuntime,
}

impl PerCore {
    /// One worker per available core; with `spread`, tasks go to the workers in turn, else
    /// a task spawned on a worker stays there.
    fn new(spread: bool) -> Arc<Self> {
        let cores = thread::available_parallelism().map_or(4, usize::from);
        let workers = (0..cores)
            .map(|core| {
                let (handed, handle) = mpsc::channel();
                thread::Builder::new()
                    .name(format!("per-core-{core}"))
                    .spawn(move || {
                        WORKER.set(Some(core));
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .expect("a worker runtime");
                        handed
                            .send(runtime.handle().clone())
                            .expect("the handle is taken");
                        runtime.block_on(std::future::pending::<()>());
                    })
                    .expect("a worker thread");
                handle.recv().expect("the worker starts")
            })
            .collect::<Vec<_>>();
        let clock = TokioRuntime::new();

        Arc::new(Self {
            workers,
            next: AtomicUsize::new(0),
            spread,
            clock,
        })
    }

    /// The worker that runs the calling thread, or the next one in turn.
    fn worker(&self) -> &tokio::runtime::Handle {
        let here = WORKER.get().filter(|_| !self.spread);
        let index = here.unwrap_or_else(|| {
            self.next
                .fetch_add(1, Ordering::Relaxed)
                .checked_rem(self.workers.len())
                .unwrap_or_default()
        });
        self.workers.get(index).expect("a worker of this runtime")
    }
}

impl MonotonicClock for PerCore {
    type Instant = tokio::time::Instant;

    fn read(&self) -> tokio::time::Instant {
        self.clock.read()
    }

    fn duration_between(
        &self,
        start: tokio::time::Instant,
        end: tokio::time::Instant,
    ) -> raftor_rt::ExactDuration {
        self.clock.duration_between(start, end)
    }
}

impl WallClock for PerCore {
    fn now(&self) -> Timestamp {
        self.clock.now()
    }
}

impl Runtime for PerCore {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        // The timer registers with the runtime it is created in: this worker's, if any.
        let here = WORKER.get().and_then(|index| self.workers.get(index));
        let _entered = here.unwrap_or_else(|| self.worker()).enter();
        Box::pin(tokio::time::sleep(duration))
    }

    fn spawn(&self, task: BoxFuture<'static, ()>) {
        self.worker().spawn(task);
    }

    fn random_u64(&self) -> u64 {
        self.clock.random_u64()
    }
}

impl Driver for Arc<PerCore> {
    fn runtime(&self) -> RuntimeRef {
        let runtime: RuntimeRef = self.clone();
        runtime
    }

    fn time(&self, work: BoxFuture<'static, ()>) -> Duration {
        let (done, finished) = mpsc::channel();
        let started = Instant::now();
        self.worker().spawn(async move {
            work.await;
            done.send(()).expect("the driver waits");
        });
        finished.recv().expect("the work finishes");
        started.elapsed()
    }

    fn handle(&self) -> tokio::runtime::Handle {
        self.worker().clone()
    }
}

/// The three workloads on the cluster that `driver` runs, under `name`.
fn workloads(c: &mut Criterion, name: &str, driver: &dyn Driver) {
    let nodes = {
        let _entered = driver.handle().enter();
        Arc::new(cluster(&driver.runtime()))
    };
    let warm = Arc::clone(&nodes);
    driver.time(Box::pin(async move { warm_up(&warm).await }));

    let mut group = c.benchmark_group(name);
    group.sample_size(20);
    group.measurement_time(Duration::from_secs(5));
    let mut measure =
        |label: &str, elements: u64, work: fn(Arc<Vec<Node>>, u64) -> BoxFuture<'static, ()>| {
            group.throughput(Throughput::Elements(elements));
            group.bench_function(label, |b| {
                b.iter_custom(|iters| driver.time(work(Arc::clone(&nodes), iters)));
            });
        };
    measure("ping_pong", ROUNDS, |nodes, iters| {
        Box::pin(ping_pong(nodes, iters))
    });
    measure("fan_out", FAN, |nodes, iters| {
        Box::pin(fan_out(nodes, iters))
    });
    measure("hot_spot", HOT_CALLERS, |nodes, iters| {
        Box::pin(hot_spot(nodes, iters))
    });
    measure("pairs", PAIRS.wrapping_mul(PAIR_ROUNDS), |nodes, iters| {
        Box::pin(pairs(nodes, iters))
    });
    group.finish();
}

/// Activate every grain the workloads call.
async fn warm_up(nodes: &[Node]) {
    let first: HopRef = entry(nodes).get(KEYS.first);
    first.fan(FAN_FIRST, FAN).await.expect("the fan-out runs");
    first.relay(KEYS.second, 1).await.expect("the relay runs");
    let hot: HopRef = entry(nodes).get(KEYS.hot);
    hot.ping().await.expect("the ping runs");
    pairs(Arc::new(nodes.to_vec()), 1).await;
}

/// The node the workloads call from.
fn entry(nodes: &[Node]) -> &Node {
    nodes.first().expect("a cluster has nodes")
}

/// `iters` times, a grain on node 1 calls one on node 2 [`ROUNDS`] times in a row.
async fn ping_pong(nodes: Arc<Vec<Node>>, iters: u64) {
    let first: HopRef = entry(&nodes).get(KEYS.first);
    for _ in 0..iters {
        first
            .relay(KEYS.second, ROUNDS)
            .await
            .expect("the relay runs");
    }
}

/// `iters` times, a grain on node 1 calls [`FAN`] grains on all nodes at once.
async fn fan_out(nodes: Arc<Vec<Node>>, iters: u64) {
    let first: HopRef = entry(&nodes).get(KEYS.first);
    for _ in 0..iters {
        first.fan(FAN_FIRST, FAN).await.expect("the fan-out runs");
    }
}

/// `iters` times, [`HOT_CALLERS`] callers spread over the nodes call the hot grain at once.
async fn hot_spot(nodes: Arc<Vec<Node>>, iters: u64) {
    let count = usize::try_from(HOT_CALLERS).expect("a small count");
    for _ in 0..iters {
        let callers: Vec<HopRef> = nodes
            .iter()
            .cycle()
            .take(count)
            .map(|node| node.get(KEYS.hot))
            .collect();
        let calls: Vec<_> = callers.iter().map(HopRef::ping).collect();
        for call in calls {
            call.await.expect("the ping runs");
        }
    }
}

/// `iters` times, [`PAIRS`] pairs of grains each make [`PAIR_ROUNDS`] round trips, all
/// pairs at once: the workload that needs more than one core.
async fn pairs(nodes: Arc<Vec<Node>>, iters: u64) {
    let firsts: Vec<(HopRef, u64)> = KEYS
        .pairs
        .iter()
        .map(|&(first, second)| (entry(&nodes).get(first), second))
        .collect();
    for _ in 0..iters {
        let relays: Vec<_> = firsts
            .iter()
            .map(|(first, second)| first.relay(*second, PAIR_ROUNDS))
            .collect();
        for relay in relays {
            relay.await.expect("the relay runs");
        }
    }
}

/// The workloads on tokio's multi-threaded scheduler.
fn on_tokio(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    workloads(c, "tokio", &Tokio(runtime));
}

/// The workloads on one thread: tokio's current-thread scheduler.
fn on_one_thread(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    workloads(c, "one_thread", &Tokio(runtime));
}

/// The workloads on the thread-per-core prototype, tasks staying where they are spawned.
fn on_per_core(c: &mut Criterion) {
    workloads(c, "per_core", &PerCore::new(false));
}

/// The workloads on the thread-per-core prototype, tasks spread over the cores in turn.
fn on_per_core_spread(c: &mut Criterion) {
    workloads(c, "per_core_spread", &PerCore::new(true));
}

criterion_group!(
    benches,
    on_tokio,
    on_one_thread,
    on_per_core,
    on_per_core_spread
);
criterion_main!(benches);
