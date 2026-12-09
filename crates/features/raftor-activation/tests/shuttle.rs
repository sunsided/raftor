//! Randomized schedule exploration of the arena and activation protocol with shuttle
//! (ADR 0012). Run with `task test:shuttle`, which sets
//! `RUSTFLAGS="--cfg shuttle --cfg tokio_unstable"` and runs this test alone.
//!
//! The cfg swaps the arena's lock for shuttle's, so shuttle switches tasks at every lock
//! and await. Callers, activation tasks and an idle sweeper that deactivates every quiet
//! activation at once all race. Each schedule must give every call a reply, never overlap
//! an exclusive turn with another turn, never run two activations of one grain, and lose no
//! committed increment.

#![cfg(shuttle)]

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use raftor_activation::Config;
use raftor_activation::ExclusiveContext;
use raftor_activation::Grain;
use raftor_activation::GrainRef;
use raftor_activation::HostBuilder;
use raftor_activation::MemoryStorage;
use raftor_activation::Reference;
use raftor_activation::Replier;
use raftor_activation::Reply;
use raftor_activation::SharedContext;
use raftor_activation::reply;
use raftor_codec::DecodeError;
use raftor_codec::Field;
use raftor_codec::Message;
use raftor_codec::Wire;
use raftor_domain::BoxFuture;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::MethodId;
use raftor_domain::TurnKind;
use raftor_rt::ExactDuration;
use raftor_rt::Instant;
use raftor_rt::MonotonicClock;
use raftor_rt::Runtime;
use raftor_rt::Timestamp;
use raftor_rt::WallClock;

/// Callers racing on one grain.
const CALLERS: u64 = 3;

/// Schedules explored per test.
const ITERATIONS: usize = 2_000;

/// Exclusive turns running right now, across all activations of [`Counter`].
static EXCLUSIVE: AtomicUsize = AtomicUsize::new(0);

/// Shared turns running right now, across all activations of [`Counter`].
static SHARED: AtomicUsize = AtomicUsize::new(0);

/// A runtime whose tasks are shuttle tasks and whose sleeps are a single yield.
struct ShuttleRuntime;

impl MonotonicClock for ShuttleRuntime {
    type Instant = Instant;

    fn read(&self) -> Instant {
        Instant::now()
    }

    fn duration_between(&self, start: Instant, end: Instant) -> ExactDuration {
        raftor_rt::between(start, end)
    }
}

impl WallClock for ShuttleRuntime {
    fn now(&self) -> Timestamp {
        raftor_rt::SIM_EPOCH
    }
}

impl Runtime for ShuttleRuntime {
    fn sleep(&self, _duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(shuttle::future::yield_now())
    }

    fn spawn(&self, task: BoxFuture<'static, ()>) {
        // Dropping the handle detaches the task.
        drop(shuttle::future::spawn(task));
    }

    fn random_u64(&self) -> u64 {
        4
    }
}

/// The committed count.
#[derive(Default)]
struct CountState {
    /// Increments committed so far.
    count: u64,
}

impl Message for CountState {
    fn encode_fields(&self, buf: &mut Vec<u8>) {
        self.count.encode_field(1, buf);
    }

    fn merge_field(&mut self, id: u32, wire: Wire, input: &mut &[u8]) -> Result<bool, DecodeError> {
        match id {
            1 => self.count.merge(id, wire, input).map(|()| true),
            _ => Ok(false),
        }
    }
}

/// A counter grain, written by hand the way `#[raftor::grain]` would generate it.
#[derive(Default)]
struct Counter;

/// The calls [`Counter`] accepts.
enum Request {
    /// Increment and return the new count (exclusive).
    Add(Replier<u64, Infallible>),
    /// Return the count (shared).
    Read(Replier<u64, Infallible>),
}

/// Record that a turn of `kind` starts, failing the schedule if it overlaps an exclusive turn.
fn enter(kind: TurnKind) {
    let (own, other) = match kind {
        TurnKind::Exclusive => (&EXCLUSIVE, &SHARED),
        TurnKind::Shared => (&SHARED, &EXCLUSIVE),
    };
    let before = own.fetch_add(1, Ordering::SeqCst);

    assert_eq!(
        other.load(Ordering::SeqCst),
        0,
        "{kind:?} turn overlaps another kind"
    );
    assert!(
        kind == TurnKind::Shared || before == 0,
        "two exclusive turns overlap"
    );
}

/// Record that a turn of `kind` ended.
fn leave(kind: TurnKind) {
    match kind {
        TurnKind::Exclusive => EXCLUSIVE.fetch_sub(1, Ordering::SeqCst),
        TurnKind::Shared => SHARED.fetch_sub(1, Ordering::SeqCst),
    };
}

impl Grain for Counter {
    const TYPE_ID: GrainTypeId = GrainTypeId(1);
    const INTERFACE_ID: InterfaceId = InterfaceId(1);
    const VERSION: u16 = 1;
    const PARALLEL: bool = false;

    type State = CountState;
    type Request = Request;
    type Ref = CounterRef;

    fn kind(request: &Request) -> TurnKind {
        match request {
            Request::Add(_) => TurnKind::Exclusive,
            Request::Read(_) => TurnKind::Shared,
        }
    }

    fn exclusive<'a, 'b: 'a>(
        &'a mut self,
        ctx: &'a mut ExclusiveContext<'b, Self>,
        request: Request,
    ) -> BoxFuture<'a, Reply> {
        let Request::Add(replier) = request else {
            unreachable!("Read is shared")
        };
        Box::pin(async move {
            enter(TurnKind::Exclusive);
            shuttle::future::yield_now().await;
            let state = ctx.state_mut();
            state.count = state.count.saturating_add(1);
            let count = ctx.state().count;
            leave(TurnKind::Exclusive);

            reply(replier, Ok(count))
        })
    }

    fn shared<'a>(
        &'a self,
        ctx: SharedContext<'a, Self>,
        request: Request,
    ) -> BoxFuture<'a, Reply> {
        let Request::Read(replier) = request else {
            unreachable!("Add is exclusive")
        };
        Box::pin(async move {
            enter(TurnKind::Shared);
            shuttle::future::yield_now().await;
            let count = ctx.state().count;
            leave(TurnKind::Shared);

            reply(replier, Ok(count))
        })
    }
}

/// The proxy `#[raftor::grain]` would generate.
struct CounterRef(GrainRef<CounterRef>);

impl Reference for CounterRef {
    const GRAIN_TYPE: GrainTypeId = Counter::TYPE_ID;
    const INTERFACE_ID: InterfaceId = Counter::INTERFACE_ID;
    const VERSION: u16 = Counter::VERSION;

    type Request = Request;

    fn from_ref(inner: GrainRef<Self>) -> Self {
        Self(inner)
    }

    fn method_id(request: &Request) -> MethodId {
        match request {
            Request::Add(_) => MethodId(1),
            Request::Read(_) => MethodId(2),
        }
    }
}

/// One schedule: [`CALLERS`] tasks each add and read, racing each other and a sweeper that
/// deactivates every quiet activation; then the count must equal the number of adds.
fn racing_callers() {
    EXCLUSIVE.store(0, Ordering::SeqCst);
    SHARED.store(0, Ordering::SeqCst);

    shuttle::future::block_on(async {
        let host = HostBuilder::new(Arc::new(ShuttleRuntime), Arc::new(MemoryStorage::new()))
            .config(Config {
                idle_timeout: Duration::ZERO,
                // Sleeps here are one yield, so any deadline would pass at once. A timeout
                // past the clock's range means no deadline.
                call_timeout: Duration::MAX,
                ..Config::default()
            })
            .grain::<Counter>()
            .build();
        let callers: Vec<_> = (0..CALLERS)
            .map(|_| {
                let counter: CounterRef = host.get(7);
                shuttle::future::spawn(async move {
                    let added = counter.0.invoke(Request::Add).await;
                    let read = counter.0.invoke(Request::Read).await;
                    (added, read)
                })
            })
            .collect();

        for caller in callers {
            let (added, read) = caller.await.expect("caller task");
            let added = added.expect("add replied");
            assert!(read.expect("read replied") >= added, "read went backwards");
        }

        let counter: CounterRef = host.get(7);
        assert_eq!(
            counter.0.invoke(Request::Read).await,
            Ok(CALLERS),
            "every add was counted once"
        );
    });
}

/// Random schedules, then schedules with few preemptions, where most concurrency bugs hide
/// (PCT). One test, because the turn counters are process-wide and tests run in parallel.
#[test]
fn arena_protocol_holds_under_explored_schedules() {
    shuttle::check_random(racing_callers, ITERATIONS);
    shuttle::check_pct(racing_callers, ITERATIONS, 3);
}
