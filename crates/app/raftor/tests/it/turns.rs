//! Exclusive and shared turns, writer preference and parallel grains (ADR 0005).

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use raftor::ExclusiveContext;
use raftor::SharedContext;
use tokio::sync::Barrier;
use tokio::sync::oneshot;

use crate::support::Log;
use crate::support::node;
use crate::support::settle;

/// A grain whose turns block on what the test passes in, to observe overlap and order.
#[derive(Default)]
pub struct Probe;

#[raftor::grain(type_id = 10, local)]
impl Probe {
    /// A shared turn that waits at `barrier`.
    #[method(id = 1)]
    async fn meet(&self, _ctx: &SharedContext<'_, Self>, barrier: Arc<Barrier>) {
        barrier.wait().await;
    }

    /// A shared turn that logs `name`, waits for `release`, then logs `name` again.
    #[method(id = 2)]
    async fn read(
        &self,
        _ctx: &SharedContext<'_, Self>,
        log: Log,
        name: String,
        release: Option<oneshot::Receiver<()>>,
    ) {
        log.push(&format!("{name} start"));
        if let Some(release) = release {
            release.await.expect("the test keeps the release sender");
        }
        log.push(&format!("{name} end"));
    }

    /// An exclusive turn that logs `name`, waits for `release`, then logs `name` again.
    #[method(id = 3)]
    async fn write(
        &mut self,
        _ctx: &mut ExclusiveContext<'_, Self>,
        log: Log,
        name: String,
        release: Option<oneshot::Receiver<()>>,
    ) {
        log.push(&format!("{name} start"));
        if let Some(release) = release {
            release.await.expect("the test keeps the release sender");
        }
        log.push(&format!("{name} end"));
    }
}

/// Two shared turns of one activation overlap: each waits for the other at a barrier.
#[tokio::test(start_paused = true)]
async fn shared_turns_overlap() {
    let node = node().grain::<Probe>().build();
    let probe: ProbeRef = node.get(1);
    let barrier = Arc::new(Barrier::new(2));

    let both = async { tokio::join!(probe.meet(barrier.clone()), probe.meet(barrier)) };
    let (a, b) = tokio::time::timeout(Duration::from_secs(5), both)
        .await
        .expect("shared turns did not overlap");

    assert_eq!((a, b), (Ok(()), Ok(())));
}

/// No turn runs while an exclusive turn does.
#[tokio::test(start_paused = true)]
async fn exclusive_turn_runs_alone() {
    let node = node().grain::<Probe>().build();
    let probe: ProbeRef = node.get(1);
    let (log, (release, held)) = (Log::default(), oneshot::channel());

    let write = tokio::spawn(probe.write(log.clone(), "w".into(), Some(held)));
    settle().await;
    let read = tokio::spawn(probe.read(log.clone(), "r".into(), None));
    settle().await;

    assert_eq!(log.events(), ["w start"]);

    release.send(()).unwrap();
    write.await.unwrap().unwrap();
    read.await.unwrap().unwrap();

    assert_eq!(log.events(), ["w start", "w end", "r start", "r end"]);
}

/// Once an exclusive turn is queued, shared turns that arrive later wait behind it, even
/// though a shared turn is running: a stream of readers cannot starve a writer.
#[tokio::test(start_paused = true)]
async fn queued_exclusive_turn_is_not_starved() {
    let node = node().grain::<Probe>().build();
    let probe: ProbeRef = node.get(1);
    let (log, (release, held)) = (Log::default(), oneshot::channel());

    let first = tokio::spawn(probe.read(log.clone(), "r1".into(), Some(held)));
    settle().await;
    let write = tokio::spawn(probe.write(log.clone(), "w".into(), None));
    settle().await;
    let late = tokio::spawn(probe.read(log.clone(), "r2".into(), None));
    settle().await;

    assert_eq!(
        log.events(),
        ["r1 start"],
        "r2 must not overtake the queued writer"
    );

    release.send(()).unwrap();
    for call in [first, write, late] {
        call.await.unwrap().unwrap();
    }

    assert_eq!(
        log.events(),
        [
            "r1 start", "r1 end", "w start", "w end", "r2 start", "r2 end"
        ]
    );
}

/// A `#[grain(parallel)]` grain whose shared turns can run on different threads at once.
#[derive(Default)]
pub struct Parallel {
    /// Exclusive turns that ran; proves `&mut self` access after parallel shared turns.
    writes: u64,
}

#[raftor::grain(type_id = 11, parallel, local)]
impl Parallel {
    /// Block the thread until `arrived` reaches `parties` or a second passes; return
    /// whether it did. Only turns running on different threads at the same time can meet.
    #[method(id = 1)]
    fn rendezvous(
        &self,
        _ctx: &SharedContext<'_, Self>,
        arrived: Arc<AtomicUsize>,
        parties: usize,
    ) -> bool {
        arrived.fetch_add(1, Ordering::SeqCst);
        let deadline = Instant::now()
            .checked_add(Duration::from_secs(1))
            .expect("one second from now is representable");
        while arrived.load(Ordering::SeqCst) < parties && Instant::now() < deadline {
            std::hint::spin_loop();
        }

        arrived.load(Ordering::SeqCst) >= parties
    }

    /// Count an exclusive turn.
    #[method(id = 2)]
    fn write(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> u64 {
        self.writes = self.writes.saturating_add(1);
        self.writes
    }
}

/// Shared turns of a parallel grain run on separate threads at the same time, and an
/// exclusive turn afterwards still gets `&mut self`.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn parallel_grain_runs_shared_turns_in_parallel() {
    let node = raftor::Node::builder().grain::<Parallel>().build();
    let grain: ParallelRef = node.get(1);
    let arrived = Arc::new(AtomicUsize::new(0));

    let (a, b) = tokio::join!(
        grain.rendezvous(arrived.clone(), 2),
        grain.rendezvous(arrived, 2),
    );

    assert_eq!(
        (a, b),
        (Ok(true), Ok(true)),
        "shared turns did not run in parallel"
    );
    assert_eq!(grain.write().await, Ok(1));
    assert_eq!(grain.write().await, Ok(2));
}
