//! Call deadlines and cancellation (ADR 0006): shared turns are dropped at the deadline,
//! exclusive turns get a cooperative token and are dropped and poisoned after a grace period.

use std::time::Duration;

use raftor::CallError;
use raftor::ExclusiveContext;
use raftor::SharedContext;

use crate::support::Log;
use crate::support::node;
use crate::support::settle;

/// The persisted part of a [`Slow`] grain.
#[derive(Default, raftor::Message)]
pub struct SlowState {
    /// Committed counter.
    #[id(1)]
    count: u64,
}

/// A grain whose turns outlive their callers.
#[derive(Default)]
pub struct Slow {
    /// In-memory only; reset whenever the activation is poisoned and reloaded.
    touches: u64,
}

#[raftor::grain(type_id = 50, state = SlowState)]
impl Slow {
    /// Count a touch in memory and return the count so far.
    #[method(id = 1)]
    fn touch(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> u64 {
        self.touches = self.touches.saturating_add(1);
        self.touches
    }

    /// Wait a minute in a shared turn, then log that it finished.
    #[method(id = 2)]
    async fn slow_read(&self, _ctx: &SharedContext<'_, Self>, log: Log) {
        tokio::time::sleep(Duration::from_mins(1)).await;
        log.push("read finished");
    }

    /// Stage a change, then ignore cancellation for an hour.
    #[method(id = 3)]
    async fn stubborn(&mut self, ctx: &mut ExclusiveContext<'_, Self>) {
        ctx.state_mut().count = 99;
        tokio::time::sleep(Duration::from_hours(1)).await;
    }

    /// Wait until cancelled, then count a touch and stage it.
    #[method(id = 4)]
    async fn polite(&mut self, ctx: &mut ExclusiveContext<'_, Self>) -> u64 {
        ctx.cancellation().cancelled().await;
        self.touches = self.touches.saturating_add(1);
        ctx.state_mut().count = self.touches;
        self.touches
    }

    /// The committed counter.
    #[method(id = 5)]
    fn count(&self, ctx: &SharedContext<'_, Self>) -> u64 {
        ctx.state().count
    }
}

/// A shared turn still running at its deadline is dropped, and the caller gets `Timeout`.
/// The activation survives.
#[tokio::test(start_paused = true)]
async fn shared_turn_past_deadline_is_dropped() {
    // Long enough that idle deactivation cannot pass for poisoning.
    let node = node()
        .config(raftor::Config {
            idle_timeout: Duration::from_hours(1),
            ..raftor::Config::default()
        })
        .grain::<Slow>()
        .build();
    let grain: SlowRef = node.get(1);
    let log = Log::default();
    assert_eq!(grain.touch().await, Ok(1));

    assert_eq!(grain.slow_read(log.clone()).await, Err(CallError::Timeout));
    tokio::time::sleep(Duration::from_mins(2)).await;

    assert!(log.events().is_empty(), "the dropped turn ran on");
    assert_eq!(grain.touch().await, Ok(2), "activation was poisoned");
}

/// An exclusive turn that ignores cancellation is dropped once the grace period passes too:
/// its staged change is discarded and the activation reloaded.
#[tokio::test(start_paused = true)]
async fn exclusive_turn_past_grace_is_poisoned() {
    let node = node().grain::<Slow>().build();
    let grain: SlowRef = node.get(1);
    assert_eq!(grain.touch().await, Ok(1));

    let started = tokio::time::Instant::now();
    assert_eq!(grain.stubborn().await, Err(CallError::Timeout));
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(30),
        "the default deadline is 30 s"
    );

    assert_eq!(grain.touch().await, Ok(1), "activation was not reloaded");
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(35),
        "the turn is dropped after the 5 s grace period"
    );
    assert_eq!(grain.count().await, Ok(0), "staged change survived");
}

/// An exclusive turn that returns once cancelled keeps its activation and commits.
#[tokio::test(start_paused = true)]
async fn cooperative_exclusive_turn_keeps_activation() {
    let node = node().grain::<Slow>().build();
    let grain: SlowRef = node.get(1);
    assert_eq!(grain.touch().await, Ok(1));

    assert_eq!(grain.polite().await, Err(CallError::Timeout));

    assert_eq!(grain.touch().await, Ok(3), "activation was poisoned");
    assert_eq!(
        grain.count().await,
        Ok(2),
        "the cancelled turn did not commit"
    );
}

/// Dropping the call's future cancels the turn at once, without waiting for the deadline.
#[tokio::test(start_paused = true)]
async fn dropping_the_call_cancels_the_turn() {
    let node = node().grain::<Slow>().build();
    let grain: SlowRef = node.get(1);

    let call = tokio::spawn(grain.polite());
    settle().await;
    call.abort();

    let started = tokio::time::Instant::now();
    assert_eq!(
        grain.touch().await,
        Ok(2),
        "the cancelled turn did not run on"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the turn waited for the deadline"
    );
}

/// `Config::call_timeout` sets the deadline.
#[tokio::test(start_paused = true)]
async fn call_timeout_is_configurable() {
    let node = node()
        .config(raftor::Config {
            call_timeout: Duration::from_secs(2),
            ..raftor::Config::default()
        })
        .grain::<Slow>()
        .build();
    let grain: SlowRef = node.get(1);

    let started = tokio::time::Instant::now();
    assert_eq!(
        grain.slow_read(Log::default()).await,
        Err(CallError::Timeout)
    );
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(2),
        "deadline not applied"
    );
}
