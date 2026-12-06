//! Time, spawning and randomness behind one interface (ADR 0012).
//!
//! Every Raftor component reaches the clock, the task scheduler and random numbers only through
//! a [`Runtime`]. Two adapters exist:
//!
//! - [`TokioRuntime`] for production: tokio's clock and scheduler, randomness seeded from the
//!   operating system.
//! - [`SimRuntime`] for simulation: the same tokio calls, which turmoil (or tokio's paused
//!   clock) drives, plus a seeded random sequence, so that a seed reproduces a run.
//!
//! Time comes in the vocabulary of [`timebridge`]: a [`Runtime`] is a [`MonotonicClock`]
//! whose readings are [`tokio::time::Instant`]s, which turmoil and `start_paused` tests
//! control, and a [`WallClock`] that tells calendar time as a [`Timestamp`].
//! [`std::time::Instant`] is never used. In simulation, wall time is [`SIM_EPOCH`] plus the
//! simulated time since the runtime was created, so a seed fixes it too.

#![forbid(unsafe_code)]

mod dns;
pub mod net;
mod rng;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

pub use crate::dns::resolve;
pub use timebridge::ExactDuration;
pub use timebridge::MonotonicClock;
pub use timebridge::Timestamp;
pub use timebridge::WallClock;
use timebridge_clock::SystemClock;
pub use tokio::time::Instant;

use crate::rng::SplitMix64;

/// The wall time at which every [`SimRuntime`] starts: 2025-01-01T00:00:00Z.
pub const SIM_EPOCH: Timestamp = Timestamp::from_unix_seconds(1_735_689_600);

/// A heap-allocated, sendable future, the unit of work a [`Runtime`] spawns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Access to time, spawning and randomness.
///
/// The clock is [`MonotonicClock::read`] for elapsed time and deadlines and
/// [`WallClock::now`] for calendar time. Implementations must be cheap to call from many
/// tasks at once.
pub trait Runtime: MonotonicClock<Instant = Instant> + WallClock + Send + Sync + 'static {
    /// A future that completes once `duration` has passed on this runtime's clock.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;

    /// Run `task` to completion in the background. Its output is discarded.
    fn spawn(&self, task: BoxFuture<'static, ()>);

    /// The next number of this runtime's random sequence.
    fn random_u64(&self) -> u64;
}

/// A shared handle to some [`Runtime`].
pub type RuntimeRef = Arc<dyn Runtime>;

/// The production adapter: tokio's clock and scheduler, randomness seeded by the OS.
///
/// Must be used from within a tokio runtime with the time driver enabled.
#[derive(Debug)]
pub struct TokioRuntime {
    /// Random sequence, seeded once from the operating system's hasher keys.
    rng: Mutex<SplitMix64>,
}

impl TokioRuntime {
    /// Create an adapter with a fresh OS-provided seed.
    #[must_use]
    pub fn new() -> Self {
        Self {
            rng: Mutex::new(SplitMix64::new(rng::os_seed())),
        }
    }
}

impl Default for TokioRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClock for TokioRuntime {
    type Instant = Instant;

    fn read(&self) -> Instant {
        Instant::now()
    }

    fn duration_between(&self, start: Instant, end: Instant) -> ExactDuration {
        between(start, end)
    }
}

impl WallClock for TokioRuntime {
    /// The operating system's wall clock.
    fn now(&self) -> Timestamp {
        SystemClock.now()
    }
}

impl Runtime for TokioRuntime {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn spawn(&self, task: BoxFuture<'static, ()>) {
        tokio::spawn(task);
    }

    fn random_u64(&self) -> u64 {
        rng::next(&self.rng)
    }
}

/// The simulation adapter: tokio calls driven by turmoil or a paused clock, and a seeded
/// random sequence.
///
/// Inside a turmoil host, time is turmoil's simulated time. In a `start_paused` tokio test it
/// is tokio's paused clock. Under `--cfg tokio_unstable`, turmoil also seeds tokio's
/// scheduler, so a seed fixes task order as well.
#[derive(Debug)]
pub struct SimRuntime {
    /// Random sequence derived from the seed passed to [`SimRuntime::new`].
    rng: Mutex<SplitMix64>,
    /// The simulated instant at which wall time was [`SIM_EPOCH`].
    origin: Instant,
}

impl SimRuntime {
    /// Create an adapter whose random sequence is fixed by `seed` and whose wall clock reads
    /// [`SIM_EPOCH`] now.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self {
            rng: Mutex::new(SplitMix64::new(seed)),
            origin: Instant::now(),
        }
    }
}

impl MonotonicClock for SimRuntime {
    type Instant = Instant;

    fn read(&self) -> Instant {
        Instant::now()
    }

    fn duration_between(&self, start: Instant, end: Instant) -> ExactDuration {
        between(start, end)
    }
}

impl WallClock for SimRuntime {
    /// [`SIM_EPOCH`] plus the simulated time since [`SimRuntime::new`].
    fn now(&self) -> Timestamp {
        SIM_EPOCH
            .checked_add(between(self.origin, Instant::now()))
            .unwrap_or(Timestamp::MAX)
    }
}

impl Runtime for SimRuntime {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }

    fn spawn(&self, task: BoxFuture<'static, ()>) {
        tokio::spawn(task);
    }

    fn random_u64(&self) -> u64 {
        rng::next(&self.rng)
    }
}

/// The signed time from `start` to `end`, saturating at [`ExactDuration::MAX`] and
/// [`ExactDuration::MIN`], which no real interval reaches.
pub fn between(start: Instant, end: Instant) -> ExactDuration {
    match end.checked_duration_since(start) {
        Some(forward) => ExactDuration::try_from(forward).unwrap_or(ExactDuration::MAX),
        None => ExactDuration::try_from(start.duration_since(end))
            .ok()
            .and_then(ExactDuration::checked_neg)
            .unwrap_or(ExactDuration::MIN),
    }
}

#[cfg(test)]
mod tests {
    //! Behaviour shared by both adapters.

    use super::*;

    /// A seed fixes the random sequence.
    #[test]
    fn seed_fixes_random_sequence() {
        let (a, b) = (SimRuntime::new(7), SimRuntime::new(7));
        let first: Vec<u64> = (0..4).map(|_| a.random_u64()).collect();
        let second: Vec<u64> = (0..4).map(|_| b.random_u64()).collect();

        assert_eq!(first, second);
        assert_ne!(
            first,
            (0..4)
                .map(|_| SimRuntime::new(8).random_u64())
                .collect::<Vec<_>>()
        );
    }

    /// Sleeping advances the paused clock exactly, and spawned tasks run.
    #[tokio::test(start_paused = true)]
    async fn sleep_and_spawn_follow_paused_clock() {
        let rt: RuntimeRef = Arc::new(SimRuntime::new(1));
        let (start, wall) = (rt.read(), rt.now());
        let (tx, rx) = tokio::sync::oneshot::channel();
        let sleeper = rt.clone();
        rt.spawn(Box::pin(async move {
            sleeper.sleep(Duration::from_secs(30)).await;
            tx.send(sleeper.read()).ok();
        }));

        let woke = rx.await.expect("spawned task ran");

        assert_eq!(woke - start, Duration::from_secs(30));
        assert_eq!(
            rt.duration_between(start, woke),
            ExactDuration::from_secs(30)
        );
        assert_eq!(
            rt.duration_between(woke, start),
            ExactDuration::from_secs(-30)
        );
        assert_eq!(
            wall.checked_add(ExactDuration::from_secs(30)),
            Some(rt.now())
        );
    }

    /// Simulated wall time starts at [`SIM_EPOCH`].
    #[tokio::test(start_paused = true)]
    async fn sim_wall_clock_starts_at_epoch() {
        assert_eq!(SimRuntime::new(1).now(), SIM_EPOCH);
    }
}
