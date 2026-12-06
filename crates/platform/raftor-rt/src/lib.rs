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
//! Both read time through [`tokio::time::Instant`], which turmoil and `start_paused` tests
//! control; [`std::time::Instant`] is never used.

#![forbid(unsafe_code)]

mod rng;

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

pub use tokio::time::Instant;

use crate::rng::SplitMix64;

/// A heap-allocated, sendable future, the unit of work a [`Runtime`] spawns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Access to time, spawning and randomness.
///
/// Implementations must be cheap to call from many tasks at once.
pub trait Runtime: Send + Sync + 'static {
    /// The current time on this runtime's clock.
    fn now(&self) -> Instant;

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

impl Runtime for TokioRuntime {
    fn now(&self) -> Instant {
        Instant::now()
    }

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
}

impl SimRuntime {
    /// Create an adapter whose random sequence is fixed by `seed`.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self {
            rng: Mutex::new(SplitMix64::new(seed)),
        }
    }
}

impl Runtime for SimRuntime {
    fn now(&self) -> Instant {
        Instant::now()
    }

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
        let start = rt.now();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let sleeper = rt.clone();
        rt.spawn(Box::pin(async move {
            sleeper.sleep(Duration::from_secs(30)).await;
            let _ = tx.send(sleeper.now());
        }));

        let woke = rx.await.expect("spawned task ran");

        assert_eq!(woke - start, Duration::from_secs(30));
    }
}
