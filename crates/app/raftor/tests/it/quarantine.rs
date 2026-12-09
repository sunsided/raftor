//! Grains that keep failing to activate are quarantined, with back-off (ADR 0006).

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use raftor::CallError;
use raftor::ExclusiveContext;

use crate::support::node;

/// Whether [`Flaky`] activations fail. Only the test below uses this grain type.
static FAIL: AtomicBool = AtomicBool::new(true);

/// A grain whose activation hook fails while [`FAIL`] is set.
#[derive(Default)]
pub struct Flaky;

#[raftor::grain(type_id = 40)]
impl Flaky {
    /// Fail while [`FAIL`] is set.
    #[activate]
    fn on_activate(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> Result<(), String> {
        if FAIL.load(Ordering::SeqCst) {
            return Err("dependency down".into());
        }
        Ok(())
    }

    /// Succeed.
    #[method(id = 1)]
    fn ping(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {}
}

/// Three failed activations quarantine the grain for 1 s; once that passes and the cause is
/// gone, it activates again.
#[tokio::test(start_paused = true)]
async fn repeated_activation_failures_quarantine() {
    let node = node().grain::<Flaky>().build();
    let grain: FlakyRef = node.get(1);

    for _ in 0..3 {
        assert_eq!(grain.ping().await, Err(CallError::Poisoned));
    }

    assert_eq!(grain.ping().await, Err(CallError::Quarantined));

    FAIL.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(
        grain.ping().await,
        Err(CallError::Quarantined),
        "back-off still running"
    );

    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(grain.ping().await, Ok(()));
}

/// A grain whose activation hook always fails.
#[derive(Default)]
pub struct Broken;

#[raftor::grain(type_id = 41)]
impl Broken {
    /// Fail.
    #[activate]
    fn on_activate(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> Result<(), String> {
        Err("always down".into())
    }

    /// Never runs.
    #[method(id = 1)]
    fn ping(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) {}
}

/// Failures older than the idle timeout (10 s) are forgotten by the idle sweep, so a grain
/// that failed once does not hold a record forever: its next failures count from one.
#[tokio::test(start_paused = true)]
async fn old_activation_failures_are_forgotten() {
    let node = node().grain::<Broken>().build();
    let grain: BrokenRef = node.get(1);
    for _ in 0..2 {
        assert_eq!(grain.ping().await, Err(CallError::Poisoned));
    }

    tokio::time::sleep(Duration::from_secs(13)).await;

    for _ in 0..2 {
        assert_eq!(grain.ping().await, Err(CallError::Poisoned), "counted anew");
    }
}
