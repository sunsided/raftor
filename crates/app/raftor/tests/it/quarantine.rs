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
