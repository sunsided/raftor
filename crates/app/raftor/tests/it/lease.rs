//! A node that loses its Lease stops serving and deactivates everything, and serves again
//! once the lease is back (ADR 0004).

use std::sync::Arc;
use std::time::Duration;

use raftor::BoxFuture;
use raftor::CallError;
use raftor::Lease;
use raftor::Node;
use tokio::sync::watch;

use crate::account::Account;
use crate::account::AccountRef;
use crate::cluster::Bounce;
use crate::cluster::BounceRef;
use crate::idle::Ticker;
use crate::idle::TickerRef;
use crate::support::node;
use crate::support::settle;

/// A lease the test holds or drops.
struct Switch(watch::Sender<bool>);

impl Lease for Switch {
    fn held(&self) -> bool {
        *self.0.borrow()
    }

    fn until(&self, held: bool) -> BoxFuture<'_, ()> {
        let mut changes = self.0.subscribe();
        Box::pin(async move {
            changes
                .wait_for(|now| *now == held)
                .await
                .expect("the switch outlives its waiters");
        })
    }

    /// Lost until the test holds it again, as `RaftLease` is until the next contact.
    fn interrupted(&self) {
        self.0.send_replace(false);
    }
}

/// A node with the account grain under a lease that starts `held`.
fn leased(held: bool) -> (Node, Arc<Switch>) {
    let lease = Arc::new(Switch(watch::Sender::new(held)));
    let node = node()
        .lease(lease.clone())
        .grain::<Account>()
        .grain::<Bounce>()
        .grain::<Ticker>()
        .build();

    (node, lease)
}

/// Losing the lease deactivates every activation and refuses calls (AC-5, AC-6); getting
/// it back serves again.
#[tokio::test(start_paused = true)]
async fn lost_lease_stops_serving() {
    let (node, lease) = leased(true);
    let accounts: Vec<AccountRef> = (1..=3).map(|key| node.get(key)).collect();
    for account in &accounts {
        assert_eq!(account.deposit(5).await, Ok(5));
    }
    assert_eq!(node.activation_count(), 3);

    lease.0.send_replace(false);
    settle().await;
    assert_eq!(node.activation_count(), 0);
    assert_eq!(accounts[0].balance().await, Err(CallError::Unavailable));
    assert_eq!(node.activation_count(), 0);

    lease.0.send_replace(true);
    settle().await;
    assert_eq!(accounts[0].balance().await, Ok(5));
}

/// A node that starts without its lease serves nothing until it holds one.
#[tokio::test(start_paused = true)]
async fn no_lease_no_service() {
    let (node, lease) = leased(false);
    let account: AccountRef = node.get(1);

    assert_eq!(account.deposit(1).await, Err(CallError::Unavailable));

    lease.0.send_replace(true);
    settle().await;
    assert_eq!(account.deposit(1).await, Ok(1));
}

/// A call queued behind a running turn is answered `Unavailable` when the lease is lost;
/// the running turn ends at its deadline, and its activation goes with it.
#[tokio::test(start_paused = true)]
async fn queued_calls_fail_and_running_turns_end() {
    let (node, lease) = leased(true);
    let grain: BounceRef = node.get(1);
    let stalled = tokio::spawn({
        let grain = grain.clone();
        async move { grain.stall().await }
    });
    settle().await;
    let queued = tokio::spawn({
        let grain = grain.clone();
        async move { grain.forward(0, 0).await }
    });
    settle().await;

    lease.0.send_replace(false);
    assert_eq!(queued.await.unwrap(), Err(CallError::Unavailable));
    assert_eq!(
        node.activation_count(),
        1,
        "the running turn keeps it until it ends"
    );

    assert_eq!(stalled.await.unwrap(), Err(CallError::Timeout));
    tokio::time::sleep(raftor::Config::default().cancel_grace).await;
    settle().await;
    assert_eq!(node.activation_count(), 0);
}

/// An activation still running when the lease comes back keeps its timers.
#[tokio::test(start_paused = true)]
async fn timers_survive_a_short_loss() {
    let (node, lease) = leased(true);
    let ticker: TickerRef = node.get(1);
    ticker.start().await.unwrap();
    let stalled = tokio::spawn({
        let ticker = ticker.clone();
        async move { ticker.stall().await }
    });
    settle().await;

    lease.0.send_replace(false);
    tokio::time::sleep(Duration::from_secs(2)).await;
    lease.0.send_replace(true);
    assert_eq!(stalled.await.unwrap(), Err(CallError::Timeout));

    let before = ticker.ticks().await.unwrap();
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    assert!(ticker.ticks().await.unwrap() > before, "the timer stopped");
}

/// A node frozen for longer than the watchdog allows finds out when it runs again, drops its
/// lease and refuses calls; a shorter delay costs nothing (issue #162). Jumping the paused
/// clock stands in for the freeze: no task runs while it jumps.
#[tokio::test(start_paused = true)]
async fn a_paused_node_drops_its_lease() {
    let (node, lease) = leased(true);
    let account: AccountRef = node.get(1);
    assert_eq!(account.deposit(5).await, Ok(5));

    tokio::time::advance(Duration::from_millis(800)).await;
    settle().await;
    assert!(*lease.0.borrow(), "a short delay kept the lease");

    tokio::time::advance(Duration::from_secs(3)).await;
    settle().await;
    assert!(!*lease.0.borrow(), "the pause dropped the lease");
    assert_eq!(account.balance().await, Err(CallError::Unavailable));
}
