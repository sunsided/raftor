//! Durable reminders under simulated time (E7.3, issue #57).

use std::sync::Arc;
use std::time::Duration;

use raftor::ControlView;
use raftor::ExclusiveContext;
use raftor::FjallStorage;
use raftor::MemoryNetwork;
use raftor::MemoryStorage;
use raftor::Node;
use raftor::NodeId;
use raftor::ReminderStorage;
use raftor::RuntimeRef;
use raftor::SharedContext;
use raftor::SimRuntime;
use tokio::time::sleep;

use crate::cluster::id;
use crate::cluster::state;
use crate::cluster::view;
use crate::support::node;

/// The persisted state of a [`Pinger`].
#[derive(Default, raftor::Message)]
pub struct PingerState {
    /// Reminder turns that committed.
    #[id(1)]
    fires: u64,
    /// The `missed` count of the last firing.
    #[id(2)]
    missed: u64,
}

/// A grain that counts the firings of its reminder `ping`.
#[derive(Default)]
pub struct Pinger;

#[raftor::grain(type_id = 90, state = PingerState)]
impl Pinger {
    /// Register `ping` with a period of `millis`; whether the store took it.
    #[method(id = 1)]
    async fn start(&mut self, ctx: &mut ExclusiveContext<'_, Self>, millis: u64) -> bool {
        let period = Duration::from_millis(millis);
        ctx.register_reminder("ping", period).await.is_ok()
    }

    /// Unregister `ping`; whether the store took it.
    #[method(id = 2)]
    async fn stop(&mut self, ctx: &mut ExclusiveContext<'_, Self>) -> bool {
        ctx.unregister_reminder("ping").await.is_ok()
    }

    /// The firings so far.
    #[method(id = 3)]
    fn fires(&self, ctx: &SharedContext<'_, Self>) -> u64 {
        ctx.state().fires
    }

    /// The `missed` count of the last firing.
    #[method(id = 4)]
    fn missed(&self, ctx: &SharedContext<'_, Self>) -> u64 {
        ctx.state().missed
    }

    /// Count a firing.
    #[reminder]
    fn on_reminder(&mut self, ctx: &mut ExclusiveContext<'_, Self>, name: &str, missed: u64) {
        assert_eq!(name, "ping", "the only reminder is `ping`");
        let state = ctx.state_mut();
        state.fires = state.fires.saturating_add(1);
        state.missed = missed;
    }
}

/// A grain whose reminder hook never returns.
#[derive(Default)]
pub struct Staller;

#[raftor::grain(type_id = 91, state = ())]
impl Staller {
    /// Register `stall` with a one-second period; whether the store took it.
    #[method(id = 1)]
    async fn start(&mut self, ctx: &mut ExclusiveContext<'_, Self>) -> bool {
        let period = Duration::from_secs(1);
        ctx.register_reminder("stall", period).await.is_ok()
    }

    /// Hang.
    #[reminder]
    async fn on_reminder(
        &mut self,
        _ctx: &mut ExclusiveContext<'_, Self>,
        _name: &str,
        _missed: u64,
    ) {
        std::future::pending::<()>().await;
    }
}

/// A node on `runtime` and `storage`, for Grain State and reminders both. Restarted nodes
/// share a runtime, since a simulated wall clock starts with its runtime.
fn on(runtime: &RuntimeRef, storage: &Arc<MemoryStorage>) -> Node {
    node()
        .runtime(runtime.clone())
        .storage(storage.clone())
        .reminders(storage.clone())
        .grain::<Pinger>()
        .build()
}

/// A registered reminder fires once per period, not once per poll; unregistered, it
/// fires no more (AC-4).
#[tokio::test(start_paused = true)]
async fn a_reminder_fires_until_unregistered() {
    let node = node().grain::<Pinger>().build();
    let pinger: PingerRef = node.get(1);
    assert_eq!(pinger.start(2_000).await, Ok(true));

    sleep(Duration::from_millis(6_500)).await;
    assert_eq!(pinger.fires().await, Ok(3));

    assert_eq!(pinger.stop().await, Ok(true));
    sleep(Duration::from_secs(5)).await;
    assert_eq!(pinger.fires().await, Ok(3));
}

/// A grain that hangs in its reminder hook holds up no other grain's reminders.
#[tokio::test(start_paused = true)]
async fn a_hanging_reminder_delays_no_other() {
    let node = node().grain::<Pinger>().grain::<Staller>().build();
    let staller: StallerRef = node.get(1);
    let pinger: PingerRef = node.get(1);
    assert_eq!(staller.start().await, Ok(true));
    assert_eq!(pinger.start(1_000).await, Ok(true));

    sleep(Duration::from_millis(3_500)).await;
    assert_eq!(pinger.fires().await, Ok(3));
}

/// A reminder outlives its node: a node started on the same storage after an outage fires
/// it once for the ticks it missed, with their count, then on the original phase again
/// (AC-5, AC-7).
#[tokio::test(start_paused = true)]
async fn a_reminder_catches_up_once_after_a_restart() {
    let runtime: RuntimeRef = Arc::new(SimRuntime::new(1));
    let storage = Arc::new(MemoryStorage::new());
    let first = on(&runtime, &storage);
    let pinger: PingerRef = first.get(1);
    assert_eq!(pinger.start(1_000).await, Ok(true));
    drop((pinger, first));

    sleep(Duration::from_millis(5_500)).await;
    let second = on(&runtime, &storage);
    let pinger: PingerRef = second.get(1);
    sleep(Duration::from_millis(1_100)).await;
    assert_eq!(pinger.fires().await, Ok(1), "one firing for six ticks");
    assert_eq!(pinger.missed().await, Ok(5));

    sleep(Duration::from_secs(1)).await;
    assert_eq!(pinger.fires().await, Ok(2));
    assert_eq!(pinger.missed().await, Ok(0));
}

/// A reminder outlives its node on durable storage: a node that reopens the same fjall
/// database after an outage fires it (AC-5, AC-7). The first node's tasks must let go of
/// the database for the second to open it.
#[tokio::test(start_paused = true)]
async fn a_reminder_fires_after_a_restart_on_fjall() {
    let dir = tempfile::tempdir().unwrap();
    let runtime: RuntimeRef = Arc::new(SimRuntime::new(1));
    let open = || {
        let storage = Arc::new(FjallStorage::open(dir.path()).unwrap());
        node()
            .runtime(runtime.clone())
            .storage(storage.clone())
            .reminders(storage)
            .grain::<Pinger>()
            .build()
    };

    let first = open();
    let pinger: PingerRef = first.get(1);
    assert_eq!(pinger.start(1_000).await, Ok(true));
    drop((pinger, first));

    sleep(Duration::from_millis(5_500)).await;
    let second = open();
    let pinger: PingerRef = second.get(1);
    sleep(Duration::from_millis(1_100)).await;
    assert_eq!(pinger.fires().await, Ok(1), "one firing for six ticks");
    assert_eq!(pinger.missed().await, Ok(5));
}

/// A node without reminder storage refuses to register one.
#[tokio::test(start_paused = true)]
async fn a_node_without_reminder_storage_refuses_reminders() {
    let node = node()
        .storage(Arc::new(MemoryStorage::new()))
        .grain::<Pinger>()
        .build();
    let pinger: PingerRef = node.get(1);
    assert_eq!(pinger.start(1_000).await, Ok(false));
}

/// A reminder follows its grain through a Handoff: the new owner fires it, the old one
/// no longer does (AC-6).
#[tokio::test(start_paused = true)]
async fn a_reminder_fires_on_the_new_owner_after_a_handoff() {
    let grain = id::<Pinger>(4);
    let storage = Arc::new(MemoryStorage::new());
    let network = MemoryNetwork::new();
    let shared = view(state(&[(grain.clone(), 2)]));
    let nodes: Vec<Node> = (1..=3)
        .map(|n| {
            let view: Arc<dyn ControlView> = shared.clone();
            node()
                .storage(storage.clone())
                .reminders(storage.clone())
                .cluster(NodeId(n), view, &network)
                .grain::<Pinger>()
                .build()
        })
        .collect();
    let pinger: PingerRef = nodes[0].get(4);
    assert_eq!(pinger.start(1_000).await, Ok(true));
    sleep(Duration::from_millis(2_500)).await;
    assert_eq!(pinger.fires().await, Ok(2));

    shared
        .0
        .send_replace(Arc::new(state(&[(grain.clone(), 2), (grain, 3)])));
    sleep(Duration::from_secs(2)).await;

    assert_eq!(pinger.fires().await, Ok(4), "the new owner fired it");
    let counts: Vec<usize> = nodes.iter().map(Node::activation_count).collect();
    assert_eq!(counts, [0, 0, 1]);
}

/// A turn on a deposed owner cannot remove a reminder the new owner registered under the
/// newer Epoch (issue #159). Each node believes it owns the grain: node 1 under the first
/// Epoch, node 2 under the one after the move.
#[tokio::test(start_paused = true)]
async fn a_deposed_owner_cannot_remove_a_newer_reminder() {
    let grain = id::<Pinger>(5);
    let storage = Arc::new(MemoryStorage::new());
    let deposed = state(&[(grain.clone(), 1)]);
    let current = state(&[(grain.clone(), 1), (grain.clone(), 2)]);
    let on = |node_id: u64, state| {
        let view: Arc<dyn ControlView> = view(state);
        node()
            .storage(storage.clone())
            .reminders(storage.clone())
            .cluster(NodeId(node_id), view, MemoryNetwork::new())
            .grain::<Pinger>()
            .build()
    };
    let (old, new) = (on(1, deposed), on(2, current));
    let stale: PingerRef = old.get(5);
    assert_eq!(stale.fires().await, Ok(0), "activated under the old Epoch");

    let fresh: PingerRef = new.get(5);
    assert_eq!(fresh.start(60_000).await, Ok(true));
    assert_eq!(
        stale.stop().await,
        Ok(false),
        "the stale removal is refused"
    );

    let hash = grain.shard_hash();
    let kept = storage.scan(hash, hash).await.expect("the store answers");
    assert_eq!(kept.iter().filter(|r| r.grain == grain).count(), 1);
}
