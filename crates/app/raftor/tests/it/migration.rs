//! Migration (issue #128): the Shard Owner moves a placed grain's single activation to
//! another node, with the in-memory context its hooks hand over, while calls keep coming.

use std::sync::Arc;
use std::time::Duration;

use raftor::CallError;
use raftor::ExclusiveContext;
use raftor::MemoryNetwork;
use raftor::MemoryStorage;
use raftor::Node;
use raftor::NodeId;
use raftor_domain::control::Command;

use crate::placement::WAIT;
use crate::placement::activations;
use crate::placement::commit;
use crate::placement::start;
use crate::placement::trio;
use crate::placement::trio_on;
use crate::placement::trio_with;

/// A prefer-local grain that counts its calls in memory and carries the count when it
/// moves, so a count that keeps rising shows that each call ran once, on one activation.
#[derive(Default)]
pub struct Roamer {
    /// Calls served, across moves.
    calls: u64,
}

#[raftor::grain(type_id = 97, prefer_local)]
impl Roamer {
    /// Count this call and return the count so far.
    #[method(id = 1)]
    fn hit(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> u64 {
        self.calls = self.calls.saturating_add(1);
        self.calls
    }

    /// Hold the activation for `millis`, then count the call.
    #[method(id = 2)]
    async fn stall(&mut self, _ctx: &mut ExclusiveContext<'_, Self>, millis: u64) -> u64 {
        tokio::time::sleep(Duration::from_millis(millis)).await;
        self.calls = self.calls.saturating_add(1);
        self.calls
    }

    /// The count, as the migration context.
    #[dehydrate]
    fn pack(&mut self) -> Vec<u8> {
        self.calls.to_be_bytes().to_vec()
    }

    /// Take the count from the migration context.
    #[rehydrate]
    fn unpack(&mut self, context: &[u8]) {
        self.calls = context.try_into().map_or(0, u64::from_be_bytes);
    }
}

/// A prefer-local grain that stays where it was placed.
#[derive(Default)]
pub struct Anchor;

#[raftor::grain(type_id = 98, prefer_local, immovable)]
impl Anchor {
    /// Answer.
    #[method(id = 1)]
    fn ping(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> bool {
        true
    }
}

/// A prefer-local grain whose rehydrate hook panics.
#[derive(Default)]
pub struct Brittle {
    /// Calls served by this activation.
    calls: u64,
}

#[raftor::grain(type_id = 99, prefer_local)]
impl Brittle {
    /// Count this call and return the count so far.
    #[method(id = 1)]
    fn hit(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> u64 {
        self.calls = self.calls.saturating_add(1);
        self.calls
    }

    /// The count, as the migration context.
    #[dehydrate]
    fn pack(&mut self) -> Vec<u8> {
        self.calls.to_be_bytes().to_vec()
    }

    /// Fail to take the context.
    #[rehydrate]
    #[expect(clippy::panic, reason = "the panic is the fault under test")]
    fn unpack(&mut self, _context: &[u8]) {
        self.calls = 100;
        panic!("cannot take the context");
    }
}

/// Call grain 1 from `node`, and return its count.
async fn hit(node: &Node) -> u64 {
    let roamer: RoamerRef = node.get(1);
    roamer.hit().await.expect("the call runs")
}

/// Ask `node` to move grain 1 to node `to`.
async fn migrate(node: &Node, to: u64) -> Result<bool, CallError> {
    let roamer: RoamerRef = node.get(1);
    node.migrate(roamer.id().clone(), NodeId(to)).await
}

/// A grain moves from one node to another with its context, whether the owner (node 1)
/// is the source, the target, or neither; only the node it moved to runs it afterwards.
#[tokio::test(start_paused = true)]
async fn a_grain_moves_with_its_context() {
    let (_routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    assert_eq!(activations(&nodes), [0, 1, 0]);

    let mut count = 1;
    for (asker, to) in [(2, 3), (0, 1), (1, 2), (2, 1)] {
        assert_eq!(migrate(&nodes[asker], to).await, Ok(true), "to node {to}");
        count += 1;
        assert_eq!(hit(&nodes[0]).await, count, "the count moved to node {to}");
        let mut expected = [0, 0, 0];
        expected[usize::try_from(to - 1).unwrap()] = 1;
        assert_eq!(activations(&nodes), expected, "only node {to} runs it");
    }
}

/// A host whose floors folded into a watermark refuses a live placement it never took. The
/// caller names the refused generation to the owner, which places the grain anew on the
/// same host: the running activation serves the call, and no second one starts (issue
/// #141).
#[tokio::test(start_paused = true)]
async fn an_over_refused_placement_is_placed_anew_on_its_host() {
    let storage = Arc::new(MemoryStorage::new());
    let (_routes, nodes) = trio_with(&MemoryNetwork::new(), &storage, Some(0));
    let (first, second): (RoamerRef, RoamerRef) = (nodes[1].get(1), nodes[1].get(2));
    assert_eq!(first.hit().await, Ok(1), "placed on node 2");

    // Placed anew where it runs: node 2 has not taken the new generation yet.
    let moved = nodes[0].migrate(first.id().clone(), NodeId(2)).await;
    assert_eq!(moved, Ok(true));
    // A younger placement on node 2 moves away, which raises its watermark above it.
    assert_eq!(second.hit().await, Ok(1));
    let moved = nodes[0].migrate(second.id().clone(), NodeId(3)).await;
    assert_eq!(moved, Ok(true));
    assert_eq!(activations(&nodes), [0, 1, 0]);

    let from_third: RoamerRef = nodes[2].get(1);
    assert_eq!(from_third.hit().await, Ok(2), "the same activation");
    assert_eq!(activations(&nodes), [0, 1, 0], "no second activation");
}

/// Callers on every node keep calling while the grain moves around, and while a slow turn
/// holds up its first release: every call runs, each exactly once, on a single activation.
#[tokio::test(start_paused = true)]
async fn calls_during_moves_run_once() {
    let (_routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    let roamer: RoamerRef = nodes[1].get(1);
    let stall = tokio::spawn(async move { roamer.stall(50).await });

    let callers: Vec<_> = (0..3)
        .flat_map(|caller| {
            let node = nodes[caller].clone();
            (0..20).map(move |delay| {
                let roamer: RoamerRef = node.get(1);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    roamer.hit().await
                })
            })
        })
        .collect();
    for to in [3, 1, 2, 3, 2, 1] {
        tokio::time::sleep(Duration::from_millis(3)).await;
        assert_eq!(migrate(&nodes[0], to).await, Ok(true), "to node {to}");
    }

    let mut counts = vec![stall.await.expect("the stall ran").expect("the call runs")];
    for caller in callers {
        counts.push(
            caller
                .await
                .expect("the caller ran")
                .expect("the call runs"),
        );
    }
    counts.sort_unstable();
    assert_eq!(counts, (2..=62).collect::<Vec<u64>>());
    assert_eq!(hit(&nodes[2]).await, 63);
}

/// The owner moves only a grain its directory places under the shard's current Epoch: not
/// one never called, not one whose Epoch changed since, and nothing while it has not
/// renewed after a restart.
#[tokio::test(start_paused = true)]
async fn a_move_needs_a_current_placement() {
    let (network, storage) = (MemoryNetwork::new(), Arc::new(MemoryStorage::new()));
    let (routes, mut nodes) = trio_on(&network, &storage);
    assert_eq!(migrate(&nodes[0], 3).await, Ok(false), "never placed");

    assert_eq!(hit(&nodes[1]).await, 1);
    let renew = Command::Renew {
        node: NodeId(1),
        incarnation: 1,
    };
    commit(&routes, renew).await;
    assert_eq!(migrate(&nodes[0], 3).await, Ok(false), "a new Epoch");

    assert_eq!(hit(&nodes[1]).await, 1);
    nodes[0] = start(&routes, &network, &storage, 1, 9);
    assert_eq!(migrate(&nodes[2], 3).await, Ok(false), "a restarted owner");
    assert_eq!(activations(&nodes), [0, 1, 0]);
}

/// A move whose request is dropped while the source drains keeps the grain on the source,
/// and its activation, with the calls it served, stays.
#[tokio::test(start_paused = true)]
async fn a_cancelled_move_keeps_the_grain() {
    let (_routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    let roamer: RoamerRef = nodes[1].get(1);
    let stall = tokio::spawn(async move { roamer.stall(5_000).await });
    tokio::time::sleep(Duration::from_millis(10)).await;

    let cancelled = tokio::time::timeout(Duration::from_secs(1), migrate(&nodes[0], 3)).await;
    assert!(cancelled.is_err(), "the move still waited for the release");
    assert_eq!(hit(&nodes[2]).await, 3, "the activation stayed");
    assert_eq!(stall.await.expect("the stall ran"), Ok(2));
    assert_eq!(activations(&nodes), [0, 1, 0]);
}

/// When the node running the grain does not release it in time, the owner keeps it there:
/// the move fails, and the grain runs on no other node.
#[tokio::test(start_paused = true)]
async fn an_unanswered_release_keeps_the_grain() {
    let (_routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    let roamer: RoamerRef = nodes[1].get(1);
    let stall = tokio::spawn(async move { roamer.stall(60_000).await });
    tokio::time::sleep(Duration::from_millis(10)).await;

    assert_eq!(migrate(&nodes[0], 3).await, Ok(false));
    assert_eq!(activations(&nodes), [0, 1, 0]);
    hit(&nodes[2]).await;
    assert_eq!(activations(&nodes), [0, 1, 0], "node 3 never ran it");
    drop(stall);
}

/// The owner refuses to move an immovable grain, and the grain stays where it runs.
#[tokio::test(start_paused = true)]
async fn an_immovable_grain_stays() {
    let (_routes, nodes) = trio();
    let anchor: AnchorRef = nodes[1].get(1);
    assert_eq!(anchor.ping().await, Ok(true));

    let id = anchor.id().clone();
    assert_eq!(nodes[0].migrate(id, NodeId(3)).await, Ok(false));
    assert_eq!(anchor.ping().await, Ok(true));
    assert_eq!(activations(&nodes), [0, 1, 0]);
}

/// A host whose only grain type is [`Roamer`], the busy activation of grain 1 on it, and a
/// release of it placed under generation 5, under way.
async fn releasing() -> (
    Arc<raftor::Host>,
    raftor::GrainId,
    raftor::BoxFuture<'static, Vec<u8>>,
) {
    let runtime = Arc::new(raftor::SimRuntime::new(1));
    let host = raftor_activation::HostBuilder::new(runtime, Arc::new(MemoryStorage::new()))
        .grain::<Roamer>()
        .build();
    let roamer: RoamerRef = host.get(1);
    tokio::spawn(roamer.stall(100));
    tokio::time::sleep(Duration::from_millis(10)).await;

    let id = roamer.id().clone();
    let released = host.release(&id, 5);
    (host, id, released)
}

/// A call of the released placement, admitted before the release, does not call it off;
/// one of a newer placement does, and the activation stays.
#[tokio::test(start_paused = true)]
async fn only_a_newer_placement_calls_off_a_release() {
    let (host, id, released) = releasing().await;
    host.keep(&id, 5);
    assert_eq!(
        released.await,
        1_u64.to_be_bytes(),
        "released after the queue"
    );
    assert_eq!(host.activation_count(), 0);

    let (host, id, released) = releasing().await;
    host.keep(&id, 6);
    assert_eq!(released.await, Vec::<u8>::new(), "called off");
    assert_eq!(host.activation_count(), 1);
}

/// A rehydrate hook that panics loses the context: the grain starts from its persisted
/// state on the node it moved to, and it is not quarantined.
#[tokio::test(start_paused = true)]
async fn a_rehydrate_panic_loses_only_the_context() {
    let (_routes, nodes) = trio();
    let brittle: BrittleRef = nodes[1].get(1);
    assert_eq!(brittle.hit().await, Ok(1));
    assert_eq!(
        nodes[0].migrate(brittle.id().clone(), NodeId(3)).await,
        Ok(true)
    );

    let far: BrittleRef = nodes[0].get(1);
    assert_eq!(far.hit().await, Ok(1), "started anew");
    assert_eq!(far.hit().await, Ok(2));
    assert_eq!(activations(&nodes), [0, 0, 1]);
}

/// A move to the node that runs the grain changes nothing.
#[tokio::test(start_paused = true)]
async fn a_move_to_where_it_runs_changes_nothing() {
    let (_routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    assert_eq!(migrate(&nodes[0], 2).await, Ok(true));
    assert_eq!(hit(&nodes[2]).await, 2);
    assert_eq!(activations(&nodes), [0, 1, 0]);
}

/// A node about to leave moves the grains placed on it back to their owner, with their
/// context, so after it drains the next call answers at once, not after the wait; an
/// immovable grain stays, is retired at the drain, and is placed anew after the wait
/// (issue #171).
#[tokio::test(start_paused = true)]
async fn a_leaving_node_moves_its_grains_to_their_owner() {
    let (routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    let anchor: AnchorRef = nodes[1].get(1);
    assert!(anchor.ping().await.expect("the call runs"));
    assert_eq!(activations(&nodes), [0, 2, 0]);

    assert_eq!(
        nodes[1].evacuate(Duration::ZERO).await,
        0,
        "no time, no move"
    );
    assert_eq!(activations(&nodes), [0, 2, 0]);
    assert_eq!(nodes[1].evacuate(WAIT).await, 1);
    commit(&routes, Command::Drain { node: NodeId(2) }).await;
    assert_eq!(activations(&nodes), [0, 0, 0], "the anchor was retired");

    let start = tokio::time::Instant::now();
    assert_eq!(hit(&nodes[2]).await, 2, "the count moved");
    assert!(start.elapsed() < WAIT, "no wait for a grain that moved");
    assert_eq!(activations(&nodes), [1, 0, 0], "on its owner");

    let anchor: AnchorRef = nodes[2].get(1);
    let start = tokio::time::Instant::now();
    assert!(anchor.ping().await.expect("the call runs"));
    assert!(
        start.elapsed() >= WAIT.saturating_sub(Duration::from_millis(30)),
        "an immovable grain waits"
    );
    assert_eq!(activations(&nodes), [1, 0, 1]);
}
