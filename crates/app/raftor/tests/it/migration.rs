//! Migration (issue #128): the Shard Owner moves a placed grain's single activation to
//! another node, with the in-memory context its hooks hand over, while calls keep coming.

use std::time::Duration;

use raftor::CallError;
use raftor::ExclusiveContext;
use raftor::Node;
use raftor::NodeId;

use crate::placement::activations;
use crate::placement::trio;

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

/// Callers on every node keep calling while the grain moves around: every call runs, each
/// exactly once, on a single activation.
#[tokio::test(start_paused = true)]
async fn calls_during_moves_run_once() {
    let (_routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);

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

    let mut counts = Vec::new();
    for caller in callers {
        counts.push(
            caller
                .await
                .expect("the caller ran")
                .expect("the call runs"),
        );
    }
    counts.sort_unstable();
    assert_eq!(counts, (2..=61).collect::<Vec<u64>>());
    assert_eq!(hit(&nodes[2]).await, 62);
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
