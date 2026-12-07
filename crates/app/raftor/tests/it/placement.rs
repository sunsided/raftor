//! Placement (issue #127): a prefer-local grain activates on the node of its first call,
//! and stays a single activation cluster-wide when its shard's Epoch changes or its host
//! goes.

use std::sync::Arc;
use std::time::Duration;

use raftor::ExclusiveContext;
use raftor::MemoryNetwork;
use raftor::Node;
use raftor::NodeId;
use raftor_domain::control::Command;
use raftor_domain::control::ControlView as _;

use crate::cluster::View;
use crate::cluster::id;
use crate::cluster::state;
use crate::cluster::view;
use crate::support::node;

/// A grain that counts its calls in memory, so a count that keeps rising shows that one
/// activation served them all.
#[derive(Default)]
pub struct Near {
    /// Calls served by this activation.
    calls: u64,
}

#[raftor::grain(type_id = 90, prefer_local)]
impl Near {
    /// Count this call and return the count so far.
    #[method(id = 1)]
    fn hit(&mut self, _ctx: &mut ExclusiveContext<'_, Self>) -> u64 {
        self.calls = self.calls.saturating_add(1);
        self.calls
    }
}

/// Nodes 1 to 3 of a three-node cluster in which node 1 owns every shard, on one network,
/// with the view they share.
fn trio() -> (Arc<View>, Vec<Node>) {
    let shared = view(state(&[]));
    let network = MemoryNetwork::new();
    let nodes = (1..=3)
        .map(|node_id| {
            let routes: Arc<dyn raftor::ControlView> = shared.clone();
            node()
                .cluster(NodeId(node_id), routes, &network)
                .grain::<Near>()
                .build()
        })
        .collect();

    (shared, nodes)
}

/// Commit `command` into `routes` as the next log entry, and let the nodes react.
async fn commit(routes: &View, command: Command) {
    let mut next = (*routes.current()).clone();
    let index = next.last_applied().saturating_add(1);
    next.apply(index, command).expect("the command applies");
    routes.0.send_replace(Arc::new(next));
    tokio::time::sleep(Duration::from_millis(10)).await;
}

/// The number of activations on each node, in order.
fn activations(nodes: &[Node]) -> Vec<usize> {
    nodes.iter().map(Node::activation_count).collect()
}

/// Call grain 1 from `node`, and return its count.
async fn hit(node: &Node) -> u64 {
    let near: NearRef = node.get(1);
    near.hit().await.expect("the call runs")
}

/// The grain activates on the node of its first call, and later calls from any node, the
/// owner's included, reach that activation.
#[tokio::test(start_paused = true)]
async fn a_prefer_local_grain_runs_where_first_called() {
    let (_routes, nodes) = trio();

    assert_eq!(hit(&nodes[1]).await, 1);
    assert_eq!(hit(&nodes[2]).await, 2);
    assert_eq!(hit(&nodes[0]).await, 3);
    assert_eq!(hit(&nodes[1]).await, 4);
    assert_eq!(activations(&nodes), [0, 1, 0]);
}

/// The owner's own first call places the grain on the owner, and others then reach it there.
#[tokio::test(start_paused = true)]
async fn the_owner_calling_first_keeps_it() {
    let (_routes, nodes) = trio();

    assert_eq!(hit(&nodes[0]).await, 1);
    assert_eq!(hit(&nodes[2]).await, 2);
    assert_eq!(activations(&nodes), [1, 0, 0]);
}

/// A new Epoch of the shard retires the placed activation, and the next call places the
/// grain anew: after a crash reassignment, a completed Handoff, and a restart of the owner.
#[tokio::test(start_paused = true)]
async fn a_new_epoch_retires_the_placed_grain() {
    for case in 0..3 {
        let (routes, nodes) = trio();
        assert_eq!(hit(&nodes[1]).await, 1);
        let shard = routes
            .current()
            .shard_of(&id::<Near>(1))
            .expect("bootstrapped")
            .first;

        let (owner, commands) = match case {
            0 => (
                2,
                vec![Command::Assign {
                    shard,
                    owner: NodeId(3),
                }],
            ),
            1 => (
                2,
                vec![
                    Command::BeginHandoff {
                        shard,
                        to: NodeId(3),
                    },
                    Command::CompleteHandoff { shard },
                ],
            ),
            _ => (
                0,
                vec![Command::Renew {
                    node: NodeId(1),
                    incarnation: 7,
                }],
            ),
        };
        for command in commands {
            commit(&routes, command).await;
        }
        assert_eq!(
            activations(&nodes),
            [0, 0, 0],
            "case {case}: the grant outlived its Epoch"
        );

        assert_eq!(
            hit(&nodes[owner]).await,
            1,
            "case {case}: a fresh activation"
        );
        assert_eq!(
            hit(&nodes[1]).await,
            2,
            "case {case}: reaches the same activation"
        );
        let mut expected = [0, 0, 0];
        expected[owner] = 1;
        assert_eq!(activations(&nodes), expected, "case {case}");
    }
}

/// A host that leaves stops its placed grains; one declared dead is replaced on the next
/// call, which places the grain on its caller.
#[tokio::test(start_paused = true)]
async fn a_host_that_goes_hands_the_grain_on() {
    let (routes, nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    commit(&routes, Command::Drain { node: NodeId(2) }).await;
    assert_eq!(
        activations(&nodes),
        [0, 0, 0],
        "a leaving host keeps its grain"
    );

    let (routes, mut nodes) = trio();
    assert_eq!(hit(&nodes[1]).await, 1);
    commit(&routes, Command::Dead { node: NodeId(2) }).await;
    nodes.remove(1);
    assert_eq!(hit(&nodes[1]).await, 1, "placed anew on node 3");
    assert_eq!(hit(&nodes[0]).await, 2);
    assert_eq!(activations(&nodes), [0, 1]);
}
