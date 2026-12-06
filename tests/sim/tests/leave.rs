//! Graceful leave against the real control plane (E5.6): a node told to stop hands off
//! all its shards before it exits, and no call fails meanwhile (AC-8).

use std::time::Duration;

use openraft::async_runtime::WatchReceiver as _;
use raftor_domain::control::ControlNode as _;
use raftor_domain::control::ControlView as _;
use raftor_domain::control::NodeId;
use raftor_membership::leave;
use raftor_rt::SimRuntime;
use raftor_sim::formation::Formation;
use raftor_sim::formation::Members;
use raftor_sim::formation::static_discovery;
use raftor_sim::grains::add;
use raftor_sim::network::ControlNode;
use raftor_sim::network::TcpPeers;

const SEEDS: [u64; 2] = [7, 2026];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// How many calls the client makes while node-1 leaves, one every [`PAUSE`].
const CALLS: u64 = 40;

/// The pause between two calls.
const PAUSE: Duration = Duration::from_millis(250);

/// Whether `node` holds a settled configuration of every host as a voter (see the crash
/// simulation): only then can the founder's vote go without losing the quorum.
fn three_voters(node: &ControlNode) -> bool {
    let metrics = node.raft().metrics().borrow_watched().clone();
    let membership = metrics.membership_config.membership();
    membership.get_joint_config().len() == 1 && membership.voter_ids().count() == HOSTS.len()
}

/// Three maintained hosts with grain nodes, formed until all of them vote; node-1
/// founded the cluster, so it owns every shard.
fn formed(seed: u64) -> Formation {
    let mut formation = Formation::with_grains(seed).maintaining();
    for host in HOSTS {
        formation.add(host, host == "node-1", static_discovery(&HOSTS));
    }

    let ready = formation.run_until(Duration::from_secs(60), |members| {
        members.grain_nodes.len() == HOSTS.len()
            && members.nodes.len() == HOSTS.len()
            && members.nodes.values().all(|node| three_voters(node))
    });
    assert!(ready, "seed {seed}: the cluster did not form three voters");
    formation
}

/// Whether the leader among the hosts still running no longer lists `gone`.
fn removed(members: &Members, gone: NodeId) -> bool {
    members
        .nodes
        .iter()
        .filter(|(host, _)| *host != "node-1")
        .any(|(_, node)| node.leader_view().is_some() && node.current().status(gone).is_none())
}

/// node-1, which owns every shard and founded the cluster, leaves while a client on
/// node-3 keeps calling a counter: every call succeeds, node-1 holds no shard when it
/// exits, and the leader then removes it.
#[test]
fn a_stopping_node_hands_off_every_shard_before_it_exits() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let (leaving, id, caller) = {
            let members = formation.shared.lock().unwrap();
            let id = *members.ids["node-1"].last().unwrap();
            (
                members.nodes["node-1"].clone(),
                id,
                members.grain_nodes["node-3"].clone(),
            )
        };

        let calls = async move {
            let mut results = Vec::new();
            for _ in 0..CALLS {
                results.push(add(&caller, 7, 1).await);
                tokio::time::sleep(PAUSE).await;
            }
            results
        };
        let stop = async move {
            let runtime = SimRuntime::new(seed);
            let left = leave(id, &TcpPeers, &*leaving, &runtime, Duration::from_secs(60)).await;
            // What the node would exit with: its table at the moment `leave` returns.
            let held = leaving.current().shards().any(|shard| shard.involves(id));
            (left, held)
        };
        let both = async move { tokio::join!(stop, calls) };
        let ((left, held_on_exit), results) = formation
            .run_client("sigterm", Duration::from_secs(120), both)
            .expect("the leave and the calls finished");

        assert!(
            left.unwrap(),
            "seed {seed}: node-1 still held shards (AC-8)"
        );
        assert!(
            !held_on_exit,
            "seed {seed}: node-1 left before its Handoffs completed (AC-8)"
        );
        let expected: Vec<_> = (1..=CALLS).map(Ok).collect();
        assert_eq!(
            results, expected,
            "seed {seed}: a call failed during the leave"
        );

        formation.crash("node-1");
        let gone = formation.run_until(Duration::from_secs(60), |members| removed(members, id));
        assert!(gone, "seed {seed}: the leader did not remove node-1");
    }
}
