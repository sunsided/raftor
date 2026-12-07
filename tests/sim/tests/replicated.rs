//! Replicated shard storage under a crash (issue #130, ADR 0015): a counter's committed
//! count survives the crash of its owner and is served by a replica that becomes owner,
//! with no store shared between the hosts to reload it from.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use openraft::async_runtime::WatchReceiver as _;
use raftor::__private::Grain as _;
use raftor::CallError;
use raftor::GrainId;
use raftor::GrainKey;
use raftor::Node;
use raftor_domain::control::Admission;
use raftor_domain::control::ControlNode as _;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView as _;
use raftor_domain::control::NodeId;
use raftor_sim::formation::Formation;
use raftor_sim::formation::Members;
use raftor_sim::formation::static_discovery;
use raftor_sim::grains::Counter;
use raftor_sim::grains::add;
use raftor_sim::network::ControlNode;

const SEEDS: [u64; 3] = [7, 2026, 42];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// The counter the test adds to.
const KEY: u64 = 7;

/// How many writes commit before the owner crashes.
const WRITES: u64 = 4;

/// The grain the test calls.
fn grain() -> GrainId {
    GrainId::new(Counter::TYPE_ID, GrainKey::from_u64(KEY))
}

/// The control node of the host that leads, if one does.
fn leader(members: &Members) -> Option<Arc<ControlNode>> {
    members
        .nodes
        .values()
        .find(|node| node.leader_view().is_some())
        .cloned()
}

/// Whether `node` holds a settled configuration of every host as a voter.
fn three_voters(node: &ControlNode) -> bool {
    let metrics = node.raft().metrics().borrow_watched().clone();
    let membership = metrics.membership_config.membership();
    membership.get_joint_config().len() == 1 && membership.voter_ids().count() == HOSTS.len()
}

/// Three maintained hosts whose counters live in replica groups, formed until all of
/// them vote; node-1 founded the cluster, so it owns every shard.
fn formed(seed: u64) -> Formation {
    let mut formation = Formation::with_grains(seed).replicating().maintaining();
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

/// Replicate the counter's shard on every host, through the leader.
fn replicate(formation: &mut Formation, seed: u64) {
    let (leader, nodes) = {
        let members = formation.shared.lock().unwrap();
        let nodes: BTreeSet<NodeId> = members
            .ids
            .values()
            .filter_map(|ids| ids.last().copied())
            .collect();
        (leader(&members).expect("a leader"), nodes)
    };
    let shard = leader.current().shard_of(&grain()).unwrap().first;
    let replicate = async move { leader.replicate(shard, nodes).await };
    let done = formation.run_client("replicate", Duration::from_secs(10), replicate);
    assert!(
        matches!(done, Some(Ok(Admission::Admitted))),
        "seed {seed}: {done:?}"
    );
}

/// The grain node of `host`.
fn grain_node(formation: &Formation, host: &str) -> Node {
    formation.shared.lock().unwrap().grain_nodes[host].clone()
}

/// The committed control state, as the leader sees it.
fn leader_state(members: &Members) -> Option<Arc<ControlState>> {
    leader(members).map(|node| node.current())
}

/// Add 1 to the counter through `caller`, and expect `count`. A call that finds the
/// counter unavailable did not run, so it is retried, for up to a minute: a new owner may
/// first have to catch its log up through a Helper.
fn add_one(formation: &mut Formation, caller: &Node, count: u64, seed: u64) {
    for attempt in 0..12 {
        // A client is a turmoil host, whose name must be unique.
        let name = format!("add-{count}-{attempt}");
        let added = formation.run_client(&name, Duration::from_secs(30), add(caller, KEY, 1));
        if added != Some(Err(CallError::Unavailable)) {
            assert_eq!(added, Some(Ok(count)), "seed {seed}");
            return;
        }
        formation.run_until(Duration::from_secs(5), |_| false);
    }

    panic!("seed {seed}: the counter stayed unavailable");
}

/// The counter's owner crashes after a run of acknowledged writes. Once a replica owns its
/// shard, the counter answers there with every acknowledged write, though no host shares a
/// store.
///
/// The old owner does not return here: the harness runs a grain's turns on the client host
/// that first called it, which keeps the crashed host's control log open. The replica
/// crate's tests restart a replica.
#[test]
fn a_replica_serves_the_records_after_its_owner_crashed() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        replicate(&mut formation, seed);
        let dead = *formation.shared.lock().unwrap().ids["node-1"]
            .last()
            .unwrap();
        let caller = grain_node(&formation, "node-3");
        for count in 1..=WRITES {
            add_one(&mut formation, &caller, count, seed);
        }

        formation.crash("node-1");
        let moved = formation.run_until(Duration::from_secs(60), |members| {
            leader_state(members)
                .and_then(|state| state.shard_of(&grain()).map(|shard| shard.owner != dead))
                .unwrap_or(false)
        });
        assert!(moved, "seed {seed}: the counter's shard was not reassigned");
        add_one(&mut formation, &caller, WRITES + 1, seed);
    }
}
