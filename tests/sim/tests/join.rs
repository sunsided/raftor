//! Bootstrap and join (E3.4): a designated node founds the cluster, the others find it
//! through each Discovery provider and join as learners; a node without a reachable seed
//! never founds one; a restarted node keeps its id.

use std::time::Duration;

use openraft::async_runtime::WatchReceiver;
use raftor_domain::control::ControlView;
use raftor_domain::control::INITIAL_SHARDS;
use raftor_sim::formation::Formation;
use raftor_sim::formation::Members;
use raftor_sim::formation::dns_discovery;
use raftor_sim::formation::static_discovery;

const SEEDS: [u64; 2] = [3, 2026];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// Every host joined, and every node's control state lists all of them.
fn formed(members: &Members) -> bool {
    members.joined.len() == HOSTS.len()
        && members
            .nodes
            .values()
            .all(|node| node.current().members().count() == HOSTS.len())
}

/// Form a cluster of [`HOSTS`] with `node-1` as the bootstrap node, each host finding its
/// peers through `discovery`, then check what bootstrap and join must produce.
fn assert_forms(
    seed: u64,
    discovery: impl Fn() -> std::sync::Arc<dyn raftor_membership::Discovery>,
) {
    let mut formation = Formation::new(seed);
    for host in HOSTS {
        formation.add(host, host == "node-1", discovery());
    }

    assert!(
        formation.run_until(Duration::from_secs(60), formed),
        "seed {seed}: the cluster did not form"
    );

    let shared = formation.shared.lock().unwrap();
    let founder = shared.ids["node-1"][0];
    let state = shared.nodes["node-1"].current();
    assert!(
        state.cluster_id().is_some(),
        "seed {seed}: no Cluster Id (AC-3)"
    );
    assert_eq!(state.shards().count(), INITIAL_SHARDS, "seed {seed} (AC-2)");
    assert!(
        state.shards().all(|shard| shard.owner == founder),
        "seed {seed} (AC-2)"
    );

    let metrics = shared.nodes["node-1"]
        .raft()
        .metrics()
        .borrow_watched()
        .clone();
    let learners: Vec<u64> = metrics
        .membership_config
        .membership()
        .non_write_voter_ids()
        .collect();
    let joiners: Vec<u64> = ["node-2", "node-3"].map(|h| shared.ids[h][0].0).into();
    for joiner in joiners {
        assert!(
            learners.contains(&joiner),
            "seed {seed}: {joiner} is no learner (AC-6)"
        );
    }

    // What `is_member` reports after a restart: every joiner holds a log entry.
    for host in ["node-2", "node-3"] {
        let metrics = shared.nodes[host].raft().metrics().borrow_watched().clone();
        assert!(
            metrics.last_log_index.is_some(),
            "seed {seed}: {host} holds no log"
        );
    }
}

/// Nodes find the bootstrap node through a static seed list.
#[test]
fn nodes_join_through_static_discovery() {
    for seed in SEEDS {
        assert_forms(seed, || static_discovery(&HOSTS));
    }
}

/// Nodes find the bootstrap node through DNS.
#[test]
fn nodes_join_through_dns_discovery() {
    for seed in SEEDS {
        assert_forms(seed, || dns_discovery(&HOSTS));
    }
}

/// A node that is not the bootstrap node and finds no cluster keeps retrying and never
/// founds its own (AC-7).
#[test]
fn node_without_seed_never_bootstraps() {
    for seed in SEEDS {
        let mut formation = Formation::new(seed);
        formation.add("node-2", false, static_discovery(&["node-2"]));

        formation.run_until(Duration::from_secs(120), |_| false);

        let shared = formation.shared.lock().unwrap();
        assert!(
            shared.joined.is_empty(),
            "seed {seed}: the node claims to have joined"
        );
        let node = &shared.nodes["node-2"];
        assert_eq!(
            node.current().cluster_id(),
            None,
            "seed {seed}: it founded a cluster"
        );
        let metrics = node.raft().metrics().borrow_watched().clone();
        assert_eq!(metrics.membership_config.membership().nodes().count(), 0);
    }
}

/// A joined node that restarts comes back under the same id and stays one member (AC-8).
#[test]
fn restarted_node_keeps_its_id() {
    for seed in SEEDS {
        let mut formation = Formation::new(seed);
        for host in HOSTS {
            formation.add(host, host == "node-1", static_discovery(&HOSTS));
        }
        assert!(formation.run_until(Duration::from_secs(60), formed));

        formation.crash("node-2");
        formation.run_until(Duration::from_secs(2), |_| false);
        formation.restart("node-2");
        let rejoined =
            formation.run_until(Duration::from_secs(60), |m| m.joined.contains("node-2"));
        assert!(rejoined, "seed {seed}: node-2 did not come back");

        let shared = formation.shared.lock().unwrap();
        let ids = &shared.ids["node-2"];
        assert_eq!(ids.len(), 2, "seed {seed}: two starts");
        assert_eq!(ids[0], ids[1], "seed {seed}: the restart changed the id");
        assert_eq!(
            shared.nodes["node-1"].current().members().count(),
            HOSTS.len()
        );
    }
}
