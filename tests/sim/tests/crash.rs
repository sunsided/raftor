//! Crash reassignment against the real control plane (E5.3): once the owner of a shard
//! crashed and was declared dead, the leader gives its shards to live nodes under new
//! Epochs, and calls succeed there with every earlier write (AC-4).

use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use openraft::async_runtime::WatchReceiver as _;
use raftor::__private::Grain as _;
use raftor::CallError;
use raftor::GrainId;
use raftor::GrainKey;
use raftor::Node;
use raftor_domain::control::ControlNode as _;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView as _;
use raftor_domain::control::NodeId;
use raftor_sim::formation::Formation;
use raftor_sim::formation::Members;
use raftor_sim::formation::static_discovery;
use raftor_sim::grains::Counter;
use raftor_sim::grains::CounterRef;
use raftor_sim::network::ControlNode;

const SEEDS: [u64; 2] = [7, 2026];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// The grain the test calls.
fn grain() -> GrainId {
    GrainId::new(Counter::TYPE_ID, GrainKey::from_u64(7))
}

/// The committed control state, as the host that leads sees it.
fn leader_state(members: &Members) -> Option<Arc<ControlState>> {
    members
        .nodes
        .values()
        .find(|node| node.leader_view().is_some())
        .map(|node| node.current())
}

/// Whether `node` holds a settled configuration of every host as a voter. A node still in
/// the joint configuration that added them needs the founder for a quorum, so crashing the
/// founder before every node settled would leave no leader.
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

/// Run `work` as a simulated client until it finished or `limit` passed; its result, if
/// it finished.
fn run<T: Send + 'static>(
    formation: &mut Formation,
    name: &str,
    limit: Duration,
    work: impl Future<Output = T> + 'static,
) -> Option<T> {
    let slot = Arc::new(Mutex::new(None));
    let result = slot.clone();
    formation.sim.client(name, async move {
        let value = work.await;
        *slot.lock().unwrap() = Some(value);
        Ok(())
    });
    formation.run_until(limit, |_| result.lock().unwrap().is_some());
    result.lock().unwrap().take()
}

/// Add `amount` to the counter through `node`.
fn add(node: &Node, amount: u64) -> impl Future<Output = Result<u64, CallError>> + use<> {
    let counter: CounterRef = node.get(7);
    async move { counter.add(amount).await }
}

/// The node with `host`'s grain node, taken out of the shared report.
fn grain_node(formation: &Formation, host: &str) -> Node {
    formation.shared.lock().unwrap().grain_nodes[host].clone()
}

/// After the owner of every shard crashes, the new leader declares it dead and gives each
/// of its shards to a live node under a new Epoch; the counter then answers there with the
/// write made before the crash.
#[test]
fn crashed_owners_shards_are_reassigned() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let (dead, before) = {
            let members = formation.shared.lock().unwrap();
            let state = leader_state(&members).unwrap();
            (*members.ids["node-1"].last().unwrap(), state)
        };
        assert!(
            before.shards().all(|shard| shard.owner == dead),
            "seed {seed}"
        );

        let caller = grain_node(&formation, "node-3");
        let first = run(
            &mut formation,
            "first",
            Duration::from_secs(10),
            add(&caller, 5),
        );
        assert_eq!(first, Some(Ok(5)), "seed {seed}");

        formation.crash("node-1");
        let moved = formation.run_until(Duration::from_secs(60), |members| {
            leader_state(members).is_some_and(|state| state.shards().all(|s| s.owner != dead))
        });
        assert!(
            moved,
            "seed {seed}: the dead node's shards were not reassigned"
        );

        let after = leader_state(&formation.shared.lock().unwrap()).unwrap();
        for (old, new) in before.shards().zip(after.shards()) {
            assert!(
                new.epoch > old.epoch,
                "seed {seed}: shard {:#x} kept its Epoch",
                old.first
            );
        }
        let owners: Vec<NodeId> = after.shards().map(|shard| shard.owner).collect();
        assert!(owners.iter().all(|owner| *owner != dead), "seed {seed}");

        let second = run(
            &mut formation,
            "second",
            Duration::from_secs(20),
            add(&caller, 5),
        );
        assert_eq!(second, Some(Ok(10)), "seed {seed}: AC-4");
        let owner = after.shard_of(&grain()).unwrap().owner;
        let host = if *formation.shared.lock().unwrap().ids["node-2"]
            .last()
            .unwrap()
            == owner
        {
            "node-2"
        } else {
            "node-3"
        };
        assert_eq!(
            grain_node(&formation, host).activation_count(),
            1,
            "seed {seed}"
        );
    }
}
