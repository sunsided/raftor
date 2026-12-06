//! Fencing under a network partition, against the real control plane and gated grains
//! (E5.7): the owner of every shard is cut off from the other control nodes while clients
//! keep calling a counter on both sides. The majority declares it dead and gives its shards
//! to live nodes under new Epochs; the stale owner keeps serving what it believes it owns.
//! Its writes are fenced by Epoch, so it never commits over the new owner's state (AC-9),
//! and the output gate releases only replies whose writes were accepted, so no released
//! reply is lost (AC-10). The check: once the partition heals, the counter equals the sum
//! of every reply that succeeded, on either side.

use std::time::Duration;

use openraft::async_runtime::WatchReceiver as _;
use raftor::__private::Grain as _;
use raftor::GrainId;
use raftor::GrainKey;
use raftor_domain::control::ControlView as _;
use raftor_sim::formation::Formation;
use raftor_sim::formation::static_discovery;
use raftor_sim::grains::Counter;
use raftor_sim::grains::add;
use raftor_sim::network::ControlNode;

const SEEDS: [u64; 2] = [7, 2026];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// The counter the clients call.
const KEY: u64 = 7;

/// How many calls each side makes, one every [`PAUSE`].
const CALLS: usize = 60;

/// The pause between two calls of one side.
const PAUSE: Duration = Duration::from_millis(250);

/// Whether `node` holds a settled configuration of every host as a voter (see the crash
/// simulation).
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

/// The counter's grain.
fn grain() -> GrainId {
    GrainId::new(Counter::TYPE_ID, GrainKey::from_u64(KEY))
}

/// Call the counter `CALLS` times through `node`, adding one each time; how many calls
/// succeeded.
async fn hammer(node: raftor::Node) -> u64 {
    let mut succeeded: u64 = 0;
    for _ in 0..CALLS {
        if add(&node, KEY, 1).await.is_ok() {
            succeeded = succeeded.saturating_add(1);
        }
        tokio::time::sleep(PAUSE).await;
    }
    succeeded
}

/// Cut node-1 off from the other control nodes and run until both of them see the
/// counter's shard owned by another node.
fn partition_until_moved(formation: &mut Formation, seed: u64) {
    for other in ["node-2", "node-3"] {
        formation.sim.partition("node-1", other);
    }

    let stale = *formation.shared.lock().unwrap().ids["node-1"]
        .last()
        .unwrap();
    let moved = formation.run_until(Duration::from_secs(120), |members| {
        let majority = members.nodes.iter().filter(|(host, _)| *host != "node-1");
        majority.map(|(_, node)| node).all(|node| {
            let owner = node.current().shard_of(&grain()).map(|shard| shard.owner);
            owner.is_some_and(|owner| owner != stale)
        })
    });
    assert!(
        moved,
        "seed {seed}: the majority did not move the counter's shard"
    );
}

/// Whether node-1 still believes it owns every shard.
fn stale_view(formation: &Formation) -> bool {
    let members = formation.shared.lock().unwrap();
    let id = *members.ids["node-1"].last().unwrap();
    members.nodes["node-1"]
        .current()
        .shards()
        .all(|shard| shard.owner == id)
}

/// Once the majority moved the counter's shard and its new owner wrote, the stale owner,
/// still believing it owns the shard, keeps receiving calls next to the new owner: it
/// commits none of them and releases no reply, and the counter afterwards holds exactly
/// the calls that succeeded.
#[test]
fn stale_owner_neither_commits_nor_acknowledges() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let (stale, fresh) = {
            let members = formation.shared.lock().unwrap();
            let grains = &members.grain_nodes;
            (grains["node-1"].clone(), grains["node-3"].clone())
        };
        let before = formation.run_client("before", Duration::from_secs(10), add(&fresh, KEY, 1));
        assert_eq!(before, Some(Ok(1)), "seed {seed}");

        partition_until_moved(&mut formation, seed);
        let first = formation.run_client("first", Duration::from_secs(10), add(&fresh, KEY, 1));
        assert_eq!(
            first,
            Some(Ok(2)),
            "seed {seed}: the new owner did not write"
        );

        let both = async move { tokio::join!(hammer(stale), hammer(fresh.clone())) };
        let (on_stale, on_fresh) = formation
            .run_client("calls", Duration::from_secs(120), both)
            .expect("the calls finished");
        assert!(
            stale_view(&formation),
            "seed {seed}: node-1 learned of the move"
        );
        assert_eq!(
            on_stale, 0,
            "seed {seed}: the stale owner acknowledged a call (AC-9, AC-10)"
        );
        assert!(on_fresh > 0, "seed {seed}: the majority served nothing");

        for other in ["node-2", "node-3"] {
            formation.sim.repair("node-1", other);
        }
        let caller = formation.shared.lock().unwrap().grain_nodes["node-3"].clone();
        let after = formation.run_client("after", Duration::from_secs(30), add(&caller, KEY, 0));
        assert_eq!(
            after,
            Some(Ok(on_fresh.saturating_add(2))),
            "seed {seed}: a write was lost"
        );
    }
}
