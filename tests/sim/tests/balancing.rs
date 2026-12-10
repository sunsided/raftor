//! Count-based balancing against the real control plane (E5.5): the leader spreads the
//! founder's shards over the cluster, a node added later gets its share (AC-6), and no two
//! Handoffs are ever in flight at once (AC-7).

use std::collections::BTreeMap;
use std::time::Duration;

use raftor_domain::control::ControlNode as _;
use raftor_domain::control::ControlView as _;
use raftor_domain::control::NodeId;
use raftor_sim::formation::Formation;
use raftor_sim::formation::Members;
use raftor_sim::formation::static_discovery;
use raftor_sim::grains::add;

const SEEDS: [u64; 2] = [7, 2026];
const HOSTS: [&str; 4] = ["node-1", "node-2", "node-3", "node-4"];

/// Shards per owner and shards in flight, as the leader sees them.
fn census(members: &Members) -> Option<(BTreeMap<NodeId, usize>, usize)> {
    let leader = members
        .nodes
        .values()
        .find(|node| node.leader_view().is_some())?;
    let state = leader.current();
    let mut owned = BTreeMap::<NodeId, usize>::new();
    for shard in state.shards() {
        let count = owned.entry(shard.owner).or_default();
        *count = count.saturating_add(1);
    }
    let moving = state
        .shards()
        .filter(|shard| shard.moving_to.is_some())
        .count();
    Some((owned, moving))
}

/// Whether `owned` spans `nodes` owners whose counts differ by at most one.
fn balanced(owned: &BTreeMap<NodeId, usize>, nodes: usize) -> bool {
    let (min, max) = (owned.values().min(), owned.values().max());
    owned.len() == nodes
        && min
            .zip(max)
            .is_some_and(|(min, max)| max.abs_diff(*min) <= 1)
}

/// Run `formation` until the leader's shards are balanced over `nodes` owners, recording
/// the most Handoffs seen in flight at once in `peak`; whether it got there in `limit`.
fn settle(formation: &mut Formation, nodes: usize, limit: Duration, peak: &mut usize) -> bool {
    formation.run_until(limit, |members| {
        let Some((owned, moving)) = census(members) else {
            return false;
        };
        *peak = (*peak).max(moving);
        moving == 0 && balanced(&owned, nodes)
    })
}

/// Three hosts spread the founder's 256 shards evenly; a fourth that joins later gets its
/// share; at no step are two Handoffs in flight; and a counter still answers afterwards.
#[test]
fn shards_spread_to_every_node_one_handoff_at_a_time() {
    for seed in SEEDS {
        let mut formation = Formation::with_grains(seed)
            .balancing(Duration::from_millis(500), Duration::from_millis(250));
        for host in &HOSTS[..3] {
            formation.add(host, *host == "node-1", static_discovery(&HOSTS[..3]));
        }
        let mut peak = 0;

        let three = settle(&mut formation, 3, Duration::from_secs(600), &mut peak);
        assert!(three, "seed {seed}: three nodes did not balance");

        formation.add("node-4", false, static_discovery(&HOSTS));
        let four = settle(&mut formation, 4, Duration::from_secs(600), &mut peak);
        assert!(
            four,
            "seed {seed}: the fourth node did not get its share (AC-6)"
        );
        assert_eq!(peak, 1, "seed {seed}: Handoffs in flight at once (AC-7)");

        let caller = formation.shared.lock().unwrap().grain_nodes["node-4"].clone();
        let call = formation.run_client("call", Duration::from_secs(10), add(&caller, 7, 5));
        assert_eq!(call, Some(Ok(5)), "seed {seed}");
    }
}
