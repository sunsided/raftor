//! Split by admin command against the real control plane (E5.4): a shard split in place
//! keeps its owner, both halves carry the new Epoch, and calls to grains in either half
//! succeed while their activations keep running (AC-5).

use std::time::Duration;

use raftor::__private::Grain as _;
use raftor::GrainId;
use raftor::GrainKey;
use raftor_domain::control::ControlNode as _;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView as _;
use raftor_sim::formation::Formation;
use raftor_sim::formation::static_discovery;
use raftor_sim::grains::Counter;
use raftor_sim::grains::add;

const SEEDS: [u64; 2] = [7, 2026];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// Counter `key`.
fn counter(key: u64) -> GrainId {
    GrainId::new(Counter::TYPE_ID, GrainKey::from_u64(key))
}

/// Three hosts with grain nodes, formed until each runs one; node-1 founded the cluster,
/// so it leads and owns every shard.
fn formed(seed: u64) -> Formation {
    let mut formation = Formation::with_grains(seed);
    for host in HOSTS {
        formation.add(host, host == "node-1", static_discovery(&HOSTS));
    }

    let ready = formation.run_until(Duration::from_secs(60), |members| {
        members.grain_nodes.len() == HOSTS.len()
    });
    assert!(ready, "seed {seed}: not every host started its grain node");
    formation
}

/// Two counter keys in the shard starting at `first`, one in each half it splits into.
fn one_per_half(state: &ControlState, first: u64) -> (u64, u64) {
    let shard = state.shard(first).unwrap();
    // The halves meet where `Shard::split` cuts: at the midpoint, inclusive below.
    let middle = shard.first.midpoint(shard.last);
    let hash = |key: &u64| counter(*key).shard_hash();
    let in_shard = |key: &u64| shard.contains(hash(key));
    let lower = (0..100_000)
        .filter(in_shard)
        .find(|key| hash(key) <= middle);
    let upper = (0..100_000).filter(in_shard).find(|key| hash(key) > middle);
    (
        lower.expect("a key in the lower half"),
        upper.expect("a key in the upper half"),
    )
}

/// The leader splits the shard of two counters, one per half; calls made through a node
/// that does not own them succeed before and after, with every earlier write, and the
/// owner keeps both activations and gets both halves under one new Epoch.
#[test]
fn split_keeps_grains_running_under_a_new_epoch() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let (leader, nodes) = {
            let members = formation.shared.lock().unwrap();
            (members.nodes["node-1"].clone(), members.grain_nodes.clone())
        };
        let before = leader.current();
        let shard = before.shard_of(&counter(0)).unwrap().clone();
        let (low, high) = one_per_half(&before, shard.first);
        let caller = &nodes["node-3"];

        for key in [low, high] {
            let first = formation.run_client(
                &format!("first-{key}"),
                Duration::from_secs(10),
                add(caller, key, 5),
            );
            assert_eq!(first, Some(Ok(5)), "seed {seed}: counter {key}");
        }
        assert_eq!(nodes["node-1"].activation_count(), 2, "seed {seed}");

        let split = {
            let leader = leader.clone();
            async move { leader.split(shard.first).await.map_err(|e| e.to_string()) }
        };
        let done = formation.run_client("split", Duration::from_secs(10), split);
        assert_eq!(done, Some(Ok(())), "seed {seed}");

        for key in [low, high] {
            let second = formation.run_client(
                &format!("second-{key}"),
                Duration::from_secs(10),
                add(caller, key, 5),
            );
            assert_eq!(second, Some(Ok(10)), "seed {seed}: counter {key}");
        }
        assert_eq!(
            nodes["node-1"].activation_count(),
            2,
            "seed {seed}: activations kept"
        );

        let after = leader.current();
        let halves = [low, high].map(|key| after.shard_of(&counter(key)).unwrap().clone());
        assert_ne!(halves[0].first, halves[1].first, "seed {seed}: not split");
        for half in &halves {
            assert_eq!(half.owner, shard.owner, "seed {seed}");
            assert!(half.epoch > shard.epoch, "seed {seed}: no new Epoch");
        }
        assert_eq!(halves[0].epoch, halves[1].epoch, "seed {seed}");
    }
}
