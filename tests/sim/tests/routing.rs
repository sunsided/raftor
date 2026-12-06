//! Grain calls across nodes routed by the real control plane (E4.1): a call made on a node
//! that does not own the grain's shard runs on the Shard Owner (AC-1).

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use raftor::__private::Grain as _;
use raftor::CallError;
use raftor::GrainId;
use raftor::GrainKey;
use raftor_domain::control::ControlView as _;
use raftor_sim::formation::Formation;
use raftor_sim::formation::Members;
use raftor_sim::formation::static_discovery;
use raftor_sim::grains::Counter;
use raftor_sim::grains::CounterRef;

const SEEDS: [u64; 2] = [7, 2026];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// The grain the test calls.
fn grain() -> GrainId {
    GrainId::new(Counter::TYPE_ID, GrainKey::from_u64(7))
}

/// The host that owns [`grain`]'s shard, as `host`'s control node sees it.
fn owner(members: &Members, host: &str) -> Option<String> {
    let owner = members.nodes.get(host)?.current().shard_of(&grain())?.owner;
    members
        .ids
        .iter()
        .find(|(_, ids)| ids.last() == Some(&owner))
        .map(|(host, _)| host.clone())
}

/// Three hosts, formed until each runs its grain node.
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

/// A call made on a node that does not own the grain runs on the owner, and only there.
#[test]
fn call_on_non_owner_reaches_the_owner() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let (caller, owner, nodes) = {
            let members = formation.shared.lock().unwrap();
            let owner = owner(&members, "node-1").expect("bootstrapped");
            let caller = HOSTS.into_iter().find(|host| *host != owner).unwrap();
            (caller, owner, members.grain_nodes.clone())
        };

        let result = Arc::new(Mutex::new(None::<Result<u64, CallError>>));
        let (slot, node) = (result.clone(), nodes[caller].clone());
        formation.sim.client("caller", async move {
            let counter: CounterRef = node.get(7);
            let added = counter.add(5).await;
            *slot.lock().unwrap() = Some(added);
            Ok(())
        });
        let done = formation.run_until(Duration::from_secs(10), |_| {
            result.lock().unwrap().is_some()
        });
        assert!(done, "seed {seed}: the call did not finish");
        assert_eq!(*result.lock().unwrap(), Some(Ok(5)), "seed {seed}");

        let counts: Vec<(&str, usize)> = HOSTS
            .iter()
            .map(|host| (*host, nodes[*host].activation_count()))
            .collect();
        let expected: Vec<(&str, usize)> = HOSTS
            .iter()
            .map(|host| (*host, usize::from(*host == owner)))
            .collect();
        assert_eq!(counts, expected, "seed {seed}: called on {caller}");
    }
}
