//! Voter maintenance and dead-node detection (E3.5): the leader promotes learners to the
//! configured voter count, declares a silent node dead, and replaces a dead voter.

use std::sync::Arc;
use std::time::Duration;

use raftor_domain::control::ControlNode as _;
use raftor_domain::control::ControlView as _;
use raftor_domain::control::LeaderView;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use raftor_sim::formation::Formation;
use raftor_sim::formation::Members;
use raftor_sim::formation::static_discovery;
use raftor_sim::network::ControlNode;

const SEEDS: [u64; 2] = [3, 2026];
const HOSTS: [&str; 4] = ["node-1", "node-2", "node-3", "node-4"];

/// The host that leads, with what it sees.
fn leader(members: &Members) -> Option<(&str, &Arc<ControlNode>, LeaderView)> {
    members
        .nodes
        .iter()
        .find_map(|(host, node)| Some((host.as_str(), node, node.leader_view()?)))
}

/// Every host joined and three of them vote.
fn three_voters(members: &Members) -> bool {
    members.joined.len() == HOSTS.len()
        && leader(members).is_some_and(|(_, _, view)| view.voters.len() == 3)
}

/// Four maintained hosts, formed until three of them vote.
fn formed(seed: u64) -> Formation {
    let mut formation = Formation::maintained(seed);
    for host in HOSTS {
        formation.add(host, host == "node-1", static_discovery(&HOSTS));
    }
    assert!(
        formation.run_until(Duration::from_secs(60), three_voters),
        "seed {seed}: learners were not promoted to three voters"
    );
    formation
}

/// The node id of `host`, from its first start.
fn id(members: &Members, host: &str) -> NodeId {
    *members
        .ids
        .get(host)
        .and_then(|ids| ids.first())
        .unwrap_or_else(|| panic!("{host} never started"))
}

/// Whether the leader's committed state lists `node` as dead.
fn declared_dead(members: &Members, node: NodeId) -> bool {
    leader(members)
        .is_some_and(|(_, leader, _)| leader.current().status(node) == Some(Status::Dead))
}

/// A crashed voter is declared dead and a learner takes its vote (AC-9, AC-10).
#[test]
fn dead_voter_is_replaced() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let (victim, node) = {
            let shared = formation.shared.lock().unwrap();
            let (host, _, view) =
                leader(&shared).unwrap_or_else(|| panic!("seed {seed}: no leader"));
            let victim = HOSTS
                .into_iter()
                .find(|h| *h != host && view.voters.contains(&id(&shared, h)))
                .unwrap();
            (victim, id(&shared, victim))
        };

        formation.crash(victim);

        let restored = formation.run_until(Duration::from_secs(60), |members| {
            declared_dead(members, node)
                && leader(members).is_some_and(|(_, _, view)| {
                    view.voters.len() == 3 && !view.voters.contains(&node)
                })
        });
        assert!(
            restored,
            "seed {seed}: {victim} was not replaced as a voter"
        );
    }
}

/// A crashed learner is declared dead; the voters stay (AC-10).
#[test]
fn silent_learner_is_declared_dead() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let (victim, node, voters) = {
            let shared = formation.shared.lock().unwrap();
            let (_, _, view) = leader(&shared).unwrap_or_else(|| panic!("seed {seed}: no leader"));
            let victim = HOSTS
                .into_iter()
                .find(|h| view.learners.contains(&id(&shared, h)))
                .unwrap();
            (victim, id(&shared, victim), view.voters)
        };

        formation.crash(victim);

        let dead = formation.run_until(Duration::from_secs(60), |m| declared_dead(m, node));
        assert!(dead, "seed {seed}: {victim} was not declared dead");
        let shared = formation.shared.lock().unwrap();
        assert_eq!(
            leader(&shared)
                .unwrap_or_else(|| panic!("seed {seed}: no leader"))
                .2
                .voters,
            voters,
            "seed {seed}"
        );
    }
}
