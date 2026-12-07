//! Node Leases (E4.4): a node cut off from the leader stops holding its Lease once the
//! Lease period has passed, and holds it again after the partition heals (AC-5).

use std::time::Duration;

use openraft::async_runtime::WatchReceiver as _;

use raftor_domain::control::Command;
use raftor_domain::control::NodeId;
use raftor_sim::formation::Formation;
use raftor_sim::formation::LEASE;
use raftor_sim::formation::Members;
use raftor_sim::formation::static_discovery;

const SEEDS: [u64; 2] = [5, 2026];
const HOSTS: [&str; 3] = ["node-1", "node-2", "node-3"];

/// Whether `host` holds its lease, as last reported.
fn holds(members: &Members, host: &str) -> bool {
    members.leases.get(host).copied().unwrap_or(false)
}

/// How many voters the leader's membership has; 0 without a leader.
fn voters(members: &Members) -> usize {
    members
        .nodes
        .values()
        .find_map(|node| {
            let metrics = node.raft().metrics().borrow_watched().clone();
            (metrics.current_leader == Some(metrics.id)).then(|| {
                let membership = metrics.membership_config.membership();
                // A joint configuration lists the voters of both; wait until it settles.
                if membership.get_joint_config().len() == 1 {
                    membership.voter_ids().count()
                } else {
                    0
                }
            })
        })
        .unwrap_or(0)
}

/// The host that leads.
fn leader(members: &Members) -> Option<String> {
    members.nodes.iter().find_map(|(host, node)| {
        let metrics = node.raft().metrics().borrow_watched().clone();
        (metrics.current_leader == Some(metrics.id)).then(|| host.clone())
    })
}

/// Three hosts that maintain their voters, formed until every one joined, votes and holds
/// its lease. With a single voter, a cut-off leader would keep its lease: it alone forms the
/// quorum.
fn formed(seed: u64) -> Formation {
    let mut formation = Formation::maintained(seed);
    for host in HOSTS {
        formation.add(host, host == "node-1", static_discovery(&HOSTS));
    }

    let ready = formation.run_until(Duration::from_secs(60), |members| {
        members.joined.len() == HOSTS.len()
            && voters(members) == HOSTS.len()
            && HOSTS.iter().all(|host| holds(members, host))
    });
    assert!(
        ready,
        "seed {seed}: the cluster did not form with every lease held"
    );
    formation
}

/// Cut the leader (`cut_leader`) or a follower off from both peers. The host keeps its
/// lease for less than the lease period, loses it within the period after that, and
/// regains it once the partition heals.
fn cut_off_host_loses_its_lease(cut_leader: bool) {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let leader = leader(&formation.shared.lock().unwrap())
            .unwrap_or_else(|| panic!("seed {seed}: no leader"));
        let victim = HOSTS
            .into_iter()
            .find(|host| (*host == leader) == cut_leader)
            .unwrap();
        for other in HOSTS.into_iter().filter(|host| *host != victim) {
            formation.sim.partition(victim, other);
        }

        let early = formation.run_until(LEASE.checked_div(2).unwrap_or_default(), |members| {
            !holds(members, victim)
        });
        assert!(
            !early,
            "seed {seed}: {victim} lost its lease before the lease period"
        );

        let lost = formation.run_until(LEASE, |members| !holds(members, victim));
        assert!(lost, "seed {seed}: {victim} kept its lease while cut off");

        for other in HOSTS.into_iter().filter(|host| *host != victim) {
            formation.sim.repair(victim, other);
        }
        let back = formation.run_until(Duration::from_secs(10), |members| holds(members, victim));
        assert!(back, "seed {seed}: {victim} did not regain its lease");
    }
}

/// A follower cut off from the leader loses its lease (AC-5).
#[test]
fn partitioned_follower_loses_its_lease() {
    cut_off_host_loses_its_lease(false);
}

/// A leader cut off from its quorum loses its lease too: it renews by quorum acks.
#[test]
fn partitioned_leader_loses_its_lease() {
    cut_off_host_loses_its_lease(true);
}

/// Commit a `Join` of an unused node id through the leader, so the cluster's commit index
/// moves on.
fn commit(formation: &mut Formation, seed: u64, id: u64) {
    let leader = leader(&formation.shared.lock().unwrap())
        .unwrap_or_else(|| panic!("seed {seed}: no leader"));
    let raft = formation.shared.lock().unwrap().nodes[&leader]
        .raft()
        .clone();
    let join = Command::Join { node: NodeId(id) };
    let written = formation.run_client(
        &format!("writer-{id}"),
        Duration::from_secs(5),
        async move { raft.client_write(join).await.is_ok() },
    );
    assert_eq!(written, Some(true), "seed {seed}: the join did not commit");
}

/// A follower that still hears from the leader but stops applying the log loses its lease
/// within the lease period, and regains it once it applies again. An apply that lags for
/// less than the period costs nothing (issue #158).
#[test]
fn a_node_that_stops_applying_loses_its_lease() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let leader = leader(&formation.shared.lock().unwrap())
            .unwrap_or_else(|| panic!("seed {seed}: no leader"));
        let victim = HOSTS.into_iter().find(|host| *host != leader).unwrap();
        let machine = formation.shared.lock().unwrap().nodes[victim]
            .machine()
            .clone();
        let half = LEASE.checked_div(2).unwrap_or_default();

        let stall = machine.stall_apply().expect("no other stall");
        commit(&mut formation, seed, 900);
        let early = formation.run_until(half, |members| !holds(members, victim));
        assert!(
            !early,
            "seed {seed}: {victim} lost its lease to a short lag"
        );
        drop(stall);
        let dropped = formation.run_until(LEASE, |members| !holds(members, victim));
        assert!(
            !dropped,
            "seed {seed}: {victim} lost its lease after catching up"
        );

        let stall = machine.stall_apply().expect("no other stall");
        commit(&mut formation, seed, 901);
        // The follower learns of the commit with a later heartbeat, every 100 ms.
        let limit = LEASE + Duration::from_millis(300);
        let lost = formation.run_until(limit, |members| !holds(members, victim));
        assert!(
            lost,
            "seed {seed}: {victim} kept its lease without applying"
        );

        drop(stall);
        let back = formation.run_until(Duration::from_secs(10), |members| holds(members, victim));
        assert!(back, "seed {seed}: {victim} did not regain its lease");
    }
}

/// A node that is the only voter keeps its lease: as the leader, it gets no quorum
/// acknowledgements, and needs none.
#[test]
fn a_lone_node_keeps_its_lease() {
    for seed in SEEDS {
        let mut formation = Formation::new(seed);
        formation.add("node-1", true, static_discovery(&["node-1"]));
        let ready = formation.run_until(Duration::from_secs(60), |members| {
            members.joined.len() == 1 && holds(members, "node-1")
        });
        assert!(
            ready,
            "seed {seed}: the node did not form a cluster with its lease"
        );

        let lost = formation.run_until(LEASE * 5, |members| !holds(members, "node-1"));
        assert!(!lost, "seed {seed}: the lone node lost its lease");
    }
}

/// A node told it was paused drops its lease at once, though its last contact is recent,
/// and holds it again with the leader's next heartbeat (issue #162).
#[test]
fn an_interrupted_node_waits_for_the_next_contact() {
    for seed in SEEDS {
        let mut formation = formed(seed);
        let leader = leader(&formation.shared.lock().unwrap())
            .unwrap_or_else(|| panic!("seed {seed}: no leader"));
        let victim = HOSTS.into_iter().find(|host| *host != leader).unwrap();
        let pause = formation.shared.lock().unwrap().pauses[victim].clone();

        pause.send_modify(|count| *count += 1);
        let dropped =
            formation.run_until(Duration::from_millis(50), |members| !holds(members, victim));
        assert!(dropped, "seed {seed}: the host did not see the loss");

        let back = formation.run_until(Duration::from_secs(1), |members| holds(members, victim));
        assert!(back, "seed {seed}: {victim} did not regain its lease");
    }
}
