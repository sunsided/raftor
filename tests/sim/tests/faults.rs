//! Fault scenarios for a three-node cluster, each run under several seeds.

use std::time::Duration;

use openraft::async_runtime::WatchReceiver;
use raftor_sim::Cluster;

const SEEDS: [u64; 4] = [1, 7, 42, 2026];

/// Wait for a leader and return its id.
fn await_leader(cluster: &mut Cluster) -> u64 {
    assert!(
        cluster.run_until(Duration::from_secs(30), |s| s.leader().is_some()),
        "no leader elected"
    );
    cluster.shared.lock().unwrap().leader().unwrap().0
}

/// The leader is cut off from both followers mid-workload. The majority elects a new leader in
/// a higher term, the isolated leader cannot commit, and after healing every node agrees.
#[test]
fn isolated_leader_is_replaced() {
    for seed in SEEDS {
        let mut cluster = Cluster::new(seed, 3);
        let old = await_leader(&mut cluster);
        let old_term = cluster
            .shared
            .lock()
            .unwrap()
            .leader()
            .unwrap()
            .1
            .metrics()
            .borrow_watched()
            .current_term;
        cluster.client(40);
        cluster.run_for(Duration::from_secs(1));

        cluster.isolate(old);
        let replaced = cluster.run_until(Duration::from_secs(30), |s| {
            s.leader().is_some_and(|(id, raft)| {
                id != old && raft.metrics().borrow_watched().current_term > old_term
            })
        });
        assert!(replaced, "seed {seed}: majority did not elect a new leader");
        cluster.run_for(Duration::from_secs(5));

        cluster.heal();
        cluster.assert_converged(Duration::from_secs(60));
    }
}

/// Followers and then the leader crash and restart from their storage while writes continue.
#[test]
fn crashed_nodes_recover_from_storage() {
    for seed in SEEDS {
        let mut cluster = Cluster::new(seed, 3);
        let leader = await_leader(&mut cluster);
        cluster.client(40);
        cluster.run_for(Duration::from_secs(1));

        let follower = if leader == 1 { 2 } else { 1 };
        cluster.crash(follower);
        cluster.run_for(Duration::from_secs(3));
        cluster.restart(follower);
        cluster.run_for(Duration::from_secs(3));

        let leader = await_leader(&mut cluster);
        cluster.crash(leader);
        cluster.run_for(Duration::from_secs(5));
        cluster.restart(leader);

        cluster.assert_converged(Duration::from_secs(60));
    }
}

/// Every link between nodes loses 20 % of its messages; writes still commit, and after the
/// loss stops every node agrees.
#[test]
fn lossy_links_do_not_lose_writes() {
    for seed in SEEDS {
        let mut cluster = Cluster::new(seed, 3);
        await_leader(&mut cluster);
        cluster.set_loss(0.2);
        cluster.client(40);
        cluster.run_for(Duration::from_secs(20));

        cluster.heal();
        cluster.assert_converged(Duration::from_secs(60));
    }
}

/// The crash scenario, run on `seed`, returning the cluster's history.
fn crash_history(seed: u64) -> Vec<String> {
    let mut cluster = Cluster::new(seed, 3);
    let leader = await_leader(&mut cluster);
    cluster.client(20);
    cluster.run_for(Duration::from_secs(1));
    cluster.crash(leader);
    cluster.run_for(Duration::from_secs(3));
    cluster.restart(leader);
    cluster.assert_converged(Duration::from_secs(60));

    cluster.history
}

/// A seed reproduces a run exactly: every role, term and applied-index change happens at the
/// same simulated time. This rests on openraft drawing election timeouts from the seed
/// (`DeterministicRng`), the log store completing writes inline, and, under
/// `--cfg tokio_unstable`, turmoil seeding tokio's own randomness such as `select!` order.
#[test]
fn seed_reproduces_run() {
    for seed in [3, 2026] {
        let first = crash_history(seed);

        assert!(first.len() > 3, "history too short to compare: {first:?}");
        assert_eq!(first, crash_history(seed), "seed {seed} did not reproduce");
    }
}
