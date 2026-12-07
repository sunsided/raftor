//! Deterministic simulations of a Raft cluster under network and process faults.
//!
//! A [`Cluster`] runs openraft nodes as turmoil hosts that talk over simulated TCP
//! ([`network`]). Each node keeps its Raft log in `raftor-raft-store` (fjall) in its own
//! directory, reopened from disk when the node restarts after a crash. Writes complete inline
//! ([`FjallLogStore::inline_io`]). The state machine is the control plane's own
//! ([`ControlStateMachine`]), rebuilt on every start from its last snapshot, saved in the same
//! database, and the log after it; nodes snapshot every 20 entries and purge the log behind
//! the snapshot, so a restart depends on it. A client bootstraps the cluster and then has nodes join, so the simulation replicates
//! real control-plane commands. While the
//! simulation steps, the cluster checks election safety; scenarios then check convergence and
//! that no acknowledged write is lost.
//!
//! A seed reproduces a run, every task interleaving included ([`Cluster::history`] is
//! identical across runs of one seed). Three things make it so: openraft's randomness comes
//! from the seed through `DeterministicRng` in [`TypeConfig`], no storage completion arrives
//! from another thread, and the workspace builds with `--cfg tokio_unstable`
//! (`.cargo/config.toml`), under which turmoil also seeds tokio's own randomness.

#![forbid(unsafe_code)]

pub mod formation;
pub mod grains;
pub mod network;
pub mod replicas;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use openraft::async_runtime::WatchReceiver;
use openraft_rt::deterministic_rng::DeterministicRng;
use openraft_rt_tokio::TokioRuntime;
use raftor_control::ControlStateMachine;
use raftor_domain::Uuid;
use raftor_domain::control::Command;
use raftor_domain::control::ControlView;
use raftor_domain::control::Rejection;
use raftor_domain::control::Settings;
use raftor_raft_store::FjallLogStore;
use tempfile::TempDir;
use turmoil::net::TcpListener;

use crate::network::Network;
use crate::network::PORT;
use crate::network::host_name;
pub use crate::typ::*;

/// The simulation's Raft type configuration and aliases.
pub mod typ {
    use openraft_rt::deterministic_rng::DeterministicRng;
    use openraft_rt_tokio::TokioRuntime;
    use raftor_domain::control::Command;
    use raftor_domain::control::Rejection;

    openraft::declare_raft_types!(
        /// Control-plane commands and their outcomes on a runtime whose randomness (election
        /// timeouts) comes from the seed given to `DeterministicRng::scope`, and is passed on
        /// to every task openraft spawns.
        pub TypeConfig:
            D = Command,
            R = Result<(), Rejection>,
            Node = openraft::BasicNode,
            // Standard Raft: at most one leader per term, the invariant the harness checks.
            // openraft's default, `leader_id_adv`, allows several leaders per term.
            LeaderId = openraft::impls::leader_id_std::LeaderId<Self::Term, Self::NodeId>,
            AsyncRuntime = DeterministicRng<TokioRuntime>,
    );

    /// A node's id; node `n` is turmoil host `node-n`.
    pub type NodeId = u64;
    /// A Raft node of the simulation.
    pub type Raft = openraft::Raft<TypeConfig, raftor_control::ControlStateMachine<TypeConfig>>;
    /// A vote.
    pub type Vote = openraft::alias::VoteOf<TypeConfig>;
    /// A log id.
    pub type LogId = openraft::alias::LogIdOf<TypeConfig>;
    /// A snapshot's metadata.
    pub type SnapshotMeta = openraft::alias::SnapshotMetaOf<TypeConfig>;
    /// A snapshot's bytes.
    pub type SnapshotData = std::io::Cursor<Vec<u8>>;
    /// A snapshot.
    pub type Snapshot = openraft::alias::SnapshotOf<TypeConfig, SnapshotData>;
    /// The append-entries RPC request.
    pub type AppendEntriesRequest = openraft::raft::AppendEntriesRequest<TypeConfig>;
    /// The append-entries RPC result.
    pub type AppendResult = openraft::raft::AppendResult<TypeConfig>;
    /// The vote RPC request.
    pub type VoteRequest = openraft::raft::VoteRequest<TypeConfig>;
    /// The vote RPC response.
    pub type VoteResponse = openraft::raft::VoteResponse<TypeConfig>;
    /// The install-snapshot RPC response.
    pub type SnapshotResponse = openraft::raft::SnapshotResponse<TypeConfig>;
}

/// State shared between the hosts, the client and the test.
#[derive(Default)]
pub struct Shared {
    /// State machine of every node; it outlives crashes.
    state_machines: BTreeMap<NodeId, ControlStateMachine<TypeConfig>>,
    /// Raft handles of the nodes that are up.
    rafts: BTreeMap<NodeId, Arc<Raft>>,
    /// The leader seen for each term, to check election safety.
    leaders: BTreeMap<u64, NodeId>,
    /// Whether a leader acknowledged the bootstrap command.
    pub bootstrapped: bool,
    /// The ids of the joins a leader acknowledged.
    pub acked: BTreeSet<u64>,
}

impl Shared {
    /// The node that currently believes it is leader with the highest term, if any.
    #[must_use]
    pub fn leader(&self) -> Option<(NodeId, Arc<Raft>)> {
        self.rafts
            .iter()
            .filter_map(|(&id, raft)| {
                let m = raft.metrics().borrow_watched().clone();
                m.state
                    .is_leader()
                    .then_some((m.current_term, id, raft.clone()))
            })
            .max_by_key(|(term, ..)| *term)
            .map(|(_, id, raft)| (id, raft))
    }
}

/// A simulated cluster.
pub struct Cluster {
    /// The turmoil simulation that runs the nodes and the client.
    pub sim: turmoil::Sim<'static>,
    /// State shared with the hosts and the client.
    pub shared: Arc<Mutex<Shared>>,
    /// The ids of all nodes, `1..=size`.
    nodes: Vec<NodeId>,
    /// Writes the client must have acknowledged before the cluster counts as converged.
    writes: usize,
    /// Holds every node's log directory; removed when the cluster is dropped.
    disks: TempDir,
    /// Every change of a node's role, term or applied index, with the simulated time.
    pub history: Vec<String>,
}

impl Cluster {
    /// Start `size` nodes; node 1 initializes the cluster with all of them as voters.
    ///
    /// # Panics
    ///
    /// Panics if no temporary directory can be created, or if `size` is even or above 255:
    /// every node is a voter, and the bootstrap records that count, which must be odd.
    #[must_use]
    pub fn new(seed: u64, size: u64) -> Self {
        assert!(
            u8::try_from(size).is_ok_and(|n| !n.is_multiple_of(2)),
            "a cluster of {size} nodes has no odd voter count; use an odd size up to 255"
        );
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_secs(600))
            .min_message_latency(Duration::from_millis(1))
            .max_message_latency(Duration::from_millis(10))
            .rng_seed(seed)
            .build();
        let config = Arc::new(
            openraft::Config {
                heartbeat_interval: 100,
                election_timeout_min: 300,
                election_timeout_max: 600,
                // Snapshot often and keep no log behind it, so a restart needs the snapshot.
                snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(20),
                max_in_snapshot_log_to_keep: 0,
                ..Default::default()
            }
            .validate()
            .expect("valid raft config"),
        );
        let nodes: Vec<NodeId> = (1..=size).collect();
        let mut cluster = Self {
            sim,
            shared: Arc::default(),
            nodes: nodes.clone(),
            writes: 0,
            disks: TempDir::new().expect("temporary directory"),
            history: Vec::new(),
        };
        for &id in &nodes {
            let sm = ControlStateMachine::default();
            cluster.shared.lock().unwrap().state_machines.insert(id, sm);
            cluster.spawn(id, seed, config.clone());
        }
        cluster
    }

    /// Register node `id` as a turmoil host that opens its log from disk on every start.
    fn spawn(&mut self, id: NodeId, seed: u64, config: Arc<openraft::Config>) {
        let shared = self.shared.clone();
        let voters: BTreeMap<NodeId, openraft::BasicNode> = self
            .nodes
            .iter()
            .map(|&id| {
                (
                    id,
                    openraft::BasicNode::new(format!("{}:{PORT}", host_name(id))),
                )
            })
            .collect();
        let disk = self.disks.path().join(host_name(id));
        // Called again on every restart: the log and the last snapshot are reopened from disk.
        self.sim.host(host_name(id), move || {
            let (shared, config, voters) = (shared.clone(), config.clone(), voters.clone());
            let disk = disk.clone();
            DeterministicRng::<TokioRuntime>::scope(seed.wrapping_add(id), async move {
                let result: Result<(), Box<dyn std::error::Error>> = async {
                    let listener = TcpListener::bind(("0.0.0.0", PORT)).await?;
                    // The last start's state machine holds the database open: release it.
                    shared.lock().unwrap().state_machines.remove(&id);
                    let log_store = FjallLogStore::<TypeConfig>::open(&disk)?.inline_io();
                    // Rebuilt on every start from the saved snapshot and the log, as after a
                    // real restart.
                    let sm = ControlStateMachine::with_store(log_store.snapshots()?)?;
                    shared.lock().unwrap().state_machines.insert(id, sm.clone());
                    let fresh = sm.last_applied().is_none()
                        && openraft::storage::RaftLogStorage::get_log_state(&mut log_store.clone())
                            .await?
                            .last_log_id
                            .is_none();
                    let raft = Raft::new(id, config, Network, log_store, sm.clone()).await?;
                    let node = Arc::new(network::ControlNode::new(
                        raftor_domain::control::NodeId(id),
                        raft.clone(),
                        sm,
                    ));
                    let raft = Arc::new(raft);
                    shared.lock().unwrap().rafts.insert(id, raft.clone());
                    if id == 1 && fresh {
                        raft.initialize(voters).await?;
                    }
                    loop {
                        let (stream, _) = listener.accept().await?;
                        let node = node.clone();
                        tokio::spawn(async move {
                            if let Err(e) = network::serve(node, stream).await {
                                tracing::debug!("rpc connection closed: {e}");
                            }
                        });
                    }
                }
                .await;
                result
            })
        });
    }

    /// Run a client that bootstraps the cluster and then has `count` nodes join, through
    /// whichever node leads, retrying each command until it is acknowledged. A timed-out
    /// command may still commit; its retry is then rejected, which also counts as committed.
    ///
    /// # Panics
    ///
    /// Panics if `count` does not fit in `usize`.
    pub fn client(&mut self, count: u64) {
        self.writes = usize::try_from(count).expect("write count fits in usize");
        let shared = self.shared.clone();
        // Every node is a voter, and `Cluster::new` admits only odd sizes up to 255.
        let voters = u8::try_from(self.nodes.len()).expect("checked by Cluster::new");
        self.sim.client("client", async move {
            let bootstrap = Command::Bootstrap {
                cluster_id: Uuid::from_u128(1),
                node: raftor_domain::control::NodeId(1),
                settings: Settings { voters },
            };
            commit(&shared, bootstrap, &Rejection::AlreadyBootstrapped).await;
            shared.lock().unwrap().bootstrapped = true;

            for node in JOIN_BASE..JOIN_BASE.saturating_add(count) {
                let member = raftor_domain::control::NodeId(node);
                let join = Command::Join { node: member };
                commit(&shared, join, &Rejection::AlreadyMember(member)).await;
                shared.lock().unwrap().acked.insert(node);
            }
            Ok(())
        });
    }

    /// Step the simulation until `done` holds or `limit` of simulated time passes, checking
    /// election safety after every step. Returns whether `done` held.
    ///
    /// # Panics
    ///
    /// Panics if a simulated host fails, or if two nodes lead in one term.
    pub fn run_until(&mut self, limit: Duration, mut done: impl FnMut(&Shared) -> bool) -> bool {
        let end = self.sim.elapsed().saturating_add(limit);
        while self.sim.elapsed() < end {
            self.sim.step().expect("simulation step");
            let mut shared = self.shared.lock().unwrap();
            check_election_safety(&mut shared);
            record_history(&mut self.history, self.sim.elapsed(), &shared);
            if done(&shared) {
                return true;
            }
        }
        false
    }

    /// Run for `duration` of simulated time.
    ///
    /// # Panics
    ///
    /// Panics like [`Cluster::run_until`].
    pub fn run_for(&mut self, duration: Duration) {
        self.run_until(duration, |_| false);
    }

    /// Crash a node; it stays down until [`Cluster::restart`]. Its storage survives.
    ///
    /// # Panics
    ///
    /// Panics if a host panicked while it held the shared state.
    pub fn crash(&mut self, id: NodeId) {
        self.sim.crash(host_name(id));
        self.shared.lock().unwrap().rafts.remove(&id);
    }

    /// Restart a crashed node from its storage.
    pub fn restart(&mut self, id: NodeId) {
        self.sim.bounce(host_name(id));
    }

    /// Cut every link between `id` and the other nodes.
    pub fn isolate(&mut self, id: NodeId) {
        for &other in self.nodes.iter().filter(|&&n| n != id) {
            self.sim.partition(host_name(id), host_name(other));
        }
    }

    /// Restore every link between nodes and clear per-link loss.
    pub fn heal(&mut self) {
        for &a in &self.nodes {
            for &b in self.nodes.iter().filter(|&&b| b > a) {
                self.sim.repair(host_name(a), host_name(b));
                self.sim.set_link_fail_rate(host_name(a), host_name(b), 0.0);
            }
        }
    }

    /// Drop messages on every link between nodes with probability `rate`.
    pub fn set_loss(&mut self, rate: f64) {
        for &a in &self.nodes {
            for &b in self.nodes.iter().filter(|&&b| b > a) {
                self.sim
                    .set_link_fail_rate(host_name(a), host_name(b), rate);
            }
        }
    }

    /// Wait for the client to finish and for every node to be up and to have applied the same
    /// log, then check that their state machines are equal and hold every acknowledged write.
    ///
    /// # Panics
    ///
    /// Panics if the cluster does not converge within `limit`, if the state machines differ,
    /// or if an acknowledged write is missing.
    pub fn assert_converged(&mut self, limit: Duration) {
        let (all, writes) = (self.nodes.len(), self.writes);
        let converged = self.run_until(limit, |s| {
            let applied: BTreeSet<_> = s
                .rafts
                .values()
                .map(|raft| raft.metrics().borrow_watched().last_applied)
                .collect();
            s.bootstrapped
                && s.acked.len() == writes
                && s.rafts.len() == all
                && applied.len() == 1
                && s.leader().is_some()
        });
        assert!(converged, "cluster did not converge within {limit:?}");

        let shared = self.shared.lock().unwrap();
        let states: Vec<_> = shared
            .state_machines
            .values()
            .map(ControlView::current)
            .collect();
        for state in &states[1..] {
            assert_eq!(&states[0], state, "state machines diverged");
        }
        assert!(states[0].cluster_id().is_some(), "bootstrap was lost");
        for &node in &shared.acked {
            let member = raftor_domain::control::NodeId(node);
            assert!(
                states[0].status(member).is_some(),
                "acknowledged join of node {node} was lost"
            );
        }
    }
}

/// The first control-plane node id the client's joins use; far above the Raft node ids, so
/// the joined members are visibly fake.
const JOIN_BASE: u64 = 100;

/// Propose `command` through whichever node leads until one acknowledges that it committed.
///
/// A retry of a command whose first attempt timed out but committed is rejected with
/// `retried`, which counts as committed too.
///
/// # Panics
///
/// Panics if the command is rejected for any other reason.
async fn commit(shared: &Mutex<Shared>, command: Command, retried: &Rejection) {
    loop {
        let leader = shared.lock().unwrap().leader();
        if let Some((_, raft)) = leader
            && let Ok(Ok(response)) =
                tokio::time::timeout(Duration::from_secs(1), raft.client_write(command.clone()))
                    .await
        {
            match response.data {
                Ok(()) => return,
                Err(rejection) if rejection == *retried => return,
                Err(rejection) => panic!("{command} rejected: {rejection}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Append the nodes' roles, terms and applied indexes to `history` if they changed.
fn record_history(history: &mut Vec<String>, elapsed: Duration, shared: &Shared) {
    let nodes: Vec<String> = shared
        .rafts
        .iter()
        .map(|(id, raft)| {
            let m = raft.metrics().borrow_watched().clone();
            format!("{id}:{:?}@{}/{:?}", m.state, m.current_term, m.last_applied)
        })
        .collect();
    let line = nodes.join(" ");
    let unchanged = history
        .last()
        .and_then(|last| last.split_once(' '))
        .is_some_and(|(_, last)| last == line);
    if !unchanged {
        history.push(format!("{}ms {line}", elapsed.as_millis()));
    }
}

/// At most one leader per term.
fn check_election_safety(shared: &mut Shared) {
    let leaders: Vec<_> = shared
        .rafts
        .iter()
        .filter_map(|(&id, raft)| {
            let m = raft.metrics().borrow_watched().clone();
            m.state.is_leader().then_some((m.current_term, id))
        })
        .collect();
    for (term, id) in leaders {
        let seen = *shared.leaders.entry(term).or_insert(id);
        assert_eq!(seen, id, "two leaders in term {term}: {seen} and {id}");
    }
}
