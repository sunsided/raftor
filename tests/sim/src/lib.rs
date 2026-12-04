//! Deterministic simulations of a Raft cluster under network and process faults.
//!
//! A [`Cluster`] runs openraft nodes as turmoil hosts that talk over simulated TCP
//! ([`network`]). Storage is openraft's in-memory store, kept outside the hosts so that it
//! survives a crash like a disk would. While the simulation steps, the cluster checks election
//! safety; scenarios then check convergence and that no acknowledged write is lost.
//!
//! Turmoil seeds tokio's scheduler only when built with `--cfg tokio_unstable`; without it, a
//! seed reproduces the fault schedule but not every task interleaving.

pub mod network;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use openraft::async_runtime::WatchReceiver;
use openraft_memstore::ClientRequest;
use openraft_memstore::MemLogStore;
use openraft_memstore::MemStateMachine;
use openraft_rt::deterministic_rng::DeterministicRng;
use openraft_rt_tokio::TokioRuntime;
use turmoil::net::TcpListener;

use crate::network::Network;
use crate::network::PORT;
use crate::network::host_name;
pub use crate::typ::*;

/// Type aliases for openraft's in-memory store configuration.
pub mod typ {
    pub use openraft_memstore::TypeConfig;

    pub type NodeId = u64;
    pub type Raft = openraft::Raft<TypeConfig, std::sync::Arc<openraft_memstore::MemStateMachine>>;
    pub type Vote = openraft::alias::VoteOf<TypeConfig>;
    pub type LogId = openraft::alias::LogIdOf<TypeConfig>;
    pub type SnapshotMeta = openraft::alias::SnapshotMetaOf<TypeConfig>;
    pub type SnapshotData = std::io::Cursor<Vec<u8>>;
    pub type Snapshot = openraft::alias::SnapshotOf<TypeConfig, SnapshotData>;
    pub type AppendEntriesRequest = openraft::raft::AppendEntriesRequest<TypeConfig>;
    pub type AppendResult = openraft::raft::AppendResult<TypeConfig>;
    pub type VoteRequest = openraft::raft::VoteRequest<TypeConfig>;
    pub type VoteResponse = openraft::raft::VoteResponse<TypeConfig>;
    pub type SnapshotResponse = openraft::raft::SnapshotResponse<TypeConfig>;
}

/// State shared between the hosts, the client and the test.
#[derive(Default)]
pub struct Shared {
    /// Storage of every node; it outlives crashes.
    stores: BTreeMap<NodeId, (Arc<MemLogStore>, Arc<MemStateMachine>)>,
    /// Raft handles of the nodes that are up.
    rafts: BTreeMap<NodeId, Arc<Raft>>,
    /// The leader seen for each term, to check election safety.
    leaders: BTreeMap<u64, NodeId>,
    /// Keys of the writes a leader acknowledged.
    pub acked: BTreeSet<String>,
}

impl Shared {
    /// The node that currently believes it is leader with the highest term, if any.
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
    pub sim: turmoil::Sim<'static>,
    pub shared: Arc<Mutex<Shared>>,
    nodes: Vec<NodeId>,
    /// Writes the client must have acknowledged before the cluster counts as converged.
    writes: usize,
}

impl Cluster {
    /// Start `size` nodes; node 1 initializes the cluster with all of them as voters.
    pub fn new(seed: u64, size: u64) -> Self {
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
        };
        for &id in &nodes {
            let store = openraft_memstore::new_mem_store();
            cluster.shared.lock().unwrap().stores.insert(id, store);
            cluster.spawn(id, seed, config.clone());
        }
        cluster
    }

    fn spawn(&mut self, id: NodeId, seed: u64, config: Arc<openraft::Config>) {
        let shared = self.shared.clone();
        let voters: BTreeSet<NodeId> = self.nodes.iter().copied().collect();
        // Called again on every restart; the storage in `shared` carries over.
        self.sim.host(host_name(id), move || {
            let (shared, config, voters) = (shared.clone(), config.clone(), voters.clone());
            DeterministicRng::<TokioRuntime>::scope(seed.wrapping_add(id), async move {
                let result: Result<(), Box<dyn std::error::Error>> = async {
                    let listener = TcpListener::bind(("0.0.0.0", PORT)).await?;
                    let (log_store, sm) = shared.lock().unwrap().stores[&id].clone();
                    let fresh = sm.get_state_machine().await.last_applied_log.is_none()
                        && openraft::storage::RaftLogStorage::get_log_state(&mut log_store.clone())
                            .await?
                            .last_log_id
                            .is_none();
                    let raft = Arc::new(Raft::new(id, config, Network, log_store, sm).await?);
                    shared.lock().unwrap().rafts.insert(id, raft.clone());
                    if id == 1 && fresh {
                        raft.initialize(voters).await?;
                    }
                    loop {
                        let (stream, _) = listener.accept().await?;
                        let raft = raft.clone();
                        tokio::spawn(async move {
                            if let Err(e) = network::serve(raft, stream).await {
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

    /// Run a client that writes `count` unique keys through whichever node leads, retrying a
    /// key until it is acknowledged. A timed-out write may still commit; that is allowed.
    pub fn client(&mut self, count: u64) {
        self.writes = count as usize;
        let shared = self.shared.clone();
        self.sim.client("client", async move {
            for serial in 0..count {
                let req = ClientRequest {
                    client: format!("k{serial}"),
                    serial,
                    status: format!("v{serial}"),
                };
                loop {
                    let leader = shared.lock().unwrap().leader();
                    if let Some((_, raft)) = leader
                        && let Ok(Ok(_)) = tokio::time::timeout(
                            Duration::from_secs(1),
                            raft.client_write(req.clone()),
                        )
                        .await
                    {
                        shared.lock().unwrap().acked.insert(req.client.clone());
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            Ok(())
        });
    }

    /// Step the simulation until `done` holds or `limit` of simulated time passes, checking
    /// election safety after every step. Returns whether `done` held.
    pub fn run_until(&mut self, limit: Duration, mut done: impl FnMut(&Shared) -> bool) -> bool {
        let end = self.sim.elapsed() + limit;
        while self.sim.elapsed() < end {
            self.sim.step().expect("simulation step");
            let mut shared = self.shared.lock().unwrap();
            check_election_safety(&mut shared);
            if done(&shared) {
                return true;
            }
        }
        false
    }

    /// Run for `duration` of simulated time.
    pub fn run_for(&mut self, duration: Duration) {
        self.run_until(duration, |_| false);
    }

    /// Crash a node; it stays down until [`Cluster::restart`]. Its storage survives.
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
    pub fn assert_converged(&mut self, limit: Duration) {
        let (all, writes) = (self.nodes.len(), self.writes);
        let converged = self.run_until(limit, |s| {
            let applied: BTreeSet<_> = s
                .rafts
                .values()
                .map(|raft| raft.metrics().borrow_watched().last_applied)
                .collect();
            s.acked.len() == writes
                && s.rafts.len() == all
                && applied.len() == 1
                && s.leader().is_some()
        });
        assert!(converged, "cluster did not converge within {limit:?}");

        let shared = self.shared.lock().unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let states: Vec<_> = shared
            .stores
            .values()
            .map(|(_, sm)| runtime.block_on(sm.get_state_machine()).client_status)
            .collect();
        for state in &states[1..] {
            assert_eq!(&states[0], state, "state machines diverged");
        }
        for key in &shared.acked {
            assert!(
                states[0].contains_key(key),
                "acknowledged write {key} was lost"
            );
        }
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
