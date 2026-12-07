//! Clusters that form themselves (ADR 0010): one designated node founds the cluster, the
//! others find it through Discovery and join as learners.
//!
//! Each host keeps its node id ([`identity`]) and its Raft log in its own directory, so a
//! restarted host comes back as the same node. Its state machine is rebuilt from the log.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use openraft_rt::deterministic_rng::DeterministicRng;
use openraft_rt_tokio::TokioRuntime;
use raftor::MemoryNetwork;
use raftor::MemoryStorage;
use raftor_control::ControlStateMachine;
use raftor_control::RaftLease;
use raftor_domain::control::ControlView;
use raftor_domain::control::NodeId;
use raftor_domain::control::Settings;
use raftor_domain::control::ShardLoads;
use raftor_domain::lease::Lease as _;
use raftor_membership::Discovery;
use raftor_membership::DnsDiscovery;
use raftor_membership::Startup;
use raftor_membership::StaticDiscovery;
use raftor_membership::identity;
use raftor_membership::join_or_bootstrap;
use raftor_membership::maintain;
use raftor_raft_store::FjallLogStore;
use raftor_rt::SimRuntime;
use tempfile::TempDir;
use turmoil::net::TcpListener;

use crate::Raft;
use crate::TypeConfig;
use crate::grains::Counter;
use crate::network;
use crate::network::ControlNode;
use crate::network::Network;
use crate::network::PORT;
use crate::network::TcpPeers;

/// What the hosts report to the test.
#[derive(Default)]
pub struct Members {
    /// The control-plane node of every host that is up, by host name.
    pub nodes: BTreeMap<String, Arc<ControlNode>>,
    /// The node id each host had on each of its starts, in order.
    pub ids: BTreeMap<String, Vec<NodeId>>,
    /// Hosts whose startup finished: they joined or founded the cluster.
    pub joined: BTreeSet<String>,
    /// Whether each host holds its Lease ([`LEASE`]), as of its last change.
    pub leases: BTreeMap<String, bool>,
    /// Per host that is up: a send tells its Lease the host was paused, on the host itself,
    /// so the Lease reads that host's clock.
    pub pauses: BTreeMap<String, tokio::sync::watch::Sender<u64>>,
    /// The grain node of every host that joined, in a formation with grains.
    pub grain_nodes: BTreeMap<String, raftor::Node>,
}

/// How long a Handoff drains before the leader completes it: the grain nodes' cancellation
/// grace period, so turns running on the old owner commit first.
pub const DRAIN: Duration = Duration::from_secs(5);

/// The Lease period of every host: above the election timeout of at most 600 ms.
pub const LEASE: Duration = Duration::from_secs(2);

/// A simulated cluster whose nodes bootstrap and join on their own.
pub struct Formation {
    /// The turmoil simulation that runs the hosts.
    pub sim: turmoil::Sim<'static>,
    /// What the hosts report.
    pub shared: Arc<Mutex<Members>>,
    /// The seed of the run; each host derives its own from it.
    seed: u64,
    /// Raft timing shared by every host.
    config: Arc<openraft::Config>,
    /// Holds every host's data directory; removed when the formation is dropped.
    disks: TempDir,
    /// Hosts added so far, which also numbers their seeds.
    hosts: u64,
    /// Whether hosts run voter maintenance after they join.
    maintained: bool,
    /// What the hosts' grain nodes share; `None` runs no grains.
    grains: Option<Grains>,
}

/// What the grain nodes of a formation share.
#[derive(Clone)]
struct Grains {
    /// How they call each other.
    network: MemoryNetwork,
    /// Where they keep Grain State, as a shared database would.
    storage: Arc<MemoryStorage>,
    /// How long a Handoff drains before the leader completes it.
    drain: Duration,
    /// How often the leader moves a shard to even out shard counts; `None` never does.
    balance: Option<Duration>,
    /// Whether [`Counter`] keeps its records in replica groups, each host with storage of
    /// its own for everything else instead of the shared one.
    replicated: bool,
}

impl Formation {
    /// An empty simulation for `seed`.
    ///
    /// # Panics
    ///
    /// Panics if no temporary directory can be created.
    #[must_use]
    pub fn new(seed: u64) -> Self {
        let sim = turmoil::Builder::new()
            .simulation_duration(Duration::from_secs(600))
            .min_message_latency(Duration::from_millis(1))
            .max_message_latency(Duration::from_millis(10))
            .rng_seed(seed)
            .build();
        let config = openraft::Config {
            heartbeat_interval: 100,
            election_timeout_min: 300,
            election_timeout_max: 600,
            ..Default::default()
        };
        assert!(
            LEASE > Duration::from_millis(config.election_timeout_max),
            "the lease must outlast an election (ADR 0004)"
        );

        Self {
            sim,
            shared: Arc::default(),
            seed,
            config: Arc::new(config.validate().expect("valid raft config")),
            disks: TempDir::new().expect("temporary directory"),
            hosts: 0,
            maintained: false,
            grains: None,
        }
    }

    /// Like [`Formation::new`], with hosts that run voter maintenance and dead-node
    /// detection once they joined, so learners become voters.
    #[must_use]
    pub fn maintained(seed: u64) -> Self {
        Self {
            maintained: true,
            ..Self::new(seed)
        }
    }

    /// Like [`Formation::new`], with hosts that run a grain node ([`Counter`]) once they
    /// joined, routed by their control node, connected by one [`MemoryNetwork`] and sharing
    /// one store. Every host also completes Handoffs while it leads, after [`DRAIN`].
    #[must_use]
    pub fn with_grains(seed: u64) -> Self {
        let grains = Grains {
            network: MemoryNetwork::new(),
            storage: Arc::new(MemoryStorage::new()),
            drain: DRAIN,
            balance: None,
            replicated: false,
        };
        Self {
            grains: Some(grains),
            ..Self::new(seed)
        }
    }

    /// [`Formation::with_grains`], with [`Counter`] records in replica groups (issue #130):
    /// no store is shared, so only the groups carry a counter from one
    /// owner to the next.
    ///
    /// # Panics
    ///
    /// Panics on a formation without grains.
    #[must_use]
    pub fn replicating(mut self) -> Self {
        let grains = self.grains.as_mut().expect("a formation with grains");
        grains.replicated = true;
        self
    }

    /// This formation, with hosts that also run voter maintenance and dead-node detection,
    /// as in [`Formation::maintained`].
    #[must_use]
    pub fn maintaining(mut self) -> Self {
        self.maintained = true;
        self
    }

    /// This formation, made [`Formation::with_grains`], with Handoffs draining for `drain`
    /// instead of [`DRAIN`] and the leader balancing shard counts, starting a Handoff at
    /// most every `pace`.
    ///
    /// # Panics
    ///
    /// Panics on a formation without grains.
    #[must_use]
    pub fn balancing(mut self, drain: Duration, pace: Duration) -> Self {
        let grains = self.grains.as_mut().expect("a formation with grains");
        grains.drain = drain;
        grains.balance = Some(pace);
        self
    }

    /// The network of the grain nodes, in a formation made [`Formation::with_grains`].
    #[must_use]
    pub fn network(&self) -> Option<MemoryNetwork> {
        self.grains.as_ref().map(|grains| grains.network.clone())
    }

    /// Add host `name`, which finds peers through `discovery`; `bootstrap` designates the one
    /// node that may found the cluster, with three voters.
    pub fn add(&mut self, name: &str, bootstrap: bool, discovery: Arc<dyn Discovery>) {
        self.add_host(name, bootstrap, false, discovery);
    }

    /// Add host `name` as an ephemeral member, which never votes and owns no shard (issue
    /// #169); it finds peers through `discovery`.
    pub fn add_ephemeral(&mut self, name: &str, discovery: Arc<dyn Discovery>) {
        self.add_host(name, false, true, discovery);
    }

    /// [`Formation::add`], as an ephemeral member if `ephemeral`.
    fn add_host(
        &mut self,
        name: &str,
        bootstrap: bool,
        ephemeral: bool,
        discovery: Arc<dyn Discovery>,
    ) {
        self.hosts = self.hosts.wrapping_add(1);
        let start = HostStart {
            name: name.to_owned(),
            seed: self.seed.wrapping_add(self.hosts),
            disk: self.disks.path().join(name),
            bootstrap: bootstrap.then_some(Settings { voters: 3 }),
            ephemeral,
            maintained: self.maintained,
            grains: self.grains.clone(),
            discovery,
            config: self.config.clone(),
            shared: self.shared.clone(),
        };
        // Called again on every restart: the id and the log come back from disk.
        self.sim.host(name, move || {
            let start = start.clone();
            DeterministicRng::<TokioRuntime>::scope(start.seed, async move {
                start
                    .run()
                    .await
                    .map_err(|error| -> Box<dyn std::error::Error> { error })
            })
        });
    }

    /// Run `work` as a simulated client named `name`, and the simulation until `work`
    /// finished or `limit` passed; what `work` returned, if it finished.
    ///
    /// # Panics
    ///
    /// Panics if a simulated host fails.
    pub fn run_client<T: Send + 'static>(
        &mut self,
        name: &str,
        limit: Duration,
        work: impl Future<Output = T> + 'static,
    ) -> Option<T> {
        let slot = Arc::new(Mutex::new(None));
        let result = slot.clone();
        self.sim.client(name, async move {
            let value = work.await;
            *slot.lock().unwrap() = Some(value);
            Ok(())
        });
        self.run_until(limit, |_| result.lock().unwrap().is_some());
        result.lock().unwrap().take()
    }

    /// Step until `done` holds or `limit` of simulated time passes; returns whether it held.
    ///
    /// # Panics
    ///
    /// Panics if a simulated host fails.
    pub fn run_until(&mut self, limit: Duration, mut done: impl FnMut(&Members) -> bool) -> bool {
        let end = self.sim.elapsed().saturating_add(limit);
        while self.sim.elapsed() < end {
            self.sim.step().expect("simulation step");
            if done(&self.shared.lock().unwrap()) {
                return true;
            }
        }
        false
    }

    /// Crash host `name`; its disk survives.
    ///
    /// # Panics
    ///
    /// Panics if a host panicked while it held the shared state.
    pub fn crash(&mut self, name: &str) {
        self.sim.crash(name);
        let mut shared = self.shared.lock().unwrap();
        shared.nodes.remove(name);
        shared.joined.remove(name);
        shared.leases.remove(name);
        shared.grain_nodes.remove(name);
    }

    /// Restart a crashed host from its disk.
    pub fn restart(&mut self, name: &str) {
        self.sim.bounce(name);
    }
}

/// Discovery through a fixed list of `hosts`, on [`PORT`].
#[must_use]
pub fn static_discovery(hosts: &[&str]) -> Arc<dyn Discovery> {
    Arc::new(StaticDiscovery::new(
        hosts.iter().map(|host| format!("{host}:{PORT}")).collect(),
    ))
}

/// DNS discovery whose name resolves to the turmoil addresses of `hosts`, as a headless
/// service lists its pods.
#[must_use]
pub fn dns_discovery(hosts: &[&str]) -> Arc<dyn Discovery> {
    let hosts: Vec<String> = hosts.iter().map(|host| (*host).to_owned()).collect();
    Arc::new(DnsDiscovery::with_resolver(
        "raftor.sim.svc",
        PORT,
        Arc::new(move |_name| {
            let ips: Vec<IpAddr> = hosts
                .iter()
                .map(|host| turmoil::lookup(host.as_str()))
                .collect();
            Box::pin(async move { Ok(ips) })
        }),
    ))
}

/// Everything one host needs to start, kept for restarts.
#[derive(Clone)]
struct HostStart {
    /// The turmoil host name, also the address other nodes use.
    name: String,
    /// This host's seed for openraft and the [`SimRuntime`].
    seed: u64,
    /// The data directory: node id and Raft log.
    disk: PathBuf,
    /// The settings to found the cluster with, on the bootstrap node only.
    bootstrap: Option<Settings>,
    /// Whether to join as an ephemeral member.
    ephemeral: bool,
    /// Whether to run voter maintenance after joining.
    maintained: bool,
    /// What to run a grain node with after joining, if any.
    grains: Option<Grains>,
    /// Where to find peers.
    discovery: Arc<dyn Discovery>,
    /// Raft timing.
    config: Arc<openraft::Config>,
    /// What the host reports.
    shared: Arc<Mutex<Members>>,
}

impl HostStart {
    /// Start the node: load its id, open its log, serve RPCs, then join or found the cluster
    /// and keep serving.
    async fn run(self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let runtime = Arc::new(SimRuntime::new(self.seed));
        let id = identity::load_or_create(&self.disk, &*runtime)?;
        self.report(|members| members.ids.entry(self.name.clone()).or_default().push(id));

        let listener = TcpListener::bind(("0.0.0.0", PORT)).await?;
        let log_store = FjallLogStore::<TypeConfig>::open(self.disk.join("raft"))?.inline_io();
        let machine = ControlStateMachine::with_store(log_store.snapshots()?)?;
        let raft = Raft::new(
            id.0,
            self.config.clone(),
            Network,
            log_store,
            machine.clone(),
        )
        .await?;
        let lease = Arc::new(RaftLease::new(raft.clone(), LEASE));
        let (pause, mut pauses) = tokio::sync::watch::channel(0);
        self.report(|members| members.pauses.insert(self.name.clone(), pause));
        let tripped = lease.clone();
        tokio::spawn(async move {
            while pauses.changed().await.is_ok() {
                tripped.interrupted();
            }
        });
        tokio::spawn(self.clone().follow(lease));
        let node = Arc::new(ControlNode::new(id, raft, machine));
        self.report(|members| members.nodes.insert(self.name.clone(), node.clone()));
        tokio::spawn(serve(listener, node.clone()));

        let startup = Startup {
            node: id,
            // The turmoil host name stands in for a routable address, as in the simulation's
            // DNS; a real node advertises an address its peers can resolve.
            addr: format!("{}:{PORT}", self.name),
            bootstrap: self.bootstrap,
            ephemeral: self.ephemeral,
        };
        join_or_bootstrap(&startup, &*self.discovery, &TcpPeers, &*node, &*runtime).await?;
        self.report(|members| members.joined.insert(self.name.clone()));

        if let Some(shared) = &self.grains {
            let grains = self.grain_node(id, &node, &runtime, shared).await?;
            self.report(|members| members.grain_nodes.insert(self.name.clone(), grains));

            let (handoffs, runtime_ref, drain) = (node.clone(), runtime.clone(), shared.drain);
            tokio::spawn(
                async move { raftor_handoff::run(&*handoffs, &*runtime_ref, drain).await },
            );
            if let Some(pace) = shared.balance {
                let (node, runtime) = (node.clone(), runtime.clone());
                tokio::spawn(async move {
                    raftor_balancing::run(&*node, &Idle, &*runtime, pace).await;
                });
            }
        }

        if self.maintained {
            maintain(&*node, &*runtime).await;
        }
        std::future::pending::<()>().await;
        Ok(())
    }

    /// This host's grain node, as node `id` of `control`, with replica groups if `shared`
    /// asks for them.
    async fn grain_node(
        &self,
        id: NodeId,
        control: &Arc<ControlNode>,
        runtime: &Arc<SimRuntime>,
        shared: &Grains,
    ) -> std::io::Result<raftor::Node> {
        let view: Arc<dyn ControlView> = control.clone();
        let builder = raftor::Node::builder()
            .runtime(runtime.clone())
            .cluster(id, view.clone(), &shared.network)
            .grain::<Counter>();
        if !shared.replicated {
            return Ok(builder.storage(shared.storage.clone()).build());
        }

        let disk = self.disk.join("replicas");
        let groups = crate::replicas::start(
            id.0,
            self.seed,
            &disk,
            view,
            self.shared.clone(),
            &self.config,
        )
        .await?;
        // Storage of its own: a shared store would serve the record without the groups.
        Ok(builder
            .storage(Arc::new(MemoryStorage::new()))
            .replicate::<Counter>()
            .replica_groups(groups)
            .build())
    }

    /// Report every change of `lease`, for as long as the host runs.
    async fn follow(self, lease: Arc<RaftLease<TypeConfig>>) {
        let mut held = lease.held();
        loop {
            self.report(|members| members.leases.insert(self.name.clone(), held));
            lease.until(!held).await;
            held = !held;
        }
    }

    /// Change the shared report.
    fn report<T>(&self, change: impl FnOnce(&mut Members) -> T) {
        change(&mut self.shared.lock().unwrap());
    }
}

/// Accept connections forever, serving each on its own task.
async fn serve(listener: TcpListener, node: Arc<ControlNode>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let node = node.clone();
        tokio::spawn(async move {
            if let Err(error) = network::serve(node, stream).await {
                tracing::debug!("rpc connection closed: {error}");
            }
        });
    }
}

/// No load on any shard: the simulated cluster balances shard counts.
struct Idle;

impl ShardLoads for Idle {
    fn shard_loads(
        &self,
    ) -> raftor_domain::BoxFuture<'_, std::collections::BTreeMap<u64, raftor_domain::control::Load>>
    {
        Box::pin(std::future::ready(std::collections::BTreeMap::new()))
    }
}
