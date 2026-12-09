//! [`Server`]: one node of a cluster over TCP, from its configuration to its leave.
//!
//! [`Server::start`] composes the pieces in the order the network needs:
//!
//! ```mermaid
//! flowchart TD
//!     A[resolve security] --> B[load node id, bind port]
//!     B --> C[open Raft log, build Raft]
//!     C --> D[build grain node, serve port]
//!     D --> E[join or bootstrap]
//!     E --> F[handoff and voter maintenance]
//! ```
//!
//! The grain node is built before the join, since the network states its Cluster Id and
//! refuses to dial until it is attached. [`Server::stop`] leaves the cluster: the node
//! hands off its Shards while it still serves.
//!
//! Grain state lives in each node's memory ([`MemoryStorage`](crate::MemoryStorage)) unless
//! `register` sets other storage: a Shard that moves to another node starts its grains anew
//! there. [`FjallStorage`](crate::FjallStorage) keeps state on disk, on one node only, so
//! [`Server::start`] refuses it when the configuration names a larger cluster, and the node
//! refuses any other node that asks to join (ADR 0007).

mod admin;
mod config;

use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver as _;
use raftor_control::ControlStateMachine;
use raftor_control::RaftControlNode;
use raftor_control::RaftLease;
use raftor_domain::GrainId;
use raftor_domain::control::Admission;
use raftor_domain::control::Command;
use raftor_domain::control::ControlView;
use raftor_domain::control::NodeId;
use raftor_domain::control::Rejection;
use raftor_domain::multiaddr;
use raftor_membership::Discovery;
use raftor_membership::DnsDiscovery;
use raftor_membership::Startup;
use raftor_membership::StaticDiscovery;
use raftor_raft_store::FjallLogStore;
use raftor_replica::Groups;
use raftor_rt::RuntimeRef;
use raftor_rt::TokioRuntime;
use raftor_transport::TrafficKind;
use raftor_transport::security;
use raftor_transport::security::SecurityError;

use crate::AddressBook;
use crate::Listener;
use crate::Node;
use crate::NodeBuilder;
use crate::RaftNetwork;
use crate::TcpNetwork;
pub use crate::server::config::ConfigError;
pub use crate::server::config::ServerConfig;

/// How long a node that took over Shards waits before it serves them, so the old owner's
/// lease runs out first.
const DRAIN: Duration = Duration::from_secs(5);

/// How often the leader looks for a balancing move (ADR 0010): a node that joins gets
/// Shards one Handoff per pace at most.
const BALANCE_PACE: Duration = Duration::from_secs(5);

/// Milliseconds between the leader's heartbeats. openraft's default (50 ms) leaves each
/// RPC 37.5 ms, too little for a TLS peer on a loaded host.
const HEARTBEAT_MS: u64 = 250;

/// The shortest election timeout, in milliseconds: several missed heartbeats.
const ELECTION_MIN_MS: u64 = 1_000;

/// The longest election timeout, in milliseconds.
const ELECTION_MAX_MS: u64 = 2_000;

/// The node Lease period `L` (ADR 0004): a node that has not heard from the leader for this
/// long, or a leader without a quorum's acknowledgement, stops serving. Above the longest
/// election timeout, so a leader change does not expire leases. Its sum with
/// [`LEASE_DRIFT`] is at most `raftor_membership::DEAD_AFTER` (now exactly equal), so a
/// node is declared dead, and its Shards reassigned, only once it has stopped serving.
const LEASE: Duration = Duration::from_secs(3);

/// The clock drift and process pause that [`LEASE`] leaves room for before the leader
/// declares a silent node dead.
const LEASE_DRIFT: Duration = Duration::from_secs(2);

const _: () = assert!(
    LEASE.as_millis() > Duration::from_millis(ELECTION_MAX_MS).as_millis(),
    "a leader change must not expire leases"
);
const _: () = assert!(
    LEASE.saturating_add(LEASE_DRIFT).as_millis() <= raftor_membership::DEAD_AFTER.as_millis(),
    "a node must stop serving before it is declared dead"
);

/// How often a joined node checks whether it applied the bootstrap yet.
const APPLY_POLL: Duration = Duration::from_millis(10);

/// How long a joined node may take to apply the bootstrap before [`Server::start`] fails.
const APPLY_LIMIT: Duration = Duration::from_secs(60);

/// How long a failed [`Server::start`] waits for its tasks to let go of the Raft log.
const RELEASE_LIMIT: Duration = Duration::from_secs(5);

/// How long [`Server::stop`] tries to hand off this node's Shards.
const LEAVE_LIMIT: Duration = Duration::from_secs(60);

/// How long [`Server::stop`] moves placed grains to their owners before the handoff,
/// which then has its own [`LEAVE_LIMIT`]. A move under way at the deadline may overrun
/// it by up to one call timeout, so the drain starts at most that much later.
const EVACUATE_LIMIT: Duration = Duration::from_secs(30);

openraft::declare_raft_types!(
    /// The control plane's Raft types in a server: commands on tokio, nodes by address.
    pub TypeConfig:
        D = Command,
        R = Result<(), Rejection>,
        Node = BasicNode,
);

openraft::declare_raft_types!(
    /// A replica group's Raft types in a server: record writes on tokio, nodes by address
    /// (issue #130).
    pub ReplicaTypes:
        D = raftor_replica::Op,
        R = raftor_replica::Outcome,
        Node = BasicNode,
);

/// This node's replica groups.
type ReplicaGroups = Groups<ReplicaTypes>;

/// This server's control node.
type Control = RaftControlNode<TypeConfig>;

/// Stops the tasks that serve a server's listeners once it sends or drops; see
/// [`spawn_serving`].
type Serving = tokio::sync::watch::Sender<()>;

/// A running node: its control plane, its grain node, and the port they share. Dropping it
/// closes its listeners; [`Server::stop`] leaves the cluster first.
pub struct Server {
    /// Its id, kept in the data directory.
    id: NodeId,
    /// Its control node over Raft.
    control: Arc<Control>,
    /// Its network, for membership RPCs.
    network: TcpNetwork,
    /// Its grain node.
    node: Node,
    /// Runs its background tasks.
    runtime: RuntimeRef,
    /// Its configuration, with the ports its listeners got.
    config: ServerConfig,
    /// Where its admin endpoint listens, if it has one.
    admin: Option<std::net::SocketAddr>,
    /// Where its gateway listens, with the port it got; `None` without one (issue #125).
    gateway: Option<std::net::SocketAddr>,
    /// Stops the tasks that serve its listeners, and closes the listeners, once it sends
    /// or drops.
    serving: Serving,
    /// The number it drew at this start, which it renews its shards under (issue #127).
    incarnation: u64,
    /// Its replica groups, when a grain type keeps its records in them.
    groups: Option<Arc<ReplicaGroups>>,
}

/// Why a server did not start or stop cleanly.
#[derive(Debug)]
pub enum ServerError {
    /// The security settings do not run (ADR 0009).
    Security(SecurityError),
    /// The data directory, the port, the Raft log or a peer failed.
    Io(io::Error),
    /// Raft did not start or stop.
    Raft(String),
    /// The grain storage keeps state on one node, and the cluster has more (ADR 0007).
    SingleNodeStorage {
        /// The cluster size the configuration names.
        cluster_size: usize,
    },
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Security(error) => error.fmt(f),
            Self::Io(error) => error.fmt(f),
            Self::Raft(reason) => write!(f, "Raft failed: {reason}"),
            Self::SingleNodeStorage { cluster_size } => write!(
                f,
                "the grain storage keeps state on one node, but the cluster has \
                 {cluster_size}; use it on a single node only"
            ),
        }
    }
}

impl std::error::Error for ServerError {}

impl From<io::Error> for ServerError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// `builder` with this node's replica groups, and the groups, when a grain type keeps its
/// records in them; `builder` alone otherwise.
///
/// # Errors
///
/// Fails when the groups' database does not open.
fn with_groups(
    builder: NodeBuilder,
    id: NodeId,
    config: &ServerConfig,
    control: &Arc<Control>,
    network: &TcpNetwork,
) -> io::Result<(NodeBuilder, Option<Arc<ReplicaGroups>>)> {
    if !builder.replicates() {
        return Ok((builder, None));
    }

    let groups = open_groups(id, config, control, network)?;
    Ok((builder.replica_groups(groups.clone()), Some(groups)))
}

/// `builder` with this node's replica groups, if it needs them, once its storage fits the
/// cluster size `config` names. On an error, Raft stops, so that its log closes before the
/// error returns; nothing serves yet.
///
/// # Errors
///
/// [`ServerError::SingleNodeStorage`] when the storage keeps state on one node and the
/// cluster has more; [`ServerError::Io`] when the groups' database does not open.
async fn checked(
    builder: NodeBuilder,
    id: NodeId,
    config: &ServerConfig,
    control: &Arc<Control>,
    network: &TcpNetwork,
) -> Result<(NodeBuilder, Option<Arc<ReplicaGroups>>), ServerError> {
    let cluster_size = config.cluster_size();
    let checked = if cluster_size > 1 && builder.single_node_only() {
        Err(ServerError::SingleNodeStorage { cluster_size })
    } else {
        with_groups(builder, id, config, control, network).map_err(ServerError::from)
    };
    if checked.is_err() {
        let _stopped = control.raft().shutdown().await;
    }

    checked
}

/// Open this node's replica groups in their own database under the data directory, and
/// answer the other replicas' requests with them.
///
/// # Errors
///
/// Fails when the database does not open.
fn open_groups(
    id: NodeId,
    config: &ServerConfig,
    control: &Arc<Control>,
    network: &TcpNetwork,
) -> io::Result<Arc<ReplicaGroups>> {
    let db = fjall::Database::builder(config.data_dir.join("replicas"))
        .open()
        .map_err(io::Error::other)?;
    let view: Arc<dyn ControlView> = control.clone();
    let groups = Arc::new(Groups::new(id.0, db, view, network.replica_transport())?);
    // Weak: the network holds the service, and the groups hold the network's transport.
    let weak = Arc::downgrade(&groups);
    network.serve_replicas(Arc::new(move |from, group, request| {
        let groups = weak.upgrade();
        Box::pin(async move {
            let groups = groups.ok_or_else(|| io::Error::other("the replica groups stopped"))?;
            groups.handle(from, group, request).await
        })
    }));

    Ok(groups)
}

impl Server {
    /// Start a node with `config`, its grain types registered by `register`, and return
    /// once it is a member of the cluster.
    ///
    /// # Errors
    ///
    /// [`ServerError::Security`] when the security settings are refused, or a QUIC address
    /// runs without TLS, before anything binds; [`ServerError::Io`] when the data directory, the port or the Raft log fail;
    /// [`ServerError::Raft`] when Raft does not start or the join fails;
    /// [`ServerError::SingleNodeStorage`] when `register` sets storage that keeps state on
    /// one node, such as [`FjallStorage`](crate::FjallStorage), and the configuration names
    /// a cluster of more than one node.
    pub async fn start(
        config: &ServerConfig,
        register: impl FnOnce(NodeBuilder) -> NodeBuilder,
    ) -> Result<Self, ServerError> {
        let (security, gateway_security) = resolve_security(config)?;
        let runtime: RuntimeRef = Arc::new(TokioRuntime::new());
        let id = raftor_membership::identity::load_or_create(&config.data_dir, &*runtime)?;
        let (listener, cluster_listener, cluster_port) = bind_listeners(config).await?;
        let admin = admin::bind(config.admin_listen.as_deref()).await?;
        let gateway = bind_gateway(config).await?;
        let config = &config.with_bound_ports(listener.port()?, cluster_port);

        let slot = Arc::new(OnceLock::new());
        let network = TcpNetwork::new(security, membership_addresses(Arc::clone(&slot)));
        let control = Arc::new(open_raft(id, &network, config).await?);
        slot.get_or_init(|| Arc::clone(&control));
        let lease = RaftLease::new(control.raft().clone(), LEASE);
        let incarnation = runtime.random_u64();
        let builder = Node::builder()
            .runtime(Arc::clone(&runtime))
            .cluster(id, control.clone(), &network)
            .lease(Arc::new(lease))
            .placement(LEASE.saturating_add(LEASE_DRIFT), incarnation);
        let (builder, groups) = checked(register(builder), id, config, &control, &network).await?;

        let node = builder.build();
        network.serve_control(Arc::clone(&control));
        let serving = Serving::new(());
        serve(
            &network,
            (listener, cluster_listener),
            config,
            &*runtime,
            &serving,
        );
        let admin_address =
            admin.map(|admin| serve_admin(admin, (&control, &node), &runtime, &serving));
        let gateway_address = gateway.map(|(address, gateway)| {
            serve_gateway(&node, gateway, gateway_security, &*runtime, &serving);
            address
        });
        let server = Self {
            id,
            control,
            network,
            node,
            runtime,
            config: config.clone(),
            admin: admin_address,
            gateway: gateway_address,
            serving,
            incarnation,
            groups,
        };
        if let Err(error) = server.join(config).await {
            server.abort().await;
            return Err(error);
        }
        server.run_background();

        Ok(server)
    }

    /// The address in this node's membership entry, where its cluster traffic goes.
    #[must_use]
    pub fn address(&self) -> &str {
        self.config.membership_address()
    }

    /// Where this node's admin endpoint listens, with the port it got; `None` without one.
    #[must_use]
    pub fn admin_address(&self) -> Option<std::net::SocketAddr> {
        self.admin
    }

    /// Where this node's gateway listens for clients, with the port it got; `None` without
    /// one (issue #125).
    #[must_use]
    pub fn gateway_address(&self) -> Option<std::net::SocketAddr> {
        self.gateway
    }

    /// Where this node serves grain calls.
    #[must_use]
    pub fn grain_address(&self) -> &str {
        &self.config.advertise
    }

    /// This node's id.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// The grain node, for calls made on this node.
    #[must_use]
    pub fn node(&self) -> &Node {
        &self.node
    }

    /// Keep the records of the shard that holds `grain` in a Raft group on `replicas`
    /// (issue #130, ADR 0015), for the grain types registered with
    /// [`NodeBuilder::replicate`]. The set is odd, holds the shard's owner and names active
    /// members only; from then on the shard moves only among them. Only the control plane's
    /// leader commits it.
    ///
    /// Call it only once every node runs a build that knows the command (ADR 0008).
    ///
    /// # Errors
    ///
    /// [`ServerError::Raft`] when this node does not lead, naming the leader if it knows
    /// one, when the cluster is not bootstrapped, or when the control plane refuses the
    /// set; [`ServerError::Io`] when Raft fails.
    pub async fn replicate(
        &self,
        grain: &GrainId,
        replicas: BTreeSet<NodeId>,
    ) -> Result<(), ServerError> {
        let state = self.control.current();
        let shard = state
            .shard_of(grain)
            .ok_or_else(|| ServerError::Raft("the cluster is not bootstrapped".to_string()))?
            .first;
        match self.control.replicate(shard, replicas).await? {
            Admission::Admitted => Ok(()),
            Admission::NotLeader { leader } => Err(ServerError::Raft(format!(
                "only the leader replicates a shard; the leader is at {leader:?}"
            ))),
        }
    }

    /// Leave the cluster: move the grains other owners placed here back to them
    /// ([`Node::evacuate`]), hand off this node's Shards while it still serves, then stop
    /// Raft and the gateway. Whether the Shards left before the time limit.
    ///
    /// # Errors
    ///
    /// [`ServerError::Io`] when the drain cannot be requested; [`ServerError::Raft`] when
    /// Raft does not shut down.
    pub async fn stop(self) -> Result<bool, ServerError> {
        // While this node is still active, so each grain moves without a wait (issue #171).
        let moved = self.node.evacuate(EVACUATE_LIMIT).await;
        tracing::info!(moved, "moved placed grains to their owners");
        let left = raftor_membership::leave(
            self.id,
            &self.network,
            &*self.control,
            &*self.runtime,
            LEAVE_LIMIT,
        )
        .await?;
        if let Some(groups) = &self.groups {
            groups.shutdown().await;
        }
        self.control
            .raft()
            .shutdown()
            .await
            .map_err(|error| ServerError::Raft(error.to_string()))?;

        Ok(left)
    }

    /// Undo a start that failed after Raft opened: stop serving and wait until the
    /// listeners closed, then stop the replica groups and Raft, so that a new start in this
    /// process can take the ports and the data directory.
    async fn abort(self) {
        self.serving.send_replace(());
        self.serving.closed().await;
        if let Some(groups) = &self.groups {
            groups.shutdown().await;
        }
        let _stopped = self.control.raft().shutdown().await;
        // The control node holds the Raft log's database open; tasks that end as the node
        // drops hold it for a moment longer.
        let (control, runtime) = (Arc::downgrade(&self.control), Arc::clone(&self.runtime));
        drop(self);
        let mut waited = Duration::ZERO;
        while control.strong_count() > 0 {
            if waited >= RELEASE_LIMIT {
                tracing::warn!("the failed start still holds its Raft log");
                return;
            }

            runtime.sleep(APPLY_POLL).await;
            waited = waited.saturating_add(APPLY_POLL);
        }
    }

    /// Become a member: join through the seeds, or found the cluster on the bootstrap node.
    async fn join(&self, config: &ServerConfig) -> Result<(), ServerError> {
        let startup = Startup {
            node: self.id,
            addr: config.membership_address().to_owned(),
            bootstrap: config.bootstrap,
            ephemeral: config.ephemeral,
        };
        let discovery: Box<dyn Discovery> = match &config.discovery_dns {
            Some((host, port)) => Box::new(DnsDiscovery::new(host.clone(), *port).named()),
            None => Box::new(StaticDiscovery::new(config.seeds.clone())),
        };
        raftor_membership::join_or_bootstrap(
            &startup,
            &*discovery,
            &self.network,
            &*self.control,
            &*self.runtime,
        )
        .await
        .map_err(|error| ServerError::Raft(error.to_string()))?;

        // A join returns once the log reached this node. The node applies it later, a
        // moment later in the usual case. Until then it states no Cluster Id, and its grain
        // calls are refused.
        let mut waited = Duration::ZERO;
        while self.control.current().cluster_id().is_none() {
            if waited >= APPLY_LIMIT {
                return Err(ServerError::Raft(format!(
                    "the node joined but did not apply the bootstrap within {APPLY_LIMIT:?}"
                )));
            }

            self.runtime.sleep(APPLY_POLL).await;
            waited = waited.saturating_add(APPLY_POLL);
        }

        tracing::info!(
            node = self.id.0,
            address = config.membership_address(),
            multiaddr = multiaddr::node(config.membership_address()).unwrap_or_default(),
            "the node joined"
        );

        Ok(())
    }

    /// Complete Handoffs, keep the voter count, and even out shard counts, while this node
    /// leads.
    fn run_background(&self) {
        let (control, runtime) = (Arc::clone(&self.control), Arc::clone(&self.runtime));
        let (id, statement, network) = (self.id, self.node.statement(), self.network.clone());
        let incarnation = self.incarnation;
        self.runtime.spawn(Box::pin(async move {
            raftor_membership::announce(
                id,
                incarnation,
                &statement,
                &network,
                &*control,
                &*runtime,
            )
            .await;
        }));
        let (control, runtime) = (Arc::clone(&self.control), Arc::clone(&self.runtime));
        let network = self.network.clone();
        self.runtime.spawn(Box::pin(async move {
            raftor_balancing::run(&*control, &network, &*runtime, BALANCE_PACE).await;
        }));
        let (control, runtime) = (Arc::clone(&self.control), Arc::clone(&self.runtime));
        self.runtime.spawn(Box::pin(async move {
            raftor_handoff::run(&*control, &*runtime, DRAIN).await;
        }));
        let (control, runtime) = (Arc::clone(&self.control), Arc::clone(&self.runtime));
        self.runtime.spawn(Box::pin(async move {
            raftor_membership::maintain(&*control, &*runtime).await;
        }));
    }
}

/// Bind the call listener and, if `config` names one, the cluster listener, with the
/// cluster listener's port.
///
/// # Errors
///
/// When a listener does not bind or has no port.
async fn bind_listeners(
    config: &ServerConfig,
) -> io::Result<(Listener, Option<Listener>, Option<u16>)> {
    let listener = Listener::bind(&config.listen).await?;
    let cluster_listener = match &config.cluster_listen {
        Some(address) => Some(Listener::bind(address).await?),
        None => None,
    };
    let cluster_port = match &cluster_listener {
        Some(listener) => listener.port()?,
        None => None,
    };

    Ok((listener, cluster_listener, cluster_port))
}

/// Bind the gateway's listener, if `config` names one, with the address it got.
///
/// # Errors
///
/// When the listener does not bind or has no address.
async fn bind_gateway(
    config: &ServerConfig,
) -> io::Result<Option<(std::net::SocketAddr, raftor_rt::net::TcpListener)>> {
    let Some(address) = &config.gateway_listen else {
        return Ok(None);
    };

    let listener = raftor_rt::net::TcpListener::bind(address).await?;
    Ok(Some((listener.local_addr()?, listener)))
}

/// Run `task` on `runtime` until it ends or `serving` sends or drops, which drops `task`
/// and the listener it serves. `serving` reports itself closed only once every such task
/// ended.
fn spawn_serving(
    runtime: &dyn raftor_rt::Runtime,
    serving: &Serving,
    task: impl Future<Output = ()> + Send + 'static,
) {
    let mut stopped = serving.subscribe();
    runtime.spawn(Box::pin(async move {
        tokio::select! {
            () = task => {}
            _ = stopped.changed() => {}
        }
    }));
}

/// Serve `network` on tasks of `runtime` until `serving` stops them: both kinds of
/// traffic on `listener`, or grain calls there and cluster traffic on `cluster_listener`.
fn serve(
    network: &TcpNetwork,
    (listener, cluster_listener): (Listener, Option<Listener>),
    config: &ServerConfig,
    runtime: &dyn raftor_rt::Runtime,
    serving: &Serving,
) {
    let Some(cluster_listener) = cluster_listener else {
        let network = network.clone();
        spawn_serving(
            runtime,
            serving,
            async move { network.serve(listener).await },
        );
        return;
    };

    network.advertise_grain(config.advertise.clone());
    let grains = network.clone();
    spawn_serving(runtime, serving, async move {
        grains.serve_only(listener, TrafficKind::Grain).await;
    });
    let cluster = network.clone();
    spawn_serving(runtime, serving, async move {
        cluster
            .serve_only(cluster_listener, TrafficKind::Cluster)
            .await;
    });
}

/// Serve the admin endpoint on `admin`, over `control`'s view and `node`'s activations,
/// until `serving` stops it; where it listens.
fn serve_admin(
    (admin, address): (raftor_rt::net::TcpListener, std::net::SocketAddr),
    (control, node): (&Arc<Control>, &Node),
    runtime: &RuntimeRef,
    serving: &Serving,
) -> std::net::SocketAddr {
    let view: Arc<dyn ControlView> = control.clone();
    let serve = admin::serve(admin, view, node.downgrade(), Arc::clone(runtime));
    spawn_serving(&**runtime, serving, serve);

    address
}

/// Serve `node`'s gateway on `listener`, protected by `security`, on a task of `runtime`,
/// until `serving` stops it with its client connections. Nothing without `security`.
fn serve_gateway(
    node: &Node,
    listener: raftor_rt::net::TcpListener,
    security: Option<security::GatewaySecurity>,
    runtime: &dyn raftor_rt::Runtime,
    serving: &Serving,
) {
    let Some(security) = security else {
        return;
    };

    let node = node.clone();
    spawn_serving(runtime, serving, async move {
        node.serve_gateway(listener, security).await;
    });
}

/// The security that `config` names, checked to serve every address it gives, and its
/// gateway's, if it serves one.
///
/// # Errors
///
/// [`ServerError::Security`] when the settings do not resolve, a QUIC address runs
/// without TLS, or the gateway's settings do not resolve.
fn resolve_security(
    config: &ServerConfig,
) -> Result<(security::Security, Option<security::GatewaySecurity>), ServerError> {
    let gateway = config
        .gateway_listen
        .as_ref()
        .map(|_| security::resolve_gateway(&config.security))
        .transpose()
        .map_err(ServerError::Security)?;
    let security = security::resolve(&config.security, config.cluster_size())
        .map_err(ServerError::Security)?;
    let quic = std::iter::once(&config.listen)
        .chain(&config.cluster_listen)
        .any(|address| address.starts_with(security::QUIC));
    if quic && security.quic().is_none() {
        return Err(ServerError::Security(SecurityError::QuicNeedsTls));
    }

    Ok((security, gateway))
}

/// A Raft instance for node `id`, its log in the data directory, its RPCs over `network`.
async fn open_raft(
    id: NodeId,
    network: &TcpNetwork,
    config: &ServerConfig,
) -> Result<Control, ServerError> {
    let raft_error = |error: &dyn fmt::Display| ServerError::Raft(error.to_string());
    let log_store = FjallLogStore::<TypeConfig>::open(config.data_dir.join("raft"))?;
    let machine = ControlStateMachine::with_store(log_store.snapshots()?)?;
    let settings = openraft::Config {
        heartbeat_interval: HEARTBEAT_MS,
        election_timeout_min: ELECTION_MIN_MS,
        election_timeout_max: ELECTION_MAX_MS,
        ..Default::default()
    }
    .validate()
    .map_err(|e| raft_error(&e))?;
    let raft = openraft::Raft::new(
        id.0,
        Arc::new(settings),
        RaftNetwork::<TypeConfig>::new(network.raft_dial()),
        log_store,
        machine.clone(),
    )
    .await
    .map_err(|e| raft_error(&e))?;

    Ok(RaftControlNode::new(id, raft, machine))
}

/// Where each node listens, as the Raft membership of the control node in `control` says,
/// once it is set.
#[must_use]
pub fn membership_addresses<C>(control: Arc<OnceLock<Arc<RaftControlNode<C>>>>) -> AddressBook
where
    C: raftor_control::ControlConfig<Node = BasicNode>,
{
    Arc::new(move |node: NodeId| {
        let metrics = control.get()?.raft().metrics().borrow_watched().clone();
        let entry = metrics.membership_config.membership().get_node(&node.0)?;
        Some(entry.addr.clone())
    })
}
