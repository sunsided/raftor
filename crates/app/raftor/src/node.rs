//! [`Node`]: hosts the activations of every registered grain type, alone or as a member of
//! a cluster, and [`NodeBuilder`], which configures one.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

use raftor_activation::Grain;
use raftor_activation::HostBuilder;
use raftor_routing::Inbound;
use raftor_routing::Outbound;
use raftor_routing::Placements;
use raftor_routing::Router;

use crate::BoxFuture;
use crate::CallError;
use crate::Config;
use crate::ControlView;
use crate::GrainId;
use crate::GrainKey;
use crate::GrainKind;
use crate::GrainStorage;
use crate::GrainTypeId;
use crate::Host;
use crate::InterfaceId;
use crate::Lease;
use crate::MemoryStorage;
use crate::MethodId;
use crate::Network;
use crate::NodeId;
use crate::Placement;
use crate::Reference;
use crate::ReminderStorage;
use crate::RemoteCall;
use crate::RuntimeRef;
use crate::TokioRuntime;
use crate::gateway;
use crate::network::Loopback;
use crate::security;

/// One Raftor node: hosts every registered grain type's activations.
#[derive(Clone)]
pub struct Node {
    /// The activations.
    host: Arc<Host>,
    /// How the node routes calls to other nodes; `None` for a node without a cluster.
    routes: Option<gateway::Routes>,
    /// Ends the task that follows the routes, once every clone of the node is dropped, so
    /// that the task lets go of the control view; `None` for a node without a cluster.
    _following: Option<Arc<tokio::sync::oneshot::Sender<()>>>,
}

impl Node {
    /// Start configuring a node.
    #[must_use]
    pub fn builder() -> NodeBuilder {
        NodeBuilder::default()
    }

    /// A reference to the grain with key `key` of the proxy's grain type.
    ///
    /// # Panics
    ///
    /// Panics if the grain type was not registered with [`NodeBuilder::grain`].
    #[must_use]
    pub fn get<R: Reference>(&self, key: impl Into<GrainKey>) -> R {
        self.host.get(key)
    }

    /// How many activations exist on this node.
    #[must_use]
    pub fn activation_count(&self) -> usize {
        self.host.activation_count()
    }

    /// Serve [`Client`](crate::Client)s that are not members on `listener`, protected by `security`, for
    /// as long as the listener accepts (issue #125): the node is their gateway, and routes
    /// their calls as it routes its own. See [`security::GatewaySecurity`] for who may
    /// connect, and [`MAX_CLIENTS`](crate::MAX_CLIENTS), [`CLIENTS_SETTING_UP`](crate::CLIENTS_SETTING_UP),
    /// [`CLIENT_IN_FLIGHT`](crate::CLIENT_IN_FLIGHT), [`CLIENT_IDLE_LIMIT`](crate::CLIENT_IDLE_LIMIT) and
    /// [`SETUP_LIMIT`](crate::SETUP_LIMIT) for the bounds. A node without a cluster serves none and returns at once.
    pub async fn serve_gateway(
        &self,
        listener: raftor_rt::net::TcpListener,
        security: security::GatewaySecurity,
    ) {
        let Some(routes) = self.routes.clone() else {
            tracing::warn!("a node without a cluster serves no gateway");
            return;
        };

        gateway::serve(listener, routes, security).await;
    }

    /// Move every grain placed on this node by another owner back to that owner, with the
    /// migration context of its `#[dehydrate]` hook, one after the other; how many moved
    /// (issue #171). `limit` is a deadline measured from the call, not a budget per move:
    /// it is checked before each move, so a zero limit moves nothing, and a move under way
    /// when it passes ends within the call timeout, which bounds every move. A grain that
    /// is refused or fails is logged and skipped. Call it before the node leaves: while it is
    /// still active, each move commits at its release answer, so its grain answers on the
    /// owner at once, without the wait that guards a placement after its host left.
    ///
    /// A grain that does not move, such as a `#[grain(immovable)]` one, or one placed here
    /// after this returns, is retired when the node leaves and placed anew after that
    /// wait, as before.
    pub async fn evacuate(&self, limit: Duration) -> usize {
        let Some(routes) = &self.routes else {
            return 0;
        };
        let start = routes.runtime.read();
        let mut moved = 0_usize;
        // shortcut: one move at a time, and least-loaded grains all go to their owner;
        // move in parallel and pick targets by load when leaves with many grains are slow.
        for (grain, owner) in routes.outbound.placed_here() {
            if routes.runtime.read().saturating_duration_since(start) >= limit {
                break;
            }
            match self.migrate(grain.clone(), owner).await {
                Ok(true) => moved = moved.saturating_add(1),
                Ok(false) => tracing::debug!(%grain, owner = owner.0, "the owner refused the move"),
                Err(error) => tracing::warn!(%grain, owner = owner.0, %error, "a move failed"),
            }
        }

        moved
    }

    /// Move the single activation of `grain`, a grain of a non-owner [`Placement`], to
    /// node `to` (issue #128). Its Shard Owner holds the grain's calls while it moves: the
    /// node running it runs what is queued, hands over the migration context of its
    /// `#[dehydrate]` hook, and stops; `to` passes the context to its `#[rehydrate]` hook
    /// when it activates the grain. Returns whether the grain runs on `to` now; `false`
    /// when the owner refused, as for a grain of [`Placement::Owner`] or
    /// `#[grain(immovable)]`, a target not active, or a move of the grain under way.
    ///
    /// # Errors
    ///
    /// [`CallError::Unavailable`] on a node without a cluster, or when the grain's owner
    /// is unknown or its shard is moving; [`CallError::Timeout`] after the call timeout;
    /// a [`CallError`] of the transport when the owner cannot be reached.
    pub async fn migrate(&self, grain: GrainId, to: NodeId) -> Result<bool, CallError> {
        let routes = self.routes.clone().ok_or(CallError::Unavailable)?;
        let (outbound, timeout, runtime) = (routes.outbound, routes.call_timeout, routes.runtime);
        let call = RemoteCall {
            grain,
            interface: InterfaceId(0),
            version: 0,
            method: MethodId(0),
            args: Vec::new(),
            chain: raftor_domain::CallChain::root(),
            timeout: Some(timeout),
        };

        outbound.migrate(call, to, &runtime).await
    }

    /// What this node states about itself at every start: the interfaces of the grain types
    /// registered here with the versions each accepts, and the digest of each one's code.
    pub(crate) fn statement(&self) -> raftor_membership::Statement {
        raftor_membership::Statement {
            serves: self.host.interfaces(),
            codes: self.host.codes(),
        }
    }

    /// The node's activations, without keeping them alive: for the admin endpoint, which
    /// may outlive the node.
    pub(crate) fn downgrade(&self) -> std::sync::Weak<Host> {
        Arc::downgrade(&self.host)
    }

    /// Call `method` of grain `grain` with encoded `args`, as a caller built against
    /// `interface` at `version`, and return the encoded reply
    /// ([`__private::wire::decode_reply`](crate::__private::wire::decode_reply)). The call goes to the node that runs the grain,
    /// as a typed reference's would. This is how callers reach a grain type registered
    /// with [`NodeBuilder::kind`], which has no typed reference. Must be called inside the
    /// runtime.
    ///
    /// # Errors
    ///
    /// The [`CallError`] of a call that could not be delivered to another node, such as
    /// [`CallError::Unavailable`] when it cannot be reached. Every other failure, such as
    /// a timeout or the method's own error, is in the encoded reply.
    pub fn call(
        &self,
        grain: GrainId,
        interface: InterfaceId,
        version: u16,
        method: MethodId,
        args: Vec<u8>,
    ) -> BoxFuture<'static, Result<Vec<u8>, CallError>> {
        self.host.call(RemoteCall {
            grain,
            interface,
            version,
            method,
            args,
            chain: raftor_domain::CallChain::root(),
            timeout: None,
        })
    }

    /// Run `call`, which another node encoded ([`__private::wire`](crate::__private::wire)), here, and return its
    /// encoded reply. The transport between nodes calls this.
    ///
    /// The call is queued before the returned future is first polled; dropping the future
    /// cancels it, as dropping a proxy call does. Must be called inside the runtime.
    pub fn call_encoded(&self, call: RemoteCall) -> BoxFuture<'static, Vec<u8>> {
        self.host.call_encoded(call)
    }
}

/// A step of the builder: register one grain type with the host.
type Registration = Box<dyn FnOnce(HostBuilder) -> HostBuilder>;

/// Configures and builds a [`Node`].
#[derive(Default)]
pub struct NodeBuilder {
    /// Time, spawning and randomness; [`TokioRuntime`] unless set.
    runtime: Option<RuntimeRef>,
    /// Grain State storage; [`MemoryStorage`] unless set.
    storage: Option<Arc<dyn GrainStorage>>,
    /// Reminder storage; the default [`MemoryStorage`] when no storage is set, else none.
    reminders: Option<Arc<dyn ReminderStorage>>,
    /// Idle timeout and quarantine policy.
    config: Config,
    /// Grain types to register, in order.
    grains: Vec<Registration>,
    /// This node's place in a cluster; `None` for a node on its own.
    cluster: Option<Cluster>,
    /// The node's Lease; `None` serves always.
    lease: Option<Arc<dyn Lease>>,
    /// The placement of each registered grain type (issue #127).
    placements: HashMap<GrainTypeId, Placement>,
    /// How long a Shard Owner waits after an Epoch change before it places a grain; see
    /// [`Placements`].
    placement_wait: Duration,
    /// The incarnation this node commits at start; see [`Placements::new`].
    incarnation: Option<u64>,
    /// The most exact release floors a host keeps; see [`Placements::floors`]. `None`
    /// keeps [`raftor_routing::FLOORS`].
    placement_floors: Option<usize>,
    /// The grain types whose records live in replica groups (issue #130, ADR 0015).
    replicated: std::collections::BTreeSet<GrainTypeId>,
    /// The replica groups that keep them; [`Server`](crate::Server) sets them.
    groups: Option<Arc<dyn GrainStorage>>,
}

/// A node's place in a cluster.
struct Cluster {
    /// The node's id in the control plane.
    id: NodeId,
    /// The node's view of the committed control state, which says who owns each grain.
    view: Arc<dyn ControlView>,
    /// How the node reaches the others.
    network: Network,
}

impl NodeBuilder {
    /// Run on `runtime` instead of [`TokioRuntime`]; tests and simulations pass a
    /// [`SimRuntime`](crate::SimRuntime).
    #[must_use]
    pub fn runtime(mut self, runtime: RuntimeRef) -> Self {
        self.runtime = Some(runtime);
        self
    }

    /// Keep Grain State in `storage` instead of a fresh [`MemoryStorage`].
    #[must_use]
    pub fn storage(mut self, storage: Arc<dyn GrainStorage>) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Keep reminders in `reminders` (ADR 0007), usually the provider passed to
    /// [`storage`](Self::storage). Without it, a node with storage set refuses to register
    /// reminders; a node without either keeps both in one [`MemoryStorage`].
    #[must_use]
    pub fn reminders(mut self, reminders: Arc<dyn ReminderStorage>) -> Self {
        self.reminders = Some(reminders);
        self
    }

    /// Whether the storage set keeps state on this node only, such as [`FjallStorage`](crate::FjallStorage),
    /// which a cluster of more than one node refuses (ADR 0007).
    #[must_use]
    pub fn single_node_only(&self) -> bool {
        self.storage
            .as_ref()
            .is_some_and(|storage| storage.single_node_only())
    }

    /// Replace the default idle timeout and quarantine policy.
    #[must_use]
    pub fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    /// Join a cluster as node `id`: calls to grains whose Shard Owner, according to `view`,
    /// is another node go there over `network`, and calls from the others run here.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # fn view() -> std::sync::Arc<dyn raftor::ControlView> { unimplemented!() }
    /// use raftor::{MemoryNetwork, Node, NodeId};
    ///
    /// let network = MemoryNetwork::new();
    /// let nodes: Vec<Node> = (1..=3)
    ///     .map(|id| Node::builder().cluster(NodeId(id), view(), &network).build())
    ///     .collect();
    /// ```
    #[must_use]
    pub fn cluster(
        mut self,
        id: NodeId,
        view: Arc<dyn ControlView>,
        network: impl Into<Network>,
    ) -> Self {
        self.cluster = Some(Cluster {
            id,
            view,
            network: network.into(),
        });
        self
    }

    /// Serve only while `lease` is held (ADR 0004). While it is lost, calls fail with
    /// [`CallError::Unavailable`] and every activation is deactivated once idle.
    ///
    /// Stored grains behind the output gate stay single-activation whatever the timing:
    /// their writes are fenced by Epoch. Volatile grains and `unconfirmed` grains have no
    /// write to fence, so for them the lease is the only guard, and it assumes bounded clock
    /// drift and process pauses.
    #[must_use]
    pub fn lease(mut self, lease: Arc<dyn Lease>) -> Self {
        self.lease = Some(lease);
        self
    }

    /// Register grain type `G` (ADR 0008: explicit registration, no global registry).
    #[must_use]
    pub fn grain<G: Grain>(mut self) -> Self {
        self.grains.push(Box::new(HostBuilder::grain::<G>));
        self.placements.insert(G::TYPE_ID, G::PLACEMENT);
        self
    }

    /// Register the grain type `kind` describes, hosted by the Rust grain type `G`, which
    /// may host other such grain types too: the identity comes from `kind`, the behaviour
    /// from `G`. Typed references do not reach it; callers use [`Node::call`]. A node that
    /// joins a cluster must register the same types as every other node (ADR 0009).
    ///
    /// # Panics
    ///
    /// [`NodeBuilder::build`] panics if the type id or the interface id is taken.
    #[must_use]
    pub fn kind<G: Grain>(mut self, kind: GrainKind<G>) -> Self {
        self.placements.insert(kind.type_id(), kind.placed());
        self.grains.push(Box::new(move |host| host.kind(kind)));
        self
    }

    /// Keep the records of grain type `G`, registered with [`grain`](Self::grain), in the
    /// replica groups of its shards (issue #130, ADR 0015) instead of the storage set. A
    /// shard without a replica set does not serve them: its calls fail as unavailable until
    /// `Command::Replicate` gives it one.
    #[must_use]
    pub fn replicate<G: Grain>(mut self) -> Self {
        self.replicated.insert(G::TYPE_ID);
        self
    }

    /// Whether a grain type keeps its records in replica groups.
    #[must_use]
    pub fn replicates(&self) -> bool {
        !self.replicated.is_empty()
    }

    /// Keep the records of the replicated grain types in `groups`; [`Server`](crate::Server) passes its
    /// node's replica groups.
    #[must_use]
    pub fn replica_groups(mut self, groups: Arc<dyn GrainStorage>) -> Self {
        self.groups = Some(groups);
        self
    }

    /// Place grains of [`Placement::PreferLocal`] types only once `wait` has passed since a
    /// shard's Epoch changed, and only once the control state lists `incarnation` for this
    /// node (issue #127); see [`Placements`]. [`Server`](crate::Server) sets both: `wait` to its Lease
    /// plus drift, and commits [`Command::Renew`] with a fresh `incarnation` at every
    /// start. A node built otherwise that holds a Lease and can restart under the same id
    /// must do the same; without this call it waits for nothing.
    ///
    /// [`Command::Renew`]: raftor_domain::control::Command::Renew
    #[must_use]
    pub fn placement(mut self, wait: Duration, incarnation: u64) -> Self {
        self.placement_wait = wait;
        self.incarnation = Some(incarnation);
        self
    }

    /// Keep at most `cap` exact floors of grains this node gave up as a host, instead of
    /// [`raftor_routing::FLOORS`], before folding them into one watermark per assignment
    /// Epoch (issue #141); see [`Placements::floors`]. A lower cap uses less memory, but
    /// refuses more live placements, each of which costs its caller one more round trip to
    /// the owner. Tests use it to reach those refusals.
    #[must_use]
    pub fn placement_floors(mut self, cap: usize) -> Self {
        self.placement_floors = Some(cap);
        self
    }

    /// Panic on settings that do not fit together; see [`NodeBuilder::build`].
    fn check(&self) {
        assert!(
            self.placement_wait < self.config.call_timeout,
            "the placement wait {:?} is not below the call timeout {:?}",
            self.placement_wait,
            self.config.call_timeout
        );
        assert!(
            self.replicated.is_empty() || self.groups.is_some(),
            "grain types keep their records in replica groups, but the node has none"
        );
        if let Some(cluster) = &self.cluster {
            let members = cluster.view.current().members().count();
            assert!(
                members <= 1 || !self.single_node_only(),
                "storage that keeps state on one node runs in a cluster of {members} nodes \
                 (ADR 0007)"
            );
        }
    }

    /// Build the node. Must run inside a tokio runtime with the time driver enabled.
    ///
    /// # Panics
    ///
    /// Panics if two registered grain types share a type id or an interface id, or if the
    /// storage keeps state on one node, such as [`FjallStorage`](crate::FjallStorage), and the cluster's control
    /// view already names more than one member (ADR 0007), or if the placement wait
    /// ([`NodeBuilder::placement`]) is not below the call timeout, so that a call to a grain
    /// being placed would time out before it is placed, or if a grain type is replicated
    /// ([`NodeBuilder::replicate`]) and no replica groups are set.
    #[must_use]
    pub fn build(self) -> Node {
        self.check();
        let single_node = self.single_node_only();

        let runtime = self
            .runtime
            .unwrap_or_else(|| Arc::new(TokioRuntime::new()));
        let (storage, reminders) = if let Some(storage) = self.storage {
            (storage, self.reminders)
        } else {
            let memory = Arc::new(MemoryStorage::new());
            let reminders = self.reminders.unwrap_or_else(|| memory.clone());
            let storage: Arc<dyn GrainStorage> = memory;
            (storage, Some(reminders))
        };
        let storage: Arc<dyn GrainStorage> = match self.groups {
            Some(groups) => Arc::new(raftor_replica::Tiered::new(
                self.replicated,
                groups,
                storage,
            )),
            None => storage,
        };
        let mut builder = HostBuilder::new(runtime.clone(), storage).config(self.config);
        if let Some(reminders) = reminders {
            builder = builder.reminders(reminders);
        }
        if let Some(lease) = self.lease {
            builder = builder.lease(lease);
        }
        let (mut inbound, mut routes) = (None, None);
        if let Some(cluster) = &self.cluster {
            let placements = Placements::new(
                self.placements,
                self.placement_wait,
                self.incarnation,
                runtime.clone(),
            )
            .floors(self.placement_floors.unwrap_or(raftor_routing::FLOORS));
            let (receiving, sending) =
                wire_cluster(cluster, placements, self.config.call_timeout, &runtime);
            builder = builder.remote(sending.outbound.clone());
            (inbound, routes) = (Some(receiving), Some(sending));
        }

        let host = self
            .grains
            .into_iter()
            .fold(builder, |builder, register| register(builder))
            .build();
        let following = match (&self.cluster, inbound) {
            (Some(cluster), Some(wired)) => {
                Some(attach(cluster, &host, wired, single_node, &*runtime))
            }
            _ => None,
        };

        Node {
            host,
            routes,
            _following: following,
        }
    }
}

/// Serve calls arriving for `cluster` on `host`, through the routing that
/// [`wire_cluster`] made, and follow the routes as the control state changes, on a task of
/// `runtime`, until the returned sender drops. With `single_node`, the node's storage keeps
/// state on it only, and its network refuses other nodes' joins (ADR 0007).
fn attach(
    cluster: &Cluster,
    host: &Arc<Host>,
    (inbound, loopback, router): (Inbound, Arc<Loopback>, Router),
    single_node: bool,
    runtime: &dyn raftor_rt::Runtime,
) -> Arc<tokio::sync::oneshot::Sender<()>> {
    loopback.attach(host, inbound.clone());
    let view = Arc::clone(&cluster.view);
    cluster
        .network
        .attach(cluster.id, host, inbound, view, single_node);
    let follow = follow_routes(
        Arc::downgrade(host),
        Arc::clone(&cluster.view),
        router,
        cluster.id,
    );
    let (stop, stopped) = tokio::sync::oneshot::channel();
    runtime.spawn(Box::pin(async move {
        tokio::select! {
            () = follow => {}
            _ = stopped => {}
        }
    }));

    Arc::new(stop)
}

/// The routing of node `cluster` by `placements`: what admits calls from other nodes,
/// the loopback that carries calls to this node, and the router, then how its own calls go
/// out, within `call_timeout` on `runtime`.
fn wire_cluster(
    cluster: &Cluster,
    placements: Placements,
    call_timeout: Duration,
    runtime: &RuntimeRef,
) -> ((Inbound, Arc<Loopback>, Router), gateway::Routes) {
    let router = Router::placing(Arc::clone(&cluster.view), placements);
    let transport = Arc::new(Loopback::new(cluster.id, cluster.network.transport()));
    let carrier: Arc<dyn raftor_domain::remote::Transport> = transport.clone();
    let receiver = Inbound::new(router.clone(), cluster.id, runtime.clone()).migrating(&carrier);
    let outbound = Arc::new(Outbound::new(router.clone(), cluster.id, carrier));
    let going = gateway::Routes {
        outbound,
        call_timeout,
        runtime: runtime.clone(),
        view: Arc::clone(&cluster.view),
    };

    ((receiver, transport, router), going)
}

/// Whenever the routes in `view` change, note the change for placement as node `local`
/// ([`Router::observe`]) and retire the activations of grains `host` no longer serves, such
/// as when a Handoff of their shard begins, for as long as the host exists.
async fn follow_routes(
    host: Weak<Host>,
    view: Arc<dyn ControlView>,
    router: Router,
    local: NodeId,
) {
    router.observe(local);
    let mut seen = view.current().last_applied();
    loop {
        seen = view.applied_past(seen).await.last_applied();
        let Some(host) = host.upgrade() else { return };
        router.observe(local);
        host.retire_moved();
    }
}
