//! Orleans-style virtual actors for Rust.
//!
//! A grain is addressed by its id, activated on its first call and deactivated when idle.
//! Its methods run as turns: `&mut self` methods as exclusive turns, `&self` methods as shared
//! turns that may overlap each other (ADR 0005). State changes are staged and committed at
//! the end of the turn, and the reply is held until that commit succeeds (ADRs 0004, 0006).
//!
//! # Examples
//!
//! ```
//! use raftor::{ExclusiveContext, Node, SharedContext};
//!
//! #[derive(Default, raftor::Message)]
//! pub struct CounterState {
//!     #[id(1)]
//!     count: u64,
//! }
//!
//! #[derive(Default)]
//! pub struct Counter;
//!
//! #[raftor::grain(type_id = 1, state = CounterState)]
//! impl Counter {
//!     #[method(id = 1)]
//!     fn add(&mut self, ctx: &mut ExclusiveContext<'_, Self>, n: u64) -> u64 {
//!         ctx.state_mut().count += n;
//!         ctx.state().count
//!     }
//!
//!     #[method(id = 2)]
//!     fn get(&self, ctx: &SharedContext<'_, Self>) -> u64 {
//!         ctx.state().count
//!     }
//! }
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let node = Node::builder().grain::<Counter>().build();
//! let counter: CounterRef = node.get(7);
//!
//! assert_eq!(counter.add(2).await, Ok(2));
//! assert_eq!(counter.get().await, Ok(2));
//! # }
//! ```
//!
//! # `#[grain]`
//!
//! `#[raftor::grain(type_id = n, interface = n, version = n, min_version = n, state = Type,
//! parallel, unconfirmed, local, prefer_local, immovable)]` goes on the grain type's inherent `impl` block. Only
//! `type_id` is required; `interface` defaults to `type_id`, `version` to 1, `min_version`
//! to `version` and `state` to `()`. The type accepts calls of versions
//! `min_version..=version`, so a new build that keeps an old version's methods serves its
//! callers during a rolling upgrade (ADR 0008). The type id and interface id
//! [`session::SESSION_TYPE_ID`] are reserved for the built-in [`session::Session`].
//!
//! Every function below may be `fn` or `async fn`; a turn that awaits nothing need not be
//! `async`.
//!
//! - `#[method(id = n)] fn name(&mut self | &self, ctx, args…) -> T` is callable
//!   through the generated `<Name>Ref` proxy, which returns `Result<T, CallError>`. A method
//!   returning `Result<T, E>` yields `Result<T, CallError<E>>` with `E` passed through as
//!   [`CallError::Application`]. Exclusive methods take `&mut ExclusiveContext<'_, Self>`,
//!   shared methods `&SharedContext<'_, Self>`. Arguments are owned and moved, never
//!   serialized, on a local call. A call from another node is encoded: every argument,
//!   the result and the error type must be codec values (`#[derive(raftor::Message)]`
//!   structs and enums, integers, `bool`, `String`, `()`), unless the grain is `local`.
//! - `#[method(id = n, one_way)] fn name(&mut self | &self, ctx, args…)` returns nothing.
//!   Its proxy method queues the message and returns `Result<(), CallError>` at once. Sent
//!   through a reference taken from an exclusive turn's context, the message waits for that
//!   turn's commit point (output gate) and is discarded if the turn is poisoned.
//! - `#[timer] fn name(&mut self, ctx, name: &'static str)` runs for every timer the
//!   grain registered with [`ExclusiveContext::register_timer`].
//! - `#[reminder] fn name(&mut self, ctx, name: &str, missed: u64)` runs for every durable
//!   reminder the grain registered with [`ExclusiveContext::register_reminder`]; `missed`
//!   counts the ticks that an outage skipped.
//! - `#[activate] fn name(&mut self, ctx) -> Result<(), String>` runs once the state is
//!   loaded; an error or panic fails the activation.
//! - `#[dehydrate] fn name(&mut self) -> Vec<u8>` runs when the activation moves to another
//!   node ([`Node::migrate`]), after its queued turns; the bytes, its migration context,
//!   carry in-memory data that is not in the state. A panic loses the context.
//! - `#[rehydrate] fn name(&mut self, context: &[u8])` takes that context on the node the
//!   grain moved to, before `#[activate]`; a panic loses the context, and the grain starts
//!   from its persisted state. Neither hook may be `async`.
//! - `parallel` runs shared turns as parallel tasks instead of interleaving them on the
//!   activation's task.
//! - `unconfirmed` turns the output gate off: replies and one-way messages leave before the
//!   turn's commit, so a caller may see an effect that a failed commit then undoes.
//! - `local` keeps every call on its node: arguments and results need not be codec values,
//!   and a call from another node fails with [`CallError::Unavailable`].
//! - `prefer_local` activates the grain on the node of the call that activates it, as its
//!   Shard Owner places it ([`Placement::PreferLocal`]); the owner can move it later
//!   ([`Node::migrate`]). Not with `local`.
//! - `least_loaded` activates the grain on the active node that its Shard Owner placed the
//!   fewest grains on ([`Placement::LeastLoaded`]); otherwise as `prefer_local`, and not
//!   with it.
//! - `immovable` keeps a `prefer_local` or `least_loaded` grain where it was placed: the
//!   owner refuses to migrate it.
//!
//! The grain type must be `Default + Send + Sync + 'static`. `<Name>Request` and `<Name>Ref`
//! are `pub`, so argument, return and error types must be visible wherever the grain is.
//!
//! # `#[interface]` and `implements`
//!
//! A grain that declares its methods with ids, as above, is its own interface: whoever
//! calls it links its implementation. To call a grain type without it, declare the
//! interface as a trait, usually in a crate of its own that servers, clients and calling
//! grains share:
//!
//! ```
//! #[raftor::interface(id = 0x1001, version = 1, grain = 1)]
//! pub trait Counter {
//!     /// Add `amount` and return the sum.
//!     #[method(id = 1)]
//!     fn add(&self, amount: u64) -> u64;
//! }
//! ```
//!
//! `#[raftor::interface(id = n, version = n, grain = n, local)]` takes the interface id,
//! its version (1 by default), the grain type id its calls go to, and `local` as above.
//! Methods take `&self`, owned arguments and no context, and carry `#[method(id = n)]` or
//! `#[method(id = n, one_way)]`. The trait becomes `<Trait>Request` and `<Trait>Ref`, with
//! the trait's visibility; it is not itself implemented.
//!
//! The grain implements it with `#[raftor::grain(implements = path::Trait, …)]` on its
//! `impl` block. Its methods carry a bare `#[method]` and are bound by name; each takes the
//! context of the turn kind it picks, and arguments of the interface's types in the
//! interface's order. A missing method, an extra one, or another argument or reply type
//! does not compile. The grain takes the interface's ids, version and `local`, and accepts
//! `type_id` (checked against the interface's `grain`), `min_version`, `state` and the
//! other flags. [`Node::get`], [`Client::get`] and the contexts' `get` hand out
//! `<Trait>Ref` alike; a client registers nothing.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;

pub use raftor_activation::Config;
pub use raftor_activation::ExclusiveContext;
pub use raftor_activation::FencingToken;
pub use raftor_activation::GrainKind;
pub use raftor_activation::Host;
pub use raftor_activation::MemoryStorage;
pub use raftor_activation::Reference;
pub use raftor_activation::SharedContext;
pub use raftor_domain::BoxFuture;
pub use raftor_domain::CallError;
pub use raftor_domain::Epoch;
pub use raftor_domain::Etag;
pub use raftor_domain::GrainId;
pub use raftor_domain::GrainKey;
pub use raftor_domain::GrainStorage;
pub use raftor_domain::GrainTypeId;
pub use raftor_domain::InterfaceId;
pub use raftor_domain::MethodId;
pub use raftor_domain::StorageError;
pub use raftor_domain::Uuid;
pub use raftor_domain::control::CodeDigest;
pub use raftor_domain::control::ControlView;
pub use raftor_domain::control::NodeId;
pub use raftor_domain::control::Versions;
pub use raftor_domain::lease::Lease;
pub use raftor_domain::quarantine;
pub use raftor_domain::reminder;
pub use raftor_domain::reminder::ReminderStorage;
pub use raftor_domain::remote::Placement;
pub use raftor_domain::remote::RemoteCall;
pub use raftor_domain::storage::Stored;
pub use raftor_macros::Message;
pub use raftor_macros::grain;
pub use raftor_macros::interface;
pub use raftor_rt::Runtime;
pub use raftor_rt::RuntimeRef;
pub use raftor_rt::SimRuntime;
pub use raftor_rt::TokioRuntime;
pub use raftor_storage::FjallStorage;
#[cfg(feature = "postgres")]
pub use raftor_storage_postgres::PostgresStorage;

use raftor_activation::Grain;
use raftor_activation::HostBuilder;
use raftor_routing::Inbound;
use raftor_routing::Outbound;
use raftor_routing::Placements;
use raftor_routing::Router;

pub use crate::client::Client;
pub use crate::client::ClientBuilder;
pub use crate::gateway::CLIENT_IN_FLIGHT;
pub use crate::gateway::MAX_CLIENTS;
pub use crate::gateway::SETUP_LIMIT;
pub use crate::network::AddressBook;
pub use crate::network::Dial;
pub use crate::network::Listener;
use crate::network::Loopback;
pub use crate::network::MemoryNetwork;
pub use crate::network::Network;
pub use crate::network::RaftConnection;
pub use crate::network::RaftNetwork;
pub use crate::network::TcpNetwork;
pub use crate::server::ConfigError;
pub use crate::server::Server;
pub use crate::server::ServerConfig;
pub use crate::server::ServerError;
pub use crate::server::membership_addresses;
pub use raftor_transport::TrafficKind;
pub use raftor_transport::security;

// The grain macros name `::raftor`, which the built-in session grain needs here too.
extern crate self as raftor;

mod client;
mod gateway;
mod network;
mod server;
pub mod session;
#[cfg(feature = "wasm")]
pub mod wasm;

/// One Raftor node: hosts every registered grain type's activations.
#[derive(Clone)]
pub struct Node {
    /// The activations.
    host: Arc<Host>,
    /// How the node routes calls to other nodes; `None` for a node without a cluster.
    routes: Option<gateway::Routes>,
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

    /// Serve [`Client`]s that are not members on `listener`, protected by `security`, for
    /// as long as the listener accepts (issue #125): the node is their gateway, and routes
    /// their calls as it routes its own. See [`security::GatewaySecurity`] for who may
    /// connect, and [`MAX_CLIENTS`], [`CLIENT_IN_FLIGHT`] and [`SETUP_LIMIT`] for the
    /// bounds. A node without a cluster serves none and returns at once.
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
    /// ([`__private::wire::decode_reply`]). The call goes to the node that runs the grain,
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

    /// Run `call`, which another node encoded ([`__private::wire`]), here, and return its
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
    /// The replica groups that keep them; [`Server`] sets them.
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
    /// [`SimRuntime`].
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

    /// Whether the storage set keeps state on this node only, such as [`FjallStorage`],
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

    /// Keep the records of the replicated grain types in `groups`; [`Server`] passes its
    /// node's replica groups.
    #[must_use]
    pub fn replica_groups(mut self, groups: Arc<dyn GrainStorage>) -> Self {
        self.groups = Some(groups);
        self
    }

    /// Place grains of [`Placement::PreferLocal`] types only once `wait` has passed since a
    /// shard's Epoch changed, and only once the control state lists `incarnation` for this
    /// node (issue #127); see [`Placements`]. [`Server`] sets both: `wait` to its Lease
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
    /// storage keeps state on one node, such as [`FjallStorage`], and the cluster's control
    /// view already names more than one member (ADR 0007), or if the placement wait
    /// ([`NodeBuilder::placement`]) is not below the call timeout, so that a call to a grain
    /// being placed would time out before it is placed, or if a grain type is replicated
    /// ([`NodeBuilder::replicate`]) and no replica groups are set.
    #[must_use]
    pub fn build(self) -> Node {
        self.check();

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
        if let (Some(cluster), Some((inbound, loopback, router))) = (&self.cluster, inbound) {
            loopback.attach(&host, inbound.clone());
            cluster
                .network
                .attach(cluster.id, &host, inbound, Arc::clone(&cluster.view));
            let follow = follow_routes(
                Arc::downgrade(&host),
                Arc::clone(&cluster.view),
                router,
                cluster.id,
            );
            runtime.spawn(Box::pin(follow));
        }

        Node { host, routes }
    }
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

/// What generated code refers to. Not part of the public API.
#[doc(hidden)]
pub mod __private {
    pub use raftor_activation::ExclusiveContext;
    pub use raftor_activation::Grain;
    pub use raftor_activation::GrainRef;
    pub use raftor_activation::Reference;
    pub use raftor_activation::Replier;
    pub use raftor_activation::Reply;
    pub use raftor_activation::SharedContext;
    pub use raftor_activation::reply;
    pub use raftor_activation::reply_ok;
    pub use raftor_activation::wire;
    pub use raftor_codec as codec;
    pub use raftor_domain::BoxFuture;
    pub use raftor_domain::CallError;
    pub use raftor_domain::GrainId;
    pub use raftor_domain::GrainTypeId;
    pub use raftor_domain::InterfaceId;
    pub use raftor_domain::MethodId;
    pub use raftor_domain::TurnKind;
    pub use raftor_domain::remote::Placement;
}
