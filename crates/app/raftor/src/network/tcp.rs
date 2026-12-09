//! [`TcpNetwork`]: grain calls and the control plane between processes over TCP (ADR 0009).
//!
//! Each connection is protected by the node's [`Security`] mode, then opens with the
//! handshake, then carries either pipelined grain calls ([`raftor_transport`]) or the
//! control plane's RPCs ([`crate::RaftNetwork`], membership):
//!
//! ```mermaid
//! sequenceDiagram
//!     participant C as Caller node
//!     participant O as Owner node
//!     C->>O: TCP connect
//!     C->>O: TLS (mutual) unless mesh or insecure_dev
//!     C->>O: Hello (grain or cluster traffic)
//!     O-->>C: Hello
//!     Note over C: checks the owner's node id
//!     C->>O: Call (pipelined, many in flight)
//!     O-->>C: Answer
//! ```

mod membership;
#[cfg(feature = "quic")]
mod quic;
mod replica;
mod setup;
pub mod socket;

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::Weak;
use std::time::Duration;

use raftor_activation::Host;
use raftor_control::ControlConfig;
use raftor_control::RaftControlNode;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::GrainTypeId;
use raftor_domain::Uuid;
use raftor_domain::control::ControlView;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_domain::remote::Transport;
use raftor_routing::Inbound;
use raftor_rt::Instant;
use raftor_rt::MonotonicClock as _;
use raftor_rt::Runtime as _;
use raftor_rt::TokioRuntime;
use raftor_transport::Client;
use raftor_transport::Hello;
use raftor_transport::PROTOCOL;
use raftor_transport::TraceContext;
use raftor_transport::TrafficKind;
use raftor_transport::security::Security;
use raftor_transport::security::Stream;
use tokio::sync::Semaphore;
use tokio::sync::watch;
use tracing::Instrument as _;

pub use self::socket::Listener;
use crate::network::raft::ClusterPeer;
use crate::network::raft::Dial;
use crate::network::raft::ReplicaService;
use crate::network::raft::serve_control;

/// The first pause after a failed accept.
const ACCEPT_PAUSE_MIN: Duration = Duration::from_millis(10);

/// The longest pause between failed accepts.
const ACCEPT_PAUSE_MAX: Duration = Duration::from_secs(1);

/// Where node `id` listens (`host:port`), if this node knows; the host part is also the
/// name its TLS certificate must carry. A running cluster answers from its Raft
/// membership.
pub type AddressBook = Arc<dyn Fn(NodeId) -> Option<String> + Send + Sync>;

/// Grain calls and control-plane RPCs between nodes over TCP.
///
/// Calls to a node go over one connection, opened on the first call and kept; one that
/// ended is replaced on the next call. A node serves calls with [`TcpNetwork::serve`].
///
/// Unlike on [`MemoryNetwork`](crate::MemoryNetwork), a caller that stops waiting does
/// not cancel the turn on the other node: the call runs there to its end, and its answer
/// is dropped.
///
/// The node states the Cluster Id of its control view in every handshake, or none while
/// it belongs to no cluster yet (ADR 0009). Such a fresh node reaches members only for
/// cluster traffic, and of the control plane's RPCs it may only ask for the Cluster Id
/// and to join.
#[derive(Clone)]
pub struct TcpNetwork {
    /// What the clones share.
    shared: Arc<Shared>,
}

/// The state of a [`TcpNetwork`].
struct Shared {
    /// How connections are protected.
    security: Security,
    /// Where the other nodes listen.
    addresses: AddressBook,
    /// The connection to each node, once opened; each behind its own lock, so a slow
    /// connect to one node does not hold up calls to the others. Calls to the same node
    /// wait for its connect, so one connect runs per node at a time; an unreachable node
    /// holds them up to the setup timeout, within their own call timeouts.
    clients: Mutex<HashMap<NodeId, Arc<tokio::sync::Mutex<Slot>>>>,
    /// The node this network serves, once it is built.
    local: OnceLock<Local>,
    /// Serves connections for cluster traffic, once the control plane runs; without it
    /// they are refused.
    cluster_traffic: OnceLock<ClusterTraffic>,
    /// Where this node serves grain calls, once it serves them on a port of their own.
    grain_address: OnceLock<String>,
    /// Answers replica groups' requests, once the node runs its groups.
    replicas: OnceLock<ReplicaService>,
    /// Runs the tasks of connections.
    runtime: Arc<TokioRuntime>,
}

/// How long calls to a node fail at once after a connect to it failed, at first; each
/// further failure doubles it, up to [`BACKOFF_MAX`] (issue #124).
const BACKOFF: Duration = Duration::from_millis(100);

/// The longest a node counts as unreachable after a failed connect. Short, since a node
/// that restarts is reachable again at once; the Lease, not this, decides ownership.
const BACKOFF_MAX: Duration = Duration::from_secs(1);

/// The connection to one node, and whether it was unreachable lately.
#[derive(Default)]
struct Slot {
    /// The connection, once opened.
    client: Option<Client>,
    /// When a connect last failed and the back-off since, during which calls fail at once
    /// without connecting. Calls queued behind a failing connect fail fast this way,
    /// instead of each waiting out a setup timeout of its own.
    down: Option<(Instant, Duration)>,
}

/// Serves one connection of cluster traffic from a peer, past its handshake, until it ends.
type ClusterTraffic =
    Arc<dyn Fn(Box<dyn Stream>, ClusterPeer) -> BoxFuture<'static, io::Result<()>> + Send + Sync>;

/// The node that serves calls arriving over a [`TcpNetwork`].
struct Local {
    /// Its id.
    id: NodeId,
    /// Its activations; dead once the node is dropped.
    host: Weak<Host>,
    /// Its check of incoming routes.
    inbound: Inbound,
    /// Its view of the control state, for the Cluster Id it states.
    view: Arc<dyn ControlView>,
    /// The grain types it registered.
    grain_types: BTreeSet<GrainTypeId>,
    /// Whether its grain storage keeps state on this node only, so that it admits no other
    /// member (ADR 0007).
    single_node: bool,
}

impl Local {
    /// What the node says about itself on a connection for `kind` traffic.
    fn hello(&self, kind: TrafficKind) -> Hello {
        Hello {
            protocol: PROTOCOL,
            cluster: self.view.current().cluster_id().unwrap_or_else(Uuid::nil),
            node: self.id,
            kind,
            grain_types: self.grain_types.clone(),
        }
    }
}

impl TcpNetwork {
    /// A network whose other nodes listen where `addresses` says, with connections
    /// protected by `security`.
    #[must_use]
    pub fn new(security: Security, addresses: AddressBook) -> Self {
        let shared = Shared {
            security,
            addresses,
            clients: Mutex::default(),
            local: OnceLock::new(),
            cluster_traffic: OnceLock::new(),
            grain_address: OnceLock::new(),
            replicas: OnceLock::new(),
            runtime: Arc::new(TokioRuntime::new()),
        };

        Self {
            shared: Arc::new(shared),
        }
    }

    /// A network whose other nodes listen at the fixed `addresses`.
    #[must_use]
    pub fn with_addresses(security: Security, addresses: HashMap<NodeId, String>) -> Self {
        Self::new(
            security,
            Arc::new(move |node| addresses.get(&node).cloned()),
        )
    }

    /// Serve calls arriving on `listener` until the returned future is dropped, which
    /// closes every connection it accepted. A connection that arrives before the node is
    /// built is refused. After a failed accept, such as when the process is out of file
    /// descriptors, the next one waits, from 10 ms doubling up to one second.
    pub async fn serve(&self, listener: impl Into<Listener>) {
        self.listen(listener.into(), None).await;
    }

    /// Serve only `kind` traffic arriving on `listener`, as [`TcpNetwork::serve`] does
    /// both: for cluster and grain traffic on separate ports (ADR 0009). A connection that
    /// asks for the other kind is refused after its handshake. A node that serves grain
    /// calls apart says where with [`TcpNetwork::advertise_grain`].
    pub async fn serve_only(&self, listener: impl Into<Listener>, kind: TrafficKind) {
        self.listen(listener.into(), Some(kind)).await;
    }

    /// Tell the other nodes that this node serves grain calls at `address`, when that is
    /// not the address in its membership entry. Set once, before the node joins.
    pub fn advertise_grain(&self, address: String) {
        if self.shared.grain_address.set(address).is_err() {
            tracing::warn!("a TCP network advertises one grain address; ignored another");
        }
    }

    /// Accept connections on `listener`, for `only` that kind of traffic if given.
    async fn listen(&self, listener: Listener, only: Option<TrafficKind>) {
        // Dropping `open` with this future ends every connection task, which watch it.
        let (_open, closed) = watch::channel(());
        if let Err(error) = listener.serve_with(&self.shared.security) {
            tracing::error!(%error, "the listener cannot serve");
            return;
        }

        let setting_up = Arc::new(Semaphore::new(setup::MAX_SETTING_UP));
        let mut pause = ACCEPT_PAUSE_MIN;
        loop {
            match listener.accept().await {
                Ok(incoming) => {
                    pause = ACCEPT_PAUSE_MIN;
                    let Ok(permit) = Arc::clone(&setting_up).try_acquire_owned() else {
                        tracing::warn!(
                            limit = setup::MAX_SETTING_UP,
                            "too many connections setting up, connection closed"
                        );
                        continue;
                    };
                    let shared = Arc::clone(&self.shared);
                    let connection = shared.connection(incoming, closed.clone(), only, permit);
                    self.shared.runtime.spawn(Box::pin(connection));
                }
                Err(error) => {
                    tracing::warn!(%error, ?pause, "accepting a connection failed");
                    self.shared.runtime.sleep(pause).await;
                    pause = pause.saturating_mul(2).min(ACCEPT_PAUSE_MAX);
                }
            }
        }
    }

    /// Answer cluster traffic with `control`: Raft's RPCs and membership's. Set once;
    /// until then such connections are refused.
    pub fn serve_control<C: ControlConfig>(&self, control: Arc<RaftControlNode<C>>) {
        // Weak: the closure lives in `shared`, which must not keep itself alive.
        let shared = Arc::downgrade(&self.shared);
        let traffic: ClusterTraffic = Arc::new(move |stream, peer| {
            let shared = shared.upgrade();
            let grain_address = shared
                .as_ref()
                .and_then(|shared| shared.grain_address.get().cloned());
            let host = shared
                .as_ref()
                .and_then(|shared| Some(shared.local.get()?.host.clone()));
            let replicas = shared
                .as_ref()
                .and_then(|shared| shared.replicas.get().cloned());
            let single_node = shared
                .as_ref()
                .and_then(|shared| shared.local.get())
                .is_some_and(|local| local.single_node);
            Box::pin(serve_control(
                stream,
                Arc::clone(&control),
                peer,
                grain_address,
                host,
                replicas,
                single_node,
            ))
        });
        if self.shared.cluster_traffic.set(traffic).is_err() {
            tracing::warn!("a TCP network serves one control plane; ignored another");
        }
    }

    /// Opens Raft connections for [`RaftNetwork`](crate::RaftNetwork): to the address of
    /// a node's membership entry, with the host part of it as the TLS name, for cluster
    /// traffic, and only to the node that the entry names.
    #[must_use]
    pub fn raft_dial(&self) -> Dial {
        let shared = Arc::clone(&self.shared);
        Arc::new(move |target, address| {
            let shared = Arc::clone(&shared);
            Box::pin(async move {
                let opening = shared.dial(Some(NodeId(target)), &address, TrafficKind::Cluster);
                shared
                    .within_setup(opening)
                    .await
                    .map(|connected| connected.stream)
            })
        })
    }

    /// Serve calls for node `id` on `host`, admitting them with `inbound`, and state the
    /// Cluster Id that `view` holds; refuse other nodes' joins if `single_node`, its
    /// storage keeping state on this node only. A node is attached once, when it is built.
    pub(crate) fn attach(
        &self,
        id: NodeId,
        host: &Arc<Host>,
        inbound: Inbound,
        view: Arc<dyn ControlView>,
        single_node: bool,
    ) {
        let local = Local {
            id,
            host: Arc::downgrade(host),
            inbound,
            view,
            grain_types: host.grain_types(),
            single_node,
        };

        if self.shared.local.set(local).is_err() {
            tracing::warn!(
                node = id.0,
                "a TCP network serves one node; ignored another"
            );
        }
    }
}

impl Transport for TcpNetwork {
    /// [`CallError::Unavailable`] when node `to` is unknown, cannot be reached, refuses the
    /// handshake, or the connection ends before the answer; the next call connects again.
    fn send(
        &self,
        to: NodeId,
        request: Request,
    ) -> BoxFuture<'static, Result<Response, CallError>> {
        let shared = Arc::clone(&self.shared);
        let span = tracing::debug_span!("call", to = to.0);
        let call = async move {
            let slot = shared.slot(to);
            let client = shared.client(to, &slot).await?;
            let trace = raftor_telemetry::current_context().map(|context| TraceContext {
                trace_id: context.trace_id,
                span_id: context.span_id,
                flags: context.flags,
            });
            let answer = client.call(request, trace).await;
            if answer == Err(CallError::Unavailable) {
                // The connection ended: forget it, so the next call opens a new one, unless
                // another call already replaced it. The call itself is not retried, since
                // it may have run.
                let mut slot = slot.lock().await;
                if slot
                    .client
                    .as_ref()
                    .is_some_and(|current| current.same(&client))
                {
                    slot.client = None;
                }
            }

            answer
        };
        Box::pin(call.instrument(span))
    }
}

impl Shared {
    /// The connection slot of node `to`.
    fn slot(&self, to: NodeId) -> Arc<tokio::sync::Mutex<Slot>> {
        let mut clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(clients.entry(to).or_default())
    }

    /// The connection to node `to` in `slot`, opened if there is none.
    async fn client(
        &self,
        to: NodeId,
        slot: &tokio::sync::Mutex<Slot>,
    ) -> Result<Client, CallError> {
        let mut slot = slot.lock().await;
        if let Some(client) = slot.client.as_ref() {
            return Ok(client.clone());
        }
        if slot.down.is_some_and(|(failed, backoff)| {
            self.runtime.read().saturating_duration_since(failed) < backoff
        }) {
            return Err(CallError::Unavailable);
        }

        let client = match self.within_setup(self.open(to)).await {
            Ok(client) => client,
            Err(error) => {
                let backoff = slot
                    .down
                    .map_or(BACKOFF, |(_, last)| last.saturating_mul(2).min(BACKOFF_MAX));
                tracing::debug!(node = to.0, %error, ?backoff, "connecting failed");
                slot.down = Some((self.runtime.read(), backoff));
                return Err(CallError::Unavailable);
            }
        };

        *slot = Slot {
            client: Some(client.clone()),
            down: None,
        };
        Ok(client)
    }

    /// Open a connection for grain calls to node `to`: at the grain address the node gives,
    /// when it serves grain calls on a port of their own, else at its address in the book.
    ///
    /// # Errors
    ///
    /// As [`Shared::dial`]; also fails when the book has no address for `to`.
    async fn open(&self, to: NodeId) -> io::Result<Client> {
        let address = (self.addresses)(to).ok_or_else(|| setup::refused("the node is unknown"))?;
        let address = self.grain_address_of(to, &address).await.unwrap_or(address);
        let connected = self.dial(Some(to), &address, TrafficKind::Grain).await?;

        Ok(match connected.streams {
            Some(streams) => Client::per_call(streams),
            None => Client::new(connected.stream, &*self.runtime),
        })
    }
}
