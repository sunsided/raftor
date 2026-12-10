//! How nodes reach each other's grains: [`MemoryNetwork`] inside one process (ROADMAP
//! step 4), [`TcpNetwork`] between processes (ADR 0009).

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::Weak;

use raftor_activation::Host;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::control::ControlView;
use raftor_domain::control::NodeId;
use raftor_domain::remote::MIGRATED;
use raftor_domain::remote::Op;
use raftor_domain::remote::REFUSED;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_domain::remote::Transport;
use raftor_routing::Inbound;

pub use crate::network::raft::Dial;
pub use crate::network::raft::RaftConnection;
pub use crate::network::raft::RaftNetwork;
pub use crate::network::tcp::AddressBook;
pub use crate::network::tcp::Listener;
pub use crate::network::tcp::TcpNetwork;

mod raft;
mod tcp;

/// An in-process network: nodes built with the same network reach each other's grains.
///
/// Calls cross it as encoded bytes, as they will over TCP. A node runs a request only if
/// its route is current there ([`Inbound`]). Dropping a call in flight drops the
/// receiver's side too, which cancels the turn.
///
/// # Examples
///
/// See [`NodeBuilder::cluster`](crate::NodeBuilder::cluster).
#[derive(Clone, Default)]
pub struct MemoryNetwork {
    /// The nodes on the network, by id. A node that was dropped leaves a dead entry.
    nodes: Arc<Mutex<HashMap<NodeId, Entry>>>,
}

/// One node on the network.
#[derive(Clone)]
struct Entry {
    /// Its activations; dead once the node is dropped.
    host: Weak<Host>,
    /// Its check of incoming routes.
    inbound: Inbound,
}

impl MemoryNetwork {
    /// An empty network.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Put `host` on the network as node `id`, admitting requests with `inbound`, replacing
    /// any node of that id.
    pub(crate) fn attach(&self, id: NodeId, host: &Arc<Host>, inbound: Inbound) {
        let host = Arc::downgrade(host);
        self.lock().insert(id, Entry { host, inbound });
    }

    /// The node map. A panic while it was held cannot leave it half-changed, so a poisoned
    /// lock is used as is.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<NodeId, Entry>> {
        self.nodes.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Transport for MemoryNetwork {
    /// [`CallError::Unavailable`] when no live node `to` is on the network.
    fn send(
        &self,
        to: NodeId,
        request: Request,
    ) -> BoxFuture<'static, Result<Response, CallError>> {
        let entry = self.lock().get(&to).cloned();
        let Some((host, inbound)) = entry.and_then(|e| Some((e.host.upgrade()?, e.inbound))) else {
            return Box::pin(std::future::ready(Err(CallError::Unavailable)));
        };

        Box::pin(async move { Ok(receive(&host, &inbound, request).await) })
    }
}

/// A [`Transport`] that hands requests to this node itself to its own host, without the
/// network: an owner placing a grain on itself, or a caller sent back to itself (issue
/// #127). Requests to other nodes go over the network.
pub(crate) struct Loopback {
    /// This node.
    local: NodeId,
    /// The network, for every other node.
    network: Arc<dyn Transport>,
    /// This node's host and its check, set once the host is built.
    here: OnceLock<(Weak<Host>, Inbound)>,
}

impl Loopback {
    /// Requests from node `local`, to others over `network`.
    pub(crate) fn new(local: NodeId, network: Arc<dyn Transport>) -> Self {
        Self {
            local,
            network,
            here: OnceLock::new(),
        }
    }

    /// Run requests to this node on `host`, admitted by `inbound`.
    pub(crate) fn attach(&self, host: &Arc<Host>, inbound: Inbound) {
        self.here.get_or_init(|| (Arc::downgrade(host), inbound));
    }
}

impl Transport for Loopback {
    /// [`CallError::Unavailable`] for this node before [`Loopback::attach`] or after its
    /// host is gone.
    fn send(
        &self,
        to: NodeId,
        request: Request,
    ) -> BoxFuture<'static, Result<Response, CallError>> {
        if to != self.local {
            return self.network.send(to, request);
        }

        let here = self
            .here
            .get()
            .and_then(|(host, inbound)| Some((host.upgrade()?, inbound.clone())));
        let Some((host, inbound)) = here else {
            return Box::pin(std::future::ready(Err(CallError::Unavailable)));
        };

        Box::pin(async move { Ok(receive(&host, &inbound, request).await) })
    }
}

/// Run `request`, which another node sent, on `host` if `inbound` admits its route, and
/// answer it: the encoded reply, or the refusal that tells the sender to refresh its route.
/// A migration's requests ([`Op`], issue #128) are answered with [`MIGRATED`] or
/// [`REFUSED`].
pub(crate) async fn receive(host: &Arc<Host>, inbound: &Inbound, request: Request) -> Response {
    let grain = request.call.grain.clone();
    let movable = host.movable(&grain);
    let answer = match request.op {
        Op::Call => inbound.admit(&request).await.map(|()| {
            if request.granted {
                host.keep(&grain, request.generation);
            }
            None
        }),
        Op::Idle => return inbound.idle(&request).await,
        Op::Forget => {
            let (host, grain) = (Arc::clone(host), grain.clone());
            inbound
                .forget(&request, move || host.is_active(&grain))
                .await
                .map(|forgot| Some(vec![if forgot { MIGRATED } else { REFUSED }]))
        }
        Op::Migrate { .. } | Op::Release | Op::Adopt if !movable => Ok(Some(vec![REFUSED])),
        Op::Migrate { to } => return inbound.migrate(&request, to).await,
        Op::Release => match inbound.release(&request).await {
            Ok(()) => Ok(Some(
                [
                    vec![MIGRATED],
                    host.release(&grain, request.generation).await,
                ]
                .concat(),
            )),
            Err(refusal) => Err(refusal),
        },
        Op::Adopt => {
            let (keeper, context) = (Arc::clone(host), request.call.args.clone());
            let keep = move |keep: bool| keeper.adopt(&grain, keep.then(|| context.clone()));
            inbound
                .adopt(&request, keep)
                .await
                .map(|()| Some(vec![MIGRATED]))
        }
    };

    match answer {
        Ok(Some(answer)) => Response::Reply(answer),
        Ok(None) => Response::Reply(host.call_encoded(request.call).await),
        Err(refusal) => refusal,
    }
}

/// How a node reaches the others of its cluster; see [`NodeBuilder::cluster`].
///
/// [`NodeBuilder::cluster`]: crate::NodeBuilder::cluster
#[derive(Clone)]
pub enum Network {
    /// Nodes of one process.
    Memory(MemoryNetwork),
    /// Nodes over TCP.
    Tcp(TcpNetwork),
}

impl Network {
    /// The sending side.
    pub(crate) fn transport(&self) -> Arc<dyn Transport> {
        match self {
            Self::Memory(network) => Arc::new(network.clone()),
            Self::Tcp(network) => Arc::new(network.clone()),
        }
    }

    /// Serve calls for node `id` on `host`, admitting them with `inbound`; `view` holds
    /// the Cluster Id the node states over TCP, which refuses joins if `single_node`.
    pub(crate) fn attach(
        &self,
        id: NodeId,
        host: &Arc<Host>,
        inbound: Inbound,
        view: Arc<dyn ControlView>,
        single_node: bool,
    ) {
        match self {
            Self::Memory(network) => network.attach(id, host, inbound),
            Self::Tcp(network) => network.attach(id, host, inbound, view, single_node),
        }
    }
}

impl From<&MemoryNetwork> for Network {
    fn from(network: &MemoryNetwork) -> Self {
        Self::Memory(network.clone())
    }
}

impl From<&TcpNetwork> for Network {
    fn from(network: &TcpNetwork) -> Self {
        Self::Tcp(network.clone())
    }
}

impl From<MemoryNetwork> for Network {
    fn from(network: MemoryNetwork) -> Self {
        Self::Memory(network)
    }
}

impl From<TcpNetwork> for Network {
    fn from(network: TcpNetwork) -> Self {
        Self::Tcp(network)
    }
}

impl From<&Network> for Network {
    fn from(network: &Network) -> Self {
        network.clone()
    }
}
