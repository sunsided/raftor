//! [`TcpNetwork`]: grain calls between processes over TCP (ADR 0009).
//!
//! Each connection is protected by the node's [`Security`] mode, then opens with the
//! handshake, then carries pipelined calls ([`raftor_transport`]):
//!
//! ```mermaid
//! sequenceDiagram
//!     participant C as Caller node
//!     participant O as Owner node
//!     C->>O: TCP connect
//!     C->>O: TLS (mutual) unless mesh or insecure_dev
//!     C->>O: Hello (grain traffic)
//!     O-->>C: Hello
//!     Note over C: checks the owner's node id
//!     C->>O: Call (pipelined, many in flight)
//!     O-->>C: Answer
//! ```

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::PoisonError;
use std::sync::Weak;
use std::time::Duration;

use openraft::Raft;
use raftor_activation::Host;
use raftor_activation::wire::encode_failure;
use raftor_control::ControlConfig;
use raftor_control::ControlStateMachine;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::Uuid;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Request;
use raftor_domain::remote::Response;
use raftor_domain::remote::Transport;
use raftor_routing::Inbound;
use raftor_rt::Runtime as _;
use raftor_rt::TokioRuntime;
use raftor_rt::net::TcpListener;
use raftor_rt::net::TcpStream;
use raftor_transport::Client;
use raftor_transport::Handler;
use raftor_transport::Hello;
use raftor_transport::PROTOCOL;
use raftor_transport::TrafficKind;
use raftor_transport::security::Security;
use raftor_transport::security::Stream;
use tokio::sync::watch;

use crate::network::raft::Dial;
use crate::network::raft::serve_raft;
use crate::network::receive;

/// How long a new connection may take to connect, protect and introduce itself, in either
/// direction. A peer that stalls past it is dropped, so it cannot hold a task forever.
const SETUP_TIMEOUT: Duration = Duration::from_secs(10);

/// The first pause after a failed accept.
const ACCEPT_PAUSE_MIN: Duration = Duration::from_millis(10);

/// The longest pause between failed accepts.
const ACCEPT_PAUSE_MAX: Duration = Duration::from_secs(1);

/// Where another node listens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Peer {
    /// Its address, as `host:port`.
    pub address: String,
    /// The name its TLS certificate carries; unused without TLS.
    pub name: String,
}

/// Grain calls between nodes over TCP.
///
/// Calls to a node go over one connection, opened on the first call and kept; one that
/// ended is replaced on the next call. A node serves calls with [`TcpNetwork::serve`].
///
/// Unlike on [`MemoryNetwork`](crate::MemoryNetwork), a caller that stops waiting does
/// not cancel the turn on the other node: the call runs there to its end, and its answer
/// is dropped.
#[derive(Clone)]
pub struct TcpNetwork {
    /// What the clones share.
    shared: Arc<Shared>,
}

/// The state of a [`TcpNetwork`].
struct Shared {
    /// The cluster's id, which every peer must share.
    cluster: Uuid,
    /// How connections are protected.
    security: Security,
    /// Where each other node listens.
    peers: HashMap<NodeId, Peer>,
    /// The connection to each node, once opened; each behind its own lock, so a slow
    /// connect to one node does not hold up calls to the others. Calls to the same node
    /// wait for its connect, so one connect runs per node at a time; an unreachable node
    /// holds them up to [`SETUP_TIMEOUT`], within their own call timeouts.
    clients: Mutex<HashMap<NodeId, Arc<tokio::sync::Mutex<Option<Client>>>>>,
    /// The node this network serves, once it is built.
    local: OnceLock<Local>,
    /// Serves connections for cluster traffic, once Raft runs; without it they are refused.
    cluster_traffic: OnceLock<ClusterTraffic>,
    /// Runs the tasks of connections.
    runtime: TokioRuntime,
}

/// Serves one connection of cluster traffic, past its handshake, until it ends.
type ClusterTraffic =
    Arc<dyn Fn(Box<dyn Stream>) -> BoxFuture<'static, io::Result<()>> + Send + Sync>;

/// What an accepted connection carries, past its handshake.
enum Accepted {
    /// Grain calls, for the handler.
    Grain(Box<dyn Stream>, Handler),
    /// Raft RPCs, for the control plane.
    Cluster(Box<dyn Stream>, ClusterTraffic),
}

/// The node that serves calls arriving over a [`TcpNetwork`].
struct Local {
    /// Its id.
    id: NodeId,
    /// Its activations; dead once the node is dropped.
    host: Weak<Host>,
    /// Its check of incoming routes.
    inbound: Inbound,
    /// What it says about itself when a connection opens.
    hello: Hello,
}

impl TcpNetwork {
    /// A network of the cluster `cluster`, whose other nodes listen at `peers`, with
    /// connections protected by `security`.
    #[must_use]
    pub fn new(cluster: Uuid, security: Security, peers: HashMap<NodeId, Peer>) -> Self {
        let shared = Shared {
            cluster,
            security,
            peers,
            clients: Mutex::default(),
            local: OnceLock::new(),
            cluster_traffic: OnceLock::new(),
            runtime: TokioRuntime::new(),
        };

        Self {
            shared: Arc::new(shared),
        }
    }

    /// Serve calls arriving on `listener` until the returned future is dropped, which
    /// closes every connection it accepted. A connection that arrives before the node is
    /// built is refused. After a failed accept, such as when the process is out of file
    /// descriptors, the next one waits, from 10 ms doubling up to one second.
    pub async fn serve(&self, listener: TcpListener) {
        // Dropping `open` with this future ends every connection task, which watch it.
        let (_open, closed) = watch::channel(());
        let mut pause = ACCEPT_PAUSE_MIN;
        loop {
            match listener.accept().await {
                Ok((stream, _)) => {
                    pause = ACCEPT_PAUSE_MIN;
                    let connection = Arc::clone(&self.shared).connection(stream, closed.clone());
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

    /// Answer the Raft RPCs of connections that ask for cluster traffic with `raft`. Set
    /// once; until then such connections are refused.
    pub fn serve_raft<C: ControlConfig>(&self, raft: Raft<C, ControlStateMachine<C>>) {
        let traffic: ClusterTraffic =
            Arc::new(move |stream| Box::pin(serve_raft(stream, raft.clone())));
        if self.shared.cluster_traffic.set(traffic).is_err() {
            tracing::warn!("a TCP network serves one Raft instance; ignored another");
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
                let name = host_of(&address).to_owned();
                let opening = shared.dial(NodeId(target), &address, &name, TrafficKind::Cluster);
                shared.within_setup(opening).await
            })
        })
    }

    /// Serve calls for node `id` on `host`, admitting them with `inbound`. A node is
    /// attached once, when it is built.
    pub(crate) fn attach(&self, id: NodeId, host: &Arc<Host>, inbound: Inbound) {
        let hello = Hello {
            protocol: PROTOCOL,
            cluster: self.shared.cluster,
            node: id,
            kind: TrafficKind::Grain,
            grain_types: host.grain_types(),
        };
        let local = Local {
            id,
            host: Arc::downgrade(host),
            inbound,
            hello,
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
        Box::pin(async move {
            let slot = shared.slot(to);
            let client = shared.client(to, &slot).await?;
            let answer = client.call(request, None).await;
            if answer == Err(CallError::Unavailable) {
                // The connection ended: forget it, so the next call opens a new one, unless
                // another call already replaced it. The call itself is not retried, since
                // it may have run.
                let mut slot = slot.lock().await;
                if slot.as_ref().is_some_and(|current| current.same(&client)) {
                    slot.take();
                }
            }

            answer
        })
    }
}

impl Shared {
    /// The connection slot of node `to`.
    fn slot(&self, to: NodeId) -> Arc<tokio::sync::Mutex<Option<Client>>> {
        let mut clients = self.clients.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(clients.entry(to).or_default())
    }

    /// The connection to node `to` in `slot`, opened if there is none.
    async fn client(
        &self,
        to: NodeId,
        slot: &tokio::sync::Mutex<Option<Client>>,
    ) -> Result<Client, CallError> {
        let mut slot = slot.lock().await;
        if let Some(client) = slot.as_ref() {
            return Ok(client.clone());
        }

        let client = match self.within_setup(self.open(to)).await {
            Ok(client) => client,
            Err(error) => {
                tracing::debug!(node = to.0, %error, "connecting failed");
                return Err(CallError::Unavailable);
            }
        };

        *slot = Some(client.clone());
        Ok(client)
    }

    /// Open a connection for grain calls to node `to`, at its address in `peers`.
    ///
    /// # Errors
    ///
    /// As [`Shared::dial`]; also fails when `to` is not in `peers`.
    async fn open(&self, to: NodeId) -> io::Result<Client> {
        let peer = self
            .peers
            .get(&to)
            .ok_or_else(|| refused("the node is unknown"))?;
        let stream = self
            .dial(to, &peer.address, &peer.name, TrafficKind::Grain)
            .await?;

        Ok(Client::new(stream, &self.runtime))
    }

    /// Connect to node `to` at `address`, protect the stream for the TLS name `name`, and
    /// run the handshake for `kind` traffic.
    ///
    /// # Errors
    ///
    /// Fails when this node is not built yet, `address` is unreachable, TLS fails, or the
    /// handshake refuses the peer or names another node than `to`.
    async fn dial(
        &self,
        to: NodeId,
        address: &str,
        name: &str,
        kind: TrafficKind,
    ) -> io::Result<Box<dyn Stream>> {
        let local = self
            .local
            .get()
            .ok_or_else(|| refused("this node is not built"))?;
        let hello = Hello {
            kind,
            ..local.hello.clone()
        };

        let stream = TcpStream::connect(address).await?;
        stream.set_nodelay(true)?;
        let mut stream = self.security.connect(stream, name).await?;
        let theirs = raftor_transport::initiate(&mut stream, &hello)
            .await
            .map_err(io::Error::other)?;
        if theirs.node != to {
            return Err(refused("the peer is another node than its address says"));
        }

        Ok(stream)
    }

    /// `setup`, or an error once [`SETUP_TIMEOUT`] passes first.
    async fn within_setup<T>(&self, setup: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        tokio::select! {
            result = setup => result,
            () = self.runtime.sleep(SETUP_TIMEOUT) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the connection setup took too long",
            )),
        }
    }

    /// Protect `stream`, run the handshake as acceptor, then serve the calls on it until
    /// the connection ends or `closed` says that the listener stopped.
    async fn connection(self: Arc<Self>, stream: TcpStream, mut closed: watch::Receiver<()>) {
        let served: BoxFuture<'_, io::Result<()>> =
            match self.within_setup(self.accept(stream)).await {
                Ok(Accepted::Grain(stream, handler)) => {
                    Box::pin(raftor_transport::serve(stream, handler, &self.runtime))
                }
                Ok(Accepted::Cluster(stream, traffic)) => traffic(stream),
                Err(error) => {
                    tracing::debug!(%error, "a connection was refused");
                    return;
                }
            };

        tokio::select! {
            served = served => {
                if let Err(error) = served {
                    tracing::debug!(%error, "a connection failed");
                }
            }
            _ = closed.changed() => tracing::debug!("the listener stopped; connection closed"),
        }
    }

    /// Protect `stream` and run the handshake as acceptor; the stream and what serves the
    /// traffic it asked for.
    ///
    /// # Errors
    ///
    /// Fails when this node is not built yet, TLS fails, the handshake refuses the peer,
    /// or the peer asks for cluster traffic while Raft is not served here.
    async fn accept(&self, stream: TcpStream) -> io::Result<Accepted> {
        let local = self
            .local
            .get()
            .ok_or_else(|| refused("this node is not built"))?;
        stream.set_nodelay(true)?;
        let mut stream = self.security.accept(stream).await?;
        let theirs = raftor_transport::accept(&mut stream, &local.hello)
            .await
            .map_err(io::Error::other)?;
        match theirs.kind {
            TrafficKind::Grain => Ok(Accepted::Grain(stream, handler(local))),
            TrafficKind::Cluster => {
                let traffic = self
                    .cluster_traffic
                    .get()
                    .ok_or_else(|| refused("Raft is not served here"))?;
                Ok(Accepted::Cluster(stream, Arc::clone(traffic)))
            }
        }
    }
}

/// Runs each call arriving for `local` on its host, as [`receive`] does in memory.
fn handler(local: &Local) -> Handler {
    let (host, inbound, id) = (local.host.clone(), local.inbound.clone(), local.id);

    Arc::new(move |request, _trace| {
        let (host, inbound) = (host.upgrade(), inbound.clone());
        Box::pin(async move {
            let Some(host) = host else {
                tracing::debug!(node = id.0, "a call arrived after the node stopped");
                return Response::Reply(encode_failure(CallError::Unavailable));
            };

            receive(&host, &inbound, request).await
        })
    })
}

/// An error that refuses a connection for `reason`.
fn refused(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionRefused, reason)
}

/// The host part of `address`, `host:port` or `[v6]:port`.
fn host_of(address: &str) -> &str {
    let host = address
        .rsplit_once(':')
        .map_or(address, |(host, _port)| host);
    host.trim_start_matches('[').trim_end_matches(']')
}
