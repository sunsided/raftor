//! Opening connections: dialing, accepting, and handing each to what serves its traffic.

use std::future::Future;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use raftor_activation::wire::encode_failure;
use raftor_domain::BoxFuture;
use raftor_domain::CallError;
use raftor_domain::control::NodeId;
use raftor_domain::remote::Response;
use raftor_rt::Runtime as _;
use raftor_rt::RuntimeRef;
use raftor_telemetry::W3cContext;
use raftor_transport::Handler;
use raftor_transport::Streams;
use raftor_transport::TrafficKind;
use raftor_transport::security::PeerIdentity;
use raftor_transport::security::Stream;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::watch;
use tracing::Instrument as _;

use super::ClusterTraffic;
use super::Local;
use super::Shared;
use super::socket::Connected;
use super::socket::Incoming;
use crate::network::raft::ClusterPeer;
use crate::network::receive;

/// How long a new connection may take to connect, protect and introduce itself, in either
/// direction. A peer that stalls past it is dropped, so it cannot hold a task forever.
const SETUP_TIMEOUT: Duration = Duration::from_secs(10);

/// The most accepted connections of one listener that set up at once. One past it is
/// closed at once, so peers that never finish their setup hold at most this many tasks
/// and sockets; the dialing side tries again.
pub(super) const MAX_SETTING_UP: usize = 128;

/// What an accepted connection carries, past its handshake.
enum Accepted {
    /// Grain calls, for the handler: on the stream, or one per stream of the connection
    /// when it has [`Streams`].
    Grain(Box<dyn Stream>, Option<Arc<dyn Streams>>, Handler),
    /// Control-plane RPCs from the peer the handshake named.
    Cluster(Box<dyn Stream>, ClusterTraffic, ClusterPeer),
}

impl Shared {
    /// Connect to `address`, protect the stream for the host part of it as TLS name, and
    /// run the handshake for `kind` traffic; the peer must be node `to`, if given.
    ///
    /// # Errors
    ///
    /// Fails when this node is not built yet, `address` is unreachable, TLS fails, or the
    /// handshake refuses the peer or names another node than `to`.
    pub(super) async fn dial(
        &self,
        to: Option<NodeId>,
        address: &str,
        kind: TrafficKind,
    ) -> io::Result<Connected> {
        let local = self
            .local
            .get()
            .ok_or_else(|| refused("this node is not built"))?;

        let mut connected = super::socket::connect(address, &self.security).await?;
        let theirs = raftor_transport::initiate(&mut connected.stream, &local.hello(kind))
            .await
            .map_err(io::Error::other)?;
        if to.is_some_and(|to| theirs.node != to) {
            return Err(refused("the peer is another node than its address says"));
        }

        Ok(connected)
    }

    /// `setup`, or an error once [`SETUP_TIMEOUT`] passes first.
    pub(super) async fn within_setup<T>(
        &self,
        setup: impl Future<Output = io::Result<T>>,
    ) -> io::Result<T> {
        tokio::select! {
            result = setup => result,
            () = self.runtime.sleep(SETUP_TIMEOUT) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the connection setup took too long",
            )),
        }
    }

    /// Protect `stream`, run the handshake as acceptor, holding `setting_up` until it is
    /// done, then serve the traffic on it until the connection ends or `closed` says that
    /// the listener stopped.
    pub(super) async fn connection(
        self: Arc<Self>,
        incoming: Incoming,
        mut closed: watch::Receiver<()>,
        only: Option<TrafficKind>,
        setting_up: OwnedSemaphorePermit,
    ) {
        let accepted = self.within_setup(self.accept(incoming, only)).await;
        drop(setting_up);
        let served: BoxFuture<'_, io::Result<()>> = match accepted {
            Ok(Accepted::Grain(_, Some(streams), handler)) => {
                let runtime: RuntimeRef = self.runtime.clone();
                Box::pin(raftor_transport::serve_streams(streams, handler, runtime))
            }
            Ok(Accepted::Grain(stream, None, handler)) => {
                Box::pin(raftor_transport::serve(stream, handler, &*self.runtime))
            }
            Ok(Accepted::Cluster(stream, traffic, peer)) => traffic(stream, peer),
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
    /// traffic it asked for, which must be `only`, if given.
    ///
    /// # Errors
    ///
    /// Fails when this node is not built yet, TLS fails, the handshake refuses the peer,
    /// the peer asks for a kind this port does not serve, or for cluster traffic while the
    /// control plane is not served here.
    async fn accept(&self, incoming: Incoming, only: Option<TrafficKind>) -> io::Result<Accepted> {
        let local = self
            .local
            .get()
            .ok_or_else(|| refused("this node is not built"))?;
        let (mut stream, identity, streams) = incoming.protect(&self.security).await?;
        // The answer names the kind the peer asked for; the grain kind here is a default.
        let theirs = raftor_transport::accept(&mut stream, &local.hello(TrafficKind::Grain))
            .await
            .map_err(io::Error::other)?;
        if only.is_some_and(|only| only != theirs.kind) {
            return Err(refused("this port does not serve that kind of traffic"));
        }

        match theirs.kind {
            TrafficKind::Grain => {
                self.proves(theirs.node, &identity)?;
                Ok(Accepted::Grain(stream, streams, handler(local)))
            }
            TrafficKind::Cluster => {
                let traffic = self
                    .cluster_traffic
                    .get()
                    .ok_or_else(|| refused("the control plane is not served here"))?;
                let peer = ClusterPeer {
                    node: theirs.node,
                    stated_cluster: !theirs.cluster.is_nil(),
                    identity,
                };
                Ok(Accepted::Cluster(stream, Arc::clone(traffic), peer))
            }
        }
    }
}

/// Runs each call arriving for `local` on its host, as [`receive`] does in memory, in a
/// span that joins the caller's trace, if the call carries one.
fn handler(local: &Local) -> Handler {
    let (host, inbound, id) = (local.host.clone(), local.inbound.clone(), local.id);

    Arc::new(move |request, trace| {
        let (host, inbound) = (host.upgrade(), inbound.clone());
        let span = tracing::debug_span!("remote call", node = id.0);
        if let Some(trace) = trace {
            let parent = W3cContext {
                trace_id: trace.trace_id,
                span_id: trace.span_id,
                flags: trace.flags,
            };
            raftor_telemetry::follow(&span, parent);
        }

        let call = async move {
            let Some(host) = host else {
                tracing::debug!(node = id.0, "a call arrived after the node stopped");
                return Response::Reply(encode_failure(CallError::Unavailable));
            };

            receive(&host, &inbound, request).await
        };
        Box::pin(call.instrument(span))
    })
}

/// An error that refuses a connection for `reason`.
pub(super) fn refused(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionRefused, reason)
}

impl Shared {
    /// Check that a peer that claims to be node `node` has a certificate that names the
    /// host of the node's address (issue #97). A node this one has no address for yet,
    /// such as one that joined a moment ago, passes: it impersonates no known node.
    ///
    /// # Errors
    ///
    /// [`io::ErrorKind::PermissionDenied`] when the certificate names another host.
    fn proves(&self, node: NodeId, identity: &PeerIdentity) -> io::Result<()> {
        let Some(address) = (self.addresses)(node) else {
            return Ok(());
        };

        if identity.covers(&address) {
            return Ok(());
        }

        tracing::warn!(
            node = node.0,
            %address,
            "refused a peer whose certificate does not name its node's host"
        );
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the certificate does not name the node's host",
        ))
    }
}
