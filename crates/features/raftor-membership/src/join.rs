//! Join a cluster through Discovery, or found one (ADR 0010).
//!
//! [`join_or_bootstrap`] runs once when a node starts:
//!
//! ```mermaid
//! flowchart TD
//!     start([start]) --> member{already a member?}
//!     member -- yes --> done([done])
//!     member -- no --> discover[ask Discovery for peers]
//!     discover -- fails --> wait
//!     discover --> ask[ask each peer for its Cluster Id]
//!     ask -- a peer has one --> join[ask it, or the leader it names, to admit this node]
//!     join -- admitted --> done
//!     join -- not admitted --> wait
//!     ask -- a peer does not answer --> wait
//!     ask -- every peer has none --> designated{bootstrap node?}
//!     designated -- yes --> found[found the cluster] --> done
//!     designated -- no --> wait[back off]
//!     wait --> discover
//! ```
//!
//! Only the designated bootstrap node ever founds a cluster, and only in a round where
//! Discovery answered and every peer it listed answered that it belongs to no cluster, so a
//! bootstrap node with a lost disk joins the cluster its peers run, even through a DNS or TLS
//! failure. Every other node retries until a peer answers, forever if need be.

use std::io;
use std::time::Duration;

use raftor_domain::BoxFuture;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::Uuid;
use raftor_domain::control::Admission;
use raftor_domain::control::CodeDigest;
use raftor_domain::control::ControlNode;
use raftor_domain::control::NodeId;
use raftor_domain::control::Settings;
use raftor_domain::control::Versions;
use raftor_rt::Runtime;

use crate::Discovery;

/// The wait after the first failed attempt; it doubles up to [`MAX_BACKOFF`].
pub const FIRST_BACKOFF: Duration = Duration::from_millis(100);

/// The longest wait between attempts.
pub const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Requests to other nodes during startup.
pub trait PeerClient: Send + Sync {
    /// The Cluster Id of the node at `peer`; `None` if it belongs to no cluster yet.
    ///
    /// # Errors
    ///
    /// Fails when `peer` cannot be reached.
    fn cluster_id<'a>(&'a self, peer: &'a str) -> BoxFuture<'a, io::Result<Option<Uuid>>>;

    /// Ask the node at `peer` to admit `node`, reachable at `addr`, as an ephemeral member
    /// if `ephemeral` (issue #169).
    ///
    /// # Errors
    ///
    /// Fails when `peer` cannot be reached or fails to admit the node.
    fn join<'a>(
        &'a self,
        peer: &'a str,
        node: NodeId,
        addr: &'a str,
        ephemeral: bool,
    ) -> BoxFuture<'a, io::Result<Admission>>;

    /// Ask the node at `peer` to drain `node`, which is leaving.
    ///
    /// # Errors
    ///
    /// Fails when `peer` cannot be reached or fails to drain the node.
    fn drain<'a>(&'a self, peer: &'a str, node: NodeId) -> BoxFuture<'a, io::Result<Admission>>;

    /// Ask the node at `peer` to commit that `node` accepts `interface` at `versions`
    /// ([`announce`](crate::announce())). Unsupported unless implemented.
    ///
    /// # Errors
    ///
    /// Fails when `peer` cannot be reached or fails to commit; by default with
    /// [`io::ErrorKind::Unsupported`].
    fn serve<'a>(
        &'a self,
        peer: &'a str,
        node: NodeId,
        interface: InterfaceId,
        versions: Versions,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        let _ = (peer, node, interface, versions);
        Box::pin(std::future::ready(Err(io::Error::from(
            io::ErrorKind::Unsupported,
        ))))
    }

    /// Ask the node at `peer` to commit the digest of the code that backs `grain_type` on
    /// `node` ([`announce`](crate::announce())). Unsupported unless implemented.
    ///
    /// # Errors
    ///
    /// Fails when `peer` cannot be reached or fails to commit; by default with
    /// [`io::ErrorKind::Unsupported`].
    fn code<'a>(
        &'a self,
        peer: &'a str,
        node: NodeId,
        grain_type: GrainTypeId,
        digest: Option<CodeDigest>,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        let _ = (peer, node, grain_type, digest);
        Box::pin(std::future::ready(Err(io::Error::from(
            io::ErrorKind::Unsupported,
        ))))
    }

    /// Ask the node at `peer` to commit that `node` restarted as `incarnation`
    /// ([`announce`](crate::announce())). Unsupported unless implemented.
    ///
    /// # Errors
    ///
    /// Fails when `peer` cannot be reached or fails to commit; by default with
    /// [`io::ErrorKind::Unsupported`].
    fn renew<'a>(
        &'a self,
        peer: &'a str,
        node: NodeId,
        incarnation: u64,
    ) -> BoxFuture<'a, io::Result<Admission>> {
        let _ = (peer, node, incarnation);
        Box::pin(std::future::ready(Err(io::Error::from(
            io::ErrorKind::Unsupported,
        ))))
    }
}

/// Who this node is and whether it may found a cluster.
#[derive(Clone, Debug)]
pub struct Startup {
    /// This node's id ([`crate::identity::load_or_create`]).
    pub node: NodeId,
    /// The address other nodes reach this node at (`host:port`).
    pub addr: String,
    /// The settings to found a cluster with, on the one designated bootstrap node; `None`
    /// on every other node.
    pub bootstrap: Option<Settings>,
    /// Whether to join as an ephemeral member, which never votes and owns no shard (issue
    /// #169). Not for the bootstrap node, which founds the cluster owning every shard.
    pub ephemeral: bool,
}

/// Make this node a member: nothing if it already is, otherwise join the cluster a peer
/// reports, or found one if this is the bootstrap node and no peer reports one. Retries
/// with backoff until it succeeds.
///
/// # Errors
///
/// Fails only when the local Raft node fails; unreachable peers are retried.
pub async fn join_or_bootstrap(
    startup: &Startup,
    discovery: &dyn Discovery,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
    runtime: &dyn Runtime,
) -> io::Result<()> {
    if local.is_member().await? {
        return Ok(());
    }

    let mut retry = FIRST_BACKOFF;
    while !attempt(startup, discovery, peers, local, runtime).await? {
        runtime.sleep(retry).await;
        retry = retry.saturating_mul(2).min(MAX_BACKOFF);
    }

    Ok(())
}

/// One round: join through the first peer that reports a cluster and admits this node, or
/// found one if every peer reports none. Returns whether this node is now a member.
async fn attempt(
    startup: &Startup,
    discovery: &dyn Discovery,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
    runtime: &dyn Runtime,
) -> io::Result<bool> {
    let candidates = match discovery.peers().await {
        Ok(candidates) => candidates,
        Err(error) => {
            tracing::debug!(%error, "discovery failed");
            return Ok(false);
        }
    };
    let mut all_clusterless = true;
    for peer in &candidates {
        match peers.cluster_id(peer).await {
            Ok(None) => {}
            Ok(Some(_)) => {
                all_clusterless = false;
                if join_through(startup, peers, peer).await {
                    return Ok(true);
                }
            }
            Err(error) => {
                tracing::debug!(%error, peer, "asking for the Cluster Id failed");
                all_clusterless = false;
            }
        }
    }

    // The bootstrap node founds only in a round where every peer answered that it belongs
    // to no cluster: one that did not answer may run the cluster this node lost its disk of.
    let Some(settings) = startup.bootstrap.filter(|_| all_clusterless) else {
        return Ok(false);
    };

    let cluster_id = Uuid::from_u64_pair(runtime.random_u64(), runtime.random_u64());
    local
        .found(startup.node, startup.addr.clone(), cluster_id, settings)
        .await?;

    Ok(true)
}

/// Ask `peer`, and if it does not lead then the leader it names, to admit this node.
async fn join_through(startup: &Startup, peers: &dyn PeerClient, peer: &str) -> bool {
    let (node, addr, ephemeral) = (startup.node, startup.addr.as_str(), startup.ephemeral);
    match peers.join(peer, node, addr, ephemeral).await {
        Ok(Admission::Admitted) => true,
        Ok(Admission::NotLeader {
            leader: Some(leader),
        }) => matches!(
            peers.join(&leader, node, addr, ephemeral).await,
            Ok(Admission::Admitted)
        ),
        Ok(Admission::NotLeader { leader: None }) => false,
        Err(error) => {
            tracing::debug!(%error, peer, "join request failed");
            false
        }
    }
}
