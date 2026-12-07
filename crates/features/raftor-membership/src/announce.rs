//! State the interface versions this node accepts (issue #123), and renew its shards
//! (issue #127).
//!
//! [`announce`] runs once a node is a member, at every start, so that a node restarted on a
//! new build replaces what its old build stated. Routing then fails calls of a version the
//! Shard Owner does not accept before they leave the caller, and shards move only toward
//! nodes at least as new as their owner.
//!
//! It first commits that the node restarted ([`Command::Renew`]): its shards get new
//! Epochs, which retire the activations its earlier run placed on other nodes and whose
//! record it lost.
//!
//! [`Command::Renew`]: raftor_domain::control::Command::Renew

use std::collections::BTreeMap;
use std::io;

use raftor_domain::InterfaceId;
use raftor_domain::control::Admission;
use raftor_domain::control::ControlNode;
use raftor_domain::control::NodeId;
use raftor_domain::control::Versions;
use raftor_rt::Runtime;

use crate::FIRST_BACKOFF;
use crate::MAX_BACKOFF;
use crate::PeerClient;

/// Commit, through the leader, that `node` restarted as `incarnation`, then that it accepts
/// each interface in `serves` at its versions; an interface whose versions the control
/// state already lists is skipped. Retries with backoff until every statement is committed,
/// forever if need be, so run it in the background.
pub async fn announce(
    node: NodeId,
    incarnation: u64,
    serves: &BTreeMap<InterfaceId, Versions>,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
    runtime: &dyn Runtime,
) {
    let mut retry = FIRST_BACKOFF;
    while !renewed(node, incarnation, peers, local).await {
        runtime.sleep(retry).await;
        retry = retry.saturating_mul(2).min(MAX_BACKOFF);
    }

    for (&interface, &versions) in serves {
        let mut retry = FIRST_BACKOFF;
        while !stated(node, interface, versions, peers, local).await {
            runtime.sleep(retry).await;
            retry = retry.saturating_mul(2).min(MAX_BACKOFF);
        }
    }

    tracing::debug!(
        node = node.0,
        interfaces = serves.len(),
        "stated served versions"
    );
}

/// Whether the control state lists `incarnation` for `node`, after asking this node, and if
/// it does not lead the leader it names, to commit it.
async fn renewed(
    node: NodeId,
    incarnation: u64,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
) -> bool {
    if local.current().incarnation(node) == Some(incarnation) {
        return true;
    }

    let asked = match local.renew(node, incarnation).await {
        Ok(Admission::NotLeader {
            leader: Some(leader),
        }) => peers.renew(&leader, node, incarnation).await,
        other => other,
    };
    admitted(asked, "renewing the shards")
}

/// Whether `asked` committed; logs why not, as `what` failed.
fn admitted(asked: io::Result<Admission>, what: &str) -> bool {
    match asked {
        Ok(Admission::Admitted) => true,
        Ok(Admission::NotLeader { .. }) => false,
        Err(error) => {
            tracing::debug!(%error, "{what} failed");
            false
        }
    }
}

/// Whether the control state lists `versions` for `node` and `interface`, after asking this
/// node, and if it does not lead the leader it names, to commit them.
async fn stated(
    node: NodeId,
    interface: InterfaceId,
    versions: Versions,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
) -> bool {
    if local.current().versions(node, interface) == Some(versions) {
        return true;
    }

    let asked = match local.serve(node, interface, versions).await {
        Ok(Admission::NotLeader {
            leader: Some(leader),
        }) => peers.serve(&leader, node, interface, versions).await,
        other => other,
    };
    match asked {
        Ok(Admission::Admitted) => true,
        Ok(Admission::NotLeader { .. }) => false,
        Err(error) => {
            tracing::debug!(%error, interface = interface.0, "stating served versions failed");
            false
        }
    }
}
