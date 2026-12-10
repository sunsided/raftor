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
//! Last it states the digest of the code behind each grain type (issue #197), and warns
//! when another member runs other code for one.
//!
//! [`Command::Renew`]: raftor_domain::control::Command::Renew

use std::collections::BTreeMap;
use std::io;

use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::control::Admission;
use raftor_domain::control::CodeDigest;
use raftor_domain::control::ControlNode;
use raftor_domain::control::NodeId;
use raftor_domain::control::Status;
use raftor_domain::control::Versions;
use raftor_rt::Runtime;

use crate::FIRST_BACKOFF;
use crate::MAX_BACKOFF;
use crate::PeerClient;

/// What a node states about itself at every start: the versions of each interface it
/// accepts, and the digest of the code behind each grain type, `None` for compiled-in ones.
#[derive(Clone, Debug, Default)]
pub struct Statement {
    /// The interfaces it serves, with the versions each accepts.
    pub serves: BTreeMap<InterfaceId, Versions>,
    /// The grain types it registers, with the digest of the code behind each.
    pub codes: BTreeMap<GrainTypeId, Option<CodeDigest>>,
}

/// Commit, through the leader, that `node` restarted as `incarnation`, then that it accepts
/// each interface in `statement` at its versions, then the digest of each grain type's
/// code; what the control state already lists is skipped, so a cluster of compiled-in
/// grains appends no digests. Retries with backoff until every statement is committed,
/// forever if need be, so run it in the background. Stops, with an error logged, once this
/// node learns it was declared dead, which is final.
pub async fn announce(
    node: NodeId,
    incarnation: u64,
    statement: &Statement,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
    runtime: &dyn Runtime,
) {
    let serves = &statement.serves;
    if !renew(node, incarnation, peers, local, runtime).await {
        return;
    }

    for (&interface, &versions) in serves {
        let mut retry = FIRST_BACKOFF;
        while !stated(node, interface, versions, peers, local).await {
            runtime.sleep(retry).await;
            retry = retry.saturating_mul(2).min(MAX_BACKOFF);
        }
    }

    for (&grain_type, &digest) in &statement.codes {
        let mut retry = FIRST_BACKOFF;
        while !coded(node, grain_type, digest, peers, local).await {
            runtime.sleep(retry).await;
            retry = retry.saturating_mul(2).min(MAX_BACKOFF);
        }
        if let Some(digest) = digest {
            warn_of_other_code(local, grain_type, digest);
        }
    }

    tracing::debug!(
        node = node.0,
        interfaces = serves.len(),
        "stated served versions"
    );
}

/// Commit that `node` restarted as `incarnation`, retrying with backoff. Returns `false`,
/// with an error logged, once this node learns it was declared dead: no retry can succeed.
async fn renew(
    node: NodeId,
    incarnation: u64,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
    runtime: &dyn Runtime,
) -> bool {
    let mut retry = FIRST_BACKOFF;
    while !renewed(node, incarnation, peers, local).await {
        if local.current().status(node) == Some(Status::Dead) {
            tracing::error!(
                node = node.0,
                "this node was declared dead; wipe its data directory to rejoin as a new node"
            );
            return false;
        }
        runtime.sleep(retry).await;
        retry = retry.saturating_mul(2).min(MAX_BACKOFF);
    }

    true
}

/// Whether the control state lists `digest` for `grain_type` on `node`, after asking this
/// node, and if it does not lead the leader it names, to commit it.
async fn coded(
    node: NodeId,
    grain_type: GrainTypeId,
    digest: Option<CodeDigest>,
    peers: &dyn PeerClient,
    local: &dyn ControlNode,
) -> bool {
    if local.current().code(node, grain_type) == digest {
        return true;
    }

    let asked = match local.code(node, grain_type, digest).await {
        Ok(Admission::NotLeader {
            leader: Some(leader),
        }) => peers.code(&leader, node, grain_type, digest).await,
        other => other,
    };
    admitted(asked, "stating the code digest")
}

/// Log a warning for every other member that runs `grain_type` with code other than
/// `digest`: they run their own code on the same grains' state. A rolling upgrade of a
/// component does so for a while, so it is no error (issue #197).
fn warn_of_other_code(local: &dyn ControlNode, grain_type: GrainTypeId, digest: CodeDigest) {
    for (other, theirs) in local.current().other_codes(grain_type, digest) {
        tracing::warn!(
            grain_type = grain_type.0,
            ours = %digest,
            node = other.0,
            theirs = %theirs,
            "another member runs other code for this grain type"
        );
    }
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
