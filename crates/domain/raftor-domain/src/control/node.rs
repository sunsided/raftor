//! What membership may ask of the control plane a node runs.

use std::io;

use serde::Deserialize;
use serde::Serialize;

use crate::BoxFuture;
use crate::Uuid;
use crate::control::ControlView;
use crate::control::NodeId;
use crate::control::Settings;

/// The local node's handle on the control-plane Raft group, for bootstrap and join.
///
/// Implemented over openraft by `raftor-control`; used by `raftor-membership`, which may not
/// depend on it (ADR 0011).
pub trait ControlNode: ControlView {
    /// Whether this node already belongs to a cluster: once it has applied its committed log,
    /// the control state lists it. A founder that crashed before its bootstrap committed, or
    /// a joiner whose join is not yet applied here, is not a member and asks again.
    ///
    /// # Errors
    ///
    /// Fails when the Raft node has stopped.
    fn is_member(&self) -> BoxFuture<'_, io::Result<bool>>;

    /// Found a new cluster with this node as its only voter, reachable at `addr`, and commit
    /// its bootstrap: `cluster_id`, `settings`, and every shard owned by `node`.
    ///
    /// # Errors
    ///
    /// Fails when Raft cannot be initialized or the bootstrap cannot be committed.
    fn found(
        &self,
        node: NodeId,
        addr: String,
        cluster_id: Uuid,
        settings: Settings,
    ) -> BoxFuture<'_, io::Result<()>>;

    /// Commit the join of `node`, reachable at `addr`, then add it as a learner. Only the
    /// leader admits; others answer [`Admission::NotLeader`]. Admitting a member again
    /// succeeds, so a node that asks again completes whatever an earlier attempt left undone.
    ///
    /// # Errors
    ///
    /// Fails when Raft fails or rejects the join for a reason other than a repeat.
    fn admit(&self, node: NodeId, addr: String) -> BoxFuture<'_, io::Result<Admission>>;
}

/// The answer to a join request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Admission {
    /// The node is a learner and a member.
    Admitted,
    /// This node does not lead; ask the leader, at this address if known.
    NotLeader {
        /// The leader's address, if this node knows one.
        leader: Option<String>,
    },
}
