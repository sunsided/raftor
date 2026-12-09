//! What membership may ask of the control plane a node runs.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io;
use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

use crate::BoxFuture;
use crate::GrainTypeId;
use crate::InterfaceId;
use crate::Uuid;
use crate::control::CodeDigest;
use crate::control::ControlView;
use crate::control::NodeId;
use crate::control::Settings;
use crate::control::Versions;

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
    /// Fails when the Raft node has stopped, or when the control state lists this node as
    /// dead: dead is final, and the node rejoins only as a new node, from an empty data
    /// directory.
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

    /// Commit the join of `node`, reachable at `addr`, as an ephemeral member if `ephemeral`
    /// ([`Command::JoinEphemeral`](crate::control::Command::JoinEphemeral)), then add it as
    /// a learner. Only the
    /// leader admits; others answer [`Admission::NotLeader`]. Admitting a member again
    /// succeeds, so a node that asks again completes whatever an earlier attempt left undone.
    ///
    /// # Errors
    ///
    /// Fails when Raft fails or rejects the join for a reason other than a repeat, and
    /// for a node the control state lists as dead, which a repeat would let back in.
    fn admit(
        &self,
        node: NodeId,
        addr: String,
        ephemeral: bool,
    ) -> BoxFuture<'_, io::Result<Admission>>;

    /// Commit that `node` is leaving (ADR 0010): from then on it receives no shards and
    /// holds no vote, and the leader hands its shards off. Only the leader commits; others
    /// answer [`Admission::NotLeader`]. Draining a node again succeeds.
    ///
    /// # Errors
    ///
    /// Fails when Raft fails or rejects the command, such as when `node` is dead.
    fn drain(&self, node: NodeId) -> BoxFuture<'_, io::Result<Admission>>;

    /// Commit that `node` accepts calls of `interface` at `versions` (issue #123), replacing
    /// what it stated before. Only the leader commits; others answer
    /// [`Admission::NotLeader`].
    ///
    /// # Errors
    ///
    /// Fails when Raft fails or rejects the command, such as for a node that is not a
    /// member.
    fn serve(
        &self,
        node: NodeId,
        interface: InterfaceId,
        versions: Versions,
    ) -> BoxFuture<'_, io::Result<Admission>>;

    /// Commit that the code backing `grain_type` on `node` has `digest`, or none
    /// ([`Command::Code`], issue #197), replacing what it stated before. Only the leader
    /// commits; others answer [`Admission::NotLeader`].
    ///
    /// # Errors
    ///
    /// Fails when Raft fails or rejects the command, such as for a node that is not a
    /// member.
    ///
    /// [`Command::Code`]: crate::control::Command::Code
    fn code(
        &self,
        node: NodeId,
        grain_type: GrainTypeId,
        digest: Option<CodeDigest>,
    ) -> BoxFuture<'_, io::Result<Admission>>;

    /// Commit that `node` restarted as `incarnation` ([`Command::Renew`]): every shard it
    /// owns gets a new Epoch. Only the leader commits; others answer
    /// [`Admission::NotLeader`].
    ///
    /// # Errors
    ///
    /// Fails when Raft fails or rejects the command, such as for a node that is not a
    /// member. A node the control state lists as dead, or does not list, is refused
    /// before anything is proposed.
    ///
    /// [`Command::Renew`]: crate::control::Command::Renew
    fn renew(&self, node: NodeId, incarnation: u64) -> BoxFuture<'_, io::Result<Admission>>;

    /// Remove `node`, a leaving node that holds no shard and no vote: commit that it left,
    /// then take it out of the Raft group. Removing a node again succeeds.
    ///
    /// # Errors
    ///
    /// Fails when this node does not lead or Raft rejects the change.
    fn remove(&self, node: NodeId) -> BoxFuture<'_, io::Result<()>>;

    /// What this node sees of the Raft group while it leads; `None` when it does not, while a
    /// membership change is in progress, or before replication reports any acknowledgement.
    fn leader_view(&self) -> Option<LeaderView>;

    /// Make `voters` the voter set; every other node stays a learner.
    ///
    /// # Errors
    ///
    /// Fails when this node does not lead or Raft rejects the change.
    fn set_voters(&self, voters: BTreeSet<NodeId>) -> BoxFuture<'_, io::Result<()>>;

    /// Commit that `node` is dead.
    ///
    /// # Errors
    ///
    /// Fails when this node does not lead or the command is rejected.
    fn declare_dead(&self, node: NodeId) -> BoxFuture<'_, io::Result<()>>;

    /// Commit that the shard starting at `shard` belongs to `owner` under a new Epoch,
    /// ending any Handoff of it: the crash path, for shards of a dead node.
    ///
    /// # Errors
    ///
    /// Fails when this node does not lead or the command is rejected, such as when `owner`
    /// is not an active member.
    fn assign(&self, shard: u64, owner: NodeId) -> BoxFuture<'_, io::Result<()>>;

    /// Split the shard starting at `shard` in half, in place (ADR 0003). An admin command.
    /// Both halves stay with the owner and get one new Epoch. The activations of the shard
    /// stay active.
    ///
    /// # Errors
    ///
    /// Fails when this node does not lead. Fails when the command is rejected: for example,
    /// a Handoff of the shard is in progress, or the shard holds a single hash.
    fn split(&self, shard: u64) -> BoxFuture<'_, io::Result<()>>;

    /// Commit the start of a Handoff of the shard starting at `shard` to node `to`: its
    /// owner refuses new calls to it from then on (ADR 0010).
    ///
    /// # Errors
    ///
    /// Fails when this node does not lead or the command is rejected, such as when the
    /// shard is already moving.
    fn begin_handoff(&self, shard: u64, to: NodeId) -> BoxFuture<'_, io::Result<()>>;

    /// Commit the end of the Handoff of the shard starting at `shard`: its target owns it
    /// under a new Epoch. Ending a Handoff that already ended succeeds.
    ///
    /// # Errors
    ///
    /// Fails when this node does not lead or the command is rejected, such as when the
    /// target has died.
    fn complete_handoff(&self, shard: u64) -> BoxFuture<'_, io::Result<()>>;
}

/// The Raft group as its leader sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderView {
    /// The leader, this node.
    pub leader: NodeId,
    /// The voters, the leader included.
    pub voters: BTreeSet<NodeId>,
    /// The learners.
    pub learners: BTreeSet<NodeId>,
    /// For every other node, how long ago it last acknowledged the leader; `None` if it has
    /// not since this node became leader.
    pub acks: BTreeMap<NodeId, Option<Duration>>,
}

/// The answer to a join or drain request.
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
