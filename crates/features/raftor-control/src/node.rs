//! [`RaftControlNode`]: the control plane's Raft node behind [`ControlNode`].

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io;
use std::sync::Arc;

use openraft::BasicNode;
use openraft::Instant as _;
use openraft::Raft;
use openraft::ServerState;
use openraft::async_runtime::WatchReceiver as _;
use openraft::error::ClientWriteError;
use openraft::error::RaftError;
use openraft::impls::ChangeMembers;
use raftor_domain::BoxFuture;
use raftor_domain::GrainTypeId;
use raftor_domain::InterfaceId;
use raftor_domain::Uuid;
use raftor_domain::control::Admission;
use raftor_domain::control::CodeDigest;
use raftor_domain::control::Command;
use raftor_domain::control::ControlNode;
use raftor_domain::control::ControlState;
use raftor_domain::control::ControlView;
use raftor_domain::control::LeaderView;
use raftor_domain::control::NodeId;
use raftor_domain::control::Rejection;
use raftor_domain::control::Settings;
use raftor_domain::control::Status;
use raftor_domain::control::Versions;

use crate::ControlConfig;
use crate::ControlStateMachine;

/// One node's control-plane Raft instance and its state machine.
pub struct RaftControlNode<C: ControlConfig> {
    /// This node's id.
    id: NodeId,
    /// The Raft instance, running over `machine`.
    raft: Raft<C, ControlStateMachine<C>>,
    /// The state machine `raft` applies to.
    machine: ControlStateMachine<C>,
}

impl<C: ControlConfig> RaftControlNode<C> {
    /// Wrap `raft`, which runs node `id` over `machine`.
    #[must_use]
    pub fn new(
        id: NodeId,
        raft: Raft<C, ControlStateMachine<C>>,
        machine: ControlStateMachine<C>,
    ) -> Self {
        Self { id, raft, machine }
    }

    /// This node's id.
    #[must_use]
    pub fn id(&self) -> NodeId {
        self.id
    }

    /// The Raft instance, for its RPC handlers and metrics.
    #[must_use]
    pub fn raft(&self) -> &Raft<C, ControlStateMachine<C>> {
        &self.raft
    }

    /// The state machine the Raft instance applies to.
    #[must_use]
    pub fn machine(&self) -> &ControlStateMachine<C> {
        &self.machine
    }

    /// Initialize Raft with this node as its only voter, unless it already is initialized,
    /// and wait until this node leads.
    async fn initialize(&self, addr: String) -> io::Result<()> {
        if !self.raft.is_initialized().await.map_err(io::Error::other)? {
            let voters = BTreeMap::from([(self.id.0, BasicNode::new(addr))]);
            self.raft
                .initialize(voters)
                .await
                .map_err(io::Error::other)?;
        }

        self.raft
            .wait(None)
            .current_leader(self.id.0, "the founder leads its new cluster")
            .await
            .map_err(io::Error::other)?;

        Ok(())
    }

    /// Wait until the state machine has applied every entry this node knows to be committed,
    /// as a restarted node replays its log.
    async fn apply_committed(&self) -> io::Result<()> {
        let committed = self.raft.metrics().borrow_watched().local_committed.clone();
        // `None`: nothing committed is known here yet, so there is nothing to wait for.
        self.raft
            .wait(None)
            .applied_index_at_least(committed.map(|log| log.index), "replay the committed log")
            .await
            .map_err(io::Error::other)?;

        Ok(())
    }

    /// Commit that the records of shard `shard` live in a Raft group on `replicas`
    /// ([`Command::Replicate`], issue #130). Only the leader commits; others answer
    /// [`Admission::NotLeader`]. Replicating a shard again on the same set succeeds.
    ///
    /// Propose it only once every node runs a build that decodes the command (ADR 0008).
    ///
    /// # Errors
    ///
    /// Fails when Raft fails or rejects the command: the set is even, misses the owner or
    /// names a node that is not active, the shard moves, or it has another set already.
    pub async fn replicate(&self, shard: u64, replicas: BTreeSet<NodeId>) -> io::Result<Admission> {
        if self.current().replicas(shard) == Some(&replicas) {
            return Ok(Admission::Admitted);
        }

        match self
            .propose(Command::Replicate { shard, replicas }, None)
            .await?
        {
            Ok(()) => Ok(Admission::Admitted),
            Err(not_leader) => Ok(not_leader),
        }
    }

    /// Fail when the control state lists `node` as dead. Dead is final, so a command on its
    /// behalf would only append a rejected entry to the log, again at every retry.
    fn refuse_dead(&self, node: NodeId) -> io::Result<()> {
        if self.current().status(node) == Some(Status::Dead) {
            return Err(io::Error::other(Rejection::DeadNode(node)));
        }

        Ok(())
    }

    /// Commit `command`; `repeat` is the rejection a repeat of an already committed command
    /// gets, if any, which counts as success. `Err(NotLeader)` when this node does not lead.
    async fn propose(
        &self,
        command: Command,
        repeat: Option<&Rejection>,
    ) -> io::Result<Result<(), Admission>> {
        match self.raft.client_write(command).await {
            Ok(response) => match response.data {
                Ok(()) => Ok(Ok(())),
                Err(rejection) if Some(&rejection) == repeat => Ok(Ok(())),
                Err(rejection) => Err(io::Error::other(rejection)),
            },
            Err(error) => not_leader(error).map(Err),
        }
    }
}

/// The error for `action`, which only the leader may take, refused with `refused`: it names
/// the leader's address when this node knows it, so the caller can retry there.
fn not_leading(action: &str, refused: &Admission) -> io::Error {
    match refused {
        Admission::NotLeader {
            leader: Some(leader),
        } => io::Error::other(format!(
            "not the leader, cannot {action}; the leader is at {leader}"
        )),
        _ => io::Error::other(format!("not the leader, cannot {action}")),
    }
}

/// [`Admission::NotLeader`] for a write that must go to the leader; the error otherwise.
fn not_leader<C: ControlConfig>(error: RaftError<C, ClientWriteError<C>>) -> io::Result<Admission> {
    match error.forward_to_leader() {
        Some(forward) => Ok(Admission::NotLeader {
            leader: forward.leader_node.as_ref().map(|node| node.addr.clone()),
        }),
        None => Err(io::Error::other(error)),
    }
}

impl<C: ControlConfig> ControlView for RaftControlNode<C> {
    fn current(&self) -> Arc<ControlState> {
        self.machine.current()
    }

    fn applied_past(&self, index: u64) -> BoxFuture<'_, Arc<ControlState>> {
        self.machine.applied_past(index)
    }
}

impl<C: ControlConfig> ControlNode for RaftControlNode<C> {
    fn is_member(&self) -> BoxFuture<'_, io::Result<bool>> {
        Box::pin(async move {
            if !self.raft.is_initialized().await.map_err(io::Error::other)? {
                return Ok(false);
            }

            self.apply_committed().await?;

            match self.current().status(self.id) {
                Some(Status::Dead) => Err(io::Error::other(format!(
                    "node {} was declared dead; wipe its data directory to rejoin as a new node",
                    self.id.0
                ))),
                status => Ok(status.is_some()),
            }
        })
    }

    fn found(
        &self,
        node: NodeId,
        addr: String,
        cluster_id: Uuid,
        settings: Settings,
    ) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            self.initialize(addr).await?;
            let bootstrap = Command::Bootstrap {
                cluster_id,
                node,
                settings,
            };
            match self
                .propose(bootstrap, Some(&Rejection::AlreadyBootstrapped))
                .await?
            {
                Ok(()) => Ok(()),
                Err(_) => Err(io::Error::other(
                    "the founder lost leadership while bootstrapping",
                )),
            }
        })
    }

    fn admit(
        &self,
        node: NodeId,
        addr: String,
        ephemeral: bool,
    ) -> BoxFuture<'_, io::Result<Admission>> {
        // Join before the learner: the learner then receives a log that holds its Join.
        Box::pin(async move {
            // A repeated Join counts as success, so a dead node would be let back in.
            self.refuse_dead(node)?;
            let join = if ephemeral {
                Command::JoinEphemeral { node }
            } else {
                Command::Join { node }
            };
            if let Err(not_leader) = self
                .propose(join, Some(&Rejection::AlreadyMember(node)))
                .await?
            {
                return Ok(not_leader);
            }

            match self
                .raft
                .add_learner(node.0, BasicNode::new(addr), true)
                .await
            {
                Ok(_) => Ok(Admission::Admitted),
                Err(error) => not_leader(error),
            }
        })
    }

    fn drain(&self, node: NodeId) -> BoxFuture<'_, io::Result<Admission>> {
        Box::pin(async move {
            match self.propose(Command::Drain { node }, None).await? {
                Ok(()) => Ok(Admission::Admitted),
                Err(not_leader) => Ok(not_leader),
            }
        })
    }

    fn serve(
        &self,
        node: NodeId,
        interface: InterfaceId,
        versions: Versions,
    ) -> BoxFuture<'_, io::Result<Admission>> {
        Box::pin(async move {
            let serve = Command::Serve {
                node,
                interface,
                versions,
            };
            match self.propose(serve, None).await? {
                Ok(()) => Ok(Admission::Admitted),
                Err(not_leader) => Ok(not_leader),
            }
        })
    }

    fn code(
        &self,
        node: NodeId,
        grain_type: GrainTypeId,
        digest: Option<CodeDigest>,
    ) -> BoxFuture<'_, io::Result<Admission>> {
        Box::pin(async move {
            let code = Command::Code {
                node,
                grain_type,
                digest,
            };
            match self.propose(code, None).await? {
                Ok(()) => Ok(Admission::Admitted),
                Err(not_leader) => Ok(not_leader),
            }
        })
    }

    fn renew(&self, node: NodeId, incarnation: u64) -> BoxFuture<'_, io::Result<Admission>> {
        Box::pin(async move {
            self.refuse_dead(node)?;
            // So is a dead node the leader removed since: it is no learner and never learns.
            // Only the leader may judge that. A node that just joined asks itself first, and
            // its own state may not list it yet; it must get NotLeader and forward the renewal.
            let leads = self.raft.metrics().borrow_watched().state == ServerState::Leader;
            if leads && self.current().status(node).is_none() {
                return Err(io::Error::other(Rejection::UnknownNode(node)));
            }
            match self
                .propose(Command::Renew { node, incarnation }, None)
                .await?
            {
                Ok(()) => Ok(Admission::Admitted),
                Err(not_leader) => Ok(not_leader),
            }
        })
    }

    fn remove(&self, node: NodeId) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            let leave = Command::Leave { node };
            if let Err(refused) = self
                .propose(leave, Some(&Rejection::UnknownNode(node)))
                .await?
            {
                return Err(not_leading("remove a node", &refused));
            }

            let gone = BTreeSet::from([node.0]);
            self.raft
                .change_membership(ChangeMembers::RemoveNodes(gone), true)
                .await
                .map_err(io::Error::other)?;

            Ok(())
        })
    }

    fn leader_view(&self) -> Option<LeaderView> {
        let metrics = self.raft.metrics().borrow_watched().clone();
        if metrics.state != ServerState::Leader {
            return None;
        }

        // No view while a membership change is in progress (the voters are two sets then) or
        // before replication reports any acknowledgement.
        let membership = metrics.membership_config.membership();
        if membership.get_joint_config().len() > 1 {
            return None;
        }

        let acks = metrics
            .heartbeat?
            .into_iter()
            .filter(|(node, _)| *node != self.id.0)
            .map(|(node, ack)| (NodeId(node), ack.map(|at| at.elapsed())))
            .collect();

        Some(LeaderView {
            leader: self.id,
            voters: membership.voter_ids().map(NodeId).collect(),
            learners: membership.non_write_voter_ids().map(NodeId).collect(),
            acks,
        })
    }

    fn set_voters(&self, voters: BTreeSet<NodeId>) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            let voters = voters.into_iter().map(|node| node.0).collect();
            self.raft
                .change_membership(ChangeMembers::ReplaceAllVoters(voters), true)
                .await
                .map_err(io::Error::other)?;

            Ok(())
        })
    }

    fn declare_dead(&self, node: NodeId) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            match self.propose(Command::Dead { node }, None).await? {
                Ok(()) => Ok(()),
                Err(refused) => Err(not_leading("declare a node dead", &refused)),
            }
        })
    }

    fn assign(&self, shard: u64, owner: NodeId) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            match self.propose(Command::Assign { shard, owner }, None).await? {
                Ok(()) => Ok(()),
                Err(refused) => Err(not_leading("assign a shard", &refused)),
            }
        })
    }

    fn split(&self, shard: u64) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            match self.propose(Command::Split { shard }, None).await? {
                Ok(()) => Ok(()),
                Err(refused) => Err(not_leading("split a shard", &refused)),
            }
        })
    }

    fn begin_handoff(&self, shard: u64, to: NodeId) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            match self
                .propose(Command::BeginHandoff { shard, to }, None)
                .await?
            {
                Ok(()) => Ok(()),
                Err(refused) => Err(not_leading("begin a Handoff", &refused)),
            }
        })
    }

    fn complete_handoff(&self, shard: u64) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async move {
            let command = Command::CompleteHandoff { shard };
            match self
                .propose(command, Some(&Rejection::NoHandoff(shard)))
                .await?
            {
                Ok(()) => Ok(()),
                Err(refused) => Err(not_leading("complete a Handoff", &refused)),
            }
        })
    }
}
